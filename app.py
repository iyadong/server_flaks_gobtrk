from dotenv import load_dotenv
load_dotenv() 

import os, json, time, threading, jwt, datetime, requests, sys, logging
from math import radians, sin, cos, sqrt, atan2
from collections import defaultdict, deque

from flask import Flask, request, jsonify, abort
from flask_sock import Sock 
from sqlalchemy import func, or_

from extensions import db
from models import User, Pesanan
from mqtt_bridge import (
    init_app as mqtt_init,
    mqtt_publish as _mqtt_publish,
    latest_pos, cmd_queue, lock,
    mqtt_topic_cmd,
    MQTT_TOPIC_POS, MQTT_TOPIC_ACK, MQTT_TOPIC_STATUS, MQTT_BROKER, MQTT_PORT,  
    set_on_pos_callback,
)

# ========= Logger =========
app_logger = logging.getLogger("app")
if not app_logger.handlers:
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s app: %(message)s"))
    app_logger.addHandler(h)
app_logger.setLevel(logging.DEBUG)

# ================== APP / CONFIG ==================
app = Flask(__name__)
sock = Sock(app)

# WebSocket clients (dikelola app)
pos_clients = set()

# Secret untuk session/JWT
app.config['SECRET_KEY'] = os.environ.get('SECRET_KEY', 'GANTI-INI-DENGAN-RAHASIA-YANG-KUAT-1234567890')

# --- JWT ---
JWT_SECRET = os.environ.get("JWT_SECRET", "GANTI-INI-DENGAN-RAHASIA-JWT-YANG-PANJANG")
JWT_ALG = "HS256"
JWT_EXP_HOURS = int(os.environ.get("JWT_EXP_HOURS", "12"))

# --- SQLite path di folder sama dgn app.py ---
DB_PATH = os.path.join(os.path.dirname(__file__), "app.db")
app.config['SQLALCHEMY_DATABASE_URI'] = f"sqlite:///{DB_PATH}"
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

# --- ORS & mobil default ---
app.config['ORS_API_KEY'] = os.environ.get("ORS_API_KEY", "")
app.config['DEFAULT_MOBIL_ID'] = os.environ.get("DEFAULT_MOBIL_ID", "ID01")

# Init DB
db.init_app(app)
with app.app_context():
    db.create_all()
    app_logger.info("DB initialized at %s", DB_PATH)

# Mulai MQTT background
mqtt_init(app)

# ========== Hook dari MQTT ke WS ==========
def _safe_ws_send(ws, data):
    try:
        ws.send(data)
        return True
    except Exception:
        return False

def _broadcast_pos(payload_dict):
    """Broadcast ke semua WS client; latest_pos sudah diupdate di mqtt_bridge."""
    mid = str(payload_dict.get("mobil_id") or app.config['DEFAULT_MOBIL_ID'])
    payload_dict["_ts"] = int(time.time())
    msg = json.dumps(payload_dict)
    dead = []
    with lock:
        for ws in list(pos_clients):
            if not _safe_ws_send(ws, msg):
                dead.append(ws)
        for ws in dead:
            pos_clients.discard(ws)
    app_logger.debug("WS broadcast mobil=%s to=%d payload=%s", mid, len(pos_clients), payload_dict)

# Daftarkan callback agar setiap POS dari MQTT di-forward ke WS
def _on_pos_from_mqtt(data):
    _broadcast_pos(dict(data))
set_on_pos_callback(_on_pos_from_mqtt)
app_logger.info("POS callback registered to forward MQTT -> WS")

# ================== UTIL ==================
EARTH_R_M = 6371000.0
def haversine_m(lat1, lon1, lat2, lon2):
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    la1  = radians(lat1)
    la2  = radians(lat2)
    s = sin(dlat/2.0)**2 + cos(la1)*cos(la2)*sin(dlon/2.0)**2
    c = 2.0 * atan2(sqrt(s), sqrt(1.0 - s))
    return EARTH_R_M * c

def ors_route_points(start_lat, start_lon, end_lat, end_lon, api_key, profile="driving-car", max_wp=120):
    url = f"https://api.openrouteservice.org/v2/directions/{profile}/geojson"
    headers = {"Authorization": api_key, "Content-Type": "application/json"}
    body = {"coordinates": [[start_lon, start_lat], [end_lon, end_lat]], "instructions": False}
    r = requests.post(url, headers=headers, json=body, timeout=15)
    r.raise_for_status()
    data = r.json()
    coords = data["features"][0]["geometry"]["coordinates"]
    pts = [[c[1], c[0]] for c in coords]
    if len(pts) > max_wp:
        step = max(1, len(pts) // max_wp)
        pts = pts[::step]
        if pts[-1] != [end_lat, end_lon]:
            pts.append([end_lat, end_lon])
    return pts

def _f(x):
    try: return float(x)
    except Exception: return None

def _normalize_latlon(lat, lon):
    lat = _f(lat); lon = _f(lon)
    if lat is None or lon is None:
        return None, None
    if abs(lat) > 90 and abs(lon) <= 90:
        lat, lon = lon, lat
    if abs(lat) > 90 or abs(lon) > 180:
        return None, None
    return lat, lon

from math import radians as _rad, sin as _sin, cos as _cos, sqrt as _sqrt, atan2 as _atan2
def _hv_m(lat1, lon1, lat2, lon2):
    if any(v is None for v in (lat1, lon1, lat2, lon2)):
        return None
    if abs(lat1) > 90 or abs(lat2) > 90 or abs(lon1) > 180 or abs(lon2) > 180:
        return None
    R = 6371000.0
    dlat = _rad(lat2 - lat1); dlon = _rad(lon2 - lon1)
    la1  = _rad(lat1);        la2  = _rad(lat2)
    s = _sin(dlat/2.0)**2 + _cos(la1)*_cos(la2)*_sin(dlon/2.0)**2
    c = 2.0 * _atan2(_sqrt(s), _sqrt(1.0 - s))
    return R * c

def _smart_distance(m_lat, m_lon, o_lat, o_lon):
    if None in (m_lat, m_lon, o_lat, o_lon): return None
    cand = [
        _hv_m(m_lat, m_lon, o_lat, o_lon),
        _hv_m(m_lon, m_lat, o_lat, o_lon),
        _hv_m(m_lat, m_lon, o_lon, o_lat),
        _hv_m(m_lon, m_lat, o_lon, o_lat),
    ]
    cand = [d for d in cand if d is not None]
    if not cand: return None
    best = min(cand)
    try:
        if best > 50_000 and (abs(o_lat - m_lat) + abs(o_lon - m_lon)) < 0.5:
            best = _hv_m(m_lat, m_lon, o_lat, o_lon)
    except Exception:
        pass
    return best

# ================== DB INIT/HELPERS ==================
@app.get("/init-db")
def init_db():
    db.create_all()
    app_logger.info("DB created (if not exists)")
    return {"ok": True}

@app.get("/make-admin/<email>")
def make_admin(email):
    u = db.session.query(User).filter_by(email=email.lower()).first()
    if not u:
        return {"ok": False, "error": "not-found"}, 404
    u.is_admin = True
    db.session.commit()
    app_logger.info("User %s promoted to admin", email)
    return {"ok": True}

# === debug snapshot posisi ===
@app.get("/debug/latest")
def debug_latest():
    with lock:
        return {"ok": True, "ids": list(latest_pos.keys()), "data": latest_pos}

# ================== AUTH (JWT) ==================
def create_token(subject: str, is_admin: bool = False) -> str:
    now = datetime.datetime.utcnow()
    payload = {"sub": subject, "adm": bool(is_admin), "iat": now, "exp": now + datetime.timedelta(hours=JWT_EXP_HOURS)}
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALG)

def verify_token_from_header():
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        abort(401)
    token = auth.split(" ", 1)[1].strip()
    try:
        data = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALG])
        return data
    except Exception:
        abort(401)

def verify_token_str(token: str):
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALG])
    except Exception:
        return None

def require_admin():
    data = verify_token_from_header()
    if not data or not bool(data.get("adm")):
        abort(403)
    return data

# ================== HEALTH ==================
@app.get("/api/v1/health")
def health():
    return {"ok": True, "service": "flask-gateway", "time": time.time()}

# ================== AUTH (JWT) ROUTES ==================
@app.post("/api/v1/auth/register")
def auth_register():
    data = request.get_json(force=True, silent=True) or {}
    name  = (data.get("name") or "").strip()
    email = (data.get("email") or "").strip().lower()
    phone = (data.get("phone") or "").strip()
    pwd   = data.get("password") or ""
    if not name or not email or not pwd:
        return jsonify({"ok": False, "error": "missing-fields"}), 400
    if db.session.query(User).filter_by(email=email).first():
        return jsonify({"ok": False, "error": "email-exists"}), 409
    u = User(name=name, email=email, phone=phone)
    u.set_password(pwd)
    db.session.add(u)
    db.session.commit()
    app_logger.info("User registered: %s", email)
    return jsonify({"ok": True, "user_id": u.id})

@app.post("/api/v1/auth/login")
def auth_login():
    data = request.get_json(force=True, silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    pwd   = data.get("password") or ""
    if not email or not pwd:
        return jsonify({"ok": False, "error": "missing-credentials"}), 400
    u = db.session.query(User).filter_by(email=email).first()
    if not u or not u.check_password(pwd):
        return jsonify({"ok": False, "error": "invalid-credentials"}), 401
    token = create_token(u.email, is_admin=bool(u.is_admin))
    app_logger.info("Login: %s (admin=%s)", email, bool(u.is_admin))
    return jsonify({"ok": True, "token": token, "name": u.name, "is_admin": bool(u.is_admin)})

# ================== ESP LEGACY (OPEN) ==================
@app.post("/api/v1/ingest/pos")
def ingest_pos():
    data = request.get_json(force=True, silent=True)
    if not data or "mobil_id" not in data:
        return jsonify({"ok": False, "error": "bad-payload"}), 400
    # Simpan ke latest_pos & broadcast (re-use hook path supaya seragam)
    from mqtt_bridge import latest_pos as _lp  # hanya untuk update mirror
    mid = str(data.get("mobil_id"))
    with lock:
        _lp[mid] = dict(data, _ts=int(time.time()))
    _on_pos_from_mqtt(data)
    app_logger.debug("Ingest POS via HTTP mobil=%s payload=%s", mid, data)
    return jsonify({"ok": True})

@app.post("/api/v1/ingest/ack")
def ingest_ack():
    data = request.get_json(force=True, silent=True) or {}
    app_logger.debug("ACK via HTTP payload=%s", data)
    return jsonify({"ok": True, "received": data})

@app.get("/api/v1/cmd_pull/<mobil_id>")
def cmd_pull(mobil_id):
    with lock:
        if cmd_queue[mobil_id]:
            cmd = cmd_queue[mobil_id].popleft()
            app_logger.debug("CMD pull mobil=%s cmd=%s", mobil_id, cmd)
            return jsonify({"ok": True, "cmd": cmd})
    return jsonify({"ok": True, "none": True})




# ================== AUTHZ HELPERS ==================
def _user_can_track(email: str):
    u = db.session.query(User).filter_by(email=email).first()
    if not u:
        return False, None, None
    active = db.session.query(Pesanan).filter_by(user_id=u.id, status="diproses")\
        .order_by(Pesanan.created_at.desc()).first()
    if active:
        return True, active, None
    latest = db.session.query(Pesanan).filter_by(user_id=u.id)\
        .order_by(Pesanan.created_at.desc()).first()
    return False, None, latest

def _active_order_owner_email():
    o = db.session.query(Pesanan).filter(Pesanan.status == "diproses")\
        .order_by(Pesanan.created_at.desc()).first()
    if not o:
        return None
    u = db.session.query(User).get(o.user_id)
    return u.email if u else None

def _is_admin(jwt_data: dict) -> bool:
    return bool(jwt_data.get("adm"))

def _authorized_to_view(jwt_data: dict) -> bool:
    if _is_admin(jwt_data):
        return True
    owner = _active_order_owner_email()
    return owner is not None and (jwt_data.get("sub") == owner)

# ================== CLIENT (PROTECTED/JWT) ==================
@app.get("/api/v1/pos/<mobil_id>")
def get_latest_pos(mobil_id):
    data = verify_token_from_header()
    email = data.get("sub")
    is_admin = bool(data.get("adm"))
    if not is_admin:
        can, active, latest = _user_can_track(email)
        if not can:
            reason = "pending-approval" if (latest and latest.status == "baru") else "not-allowed"
            return jsonify({"ok": False, "error": reason}), 403
    with lock:
        d = latest_pos.get(mobil_id)
    if not d:
        return jsonify({"ok": False, "error": "not-found"}), 404
    return jsonify({"ok": True, "data": d})

@app.post("/api/v1/cmd/<mobil_id>")
def send_cmd(mobil_id):
    verify_token_from_header()
    raw = request.get_json(force=True, silent=True) or {}
    c = raw.get("command") or raw.get("cmd")
    if not c:
        return jsonify({"ok": False, "error": "missing-command"}), 400
    norm = {"command": c}
    if "points" in raw:
        norm["points"] = raw["points"]
    elif "waypoints" in raw:
        norm["points"] = raw["waypoints"]
    if "goal" in raw:
        norm["goal"] = raw["goal"]
    elif "target" in raw:
        norm["goal"] = raw["target"]
    norm["command_id"] = raw.get("command_id") or raw.get("id") or str(int(time.time()*1000))
    with lock:
        cmd_queue[mobil_id].append(norm)
        queued = len(cmd_queue[mobil_id])
    try:
        topic = mqtt_topic_cmd(mobil_id)
        _mqtt_publish(topic, json.dumps(norm), qos=1, retain=False)
    except Exception as e:
        app_logger.exception("mqtt publish failed: %s", e)
        return jsonify({"ok": False, "error": f"mqtt-publish-failed: {e}"}), 500
    app_logger.info("CMD sent mobil=%s id=%s cmd=%s", mobil_id, norm["command_id"], c)
    return jsonify({"status": "accepted", "mobil_id": mobil_id, "queued": queued, "command_id": norm["command_id"]})

@app.get("/api/v1/active_route/<mobil_id>")
def get_active_route(mobil_id):
    data = verify_token_from_header()
    email = data.get("sub")
    is_admin = bool(data.get("adm"))
    if not is_admin:
        can, active, latest = _user_can_track(email)
        if not can:
            if latest:
                reason = "pending-approval" if latest.status == "baru" else "not-allowed"
                return jsonify({
                    "ok": False, "error": reason,
                    "my_latest": {"id": latest.id, "status": latest.status, "goal": [latest.lat, latest.lon]}
                }), 403
            return jsonify({"ok": False, "error": "not-allowed"}), 403
        o = active
    else:
        o = db.session.query(Pesanan).filter(Pesanan.status == "diproses")\
            .order_by(Pesanan.created_at.desc()).first()
        if not o:
            return jsonify({"ok": False, "error": "no-active-order"}), 404

    with lock:
        mob = latest_pos.get(mobil_id)
    if not mob:
        return jsonify({"ok": False, "error": "no-mob-pos"}), 404

    api_key = app.config.get("ORS_API_KEY", "")
    if not api_key:
        return jsonify({"ok": True, "order_id": o.id, "goal": [o.lat, o.lon], "points": []})
    try:
        pts = ors_route_points(
            start_lat=float(mob.get("lat")), start_lon=float(mob.get("lon")),
            end_lat=float(o.lat), end_lon=float(o.lon),
            api_key=api_key, profile="driving-car", max_wp=120,
        )
    except Exception as e:
        app_logger.exception("ORS route error: %s", e)
        return jsonify({"ok": True, "order_id": o.id, "goal": [o.lat, o.lon], "points": [], "warn": str(e)})
    return jsonify({"ok": True, "order_id": o.id, "goal": [o.lat, o.lon], "points": pts})

# ================== ADMIN JSON API ==================
@app.get("/api/v1/admin/users")
def admin_list_users():
    require_admin()
    q = (request.args.get("q") or "").strip().lower()
    limit = max(1, min(int(request.args.get("limit", 500)), 1000))
    qry = db.session.query(User)
    if q:
        like = f"%{q}%"
        qry = qry.filter(or_(func.lower(User.name).like(like),
                             func.lower(User.email).like(like),
                             func.lower(User.phone).like(like)))
    rows = qry.order_by(User.created_at.desc()).limit(limit).all()
    def row(u: User):
        return {
            "id": u.id, "name": u.name, "email": u.email, "phone": u.phone,
            "is_admin": bool(u.is_admin),
            "created_at": u.created_at.isoformat() if u.created_at else None,
        }
    return jsonify({"ok": True, "data": [row(u) for u in rows]})

# ================== PESANAN CRUD ==================
@app.post("/api/v1/orders")
def create_order():
    user = verify_token_from_header()
    data  = request.get_json(force=True, silent=True) or {}
    title = (data.get("title") or "Pesanan").strip()
    note  = (data.get("note") or "").strip()
    lat   = data.get("lat")
    lon   = data.get("lon")
    if lat is None or lon is None:
        return jsonify({"ok": False, "error": "missing-latlon"}), 400
    u = db.session.query(User).filter_by(email=user["sub"]).first()
    if not u:
        abort(401)
    o = Pesanan(user_id=u.id, title=title, note=note, lat=float(lat), lon=float(lon), status="baru")
    db.session.add(o)
    db.session.commit()
    app_logger.info("Order created id=%s by=%s", o.id, user["sub"])
    return jsonify({"ok": True, "order_id": o.id})

@app.get("/api/v1/orders")
def list_orders():
    verify_token_from_header()
    rows = db.session.query(Pesanan).order_by(Pesanan.created_at.desc()).all()
    mob_id = app.config.get("DEFAULT_MOBIL_ID", "ID01")
    mob = latest_pos.get(mob_id) or {}
    m_lat, m_lon = _normalize_latlon(mob.get("lat"), mob.get("lon"))
    api_key = app.config.get("ORS_API_KEY", "")
    MAX_ORS, ors_used = 3, 0
    out = []
    for o in rows:
        o_lat, o_lon = _normalize_latlon(o.lat, o.lon)
        dist = None
        use_ors = (api_key and m_lat is not None and m_lon is not None and
                   o_lat is not None and o_lon is not None and
                   o.status == "diproses" and ors_used < MAX_ORS)
        if use_ors:
            try:
                url = "https://api.openrouteservice.org/v2/directions/driving-car/geojson"
                headers = {"Authorization": api_key, "Content-Type": "application/json"}
                body = {"coordinates": [[float(m_lon), float(m_lat)], [float(o_lon), float(o_lat)]],
                        "instructions": False}
                r = requests.post(url, headers=headers, json=body, timeout=10)
                r.raise_for_status()
                data = r.json()
                dist = float(data["features"][0]["properties"]["summary"]["distance"])
                ors_used += 1
            except Exception:
                dist = None
        if dist is None:
            dist = _smart_distance(m_lat, m_lon, o_lat, o_lon)
        out.append({
            "id": o.id, "user_id": o.user_id, "user_name": o.user.name if o.user else "-",
            "title": o.title, "note": o.note, "lat": o.lat, "lon": o.lon, "status": o.status,
            "created_at": o.created_at.isoformat() if o.created_at else None,
            "updated_at": o.updated_at.isoformat() if o.updated_at else None,
            "jarak_mobil_m": round(dist, 2) if dist is not None else None
        })
    return jsonify({"ok": True, "data": out})

@app.get("/api/v1/orders/<int:order_id>")
def get_order(order_id):
    verify_token_from_header()
    o = db.session.query(Pesanan).get(order_id)
    if not o:
        return jsonify({"ok": False, "error": "not-found"}), 404
    mob = latest_pos.get(app.config.get("DEFAULT_MOBIL_ID", "ID01"))
    dist = None
    if mob:
        dist = round(haversine_m(float(mob.get("lat")), float(mob.get("lon")), float(o.lat), float(o.lon)), 2)
    return jsonify({"ok": True, "data": {
        "id": o.id, "title": o.title, "note": o.note, "lat": o.lat, "lon": o.lon,
        "status": o.status, "jarak_mobil_m": dist,
        "created_at": o.created_at.isoformat() if o.created_at else None,
        "updated_at": o.updated_at.isoformat() if o.updated_at else None,
    }})

@app.patch("/api/v1/orders/<int:order_id>")
def update_order(order_id):
    verify_token_from_header()
    data = request.get_json(force=True, silent=True) or {}
    status = (data.get("status") or "").strip()

    if status not in {"baru", "diproses", "selesai", "batal"}:
        return jsonify({"ok": False, "error": "bad-status"}), 400

    o = db.session.query(Pesanan).get(order_id)
    if not o:
        return jsonify({"ok": False, "error": "not-found"}), 404

    prev = o.status
    o.status = status
    db.session.commit()
    app_logger.info("Order %s status %s -> %s", order_id, prev, status)

    stop_sent = False
    stop_err = None

    # Jika dibatalkan atau diselesaikan dari app -> KIRIM STOP ke firmware
    if status in {"batal", "selesai"}:
        try:
            mob_id = app.config.get("DEFAULT_MOBIL_ID", "ID01")
            stop_cmd = {
                "command": "stop",           # <- pastikan sesuai yang dibaca firmware
                "source": "api",
                "order_id": o.id,
                "command_id": f"stop_{o.id}_{int(time.time())}",
            }
            topic = mqtt_topic_cmd(mob_id)   # "mobil/<id>/command"
            _mqtt_publish(topic, json.dumps(stop_cmd), qos=1, retain=False)
            stop_sent = True
            app_logger.info("[STOP] sent for order #%s to %s", o.id, topic)
        except Exception as e:
            stop_err = str(e)
            app_logger.exception("[STOP] publish failed for order #%s: %s", o.id, e)

    return jsonify({"ok": True, "stop_sent": stop_sent, "stop_error": stop_err})


@app.delete("/api/v1/orders/<int:order_id>")
def delete_order(order_id):
    verify_token_from_header()
    o = db.session.query(Pesanan).get(order_id)
    if not o:
        return jsonify({"ok": False, "error": "not-found"}), 404
    db.session.delete(o)
    db.session.commit()
    app_logger.info("Order %s deleted", order_id)
    return jsonify({"ok": True})

# === Tambahkan di app.py ===
@app.post("/api/v1/orders/<int:order_id>/approve")
def api_approve_order(order_id):
    data = verify_token_from_header()
    if not bool(data.get("adm")):
        return jsonify({"ok": False, "error": "forbidden"}), 403

    o = db.session.query(Pesanan).get(order_id)
    if not o:
        return jsonify({"ok": False, "error": "not-found"}), 404

    # set status -> diproses
    o.status = "diproses"
    db.session.commit()

    mob_id = app.config.get("DEFAULT_MOBIL_ID", "ID01")
    api_key = app.config.get("ORS_API_KEY", "")
    with lock:
        mob = latest_pos.get(mob_id)

    # 1) Selalu kirim GOAL
    goal_cmd = {
        "command": "set_goal",
        "goal": [float(o.lat), float(o.lon)],
        "order_id": o.id,
        "source": "api",
        "command_id": f"goal_{o.id}_{int(time.time())}"
    }
    try:
        topic = mqtt_topic_cmd(mob_id)
        _mqtt_publish(topic, json.dumps(goal_cmd), qos=1, retain=False)
    except Exception as e:
        return jsonify({"ok": False, "error": f"mqtt-failed: {e}"}), 500

    # 2) Coba hitung rute ORS -> kirim WAYPOINTS
    sent_wp, pts, err = False, None, None
    if mob and api_key:
        try:
            pts = ors_route_points(
                start_lat=float(mob.get("lat")),
                start_lon=float(mob.get("lon")),
                end_lat=float(o.lat),
                end_lon=float(o.lon),
                api_key=api_key,
                profile="driving-car",
                max_wp=120,
            )
            wp_cmd = {
                "command": "set_waypoints",
                "points": pts,  # ganti ke "waypoints": pts jika firmware butuh key 'waypoints'
                "order_id": o.id,
                "source": "api",
                "command_id": f"wpts_{o.id}_{int(time.time())}"
            }
            topic = mqtt_topic_cmd(mob_id)
            _mqtt_publish(topic, json.dumps(wp_cmd), qos=1, retain=False)
            sent_wp = True
        except Exception as e:
            err = str(e)

    # 3) Fallback: kirim 2 titik kalau ORS gagal/posisi mobil kosong
    if not sent_wp:
        if mob:
            pts = [
                [float(mob.get("lat")), float(mob.get("lon"))],
                [float(o.lat), float(o.lon)],
            ]
            wp_cmd = {
                "command": "set_waypoints",
                "points": pts,  # atau "waypoints": pts
                "order_id": o.id,
                "source": "api",
                "command_id": f"wpts_fallback_{o.id}_{int(time.time())}"
            }
            topic = mqtt_topic_cmd(mob_id)
            _mqtt_publish(topic, json.dumps(wp_cmd), qos=1, retain=False)
            return jsonify({"ok": True, "order_id": o.id, "waypoints": len(pts), "fallback": True, "warn": err}), 200
        else:
            return jsonify({"ok": True, "order_id": o.id, "waypoints": 0, "note": "only goal sent; no mobile pos"}), 200

    return jsonify({"ok": True, "order_id": o.id, "waypoints": len(pts)}), 200


# ================== WEBSOCKET ==================
@sock.route("/ws/pos")
def ws_pos(ws):
    token = request.args.get("token", "")
    jwt_data = verify_token_str(token)
    if not jwt_data or not _authorized_to_view(jwt_data):
        try:
            ws.close()
        except Exception:
            pass
        return
    with lock:
        pos_clients.add(ws)
        # snapshot awal
        try:
            for _, payload in latest_pos.items():
                ws.send(json.dumps(payload))
        except Exception:
            pass
    app_logger.info("WS client connected (total=%d)", len(pos_clients))
    try:
        while True:
            _ = ws.receive()
            if _ is None:
                break
    except Exception:
        pass
    finally:
        with lock:
            pos_clients.discard(ws)
        app_logger.info("WS client disconnected (total=%d)", len(pos_clients))

# ================== ROOT INFO ==================
@app.get("/")
def root():
    return jsonify({
        "service": "flask-gateway",
        "auth": {"register": "/api/v1/auth/register", "login": "/api/v1/auth/login"},
        "ws": ["/ws/pos?token=<JWT>"],
        "api_open": ["/api/v1/ingest/pos", "/api/v1/ingest/ack", "/api/v1/cmd_pull/<mobil_id>"],
        "api_protected": ["/api/v1/pos/<mobil_id>", "/api/v1/cmd/<mobil_id>", "/api/v1/orders", "/api/v1/active_route/<mobil_id>"],
        "mqtt": {
            "broker": MQTT_BROKER, "port": MQTT_PORT,
            "sub": [MQTT_TOPIC_POS, MQTT_TOPIC_ACK, MQTT_TOPIC_STATUS]
        }
    })

# ========== REGISTER ADMIN BLUEPRINT ==========
from admin_web import admin_bp   # aman: admin_web tidak import app
app.register_blueprint(admin_bp, url_prefix="/admin")

# ================== MAIN ==================
if __name__ == "__main__":
    # Disarankan export: PYTHONUNBUFFERED=1 untuk realtime print/log
    app.run(host="0.0.0.0", port=8080, debug=True)
