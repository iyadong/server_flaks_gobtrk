# admin_web.py
from flask import Blueprint, render_template, request, redirect, url_for, session, flash, current_app
from sqlalchemy import desc
import functools, requests, time, json, os
from collections import deque
from datetime import datetime, timezone
from math import radians as _rad, sin as _sin, cos as _cos, sqrt as _sqrt, atan2 as _atan2

# ==== ambil db & model dari modul terpisah (BUKAN dari app) ====
from extensions import db
from models import User, Pesanan

# ==== MQTT helpers & state dari modul terpisah ====
from mqtt_bridge import mqtt_publish as _mqtt_publish, mqtt_topic_cmd, latest_pos, cmd_queue, lock

admin_bp = Blueprint('admin', __name__)

# ==== Util timezone / WIB ====
try:
    from zoneinfo import ZoneInfo
    _HAS_ZONEINFO = True
except ImportError:
    from pytz import timezone as PytzTZ  
    _HAS_ZONEINFO = False

WIB_TZNAME = "Asia/Jakarta"

def _to_wib(dt: datetime) -> datetime:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    if _HAS_ZONEINFO:
        return dt.astimezone(ZoneInfo(WIB_TZNAME))
    else:
        return dt.astimezone(PytzTZ(WIB_TZNAME))

def _fmt_wib(dt: datetime) -> str:
    d = _to_wib(dt)
    if not d:
        return ""
    return d.strftime("%Y-%m-%d %H:%M:%S WIB")

@admin_bp.app_template_filter("wib")
def jinja_wib(dt):
    if isinstance(dt, str):
        s = dt.replace('Z', '+00:00')
        try:
            dt = datetime.fromisoformat(s)
        except Exception:
            return dt
    return _fmt_wib(dt)

# ---------- Auth decorator ----------
def login_required(view):
    @functools.wraps(view)
    def wrapped(*args, **kwargs):
        uid = session.get("admin_uid")
        if not uid:
            return redirect(url_for("admin.login", next=request.path))
        user = db.session.get(User, uid)
        if not user or not user.is_admin:
            session.pop("admin_uid", None)
            return redirect(url_for("admin.login"))
        return view(*args, **kwargs)
    return wrapped

# ---------- ORS helper ----------
def build_route_ors(start_lat, start_lon, end_lat, end_lon, api_key, profile="driving-car", max_wp=80):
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

# ---------- Command queue + MQTT publish ----------
def queue_cmd(mobil_id, cmd: dict, publish_mqtt=True):
    with lock:
        cmd_queue[mobil_id].append(cmd)
    if publish_mqtt:
        try:
            topic = mqtt_topic_cmd(mobil_id)
            _mqtt_publish(topic, json.dumps(cmd), qos=1, retain=False)
        except Exception as e:
            try:
                current_app.logger.exception(f"MQTT publish failed: {e}")
            except Exception:
                pass

# ---------- Helpers koordinat/angka ----------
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

def _hv_m(lat1, lon1, lat2, lon2):
    if any(v is None for v in (lat1, lon1, lat2, lon2)):
        return None
    if abs(lat1) > 90 or abs(lat2) > 90 or abs(lon1) > 180 or abs(lon2) > 180:
        return None
    R = 6371000.0
    dlat = _rad(lat2 - lat1)
    dlon = _rad(lon2 - lon1)
    la1  = _rad(lat1); la2  = _rad(lat2)
    s = _sin(dlat/2.0)**2 + _cos(la1)*_cos(la2)*_sin(dlon/2.0)**2
    c = 2.0 * _atan2(_sqrt(s), _sqrt(1.0 - s))
    return R * c

def _smart_distance(m_lat, m_lon, o_lat, o_lon):
    if None in (m_lat, m_lon, o_lat, o_lon):
        return (None, None)
    def H(a,b,c,d): return _hv_m(a,b,c,d)
    candidates = [
        ("normal",          H(m_lat, m_lon, o_lat, o_lon)),
        ("mobile_swapped",  H(m_lon, m_lat, o_lat, o_lon)),
        ("order_swapped",   H(m_lat, m_lon, o_lon, o_lat)),
        ("both_swapped",    H(m_lon, m_lat, o_lon, o_lat)),
    ]
    candidates = [(m,d) for m,d in candidates if d is not None]
    if not candidates: return (None, None)
    mode, best = min(candidates, key=lambda x: x[1])
    try:
        dlat_deg = abs((o_lat or 0) - (m_lat or 0))
        dlon_deg = abs((o_lon or 0) - (m_lon or 0))
        if best > 50_000 and (dlat_deg + dlon_deg) < 0.5:
            best = H(m_lat, m_lon, o_lat, o_lon)
            mode = "normal-forced"
    except Exception:
        pass
    return (mode, best)

# ---------- ORS distance (cache/rate-limit) ----------
_ors_cache = {}
_ors_calls_window = deque()
_ORS_CACHE_TTL   = int(os.environ.get("ORS_CACHE_TTL", "180"))
_ORS_KEY_ROUND   = int(os.environ.get("ORS_KEY_ROUND", "4"))
_ORS_WIN_SECONDS = int(os.environ.get("ORS_WIN_SECONDS", "60"))
_ORS_MAX_CALLS   = int(os.environ.get("ORS_MAX_CALLS",   "8"))
_ORS_TIMEOUT     = float(os.environ.get("ORS_TIMEOUT", "10.0"))
_ORS_PROFILE     = os.environ.get("ORS_PROFILE", "driving-car")

def _ors_budget_ok(now_ts: float) -> bool:
    while _ors_calls_window and now_ts - _ors_calls_window[0] > _ORS_WIN_SECONDS:
        _ors_calls_window.popleft()
    return len(_ors_calls_window) < _ORS_MAX_CALLS

def ors_route_distance_m(start_lat, start_lon, end_lat, end_lon, api_key, profile=None, cache_ttl=None):
    if not api_key:
        raise RuntimeError("ORS_API_KEY kosong")
    profile = profile or _ORS_PROFILE
    cache_ttl = cache_ttl or _ORS_CACHE_TTL

    slat = round(float(start_lat), _ORS_KEY_ROUND)
    slon = round(float(start_lon), _ORS_KEY_ROUND)
    elat = round(float(end_lat),   _ORS_KEY_ROUND)
    elon = round(float(end_lon),   _ORS_KEY_ROUND)
    key = (slat, slon, elat, elon, profile)
    now = time.time()

    hit = _ors_cache.get(key)
    if hit and (now - hit[0] < cache_ttl):
        return hit[1]

    if not _ors_budget_ok(now):
        raise RuntimeError("ORS rate-limited (local budget)")

    url = f"https://api.openrouteservice.org/v2/directions/{profile}/geojson"
    headers = {"Authorization": api_key, "Content-Type": "application/json"}
    body = {"coordinates": [[float(slon), float(slat)], [float(elon), float(elat)]],
            "instructions": False}
    try:
        r = requests.post(url, headers=headers, json=body, timeout=_ORS_TIMEOUT)
        if r.status_code == 429:
            raise RuntimeError("ORS 429 Too Many Requests")
        r.raise_for_status()
        data = r.json()
        distance_m = float(data["features"][0]["properties"]["summary"]["distance"])
        _ors_cache[key] = (now, distance_m)
        _ors_calls_window.append(now)
        return distance_m
    except Exception as e:
        _ors_cache[key] = (now, None)
        raise RuntimeError(f"ORS error: {e}")

# ---------- Routes (sama seperti punyamu, tapi pakai import baru) ----------
@admin_bp.route("/login", methods=["GET", "POST"])
def login():
    # ... (isi sama persis dengan punyamu)
    from flask import request  # sudah di atas sih
    if request.method == "POST":
        email = (request.form.get("email") or "").strip().lower()
        password = request.form.get("password") or ""
        user = db.session.query(User).filter_by(email=email).first()
        if user and user.is_admin and user.check_password(password):
            session["admin_uid"] = user.id
            flash("Login berhasil", "success")
            next_url = request.args.get("next") or url_for("admin.orders")
            return redirect(next_url)
        flash("Email / password salah, atau bukan admin", "danger")
    return render_template("admin_login.html")

@admin_bp.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        name = (request.form.get("name") or "").strip()
        email = (request.form.get("email") or "").strip().lower()
        password = request.form.get("password") or ""

        if not name or not email or not password:
            flash("Semua field wajib diisi", "danger")
            return redirect(url_for("admin.register"))

        # cek apakah email sudah ada
        ex = db.session.query(User).filter_by(email=email).first()
        if ex:
            flash("Email sudah terdaftar", "danger")
            return redirect(url_for("admin.register"))

        # buat user admin
        u = User(name=name, email=email)
        u.set_password(password)
        u.is_admin = True
        db.session.add(u)
        db.session.commit()

        flash("Akun admin berhasil dibuat! Silakan login.", "success")
        return redirect(url_for("admin.login"))

    return render_template("admin_register.html")


@admin_bp.route("/logout")
def logout():
    session.pop("admin_uid", None)
    flash("Anda telah keluar", "info")
    return redirect(url_for("admin.login"))

@admin_bp.get("/debug/dist")
@login_required
def debug_dist():
    mob_id = current_app.config.get("DEFAULT_MOBIL_ID", "ID01")
    mob = latest_pos.get(mob_id) or {}
    m_lat, m_lon = _normalize_latlon(mob.get("lat"), mob.get("lon"))
    rows = db.session.query(Pesanan).order_by(desc(Pesanan.created_at)).limit(50).all()
    def H(a,b,c,d): return _hv_m(a,b,c,d)
    out = {
        "mobil_id": mob_id,
        "mobile_raw": {"lat": mob.get("lat"), "lon": mob.get("lon")},
        "mobile_norm": {"lat": m_lat, "lon": m_lon},
        "orders": []
    }
    for o in rows:
        o_lat, o_lon = _normalize_latlon(o.lat, o.lon)
        d_norm   = H(m_lat, m_lon, o_lat, o_lon)
        d_mswap  = H(m_lon, m_lat, o_lat, o_lon)
        d_oswap  = H(m_lat, m_lon, o_lon, o_lat)
        d_bswap  = H(m_lon, m_lat, o_lon, o_lat)
        candidates = [(d_norm, "normal"), (d_mswap, "mobile_swapped"),
                      (d_oswap, "order_swapped"), (d_bswap, "both_swapped")]
        candidates = [x for x in candidates if x[0] is not None]
        chosen = min(candidates, key=lambda x: x[0]) if candidates else (None, None)
        out["orders"].append({
            "order_id": o.id, "title": o.title,
            "order_raw":  {"lat": o.lat, "lon": o.lon},
            "order_norm": {"lat": o_lat, "lon": o_lon},
            "dists_m": {"normal": d_norm, "mobile_swapped": d_mswap,
                        "order_swapped": d_oswap, "both_swapped": d_bswap},
            "chosen_m": {"value": chosen[0], "mode": chosen[1]}
        })
    return current_app.response_class(json.dumps(out, ensure_ascii=False, indent=2),
                                      mimetype="application/json")

@admin_bp.route("/")
def home():
    return redirect(url_for("admin.orders"))

@admin_bp.route("/orders")
@login_required
def orders():
    status = request.args.get("status")
    q = db.session.query(Pesanan).order_by(desc(Pesanan.created_at))
    if status:
        q = q.filter(Pesanan.status == status)
    rows = q.all()

    mob_id = current_app.config.get("DEFAULT_MOBIL_ID", "ID01")
    mob = latest_pos.get(mob_id) or {}
    m_lat, m_lon = _normalize_latlon(mob.get("lat"), mob.get("lon"))

    view_rows = []
    api_key = current_app.config.get("ORS_API_KEY", "")
    MAX_ORS_CALLS_PER_REQUEST = int(os.environ.get("MAX_ORS_CALLS_PER_REQUEST", "3"))
    ors_calls_used = 0

    for o in rows:
        o_lat, o_lon = _normalize_latlon(o.lat, o.lon)
        dist_m = None
        mode = None
        use_ors = (
            m_lat is not None and m_lon is not None and
            o_lat is not None and o_lon is not None and
            bool(api_key) and
            (ors_calls_used < MAX_ORS_CALLS_PER_REQUEST) and
            (o.status == "diproses")
        )
        if use_ors:
            try:
                dist_m = ors_route_distance_m(m_lat, m_lon, o_lat, o_lon, api_key)
                mode = "ors"
                ors_calls_used += 1
            except RuntimeError as e:
                current_app.logger.info("ORS distance fallback for order %s: %s", o.id, e)
        if dist_m is None:
            mode, dist_m = _smart_distance(m_lat, m_lon, o_lat, o_lon)

        if mode and mode not in ("ors", "normal"):
            try:
                current_app.logger.warning(
                    "Order #%s jarak mode=%s. mob=(%.6f,%.6f) order=(%.6f,%.6f) jarak=%.2f m",
                    o.id, mode, (m_lat or 0.0), (m_lon or 0.0), (o_lat or 0.0), (o_lon or 0.0), (dist_m or -1.0)
                )
            except Exception:
                pass

        view_rows.append({
            "id": o.id,
            "title": o.title,
            "note": o.note,
            "lat": o_lat if o_lat is not None else o.lat,
            "lon": o_lon if o_lon is not None else o.lon,
            "status": o.status,
            "created_at": o.created_at,
            "created_wib": _fmt_wib(o.created_at),
            "user_name": o.user.name if o.user else "-",
            "jarak_m": round(dist_m, 2) if dist_m is not None else None,
        })
    return render_template("admin_orders.html", rows=view_rows, status=status)

@admin_bp.post("/orders/<int:order_id>/action")
@login_required
def order_action(order_id):
    action = request.form.get("action")
    o = db.session.get(Pesanan, order_id)
    if not o:
        flash("Pesanan tidak ditemukan", "danger")
        return redirect(url_for("admin.orders"))

    mob_id = current_app.config.get("DEFAULT_MOBIL_ID", "ID01")

    if action == "approve":
        o.status = "diproses"
        db.session.commit()

        mob = latest_pos.get(mob_id)
        api_key = current_app.config.get("ORS_API_KEY", "")

        goal_cmd = {
            "command": "set_goal",
            "goal": [float(o.lat), float(o.lon)],
            "order_id": o.id,
            "source": "admin",
            "command_id": f"goal_{o.id}_{int(time.time())}"
        }
        queue_cmd(mob_id, goal_cmd, publish_mqtt=True)

        if mob and api_key:
            try:
                pts = build_route_ors(
                    start_lat=float(mob.get("lat")),
                    start_lon=float(mob.get("lon")),
                    end_lat=float(o.lat),
                    end_lon=float(o.lon),
                    api_key=api_key,
                    profile="driving-car",
                    max_wp=80,
                )
                wp_cmd = {
                    "command": "set_waypoints",
                    "points": pts,
                    "order_id": o.id,
                    "source": "admin",
                    "command_id": f"wpts_{o.id}_{int(time.time())}"
                }
                queue_cmd(mob_id, wp_cmd, publish_mqtt=True)
                flash(f"Pesanan #{o.id} disetujui & rute dikirim ({len(pts)} WP).", "success")
            except Exception as e:
                flash(f"Rute ORS gagal: {e}. Goal saja dikirim.", "warning")
        else:
            flash("Posisi mobil belum ada atau ORS_API_KEY kosong. Mengirim goal saja.", "warning")
        return redirect(url_for("admin.orders"))

    elif action == "finish":
        o.status = "selesai"
        stop_cmd = {
            "command": "stop",
            "source": "admin",
            "order_id": o.id,
            "command_id": f"stop_{o.id}_{int(time.time())}"
        }
        queue_cmd(mob_id, stop_cmd, publish_mqtt=True)
        flash(f"Pesanan #{o.id} selesai. Perintah STOP dikirim ke mobil.", "info")

    elif action == "cancel":
        o.status = "batal"
        stop_cmd = {
            "command": "stop",
            "source": "admin",
            "order_id": o.id,
            "command_id": f"stop_{o.id}_{int(time.time())}"
        }
        queue_cmd(mob_id, stop_cmd, publish_mqtt=True)
        flash(f"Pesanan #{o.id} dibatalkan. Perintah STOP dikirim ke mobil.", "warning")

    elif action == "delete":
        db.session.delete(o)
        db.session.commit()
        flash("Pesanan dihapus", "warning")
        return redirect(url_for("admin.orders"))

    else:
        flash("Aksi tidak dikenal", "danger")
        return redirect(url_for("admin.orders"))

    db.session.commit()
    return redirect(url_for("admin.orders"))
