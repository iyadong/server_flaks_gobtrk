# mqtt_bridge.py
import os, json, time, threading, sys, logging
from collections import defaultdict, deque
import paho.mqtt.client as mqtt

# ========= Logger =========
logger = logging.getLogger("mqtt_bridge")
if not logger.handlers:
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(h)
logger.setLevel(logging.DEBUG)

# ========= State yang dipakai bersama =========
latest_pos = {}                          # {mobil_id: payload_telemetri_terbaru}
cmd_queue = defaultdict(lambda: deque(maxlen=100))
lock = threading.Lock()

# ========= Konfigurasi MQTT =========
MQTT_BROKER = os.environ.get("MQTT_BROKER", "broker.hivemq.com")
MQTT_PORT   = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_USER   = os.environ.get("MQTT_USER", "") or None
MQTT_PASS   = os.environ.get("MQTT_PASS", "") or None
MQTT_KEEPALIVE = 30

MQTT_TOPIC_POS = "mobil/+/posisi"
MQTT_TOPIC_ACK = "mobil/+/ack"
MQTT_TOPIC_STATUS = "mobil/+/status"

def mqtt_topic_cmd(mobil_id: str) -> str:
    return f"mobil/{mobil_id}/command"

# ========= Callback hook ke aplikasi (untuk WS broadcast) =========
on_pos_callback = None
def set_on_pos_callback(cb):
    """Daftarkan callback yang akan dipanggil setiap ada payload posisi masuk."""
    global on_pos_callback
    on_pos_callback = cb
    logger.info("on_pos_callback registered: %s", cb)

# ========= MQTT client internal =========
_mqtt_client = None
_mqtt_started = False
_mqtt_lock = threading.Lock()

def _broadcast_pos(payload_dict, default_mobil_id="ID01"):
    """Simpan snapshot posisi terbaru, lalu panggil hook ke app untuk broadcast WS."""
    mid = str(payload_dict.get("mobil_id") or default_mobil_id)
    payload_dict["_ts"] = int(time.time())
    with lock:
        latest_pos[mid] = payload_dict
    logger.debug("POS store mobil=%s payload=%s", mid, payload_dict)
    if on_pos_callback:
        try:
            on_pos_callback(payload_dict)
        except Exception as e:
            logger.exception("on_pos_callback error: %s", e)

def _on_connect(client, userdata, flags, rc, properties=None):
    logger.info("MQTT connected rc=%s", rc)
    try:
        client.subscribe(MQTT_TOPIC_POS, qos=1)
        client.subscribe(MQTT_TOPIC_ACK, qos=1)
        client.subscribe(MQTT_TOPIC_STATUS, qos=0)
        logger.info("MQTT subscribed: %s %s %s", MQTT_TOPIC_POS, MQTT_TOPIC_ACK, MQTT_TOPIC_STATUS)
    except Exception as e:
        logger.exception("MQTT subscribe error: %s", e)

def _on_message(client, userdata, msg):
    topic = msg.topic
    payload = msg.payload
    try:
        parts = topic.split("/")
        if len(parts) >= 3 and parts[0] == "mobil":
            mobil_id = parts[1]
            kind = parts[2]
            if kind == "posisi":
                try:
                    data = json.loads(payload.decode("utf-8"))
                except Exception as e:
                    logger.error("POS JSON ERROR: %s (raw=%s)", e, payload)
                    return
                if "mobil_id" not in data:
                    data["mobil_id"] = mobil_id
                # Log ringkas lat/lon; payload lengkap di _broadcast_pos
                logger.debug("POS recv mobil=%s lat=%s lon=%s extras=%s",
                             mobil_id, data.get("lat"), data.get("lon"),
                             {k: v for k, v in data.items() if k not in ("mobil_id","lat","lon")})
                _broadcast_pos(data)
            elif kind == "ack":
                try:
                    d = json.loads(payload.decode("utf-8"))
                    logger.debug("ACK mobil=%s payload=%s", mobil_id, d)
                except Exception:
                    logger.debug("ACK RAW mobil=%s payload=%s", mobil_id, payload)
            elif kind == "status":
                logger.info("LWT %s -> %s", mobil_id, payload.decode('utf-8', 'ignore'))
    except Exception as e:
        logger.exception("on_message error: %s", e)

def _ensure_client():
    global _mqtt_client, _mqtt_started
    with _mqtt_lock:
        if _mqtt_started:
            return
        _mqtt_started = True
        cid = f"flask-bridge-{os.getpid()}"
        c = mqtt.Client(client_id=cid, protocol=mqtt.MQTTv311)
        if MQTT_USER:
            c.username_pw_set(MQTT_USER, MQTT_PASS or "")
        c.on_connect = _on_connect
        c.on_message = _on_message
        try:
            c.connect(MQTT_BROKER, MQTT_PORT, keepalive=MQTT_KEEPALIVE)
        except Exception as e:
            logger.exception("initial connect error: %s", e)
        c.loop_start()
        _mqtt_client = c
        logger.info("MQTT loop_start() OK (broker=%s port=%s)", MQTT_BROKER, MQTT_PORT)

def init_app(app=None):
    """Panggil ini sekali dari app.py untuk menyalakan MQTT loop."""
    _ensure_client()

def mqtt_publish(topic: str, data: str, qos: int = 1, retain: bool = False):
    if not _mqtt_client:
        raise RuntimeError("MQTT not started")
    logger.debug("MQTT publish topic=%s qos=%s retain=%s payload=%s", topic, qos, retain, data)
    res = _mqtt_client.publish(topic, data, qos=qos, retain=retain)
    return res
