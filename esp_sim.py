import time
import json
import math
import random
from threading import Thread

import paho.mqtt.client as mqtt

# === Konfigurasi harus sama dengan ESP ===
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT   = 1883

MOBIL_ID = "ID01"
TOPIC_CMD = f"mobil/{MOBIL_ID}/command"
TOPIC_POS = f"mobil/{MOBIL_ID}/posisi"
TOPIC_ACK = f"mobil/{MOBIL_ID}/ack"
TOPIC_LWT = f"mobil/{MOBIL_ID}/status"

# Posisi awal (samakan dengan DEFAULT_LAT/LON di kode ESP)
lat = 5.2089
lon = 97.0749

# State sederhana mirip firmware
waypoints = []
goal = None
current_index = 0
status = "stop"

client = None
running = True


# ========= Util geodesi sederhana =========
EARTH_R_M = 6371000.0

def haversine_m(lat1, lon1, lat2, lon2):
    from math import radians, sin, cos, sqrt, atan2
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    la1  = radians(lat1)
    la2  = radians(lat2)
    s = sin(dlat/2.0)**2 + cos(la1)*cos(la2)*sin(dlon/2.0)**2
    c = 2.0 * atan2(sqrt(s), sqrt(1.0 - s))
    return EARTH_R_M * c


def move_towards(lat1, lon1, lat2, lon2, step_m=0.5):
    """Gerak kecil menuju target (buat simulasi saja)."""
    dist = haversine_m(lat1, lon1, lat2, lon2)
    if dist < 0.1 or step_m <= 0:
        return lat2, lon2, 0.0

    # rasio langkah
    r = step_m / dist
    new_lat = lat1 + (lat2 - lat1) * r
    new_lon = lon1 + (lon2 - lon1) * r
    return new_lat, new_lon, dist


# ========= MQTT callbacks =========
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("[SIM] MQTT connected")
        client.subscribe(TOPIC_CMD)
        # status online
        client.publish(TOPIC_LWT, "online", retain=True)
    else:
        print("[SIM] MQTT connect failed rc=", rc)


def on_message(client, userdata, msg):
    global waypoints, goal, current_index, status

    print(f"[SIM] CMD topic={msg.topic} payload={msg.payload.decode()}")
    try:
        data = json.loads(msg.payload.decode())
    except Exception as e:
        print("[SIM] Bad JSON:", e)
        return

    cmd = data.get("command") or data.get("cmd")
    pts = data.get("points") or data.get("waypoints") or data.get("wps")

    if cmd == "set_waypoints":
        if isinstance(pts, list) and pts:
            waypoints = pts
            current_index = 0
            goal = waypoints[-1]
            status = "maju"
            print("[SIM] Set waypoints:", waypoints)
        else:
            print("[SIM] Invalid points for set_waypoints")

    elif cmd in ("set_goal", "goal"):
        g = data.get("goal") or data.get("target")
        if isinstance(g, list) and len(g) == 2:
            goal = g
            waypoints = [g]
            current_index = 0
            status = "maju"
            print("[SIM] Set goal:", goal)
        else:
            print("[SIM] Invalid goal")

    elif cmd in ("stop", "halt"):
        waypoints = []
        goal = None
        current_index = 0
        status = "stop"
        print("[SIM] STOP")

    # kirim ACK ke server
    cid = data.get("command_id") or data.get("id") or data.get("cid")
    if cid:
        ack = {"ack": cid, "ok": True, "sim": True}
        client.publish(TOPIC_ACK, json.dumps(ack))
        print("[SIM] ACK sent:", ack)


def on_disconnect(client, userdata, rc):
    print("[SIM] MQTT disconnected rc=", rc)


# ========= Thread publish posisi =========
def loop_publish():
    global lat, lon, current_index, status

    last_pub = 0

    while running:
        now = time.time()
        if now - last_pub >= 0.8:  # mirip PUB_INTERVAL_MS = 800 ms
            last_pub = now

            next_target = None
            speed_mps = 0.0

            if 0 <= current_index < len(waypoints):
                t_lat, t_lon = waypoints[current_index]
                t_lat = float(t_lat)
                t_lon = float(t_lon)
                next_target = [t_lat, t_lon]

                # Gerak pelan menuju target
                new_lat, new_lon, dist = move_towards(lat, lon, t_lat, t_lon, step_m=0.5)
                speed_mps = 0.5
                lat = new_lat
                lon = new_lon

                # Sudah dekat → pindah ke waypoint berikutnya
                if dist < 1.0:  # REACH_RADIUS_M
                    current_index += 1
                    print("[SIM] Reached waypoint, next index:", current_index)
                    if current_index >= len(waypoints):
                        status = "stop"
                else:
                    status = "maju"
            else:
                status = "stop"

            # Biar mirip payload dari ESP kamu:
            payload = {
                "mobil_id": MOBIL_ID,
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "heading": 0.0,
                "speed_mps": round(speed_mps, 2),
                "status": status,
                "tujuan": next_target,
                "bearing": None,
                "delta_deg": None,
                "arah_belok": None,
                "speed_pct": 50,
                "us_dist_cm": None,
                "obstacle": "clear",
                "wiggle_active": False,
                "wiggle_count": 0,
            }
            if goal:
                payload["goal"] = goal

            try:
                client.publish(TOPIC_POS, json.dumps(payload), retain=True)
                # print("[SIM] POS:", payload)
            except Exception as e:
                print("[SIM] publish error:", e)

        time.sleep(0.05)


def main():
    global client, running

    client = mqtt.Client(client_id=f"esp-sim-{MOBIL_ID}")
    client.on_connect = on_connect
    client.on_message = on_message
    client.on_disconnect = on_disconnect

    # LWT seperti di ESP
    client.will_set(TOPIC_LWT, "offline", retain=True)

    print("[SIM] Connecting to broker...")
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=30)

    # Start thread publish
    t = Thread(target=loop_publish, daemon=True)
    t.start()

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n[SIM] Stopping...")
    finally:
        running = False
        client.disconnect()


if __name__ == "__main__":
    main()
