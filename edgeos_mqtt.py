import ssl
import json
import time
import logging
import requests
import urllib3
import sys
import re
import os
import threading
import time

import paho.mqtt.publish as publish
import paho.mqtt.client as mqtt
from websocket import create_connection
from datetime import timedelta

# Suppress SSL warnings
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Logging setup
logging.basicConfig(level=logging.WARNING, format='%(asctime)s - %(levelname)s - %(message)s')

# Config
EDGEOS_HOST = "https://192.168.2.1"
USERNAME = "HA"
PASSWORD = "pj3NoqyHw2wzAOjj16xB!"
MQTT_HOST = "192.168.2.10"
MQTT_PORT = 1883
VERIFY_SSL = False
MQTT_AUTH = {'username': 'mqtt_user', 'password': 'pj3NoqyHw2wzAOjj16xB!'}

BASE_TOPIC = "edgeos/system"
INTERFACE_TOPIC = "edgeos/interface"
def safe_json_parse(payload):
    try:
        obj = json.loads(payload)
        return obj
    except json.JSONDecodeError as e:
        if "Extra data" in str(e):
            logging.warning(f"Discarded multi-object payload: {e}")
        else:
            logging.warning(f"JSON decode failed: {e}")
        return None
        
def publish_discoveries(client):
    edgeos_device = {
        "identifiers": ["edgeos_device"],
        "name": "EdgeOS",
        "manufacturer": "Ubiquiti",
        "model": "EdgeRouter",
        "sw_version": "v2.1.9"
    }

    # System-level sensors
    system_sensors = [
        {
            "sensor_id": "edgeos_cpu_load",
            "name": "EdgeOS CPU Load",
            "state_topic": "edgeos/system/cpu",
            "unit": "%",
        },
        {
            "sensor_id": "edgeos_ram",
            "name": "EdgeOS RAM Usage",
            "state_topic": "edgeos/system/ram",
            "unit": "%",
        },
        {
            "sensor_id": "edgeos_uptime",
            "name": "EdgeOS Uptime",
            "state_topic": "edgeos/system/uptime",
            "unit": "s",
            "device_class": "duration",
        }
    ]

    # Interface-level sensors
    interfaces = ["eth0", "eth1", "eth2", "eth3", "eth4", "switch0"]
    metrics = [
        ("rx_bytes", "RX Bytes", "B", "data_size"),
        ("tx_bytes", "TX Bytes", "B", "data_size"),
        ("rx_bps", "RX Bandwidth", "bps", None),
        ("tx_bps", "TX Bandwidth", "bps", None),
        ("rx_packets", "RX Packets", None, None),
        ("tx_packets", "TX Packets", None, None)
    ]

    # Publish system sensors
    for sensor in system_sensors:
        payload = {
            "name": sensor["name"],
            "state_topic": sensor["state_topic"],
            "unique_id": sensor["sensor_id"],
            "unit_of_measurement": sensor.get("unit"),
            "availability_topic": "edgeos/status",
            "device": edgeos_device
        }
        if "device_class" in sensor:
            payload["device_class"] = sensor["device_class"]

        topic = f"homeassistant/sensor/{sensor['sensor_id']}/config"
        client.publish(topic, json.dumps(payload), retain=True)

    # Publish interface sensors
    for iface in interfaces:
        for metric_key, metric_name, unit, device_class in metrics:
            sensor_id = f"edgeos_{iface}_{metric_key}"
            state_topic = f"edgeos/interface/{iface}/{metric_key}"
            payload = {
                "name": f"{iface} {metric_name}",
                "state_topic": state_topic,
                "unique_id": sensor_id,
                "availability_topic": "edgeos/status",
                "device": edgeos_device
            }
            if unit:
                payload["unit_of_measurement"] = unit
            if device_class:
                payload["device_class"] = device_class

            config_topic = f"homeassistant/sensor/{sensor_id}/config"
            client.publish(config_topic, json.dumps(payload), retain=True)
     
def connect_MQTT():
    try:
        client = mqtt.Client()
        client.username_pw_set(MQTT_AUTH['username'], MQTT_AUTH['password'])
        client.connect(MQTT_HOST, MQTT_PORT, 60)
        return client
    except Exception as e:
        logging.error(f"MQTT connection failed: {e}")
        return None

# Step 1: Login and get session
def login():
    session = requests.Session()
    session.verify = VERIFY_SSL
    session.headers.update({
        "Content-Type": "application/x-www-form-urlencoded",
        "X-Requested-With": "XMLHttpRequest"
    })
    resp = session.post(f"{EDGEOS_HOST}/", data={"username": USERNAME, "password": PASSWORD})
    phpsessid = session.cookies.get_dict().get("PHPSESSID")
    if not phpsessid:
        logging.error("Login failed: No PHPSESSID returned.")
        return None, None
    return session, phpsessid

# Step 2: Get session ID and metadata
def get_session_data(session):
    resp = session.get(f"{EDGEOS_HOST}/api/edge/get.json")
    if not resp.ok:
        logging.error("Failed to retrieve session data.")
        return None, None
    data = resp.json()
#    logging.info(f"Data: {json.dumps(data, indent=4)}\n\n")
    session_id = data.get("SESSION_ID")
    if not session_id:
        logging.error("SESSION_ID missing in response.")
        return None, None
    hostname = data.get("GET", {}).get("system", {}).get("host-name")
    return session_id, hostname

# Step 3: Connect to WebSocket
def connect_websocket(phpsessid, session_id):
    headers = {
        "Origin": EDGEOS_HOST,
        "Referer": f"{EDGEOS_HOST}/",
        "User-Agent": "Mozilla/5.0"
    }
    try:
        ws = create_connection(
            f"{EDGEOS_HOST.replace('https', 'wss')}/ws/stats",
            cookie=f"PHPSESSID={phpsessid}",
            header=[f"{k}: {v}" for k, v in headers.items()],
            sslopt={"cert_reqs": ssl.CERT_NONE, "check_hostname": False}
        )
        subscribe_payload = {
            "SUBSCRIBE": [{"name": "interfaces"},{"name": "system-stats"}],
            "UNSUBSCRIBE": [],
            "SESSION_ID": session_id
        }
        framed = f"{len(json.dumps(subscribe_payload))}\n{json.dumps(subscribe_payload)}"
        ws.send(framed)
 #       logging.info(f"Framed: {framed}")
        return ws
    except Exception as e:
        logging.error(f"WebSocket connection failed: {e}")
        return None

# Step 4: Receive telemetry
def extract_json_blocks(msg):
    blocks = []
    brace_depth = 0
    buffer = ""
    for i, char in enumerate(msg):
         if char == '{':
            brace_depth += 1
         if brace_depth > 0:
            buffer = buffer+char
         if char == '}':
            brace_depth -= 1
            if brace_depth == 0:
                blocks.append(buffer)
                buffer=""
    return blocks



def receive_stats(ws, client):
    global BASE_TOPIC, INTERFACE_TOPIC

    metrics_to_publish = [
        "rx_bytes", "tx_bytes", "rx_bps", "tx_bps",
        "rx_packets", "tx_packets", "rx_errors", "tx_errors",
        "rx_dropped", "tx_dropped", "multicast"
    ]
    top_level_metrics = ["up", "l1up", "mac", "mtu", "autoneg", "duplex", "speed"]

    # Optional: set a timeout to avoid hanging indefinitely
    ws.settimeout(30)

    while True:
        try:
            msg = ws.recv()
            logging.debug(f"Payload Total: {msg}")
            json_blocks = extract_json_blocks(msg)
            for payload in json_blocks:
                logging.debug(f"Payload Block: {payload}")
                processmessageblock(payload, client)
        except Exception as e:
            logging.error(f"WebSocket telemetry failed: {e}")
            return "WebSocket telemetry failed"

def processmessageblock(json_payload, client):
    global BASE_TOPIC, INTERFACE_TOPIC

    parsed = safe_json_parse(json_payload)
    if not parsed:
        return  # Skip malformed or multi-object payloads
    logging.debug(f"Parsed Total: {parsed}")
    # System stats
    if (sysstats := parsed.get("system-stats")):
        publish_metrics(client, BASE_TOPIC + "/cpu", sysstats.get("cpu"))
        publish_metrics(client, BASE_TOPIC + "/mem", sysstats.get("mem"))
        publish_metrics(client, BASE_TOPIC + "/uptime", sysstats.get("uptime"))

    # Interface stats
    if (interfacestats := parsed.get("interfaces")):
        for iface, details in interfacestats.items():
            # Top-level attributes
            for attr in ["up", "l1up", "mac", "mtu", "autoneg", "duplex", "speed"]:
                value = details.get(attr)
                if value is not None:
                    publish_metrics(client, f"{INTERFACE_TOPIC}/{iface}/{attr}", value)
                    logging.info(f"iface: {iface}   attr: {attr}  value: {value}")
               
            # IP addresses
            addresses = details.get("addresses", [])
            for i, addr in enumerate(addresses):
                if "/" in addr:
                    ip, cidr = addr.split("/", 1)
                    publish_metrics(client, f"{INTERFACE_TOPIC}/{iface}/address/{i}/ip", ip)
                    publish_metrics(client, f"{INTERFACE_TOPIC}/{iface}/address/{i}/cidr", cidr)
                else:
                    publish_metrics(client, f"{INTERFACE_TOPIC}/{iface}/address/{i}", addr)

            # Stats block
            stats = details.get("stats", {})
            for metric in [
                "rx_bytes", "tx_bytes", "rx_bps", "tx_bps",
                "rx_packets", "tx_packets", "rx_errors", "tx_errors",
                "rx_dropped", "tx_dropped", "multicast"
            ]:
                value = stats.get(metric)
                if value is not None:
                    publish_metrics(client, f"{INTERFACE_TOPIC}/{iface}/{metric}", value)
                    logging.debug(f"iface: {iface}   metric: {metric}  to: {INTERFACE_TOPIC}/{iface}/{metric} value: {value}")
  
 
def publish_metrics(client, topic, payload):
    if payload is None or payload == {}:
        return

    # Convert payload to string if needed
    if isinstance(payload, (int, float)):
        payload = str(payload)
    # Publish to MQTT
    client.publish(topic, payload, retain=True)
    # Optional: log for debugging
    logging.info(f"Published → {topic}: {payload}")


def websocket_keepalive(ws, interval=30):
    def run():
        while True:
            time.sleep(interval)
            try:
                ws.send(json.dumps({"type": "ping"}))
            except Exception as e:
                logging.warning(f"Keepalive failed: {e}")
                break
    thread = threading.Thread(target=run, daemon=True)
    thread.start()

# Main execution
def main():
    if os.path.exists("/config/edgeos.disabled"):
        logging.info("Telemetry disabled via kill file.")
        return
		
    published_metadata = False
    client = None
    while True:
        if client is None or not client.is_connected():
           logging.warning("MQTT disconnected or not initialized—connecting...")
           client = connect_MQTT()
           if not client:
               logging.error("MQTT connection failed.")
               time.sleep(10)
               continue
        session, phpsessid = login()
        if not session:
            logging.warning("Edge Login failed")
            time.sleep(10)
            continue

        session_id, hostname = get_session_data(session)
        if not session_id:
            logging.warning("Edge Login failed")
            time.sleep(10)
            continue

        ws = connect_websocket(phpsessid, session_id)
        if not ws:
            logging.warning("Can't connect websocket")
            time.sleep(10)
            continue

        # Publish metadata once
        if not published_metadata:
            client.publish("edgeos/status", "online", retain=True)
            client.publish("edgeos/system/hostname", hostname, retain=True)
            published_metadata = True
            publish_discoveries(client)
  
        try:
            receive_stats(ws, client)
        except Exception as e:
            logging.warning(f"Telemetry loop failed: {e}")
        finally:
            try:
                ws.close()
            except:
                pass
            time.sleep(10)

    client.publish("edgeos/status", "offline", retain=True)
    client.disconnect()
if __name__ == "__main__":
    main()
