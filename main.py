import xmlrpc.client
from xmlrpc.server import SimpleXMLRPCServer
import threading
import json
import time
import socket

socket.setdefaulttimeout(3.0)

nodes_lock = threading.Lock()
MY_NAME = "Rebanto Nath"

BIND_IP = "0.0.0.0"
ADVERTISE_IP = "141.165.50.134"

PORT = 6363
PARTNER_IPS = ["141.165.50.173"]

STALE_AFTER = 30
PURGE_AFTER = 120

FANOUT = 2

live_nodes = {}

def get_next_n_targets(n):
    current_time = time.time()
    with nodes_lock:
        all_names = [
            name for name, info in live_nodes.items()
            if current_time - info["timestamp"] < STALE_AFTER
        ]

        if MY_NAME not in all_names:
            all_names.append(MY_NAME)

        sorted_names = sorted(all_names)
        my_index = sorted_names.index(MY_NAME)

        targets = []
        others_available = len(sorted_names) - 1
        if others_available <= 0:
            return targets

        for step in range(1, n + 1):
            idx = (my_index + step) % len(sorted_names)
            name = sorted_names[idx]
            if name == MY_NAME:
                continue
            targets.append((name, live_nodes[name]["ip_address"]))

        return targets

def call_heartbeat(ip_address, json_payload):
    proxy = xmlrpc.client.ServerProxy(f"http://{ip_address}:{PORT}")
    try:
        return proxy.heartbeat(json_payload)
    finally:
        proxy("close")

def propagate_heartbeat(next_node_name, next_node_ip, json_payload, student_name):
    try:
        print(f"[server] propagating heartbeat for {student_name} -> next node: {next_node_name} ({next_node_ip})\n")
        call_heartbeat(next_node_ip, json_payload)
    except Exception as propagation_error:
        print(f"[server] Failed to propagate to {next_node_name}: {propagation_error}")

def heartbeat_receiver(json_payload):
    try:
        data = json.loads(json_payload)
        student_name = data.get("student_name")
        timestamp = data.get("timestamp")
        ip_address = data.get("ip_address")

        if not student_name or not timestamp or not ip_address:
            print("[server] rejected: missing student_name or timestamp or ip_address.")
            return 1

        current_time = time.time()

        if timestamp > current_time + 300:
            print(f"[server] rejected: future timestamp from {student_name} (Diff: {timestamp - current_time:.2f}s).")
            return 1

        if current_time - timestamp > 30:
            print(f"[server] dropped: heartbeat from {student_name} is stale (age: {current_time - timestamp:.2f}s).")
            return 1

        with nodes_lock:
            is_new_data = student_name not in live_nodes or timestamp > live_nodes[student_name]["timestamp"]

            live_nodes[student_name] = {"timestamp": timestamp, "ip_address": ip_address}

            purge_cutoff = current_time - PURGE_AFTER
            dead = [name for name, info in live_nodes.items() if info["timestamp"] < purge_cutoff]
            for name in dead:
                del live_nodes[name]

            active_count = sum(1 for node in live_nodes.values() if current_time - node["timestamp"] < STALE_AFTER)

            print(f"[server] received heartbeat from {student_name}. there are {active_count} live nodes.")
            print(f"[server] active nodes: {list(live_nodes.keys())}\n")

        if is_new_data:
            targets = get_next_n_targets(FANOUT)
            for next_node_name, next_node_ip in targets:
                threading.Thread(
                    target=propagate_heartbeat,
                    args=(next_node_name, next_node_ip, json_payload, student_name),
                    daemon=True
                ).start()

        return 0

    except Exception as e:
        print(f"[server] error processing heartbeat: {e}")
        return 1

def start_server():
    server = SimpleXMLRPCServer((BIND_IP, PORT), allow_none=True)
    server.register_function(heartbeat_receiver, "heartbeat")
    print(f"[server] listening on {BIND_IP}:{PORT}")
    server.serve_forever()

def start_client():
    while True:
        payload = {
            "student_name": MY_NAME,
            "timestamp": int(time.time()),
            "ip_address": ADVERTISE_IP
        }

        json_payload = json.dumps(payload)

        targets = get_next_n_targets(FANOUT)
        target_ips = [ip for _, ip in targets] if targets else PARTNER_IPS

        for ip in target_ips:
            if not ip:
                continue
            try:
                response = call_heartbeat(ip, json_payload)
                print(f"[client] Sent heartbeat to {ip}. Response: {response}")
            except Exception as e:
                print(f"[client] could not connect to {ip}")

        time.sleep(10)

if __name__ == "__main__":
    server_thread = threading.Thread(target=start_server, daemon=True)
    server_thread.start()

    time.sleep(1)

    start_client()
