import os
import time
import threading
import requests
from flask import Flask, request, jsonify
import json

app = Flask(__name__)

NODE_ID = int(os.environ.get("NODE_ID"))
NODES_RAW = os.environ.get("NODES_LIST").split(",")
ALL_NODES = {i+1: addr for i, addr in enumerate(NODES_RAW)}

current_leader = 3  
is_leader = (NODE_ID == current_leader)
db_file = f"database_node_{NODE_ID}.json"

if not os.path.exists(db_file):
    with open(db_file, "w") as f:
        f.write("{}")

def read_db():
    with open(db_file, "r") as f:
        return json.load(f)

def write_db(data):
    with open(db_file, "w") as f:
        json.dump(data, f, indent=4)

@app.route('/data', methods=['POST'])
def save_data():
    global is_leader
    if not is_leader:
        return jsonify({"error": f"No soy el líder. El líder es el Nodo {current_leader}"}), 400

    payload = request.json
    key = payload.get("key")
    value = payload.get("value")

    db = read_db()
    db[key] = value
    write_db(db)

    for peer_id, addr in ALL_NODES.items():
        if peer_id != NODE_ID:
            try:
                requests.post(f"http://{addr}/replicate", json={"key": key, "value": value}, timeout=1)
            except requests.exceptions.RequestException:
                print(f"[Replicación] Nodo {peer_id} inaccesible.")

    return jsonify({"status": "Datos guardados y replicados con éxito"}), 200

@app.route('/replicate', methods=['POST'])
def replicate_data():
    payload = request.json
    key = payload.get("key")
    value = payload.get("value")

    db = read_db()
    db[key] = value
    write_db(db)
    print(f"[Consistencia] Registro Sincronizado: {key} -> {value}")
    return jsonify({"status": "Replicado"}), 200

@app.route('/data', methods=['GET'])
def get_data():
    return jsonify(read_db()), 200

@app.route('/ping', methods=['GET'])
def ping():
    return "pong", 200

@app.route('/election', methods=['POST'])
def election():
    return jsonify({"status": "OK"}), 200

@app.route('/coordinator', methods=['POST'])
def coordinator():
    global current_leader, is_leader
    payload = request.json
    current_leader = payload.get("leader")
    is_leader = (NODE_ID == current_leader)
    print(f"[Consenso] Nuevo líder coordinado: Nodo {current_leader}")
    return jsonify({"status": "Aceptado"}), 200

def start_election():
    global current_leader, is_leader
    print(f"[Elección] Nodo {NODE_ID} inicia un proceso de elección...")
    
    higher_nodes_responded = False
    for peer_id, addr in ALL_NODES.items():
        if peer_id > NODE_ID:
            try:
                res = requests.post(f"http://{addr}/election", timeout=1)
                if res.status_code == 200:
                    higher_nodes_responded = True
            except requests.exceptions.RequestException:
                pass

    if not higher_nodes_responded:
        print(f"[Elección] Nodo {NODE_ID} se proclama nuevo Líder!")
        current_leader = NODE_ID
        is_leader = True
        for peer_id, addr in ALL_NODES.items():
            if peer_id != NODE_ID:
                try:
                    requests.post(f"http://{addr}/coordinator", json={"leader": NODE_ID}, timeout=1)
                except requests.exceptions.RequestException:
                    pass

def heartbeat_monitor():
    global current_leader, is_leader
    while True:
        time.sleep(3)  
        if not is_leader:
            leader_addr = ALL_NODES.get(current_leader)
            try:
                requests.get(f"http://{leader_addr}/ping", timeout=1)
            except requests.exceptions.RequestException:
                print(f"[Fallo] Se detectó la caída del Líder (Nodo {current_leader})")
                start_election()

threading.Thread(target=heartbeat_monitor, daemon=True).start()

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)