from flask import Flask, render_template, jsonify, request
from models import hdfs_state, cluster_config
from agents import start_agents

app = Flask(__name__)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/state')
def get_state():
    return jsonify({"hdfs": hdfs_state, "config": cluster_config})

@app.route('/api/update_nodes', methods=['POST'])
def update_nodes():
    data = request.json
    cluster_config["num_nodes"] = int(data.get("num_nodes", 7))
    return jsonify({"status": "success"})

@app.route('/api/add_file', methods=['POST'])
def add_file():
    data = request.json
    nom_fichier = data.get("nom_fichier")
    if nom_fichier and nom_fichier not in hdfs_state:
        # Fichier jdid kay-bda b 3 copies w trafic 3adi
        hdfs_state[nom_fichier] = {"acces_actuel": 0, "facteur_replication": 3, "forced_state": "NORMAL"}
    return jsonify({"status": "success"})

if __name__ == '__main__':
    # Kan-demarriw les agents d'abord
    start_agents()
    # 3ad kan-lanciou l'serveur Web
    app.run(debug=True, port=5000)