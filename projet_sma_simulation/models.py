import queue

# La Base de Données Simulée (État de HDFS)
hdfs_state = {
    "/data/clients.csv": {"acces_actuel": 20, "facteur_replication": 3, "forced_state": "NORMAL"},
    "/data/archives_2023.zip": {"acces_actuel": 5, "facteur_replication": 3, "forced_state": "NORMAL"}
}

# Configuration dyal l'Cluster (Nombre de DataNodes)
cluster_config = {
    "num_nodes": 7
}

# Simulation dyal Apache Kafka (Files d'attente f la RAM)
topic_alertes = queue.Queue()
topic_ordres = queue.Queue()