import time
import random
import threading
import queue
from models import hdfs_state, topic_alertes, topic_ordres

def monitor_agent():
    """L'Agent Moniteur : Kay-ra9eb Traffic w kay-generi l'Alertes automatiquement"""
    while True:
        for fichier, stats in list(hdfs_state.items()):
            # L'Algorithme dyal l'Traffic Aléatoire (Simulation Automatique SARI3A)
            chance = random.randint(1, 100)
            
            # Tll3na l'i7timalat bach l'Action t-ban b zerba nhar l'Soutenance:
            # 20% Buzz | 20% Gel | 40% Normal | 20% Kay-b9a kima kan
            if chance <= 20:
                stats["forced_state"] = "HOT"
            elif chance <= 40:
                stats["forced_state"] = "COLD"
            elif chance <= 80:
                stats["forced_state"] = "NORMAL"

            # Application dyal l'Traffic 3la 7ssab l'état
            if stats["forced_state"] == "HOT":
                stats["acces_actuel"] = random.randint(450, 600)  # L'Graphe ghadi y-tir l'sma hna!
            elif stats["forced_state"] == "COLD":
                stats["acces_actuel"] = random.randint(0, 5)      # L'Graphe ghadi y-hbet l 0
            else:
                stats["acces_actuel"] = random.randint(10, 40)    # L'état l-3adi

            # L'Intelligence de Détection
            if stats["acces_actuel"] > 300:
                topic_alertes.put({"fichier": fichier, "alerte": "HOT_DATA"})
            elif stats["acces_actuel"] < 10:
                topic_alertes.put({"fichier": fichier, "alerte": "COLD_DATA"})
        
        time.sleep(2)

def decision_agent():
    """L'Agent Décisionnel : Kay-akhod l'Ordre"""
    while True:
        try:
            alerte = topic_alertes.get(timeout=1)
            fichier = alerte["fichier"]
            type_alerte = alerte["alerte"]
            
            if type_alerte == "HOT_DATA":
                topic_ordres.put({"fichier": fichier, "facteur": 5})
            elif type_alerte == "COLD_DATA":
                topic_ordres.put({"fichier": fichier, "facteur": 2})
        except queue.Empty:
            pass

def execution_agent():
    """L'Agent d'Exécution : Kay-beddel l'Metadata"""
    while True:
        try:
            ordre = topic_ordres.get(timeout=1)
            fichier = ordre["fichier"]
            facteur = ordre["facteur"]
            
            if fichier in hdfs_state:
                hdfs_state[fichier]["facteur_replication"] = facteur
        except queue.Empty:
            pass

def start_agents():
    """Fonction bach n-lanciou ga3 les Threads b dqa we7da"""
    threading.Thread(target=monitor_agent, daemon=True).start()
    threading.Thread(target=decision_agent, daemon=True).start()
    threading.Thread(target=execution_agent, daemon=True).start()