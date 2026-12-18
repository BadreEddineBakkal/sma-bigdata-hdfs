import json
from kafka import KafkaConsumer, KafkaProducer
from hdfs import InsecureClient
import config

class AgentDecision:
    def __init__(self):
        # Connexion au NameNode HDFS
        self.hdfs_client = InsecureClient(config.HDFS_URL, user=config.HDFS_USER)
        
        self.consumer = KafkaConsumer(
            config.KAFKA_TOPIC_ANALYSE,
            bootstrap_servers=config.KAFKA_BROKER,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("[DÉCISION] Agent prêt et connecté à l'environnement HDFS...")

    def obtenir_replication_actuelle(self, fichier):
        """Récupère le facteur de réplication actuel depuis les métadonnées HDFS."""
        try:
            status = self.hdfs_client.status(f"/{fichier}", strict=False)
            return status['replication'] if status else 2
        except:
            return 2 # Valeur par défaut en cas d'erreur de connexion

    def demarrer(self):
        print("\n[DÉCISION] SYSTÈME DÉMARRÉ (TEMPS RÉEL)")
        try:
            for msg in self.consumer:
                analyse = msg.value 
                decisions = {}

                for fichier, statut in analyse.items():
                    rep_actuelle = self.obtenir_replication_actuelle(fichier)
                    
                    # Logique de détermination de la nouvelle réplication
                    if statut == "VERY_HOT": rep = min(rep_actuelle + 2, 5)
                    elif statut == "HOT": rep = min(rep_actuelle + 1, 4)
                    elif statut == "COLD": rep = max(rep_actuelle - 1, 2)
                    elif statut == "VERY_COLD": rep = 1
                    else: rep = rep_actuelle

                    if rep != rep_actuelle:
                        decisions[fichier] = rep
                        print(f"[DÉCISION] {fichier} : {rep_actuelle} -> {rep} copies")

                if decisions:
                    self.producer.send(config.KAFKA_TOPIC_DECISIONS, decisions)
                    
        except KeyboardInterrupt:
            print("\n[DÉCISION] SYSTÈME ARRÊTÉ PROPREMENT")

if __name__ == "__main__":
    agent = AgentDecision()
    agent.demarrer()