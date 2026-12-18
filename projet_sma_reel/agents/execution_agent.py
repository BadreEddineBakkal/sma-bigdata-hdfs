import json
import subprocess
from kafka import KafkaConsumer
import config

class AgentExecution:
    def __init__(self):
        self.consumer = KafkaConsumer(
            config.KAFKA_TOPIC_DECISIONS,
            bootstrap_servers=config.KAFKA_BROKER,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        self.compteur_cycles = 0
        print("[EXÉCUTION] Agent prêt. En attente des ordres de réplication...")

    def changer_replication(self, fichier, rep):
        """Exécute la commande HDFS native pour modifier le facteur de réplication."""
        commande = ["hdfs", "dfs", "-setrep", str(rep), fichier]
        try:
            subprocess.run(commande, check=True, capture_output=True)
            print(f"✅ [HADOOP] Réplication du fichier {fichier} mise à jour vers {rep}")
        except subprocess.CalledProcessError as e:
            print(f"❌ [ERREUR HDFS] Échec de la modification de la réplication : {e.stderr}")

    def lancer_balancer(self):
        """Lance l'outil d'équilibrage de charge natif de Hadoop."""
        print("⚖️ [HADOOP] Lancement de l'outil HDFS Balancer...")
        try:
            # Lancement en arrière-plan pour ne pas bloquer l'agent (Popen)
            subprocess.Popen(["hdfs", "balancer", "-threshold", "10"])
        except Exception as e:
            print(f"❌ [ERREUR BALANCER] {e}")

    def demarrer(self):
        print("\n[EXÉCUTION] SYSTÈME DÉMARRÉ (TEMPS RÉEL)")
        try:
            for msg in self.consumer:
                decisions = msg.value 
                
                if not decisions:
                    continue

                print(f"\n[EXÉCUTION] Nouvelles directives reçues : {decisions}")
                
                # Application des ordres de réplication
                for fichier, rep in decisions.items():
                    self.changer_replication(fichier, rep)
                
                # Déclenchement du Balancer tous les 5 cycles d'exécution
                self.compteur_cycles += 1
                if self.compteur_cycles % 5 == 0:
                    self.lancer_balancer()

        except KeyboardInterrupt:
            print("\n[EXÉCUTION] SYSTÈME ARRÊTÉ PROPREMENT")

if __name__ == "__main__":
    agent = AgentExecution()
    agent.demarrer()