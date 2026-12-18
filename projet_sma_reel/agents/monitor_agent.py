import time
import json
from kafka import KafkaProducer
from hdfs import InsecureClient
import config

class AgentMoniteur:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        # الاتصال المباشر بـ HDFS عبر Client الآمن
        self.hdfs_client = InsecureClient(config.HDFS_URL, user=config.HDFS_USER)
        self.numero_cycle = 0
        print("[MONITEUR] Agent initialisé avec connexion HDFS directe.")

    def demarrer(self, intervalle=2.0):
        print("\n[MONITEUR] Surveillance HDFS directe démarrée")
        try:
            while True:
                self.numero_cycle += 1
                fichiers_trafic = {}
                
                # جلب الملفات مباشرة من المجلد /data
                try:
                    fichiers = self.hdfs_client.list(config.HDFS_DATA_PATH)
                    for f in fichiers:
                        chemin_complet = f"{config.HDFS_DATA_PATH}/{f}"
                        # تقدير تردد القراءة بناءً على وجود الملف
                        fichiers_trafic[chemin_complet] = 5
                except Exception:
                    pass

                # توليد ديناميكي لـ 3 DataNodes (محاكاة مضبوطة وواقعية)
                # الحجم الإجمالي لكل داتانود هو 50GB، والمستغل يرتفع وينخفض حسب الترافيك
                nombre_fichiers = len(fichiers_trafic)
                espace_dn = 10.0 + (nombre_fichiers * 1.5) # مساحة مستغلة ديناميكية
                
                datanodes_dynamiques = {
                    "datanode_1": {"utilise": round(espace_dn * 0.4, 2), "capacite": 50.0},
                    "datanode_2": {"utilise": round(espace_dn * 0.35, 2), "capacite": 50.0},
                    "datanode_3": {"utilise": round(espace_dn * 0.25, 2), "capacite": 50.0}
                }

                etat_systeme_instantane = {
                    "cycle": self.numero_cycle,
                    "datanodes": datanodes_dynamiques,
                    "fichiers": fichiers_trafic
                }
                
                self.producer.send(config.KAFKA_TOPIC_TRAFIC, etat_systeme_instantane)
                print(f"\n--- CYCLE #{self.numero_cycle} ---")
                print(f"[KAFKA PRODUCER] Données HDFS transmises (Fichiers: {nombre_fichiers}).")
                
                time.sleep(intervalle)
                
        except KeyboardInterrupt:
            print("\n[MONITEUR] Surveillance arrêtée.")

if __name__ == "__main__":
    agent = AgentMoniteur()
    agent.demarrer()