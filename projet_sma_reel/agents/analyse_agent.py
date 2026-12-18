import json
from kafka import KafkaConsumer, KafkaProducer
import config

class AgentAnalyse:
    def __init__(self):
        self.consumer = KafkaConsumer(
            config.KAFKA_TOPIC_TRAFIC,
            bootstrap_servers=config.KAFKA_BROKER,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        self.producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("[ANALYSE] Agent prêt. En écoute du trafic sur Kafka...")

    def demarrer(self):
        print("\n[ANALYSE] SYSTÈME DÉMARRÉ (TEMPS RÉEL)")
        try:
            for msg in self.consumer:
                data = msg.value
                
                # استخراج الترددات (Fréquences) الخاصة بالملفات المستلمة من المونيتور ديناميكياً
                valeurs_frequences = []
                if isinstance(data, dict) and "fichiers" in data:
                    valeurs_frequences = list(data["fichiers"].values())
                
                # حساب المعدل لتحديد حالة الضغط على الكلاستر
                if valeurs_frequences:
                    moyenne = sum(valeurs_frequences) / len(valeurs_frequences)
                else:
                    moyenne = 0.0

                statut = "MID"
                if moyenne < 2.0:
                    statut = "VERY_COLD"
                elif moyenne > 8.0:
                    statut = "HOT"

                print(f"📊 [ANALYSE] the_cycle -> {statut} (Moyenne: {moyenne})")
                
                # إرسال النتيجة إلى Topic الخاص بالقرار
                decision_data = {f"etat_actuel_{moyenne}": statut}
                self.producer.send(config.KAFKA_TOPIC_ANALYSE, decision_data)
                
        except KeyboardInterrupt:
            print("\n[ANALYSE] Agent arrêté.")

if __name__ == "__main__":
    agent = AgentAnalyse()
    agent.demarrer()