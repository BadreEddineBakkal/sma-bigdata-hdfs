import time
import json
import threading
from flask import Flask, render_template, jsonify
from kafka import KafkaConsumer
import config

# استيراد الوكلاء المصغرين
from agents.monitor_agent import AgentMoniteur
from agents.analyse_agent import AgentAnalyse
from agents.decision_agent import AgentDecision
from agents.execution_agent import AgentExecution

app = Flask(__name__)

# الحالة الهيكلية الأولية
etat_systeme = {
    "actuel": {
        "cycle": 0,
        "fichiers": {},
        "cluster": {
            "totale": 150, "utilisee": 0,
            "datanodes": {}  # يتم ملؤها ديناميكياً
        }
    },
    "historique": []
}

def surveiller_kafka():
    """الاستماع لرسائل Kafka وتحديث البيانات الفورية للوحة التحكم."""
    try:
        consumer = KafkaConsumer(
            config.KAFKA_TOPIC_TRAFIC,
            config.KAFKA_TOPIC_ANALYSE,
            config.KAFKA_TOPIC_DECISIONS,
            bootstrap_servers=config.KAFKA_BROKER,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )

        print("[FLASK] Dashboard Kafka prêt. En écoute...")

        for msg in consumer:
            topic = msg.topic
            data = msg.value

            if topic == config.KAFKA_TOPIC_TRAFIC:
                etat_systeme["actuel"]["cycle"] = data.get("cycle", etat_systeme["actuel"]["cycle"] + 1)
                
                # التحديث الديناميكي للعقد المستلمة من المونيتور
                if "datanodes" in data:
                    etat_systeme["actuel"]["cluster"]["datanodes"] = data["datanodes"]
                
                # تحديث حالة الملفات
                if "fichiers" in data:
                    for fichier, requetes in data["fichiers"].items():
                        if fichier not in etat_systeme["actuel"]["fichiers"]:
                            etat_systeme["actuel"]["fichiers"][fichier] = {"frequence": 0, "statut": "MID", "replication": 2}
                        etat_systeme["actuel"]["fichiers"][fichier]["frequence"] = requetes

                    etat_systeme["historique"].append({
                        "cycle": etat_systeme["actuel"]["cycle"],
                        "fichiers": {k: dict(v) for k, v in etat_systeme["actuel"]["fichiers"].items()}
                    })
                    
                    if len(etat_systeme["historique"]) > 20:
                        etat_systeme["historique"].pop(0)

            elif topic == config.KAFKA_TOPIC_ANALYSE:
                for fichier, statut in data.items():
                    if fichier in etat_systeme["actuel"]["fichiers"]:
                        etat_systeme["actuel"]["fichiers"][fichier]["statut"] = statut

            elif topic == config.KAFKA_TOPIC_DECISIONS:
                for fichier, rep in data.items():
                    if fichier in etat_systeme["actuel"]["fichiers"]:
                        etat_systeme["actuel"]["fichiers"][fichier]["replication"] = rep

    except Exception as e:
        print(f"[FLASK ERREUR KAFKA] {e}")

def demarrer_agents():
    """تشغيل الأنظمة المصغرة في خلفية التطبيق عبر الخيوط (Threads)."""
    print("[INIT] Démarrage des agents autonomes...")
    
    agent_execution = AgentExecution()
    agent_decision = AgentDecision()
    agent_analyse = AgentAnalyse()
    agent_moniteur = AgentMoniteur()

    threading.Thread(target=agent_execution.demarrer, daemon=True).start()
    time.sleep(0.5)
    threading.Thread(target=agent_decision.demarrer, daemon=True).start()
    time.sleep(0.5)
    threading.Thread(target=agent_analyse.demarrer, daemon=True).start()
    time.sleep(0.5)
    threading.Thread(target=agent_moniteur.demarrer, daemon=True).start()
    
    print("[INIT] Tous les agents sont démarrés avec succès.")

# تشغيل خيط الاستماع لكافكا
threading.Thread(target=surveiller_kafka, daemon=True).start()

# التشغيل التلقائي للوكلاء
demarrer_agents()

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/donnees')
def api_donnees():
    return jsonify(etat_systeme)

if __name__ == '__main__':
    # تم إيقاف مولد الترافيك المحلي لتجنب أخطاء النظام المحلي
    # الترافيك سيأتي تلقائيا عبر الكشف المبرمج للمونيتور
    app.run(debug=False, use_reloader=False, port=5000)