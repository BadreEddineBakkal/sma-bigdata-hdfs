import time
import subprocess
import random

LISTE_FICHIERS = [
    "/data/logs_achats.csv",
    "/data/utilisateurs.json",
    "/data/transactions.csv",
    "/data/logs_connexion.txt"
]

def generer_activite():
    """Simule des lectures (cat) aléatoires sur HDFS pour générer de l'audit log."""
    print("[GÉNÉRATEUR] Démarrage du générateur de trafic HDFS...")
    print("[GÉNÉRATEUR] Appuyez sur Ctrl+C pour arrêter.")
    
    try:
        while True:
            fichier_cible = random.choice(LISTE_FICHIERS)
            
            # Exécution de la commande native HDFS pour lire le fichier
            commande = ["hdfs", "dfs", "-cat", fichier_cible]
            
            try:
                subprocess.run(commande, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                print(f"📄 [ACTIVITÉ] Lecture HDFS simulée sur : {fichier_cible}")
            except Exception as e:
                print(f"⚠️ [ALERTE] Erreur lors de la commande HDFS : {e}")
            
            # Pause aléatoire entre 1 et 3 secondes pour un trafic réaliste
            temps_attente = random.uniform(1.0, 3.0)
            time.sleep(temps_attente)
            
    except KeyboardInterrupt:
        print("\n[GÉNÉRATEUR] Arrêt du générateur.")

if __name__ == "__main__":
    generer_activite()