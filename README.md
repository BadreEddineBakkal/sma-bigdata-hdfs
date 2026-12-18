# Système Multi-Agents (SMA) pour la gestion dynamique de HDFS

Projet académique Big Data implémentant un Système Multi-Agents (SMA) en deux versions complémentaires :

- **`projet_sma_simulation/`** : version simulée en mémoire (`queue` Python) permettant de visualiser le comportement du cluster via Flask.
- **`projet_sma_reel/`** : version temps réel intégrant **HDFS** (`InsecureClient`) et **Apache Kafka** (avec ZooKeeper).

## Architecture (`projet_sma_reel`)

Quatre agents communiquent via trois topics Kafka :

1. **`AgentMoniteur`** (`agents/monitor_agent.py`) : surveille HDFS et publie les événements sur `hdfs-trafic`.
2. **`AgentAnalyse`** (`agents/analyse_agent.py`) : consomme `hdfs-trafic`, analyse la charge et publie sur `hdfs-analyse`.
3. **`AgentDecision`** (`agents/decision_agent.py`) : consomme `hdfs-analyse`, interroge HDFS et émet les décisions sur `hdfs-decisions`.
4. **`AgentExecution`** (`agents/execution_agent.py`) : consomme `hdfs-decisions` et exécute les actions correspondantes.

Le fichier `generateur_trafic.py` génère le trafic de test et `app.py` expose l'interface web Flask.

## Configuration par défaut (`projet_sma_reel/config.py`)

- Broker Kafka : `localhost:9092`
- Topics Kafka : `hdfs-trafic`, `hdfs-analyse`, `hdfs-decisions`
- WebHDFS : `http://localhost:9870` (utilisateur : `hdoop`, chemin : `/data`)

## Installation

Dans chaque sous-projet, créez un environnement virtuel et installez les dépendances :

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Lancement

### Version simulation
```bash
cd projet_sma_simulation
python app.py
```

### Version temps réel (HDFS + Kafka)
1. Démarrer HDFS selon votre installation locale Hadoop.
2. Démarrer ZooKeeper :
   ```bash
   bin/zookeeper-server-start.sh config/zookeeper.properties
   ```
3. Démarrer le broker Kafka :
   ```bash
   bin/kafka-server-start.sh config/server.properties
   ```
4. Lancer l'application Flask et le générateur de trafic dans `projet_sma_reel/` :
   ```bash
   python app.py
   python generateur_trafic.py
   ```
