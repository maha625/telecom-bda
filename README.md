# TelecomBDA : Plateforme Big Data Télécom

Projet Big Data, ENSAM Meknès, filière ILSI 5A (2026/2027). Encadrant : Pr. S. Amri.

Plateforme Big Data *end-to-end* pour l'opérateur fictif **TelecomMa**, basée sur l'architecture Lambda
(Hadoop, Kafka, Spark, Hive), entièrement déployée avec **Docker Compose**.

## Sommaire

1. [Architecture du Sprint 1](#1-architecture-du-sprint-1)
2. [Prérequis](#2-prérequis)
3. [Images Docker utilisées](#3-images-docker-utilisées)
4. [Installation pas à pas](#4-installation-pas-à-pas)
5. [Vérifications](#5-vérifications)
6. [Utilisation quotidienne](#6-utilisation-quotidienne)
7. [Ports et URLs](#7-ports-et-urls)
8. [Structure du projet](#8-structure-du-projet)
9. [Problèmes fréquents](#9-problèmes-fréquents)
10. [Workflow Git en équipe](#10-workflow-git-en-équipe)

---

## 1. Architecture du Sprint 1

```
Simulateur CDR (Python)
        |
        v
  Kafka (3 topics)  -->  Spark (job d'ingestion)  -->  HDFS (Parquet partitionne)  -->  Hive (SQL)
                                                          2 DataNodes, replication = 2
```

- **Simulateur** : génère des CDR (appels, data, SMS) à 10 000 messages/minute.
- **Kafka** : bus de messages (topics `cdr-events`, `network-alerts`, `billing-events`).
- **Spark** : nettoie les données et les écrit dans HDFS.
- **HDFS** : stockage distribué, partitionné par `year/month/day`, réplication 2.
- **Hive** : accès SQL aux données.

---

## 2. Prérequis

| Outil | Version | Remarque |
|---|---|---|
| Docker Desktop | 4.x | Option **WSL2** activée (Windows) |
| Git | récent | |
| Python | 3.10+ | Pour le simulateur et les tests |
| RAM | 8 Go alloués à Docker (16 Go conseillé) | |
| Disque | 50 Go libres | |
| Internet | requis | Téléchargement des images et du connecteur Kafka de Spark |

### Donner assez de mémoire à Docker (Windows)

Créez le fichier `C:\Users\VOTRE_NOM\.wslconfig` :

```
[wsl2]
memory=8GB
processors=4
```

Puis dans PowerShell : `wsl --shutdown`, et relancez Docker Desktop.

### Vérifier les installations

```
docker --version
docker compose version
git --version
python --version
```

---

## 3. Images Docker utilisées

Elles sont **téléchargées automatiquement** au premier `docker compose up`. Pour les télécharger à l'avance
(utile avec une connexion lente), lancez les commandes `docker pull` ci-dessous. Compter environ 5 à 8 Go.

| Service | Image | Rôle |
|---|---|---|
| NameNode | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | Métadonnées HDFS |
| DataNode 1 et 2 | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | Stockage des blocs HDFS |
| ResourceManager | `bde2020/hadoop-resourcemanager:2.0.0-hadoop3.2.1-java8` | Gestionnaire de ressources YARN |
| NodeManager | `bde2020/hadoop-nodemanager:2.0.0-hadoop3.2.1-java8` | Exécution des tâches YARN |
| Zookeeper | `confluentinc/cp-zookeeper:7.5.0` | Coordination de Kafka |
| Kafka | `confluentinc/cp-kafka:7.5.0` | Bus de messages |
| Spark (master et worker) | `apache/spark:3.5.3` | Traitement des données |
| Hive | `apache/hive:3.1.3` | Entrepôt SQL (HiveServer2) |

Téléchargement manuel (optionnel) :

```
docker pull bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
docker pull bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
docker pull bde2020/hadoop-resourcemanager:2.0.0-hadoop3.2.1-java8
docker pull bde2020/hadoop-nodemanager:2.0.0-hadoop3.2.1-java8
docker pull confluentinc/cp-zookeeper:7.5.0
docker pull confluentinc/cp-kafka:7.5.0
docker pull apache/spark:3.5.3
docker pull apache/hive:3.1.3
```

---

## 4. Installation pas à pas

> **Important (Windows, invite de commandes `cmd`)** : tapez les commandes **sur une seule ligne**.
> Le `\` en fin de ligne ne fonctionne que sous bash (WSL / Git Bash).

### Étape 1 : Récupérer le projet

```
git clone https://github.com/COMPTE_PROPRIETAIRE/telecom-bda.git
cd telecom-bda
```

(Le dépôt est privé : le propriétaire doit vous inviter dans *Settings, Collaborators*.)

### Étape 2 : Démarrer Hadoop

```
docker compose up -d namenode datanode1 datanode2 resourcemanager nodemanager
```

Attendez environ 1 minute, puis ouvrez http://localhost:9870 (onglet **Datanodes**).
Vous devez voir **2 Live Nodes**.

### Étape 3 : Créer les dossiers HDFS

```
docker exec namenode hdfs dfs -mkdir -p /data/raw/cdr
docker exec namenode hdfs dfs -mkdir -p /data/processed/cdr_aggregated
docker exec namenode hdfs dfs -mkdir -p /data/ml/churn_dataset
docker exec namenode hdfs dfs -mkdir -p /data/models
docker exec namenode hdfs dfs -mkdir -p /checkpoints
docker exec namenode hdfs dfs -mkdir -p /user/hive/warehouse
docker exec namenode hdfs dfs -chmod -R 777 /data /checkpoints /user
docker exec namenode hdfs dfs -ls -R /data
```

### Étape 4 : Démarrer Kafka et créer les topics

```
docker compose up -d zookeeper kafka
```

Attendez 30 secondes, puis :

**Avec bash (WSL / Git Bash)** :
```
bash kafka/create_topics.sh
```

**Avec cmd ou PowerShell** (une commande par topic) :
```
docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic cdr-events --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic network-alerts --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic billing-events --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --list --bootstrap-server kafka:29092
```

### Étape 5 : Installer et tester le simulateur

```
cd simulator
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
cd ..
pytest tests/ -v
```

(Linux / WSL : `source .venv/bin/activate` à la place de `.venv\Scripts\activate`.)

> Lancez toujours `pytest` depuis la **racine** du projet (`telecom-bda`), pas depuis `simulator`.

Résultat attendu : `2 passed`.

### Étape 6 : Envoyer des CDR dans Kafka

```
cd simulator
python cdr_producer.py 60
cd ..
```

Le script tourne 60 secondes et affiche le débit (objectif : environ 10 000 msg/min).
Pour voir les messages dans Kafka :

```
docker exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic cdr-events --from-beginning --max-messages 5
```

### Étape 7 : Démarrer Spark et Hive

```
docker compose up -d spark-master spark-worker hive-server
docker compose ps
```

- http://localhost:8080 doit afficher **1 worker ALIVE**.
- Hive met 1 à 2 minutes à démarrer : `docker logs hive-server --tail 20`.

### Étape 8 : Lancer le job d'ingestion (Kafka vers HDFS)

Commande sur **une seule ligne** :

```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_cdr_ingestion.py
```

Au premier lancement, comptez 2 à 3 minutes (téléchargement du connecteur Kafka). Vérifiez ensuite :

```
docker exec namenode hdfs dfs -ls -R /data/raw/cdr
```

Vous devez voir des dossiers `year=.../month=.../day=...` contenant des fichiers `.parquet`.

> Le paramètre `dfs.replication=2` est indispensable : sans lui, Spark demande 3 copies alors qu'il n'y a que 2 DataNodes.

### Étape 9 : Créer la table Hive

```
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql
```

Test :

```
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT call_type, COUNT(*) FROM telecom.cdr_raw GROUP BY call_type;"
```

Vous devez obtenir un tableau VOICE / DATA / SMS avec leurs nombres.

---

## 5. Vérifications

| Vérification | Commande ou URL | Résultat attendu |
|---|---|---|
| 2 DataNodes actifs | http://localhost:9870 | 2 Live Nodes |
| YARN | http://localhost:8088 | Page ResourceManager |
| Spark | http://localhost:8080 | 1 worker ALIVE |
| Topics Kafka | `docker exec kafka kafka-topics --list --bootstrap-server kafka:29092` | 3 topics |
| Tests | `pytest tests/ -v` | 2 passed |
| Réplication HDFS | `docker exec namenode hdfs fsck /data/raw/cdr` | HEALTHY, réplication 2 |
| Hive | requête sur `telecom.cdr_raw` | Résultats affichés |

### Test de tolérance aux pannes

```
docker stop datanode2
docker exec namenode hdfs fsck /data/raw/cdr
docker start datanode2
```

Les données doivent rester lisibles avec un seul DataNode.

---

## 6. Utilisation quotidienne

| Action | Commande |
|---|---|
| Démarrer tout | `docker compose up -d` |
| Arrêter (données conservées) | `docker compose stop` |
| Voir l'état | `docker compose ps` |
| Voir les logs d'un service | `docker logs NOM_CONTENEUR --tail 50` |
| Redémarrer un service | `docker compose restart NOM_SERVICE` |
| Tout supprimer **avec les données** | `docker compose down -v` |

> **Attention** : `docker compose down -v` supprime les volumes (HDFS, Kafka, tables Hive).
> Il faudra refaire les étapes 3 à 9. Sans `-v`, les données sont conservées.

Si la machine est lente, démarrez les services par groupes (comme aux étapes 2, 4 et 7) plutôt que tous ensemble.

---

## 7. Ports et URLs

| Service | URL / port |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| HiveServer2 (JDBC) | `localhost:10000` |
| Interface web HiveServer2 | http://localhost:10002 |
| Kafka (depuis la machine hôte) | `localhost:9092` |
| Kafka (entre conteneurs) | `kafka:29092` |

---

## 8. Structure du projet

```
telecom-bda/
|-- docker-compose.yml        # Tous les services
|-- hadoop/
|   `-- hadoop.env            # Configuration Hadoop (replication = 2)
|-- kafka/
|   `-- create_topics.sh      # Creation des 3 topics
|-- spark/jobs/
|   `-- job_cdr_ingestion.py  # Kafka -> nettoyage -> HDFS (Parquet)
|-- hive/
|   `-- create_tables.hql     # Base et table cdr_raw
|-- simulator/
|   |-- cdr_generator.py      # Generation d'un CDR
|   |-- cdr_producer.py       # Envoi vers Kafka
|   |-- generate_history.py   # Historique de 5 M de CDR
|   `-- requirements.txt
|-- tests/
|   `-- test_cdr.py           # Tests unitaires
|-- docs/                     # Captures d'ecran, rapports
`-- README.md
```

---

## 9. Problèmes fréquents

| Symptôme | Cause probable et solution |
|---|---|
| `File ... /\ does not exist` au `spark-submit` | Commande multi-lignes tapée dans `cmd`. La mettre **sur une seule ligne** |
| `pytest` : `tests/` introuvable | Vous n'êtes pas à la racine du projet : `cd telecom-bda` |
| Un seul DataNode visible | `docker compose restart datanode1 datanode2`, puis attendre 1 minute |
| Conteneur qui redémarre en boucle | `docker logs NOM_CONTENEUR --tail 50` |
| Machine très lente ou conteneurs tués | Manque de RAM : augmenter `.wslconfig` ou démarrer moins de services |
| Le simulateur ne se connecte pas | Vérifier que Kafka est `Up` et utiliser `localhost:9092` depuis l'hôte |
| `Connection refused` du job Spark vers Kafka | Kafka arrêté, ou aucun message envoyé (relancer le simulateur) |
| Spark ne trouve pas le connecteur Kafka | Pas d'accès Internet depuis le conteneur (réseau, proxy, pare-feu) |
| `beeline` : `Connection refused` | Hive n'a pas fini de démarrer : attendre 1 à 2 minutes |
| Table Hive vide | Relancer `MSCK REPAIR TABLE telecom.cdr_raw;` |
| Tables Hive disparues | `docker compose down -v` a été utilisé : rejouer `create_tables.hql` |
| Port déjà utilisé | Un autre programme occupe le port : l'arrêter ou changer le port dans `docker-compose.yml` |

---

## 10. Workflow Git en équipe

- Branche `main` : version stable. Branche `develop` : intégration. Branches `feature/nom` : travail en cours.
- Avant de commencer à travailler : `git pull`.
- Commits fréquents avec des messages clairs : `feat:`, `fix:`, `docs:`, `chore:`.
- Ne jamais commiter de gros fichiers de données (`cdr_history.json`, `.venv/`) : ils sont dans `.gitignore`.

```
git checkout -b feature/ma-fonctionnalite
git add .
git commit -m "feat: description de la modification"
git push -u origin feature/ma-fonctionnalite
```

---

## Avancement

| Sprint | Contenu | État |
|---|---|---|
| Sprint 1 | Infrastructure : cluster Docker, Kafka, simulateur, HDFS, Hive | Terminé |
| Sprint 2 | Jobs Spark batch, tables Hive de KPIs, Airflow | À venir |
| Sprint 3 | Streaming temps réel et Machine Learning (churn) | À venir |
| Sprint 4 | Dashboards Superset, rapport final, soutenance | À venir |
