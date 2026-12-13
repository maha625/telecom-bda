# TelecomBDA : Plateforme Big Data Télécom

Projet Big Data, ENSAM Meknès, filière ILSI 5A (2026/2027).  
Encadrant : Pr. S. Amri.

Plateforme Big Data **end-to-end** pour l'opérateur fictif **TelecomMa**, basée sur l'architecture Lambda (Hadoop, Kafka, Spark, Hive), entièrement déployée avec **Docker Compose**.

## Sommaire

1. [Architecture des Sprints 1 et 2](#1-architecture-des-sprints-1-et-2)
2. [Prérequis](#2-prérequis)
3. [Images Docker utilisées](#3-images-docker-utilisées)
4. [Installation pas à pas](#4-installation-pas-à-pas)
5. [Vérifications](#5-vérifications)
6. [Utilisation quotidienne](#6-utilisation-quotidienne)
7. [Ports et URLs](#7-ports-et-urls)
8. [Structure du projet](#8-structure-du-projet)
9. [Problèmes fréquents](#9-problèmes-fréquents)

---

## 1. Architecture des Sprints 1 et 2

```text
Simulateur CDR (Python)
        |
        v
Kafka (3 topics) --> Spark (job d'ingestion) --> HDFS (Parquet partitionné) --> Hive (SQL)
                                                         2 DataNodes, replication = 2
```

- **Simulateur** : génère des CDR (appels, data, SMS) à 10 000 messages/minute.
- **Kafka** : bus de messages (topics `cdr-events`, `network-alerts`, `billing-events`).
- **Spark** : nettoie les données et les écrit dans HDFS.
- **HDFS** : stockage distribué, partitionné par `year/month/day`, réplication 2.
- **Hive** : accès SQL aux données.

### Fonctionnement du Sprint 2

Le Sprint 2 ajoute une couche batch sur les CDR déjà stockés dans HDFS :

```text
CDR bruts Parquet
       |
       v
Jobs Spark batch
 |-- KPI quotidiens
 |-- Top clients
 |-- Performance des cellules
 `-- Profil client + scoring churn
       |
       v
HDFS /data/processed
       |
       v
Tables externes Hive + requêtes analytiques
```

Les quatre jobs sont optimisés avec le partitionnement HDFS, le cache Spark, les jointures broadcast et les écritures dynamiques. Les sorties correspondent aux cinq tables analytiques exposées par Hive.

---

## 2. Prérequis

| Outil | Version | Remarque |
|---|---|---|
| Docker Desktop | 4.x | Option **WSL2** activée (Windows) |
| Git | Récent | |
| Python | 3.10+ | Pour le simulateur et les tests |
| Java | 11 | Pour exécuter PySpark localement (Spark 3.5.3) |
| RAM | 8 Go alloués à Docker (16 Go conseillé) | |
| Disque | 50 Go libres | |
| Internet | Requis | Téléchargement des images et du connecteur Kafka de Spark |

### Donner assez de mémoire à Docker (Windows)

Créez le fichier `C:\Users\VOTRE_NOM\.wslconfig` :

```ini
[wsl2]
memory=8GB
processors=4
```

Puis dans PowerShell :

```powershell
wsl --shutdown
```

Relancez ensuite Docker Desktop.

### Vérifier les installations

```bash
docker --version
docker compose version
git --version
python --version
java --version
```

---

## 3. Images Docker utilisées

Les images sont **téléchargées automatiquement** au premier `docker compose up`. Pour les télécharger à l'avance (utile avec une connexion lente), lancez les commandes `docker pull` ci-dessous. Comptez environ 5 à 8 Go.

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
| Airflow | `apache/airflow:2.10.5-python3.11` | Orchestration des jobs batch |

Téléchargement manuel (optionnel) :

```bash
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

> **Important (Windows, invite de commandes `cmd`)** : tapez les commandes sur **une seule ligne**. Le caractère `\` en fin de ligne ne fonctionne que sous Bash (WSL / Git Bash).

### Étape 1 : Récupérer le projet

```bash
git clone https://github.com/maha625/telecom-bda.git
cd telecom-bda
```

Le dépôt est privé : le propriétaire doit vous inviter dans **Settings > Collaborators**.

### Étape 2 : Démarrer Hadoop

```bash
docker compose up -d namenode datanode1 datanode2 resourcemanager nodemanager
```

Attendez environ 1 minute, puis ouvrez http://localhost:9870 (onglet **Datanodes**).

Vous devez voir **2 Live Nodes**.

### Étape 3 : Créer les dossiers HDFS

```bash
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

```bash
docker compose up -d zookeeper kafka
```

Attendez 30 secondes, puis créez les topics.

**Avec Bash (WSL / Git Bash) :**

```bash
bash kafka/create_topics.sh
```

**Avec cmd ou PowerShell** (une commande par topic) :

```bash
docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic cdr-events --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic network-alerts --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic billing-events --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --list --bootstrap-server kafka:29092
```

### Étape 5 : Installer les dépendances et lancer les tests

Réutilisez l'environnement virtuel du simulateur, créé précédemment dans `simulator/.venv311` (adaptez le chemin d'activation si votre environnement virtuel porte un autre nom).

Depuis la racine du dépôt, activez-le et installez les dépendances mises à jour :

```powershell
cd simulator
.\.venv311\Scripts\Activate.ps1
python -m pip install -r requirements.txt
cd ..

python -m pytest -q
```

**En cas de conflit de versions Java :**

Si votre environnement utilise une autre version de Java, configurez `JAVA_HOME` pour pointer vers le JDK 11 et ajoutez son dossier `bin` au `PATH`.

Exemple sous PowerShell :

```powershell
cd simulator
.\.venv311\Scripts\Activate.ps1
python -m pip install -r requirements.txt
cd ..

$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-11.0.33.10001-hotspot'
$env:Path = "$env:JAVA_HOME\bin;$env:Path"

java --version
python -m pytest -q
```

Adaptez la valeur de `JAVA_HOME` au chemin réel du JDK 11 installé sur votre machine.

**Sous Linux / WSL :**

Depuis la racine du projet :

```bash
source simulator/.venv311/bin/activate
python -m pip install -r simulator/requirements.txt
python -m pytest -q
```

**Compatibilité Python / Java :**

PySpark 3.5.3 nécessite Python 3.8 à 3.11 et Java 11.

Un environnement virtuel créé avec Python 3.13 ne peut pas être converti en Python 3.11 : il faut utiliser un environnement existant compatible ou en créer un nouveau avec Python 3.11.

Sous Windows, `java --version` doit afficher Java 11 et `JAVA_HOME` doit également pointer vers ce JDK : PySpark démarre sa JVM depuis `JAVA_HOME`.

Les tests utilisent `local[2]` et ne nécessitent pas de démarrer Kafka, HDFS ou Hive.

Le rapport affiche la couverture des fonctions métier. La commande échoue si elle est inférieure à **70 %**.

```powershell
python -m pytest -q
```

Les lignes non couvertes sont incluses dans le rapport `term-missing`.

### Étape 6 : Envoyer des CDR dans Kafka

```bash
cd simulator
python cdr_producer.py 60
cd ..
```

Le script tourne pendant 60 secondes et affiche le débit (objectif : environ 10 000 messages/minute).

Pour voir les messages dans Kafka :

```bash
docker exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic cdr-events --from-beginning --max-messages 5
```

### Étape 7 : Démarrer Spark et Hive

```bash
docker compose up -d spark-master spark-worker hive-server
docker compose ps
```

Vérifications :

- http://localhost:8080 doit afficher **1 worker ALIVE**.
- Hive met 1 à 2 minutes à démarrer. Vérifiez les logs :

```bash
docker logs hive-server --tail 20
```

### Étape 8 : Lancer le job d'ingestion (Kafka vers HDFS)

Commande à exécuter sur **une seule ligne** :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_cdr_ingestion.py
```

Au premier lancement, comptez 2 à 3 minutes (téléchargement du connecteur Kafka).

Vérifiez ensuite :

```bash
docker exec namenode hdfs dfs -ls -R /data/raw/cdr
```

Vous devez voir des dossiers `year=.../month=.../day=...` contenant des fichiers `.parquet`.

> **Important :** le paramètre `dfs.replication=2` est indispensable. Sans lui, Spark demande 3 copies alors qu'il n'y a que 2 DataNodes.

### Étape 9 : Créer la table Hive

```bash
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql
```

**Test :**

```bash
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT call_type, COUNT(*) FROM telecom.cdr_raw GROUP BY call_type;"
```

Vous devez obtenir un tableau `VOICE` / `DATA` / `SMS` avec leurs nombres.

### Commit 1 - Jobs batch Spark

Le premier commit du Sprint 2 ajoute les traitements batch suivants :

| Job | Entrée | Sortie HDFS | Table Hive |
|---|---|---|---|
| `job_daily_kpi.py` | CDR bruts | `/data/processed/cdr_daily_kpi` | `cdr_daily_kpi` |
| `job_top_clients.py` | CDR bruts | `/data/processed/top_clients` | `top_clients` |
| `job_cell_analysis.py` | CDR bruts | `/data/processed/cell_performance` | `cell_performance` |
| `job_churn_scoring.py` | CDR bruts | `/data/processed/client_profile` et `/data/processed/churn_predictions` | `client_profile` et `churn_predictions` |

Le script commun [spark/jobs/common.py](spark/jobs/common.py) centralise la session Spark, les chemins HDFS, les tarifs, les filtres de partition et l'écriture Parquet.

Le script `spark/run_batch.sh` lance l'ingestion puis les quatre jobs d'analyse :

```bash
bash spark/run_batch.sh
```

Sous cmd, utilisez séparément les commandes suivantes :

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_daily_kpi.py

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_top_clients.py

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_cell_analysis.py

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_churn_scoring.py
```

Pour traiter uniquement une date :

```bash
bash spark/run_batch.sh 2026-12-11
```

La date est filtrée sur les partitions `year/month/day` des CDR bruts. Elle doit respecter le format `YYYY-MM-DD`.

**Vérifiez les sorties Spark dans HDFS :**

```powershell
docker exec namenode hdfs dfs -ls -R /data/processed

docker exec namenode hdfs dfs -ls /data/processed/cdr_daily_kpi
docker exec namenode hdfs dfs -ls /data/processed/top_clients
docker exec namenode hdfs dfs -ls /data/processed/cell_performance
docker exec namenode hdfs dfs -ls /data/processed/client_profile
docker exec namenode hdfs dfs -ls /data/processed/churn_predictions
```

Les principales optimisations du commit 1 sont :

- `partitionBy(year, month, day)` pour limiter les données lues.
- `coalesce()` pour éviter les petits fichiers Parquet.
- `broadcast()` pour les petites tables de référence.
- `cache` ou `persist` pour réutiliser le profil client churn.
- Écriture dynamique pour conserver les partitions non recalculées.
- Mode adaptatif des requêtes et peu de partitions de shuffle.



### Commit 2 - Tables Hive et requêtes analytiques

Le deuxième commit du Sprint 2 ajoute les cinq tables externes dans `hive/create_tables.hql` :

| Table Hive | HDFS | Contenu |
|---|---|---|
| `cdr_daily_kpi` | `/data/processed/cdr_daily_kpi` | KPI agrégés par jour |
| `cell_performance` | `/data/processed/cell_performance` | Charge, échecs et statut par cellule |
| `client_profile` | `/data/processed/client_profile` | Profil agrégé par client |
| `top_clients` | `/data/processed/top_clients` | Classement des meilleurs clients |
| `churn_predictions` | `/data/processed/churn_predictions` | Score et niveau de risque de départ |

**Créez ou mettez à jour toutes les tables Hive :**

```powershell
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql
```

**Pour tester les tables :**

```powershell
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SHOW TABLES IN telecom;"

docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT * FROM telecom.cdr_daily_kpi LIMIT 10;"

docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT * FROM telecom.top_clients LIMIT 10;"

docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT * FROM telecom.cell_performance LIMIT 10;"

docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT * FROM telecom.client_profile LIMIT 10;"

docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT * FROM telecom.churn_predictions LIMIT 10;"
```

Les tables sont externes : supprimer une table Hive ne supprime pas les fichiers Parquet dans HDFS.

**Exécutez ensuite les requêtes analytiques fournies :**

```powershell
docker cp hive/analytics_queries.hql hive-server:/tmp/analytics_queries.hql
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/analytics_queries.hql
```

Ces requêtes permettent notamment de :

- Comparer les volumes quotidiens, les échecs et les revenus.
- Afficher les 20 clients les plus rentables.
- Détecter les cellules surchargées ou dégradées.
- Identifier les clients à haut risque de churn.
- Rechercher les profils clients ayant le meilleur revenu.



### Commit 3 - Orchestration Airflow

Le troisième commit du Sprint 2 ajoute un planificateur Airflow et trois DAGs :

| DAG | Planification | Tâches Spark |
|---|---|---|
| `hourly_cdr_ingestion` | Toutes les heures (`0 * * * *`) | `job_cdr_ingestion.py` |
| `daily_batch_jobs` | Tous les jours à 1 h (`0 1 * * *`) | KPI, top clients, analyse des cellules |
| `weekly_churn_scoring` | Tous les dimanches à 2 h (`0 2 * * 0`) | Profil client et scoring de churn |

Les DAGs se trouvent dans `airflow/dags/`. Ils utilisent `BashOperator` et exécutent les jobs dans le conteneur `spark-master` grâce à `docker exec`.

Le socket Docker est monté dans le conteneur Airflow et l'image contient le client Docker.

**Démarrez les services Spark et Airflow :**

```powershell
docker compose up -d spark-master spark-worker namenode datanode1 datanode2 postgres airflow
docker compose ps
docker logs airflow --tail 50
```

**Ouvrez l'interface Airflow :**

http://localhost:8081

Un utilisateur administrateur est configuré pour le développement local :

```text
Utilisateur : admin
Mot de passe : admin
```

> **Attention :** ces identifiants sont réservés au développement local. Ils doivent être modifiés avant toute utilisation dans un environnement partagé ou de production.

Pour récupérer les informations de démarrage dans les logs :

```powershell
docker logs airflow 2>&1 | Select-String "Login with"
docker logs airflow 2>&1 | Select-String "Password"
```

**Vérifiez que les trois DAGs sont visibles :**

```powershell
docker exec airflow airflow dags list
```

Résultat attendu :

```text
hourly_cdr_ingestion
daily_batch_jobs
weekly_churn_scoring
```

**Vérifiez les erreurs d'importation et planifiez un test manuel :**

```powershell
docker exec airflow airflow dags list-import-errors

docker exec airflow airflow dags trigger hourly_cdr_ingestion
docker exec airflow airflow dags trigger daily_batch_jobs
docker exec airflow airflow dags trigger weekly_churn_scoring
```

Vous pouvez aussi déclencher les DAGs depuis l'interface web avec le bouton **Trigger DAG**.

La tâche quotidienne respecte cette séquence :

```text
daily_kpi -> top_clients -> cell_analysis
```

Les résultats sont écrits dans les mêmes dossiers HDFS que les jobs lancés manuellement.

Le découpage horaire, quotidien et hebdomadaire permet ainsi de séparer l'ingestion streaming disponible, les agrégations journalières et le scoring de churn moins fréquent.



### Commit 4 - Tests, dictionnaire des données et documentation

Le quatrième commit ajoute des tests unitaires pour le générateur de CDR, l'ingestion et les transformations batch Spark.

Les tests Spark tournent en session locale et couvrent notamment les KPI, le classement des clients, les statuts de cellules et le scoring churn.

La configuration [pytest.ini](pytest.ini) active `pytest-cov` et impose un seuil minimal de couverture de 70 % sur les modules métier testés.

Les dépendances de tests et du simulateur sont réunies dans [simulator/requirements.txt](simulator/requirements.txt).

Le dictionnaire de données [docs/sprint-2-data-dictionary.md](docs/sprint-2-data-dictionary.md) décrit le schéma CDR, les cinq tables analytiques Hive, leurs colonnes, partitions, chemins HDFS, règles de calcul et jobs Spark associés.

Réutilisez l'environnement virtuel du simulateur. Activez-le, installez les dépendances mises à jour, puis lancez pytest depuis la racine :

```powershell
cd simulator
.\.venv311\Scripts\Activate.ps1
python -m pip install -r requirements.txt
cd ..

python -m pytest -q
```

Résultat attendu : tous les tests passent et le rapport indique **TOTAL ≥ 70 %**.



---

## 5. Vérifications

| Vérification | Commande ou URL | Résultat attendu |
|---|---|---|
| 2 DataNodes actifs | http://localhost:9870 | 2 Live Nodes |
| YARN | http://localhost:8088 | Page ResourceManager |
| Spark | http://localhost:8080 | 1 worker ALIVE |
| Topics Kafka | `docker exec kafka kafka-topics --list --bootstrap-server kafka:29092` | 3 topics |
| Tests et couverture | `python -m pytest -q` | Tous les tests passent, couverture ≥ 70 % |
| Réplication HDFS | `docker exec namenode hdfs fsck /data/raw/cdr` | HEALTHY, réplication 2 |
| Hive | Requête sur `telecom.cdr_raw` | Résultats affichés |
| Sorties batch | `docker exec namenode hdfs dfs -ls -R /data/processed` | Les cinq dossiers de résultats sont présents |
| Tables Sprint 2 | `SHOW TABLES IN telecom;` | Tables `cdr_daily_kpi`, `cell_performance`, `client_profile`, `top_clients`, `churn_predictions` |
| Requêtes Hive | `analytics_queries.hql` | Résultats ou aucune ligne si les jobs batch n'ont pas été exécutés |
| Interface Airflow | http://localhost:8081 | Les trois DAGs Sprint 2 sont visibles |
| DAGs Airflow | `docker exec airflow airflow dags list` | `hourly_cdr_ingestion`, `daily_batch_jobs`, `weekly_churn_scoring` |

### Test de tolérance aux pannes

```bash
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

> **Attention :** `docker compose down -v` supprime les volumes (HDFS, Kafka, tables Hive). Il faudra refaire les étapes 3 à 9. Sans `-v`, les données sont conservées.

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
| Airflow | http://localhost:8081 |

---

## 8. Structure du projet

```text
telecom-bda/
|-- docker-compose.yml        # Tous les services
|-- hadoop/
|   `-- hadoop.env            # Configuration Hadoop (replication = 2)
|-- kafka/
|   `-- create_topics.sh      # Creation des 3 topics
|-- spark/jobs/
|   |-- common.py             # Utilitaires et optimisations Spark
|   |-- job_cdr_ingestion.py  # Kafka -> nettoyage -> HDFS (Parquet)
|   |-- job_daily_kpi.py      # KPI quotidiens
|   |-- job_top_clients.py    # Classement des meilleurs clients
|   |-- job_cell_analysis.py  # Performance des cellules
|   `-- job_churn_scoring.py  # Profils clients et score de churn
|-- spark/run_batch.sh        # Lance ingestion et quatre jobs batch
|-- airflow/
|   |-- Dockerfile            # Image Airflow avec client Docker
|   `-- dags/
|       |-- hourly_cdr_ingestion.py
|       |-- daily_batch_jobs.py
|       `-- weekly_churn_scoring.py
|-- hive/
|   |-- create_tables.hql     # Tables brutes et analyses du Sprint 2
|   `-- analytics_queries.hql # Requetes analytiques Hive
|-- simulator/
|   |-- cdr_generator.py      # Generation d'un CDR
|   |-- cdr_producer.py       # Envoi vers Kafka
|   |-- generate_history.py   # Historique de 5 M de CDR
|   `-- requirements.txt
|-- tests/
|   |-- conftest.py           # Configuration PySpark locale
|   |-- test_cdr.py           # Tests du générateur de CDR
|   `-- test_spark_jobs.py    # Tests unitaires des transformations Spark
|-- pytest.ini                # Seuil de couverture pytest-cov (70 %)
|-- docs/
|   |-- sprint-2-data-dictionary.md # Schémas Hive et documentation des jobs
|   `-- ...                   # Captures d'ecran, rapports
`-- README.md
```

---

## 9. Problèmes fréquents

| Symptôme | Cause probable et solution |
|---|---|
| `File ... /\ does not exist` au `spark-submit` | Commande multi-lignes tapée dans `cmd`. La mettre **sur une seule ligne**. |
| `pytest` : `tests/` introuvable | Vous n'êtes pas à la racine du projet : `cd telecom-bda`. |
| Un seul DataNode visible | `docker compose restart datanode1 datanode2`, puis attendre 1 minute. |
| Conteneur qui redémarre en boucle | `docker logs NOM_CONTENEUR --tail 50`. |
| Machine très lente ou conteneurs tués | Manque de RAM : augmenter `.wslconfig` ou démarrer moins de services. |
| Le simulateur ne se connecte pas | Vérifier que Kafka est `Up` et utiliser `localhost:9092` depuis l'hôte. |
| `Connection refused` du job Spark vers Kafka | Kafka arrêté, ou aucun message envoyé (relancer le simulateur). |
| Spark ne trouve pas le connecteur Kafka | Pas d'accès Internet depuis le conteneur (réseau, proxy, pare-feu). |
| `beeline` : `Connection refused` | Hive n'a pas fini de démarrer : attendre 1 à 2 minutes. |
| Table Hive vide | Relancer `MSCK REPAIR TABLE telecom.cdr_raw;`. |
| Tables Hive disparues | `docker compose down -v` a été utilisé : rejouer `create_tables.hql`. |
| Port déjà utilisé | Un autre programme occupe le port : l'arrêter ou changer le port dans `docker-compose.yml`. |
