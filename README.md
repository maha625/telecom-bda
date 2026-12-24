# TelecomBDA — Plateforme Big Data Télécom

Projet Big Data — ENSAM Meknès, filière ILSI 5A (2026/2027).

Encadrant : Pr. S. Amri.

Plateforme Big Data end-to-end pour l'opérateur fictif **TelecomMa**, basée sur une architecture Lambda et utilisant Hadoop, Kafka, Spark, Hive et Airflow. L'ensemble de l'infrastructure est déployé avec Docker Compose.

Le projet couvre trois axes :
- **Sprint 1 :** Infrastructure Big Data et ingestion des CDR.
- **Sprint 2 :** Traitements Batch, analyses décisionnelles et orchestration.
- **Sprint 3 :** Traitement Streaming en temps réel (détection des anomalies réseau) et Machine Learning distribué (prédiction du churn avec Spark MLlib).

---

## Sommaire

1. [Architecture générale](#1-architecture-générale)
2. [Prérequis](#2-prérequis)
3. [Images Docker utilisées](#3-images-docker-utilisées)
4. [Installation et démarrage](#4-installation-et-démarrage)
5. [Sprint 1 — Infrastructure et ingestion](#5-sprint-1--infrastructure-et-ingestion)
6. [Sprint 2 — Traitements Batch et analyses](#6-sprint-2--traitements-batch-et-analyses)
7. [Sprint 3 — Streaming temps réel](#7-sprint-3--streaming-temps-réel)
8. [Sprint 3 — Machine Learning distribué (churn)](#8-sprint-3--machine-learning-distribué-prédiction-du-churn)
9. [Tests et couverture](#9-tests-et-couverture)
10. [Vérifications](#10-vérifications)
11. [Utilisation quotidienne](#11-utilisation-quotidienne)
12. [Ports et interfaces](#12-ports-et-interfaces)
13. [Structure du projet](#13-structure-du-projet)
14. [Documentation](#14-documentation)
15. [Problèmes fréquents](#15-problèmes-fréquents)

---

## 1. Architecture générale

La plateforme repose sur une architecture Lambda combinant le traitement Batch et le traitement Streaming.

### 1.1 Architecture globale

```text
                  SIMULATEUR CDR
                         |
                         v
                   KAFKA BROKER
                         |
              +----------+----------+
              |                     |
              v                     v
       BATCH PROCESSING       STREAM PROCESSING
              |                     |
              v                     v
       Spark Batch          Spark Structured
                                Streaming
              |                     |
              v                     v
             HDFS             Détection anomalies
              |                     |
              v                     v
            Hive             Kafka network-alerts
              |
              v
       Analyses SQL
              |
              v
          Airflow
       Orchestration
```

### 1.2 Sprint 1 — Infrastructure et ingestion

Le premier sprint met en place l'infrastructure Big Data :

- Génération des CDR avec Python.
- Publication des événements dans Kafka.
- Ingestion et nettoyage des données avec Spark.
- Stockage des données dans HDFS au format Parquet.
- Organisation des données par partitions temporelles.
- Accès SQL aux données avec Hive.

### 1.3 Sprint 2 — Traitements Batch

Le deuxième sprint ajoute les traitements analytiques :

- Calcul des KPI quotidiens.
- Classement des meilleurs clients.
- Analyse des performances des cellules.
- Construction des profils clients.
- Scoring du churn.
- Création des tables analytiques Hive.
- Orchestration des traitements avec Airflow.

Les résultats sont stockés dans HDFS et exposés dans Hive.

### 1.4 Sprint 3 — Streaming temps réel

Le troisième sprint ajoute un module de surveillance réseau en temps réel.

```text
simulator/cdr_producer.py
          |
          v
    Kafka: cdr-events
          |
          v
 Spark Structured Streaming
          |
          v
    Règles de détection
          |
          v
    Kafka: network-alerts
```

Le module détecte quatre catégories d'anomalies :

| Anomalie | Description |
|---|---|
| CELL_OVERLOAD | Surcharge d'une cellule réseau |
| HIGH_FAILURE_RATE | Taux élevé d'appels échoués |
| DATA_SPIKE | Pic de consommation DATA |
| LATENCY_OR_TIMEOUT | Latence élevée ou timeout |

Le job `spark/jobs/job_cdr_ingestion.py` reste indépendant et conserve son rôle d'ingestion des données vers HDFS.

### 1.5 Sprint 3 — Machine Learning distribué

Le second volet du Sprint 3 ajoute un module de prédiction du churn avec Spark MLlib.

```text
 Dataset client (CRM simulé)
          |
          v
   Spark MLlib : Pipeline
   (imputation, encodage, normalisation)
          |
          v
   Comparaison de 4 classifieurs
   (CV stratifiée 5-fold)
          |
          +--> HDFS /data/models/churn_model_v1
          +--> Hive churn_model_metrics
          |
          v
   Scoring des clients
          |
          v
   Hive churn_ml_predictions
```

Le module est décrit à la section 8 et dans [docs/sprint-3-ml.md](docs/sprint-3-ml.md).

---

## 2. Prérequis

| Outil | Version | Utilisation |
|---|---|---|
| Docker Desktop | 4.x | Conteneurs |
| Docker Compose | V2 | Orchestration |
| Git | Récent | Gestion du code |
| Python | 3.10 à 3.11 recommandé | Simulateur et tests |
| Java | 11 | Exécution PySpark 3.5.3 localement |
| RAM | 8 Go minimum alloués à Docker | Infrastructure |
| Disque | 50 Go libres recommandés | Images et données |

### Configuration Docker sous Windows

Créer le fichier :

`C:\Users\VOTRE_NOM\.wslconfig`

```ini
[wsl2]
memory=8GB
processors=4
```

Puis exécuter dans PowerShell :

```powershell
wsl --shutdown
```

Redémarrer ensuite Docker Desktop.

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

| Service | Image | Rôle |
|---|---|---|
| NameNode | bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 | Métadonnées HDFS |
| DataNode | bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8 | Stockage distribué |
| ResourceManager | bde2020/hadoop-resourcemanager:2.0.0-hadoop3.2.1-java8 | Gestion YARN |
| NodeManager | bde2020/hadoop-nodemanager:2.0.0-hadoop3.2.1-java8 | Exécution YARN |
| Zookeeper | confluentinc/cp-zookeeper:7.5.0 | Coordination Kafka |
| Kafka | confluentinc/cp-kafka:7.5.0 | Messagerie |
| Spark | apache/spark:3.5.3 | Traitements distribués |
| Hive | apache/hive:3.1.3 | Entrepôt SQL |
| Airflow | apache/airflow:2.10.5-python3.11 | Orchestration |

Les images sont téléchargées automatiquement lors du premier démarrage de Docker Compose.

---

## 4. Installation et démarrage

### Étape 1 — Récupérer le projet

```bash
git clone https://github.com/maha625/telecom-bda.git
cd telecom-bda
```

### Étape 2 — Démarrer Hadoop

```bash
docker compose up -d namenode datanode1 datanode2 resourcemanager nodemanager
```

Vérifier l'interface HDFS :

http://localhost:9870

Résultat attendu : deux DataNodes actifs.

### Étape 3 — Créer les dossiers HDFS

```bash
docker exec namenode hdfs dfs -mkdir -p /data/raw/cdr
docker exec namenode hdfs dfs -mkdir -p /data/processed/cdr_aggregated
docker exec namenode hdfs dfs -mkdir -p /data/processed
docker exec namenode hdfs dfs -mkdir -p /data/ml/churn_dataset
docker exec namenode hdfs dfs -mkdir -p /data/models
docker exec namenode hdfs dfs -mkdir -p /checkpoints
docker exec namenode hdfs dfs -mkdir -p /user/hive/warehouse

docker exec namenode hdfs dfs -chmod -R 777 /data /checkpoints /user
```

### Étape 4 — Démarrer Kafka et créer les topics

```bash
docker compose up -d zookeeper kafka
```

Créer les trois topics :

```bash
docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic cdr-events --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic network-alerts --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic billing-events --partitions 3 --replication-factor 1
```

Vérifier :

```bash
docker exec kafka kafka-topics --list --bootstrap-server kafka:29092
```

### Étape 5 — Installer les dépendances Python

Depuis la racine du projet :

```powershell
cd simulator
.\.venv311\Scripts\Activate.ps1
python -m pip install -r requirements.txt
cd ..
```

Pour créer un environnement Python compatible si nécessaire :

```bash
conda create -n telecom-bda python=3.11 -y
conda activate telecom-bda
```

Puis :

```bash
python -m pip install -r simulator/requirements.txt
```

**Compatibilité :**

- PySpark 3.5.3.
- Python 3.8 à 3.11.
- Java 11.

Pour les tests Spark exécutés localement, vérifier également `JAVA_HOME`.

### Étape 6 — Démarrer Spark et Hive

```bash
docker compose up -d spark-master spark-worker hive-server
```

Vérifier :

```bash
docker compose ps
```

Interface Spark :

http://localhost:8080

### Étape 7 — Générer et envoyer les CDR

```bash
cd simulator
python cdr_producer.py 60
```

Le producteur envoie les événements CDR dans Kafka pendant la durée configurée.

Pour consulter quelques messages :

```bash
docker exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic cdr-events --from-beginning --max-messages 5
```

---

## 5. Sprint 1 — Infrastructure et ingestion

### 5.1 Ingestion Kafka vers HDFS

Le job `spark/jobs/job_cdr_ingestion.py` consomme les événements CDR depuis Kafka, effectue les transformations nécessaires et écrit les données dans HDFS au format Parquet.

Lancement :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_cdr_ingestion.py
```

Vérifier les fichiers :

```bash
docker exec namenode hdfs dfs -ls -R /data/raw/cdr
```

Les données sont organisées par partitions temporelles :

```text
/data/raw/cdr/
    year=YYYY/
        month=MM/
            day=DD/
                part-*.parquet
```

**Remarque :** la réplication HDFS est configurée à deux copies pour correspondre aux deux DataNodes.

### 5.2 Création des tables Hive

```bash
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql

docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql
```

Tester :

```bash
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT call_type, COUNT(*) FROM telecom.cdr_raw GROUP BY call_type;"
```

---

## 6. Sprint 2 — Traitements Batch et analyses

### 6.1 Jobs Spark Batch

Le Sprint 2 comprend quatre jobs analytiques.

| Job | Fonction |
|---|---|
| job_daily_kpi.py | Calcul des KPI quotidiens |
| job_top_clients.py | Classement des meilleurs clients |
| job_cell_analysis.py | Analyse des performances des cellules |
| job_churn_scoring.py | Profil client et scoring du churn |

Le fichier `spark/jobs/common.py` centralise les fonctions communes aux différents jobs.

### 6.2 Lancement des jobs

Le script suivant permet de lancer les traitements :

```bash
bash spark/run_batch.sh
```

Sous Windows CMD, les jobs peuvent être exécutés séparément :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_daily_kpi.py

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_top_clients.py

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_cell_analysis.py

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/jobs/job_churn_scoring.py
```

Pour traiter une date particulière :

```bash
bash spark/run_batch.sh 2026-12-11
```

### 6.3 Résultats HDFS

Les résultats sont stockés dans les répertoires suivants :

| Traitement | Chemin HDFS |
|---|---|
| KPI quotidiens | /data/processed/cdr_daily_kpi |
| Top clients | /data/processed/top_clients |
| Performance cellules | /data/processed/cell_performance |
| Profils clients | /data/processed/client_profile |
| Prédictions churn | /data/processed/churn_predictions |

Vérifier :

```bash
docker exec namenode hdfs dfs -ls -R /data/processed
```

### 6.4 Tables analytiques Hive

Les cinq tables analytiques sont :

| Table | Contenu |
|---|---|
| cdr_daily_kpi | KPI quotidiens |
| top_clients | Classement des clients |
| cell_performance | Performances réseau |
| client_profile | Profils clients |
| churn_predictions | Scores de churn |

Exécuter les requêtes analytiques :

```bash
docker cp hive/analytics_queries.hql hive-server:/tmp/analytics_queries.hql

docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/analytics_queries.hql
```

### 6.5 Orchestration Airflow

Airflow permet de planifier les jobs batch.

Les trois DAGs sont :

| DAG | Fréquence | Traitements |
|---|---|---|
| hourly_cdr_ingestion | Chaque heure | Ingestion CDR |
| daily_batch_jobs | Chaque jour à 1 h | KPI, top clients, cellules |
| weekly_churn_scoring | Chaque dimanche à 2 h | Profil client et churn |

Démarrer Airflow :

```bash
docker compose up -d postgres airflow
```

Interface :

http://localhost:8081

Vérifier les DAGs :

```bash
docker exec airflow airflow dags list
```

Vérifier les erreurs :

```bash
docker exec airflow airflow dags list-import-errors
```

Déclencher manuellement les traitements :

```bash
docker exec airflow airflow dags trigger hourly_cdr_ingestion

docker exec airflow airflow dags trigger daily_batch_jobs

docker exec airflow airflow dags trigger weekly_churn_scoring
```

Les identifiants administrateur configurés pour le développement local doivent être consultés dans la configuration Airflow du projet. Ne pas utiliser ces identifiants de développement en production.

---

## 7. Sprint 3 — Streaming temps réel

### 7.1 Objectif

Le Sprint 3 introduit un module de surveillance réseau en temps réel.

L'objectif est de consommer les événements CDR depuis Kafka avec Spark Structured Streaming, de détecter quatre catégories d'anomalies réseau et de publier les alertes dans le topic Kafka `network-alerts`.

Le job d'ingestion Batch `job_cdr_ingestion.py` reste indépendant et conserve son rôle d'écriture dans HDFS.

### 7.2 Architecture du pipeline

```text
simulator/cdr_producer.py
          |
          v
    Kafka: cdr-events
          |
          v
 Spark Structured Streaming
          |
          v
  Agrégation et analyse
          |
          v
    Règles de détection
          |
          v
    Kafka: network-alerts
```

### 7.3 Règles de détection

Quatre règles sont implémentées.

#### CELL_OVERLOAD — Surcharge d'une cellule

Détecte une cellule réseau dépassant 500 appels sur une fenêtre d'une minute.

- Indicateur : nombre d'appels par cellule.
- Seuil : strictement supérieur à 500.
- Fenêtre : 1 minute.
- Glissement : 30 secondes.

#### HIGH_FAILURE_RATE — Taux d'échec élevé

Détecte un taux d'appels échoués supérieur à 15 % sur cinq minutes.

Formule :

```text
Taux d'échec = (Nombre FAILED / Nombre total d'appels) * 100
```

- Seuil : strictement supérieur à 15 %.
- Fenêtre : 5 minutes.
- Glissement : 1 minute.

#### DATA_SPIKE — Pic de consommation DATA

Détecte une consommation totale supérieure à 1 000 000 MB par zone sur une heure.

- Indicateur : somme de `data_mb` par zone.
- Seuil : strictement supérieur à 1 000 000 MB.
- Fenêtre : 1 heure.
- Glissement : 5 minutes.

#### LATENCY_OR_TIMEOUT — Latence élevée ou timeout

Détecte les événements présentant au moins une des conditions suivantes :

- Statut `TIMEOUT`.
- Latence strictement supérieure à 2 000 ms.

Le seuil de 2 000 ms est une hypothèse technique de simulation : le cahier des charges ne spécifie pas de seuil numérique.

### 7.4 Format des alertes

Les alertes sont publiées dans le topic `network-alerts` au format JSON :

```json
{
  "call_id": "example-call-id",
  "cell_id": "CELL_MEK_242",
  "zone": "MEKNES",
  "status": "TIMEOUT",
  "latency_ms": 7735,
  "threshold": 2000,
  "message": "Timeout ou latence réseau élevée.",
  "alert_type": "LATENCY_OR_TIMEOUT"
}
```

### 7.5 Tests et validation

Les règles de détection sont couvertes par `tests/test_streaming.py`. La latence de bout en bout (production du CDR → réception de l'alerte) se mesure avec trois terminaux, dans cet ordre :

```bash
# Terminal 1 : consommateur de mesure
python simulator/measure_alert_latency.py 150

# Terminal 2 : traitement des CDR et publication des alertes
python simulator/python_stream_processor.py

# Terminal 3 : générateur de CDR
python simulator/cdr_producer.py 120
```

Le protocole et le résultat mesuré (latence moyenne 23,09 ms, maximale 190 ms sur les 264 alertes mesurables ; 1 256 alertes sans timestamp n'ont pas pu être mesurées) sont détaillés dans [docs/sprint-3-streaming.md](docs/sprint-3-streaming.md). Ce test utilise un traitement Python : il vérifie la chaîne Kafka et ne mesure pas le job Spark Structured Streaming lui-même.

### 7.6 Lancement du job Spark Structured Streaming

Le job est `spark/streaming/cdr_stream.py` (dossier monté sur `/opt/streaming` dans `spark-master`). Les commandes de lancement ne figuraient pas dans la version précédente de ce README (la section était tronquée) et n'ont pas été rédigées ici faute de pouvoir les exécuter.

> **Point d'attention pour le responsable du module streaming.** `create_spark_session()` configure le connecteur Kafka `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0` (Spark 4.3, Scala 2.13), alors que le cluster utilise `apache/spark:3.5.3` (Scala 2.12), pour lequel le job d'ingestion emploie `spark-sql-kafka-0-10_2.12:3.5.3`. À vérifier avant la démonstration.

---

## 8. Sprint 3 — Machine Learning distribué (prédiction du churn)

> Documentation détaillée : [docs/sprint-3-ml.md](docs/sprint-3-ml.md).

### 8.1 Objectif

Entraîner avec Spark MLlib un modèle qui prédit les clients susceptibles de résilier, comparer quatre classifieurs par validation croisée stratifiée 5-fold, vérifier les critères du cahier des charges et exposer les scores dans Hive pour le Dashboard ML (Sprint 4).

| Critère | Seuil |
|---|---|
| AUC-ROC | ≥ 0,80 |
| Précision | ≥ 75 % |
| Rappel | ≥ 70 % |

### 8.2 Architecture du module

```text
 job_generate_churn_dataset.py         job_train_churn_model.py            job_score_churn_ml.py
 (clients + étiquette churn)           (CV 5-fold stratifiée, 4 modèles)   (scores des clients)
            |                                      |                                 |
            v                                      v                                 v
 /data/ml/churn_dataset  ------>  /data/models/churn_model_v1/  ------>  /data/processed/churn_predictions_ml
 (Hive : churn_dataset)           /data/ml/churn_model_metrics            (Hive : churn_ml_predictions)
                                  (Hive : churn_model_metrics)
                                  docs/ml/metrics_report.{md,json}
```

Pipeline MLlib : `SQLTransformer → Imputer → SQLTransformer → StringIndexer → OneHotEncoder → VectorAssembler → StandardScaler → classifieur`. Les classifieurs comparés sont Logistic Regression, Decision Tree, Random Forest et GBT.

### 8.3 Données

Les CDR ne contiennent ni réclamations, ni type de contrat, ni étiquette de départ. Le module génère donc un dataset client **synthétique** et reproductible (volume d'appels mensuel, consommation DATA, réclamations, ancienneté, type de contrat, avec 3 % de valeurs manquantes). Les métriques valident la chaîne MLlib ; elles ne préjugent pas de la performance sur de vrais clients (voir [docs/sprint-3-ml.md](docs/sprint-3-ml.md), section 2).

### 8.4 Prérequis

1. Mettre à jour les conteneurs pour monter `spark/ml` et `docs/ml` :

```bash
docker compose up -d spark-master
```

2. Rejouer la création des tables Hive (les instructions sont rejouables) :

```bash
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql
```

3. Vérifier que numpy est présent dans le conteneur Spark (requis par PySpark MLlib) :

```bash
docker exec spark-master python3 -c "import numpy; print(numpy.__version__)"
docker exec -u root spark-master pip3 install numpy     # seulement si la commande précédente échoue
```

### 8.5 Lancement

Pipeline complet (dataset, entraînement, scoring, réparation des partitions Hive) :

```bash
bash spark/run_ml.sh                  # 50 000 clients, grilles complètes
bash spark/run_ml.sh 20000 --quick    # démonstration rapide
```

Ou job par job :

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/ml/job_generate_churn_dataset.py --rows 50000

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/ml/job_train_churn_model.py

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/ml/job_score_churn_ml.py --date 2026-12-19
```

Options principales : `--quick` (grilles réduites), `--folds` (5 par défaut), `--noise` (difficulté du dataset), `--threshold` (seuil de `churn_flag`, 0,5 par défaut).

### 8.6 Résultats

| Contenu | Chemin HDFS | Table Hive |
|---|---|---|
| Dataset client | `/data/ml/churn_dataset` | `telecom.churn_dataset` |
| Meilleur modèle | `/data/models/churn_model_v1/` | — |
| Métriques par entraînement | `/data/ml/churn_model_metrics` | `telecom.churn_model_metrics` |
| Scores des clients | `/data/processed/churn_predictions_ml` | `telecom.churn_ml_predictions` |

```bash
docker exec namenode hdfs dfs -ls /data/models/churn_model_v1
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT model_name, is_best, test_auc_roc, test_precision, test_recall, meets_criteria FROM telecom.churn_model_metrics;"
```

Le rapport lisible de chaque entraînement est écrit dans `docs/ml/metrics_report.md` (et `.json`). Les requêtes d'analyse (comparaison des modèles, distribution des risques, clients les plus à risque) se trouvent à la fin de `hive/analytics_queries.hql`.

`churn_ml_predictions` est distincte de `churn_predictions` (scoring par règles du Sprint 2) pour que les deux jobs ne s'écrasent pas mutuellement ; les deux tables ont le même schéma.

### 8.7 Orchestration Airflow

Le DAG `monthly_churn_ml` s'exécute le 1er de chaque mois à 3 h :

```text
generate_dataset -> train_model -> score_clients -> repair_hive_partitions
```

```bash
docker exec airflow airflow dags list-import-errors
docker exec airflow airflow dags trigger monthly_churn_ml
```

### 8.8 Notebook Jupyter

`notebooks/churn_model_training.ipynb` déroule la chaîne complète avec graphiques (taux de churn par contrat, folds stratifiés, comparaison des modèles, ROC, importance des variables). Il est fourni exécuté. Pour le relancer en local :

```bash
python -m pip install jupyter matplotlib pandas
jupyter notebook notebooks/churn_model_training.ipynb
```

Les paramètres `ROWS` et `QUICK` de la première cellule règlent la taille et la durée (environ 2 à 3 minutes pour 6 000 clients en mode rapide sur un seul cœur).

---

## 9. Tests et couverture

Les tests s'exécutent en session Spark locale (Java 11 ou 17 requis, `JAVA_HOME` défini). Depuis la racine du projet :

```bash
python -m pytest -q
```

| Fichier | Contenu |
|---|---|
| `tests/test_cdr.py` | Générateur de CDR |
| `tests/test_spark_jobs.py` | Jobs batch du Sprint 2 |
| `tests/test_streaming.py` | Règles de détection et configuration du streaming |
| `tests/test_ml_churn.py` | Module ML : dataset, pipeline, folds stratifiés, entraînement, scoring, DAG |

`pytest.ini` active `pytest-cov` et fait échouer la commande si la couverture des modules métier est inférieure à **70 %**. La suite complète prend environ 2 minutes (les tests ML entraînent de vrais modèles MLlib).

---

## 10. Vérifications

| Vérification | Commande ou URL | Résultat attendu |
|---|---|---|
| 2 DataNodes actifs | http://localhost:9870 | 2 Live Nodes |
| YARN | http://localhost:8088 | Page ResourceManager |
| Spark | http://localhost:8080 | 1 worker ALIVE |
| Topics Kafka | `docker exec kafka kafka-topics --list --bootstrap-server kafka:29092` | 3 topics |
| Tests et couverture | `python -m pytest -q` | Tous les tests passent, couverture ≥ 70 % |
| Réplication HDFS | `docker exec namenode hdfs fsck /data/raw/cdr` | HEALTHY, réplication 2 |
| Hive | Requête sur `telecom.cdr_raw` | Résultats affichés |
| Sorties batch | `docker exec namenode hdfs dfs -ls -R /data/processed` | Les dossiers de résultats sont présents |
| Tables Sprint 2 | `SHOW TABLES IN telecom;` | `cdr_daily_kpi`, `cell_performance`, `client_profile`, `top_clients`, `churn_predictions` |
| Tables Sprint 3 ML | `SHOW TABLES IN telecom;` | `churn_dataset`, `churn_model_metrics`, `churn_ml_predictions` |
| Modèle ML sauvegardé | `docker exec namenode hdfs dfs -ls /data/models/churn_model_v1` | Dossiers `metadata` et `stages` |
| Rapport de métriques | `docs/ml/metrics_report.md` | Critères AUC, précision et rappel affichés |
| Interface Airflow | http://localhost:8081 | Les quatre DAGs sont visibles |
| DAGs Airflow | `docker exec airflow airflow dags list` | `hourly_cdr_ingestion`, `daily_batch_jobs`, `weekly_churn_scoring`, `monthly_churn_ml` |

### Test de tolérance aux pannes

```bash
docker stop datanode2
docker exec namenode hdfs fsck /data/raw/cdr
docker start datanode2
```

Les données doivent rester lisibles avec un seul DataNode.

---

## 11. Utilisation quotidienne

| Action | Commande |
|---|---|
| Démarrer tout | `docker compose up -d` |
| Arrêter (données conservées) | `docker compose stop` |
| Voir l'état | `docker compose ps` |
| Voir les logs d'un service | `docker logs NOM_CONTENEUR --tail 50` |
| Redémarrer un service | `docker compose restart NOM_SERVICE` |
| Tout supprimer **avec les données** | `docker compose down -v` |

> **Attention :** `docker compose down -v` supprime les volumes (HDFS, Kafka, tables Hive). Il faudra refaire la section 4, puis les sections 5 à 8 (dont l'installation de numpy dans `spark-master`). Sans `-v`, les données sont conservées.

Si la machine est lente, démarrez les services par groupes (comme aux étapes 2, 4 et 6 de la section 4) plutôt que tous ensemble.

---

## 12. Ports et interfaces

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

## 13. Structure du projet

```text
telecom-bda/
|-- docker-compose.yml        # Tous les services
|-- hadoop/
|   `-- hadoop.env            # Configuration Hadoop (replication = 2)
|-- kafka/
|   `-- create_topics.sh      # Création des 3 topics
|-- spark/jobs/               # Sprint 2 : traitements batch
|   |-- common.py             # Utilitaires et optimisations Spark
|   |-- job_cdr_ingestion.py  # Kafka -> nettoyage -> HDFS (Parquet)
|   |-- job_daily_kpi.py      # KPI quotidiens
|   |-- job_top_clients.py    # Classement des meilleurs clients
|   |-- job_cell_analysis.py  # Performance des cellules
|   `-- job_churn_scoring.py  # Profils clients et score de churn (règles)
|-- spark/streaming/          # Sprint 3 : streaming temps réel
|   |-- cdr_stream.py         # Spark Structured Streaming
|   |-- anomaly_detector.py   # Règles de détection
|   `-- streaming_config.py   # Seuils, fenêtres, topics
|-- spark/ml/                 # Sprint 3 : Machine Learning (MLlib)
|   |-- churn_config.py       # Chemins HDFS, seuils, constantes
|   |-- churn_dataset.py      # Génération du dataset client étiqueté
|   |-- churn_features.py     # Pipeline MLlib (imputation, encodage, scaler)
|   |-- churn_training.py     # Folds stratifiés, comparaison, métriques, rapport
|   |-- churn_scoring.py      # Scoring et niveaux de risque
|   |-- job_generate_churn_dataset.py
|   |-- job_train_churn_model.py
|   `-- job_score_churn_ml.py
|-- spark/run_batch.sh        # Lance ingestion et quatre jobs batch
|-- spark/run_ml.sh           # Lance dataset, entraînement et scoring ML
|-- airflow/
|   |-- Dockerfile            # Image Airflow avec client Docker
|   `-- dags/
|       |-- hourly_cdr_ingestion.py
|       |-- daily_batch_jobs.py
|       |-- weekly_churn_scoring.py
|       `-- monthly_churn_ml.py
|-- hive/
|   |-- create_tables.hql     # Tables brutes, analyses Sprint 2 et ML Sprint 3
|   `-- analytics_queries.hql # Requêtes analytiques Hive
|-- simulator/
|   |-- cdr_generator.py      # Génération d'un CDR
|   |-- cdr_producer.py       # Envoi vers Kafka
|   |-- generate_history.py   # Historique de CDR
|   |-- measure_alert_latency.py / python_stream_processor.py  # Test de latence E2E
|   `-- requirements.txt
|-- notebooks/
|   `-- churn_model_training.ipynb  # Entraînement traçable du modèle de churn
|-- tests/
|   |-- conftest.py           # Configuration PySpark locale
|   |-- test_cdr.py
|   |-- test_spark_jobs.py
|   |-- test_streaming.py
|   `-- test_ml_churn.py
|-- pytest.ini                # Seuil de couverture pytest-cov (70 %)
|-- docs/
|   |-- sprint-2-data-dictionary.md
|   |-- sprint-3-streaming.md
|   |-- sprint-3-ml.md
|   `-- ml/                   # Rapport de métriques du modèle (md + json)
`-- README.md
```

---

## 14. Documentation

| Document | Contenu |
|---|---|
| [docs/sprint-2-data-dictionary.md](docs/sprint-2-data-dictionary.md) | Schéma CDR, tables Hive du Sprint 2, jobs batch |
| [docs/sprint-3-streaming.md](docs/sprint-3-streaming.md) | Règles de détection, fenêtres, format des alertes, test de latence |
| [docs/sprint-3-ml.md](docs/sprint-3-ml.md) | Module ML : données, pipeline, validation croisée, tables, tests, limites |
| [docs/ml/metrics_report.md](docs/ml/metrics_report.md) | Rapport de métriques du dernier entraînement |
| [notebooks/churn_model_training.ipynb](notebooks/churn_model_training.ipynb) | Notebook d'entraînement traçable |

---

## 15. Problèmes fréquents

| Symptôme | Cause probable et solution |
|---|---|
| `File ... /\ does not exist` au `spark-submit` | Commande multi-lignes tapée dans `cmd`. La mettre **sur une seule ligne**. |
| `pytest` : `tests/` introuvable | Vous n'êtes pas à la racine du projet : `cd telecom-bda`. |
| `pytest` : Java introuvable | Installer Java 11 ou 17 et définir `JAVA_HOME`. |
| Un seul DataNode visible | `docker compose restart datanode1 datanode2`, puis attendre 1 minute. |
| Conteneur qui redémarre en boucle | `docker logs NOM_CONTENEUR --tail 50`. |
| Machine très lente ou conteneurs tués | Manque de RAM : augmenter `.wslconfig` ou démarrer moins de services. |
| Le simulateur ne se connecte pas | Vérifier que Kafka est `Up` et utiliser `localhost:9092` depuis l'hôte. |
| `Connection refused` du job Spark vers Kafka | Kafka arrêté, ou aucun message envoyé (relancer le simulateur). |
| Spark ne trouve pas le connecteur Kafka | Pas d'accès Internet depuis le conteneur (réseau, proxy, pare-feu). |
| `beeline` : `Connection refused` | Hive n'a pas fini de démarrer : attendre 1 à 2 minutes. |
| Table Hive vide | Relancer `MSCK REPAIR TABLE telecom.cdr_raw;` (ou `telecom.churn_ml_predictions` pour les scores ML). |
| Tables Hive disparues | `docker compose down -v` a été utilisé : rejouer `create_tables.hql`. |
| Port déjà utilisé | Un autre programme occupe le port : l'arrêter ou changer le port dans `docker-compose.yml`. |
| `ModuleNotFoundError: numpy` dans un job ML | `docker exec -u root spark-master pip3 install numpy` (à refaire si le conteneur est recréé). |
| `/opt/ml/job_...py` introuvable | `spark-master` n'a pas les nouveaux volumes : `docker compose up -d spark-master`. |
| `[WARN] Rapport non écrit dans /opt/reports` | Le dossier `docs/ml` n'est pas accessible en écriture depuis le conteneur. Le modèle et les métriques Hive sont écrits quand même ; relever les droits du dossier (`chmod 777 docs/ml`) pour obtenir le rapport. |
| Critères ML non atteints | Normal avec `--noise 1.0` ou `--quick` sur peu de données ; voir la section 2 de `docs/sprint-3-ml.md`. |
| `churn_ml_predictions` vide dans Hive | `MSCK REPAIR TABLE telecom.churn_ml_predictions;` après le scoring (fait par `run_ml.sh` et par le DAG). |


---

## 16. Sprint 4 — Personne 2 : dashboards, rapport et soutenance

Lancement et vérification de toute la plateforme : `python run_all.py` (voir [docs/guide-deploiement.md](docs/guide-deploiement.md)).
Superset : http://localhost:8089 (admin / admin).

| Livrable | Fichier |
|---|---|
| Agrégats des dashboards | `spark/jobs/job_dashboard_marts.py` |
| Dashboards Commercial et ML | `superset/create_dashboards.py`, `superset/exports/` |
| Rapport final | `docs/Rapport_TelecomBDA.docx` (et `.pdf`) |
| Support de soutenance | `docs/Soutenance_TelecomBDA.pptx` |
