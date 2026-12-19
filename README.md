# TelecomBDA — Plateforme Big Data Télécom

Projet Big Data — ENSAM Meknès, filière ILSI 5A (2026/2027).

Encadrant : Pr. S. Amri.

Plateforme Big Data end-to-end pour l'opérateur fictif **TelecomMa**, basée sur une architecture Lambda et utilisant Hadoop, Kafka, Spark, Hive et Airflow. L'ensemble de l'infrastructure est déployé avec Docker Compose.

Le projet couvre trois axes :
- **Sprint 1 :** Infrastructure Big Data et ingestion des CDR.
- **Sprint 2 :** Traitements Batch, analyses décisionnelles et orchestration.
- **Sprint 3 :** Traitement Streaming en temps réel et détection des anomalies réseau.

---

## Sommaire

1. [Architecture générale](#1-architecture-générale)
2. [Prérequis](#2-prérequis)
3. [Images Docker utilisées](#3-images-docker-utilisées)
4. [Installation et démarrage](#4-installation-et-démarrage)
5. [Sprint 1 — Infrastructure et ingestion](#5-sprint-1--infrastructure-et-ingestion)
6. [Sprint 2 — Traitements Batch et analyses](#6-sprint-2--traitements-batch-et-analyses)
7. [Sprint 3 — Streaming temps réel](#7-sprint-3--streaming-temps-réel)
8. [Tests et couverture](#8-tests-et-couverture)
9. [Vérifications](#9-vérifications)
10. [Utilisation quotidienne](#10-utilisation-quotidienne)
11. [Ports et interfaces](#11-ports-et-interfaces)
12. [Structure du projet](#12-structure-du-projet)
13. [Documentation](#13-documentation)
14. [Problèmes fréquents](#14-problèmes-fréquents)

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

Le seuil de 2 000 ms