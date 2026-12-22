#!/bin/bash
# Lance TOUT le module ML d'un coup : démarrage des services, dossiers HDFS, tables Hive,
# numpy, dataset, entraînement, scoring et vérifications.
# Usage : bash run_all_ml.sh [NB_CLIENTS]   (défaut 20000, mode rapide)
# Prérequis : Docker Desktop lancé, terminal ouvert à la racine du projet.
set -e
ROWS="${1:-20000}"
HIVE="docker exec hive-server beeline -u jdbc:hive2://localhost:10000"
SUBMIT="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2"

step() { echo; echo "=== $1 ==="; }
# Un conteneur Hive arrêté ne redémarre pas (le schéma Derby existe déjà : "NUCLEUS_ASCII already exists").
# On le recrée : les tables sont EXTERNES, les données restent dans HDFS.
ensure_hive() {
  if [ "$(docker inspect -f '{{.State.Running}}' hive-server 2>/dev/null)" = "false" ]; then
    echo "  Hive est arrêté : recréation du conteneur (les données HDFS sont conservées)"
    docker compose rm -sf hive-server >/dev/null 2>&1
  fi
  docker compose up -d hive-server
}
fail() { echo; echo "ECHEC à l'étape : $1"; echo "Copiez le message d'erreur ci-dessus avant de continuer."; exit 1; }

step "1/8 Démarrage de Hadoop"
docker compose up -d namenode datanode1 datanode2 resourcemanager nodemanager || fail "démarrage Hadoop"
for i in $(seq 1 30); do
  docker exec namenode hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (2)" && break
  echo "  attente des 2 DataNodes ($i/30)..."; sleep 10
  [ "$i" = 30 ] && fail "les 2 DataNodes ne sont pas actifs (voir http://localhost:9870)"
done
docker exec namenode hdfs dfsadmin -safemode wait

step "2/8 Dossiers HDFS"
docker exec namenode hdfs dfs -mkdir -p /data/ml /data/models /data/processed /user/hive/warehouse
docker exec namenode hdfs dfs -chmod -R 777 /data /user

step "3/8 Démarrage de Spark et Hive"
docker compose up -d spark-master spark-worker || fail "démarrage Spark"
ensure_hive || fail "démarrage Hive"

step "4/8 Tables Hive (attente de HiveServer2, jusqu'à 5 min)"
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
for i in $(seq 1 30); do
  if $HIVE -f /tmp/create_tables.hql >/tmp/hive_out.log 2>&1; then echo "  tables créées"; break; fi
  echo "  Hive pas prêt ($i/30)..."; sleep 10
  [ "$i" = 30 ] && { tail -20 /tmp/hive_out.log; fail "création des tables Hive"; }
done

step "5/8 numpy dans le conteneur Spark"
if ! docker exec spark-master python3 -c "import numpy" 2>/dev/null; then
  docker exec -u root spark-master pip3 install numpy || fail "installation de numpy"
fi
echo "  numpy ok"

step "6/8 Dataset client ($ROWS clients)"
$SUBMIT /opt/ml/job_generate_churn_dataset.py --rows "$ROWS" || fail "génération du dataset"

step "7/8 Entraînement et scoring (plusieurs minutes)"
$SUBMIT /opt/ml/job_train_churn_model.py --quick || fail "entraînement"
$SUBMIT /opt/ml/job_score_churn_ml.py || fail "scoring"

# Hive peut s'être arrêté pendant les jobs Spark (manque de mémoire) : on le relance.
echo "  (re)démarrage de Hive et attente..."
ensure_hive
for i in $(seq 1 30); do
  $HIVE -e "SELECT 1" >/dev/null 2>&1 && break
  echo "  Hive pas prêt ($i/30)..."; sleep 10
  [ "$i" = 30 ] && { docker logs hive-server --tail 30; fail "Hive ne répond pas (voir les logs ci-dessus ; augmenter la mémoire de Docker)"; }
done
$HIVE -f /tmp/create_tables.hql >/dev/null 2>&1 || { docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql; $HIVE -f /tmp/create_tables.hql || fail "recréation des tables Hive"; }
$HIVE -e "MSCK REPAIR TABLE telecom.churn_ml_predictions;" || fail "réparation des partitions Hive"

step "8/8 Vérifications"
docker exec namenode hdfs dfs -ls /data/models/churn_model_v1 || fail "modèle absent de HDFS"
$HIVE -e "SELECT model_name, is_best, ROUND(test_auc_roc,3) auc, ROUND(test_precision,3) prec, ROUND(test_recall,3) rappel, meets_criteria FROM telecom.churn_model_metrics;"
$HIVE -e "SELECT risk_level, COUNT(*) FROM telecom.churn_ml_predictions GROUP BY risk_level;"

echo; echo "TERMINÉ. Rapport : docs/ml/metrics_report.md"