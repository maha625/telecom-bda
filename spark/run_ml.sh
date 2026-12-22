#!/bin/bash
# Lance le pipeline ML du churn : dataset -> entraînement (CV 5-fold) -> scoring, puis Hive.
# Usage : bash spark/run_ml.sh [NB_CLIENTS] [--quick]
#   NB_CLIENTS : taille du dataset synthétique (défaut 50000)
#   --quick    : grilles d'hyperparamètres réduites (démonstration, ~10x plus rapide)
set -e
ROWS="${1:-50000}"
QUICK=""
for arg in "$@"; do [ "$arg" = "--quick" ] && QUICK="--quick"; done
[ "$ROWS" = "--quick" ] && ROWS=50000

# PySpark MLlib a besoin de numpy dans le conteneur Spark
if ! docker exec spark-master python3 -c "import numpy" 2>/dev/null; then
  echo "numpy est absent du conteneur spark-master. Installer avec :"
  echo "  docker exec -u root spark-master pip3 install numpy"
  exit 1
fi

SUBMIT="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2"
START=$(date +%s)

echo "=== 1/3 Dataset client ($ROWS clients) ==="
$SUBMIT /opt/ml/job_generate_churn_dataset.py --rows "$ROWS"

echo "=== 2/3 Entraînement et comparaison des modèles ==="
$SUBMIT /opt/ml/job_train_churn_model.py $QUICK

echo "=== 3/3 Scoring des clients ==="
$SUBMIT /opt/ml/job_score_churn_ml.py

echo "=== Hive : réparation des partitions ==="
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "MSCK REPAIR TABLE telecom.churn_ml_predictions;"

echo "Durée totale : $(( $(date +%s) - START )) s"
echo "Rapport de métriques : docs/ml/metrics_report.md"
