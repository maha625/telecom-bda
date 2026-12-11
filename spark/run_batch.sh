#!/bin/bash
# Lance les 5 jobs batch et mesure le temps total (objectif : 1 M CDR en moins de 5 min).
# Usage : bash spark/run_batch.sh [YYYY-MM-DD]     (sans date : toutes les données)
set -e
DATE_ARG=""
[ -n "$1" ] && DATE_ARG="--date $1"

SUBMIT="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2"
START=$(date +%s)

# Ingestion Kafka -> HDFS (nécessite le connecteur Kafka)
$SUBMIT --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/jobs/job_cdr_ingestion.py
for job in job_daily_kpi job_top_clients job_cell_analysis job_churn_scoring; do
  echo "=== $job ==="
  $SUBMIT /opt/jobs/$job.py $DATE_ARG
done

echo "Durée totale : $(( $(date +%s) - START )) s"
