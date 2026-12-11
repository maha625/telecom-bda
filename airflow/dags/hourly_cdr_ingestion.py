from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


SPARK_SUBMIT = (
    "docker exec spark-master /opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 "
    "--conf spark.jars.ivy=/tmp/.ivy "
    "--conf spark.hadoop.dfs.replication=2 "
)

default_args = {
    "owner": "telecom-bda",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="hourly_cdr_ingestion",
    description="Ingestion horaire des CDR Kafka vers HDFS",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 * * * *",
    catchup=False,
    tags=["sprint-2", "hourly", "ingestion"],
) as dag:
    ingest_cdr = BashOperator(
        task_id="ingest_cdr_to_hdfs",
        bash_command=SPARK_SUBMIT + "/opt/jobs/job_cdr_ingestion.py",
    )
