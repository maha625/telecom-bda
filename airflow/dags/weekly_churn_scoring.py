from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


SPARK_SUBMIT = (
    "docker exec spark-master /opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--conf spark.hadoop.dfs.replication=2 "
)

default_args = {
    "owner": "telecom-bda",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=15),
}

with DAG(
    dag_id="weekly_churn_scoring",
    description="Profil hebdomadaire des clients et scoring de churn",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 2 * * 0",
    catchup=False,
    tags=["sprint-2", "weekly", "churn"],
) as dag:
    churn_scoring = BashOperator(
        task_id="churn_scoring",
        bash_command=SPARK_SUBMIT + "/opt/jobs/job_churn_scoring.py",
    )
