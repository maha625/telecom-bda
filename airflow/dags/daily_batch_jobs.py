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
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="daily_batch_jobs",
    description="KPI quotidiens, top clients et analyse des cellules",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 1 * * *",
    catchup=False,
    tags=["sprint-2", "daily", "batch"],
) as dag:
    daily_kpi = BashOperator(
        task_id="daily_kpi",
        bash_command=SPARK_SUBMIT + "/opt/jobs/job_daily_kpi.py",
    )
    top_clients = BashOperator(
        task_id="top_clients",
        bash_command=SPARK_SUBMIT + "/opt/jobs/job_top_clients.py",
    )
    cell_analysis = BashOperator(
        task_id="cell_analysis",
        bash_command=SPARK_SUBMIT + "/opt/jobs/job_cell_analysis.py",
    )

    daily_kpi >> top_clients >> cell_analysis
