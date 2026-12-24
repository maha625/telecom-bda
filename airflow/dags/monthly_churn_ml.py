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
    "retries": 1,
    "retry_delay": timedelta(minutes=20),
}

with DAG(
    dag_id="monthly_churn_ml",
    description="Dataset client, entraînement MLlib du modèle de churn et scoring mensuel",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 3 1 * *",
    catchup=False,
    tags=["sprint-3", "monthly", "ml", "churn"],
) as dag:
    generate_dataset = BashOperator(
        task_id="generate_dataset",
        bash_command=SPARK_SUBMIT + "/opt/ml/job_generate_churn_dataset.py",
    )
    train_model = BashOperator(
        task_id="train_model",
        bash_command=SPARK_SUBMIT + "/opt/ml/job_train_churn_model.py",
        execution_timeout=timedelta(hours=2),
    )
    score_clients = BashOperator(
        task_id="score_clients",
        bash_command=SPARK_SUBMIT + "/opt/ml/job_score_churn_ml.py --date {{ ds }}",
    )
    repair_hive_partitions = BashOperator(
        task_id="repair_hive_partitions",
        bash_command=(
            "docker exec hive-server beeline -u jdbc:hive2://localhost:10000 "
            "-e \"MSCK REPAIR TABLE telecom.churn_ml_predictions;\""
        ),
    )

    refresh_marts = BashOperator(
        task_id="refresh_dashboard_marts",
        bash_command=SPARK_SUBMIT + "/opt/jobs/job_dashboard_marts.py",
    )

    generate_dataset >> train_model >> score_clients >> repair_hive_partitions >> refresh_marts
