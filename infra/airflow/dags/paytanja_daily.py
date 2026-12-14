"""Run the daily Iceberg jobs sequentially on the dedicated batch container."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = "docker exec spark-batch bash /opt/app/infra/spark/submit-batch.sh "

default_args = {
    "owner": "paytanja",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="paytanja_daily",
    description="Nightly Bronze -> Silver -> Gold (card averages + daily risk KPIs + ML fraud scores)",
    schedule="0 2 * * *",          # every day at 02:00 UTC
    start_date=datetime(2026, 12, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["paytanja", "batch"],
) as dag:

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=SPARK_SUBMIT + "bronze_to_silver --date {{ ds }}",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=SPARK_SUBMIT + "silver_to_gold --date {{ ds }}",
    )

    ml_fraud = BashOperator(
        task_id="ml_fraud",
        bash_command=SPARK_SUBMIT + "ml_fraud --date {{ ds }}",
    )

    publish_ml = BashOperator(
        task_id="publish_ml",
        bash_command=SPARK_SUBMIT + "publish_ml --date {{ ds }}",
    )

    bronze_to_silver >> silver_to_gold >> ml_fraud >> publish_ml
