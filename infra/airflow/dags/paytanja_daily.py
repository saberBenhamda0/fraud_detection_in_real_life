"""Daily PayTanja batch: Bronze -> Silver -> Gold.

Airflow only orchestrates. The Spark jobs run inside the spark-master container
through `docker exec`, so they use the same Iceberg catalog, packages and mounts
as the streaming job. `{{ ds }}` is the logical date, which makes reruns
deterministic (re-running a past day reprocesses that day).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = (
    "set -e\n"
    'spark_container="$(docker ps --quiet '
    '--filter "label=com.docker.compose.project=${PAYTANJA_COMPOSE_PROJECT:?Missing Compose project}" '
    '--filter "label=com.docker.compose.service=spark-master" '
    '--filter "label=com.docker.compose.oneoff=False")"\n'
    'if [[ -z "$spark_container" || "$spark_container" == *$\'\\n\'* ]]; then\n'
    '    echo "Expected one running spark-master in project $PAYTANJA_COMPOSE_PROJECT" >&2\n'
    "    exit 1\n"
    "fi\n"
    'docker exec "$spark_container" /opt/spark/bin/spark-submit '
    "--packages ${SPARK_PACKAGES} "
    "--conf spark.driver.host=spark-master "
)

default_args = {
    "owner": "paytanja",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="paytanja_daily",
    description="Nightly Bronze -> Silver -> Gold (card averages + daily risk KPIs)",
    schedule="0 2 * * *",          # every day at 02:00 UTC
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["paytanja", "batch"],
) as dag:

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=SPARK_SUBMIT + "/opt/app/batch/bronze_to_silver.py --date {{ ds }}",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=SPARK_SUBMIT + "/opt/app/batch/silver_to_gold.py --date {{ ds }}",
    )

    bronze_to_silver >> silver_to_gold
