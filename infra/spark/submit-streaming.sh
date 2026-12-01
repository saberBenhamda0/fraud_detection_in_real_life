#!/usr/bin/env bash
set -euo pipefail

export PYTHONPATH=/opt/app
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export PYTHONDONTWRITEBYTECODE=1

CATALOG="${ICEBERG_CATALOG:-paytanja}"
WAREHOUSE="${ICEBERG_WAREHOUSE:-file:///warehouse/iceberg}"
MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
PACKAGES="${SPARK_PACKAGES:-org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0}"
DRIVER_HOST="${SPARK_DRIVER_HOST:-spark-streaming}"
APP="${SPARK_APP:-/opt/app/streaming/app.py}"

if [[ "${MASTER}" != local* ]]; then
  python3 - <<'PY'
import json
import time
import urllib.request

url = "http://spark-master:8080/json/"
for _ in range(40):
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            payload = json.load(response)
        workers = payload.get("workers") or []
        if payload.get("aliveworkers", 0) >= 1 or workers:
            raise SystemExit(0)
    except SystemExit:
        raise
    except Exception:
        pass
    time.sleep(3)
raise SystemExit("Spark worker did not register with the master")
PY
fi

exec /opt/spark/bin/spark-submit \
  --master "${MASTER}" \
  --deploy-mode client \
  --packages "${PACKAGES}" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf "spark.driver.host=${DRIVER_HOST}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7100 \
  --conf spark.blockManager.port=7101 \
  --conf spark.driver.memory=1g \
  --conf spark.executor.memory=1g \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf "spark.sql.catalog.${CATALOG}=org.apache.iceberg.spark.SparkCatalog" \
  --conf "spark.sql.catalog.${CATALOG}.type=hadoop" \
  --conf "spark.sql.catalog.${CATALOG}.warehouse=${WAREHOUSE}" \
  --conf "spark.sql.defaultCatalog=${CATALOG}" \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.shuffle.partitions=6 \
  --conf spark.sql.autoBroadcastJoinThreshold=-1 \
  "${APP}"
