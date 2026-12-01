#!/usr/bin/env bash
set -euo pipefail

cd /opt/app
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"

CATALOG="${ICEBERG_CATALOG:-paytanja}"
WAREHOUSE="${ICEBERG_WAREHOUSE:-file:///opt/warehouse/iceberg}"
MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
DRIVER_HOST="${SPARK_DRIVER_HOST:?set SPARK_DRIVER_HOST to the service running the driver}"

if [[ "${MASTER}" == spark://* ]]; then
  "${PYSPARK_PYTHON}" - "${MASTER}" <<'PY'
import json
import sys
import time
import urllib.request
from urllib.parse import urlsplit

host = urlsplit(sys.argv[1]).hostname
url = f"http://{host}:8080/json/"
for _ in range(40):
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            payload = json.load(response)
        if payload.get("aliveworkers", 0) >= 1:
            raise SystemExit(0)
    except (OSError, ValueError):
        pass
    time.sleep(3)
raise SystemExit("Spark worker did not register with the master")
PY
fi

exec /opt/spark/bin/spark-submit \
  --properties-file /opt/spark/conf/spark-defaults.conf \
  --master "${MASTER}" \
  --deploy-mode client \
  --conf "spark.driver.host=${DRIVER_HOST}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --driver-memory "${SPARK_DRIVER_MEMORY:-640m}" \
  --executor-memory "${SPARK_EXECUTOR_MEMORY:-640m}" \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=1 \
  --conf "spark.sql.catalog.${CATALOG}=org.apache.iceberg.spark.SparkCatalog" \
  --conf "spark.sql.catalog.${CATALOG}.type=hadoop" \
  --conf "spark.sql.catalog.${CATALOG}.warehouse=${WAREHOUSE}" \
  --conf "spark.sql.defaultCatalog=${CATALOG}" \
  --conf spark.sql.autoBroadcastJoinThreshold=-1 \
  "$@"
