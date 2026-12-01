#!/usr/bin/env bash
set -euo pipefail

export SPARK_DRIVER_HOST="${SPARK_DRIVER_HOST:-streaming}"
exec /bin/bash /opt/app/infra/spark/submit.sh "${SPARK_APP:-/opt/app/streaming/app.py}" "$@"
