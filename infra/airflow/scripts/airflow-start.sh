#!/usr/bin/env bash
# Airflow is behind the "airflow" compose profile so it only uses RAM when you need it.
set -euo pipefail
source "$(dirname "$0")/common.sh"
require_env
"${COMPOSE[@]}" --profile airflow up -d --build airflow-postgres airflow
echo "Airflow credentials and host port are configured in infra/.env."
