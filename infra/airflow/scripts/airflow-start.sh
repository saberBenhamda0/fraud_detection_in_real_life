#!/usr/bin/env bash
# Airflow is behind the "airflow" compose profile so it only uses RAM when you need it.
source "$(dirname "$0")/common.sh"; require_env
"${COMPOSE[@]}" --profile airflow up -d --build airflow-postgres airflow
echo "Airflow UI: http://localhost:8082 (user/password from infra/.env)"