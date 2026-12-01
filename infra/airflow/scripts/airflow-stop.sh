#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
require_env
"${COMPOSE[@]}" --profile airflow stop airflow airflow-postgres
