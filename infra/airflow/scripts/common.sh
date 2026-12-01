#!/usr/bin/env bash

INFRA_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
ENV_FILE="${INFRA_DIR}/.env"
COMPOSE=(docker compose --env-file "${ENV_FILE}" -f "${INFRA_DIR}/docker-compose.yaml")

require_env() {
  if [[ ! -f "${ENV_FILE}" ]]; then
    printf 'Missing %s. Use the PowerShell initialization command in README.md.\n' "${ENV_FILE}" >&2
    return 1
  fi
}
