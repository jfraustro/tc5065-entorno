#!/usr/bin/env bash
# Calcula las URLs públicas del Codespace y levanta el entorno.
set -euo pipefail
cd "$(dirname "$0")/.."
# En postStartCommand Codespaces no exporta CODESPACE_NAME: se lee de su archivo de entorno
if [ -z "${CODESPACE_NAME:-}" ] && [ -f /workspaces/.codespaces/shared/.env ]; then
  set -a; . /workspaces/.codespaces/shared/.env; set +a
fi
if [ -n "${CODESPACE_NAME:-}" ]; then
  dominio="${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN:-app.github.dev}"
  cat > .env <<FIN
WEBHOOK_URL=https://${CODESPACE_NAME}-5678.${dominio}/
PREFECT_UI_API_URL=https://${CODESPACE_NAME}-4200.${dominio}/api
N8N_PROXY_HOPS=1
FIN
fi
docker compose up -d
