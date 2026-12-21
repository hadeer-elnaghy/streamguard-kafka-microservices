#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROOT_ENV="${ROOT_DIR}/.env"

if [[ -f "${ROOT_ENV}" && "${1:-}" != "--force" ]]; then
  echo "[!] Root .env already exists. Pass --force to regenerate secrets."
  exit 0
fi

rand_hex() { openssl rand -hex "${1:-16}"; }
laravel_key() { echo "base64:$(openssl rand -base64 32)"; }

MYSQL_ROOT_PASS="$(rand_hex 16)"
MYSQL_APP_PASS="$(rand_hex 16)"
REDIS_PASS="$(rand_hex 16)"
GRAFANA_PASS="$(rand_hex 12)"

sed \
  -e "s|CHANGE_ME_MYSQL_ROOT_PASS|${MYSQL_ROOT_PASS}|g" \
  -e "s|CHANGE_ME_MYSQL_APP_PASS|${MYSQL_APP_PASS}|g" \
  -e "s|CHANGE_ME_REDIS_PASS|${REDIS_PASS}|g" \
  -e "s|CHANGE_ME_GRAFANA_PASS|${GRAFANA_PASS}|g" \
  "${ROOT_DIR}/.env.example" > "${ROOT_ENV}"

echo "[+] Generated root .env with random secrets (gitignored)"

for svc in ingestion-service fraud-service ledger-service; do
  APP_KEY="$(laravel_key)"
  sed \
    -e "s|^APP_KEY=.*|APP_KEY=${APP_KEY}|g" \
    -e "s|CHANGE_ME_MYSQL_APP_PASS|${MYSQL_APP_PASS}|g" \
    -e "s|CHANGE_ME_REDIS_PASS|${REDIS_PASS}|g" \
    "${ROOT_DIR}/services/${svc}/.env.example" > "${ROOT_DIR}/services/${svc}/.env"
  echo "[+] Generated services/${svc}/.env with unique APP_KEY (gitignored)"
done

echo ""
echo "Done! Local dashboard URLs (also saved in .env):"
echo "  Kafka UI   (http://localhost:8086)"
echo "  Grafana UI (http://localhost:3004) : admin / ${GRAFANA_PASS}"
