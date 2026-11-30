#!/usr/bin/env bash
# Smoke test the running stack through the Caddy gateway.
# Usage: scripts/smoke.sh [gateway-url]   (default: the address compose published)
set -euo pipefail

gateway="${1:-}"
if [[ -z "${gateway}" ]]; then
  address="$(docker compose port caddy 80)" || {
    echo "FAIL: caddy is not running (run make serve)" >&2
    exit 1
  }
  gateway="http://${address}"
fi

failures=0

# check <path> <expected HTTP status> <substring expected in the body>
check() {
  local path="$1" expected_status="$2" expected_body="$3" response status body
  if ! response="$(curl --silent --show-error --max-time 10 --write-out '\n%{http_code}' "${gateway}${path}")"; then
    echo "FAIL ${path}: request failed" >&2
    failures=$((failures + 1))
    return
  fi
  status="${response##*$'\n'}"
  body="${response%$'\n'*}"
  if [[ "${status}" != "${expected_status}" || "${body}" != *"${expected_body}"* ]]; then
    echo "FAIL ${path}: HTTP ${status}, expected ${expected_status} and body containing ${expected_body}" >&2
    failures=$((failures + 1))
    return
  fi
  echo "ok   ${path} -> HTTP ${status}"
}

echo "Smoke testing ${gateway}"
# The web pages work with or without published data (without it they say so).
check "/" 200 "Compras públicas"
check "/metodologia" 200 "Como os dados chegam aqui"
check "/api/v1/health/live" 200 '"status":"alive"'
check "/api/v1/health/ready" 200 '"status":"ready"'
check "/api/v1/meta/version" 200 '"name":"brazil-procurement-intelligence-api"'

if ((failures > 0)); then
  echo "${failures} smoke check(s) failed" >&2
  exit 1
fi
echo "All smoke checks passed"
