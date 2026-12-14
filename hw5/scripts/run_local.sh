#!/usr/bin/env bash
# Запуск сервера и полного набора локальных клиентов.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

make -C "$ROOT" all

BIND_IP="${BIND_IP:-0.0.0.0}"
CLIENT_HOST="${CLIENT_HOST:-127.0.0.1}"
PORT="${PORT:-5000}"
TICKS="${TICKS:-80}"
DELAY_MS="${DELAY_MS:-100}"
SEED="${SEED:-123}"
FAIL_PROB="${FAIL_PROB:-0.02}"
STRATEGY="${STRATEGY:-prio}"

exec "$ROOT/build/sim" server \
    --bind "$BIND_IP" --port "$PORT" --spawn-all --client-host "$CLIENT_HOST" \
    -s "$STRATEGY" -t "$TICKS" -d "$DELAY_MS" -n "$SEED" -f "$FAIL_PROB"
