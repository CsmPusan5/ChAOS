#!/usr/bin/env bash
# Запуск комплексного клиента-наблюдателя.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
make -C "$ROOT" all
exec "$ROOT/build/sim" monitor \
    --host "${SERVER_IP:-127.0.0.1}" \
    --port "${PORT:-5000}" \
    -l "${LOG_FILE:-log_monitor.log}"
