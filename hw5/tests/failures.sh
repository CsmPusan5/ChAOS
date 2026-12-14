#!/usr/bin/env bash
# Детерминированный тест: отказы узлов, ремонты и перезапуски заданий.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
make -C "$ROOT" all >/dev/null
TMP="$(mktemp -d)"
PORT="${PORT:-$((48000 + ($$ % 1000)))}"
SERVER_PID=""
cleanup() {
    [[ -n "$SERVER_PID" ]] && kill -TERM "$SERVER_PID" 2>/dev/null || true
    rm -rf "$TMP"
}
trap cleanup EXIT

cd "$TMP"
"$ROOT/build/sim" server --bind 127.0.0.1 --port "$PORT" --spawn-all \
    -s prio -t 90 -d 5 -n 123 -f 0.08 -l "$TMP/server.log" \
    >"$TMP/server.stdout" 2>&1 &
SERVER_PID=$!
wait "$SERVER_PID"
SERVER_PID=""

grep -q "перезапущено после отказа узла" "$TMP/server.log"
grep -q "узел .* восстановлен" "$TMP/server.log"
printf 'OK: отказоустойчивость проверена (отказы/восстановления/перезапуски зафиксированы).\n'
