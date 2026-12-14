#!/usr/bin/env bash
# Интеграционный тест: сервер + 8 узлов + 20 заданий + независимый наблюдатель.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
make -C "$ROOT" all >/dev/null
TMP="$(mktemp -d)"
PORT="${PORT:-$((47000 + ($$ % 1000)))}"
SERVER_PID=""
MONITOR_PID=""
cleanup() {
    [[ -n "$MONITOR_PID" ]] && kill -TERM "$MONITOR_PID" 2>/dev/null || true
    [[ -n "$SERVER_PID" ]] && kill -TERM "$SERVER_PID" 2>/dev/null || true
    rm -rf "$TMP"
}
trap cleanup EXIT

cd "$TMP"
"$ROOT/build/sim" server --bind 127.0.0.1 --port "$PORT" --spawn-all \
    -s prio -t 25 -d 50 -n 123 -f 0.0 -l "$TMP/server.log" \
    >"$TMP/server.stdout" 2>&1 &
SERVER_PID=$!
sleep 0.05
"$ROOT/build/sim" monitor --host 127.0.0.1 --port "$PORT" \
    -l "$TMP/monitor.log" >"$TMP/monitor.stdout" 2>&1 &
MONITOR_PID=$!

wait "$SERVER_PID"
SERVER_PID=""
wait "$MONITOR_PID"
MONITOR_PID=""

grep -q "ЗАПУЩЕНО" "$TMP/server.log"
grep -q "МОНИТОР ВЫЧИСЛИТЕЛЬНОГО ЦЕНТРА" "$TMP/monitor.log"
# Проверяем содержимое снимка, а не только факт подключения/завершения.
grep -q "\[t=" "$TMP/monitor.log"
grep -q "Узел" "$TMP/monitor.log"
grep -q "Питание:" "$TMP/monitor.log"
grep -q "Статистика:" "$TMP/monitor.log"
grep -q "SHUTDOWN" "$TMP/monitor.log"
grep -q "сервер остановлен" "$TMP/server.log"
printf 'OK: smoke test пройден (порт %s).\n' "$PORT"
