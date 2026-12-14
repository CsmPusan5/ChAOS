#!/usr/bin/env bash
# Интеграционный тест ёмкости monitor-подключений и повторного подключения.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
make -C "$ROOT" all >/dev/null
TMP="$(mktemp -d)"
PORT="${PORT:-$((49000 + ($$ % 1000)))}"
SERVER_PID=""
MONITOR_PIDS=()
REPLACEMENT_PID=""
REJECTED_PID=""

cleanup() {
    for pid in "${MONITOR_PIDS[@]:-}" "${REPLACEMENT_PID:-}" "${REJECTED_PID:-}"; do
        [[ -n "$pid" ]] && kill -TERM "$pid" 2>/dev/null || true
    done
    [[ -n "$SERVER_PID" ]] && kill -TERM "$SERVER_PID" 2>/dev/null || true
    if [[ -n "$SERVER_PID" ]]; then wait "$SERVER_PID" 2>/dev/null || true; fi
    rm -rf "$TMP"
}
trap cleanup EXIT

cd "$TMP"
"$ROOT/build/sim" server --bind 127.0.0.1 --port "$PORT" \
    -t 10000 -d 1000 -n 123 -f 0.0 -l "$TMP/server.log" \
    >"$TMP/server.stdout" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 100); do
    grep -q "grace period до" "$TMP/server.log" 2>/dev/null && break
    sleep 0.05
done
grep -q "grace period до" "$TMP/server.log"

# Заполняем все 16 слотов последовательно. Ждём регистрации каждого
# процесса до запуска следующего, чтобы monitor-0 гарантированно получил слот #0.
for i in $(seq 0 15); do
    "$ROOT/build/sim" monitor --host 127.0.0.1 --port "$PORT" \
        -l "$TMP/monitor-$i.log" >"$TMP/monitor-$i.stdout" 2>&1 &
    MONITOR_PIDS+=("$!")
    expected=$((i + 1))
    for _ in $(seq 1 200); do
        accepted=$(grep -c "подключён monitor #" "$TMP/server.log" || true)
        [[ "$accepted" -ge "$expected" ]] && break
        kill -0 "$SERVER_PID" 2>/dev/null || { cat "$TMP/server.log"; exit 1; }
        sleep 0.05
    done
    accepted=$(grep -c "подключён monitor #" "$TMP/server.log" || true)
    [[ "$accepted" -eq "$expected" ]]
done

# Семнадцатый наблюдатель должен быть отклонён без остановки сервера.
"$ROOT/build/sim" monitor --host 127.0.0.1 --port "$PORT" \
    -l "$TMP/monitor-overflow.log" >"$TMP/monitor-overflow.stdout" 2>&1 &
REJECTED_PID=$!
for _ in $(seq 1 100); do
    grep -q "monitor отклонён (нет слотов)" "$TMP/server.log" && break
    sleep 0.05
done
grep -q "monitor отклонён (нет слотов)" "$TMP/server.log"
wait "$REJECTED_PID" 2>/dev/null || true
REJECTED_PID=""
grep -q "сервер отклонил подключение" "$TMP/monitor-overflow.stdout"

# Проверяем не только регистрацию: каждый из 16 независимых клиентов должен
# реально получить и разобрать хотя бы один полный UDP-снимок состояния.
for i in $(seq 0 15); do
    for _ in $(seq 1 300); do
        if grep -q "\[t=" "$TMP/monitor-$i.log" && \
           grep -q "Статистика:" "$TMP/monitor-$i.log"; then
            break
        fi
        kill -0 "$SERVER_PID" 2>/dev/null || { cat "$TMP/server.log"; exit 1; }
        sleep 0.05
    done
    grep -q "\[t=" "$TMP/monitor-$i.log"
    grep -q "Статистика:" "$TMP/monitor-$i.log"
done

# Отключаем первого наблюдателя и после освобождения слота подключаем его снова.
kill -TERM "${MONITOR_PIDS[0]}" 2>/dev/null || true
wait "${MONITOR_PIDS[0]}" 2>/dev/null || true
MONITOR_PIDS[0]=""
for _ in $(seq 1 250); do
    grep -q "monitor #0 отключён" "$TMP/server.log" && break
    sleep 0.05
done
grep -q "monitor #0 отключён" "$TMP/server.log"

"$ROOT/build/sim" monitor --host 127.0.0.1 --port "$PORT" \
    -l "$TMP/monitor-reconnected.log" >"$TMP/monitor-reconnected.stdout" 2>&1 &
REPLACEMENT_PID=$!
for _ in $(seq 1 100); do
    grep -q "подключён monitor #0" "$TMP/server.log" && \
        [[ $(grep -c "подключён monitor #" "$TMP/server.log" || true) -ge 17 ]] && break
    sleep 0.05
done
[[ $(grep -c "подключён monitor #" "$TMP/server.log" || true) -ge 17 ]]

# Сервер должен штатно завершить активных наблюдателей.
kill -TERM "$SERVER_PID"
wait "$SERVER_PID"
SERVER_PID=""
for pid in "${MONITOR_PIDS[@]:1}" "$REPLACEMENT_PID"; do
    [[ -n "$pid" ]] && wait "$pid" 2>/dev/null || true
done
REPLACEMENT_PID=""
grep -q "SHUTDOWN" "$TMP/monitor-reconnected.log"
grep -q "сервер остановлен" "$TMP/server.log"
printf 'OK: 16 monitor slots, overflow rejection, disconnect/reconnect and SHUTDOWN verified.\n'
