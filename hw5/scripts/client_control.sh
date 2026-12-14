#!/usr/bin/env bash
# Локальный контроллер экземпляров node/task-клиентов.
# Использование:
#   client_control.sh start SERVER_IP PORT node|task INDEX
#   client_control.sh stop  PORT node|task INDEX
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

usage() {
    echo "Использование: $0 start SERVER_IP PORT node|task INDEX"
    echo "             $0 stop  PORT node|task INDEX"
}

ACTION="${1:-}"
if [[ "$ACTION" == "start" ]]; then
    [[ $# -eq 5 ]] || { usage >&2; exit 2; }
    SERVER_IP="$2"; PORT="$3"; ROLE="$4"; INDEX="${5:-}"
elif [[ "$ACTION" == "stop" ]]; then
    [[ $# -eq 4 ]] || { usage >&2; exit 2; }
    PORT="$2"; ROLE="$3"; INDEX="$4"; SERVER_IP=""
else
    usage >&2; exit 2
fi

[[ "$PORT" =~ ^[0-9]+$ ]] && (( PORT > 0 && PORT <= 65535 )) || {
    echo "Некорректный UDP-порт: $PORT" >&2; exit 2;
}
[[ "$INDEX" =~ ^[0-9]+$ ]] || { echo "Индекс должен быть целым числом" >&2; exit 2; }
case "$ROLE" in
    node) (( INDEX < 8 )) || { echo "Индекс node: 0..7" >&2; exit 2; } ;;
    task) (( INDEX < 20 )) || { echo "Индекс task: 0..19" >&2; exit 2; } ;;
    *) echo "Роль должна быть node или task" >&2; exit 2 ;;
esac

mkdir -p "$ROOT/.runtime" "$ROOT/logs"
PID_FILE="$ROOT/.runtime/clients_${PORT}.pid"
TMP_FILE="$PID_FILE.tmp"
[[ -f "$PID_FILE" ]] || : > "$PID_FILE"

case "$ACTION" in
    start)
        make -C "$ROOT" all >/dev/null
        while read -r role idx pid; do
            [[ "$role" == "$ROLE" && "$idx" == "$INDEX" ]] || continue
            if kill -0 "$pid" 2>/dev/null; then
                echo "$ROLE $INDEX уже запущен (PID $pid)"; exit 0
            fi
        done < "$PID_FILE"
        "$ROOT/build/sim" client --host "$SERVER_IP" --port "$PORT" \
            --type "$ROLE" --idx "$INDEX" \
            -l "$ROOT/logs/${ROLE}_${INDEX}.log" \
            >"$ROOT/logs/${ROLE}_${INDEX}.out" 2>&1 &
        pid=$!
        printf '%s %s %s\n' "$ROLE" "$INDEX" "$pid" >> "$PID_FILE"
        echo "Запущен клиент $ROLE $INDEX -> $SERVER_IP:$PORT (PID $pid)"
        ;;
    stop)
        found=0
        : > "$TMP_FILE"
        while read -r role idx pid; do
            if [[ "$role" == "$ROLE" && "$idx" == "$INDEX" ]]; then
                found=1
                if kill -0 "$pid" 2>/dev/null; then
                    kill -INT "$pid"
                    for _ in {1..30}; do
                        kill -0 "$pid" 2>/dev/null || break
                        sleep 0.1
                    done
                    echo "Остановлен клиент $ROLE $INDEX (PID $pid)"
                else
                    echo "Клиент $ROLE $INDEX уже завершился"
                fi
            else
                printf '%s %s %s\n' "$role" "$idx" "$pid" >> "$TMP_FILE"
            fi
        done < "$PID_FILE"
        mv "$TMP_FILE" "$PID_FILE"
        (( found )) || { echo "Не найден PID $ROLE $INDEX; запускайте через этот контроллер" >&2; exit 1; }
        ;;
    *) usage >&2; exit 2 ;;
esac
