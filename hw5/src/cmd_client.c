/*  Клиент (node/task): устойчив к обрыву, переподключается.
 *  При SHUTDOWN — выход с 0. При обрыве — retry. */
#include "sim.h"
#include "net.h"
#include "cli_parse.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <time.h>
#include <math.h>
#include <sys/socket.h>

volatile sig_atomic_t client_stop = 0;
void on_signal_client(int s) { (void)s; client_stop = 1; }

static const char *task_status_text(int status) {
    switch (status) {
    case WAITING:   return "в очереди";
    case RUNNING:   return "выполняется";
    case PREEMPTED: return "вытеснено";
    case FAILED:    return "отклонено/просрочено";
    case DONE:      return "завершено";
    default:        return "неизвестно";
    }
}

#define RECONNECT_MAX     10
#define RECONNECT_DELAY_S 1

static int connect_with_retry(const char *host, int port) {
    for (int attempt = 1; attempt <= RECONNECT_MAX && !client_stop; attempt++) {
        int fd = net_connect(host, port);
        if (fd >= 0) {
            if (attempt > 1)
                fprintf(stderr, "client: подключились (%d/%d)\n", attempt, RECONNECT_MAX);
            return fd;
        }
        fprintf(stderr, "client: connect %s:%d (%d/%d)...\n",
                host, port, attempt, RECONNECT_MAX);
        sleep(RECONNECT_DELAY_S);
    }
    return -1;
}

int cmd_client(int argc, char **argv) {
    const char *host = NULL, *type = NULL, *log_path = NULL;
    int port = 0, idx = -1;

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "-h") || !strcmp(argv[i], "--help")) {
            printf("Использование: %s client --host IP --port P --type node|task --idx N [-l FILE]\n",
                   argv[0]);
            return 0;
        }
        if      (!strcmp(argv[i], "--host") && i+1<argc) host = argv[++i];
        else if (!strcmp(argv[i], "--port") && i+1<argc) {
            if (!cli_parse_int(argv[++i], 1, 65535, &port)) {
                fprintf(stderr, "client: некорректный UDP-порт\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "--type") && i+1<argc) type = argv[++i];
        else if (!strcmp(argv[i], "--idx") && i+1<argc) {
            if (!cli_parse_int(argv[++i], 0, MAX_TASKS - 1, &idx)) {
                fprintf(stderr, "client: некорректный индекс клиента\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "-l") && i+1<argc) log_path = argv[++i];
        else { fprintf(stderr, "client: неизвестный ключ %s\n", argv[i]); return 1; }
    }
    int valid_type = type && (!strcmp(type, "node") || !strcmp(type, "task"));
    if (!host || port <= 0 || port > 65535 || !valid_type || idx < 0 ||
        (!strcmp(type, "node") && idx >= MAX_NODES) ||
        (!strcmp(type, "task") && idx >= MAX_TASKS)) {
        fprintf(stderr,
            "Использование: %s client --host H --port P --type node|task --idx N\n"
            "               [-l файл]\n", argv[0]);
        return 1;
    }

    struct sigaction sa = {0};
    sa.sa_handler = on_signal_client;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    char def_log[64];
    if (!log_path) {
        snprintf(def_log, sizeof def_log, "log_%s_%d.log", type, idx);
        log_path = def_log;
    }
    log_fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_CLOEXEC, 0644);
    if (log_fd < 0) {
        perror("client: open log");
        return 1;
    }

    int fd = connect_with_retry(host, port);
    if (fd < 0) {
        fprintf(stderr, "client: не удалось подключиться\n");
        if (log_fd >= 0) close(log_fd);
        return 1;
    }
    if (net_send_line(fd, "HELLO %s %d", type, idx) < 0) {
        perror("client: HELLO");
        close(fd);
        if (log_fd >= 0) close(log_fd);
        return 1;
    }

    int is_node = !strcmp(type, "node");
    int is_task = !strcmp(type, "task");
    if (!is_node && !is_task) { close(fd); if (log_fd >= 0) close(log_fd); return 1; }

    int max_cores = 0, max_ram = 0, max_power = 0, multi_dummy = 0;
    double local_fail_prob = 0.0;
    int local_repair_time = 3;
    Task local_task = {0};

    int arrival_reported = 0;
    int was_shutdown = 0;
    int reconnect_attempts = 0;
    int init_pending = 1;
    /* Защита от повторных/переставленных UDP-датаграмм с прошлым тиком. */
    int last_node_tick = -1;
    int last_task_tick = -1;
    char line[2048];

    for (;;) {
        if (client_stop) { outf("CLIENT %s %d: прервано\n", type, idx); break; }

        /* UDP не сообщает о штатном закрытии удалённого процесса. Тайм-аут
         * чтения позволяет обнаружить потерянный сервер/маршрут и переподключиться. */
        int recv_rc = net_recv_line_timeout(fd, line, sizeof line,
                                            init_pending ? 5000 : 30000);
        if (recv_rc < 0) {
            if (client_stop) {
                outf("CLIENT %s %d: остановлено пользователем\n", type, idx);
                break;
            }
            if (was_shutdown) break;
            outf("CLIENT %s %d: обрыв, переподключение...\n", type, idx);
            close(fd); fd = -1;

            if (++reconnect_attempts > RECONNECT_MAX) {
                outf("CLIENT %s %d: не удалось переподключиться\n", type, idx);
                break;
            }
            fd = connect_with_retry(host, port);
            if (fd < 0) { outf("CLIENT %s %d: сдаюсь\n", type, idx); break; }

            if (net_send_line(fd, "HELLO %s %d", type, idx) < 0) {
                close(fd);
                fd = -1;
                outf("CLIENT %s %d: не удалось отправить HELLO при переподключении\n", type, idx);
                break;
            }
            init_pending = 1;
            /* Повторный INIT позволяет восстановить локальное состояние,
             * если предыдущий TASK_RESULT потерялся при работе через UDP. */
            if (is_task) arrival_reported = 0;
            continue;
        }

        if (!strcmp(line, "SHUTDOWN")) {
            (void)net_send_line(fd, "SHUTDOWN_ACK");
            was_shutdown = 1;
            outf("CLIENT %s %d: SHUTDOWN\n", type, idx);
            break;
        }

        /* INIT после подключения/переподключения */
        if (init_pending) {
            if (is_node && !strncmp(line, "INIT_NODE", 9)) {
                int i;
                if (sscanf(line, "INIT_NODE %d %d %d %d %d %lf %d",
                    &i, &max_cores, &max_ram, &max_power, &multi_dummy,
                    &local_fail_prob, &local_repair_time) != 7 ||
                    i != idx || max_cores <= 0 || max_ram <= 0 || max_power <= 0 ||
                    (multi_dummy != 0 && multi_dummy != 1) ||
                    !isfinite(local_fail_prob) || local_fail_prob < 0.0 ||
                    local_fail_prob > 1.0 || local_repair_time <= 0) {
                    outf("CLIENT node %d: некорректный INIT_NODE\n", idx);
                    break;
                }
                outf("CLIENT node %d: %s\n", idx, line);
                srand(0xDEADBEEFu ^ (unsigned)idx);
                last_node_tick = -1;
                init_pending = 0;
                reconnect_attempts = 0;
                continue;
            }
            if (is_task && !strncmp(line, "INIT_TASK", 9)) {
                int i, nn;
                if (sscanf(line, "INIT_TASK %d %15s %d %d %d %d %d %d %d %d %d %d %d",
                    &i, local_task.name, &local_task.arrival_time, &local_task.duration,
                    &local_task.req_cores, &local_task.req_ram, &local_task.req_power,
                    &local_task.priority, &local_task.deadline,
                    &local_task.multi, &local_task.preempt, &local_task.checkpoint, &nn) != 13 ||
                    i != idx || nn != MAX_NODES || local_task.arrival_time < 0 ||
                    local_task.duration <= 0 || local_task.req_cores <= 0 ||
                    local_task.req_ram <= 0 || local_task.req_power <= 0 ||
                    local_task.deadline < 0 ||
                    (local_task.multi != 0 && local_task.multi != 1) ||
                    (local_task.preempt != 0 && local_task.preempt != 1) ||
                    (local_task.checkpoint != 0 && local_task.checkpoint != 1)) {
                    outf("CLIENT task %d: некорректный INIT_TASK\n", idx);
                    break;
                }
                arrival_reported = 0;
                last_task_tick = -1;
                outf("CLIENT task %d: %s; cores=%d RAM=%d power=%d, duration=%d, arrival=%d, priority=%d, deadline=%d, multi=%s, preempt=%s, checkpoint=%s\n",
                     idx, local_task.name, local_task.req_cores,
                     local_task.req_ram, local_task.req_power,
                     local_task.duration, local_task.arrival_time,
                     local_task.priority, local_task.deadline,
                     local_task.multi ? "yes" : "no",
                     local_task.preempt ? "yes" : "no",
                     local_task.checkpoint ? "yes" : "no");
                (void)i; (void)nn;
                srand(0xCAFEBABEu ^ (unsigned)idx);
                init_pending = 0;
                reconnect_attempts = 0;
                continue;
            }
            /* первая строка — не INIT (STATE при переподключении к живому серверу) */
            init_pending = 0;
        }

        if (is_node && !strncmp(line, "NODE_WORK ", 10)) {
            int t, status, rl, uc, ur, up;
            if (sscanf(line, "NODE_WORK %d %d %d %d %d %d",
                       &t, &status, &rl, &uc, &ur, &up) != 6 ||
                t < 0 || (status != NODE_OK && status != NODE_FAILED) || rl < 0 ||
                (status == NODE_OK && rl != 0) ||
                (status == NODE_FAILED && rl == 0) ||
                uc < 0 || uc > max_cores || ur < 0 || ur > max_ram ||
                up < 0 || up > max_power) {
                outf("CLIENT node %d: некорректный NODE_WORK\n", idx);
                break;
            }
            if (t <= last_node_tick) {
                outf("CLIENT node %d: повторная/устаревшая датаграмма тика %d пропущена\n",
                     idx, t);
                continue;
            }
            last_node_tick = t;
            const char *ev = "none";
            if (status == NODE_FAILED) {
                if (--rl <= 0) { status = NODE_OK; ev = "restored";
                    outf("CLIENT node %d: [t=%d] ВОССТАНОВЛЕН\n", idx, t); }
            } else if (local_fail_prob > 0.0 &&
                       (double)rand() / RAND_MAX < local_fail_prob) {
                status = NODE_FAILED; rl = local_repair_time; ev = "failed";
                outf("CLIENT node %d: [t=%d] ОТКАЗ (ремонт %d)\n",
                     idx, t, local_repair_time);
            }
            if (net_send_line(fd, "NODE_RESULT %d %d %d %s", t, status, rl, ev) < 0) {
                close(fd);
                fd = -1;
            }
        }
        else if (is_node && !strncmp(line, "NODE_STATE ", 11)) {
            int t, status, rl, uc, ur, up, nt;
            if (sscanf(line, "NODE_STATE %d %d %d %d %d %d %d",
                       &t, &status, &rl, &uc, &ur, &up, &nt) != 7 ||
                t < 0 || (status != NODE_OK && status != NODE_FAILED &&
                          status != NODE_OFFLINE) || rl < 0 ||
                (status == NODE_FAILED && rl == 0) ||
                (status != NODE_FAILED && rl != 0) ||
                uc < 0 || uc > max_cores || ur < 0 || ur > max_ram ||
                up < 0 || up > max_power || nt < 0 || nt > MAX_TASKS) {
                outf("CLIENT node %d: некорректный NODE_STATE; отключение\n", idx);
                break;
            }
            outf("CLIENT node %d: [t=%d] %s cores=%d/%d RAM=%d/%dГБ power=%d/%dВт tasks=%d",
                 idx, t, status == NODE_OK ? "OK" :
                    status == NODE_OFFLINE ? "OFFLINE" : "FAILED",
                 uc, max_cores, ur, max_ram, up, max_power, nt);
            if (status == NODE_FAILED && rl > 0) outf("; ремонт %d тиков", rl);
            out("\n");
        }
        else if (is_task && !strncmp(line, "TASK_WORK ", 10)) {
            int t, status, arrival, trem, dur, nn, m;
            if (sscanf(line, "TASK_WORK %d %d %d %d %d %d %d",
                       &t, &status, &arrival, &trem, &dur, &nn, &m) != 7 ||
                t < 0 || status < WAITING || status > DONE || arrival < 0 ||
                trem < 0 || dur <= 0 || nn != MAX_NODES ||
                (m != 0 && m != 1)) {
                outf("CLIENT task %d: некорректный TASK_WORK\n", idx);
                break;
            }
            (void)dur; (void)nn; (void)m;
            if (t <= last_task_tick) {
                outf("CLIENT task %d: повторная/устаревшая датаграмма тика %d пропущена\n",
                     idx, t);
                continue;
            }
            last_task_tick = t;
            const char *ev = "none";
            if (status == WAITING && !arrival_reported && arrival <= t) {
                arrival_reported = 1;
                ev = "arrived";
                outf("CLIENT task %d: [t=%d] поступило задание %s; сервер проверяет ресурсы\n",
                     idx, t, local_task.name);
            } else if (status == RUNNING && trem <= 0) {
                ev = "completed";
                outf("CLIENT task %d: [t=%d] ЗАВЕРШЁН %s\n", idx, t, local_task.name);
            }
            if (net_send_line(fd, "TASK_RESULT %d %d %s", t, status, ev) < 0) {
                close(fd);
                fd = -1;
            }
        }
        else if (is_task && !strncmp(line, "TASK_RESTARTED ", 15)) {
            int t, node_id;
            if (sscanf(line, "TASK_RESTARTED %d %d", &t, &node_id) != 2 ||
                t < 0 || node_id < 0 || node_id >= MAX_NODES) {
                outf("CLIENT task %d: некорректный TASK_RESTARTED; отключение\n", idx);
                break;
            }
            outf("CLIENT task %d: [t=%d] перезапущен после отказа node %d\n",
                 idx, t, node_id);
        }
        else if (is_task && !strncmp(line, "TASK_STATE ", 11)) {
            int t, status, trem, nc;
            if (sscanf(line, "TASK_STATE %d %d %d %d", &t, &status, &trem, &nc) != 4 ||
                t < 0 || status < WAITING || status > DONE || trem < 0 ||
                nc < 0 || nc > MAX_NODES) {
                outf("CLIENT task %d: некорректный TASK_STATE; отключение\n", idx);
                break;
            }
            outf("CLIENT task %d: [t=%d] состояние: %s, осталось %d тиков, узлов выделено %d\n",
                 idx, t, task_status_text(status), trem, nc);
        }
    }

    if (fd >= 0) close(fd);
    if (log_fd >= 0) close(log_fd);
    return (was_shutdown || client_stop) ? 0 : 1;
}

typedef struct {
    int max_n, max_t, plimit, climit, tlimit, tdelay, rtime;
    char strat[16];
    double pue, fprob;
} MonitorInfo;

static int monitor_open_session(const char *host, int port, int *fd_out,
                                MonitorInfo *info) {
    int fd = connect_with_retry(host, port);
    if (fd < 0) return -1;
    if (net_send_line(fd, "HELLO monitor 0") < 0) {
        close(fd);
        return -1;
    }

    char line[2048];
    if (net_recv_line_timeout(fd, line, sizeof line, 5000) < 0) {
        fprintf(stderr, "monitor: не получен INIT в течение 5 секунд\n");
        close(fd);
        return -1;
    }
    if (!strcmp(line, "SHUTDOWN")) {
        /* Сервер использует SHUTDOWN также для отказа новому monitor,
         * когда все наблюдательные слоты уже заняты. */
        close(fd);
        return -2;
    }
    if (sscanf(line,
               "INIT_MONITOR %d %d %d %d %lf %15s %d %d %lf %d",
               &info->max_n, &info->max_t, &info->plimit, &info->climit,
               &info->pue, info->strat, &info->tlimit, &info->tdelay,
               &info->fprob, &info->rtime) != 10 ||
        info->max_n != MAX_NODES || info->max_t != MAX_TASKS ||
        info->plimit <= 0 || info->climit <= 0 ||
        !isfinite(info->pue) || info->pue <= 0.0 ||
        (strcmp(info->strat, "fcfs") && strcmp(info->strat, "prio") &&
         strcmp(info->strat, "edf") && strcmp(info->strat, "sjf") &&
         strcmp(info->strat, "FCFS") && strcmp(info->strat, "PRIO") &&
         strcmp(info->strat, "EDF") && strcmp(info->strat, "SJF")) ||
        info->tlimit < 0 || info->tdelay < 0 ||
        !isfinite(info->fprob) || info->fprob < 0.0 || info->fprob > 1.0 ||
        info->rtime <= 0) {
        fprintf(stderr, "monitor: неверный INIT от сервера (%s)\n", line);
        close(fd);
        return -1;
    }
    *fd_out = fd;
    return 0;
}

static void monitor_print_config(const char *host, int port,
                                 const MonitorInfo *info) {
    out("====================================================================\n");
    out("  МОНИТОР ВЫЧИСЛИТЕЛЬНОГО ЦЕНТРА (комплексный вид)\n");
    out("====================================================================\n");
    outf("Сервер %s:%d, узлов %d, заданий %d\n",
         host, port, info->max_n, info->max_t);
    outf("Стратегия %s, период %d, задержка %d мс, отказы %.4f/тик, ремонт %d\n",
         info->strat, info->tlimit, info->tdelay, info->fprob, info->rtime);
    outf("Лимит питания %d Вт (PUE %.2f), охлаждение %d Вт\n",
         info->plimit, info->pue, info->climit);
    out("--------------------------------------------------------------------\n");
}

int cmd_monitor(int argc, char **argv) {
    const char *host = NULL;
    int port = 0;
    const char *log_path = "log_monitor.log";

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "-h") || !strcmp(argv[i], "--help")) {
            printf("Использование: %s monitor --host IP --port P [-l FILE]\n",
                   argv[0]);
            return 0;
        }
        if      (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) {
            if (!cli_parse_int(argv[++i], 1, 65535, &port)) {
                fprintf(stderr, "monitor: некорректный UDP-порт\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "-l") && i + 1 < argc) log_path = argv[++i];
        else { fprintf(stderr, "monitor: неизвестный ключ %s\n", argv[i]); return 1; }
    }
    if (!host || port <= 0 || port > 65535) {
        fprintf(stderr, "Использование: %s monitor --host IP --port P [-l файл]\n", argv[0]);
        return 1;
    }

    struct sigaction sa = {0};
    sa.sa_handler = on_signal_client;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    log_fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_CLOEXEC, 0644);
    if (log_fd < 0) {
        perror("monitor: open log");
        return 1;
    }
    int fd = -1;
    int was_shutdown = 0;
    int first_session = 1;
    MonitorInfo info = {0};

    while (!client_stop && !was_shutdown) {
        if (fd < 0) {
            outf("MONITOR: подключение к %s:%d\n", host, port);
            int session_rc = monitor_open_session(host, port, &fd, &info);
            if (session_rc == -2) {
                out("MONITOR: сервер отклонил подключение (лимит наблюдателей достигнут или сервер завершает работу)\n");
                break;
            }
            if (session_rc < 0) {
                if (client_stop) break;
                outf("MONITOR: сервер недоступен; повторная попытка через %d с\n",
                     RECONNECT_DELAY_S);
                sleep(RECONNECT_DELAY_S);
                continue;
            }
            monitor_print_config(host, port, &info);
            if (!first_session)
                out("MONITOR: сессия наблюдения восстановлена\n");
            first_session = 0;
        }

        char line[2048];
        int rr = net_recv_line_timeout(fd, line, sizeof line, 10000);
        if (rr < 0) {
            if (client_stop) break;
            outf("MONITOR: соединение потеряно; выполняется переподключение\n");
            close(fd); fd = -1;
            continue;
        }
        if (!strcmp(line, "SHUTDOWN")) {
            (void)net_send_line(fd, "SHUTDOWN_ACK");
            out("MONITOR: SHUTDOWN — сервер завершил работу\n");
            was_shutdown = 1;
            break;
        }
        if (strncmp(line, "MONITOR_STATE ", 14) != 0) continue;

        int t;
        if (sscanf(line, "MONITOR_STATE %d", &t) != 1 || t < 0) continue;
        outf("\n[t=%3d] ============================================================\n", t);

        int frame_broken = 0;
        for (;;) {
            rr = net_recv_line_timeout(fd, line, sizeof line, 10000);
            if (rr < 0) { frame_broken = 1; break; }
            /* SHUTDOWN может прийти сразу после неполного MONITOR_STATE-кадра.
             * Его нужно распознавать и внутри кадра, а не только между кадрами. */
            if (!strcmp(line, "SHUTDOWN")) {
                (void)net_send_line(fd, "SHUTDOWN_ACK");
                out("MONITOR: SHUTDOWN — сервер завершил работу\n");
                was_shutdown = 1;
                break;
            }
            if (!strcmp(line, "END")) {
                /* Подтверждение доставки полного снимка необходимо серверу:
                 * UDP не предоставляет отдельного события закрытия клиента. */
                (void)net_send_line(fd, "MONITOR_ACK");
                break;
            }

            if (line[0] == 'N' && line[1] == ' ') {
                int id, status, rl, uc, mc, ur, mr, up, mp, nt;
                if (sscanf(line, "N %d %d %d %d %d %d %d %d %d %d",
                           &id, &status, &rl, &uc, &mc, &ur, &mr, &up, &mp, &nt) != 10 ||
                    id < 0 || id >= MAX_NODES ||
                    (status != NODE_OK && status != NODE_FAILED && status != NODE_OFFLINE) ||
                    rl < 0 || (status == NODE_FAILED && rl == 0) ||
                    (status != NODE_FAILED && rl != 0) ||
                    uc < 0 || mc <= 0 || uc > mc || ur < 0 || mr <= 0 || ur > mr ||
                    up < 0 || mp <= 0 || up > mp || nt < 0 || nt > MAX_TASKS) {
                    outf("MONITOR: некорректная запись узла; пропуск строки: %s\n", line);
                    continue;
                }
                char bar[21];
                int filled = mc ? (int)(((long long)uc * 20LL) / mc) : 0;
                if (filled < 0) filled = 0;
                if (filled > 20) filled = 20;
                for (int k = 0; k < 20; k++) bar[k] = (k < filled) ? '#' : '.';
                bar[20] = '\0';
                const char *state = status == NODE_OK ? "ОК" :
                                    status == NODE_OFFLINE ? "ОТКЛЮЧЁН" : "ОТКАЗ/РЕМОНТ";
                outf("    Узел %d [%s] ядра %2d/%2d RAM %3d/%3dГБ мощность %4d/%4dВт %s",
                     id, bar, uc, mc, ur, mr, up, mp, state);
                if (status == NODE_FAILED && rl > 0) outf(" (ремонт: %d т.)", rl);
                outf("; активных заданий: %d\n", nt);
            }
            else if (!strncmp(line, "PWR ", 4)) {
                int tp, pl, heat, cl;
                double p;
                if (sscanf(line, "PWR %d %d %lf %d %d", &tp, &pl, &p, &heat, &cl) == 5 &&
                    tp >= 0 && pl > 0 && isfinite(p) && p > 0.0 &&
                    heat >= 0 && cl > 0)
                    outf("    Питание: %d/%dВт (PUE %.2f, расчётная нагрузка %.0fВт); охлаждение: %d/%dВт\n",
                         tp, pl, p, (double)tp * p, heat, cl);
                else
                    outf("MONITOR: некорректная запись PWR; пропуск строки: %s\n", line);
            }
            else if (!strncmp(line, "RUN ", 4)) {
                int id, rem, nc;
                char name[16];
                if (sscanf(line, "RUN %d %15s %d %d", &id, name, &rem, &nc) == 4 &&
                    id >= 0 && id < MAX_TASKS && rem >= 0 && nc > 0 && nc <= MAX_NODES)
                    outf("    Выполняется: %s (id=%d, осталось %d тиков, узлов=%d)\n",
                         name, id, rem, nc);
                else
                    outf("MONITOR: некорректная запись RUN; пропуск строки: %s\n", line);
            }
            else if (!strncmp(line, "WAIT ", 5)) {
                int id, st;
                char name[16];
                if (sscanf(line, "WAIT %d %15s %d", &id, name, &st) == 3 &&
                    id >= 0 && id < MAX_TASKS && (st == WAITING || st == PREEMPTED))
                    outf("    Ожидает: %s (id=%d, %s)\n", name, id,
                         st == PREEMPTED ? "вытеснено" : "в очереди");
                else
                    outf("MONITOR: некорректная запись WAIT; пропуск строки: %s\n", line);
            }
            else if (!strncmp(line, "STAT ", 5)) {
                int d, f, p, r, nf;
                double e;
                if (sscanf(line, "STAT %d %d %d %d %d %lf",
                           &d, &f, &p, &r, &nf, &e) == 6 &&
                    d >= 0 && f >= 0 && p >= 0 && r >= 0 && nf >= 0 &&
                    isfinite(e) && e >= 0.0)
                    outf("    Статистика: выполнено=%d отклонено=%d вытеснений=%d перезапусков=%d отказов узлов=%d энергия=%.0f Вт*тик\n",
                         d, f, p, r, nf, e);
                else
                    outf("MONITOR: некорректная запись STAT; пропуск строки: %s\n", line);
            }
        }
        if (was_shutdown) break;
        if (frame_broken) {
            outf("MONITOR: кадр состояния неполон; переподключение\n");
            close(fd); fd = -1;
        }
    }

    if (fd >= 0) close(fd);
    if (client_stop) out("MONITOR: остановлен пользователем\n");
    if (log_fd >= 0) close(log_fd);
    return (was_shutdown || client_stop) ? 0 : (fd < 0 ? 1 : 0);
}
