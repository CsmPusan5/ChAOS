/*  Сервер клиент-серверной модели.
 *  - Динамическое подключение/отключение клиентов (node/task/monitor).
 *  - Отсутствующий клиент: узел/задача «замирают» (не декремент, не меняют состояние).
 *  - Переподключение: новый HELLO с тем же idx заменяет старый сокет.
 *  - При завершении — SHUTDOWN всем активным клиентам. */
#include "sim.h"
#include "net.h"
#include "cli_parse.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <poll.h>
#include <time.h>
#include <stdarg.h>

#define MAX_MONITORS 16
#define GRACE_MS     5000
#define HELLO_TIMEOUT_MS 200
#define MAX_PENDING_HELLOS 64
#define NODE_SEND_TIMEOUT_MS 50
#define MONITOR_FRAME_CAP 4096

typedef struct {
    int fd;
    char frame[MONITOR_FRAME_CAP];
    size_t frame_len;
    size_t frame_off;
    int stalled_ticks;
    long long last_ack_ms;
} MonitorSlot;

typedef struct {
    int fd;
    int old_flags;
    char line[256];
    size_t used;
    long long deadline_ms;
} PendingHello;

static long long server_monotonic_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) < 0) return -1;
    return (long long)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}

/* ---------- Мониторы ---------- */
static int monitor_register(MonitorSlot *slots, int nslots, int fd, int t_delay) {
    struct timeval tv_send = { 0, 20000 };
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv_send, sizeof tv_send);

    int slot = -1;
    for (int m = 0; m < nslots; m++)
        if (slots[m].fd < 0) { slot = m; break; }
    if (slot < 0) return -1;

    if (net_send_line(fd, "INIT_MONITOR %d %d %d %d %.2f %s %d %d %.4f %d",
            MAX_NODES, MAX_TASKS,
            center.power_limit, center.cooling_limit, center.pue,
            strategy_name(), time_limit, t_delay,
            fail_prob, repair_time) < 0)
        return -1;

    slots[slot].fd = fd;
    slots[slot].frame_len = 0;
    slots[slot].frame_off = 0;
    slots[slot].stalled_ticks = 0;
    slots[slot].last_ack_ms = server_monotonic_ms();
    return slot;
}

/* UDP не сообщает серверу об исчезновении получателя. Монитор подтверждает
 * каждый целый снимок MONITOR_STATE сообщением MONITOR_ACK. */
static int socket_alive(MonitorSlot *slot) {
    if (!slot || slot->fd < 0) return 0;
    struct pollfd pfd = { .fd = slot->fd, .events = POLLIN, .revents = 0 };
    int r = poll(&pfd, 1, 0);
    if (r < 0) return errno == EINTR;
    if (r > 0 && (pfd.revents & (POLLHUP | POLLERR | POLLNVAL))) return 0;
    if (r > 0 && (pfd.revents & POLLIN)) {
        char line[128];
        size_t used = 0;
        int rc = net_recv_line_nonblock(slot->fd, line, sizeof line, &used);
        if (rc < 0) return 0;
        if (rc == 1) {
            if (strcmp(line, "MONITOR_ACK") != 0) return 0;
            slot->last_ack_ms = server_monotonic_ms();
        }
    }
    long long now = server_monotonic_ms();
    if (now >= 0 && slot->last_ack_ms >= 0 && now - slot->last_ack_ms > 10000)
        return 0;
    return 1;
}

static int frame_append(char *buf, size_t cap, size_t *off,
                        const char *fmt, ...) {
    if (*off >= cap) return -1;
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf + *off, cap - *off, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= cap - *off) return -1;
    *off += (size_t)n;
    return 0;
}

static int monitor_build_frame(MonitorSlot *slot, int t) {
    size_t off = 0;
    if (frame_append(slot->frame, sizeof slot->frame, &off,
                     "MONITOR_STATE %d\n", t) < 0) return -1;

    for (int i = 0; i < MAX_NODES; i++) {
        Node *n = &center.nodes[i];
        int cnt = 0;
        for (int j = 0; j < MAX_TASKS; j++)
            if (tasks[j].status == RUNNING && (tasks[j].used_mask & (1u << i))) cnt++;

        if (frame_append(slot->frame, sizeof slot->frame, &off,
                "N %d %d %d %d %d %d %d %d %d %d",
                i, n->status, n->repair_left,
                n->used_cores, n->max_cores,
                n->user_ram, n->max_ram,
                n->used_power, n->max_power, cnt) < 0) return -1;
        for (int j = 0; j < MAX_TASKS; j++)
            if (tasks[j].status == RUNNING && (tasks[j].used_mask & (1u << i)))
                if (frame_append(slot->frame, sizeof slot->frame, &off,
                                 " %d", j) < 0) return -1;
        if (frame_append(slot->frame, sizeof slot->frame, &off, "\n") < 0) return -1;
    }

    int tp = total_power();
    if (frame_append(slot->frame, sizeof slot->frame, &off,
            "PWR %d %d %.2f %d %d\n",
            tp, center.power_limit, center.pue, tp, center.cooling_limit) < 0)
        return -1;

    for (int j = 0; j < MAX_TASKS; j++) {
        Task *tk = &tasks[j];
        if (tk->status == RUNNING) {
            if (frame_append(slot->frame, sizeof slot->frame, &off,
                    "RUN %d %s %d %d", j, tk->name,
                    tk->time_remaining, tk->node_count) < 0) return -1;
            for (int i = 0; i < MAX_NODES; i++)
                if (tk->used_mask & (1u << i))
                    if (frame_append(slot->frame, sizeof slot->frame, &off,
                                     " %d", i) < 0) return -1;
            if (frame_append(slot->frame, sizeof slot->frame, &off, "\n") < 0) return -1;
        }
    }
    for (int j = 0; j < MAX_TASKS; j++) {
        Task *tk = &tasks[j];
        if (tk->status == WAITING || tk->status == PREEMPTED)
            if (frame_append(slot->frame, sizeof slot->frame, &off,
                    "WAIT %d %s %d\n", j, tk->name, tk->status) < 0)
                return -1;
    }
    if (frame_append(slot->frame, sizeof slot->frame, &off,
            "STAT %d %d %d %d %d %.0f\nEND\n",
            stat_done, stat_failed, stat_preempt, stat_restart,
            stat_node_fails, stat_energy) < 0)
        return -1;

    slot->frame_len = off;
    slot->frame_off = 0;
    return 0;
}

/* Каждая строка снимка передаётся отдельной UDP-датаграммой.
 * Нельзя отправлять весь многострочный frame одним send(): получатель
 * читает одну датаграмму как одно сообщение, а не как TCP-поток.
 * Цикл отправляет строки до заполнения локальной очереди; frame_off всегда
 * указывает на начало следующей ещё не отправленной строки. */
static int monitor_send_state(MonitorSlot *slot, int t) {
    if (slot->frame_off >= slot->frame_len && monitor_build_frame(slot, t) < 0)
        return -1;

    while (slot->frame_off < slot->frame_len) {
        const char *start = slot->frame + slot->frame_off;
        const char *nl = memchr(start, '\n', slot->frame_len - slot->frame_off);
        if (!nl) return -1;
        size_t packet_len = (size_t)(nl - start) + 1;
        ssize_t n = send(slot->fd, start, packet_len,
                         MSG_DONTWAIT | MSG_NOSIGNAL);
        if (n == (ssize_t)packet_len) {
            slot->frame_off += packet_len;
            slot->stalled_ticks = 0;
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            if (++slot->stalled_ticks >= 3) return -1;
            return 0;
        }
        return -1;
    }

    slot->frame_off = 0;
    slot->frame_len = 0;
    return 1;
}

static void monitor_disconnect(MonitorSlot *slot, int index, int t,
                               const char *reason) {
    if (slot->fd >= 0) close(slot->fd);
    slot->fd = -1;
    slot->frame_len = slot->frame_off = 0;
    slot->stalled_ticks = 0;
    outf("SERVER: [t=%d] monitor #%d отключён (%s); слот освобождён\n",
         t, index, reason);
}

/* Рабочие node/task-сокеты неблокирующие. Перед SHUTDOWN на короткое время
 * возвращаем blocking mode; SO_SNDTIMEO ограничивает ожидание доставки. */
static void send_shutdown_and_close(int *slot_fd) {
    if (!slot_fd || *slot_fd < 0) return;
    int fd = *slot_fd;
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags >= 0 && (flags & O_NONBLOCK))
        (void)fcntl(fd, F_SETFL, flags & ~O_NONBLOCK);
    if (net_send_line(fd, "SHUTDOWN") >= 0) {
        for (int attempt = 0; attempt < 4; attempt++) {
            char line[128];
            if (net_recv_line_timeout(fd, line, sizeof line, 250) == 0 &&
                !strcmp(line, "SHUTDOWN_ACK"))
                break;
        }
    }
    close(fd);
    *slot_fd = -1;
}

/* MONITOR_STATE состоит из нескольких UDP-датаграмм. Пустая датаграмма
 * завершает текущий набор строк, после чего отправляется отдельный SHUTDOWN. */
static void send_monitor_shutdown_and_close(int *slot_fd) {
    if (!slot_fd || *slot_fd < 0) return;
    int fd = *slot_fd;
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags >= 0 && (flags & O_NONBLOCK))
        (void)fcntl(fd, F_SETFL, flags & ~O_NONBLOCK);
    if (net_send_line(fd, "") >= 0 && net_send_line(fd, "SHUTDOWN") >= 0) {
        /* UDP не гарантирует доставку SHUTDOWN. Ждём прикладное подтверждение,
         * попутно пропуская возможный MONITOR_ACK от последнего снимка. */
        for (int attempt = 0; attempt < 4; attempt++) {
            char line[128];
            if (net_recv_line_timeout(fd, line, sizeof line, 250) == 0 &&
                !strcmp(line, "SHUTDOWN_ACK"))
                break;
        }
    }
    close(fd);
    *slot_fd = -1;
}

/* Ограниченное завершение дочерних клиентов. После штатного SHUTDOWN даём
 * процессам время выйти, затем применяем SIGTERM и в крайнем случае SIGKILL.
 * Это исключает бесконечное ожидание зависшего/остановленного дочернего PID. */
static void terminate_and_reap_children(pid_t *children, int count) {
    int done[MAX_NODES + MAX_TASKS] = {0};
    const int phases = 2;

    for (int phase = 0; phase < phases; phase++) {
        for (int attempt = 0; attempt < 20; attempt++) {
            int all_done_now = 1;
            for (int k = 0; k < count; k++) {
                if (done[k]) continue;
                pid_t rc = waitpid(children[k], NULL, WNOHANG);
                if (rc == children[k] || (rc < 0 && errno == ECHILD)) {
                    done[k] = 1;
                } else {
                    all_done_now = 0;
                }
            }
            if (all_done_now) return;
            struct timespec pause_for = {0, 50 * 1000 * 1000L};
            while (nanosleep(&pause_for, &pause_for) < 0 && errno == EINTR) {}
        }

        int sig = phase == 0 ? SIGTERM : SIGKILL;
        for (int k = 0; k < count; k++)
            if (!done[k]) (void)kill(children[k], sig);
    }

    /* SIGKILL не игнорируется: финальный waitpid только собирает статус. */
    for (int k = 0; k < count; k++) {
        if (done[k]) continue;
        while (waitpid(children[k], NULL, 0) < 0 && errno == EINTR) {}
    }
}

/* ---------- INIT/STATE для переподключающегося клиента ---------- */
static int send_node_init(int fd, int idx, int t) {
    Node *n = &center.nodes[idx];
    if (net_send_line(fd, "INIT_NODE %d %d %d %d %d %.6f %d",
            idx, n->max_cores, n->max_ram, n->max_power, n->multi,
            fail_prob, repair_time) < 0)
        return -1;

    (void)t;
    /* Для UDP INIT отправляется одним атомарным сообщением. Текущее состояние
     * клиент получает в первом NODE_WORK, без второго несвязанного датаграмма. */
    return 0;
}

static int send_task_init(int fd, int idx, int t) {
    Task *tk = &tasks[idx];
    char buf[2048];
    int off = snprintf(buf, sizeof buf,
        "INIT_TASK %d %s %d %d %d %d %d %d %d %d %d %d %d",
        idx, tk->name, tk->arrival_time, tk->duration,
        tk->req_cores, tk->req_ram, tk->req_power,
        tk->priority, tk->deadline, tk->multi, tk->preempt, tk->checkpoint,
        MAX_NODES);
    if (off < 0 || (size_t)off >= sizeof buf) return -1;
    for (int i = 0; i < MAX_NODES; i++) {
        int add = snprintf(buf + off, sizeof buf - (size_t)off, " %d %d %d",
            center.nodes[i].max_cores, center.nodes[i].max_ram,
            center.nodes[i].max_power);
        if (add < 0 || (size_t)add >= sizeof buf - (size_t)off) return -1;
        off += add;
    }
    (void)t;
    /* INIT_TASK содержит неизменяемые параметры задания и ресурсы узлов.
     * Динамическое состояние приходит отдельным TASK_WORK после регистрации. */
    return net_send_line(fd, "%s", buf) < 0 ? -1 : 0;
}

/* ---------- Приём нового соединения ---------- */
static void restart_tasks_on_node(int node_id, int t);

static int set_fd_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) return -1;
    return 0;
}

static int register_connection(int fd, int old_flags, const char *line, int t,
                               int *fd_node, int *fd_task,
                               MonitorSlot *monitors, int nmon, int tdelay) {
    /* Регистрация вызывается только после полного HELLO. */
    if (fcntl(fd, F_SETFL, old_flags) < 0 ||
        fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
        close(fd);
        return -1;
    }

    int sndbuf = 8192;
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof sndbuf);
    struct timeval tv_snd = { 0, NODE_SEND_TIMEOUT_MS * 1000 };
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv_snd, sizeof tv_snd);

    char type[16], extra;
    int idx;
    if (sscanf(line, "HELLO %15s %d %c", type, &idx, &extra) != 2) {
        close(fd);
        return -1;
    }

    if (!strcmp(type, "node") && idx >= 0 && idx < MAX_NODES) {
        if (fd_node[idx] >= 0) {
            outf("SERVER: [t=%d] node %d заменён новым клиентским процессом\n", t, idx);
            send_shutdown_and_close(&fd_node[idx]);
        }
        fd_node[idx] = fd;
        center.nodes[idx].status = NODE_OK;
        center.nodes[idx].repair_left = 0;
        if (send_node_init(fd, idx, t) < 0 || set_fd_nonblocking(fd) < 0) {
            close(fd_node[idx]);
            fd_node[idx] = -1;
            center.nodes[idx].status = NODE_OFFLINE;
            restart_tasks_on_node(idx, t);
            return -1;
        }
        outf("SERVER: [t=%d] подключён node %d\n", t, idx);
        return 0;
    }
    if (!strcmp(type, "task") && idx >= 0 && idx < MAX_TASKS) {
        if (fd_task[idx] >= 0) {
            outf("SERVER: [t=%d] task %d заменён новым клиентским процессом\n", t, idx);
            send_shutdown_and_close(&fd_task[idx]);
        }
        fd_task[idx] = fd;
        if (send_task_init(fd, idx, t) < 0 || set_fd_nonblocking(fd) < 0) {
            close(fd_task[idx]);
            fd_task[idx] = -1;
            return -1;
        }
        outf("SERVER: [t=%d] подключён task %d\n", t, idx);
        return 0;
    }
    if (!strcmp(type, "monitor") && idx >= 0) {
        int slot = monitor_register(monitors, nmon, fd, tdelay);
        if (slot >= 0 && set_fd_nonblocking(fd) < 0) {
            monitor_disconnect(&monitors[slot], slot, t,
                               "не удалось включить неблокирующий режим");
            return -1;
        }
        if (slot < 0) {
            /* Новый monitor ещё не получил INIT, поэтому пустой разделитель
             * ему не нужен: первым ответом должен быть SHUTDOWN. */
            (void)net_send_line(fd, "SHUTDOWN");
            for (int attempt = 0; attempt < 4; attempt++) {
                char reply_line[128];
                if (net_recv_line_timeout(fd, reply_line, sizeof reply_line, 250) == 0 &&
                    !strcmp(reply_line, "SHUTDOWN_ACK"))
                    break;
            }
            close(fd);
            outf("SERVER: [t=%d] monitor отклонён (нет слотов)\n", t);
            return -1;
        }
        outf("SERVER: [t=%d] подключён monitor #%d%s\n", t, slot,
              t > 0 ? " (live)" : "");
        return 0;
    }
    close(fd);
    return -1;
}

/* Новые сокеты не ждут HELLO синхронно: каждый незавершённый handshake
 * хранится в очереди и продвигается неблокирующим recv() на каждом цикле. */
static void pending_close(PendingHello *p, const char *reason, int t) {
    if (p->fd >= 0) close(p->fd);
    p->fd = -1;
    p->used = 0;
    if (reason)
        outf("SERVER: [t=%d] незавершённое подключение закрыто (%s)\n", t, reason);
}

static int pending_add(PendingHello *pending, int fd, int t) {
    int slot = -1;
    for (int i = 0; i < MAX_PENDING_HELLOS; i++)
        if (pending[i].fd < 0) { slot = i; break; }
    if (slot < 0) {
        close(fd);
        outf("SERVER: [t=%d] отклонено подключение: очередь HELLO заполнена\n", t);
        return -1;
    }

    int old_flags = fcntl(fd, F_GETFL, 0);
    if (old_flags < 0 || fcntl(fd, F_SETFL, old_flags | O_NONBLOCK) < 0 ||
        fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
        close(fd);
        return -1;
    }
    long long now = server_monotonic_ms();
    if (now < 0) {
        close(fd);
        return -1;
    }
    pending[slot].fd = fd;
    pending[slot].old_flags = old_flags;
    pending[slot].used = 0;
    pending[slot].line[0] = '\0';
    pending[slot].deadline_ms = now + HELLO_TIMEOUT_MS;
    return 0;
}

static void accept_and_process_pending(int listen_fd, PendingHello *pending,
                                       int t, int *fd_node, int *fd_task,
                                       MonitorSlot *monitors, int nmon,
                                       int tdelay) {
    for (int accepted = 0; accepted < MAX_PENDING_HELLOS; ) {
        int fd = net_accept(listen_fd);
        if (fd >= 0) {
            (void)pending_add(pending, fd, t);
            accepted++;
            continue;
        }
        if (errno == EINTR) continue;
        break; /* nonblocking listener: обычно EAGAIN/EWOULDBLOCK */
    }

    long long now = server_monotonic_ms();
    for (int i = 0; i < MAX_PENDING_HELLOS; i++) {
        PendingHello *p = &pending[i];
        if (p->fd < 0) continue;

        int rc = net_recv_line_nonblock(p->fd, p->line, sizeof p->line, &p->used);
        if (rc == 1) {
            int fd = p->fd;
            int old_flags = p->old_flags;
            p->fd = -1;
            p->used = 0;
            (void)register_connection(fd, old_flags, p->line, t,
                                      fd_node, fd_task, monitors, nmon, tdelay);
            continue;
        }
        if (rc < 0) {
            pending_close(p, "ошибка/неполный HELLO", t);
            continue;
        }
        if (now >= 0 && now >= p->deadline_ms)
            pending_close(p, "тайм-аут HELLO", t);
    }
}

/* ---------- При отключении узла ---------- */
static void restart_tasks_on_node(int node_id, int t) {
    for (int j = 0; j < MAX_TASKS; j++) {
        Task *tk = &tasks[j];
        if (tk->status != RUNNING) continue;
        if (!(tk->used_mask & (1u << node_id))) continue;
        alloc_give(tk);
        alloc_clear(tk);
        tk->time_remaining = tk->duration;
        tk->restart_count++;
        tk->status = WAITING;
        stat_restart++;
        outf("SERVER: [t=%d] task %s возвращён в очередь (node %d отключён)\n",
             t, tk->name, node_id);
    }
}

/* Сервер ждёт ответы всех активных клиентов одновременно через poll().
 * Это не блокирует обработку одного узла/задания ожиданием остальных. */
static void collect_client_lines(int *fds, int count,
                                 char lines[MAX_TASKS][2048],
                                 int received[MAX_TASKS], int timeout_ms) {
    int pending[MAX_TASKS] = {0};
    size_t used[MAX_TASKS] = {0};
    int left = 0;
    struct timespec started, now;
    (void)clock_gettime(CLOCK_MONOTONIC, &started);

    for (int i = 0; i < count; i++) {
        received[i] = 0;
        lines[i][0] = '\0';
        pending[i] = fds[i] >= 0;
        if (pending[i]) left++;
    }

    while (left > 0 && !stop_flag) {
        struct pollfd pfds[MAX_TASKS];
        int map[MAX_TASKS];
        nfds_t n = 0;

        for (int i = 0; i < count; i++) {
            if (!pending[i]) continue;
            pfds[n].fd = fds[i];
            pfds[n].events = POLLIN;
            pfds[n].revents = 0;
            map[n] = i;
            n++;
        }

        (void)clock_gettime(CLOCK_MONOTONIC, &now);
        long elapsed = (now.tv_sec - started.tv_sec) * 1000L +
                       (now.tv_nsec - started.tv_nsec) / 1000000L;
        int remaining = timeout_ms - (int)elapsed;
        if (remaining <= 0) break;

        int ready = poll(pfds, n, remaining);
        if (ready < 0 && errno == EINTR) continue;
        if (ready <= 0) break;

        for (nfds_t k = 0; k < n; k++) {
            if (!pfds[k].revents) continue;
            int i = map[k];
            int rc = net_recv_line_nonblock(fds[i], lines[i], 2048, &used[i]);
            if (rc == 1) {
                received[i] = 1;
                pending[i] = 0;
                left--;
            } else if (rc < 0 ||
                       (pfds[k].revents & (POLLERR | POLLHUP | POLLNVAL))) {
                pending[i] = 0;
                left--;
            }
        }
    }
}

static void disconnect_node_client(int *fd_node, int idx, int t,
                                   const char *reason) {
    if (fd_node[idx] >= 0) close(fd_node[idx]);
    fd_node[idx] = -1;
    center.nodes[idx].status = NODE_OFFLINE;
    center.nodes[idx].repair_left = 0;
    outf("SERVER: [t=%d] клиент узла %d отключён (%s); ресурсы узла выведены из планирования\n",
         t, idx, reason);
    restart_tasks_on_node(idx, t);
}

static void disconnect_task_client(int *fd_task, int idx, int t,
                                   const char *reason) {
    if (fd_task[idx] >= 0) close(fd_task[idx]);
    fd_task[idx] = -1;
    outf("SERVER: [t=%d] клиент задания %d отключён (%s); задание приостановлено до переподключения\n",
         t, idx, reason);
}

/* Не планировать заявки, чьи клиентские процессы временно отсутствуют. */
static void scheduler_work_for_connected_tasks(int t, const int *fd_task) {
    TaskStatus saved[MAX_TASKS];
    int hidden[MAX_TASKS] = {0};
    for (int i = 0; i < MAX_TASKS; i++) {
        if ((tasks[i].status == WAITING || tasks[i].status == PREEMPTED) &&
            (fd_task[i] < 0 || !tasks[i].arrived)) {
            saved[i] = tasks[i].status;
            /* DONE — только временный маркер внутри этой функции. Не вызывать
             * all_done() до восстановления сохранённых состояний ниже. */
            tasks[i].status = DONE;
            hidden[i] = 1;
        }
    }
    scheduler_work_with_arrival(t);
    for (int i = 0; i < MAX_TASKS; i++)
        if (hidden[i]) tasks[i].status = saved[i];
}

/* ---------- Сервер ---------- */
int cmd_server(int argc, char **argv) {
    int port = 0, spawn_all = 0;
    const char *bind_host = "0.0.0.0";
    const char *spawn_host = NULL;
    int spawn_host_explicit = 0;
    int def_time_limit = 60, def_tick_delay = 150, def_verbose = 0;
    unsigned def_seed = 42u;
    double def_fail = 0.0;
    Strategies def_strat = PRIO;
    const char *log_path = "log_server.log";

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "-h") || !strcmp(argv[i], "--help")) {
            printf("Использование: %s server --bind IP --port P [опции]\n"
                   "  --bind IP          адрес интерфейса (по умолчанию 0.0.0.0)\n"
                   "  --port P           UDP-порт сервера (обязательно)\n"
                   "  --spawn-all        запустить локальные процессы node/task\n"
                   "  --client-host IP   адрес сервера для локальных клиентов\n"
                   "  -s fcfs|prio|edf|sjf  стратегия планирования\n"
                   "  -t N               длительность в тиках (0 — без ограничения)\n"
                   "  -d MS              задержка между тиками\n"
                   "  -n SEED            зерно генератора тестовых данных\n"
                   "  -f P               вероятность отказа узла за тик [0..1]\n"
                   "  -l FILE            файл журнала\n"
                   "  -v / -q            подробный / сокращённый вывод\n", argv[0]);
            return 0;
        }
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) {
            if (!cli_parse_int(argv[++i], 1, 65535, &port)) {
                fprintf(stderr, "server: некорректный UDP-порт\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "--bind") && i + 1 < argc) bind_host = argv[++i];
        else if (!strcmp(argv[i], "--client-host") && i + 1 < argc) {
            spawn_host = argv[++i];
            spawn_host_explicit = 1;
        }
        else if (!strcmp(argv[i], "--spawn-all")) spawn_all = 1;
        else if (!strcmp(argv[i], "-s") && i + 1 < argc) {
            const char *value = argv[++i];
            if (strcmp(value, "fcfs") && strcmp(value, "prio") &&
                strcmp(value, "edf") && strcmp(value, "sjf")) {
                fprintf(stderr, "server: неизвестная стратегия %s\n", value); return 1;
            }
            def_strat = parse_strategy(value);
        }
        else if (!strcmp(argv[i], "-t") && i + 1 < argc) {
            if (!cli_parse_int(argv[++i], 0, INT_MAX, &def_time_limit)) {
                fprintf(stderr, "server: -t должен быть целым числом >= 0\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "-d") && i + 1 < argc) {
            if (!cli_parse_int(argv[++i], 0, INT_MAX, &def_tick_delay)) {
                fprintf(stderr, "server: -d должен быть целым числом >= 0\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "-n") && i + 1 < argc) {
            if (!cli_parse_uint(argv[++i], &def_seed)) {
                fprintf(stderr, "server: -n должен быть беззнаковым целым числом\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "-f") && i + 1 < argc) {
            if (!cli_parse_double(argv[++i], &def_fail) || def_fail < 0.0 || def_fail > 1.0) {
                fprintf(stderr, "server: -f должен находиться в диапазоне [0..1]\n"); return 1;
            }
        }
        else if (!strcmp(argv[i], "-l") && i + 1 < argc) log_path = argv[++i];
        else if (!strcmp(argv[i], "-v")) def_verbose = 1;
        else if (!strcmp(argv[i], "-q")) def_verbose = 0;
        else { fprintf(stderr, "server: неизвестный ключ %s\n", argv[i]); return 1; }
    }
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "server: укажите порт в диапазоне 1..65535 через --port\n");
        return 1;
    }
    if (!bind_host || !*bind_host ||
        (spawn_host_explicit && (!spawn_host || !*spawn_host))) {
        fprintf(stderr, "server: адреса --bind и --client-host не должны быть пустыми\n");
        return 1;
    }
    if (def_time_limit < 0 || def_tick_delay < 0) {
        fprintf(stderr, "server: -t и -d должны быть неотрицательными\n");
        return 1;
    }
    if (!spawn_host_explicit) {
        if (!strcmp(bind_host, "0.0.0.0")) spawn_host = "127.0.0.1";
        else if (!strcmp(bind_host, "::")) spawn_host = "::1";
        else spawn_host = bind_host;
    }

    struct sigaction sa = {0};
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    log_fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_CLOEXEC, 0644);
    if (log_fd < 0) {
        perror("open server log");
        return 1;
    }

    shm = calloc(1, sizeof(SharedState));
    if (!shm) {
        perror("calloc SharedState");
        if (log_fd >= 0) close(log_fd);
        log_fd = -1;
        return 1;
    }
    time_limit    = def_time_limit;
    tick_delay_ms = def_tick_delay;
    strategy      = def_strat;
    verbose       = def_verbose;
    fail_prob     = def_fail;
    repair_time   = 3;
    allow_preempt = 1;

    srand(def_seed);
    init_simulation();

    /* Пока соответствующий клиент не подключён, узел нельзя использовать. */
    for (int i = 0; i < MAX_NODES; i++)
        center.nodes[i].status = NODE_OFFLINE;

    outf("SERVER: bind %s:%d, стратегия %s, seed %u, период %d, задержка %d мс\n",
         bind_host, port, strategy_name(), def_seed, time_limit, tick_delay_ms);
    outf("SERVER: динамическое отключение/подключение клиентов\n");

    int listen_fd = net_listen_host(bind_host, port, 64);
    if (listen_fd < 0) {
        perror("listen");
        if (log_fd >= 0) close(log_fd);
        log_fd = -1;
        ignore_termination_signals();
        free(shm); shm = NULL;
        return 1;
    }
    if (fcntl(listen_fd, F_SETFD, FD_CLOEXEC) < 0) {
        perror("fcntl listen FD_CLOEXEC");
        net_server_close(listen_fd);
        if (log_fd >= 0) close(log_fd);
        log_fd = -1;
        ignore_termination_signals();
        free(shm); shm = NULL;
        return 1;
    }

    int fd_node[MAX_NODES], fd_task[MAX_TASKS];
    MonitorSlot monitors[MAX_MONITORS];
    for (int i = 0; i < MAX_NODES; i++) fd_node[i] = -1;
    for (int j = 0; j < MAX_TASKS; j++) fd_task[j] = -1;
    for (int m = 0; m < MAX_MONITORS; m++) {
        monitors[m].fd = -1;
        monitors[m].frame_len = monitors[m].frame_off = 0;
        monitors[m].stalled_ticks = 0;
        monitors[m].last_ack_ms = 0;
    }
    PendingHello pending[MAX_PENDING_HELLOS];
    for (int i = 0; i < MAX_PENDING_HELLOS; i++) {
        pending[i].fd = -1;
        pending[i].used = 0;
        pending[i].deadline_ms = 0;
    }

    pid_t children[MAX_NODES + MAX_TASKS];
    int nchildren = 0;

    if (spawn_all) {
        int spawn_error = 0;
        for (int i = 0; i < MAX_NODES && !spawn_error; i++) {
            pid_t p = fork();
            if (p < 0) { perror("fork node"); spawn_error = 1; break; }
            if (p == 0) {
                char ps[16], is[16];
                snprintf(ps, sizeof ps, "%d", port);
                snprintf(is, sizeof is, "%d", i);
                execl("/proc/self/exe", "sim", "client", "--host", spawn_host,
                      "--port", ps, "--type", "node", "--idx", is, (char*)NULL);
                perror("exec client node");
                _exit(127);
            }
            children[nchildren++] = p;
        }
        for (int i = 0; i < MAX_TASKS && !spawn_error; i++) {
            pid_t p = fork();
            if (p < 0) { perror("fork task"); spawn_error = 1; break; }
            if (p == 0) {
                char ps[16], is[16];
                snprintf(ps, sizeof ps, "%d", port);
                snprintf(is, sizeof is, "%d", i);
                execl("/proc/self/exe", "sim", "client", "--host", spawn_host,
                      "--port", ps, "--type", "task", "--idx", is, (char*)NULL);
                perror("exec client task");
                _exit(127);
            }
            children[nchildren++] = p;
        }
        if (spawn_error) {
            outf("SERVER: запуск --spawn-all не завершён; останавливаю созданные процессы\n");
            terminate_and_reap_children(children, nchildren);
            net_server_close(listen_fd);
            if (log_fd >= 0) close(log_fd);
            log_fd = -1;
            ignore_termination_signals();
            free(shm); shm = NULL;
            return 1;
        }
    }

    int lf = fcntl(listen_fd, F_GETFL, 0);
    if (lf < 0 || fcntl(listen_fd, F_SETFL, lf | O_NONBLOCK) < 0) {
        perror("fcntl listen O_NONBLOCK");
        net_server_close(listen_fd);
        terminate_and_reap_children(children, nchildren);
        if (log_fd >= 0) close(log_fd);
        log_fd = -1;
        ignore_termination_signals();
        free(shm); shm = NULL;
        return 1;
    }

    int startup_failed = 0;

    /* ---- Grace period ---- */
    outf("SERVER: grace period до %d мс\n", GRACE_MS);
    for (int waited = 0; waited < GRACE_MS && !stop_flag; waited += 100) {
        accept_and_process_pending(listen_fd, pending, 0, fd_node, fd_task,
                                   monitors, MAX_MONITORS, tick_delay_ms);
        int all_attached = 1;
        for (int i = 0; i < MAX_NODES; i++) if (fd_node[i] < 0) { all_attached = 0; break; }
        for (int j = 0; all_attached && j < MAX_TASKS; j++) if (fd_task[j] < 0) { all_attached = 0; break; }
        if (all_attached) break;
        delay_ms(100);
    }
    outf("SERVER: grace period завершён\n");
    if (spawn_all) {
        int all_attached = 1;
        for (int i = 0; i < MAX_NODES; i++)
            if (fd_node[i] < 0) { all_attached = 0; break; }
        for (int j = 0; all_attached && j < MAX_TASKS; j++)
            if (fd_task[j] < 0) { all_attached = 0; break; }
        if (!all_attached) {
            startup_failed = 1;
            outf("SERVER: ошибка запуска — не все локальные node/task подключились за %d мс\n",
                 GRACE_MS);
        }
    }

    /* ---- Тиковый цикл ---- */
    for (int t = 0; ; t++) {
        if (startup_failed || stop_flag) break;
        if (time_limit > 0 && t >= time_limit) {
            outf("SERVER: [t=%d] период завершён\n", t);
            break;
        }
        if (t > 0 && all_done()) {
            outf("SERVER: [t=%d] все задания обработаны\n", t);
            break;
        }

        /* --- Неблокирующий accept и продвижение незавершённых HELLO --- */
        accept_and_process_pending(listen_fd, pending, t, fd_node, fd_task,
                                   monitors, MAX_MONITORS, tick_delay_ms);

        cur_time = t;

        /* Фаза 1: узлы. Сначала рассылаем запросы всем, затем poll()
         * собирает ответы параллельно, а не блокирует цикл на каждом сокете. */
        for (int i = 0; i < MAX_NODES; i++) {
            if (fd_node[i] < 0) continue;
            Node *n = &center.nodes[i];
            if (net_send_line(fd_node[i], "NODE_WORK %d %d %d %d %d %d",
                    t, n->status, n->repair_left,
                    n->used_cores, n->user_ram, n->used_power) < 0)
                disconnect_node_client(fd_node, i, t, "ошибка отправки");
        }
        {
            char lines[MAX_TASKS][2048];
            int received[MAX_TASKS] = {0};
            collect_client_lines(fd_node, MAX_NODES, lines, received, 500);
            for (int i = 0; i < MAX_NODES; i++) {
                if (fd_node[i] < 0) continue;
                if (!received[i]) {
                    disconnect_node_client(fd_node, i, t, "нет полного ответа за 500 мс");
                    continue;
                }
                int response_tick, st, rl; char ev[16], extra;
                NodeStatus previous_status = center.nodes[i].status;
                int previous_repair = center.nodes[i].repair_left;
                int parsed = sscanf(lines[i], "NODE_RESULT %d %d %d %15s %c",
                                     &response_tick, &st, &rl, ev, &extra) == 4 &&
                             response_tick == t;
                int transition_ok = 0;
                if (parsed && previous_status == NODE_OK) {
                    transition_ok =
                        (!strcmp(ev, "none") && st == NODE_OK && rl == 0) ||
                        (!strcmp(ev, "failed") && st == NODE_FAILED &&
                         rl == repair_time);
                } else if (parsed && previous_status == NODE_FAILED) {
                    transition_ok =
                        (previous_repair > 1 && !strcmp(ev, "none") &&
                         st == NODE_FAILED && rl == previous_repair - 1) ||
                        (previous_repair == 1 && !strcmp(ev, "restored") &&
                         st == NODE_OK && rl == 0);
                }
                if (!parsed || !transition_ok ||
                    (st != NODE_OK && st != NODE_FAILED) || rl < 0) {
                    disconnect_node_client(fd_node, i, t, "некорректный NODE_RESULT");
                    continue;
                }
                center.nodes[i].status = (NodeStatus)st;
                center.nodes[i].repair_left = rl;
                if (verbose)
                    outf("SERVER: [t=%d] от node %d: %s\n", t, i, ev);
                if (!strcmp(ev, "failed")) {
                    stat_node_fails++;
                    for (int j = 0; j < MAX_TASKS; j++) {
                        Task *tk = &tasks[j];
                        if (tk->status != RUNNING || !(tk->used_mask & (1u << i)))
                            continue;
                        alloc_give(tk); alloc_clear(tk);
                        tk->time_remaining = tk->duration;
                        tk->restart_count++;
                        tk->status = WAITING;
                        stat_restart++;
                        outf("SERVER: [t=%d] задание %s перезапущено после отказа узла %d\n",
                             t, tk->name, i);
                        if (fd_task[j] >= 0 &&
                            net_send_line(fd_task[j], "TASK_RESTARTED %d %d", t, i) < 0)
                            disconnect_task_client(fd_task, j, t,
                                                   "ошибка отправки TASK_RESTARTED");
                    }
                } else if (!strcmp(ev, "restored")) {
                    outf("SERVER: [t=%d] узел %d восстановлен и доступен\n", t, i);
                }
            }
        }
        if (stop_flag) break;

        /* Дедлайны проверяются до TASK_WORK и до получения completed:
         * просроченное задание не должно успеть завершиться задним числом. */
        fail_expired_tasks(t);

        /* Фаза 2: задания. Сначала рассылаем состояние всем активным
         * task-клиентам; ответы также собираются одним poll(). */
        for (int j = 0; j < MAX_TASKS; j++) {
            if (fd_task[j] < 0) continue;
            Task *tk = &tasks[j];
            char buf[2048];
            size_t off = 0;
            int build_failed = frame_append(buf, sizeof buf, &off,
                "TASK_WORK %d %d %d %d %d %d %d",
                t, tk->status, tk->arrival_time, tk->time_remaining,
                tk->duration, MAX_NODES, tk->multi) < 0;
            for (int i = 0; i < MAX_NODES && !build_failed; i++)
                build_failed = frame_append(buf, sizeof buf, &off, " %d %d %d",
                    center.nodes[i].max_cores, center.nodes[i].max_ram,
                    center.nodes[i].max_power) < 0;
            if (build_failed || net_send_line(fd_task[j], "%s", buf) < 0)
                disconnect_task_client(fd_task, j, t,
                                       build_failed ? "переполнение TASK_WORK" : "ошибка отправки");
        }
        {
            char lines[MAX_TASKS][2048];
            int received[MAX_TASKS] = {0};
            collect_client_lines(fd_task, MAX_TASKS, lines, received, 500);
            for (int j = 0; j < MAX_TASKS; j++) {
                if (fd_task[j] < 0) continue;
                if (!received[j]) {
                    disconnect_task_client(fd_task, j, t, "нет полного ответа за 500 мс");
                    continue;
                }
                int response_tick, st; char ev[16], extra;
                Task *tk = &tasks[j];
                if (sscanf(lines[j], "TASK_RESULT %d %d %15s %c",
                           &response_tick, &st, ev, &extra) != 3 ||
                    response_tick != t || st < WAITING || st > DONE || st != (int)tk->status ||
                    (strcmp(ev, "none") && strcmp(ev, "arrived") &&
                     strcmp(ev, "completed") && strcmp(ev, "rejected")) ||
                    (!strcmp(ev, "arrived") &&
                     (st != WAITING || t < tk->arrival_time)) ||
                    (!strcmp(ev, "completed") &&
                     (st != RUNNING || tk->time_remaining > 0)) ||
                    (!strcmp(ev, "rejected") && can_ever_fit(tk))) {
                    disconnect_task_client(fd_task, j, t, "некорректный TASK_RESULT");
                    continue;
                }
                if (!strcmp(ev, "arrived")) {
                    if (!tk->arrived) {
                        tk->arrived = 1;
                        if (!can_ever_fit(tk)) {
                            tk->status = FAILED;
                            tk->finish_time = t;
                            stat_failed++;
                            outf("SERVER: [t=%d] задание %s отклонено: запрос ресурсов несовместим с конфигурацией центра\n",
                                 t, tk->name);
                        } else {
                            outf("SERVER: [t=%d] задание %s поступило в систему\n", t, tk->name);
                        }
                    }
                } else if (!strcmp(ev, "rejected")) {
                    /* Поддержка клиентов старой версии протокола; не считать повторно. */
                    if (tk->status != DONE && tk->status != FAILED) {
                        if (tk->status == RUNNING) { alloc_give(tk); alloc_clear(tk); }
                        tk->status = FAILED;
                        tk->finish_time = t;
                        stat_failed++;
                        outf("SERVER: [t=%d] задание %s отклонено клиентом\n", t, tk->name);
                    }
                } else if (!strcmp(ev, "completed")) {
                    if (tk->status != DONE && tk->status != FAILED) {
                        alloc_give(tk); alloc_clear(tk);
                        tk->status = DONE;
                        tk->finish_time = t;
                        stat_done++;
                        if (tk->start_time >= 0)
                            stat_wait_sum += tk->start_time - tk->arrival_time;
                        stat_turn_sum += t - tk->arrival_time;
                        outf("SERVER: [t=%d] задание %s завершено, ресурсы освобождены\n",
                             t, tk->name);
                    }
                }
            }
        }
        if (stop_flag) break;

        /* Планировщик учитывает только подключённые задания, для которых
         * сервер уже подтвердил событие поступления. */
        scheduler_work_for_connected_tasks(t, fd_task);

        /* Фаза 4: декремент, энергия */
        /* Декремент — только для RUNNING с активным клиентом */
        for (int j = 0; j < MAX_TASKS; j++) {
            if (tasks[j].status == RUNNING && fd_task[j] >= 0)
                tasks[j].time_remaining--;
        }
        stat_energy += total_power();

        /* NODE_STATE клиентам */
        for (int i = 0; i < MAX_NODES; i++) {
            if (fd_node[i] < 0) continue;
            Node *n = &center.nodes[i];
            int cnt = 0;
            for (int j = 0; j < MAX_TASKS; j++)
                if (tasks[j].status == RUNNING && (tasks[j].used_mask & (1u << i))) cnt++;
            char buf[1024];
            size_t off = 0;
            int build_failed = frame_append(buf, sizeof buf, &off,
                "NODE_STATE %d %d %d %d %d %d %d",
                t, n->status, n->repair_left,
                n->used_cores, n->user_ram, n->used_power, cnt) < 0;
            for (int j = 0; j < MAX_TASKS && !build_failed; j++)
                if (tasks[j].status == RUNNING && (tasks[j].used_mask & (1u << i)))
                    build_failed = frame_append(buf, sizeof buf, &off, " %d", j) < 0;
            if (build_failed || net_send_line(fd_node[i], "%s", buf) < 0) {
                disconnect_node_client(fd_node, i, t,
                    build_failed ? "переполнение NODE_STATE" : "ошибка отправки состояния");
            }
        }
        /* TASK_STATE клиентам */
        for (int j = 0; j < MAX_TASKS; j++) {
            if (fd_task[j] < 0) continue;
            Task *tk = &tasks[j];
            char buf[512];
            size_t off = 0;
            int build_failed = frame_append(buf, sizeof buf, &off,
                "TASK_STATE %d %d %d %d",
                t, tk->status, tk->time_remaining, tk->node_count) < 0;
            for (int i = 0; i < MAX_NODES && !build_failed; i++)
                if (tk->used_mask & (1u << i))
                    build_failed = frame_append(buf, sizeof buf, &off, " %d %d %d",
                        i, tk->alloc_cores[i], tk->alloc_mem[i]) < 0;
            if (build_failed || net_send_line(fd_task[j], "%s", buf) < 0) {
                disconnect_task_client(fd_task, j, t,
                    build_failed ? "переполнение TASK_STATE" : "ошибка отправки состояния");
            }
        }

        /* MONITOR_STATE отправляется неблокирующе. Незавершённый кадр
         * хранится в слоте и продолжается в следующем тике. */
        for (int m = 0; m < MAX_MONITORS; m++) {
            if (monitors[m].fd < 0) continue;
            if (!socket_alive(&monitors[m])) {
                monitor_disconnect(&monitors[m], m, t, "соединение закрыто/неожиданные данные");
                continue;
            }
            int mr = monitor_send_state(&monitors[m], t);
            if (mr < 0) {
                monitor_disconnect(&monitors[m], m, t, "ошибка/переполнение send-буфера");
            } else if (mr == 0 && monitors[m].stalled_ticks > 0) {
                outf("SERVER: [t=%d] monitor #%d не успевает принимать данные (%d/3)\n",
                     t, m, monitors[m].stalled_ticks);
            }
        }

        /* -d задаёт паузу между завершёнными тиками сетевой модели. */
        cur_time = t + 1;
        int another_tick = !stop_flag && !all_done() &&
                           (time_limit == 0 || t + 1 < time_limit);
        if (another_tick && tick_delay_ms > 0) delay_ms(tick_delay_ms);
    }

    /* ---- Завершение: SHUTDOWN всем активным ---- */
    outf("SERVER: завершение — SHUTDOWN всем активным клиентам\n");
    int active_nodes = 0, active_tasks = 0, active_monitors = 0;
    for (int i = 0; i < MAX_NODES; i++)
        if (fd_node[i] >= 0) {
            active_nodes++;
            send_shutdown_and_close(&fd_node[i]);
        }
    for (int j = 0; j < MAX_TASKS; j++)
        if (fd_task[j] >= 0) {
            active_tasks++;
            send_shutdown_and_close(&fd_task[j]);
        }
    for (int m = 0; m < MAX_MONITORS; m++)
        if (monitors[m].fd >= 0) {
            active_monitors++;
            send_monitor_shutdown_and_close(&monitors[m].fd);
        }
    for (int i = 0; i < MAX_PENDING_HELLOS; i++)
        if (pending[i].fd >= 0)
            pending_close(&pending[i], "остановка сервера", cur_time);
    net_server_close(listen_fd);

    /* Сначала даём клиентам завершиться по SHUTDOWN; затем ограниченно
     * эскалируем SIGTERM/SIGKILL для отключённых или зависших процессов. */
    terminate_and_reap_children(children, nchildren);

    outf("SERVER: закрыты соединения: узлы=%d, задания=%d, наблюдатели=%d; сервер остановлен\n",
         active_nodes, active_tasks, active_monitors);
    print_summary();
    ignore_termination_signals();
    if (log_fd >= 0) close(log_fd);
    free(shm); shm = NULL;
    return startup_failed ? 1 : 0;
}
