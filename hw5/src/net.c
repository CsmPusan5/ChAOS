#include "net.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/uio.h>
#include <sys/types.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define UDP_PACKET_MAX       4096
#define UDP_FRAME_MAX        8192
#define UDP_MAX_PEERS        128
#define UDP_ACCEPT_QUEUE     128
#define UDP_POLL_TIMEOUT_MS  500

/*
 * Сетевой транспорт приложения — UDP. Каждый протокольный кадр отправляется
 * отдельной датаграммой. Чтобы сохранить проверенную логику симулятора,
 * серверная часть получает локальные UNIX SOCK_DGRAM socketpair-сессии.
 * Поток-маршрутизатор связывает эти локальные сессии с адресами UDP-клиентов.
 * Локальные дескрипторы используются только внутри процесса и не передаются по сети.
 */
typedef struct {
    int used;
    int bridge_fd;                 /* конец socketpair, принадлежащий relay */
    struct sockaddr_storage addr;  /* адрес и порт UDP-клиента */
    socklen_t addr_len;
    char tx_buf[UDP_FRAME_MAX];    /* буфер строк, сформированных сервером */
    size_t tx_used;
} UdpPeer;

typedef struct {
    pthread_t thread;
    int active;
    int udp_fd;
    int wake_pipe[2];
    pthread_mutex_t queue_lock;
    int accept_queue[UDP_ACCEPT_QUEUE];
    unsigned queue_head;
    unsigned queue_count;
    UdpPeer peers[UDP_MAX_PEERS];
} UdpBridge;

static UdpBridge bridge = {
    .active = 0,
    .udp_fd = -1,
    .wake_pipe = {-1, -1},
    .queue_lock = PTHREAD_MUTEX_INITIALIZER
};

static long long monotonic_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) < 0) return -1;
    return (long long)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int socket_type(int fd) {
    int type = 0;
    socklen_t len = sizeof type;
    if (getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &len) < 0) return -1;
    return type;
}

static int same_peer(const struct sockaddr_storage *a, socklen_t alen,
                     const struct sockaddr_storage *b, socklen_t blen) {
    (void)alen;
    (void)blen;
    if (a->ss_family != b->ss_family) return 0;
    if (a->ss_family == AF_INET) {
        const struct sockaddr_in *x = (const struct sockaddr_in *)a;
        const struct sockaddr_in *y = (const struct sockaddr_in *)b;
        return x->sin_port == y->sin_port &&
               x->sin_addr.s_addr == y->sin_addr.s_addr;
    }
    if (a->ss_family == AF_INET6) {
        const struct sockaddr_in6 *x = (const struct sockaddr_in6 *)a;
        const struct sockaddr_in6 *y = (const struct sockaddr_in6 *)b;
        return x->sin6_port == y->sin6_port &&
               x->sin6_scope_id == y->sin6_scope_id &&
               memcmp(&x->sin6_addr, &y->sin6_addr, sizeof x->sin6_addr) == 0;
    }
    return 0;
}

static int peer_find(const struct sockaddr_storage *addr, socklen_t addr_len) {
    for (int i = 0; i < UDP_MAX_PEERS; i++) {
        if (bridge.peers[i].used &&
            same_peer(&bridge.peers[i].addr, bridge.peers[i].addr_len,
                      addr, addr_len))
            return i;
    }
    return -1;
}

static void peer_remove(int index) {
    if (index < 0 || index >= UDP_MAX_PEERS || !bridge.peers[index].used)
        return;
    if (bridge.peers[index].bridge_fd >= 0)
        close(bridge.peers[index].bridge_fd);
    memset(&bridge.peers[index], 0, sizeof bridge.peers[index]);
    bridge.peers[index].bridge_fd = -1;
}

static int queue_server_fd(int fd) {
    int ok = 0;
    pthread_mutex_lock(&bridge.queue_lock);
    if (bridge.queue_count < UDP_ACCEPT_QUEUE) {
        unsigned tail = (bridge.queue_head + bridge.queue_count) % UDP_ACCEPT_QUEUE;
        bridge.accept_queue[tail] = fd;
        bridge.queue_count++;
        ok = 1;
    }
    pthread_mutex_unlock(&bridge.queue_lock);
    return ok ? 0 : -1;
}

static int create_peer(const struct sockaddr_storage *addr, socklen_t addr_len,
                       const void *hello, size_t hello_len) {
    int slot = -1;
    for (int i = 0; i < UDP_MAX_PEERS; i++) {
        if (!bridge.peers[i].used) { slot = i; break; }
    }
    if (slot < 0) return -1;

    int pair[2];
    if (socketpair(AF_UNIX, SOCK_DGRAM, 0, pair) < 0) return -1;
    /* Дочерние процессы, созданные через fork/exec, не должны наследовать
     * внутренние концы локальной сессии маршрутизатора. */
    if (fcntl(pair[0], F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(pair[1], F_SETFD, FD_CLOEXEC) < 0 ||
        set_nonblocking(pair[1]) < 0) {
        int saved = errno;
        close(pair[0]);
        close(pair[1]);
        errno = saved;
        return -1;
    }

    UdpPeer *peer = &bridge.peers[slot];
    memset(peer, 0, sizeof *peer);
    peer->used = 1;
    peer->bridge_fd = pair[1];
    peer->addr = *addr;
    peer->addr_len = addr_len;

    /* Сначала помещаем HELLO в локальную датаграммную сессию, и только после
     * успеха публикуем её серверу. В accept-очередь не попадает пустая сессия. */
    ssize_t wr = send(peer->bridge_fd, hello, hello_len,
                      MSG_DONTWAIT | MSG_NOSIGNAL);
    if (wr != (ssize_t)hello_len) {
        int saved = (wr < 0) ? errno : EIO;
        peer_remove(slot);
        close(pair[0]);
        errno = saved;
        return -1;
    }
    if (queue_server_fd(pair[0]) < 0) {
        peer_remove(slot);
        close(pair[0]);
        return -1;
    }
    return slot;
}

static void forward_udp_to_peer(const struct sockaddr_storage *addr,
                                socklen_t addr_len,
                                const void *packet, size_t packet_len) {
    int index = peer_find(addr, addr_len);
    if (index >= 0) {
        UdpPeer *peer = &bridge.peers[index];
        ssize_t wr;
        do {
            wr = send(peer->bridge_fd, packet, packet_len,
                      MSG_DONTWAIT | MSG_NOSIGNAL);
        } while (wr < 0 && errno == EINTR);
        /* Локальная datagram-сессия сохраняет границы сообщения. При ошибке
         * закрываем peer: сервер отметит клиента отключённым. */
        if (wr != (ssize_t)packet_len) peer_remove(index);
        return;
    }

    /* Новую логическую сессию разрешено открыть только первым HELLO. */
    if (packet_len >= 6 && memcmp(packet, "HELLO ", 6) == 0)
        (void)create_peer(addr, addr_len, packet, packet_len);
}

static void flush_server_datagrams(int index) {
    UdpPeer *peer = &bridge.peers[index];
    char incoming[UDP_FRAME_MAX];
    for (;;) {
        ssize_t n = recv(peer->bridge_fd, incoming, sizeof incoming, MSG_DONTWAIT);
        if (n == 0) {
            peer_remove(index);
            return;
        }
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            peer_remove(index);
            return;
        }

        if ((size_t)n > sizeof peer->tx_buf - peer->tx_used) {
            peer_remove(index);
            return;
        }
        memcpy(peer->tx_buf + peer->tx_used, incoming, (size_t)n);
        peer->tx_used += (size_t)n;

        size_t consumed = 0;
        for (size_t i = 0; i < peer->tx_used; i++) {
            if (peer->tx_buf[i] != '\n') continue;
            size_t packet_len = i - consumed + 1;
            ssize_t sent;
            do {
                sent = sendto(bridge.udp_fd, peer->tx_buf + consumed,
                              packet_len, 0,
                              (const struct sockaddr *)&peer->addr,
                              peer->addr_len);
            } while (sent < 0 && errno == EINTR);
            /* Не отбрасываем datagram молча при ENOBUFS/EAGAIN: переводим
             * peer в отключённое состояние, чтобы сервер не считал его живым. */
            if (sent != (ssize_t)packet_len) {
                peer_remove(index);
                return;
            }
            consumed = i + 1;
        }
        if (consumed > 0) {
            memmove(peer->tx_buf, peer->tx_buf + consumed,
                    peer->tx_used - consumed);
            peer->tx_used -= consumed;
        }
    }
}

static void *udp_bridge_thread(void *unused) {
    (void)unused;
    for (;;) {
        struct pollfd pfds[UDP_MAX_PEERS + 2];
        int peer_map[UDP_MAX_PEERS + 2];
        nfds_t count = 0;

        pfds[count] = (struct pollfd){ .fd = bridge.udp_fd, .events = POLLIN };
        peer_map[count++] = -1;
        pfds[count] = (struct pollfd){ .fd = bridge.wake_pipe[0], .events = POLLIN };
        peer_map[count++] = -2;
        for (int i = 0; i < UDP_MAX_PEERS; i++) {
            if (!bridge.peers[i].used) continue;
            pfds[count] = (struct pollfd){
                .fd = bridge.peers[i].bridge_fd,
                .events = POLLIN
            };
            peer_map[count++] = i;
        }

        int ready = poll(pfds, count, UDP_POLL_TIMEOUT_MS);
        if (ready < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (ready == 0) continue;

        int stopping = 0;
        for (nfds_t k = 0; k < count; k++) {
            if (!pfds[k].revents) continue;
            if (peer_map[k] == -2) {
                stopping = 1;
                break;
            }
            if (peer_map[k] == -1) {
                /* Считать все ожидающие датаграммы, чтобы не задерживать клиентов. */
                /* Ограничиваем пачку: непрерывный поток NODE/TASK-ответов не
                 * должен задерживать отправку INIT и работу других peer. */
                for (int batch = 0; batch < 64; batch++) {
                    char packet[UDP_PACKET_MAX];
                    struct sockaddr_storage from;
                    socklen_t from_len = sizeof from;
                    ssize_t n = recvfrom(bridge.udp_fd, packet, sizeof packet,
                                         MSG_DONTWAIT,
                                         (struct sockaddr *)&from, &from_len);
                    if (n < 0) {
                        if (errno == EINTR) { batch--; continue; }
                        break;
                    }
                    if (n > 0)
                        forward_udp_to_peer(&from, from_len, packet, (size_t)n);
                }
                continue;
            }

            int index = peer_map[k];
            if (index < 0 || !bridge.peers[index].used) continue;
            if (pfds[k].revents & (POLLERR | POLLHUP | POLLNVAL)) {
                peer_remove(index);
                continue;
            }
            if (pfds[k].revents & POLLIN) flush_server_datagrams(index);
        }
        if (stopping) break;
    }

    for (int i = 0; i < UDP_MAX_PEERS; i++) peer_remove(i);
    return NULL;
}

int net_connect(const char *host, int port) {
    if (!host || !*host || port <= 0 || port > 65535) {
        errno = EINVAL;
        return -1;
    }

    struct addrinfo hints = {0}, *res = NULL;
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    char ps[16];
    (void)snprintf(ps, sizeof ps, "%d", port);

    int gai_rc = getaddrinfo(host, ps, &hints, &res);
    if (gai_rc != 0) {
        errno = EHOSTUNREACH;
        return -1;
    }

    int fd = -1;
    for (struct addrinfo *it = res; it; it = it->ai_next) {
        fd = socket(it->ai_family, SOCK_DGRAM, it->ai_protocol);
        if (fd < 0) continue;
        /* Для UDP connect() только задаёт адрес peer и фильтр recv(). */
        if (connect(fd, it->ai_addr, it->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

int net_listen_host(const char *host, int port, int backlog) {
    if (port <= 0 || port > 65535 || backlog <= 0) {
        errno = EINVAL;
        return -1;
    }
    if (bridge.active) {
        errno = EBUSY;
        return -1;
    }

    struct addrinfo hints = {0}, *res = NULL;
    char ps[16];
    (void)snprintf(ps, sizeof ps, "%d", port);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    hints.ai_flags = (host && *host) ? 0 : AI_PASSIVE;

    int gai_rc = getaddrinfo((host && *host) ? host : NULL, ps, &hints, &res);
    if (gai_rc != 0) {
        errno = EADDRNOTAVAIL;
        return -1;
    }

    int udp_fd = -1;
    for (struct addrinfo *it = res; it; it = it->ai_next) {
        int fd = socket(it->ai_family, SOCK_DGRAM, it->ai_protocol);
        if (fd < 0) continue;
        int opt = 1;
        (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt);
        if (bind(fd, it->ai_addr, it->ai_addrlen) == 0) {
            udp_fd = fd;
            break;
        }
        close(fd);
    }
    freeaddrinfo(res);
    if (udp_fd < 0) return -1;

    if (set_nonblocking(udp_fd) < 0 || pipe(bridge.wake_pipe) < 0) {
        int saved = errno;
        close(udp_fd);
        if (bridge.wake_pipe[0] >= 0) close(bridge.wake_pipe[0]);
        if (bridge.wake_pipe[1] >= 0) close(bridge.wake_pipe[1]);
        bridge.wake_pipe[0] = bridge.wake_pipe[1] = -1;
        errno = saved;
        return -1;
    }
    (void)set_nonblocking(bridge.wake_pipe[0]);
    (void)set_nonblocking(bridge.wake_pipe[1]);
    for (int i = 0; i < UDP_MAX_PEERS; i++) {
        memset(&bridge.peers[i], 0, sizeof bridge.peers[i]);
        bridge.peers[i].bridge_fd = -1;
    }
    bridge.queue_head = bridge.queue_count = 0;
    bridge.udp_fd = udp_fd;
    bridge.active = 1;

    int rc = pthread_create(&bridge.thread, NULL, udp_bridge_thread, NULL);
    if (rc != 0) {
        bridge.active = 0;
        close(bridge.wake_pipe[0]);
        close(bridge.wake_pipe[1]);
        bridge.wake_pipe[0] = bridge.wake_pipe[1] = -1;
        close(udp_fd);
        bridge.udp_fd = -1;
        errno = rc;
        return -1;
    }
    return udp_fd;
}

int net_listen(int port, int backlog) {
    return net_listen_host(NULL, port, backlog);
}

int net_accept(int listen_fd) {
    if (!bridge.active || listen_fd != bridge.udp_fd) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&bridge.queue_lock);
    if (bridge.queue_count == 0) {
        pthread_mutex_unlock(&bridge.queue_lock);
        errno = EAGAIN;
        return -1;
    }
    int fd = bridge.accept_queue[bridge.queue_head];
    bridge.queue_head = (bridge.queue_head + 1) % UDP_ACCEPT_QUEUE;
    bridge.queue_count--;
    pthread_mutex_unlock(&bridge.queue_lock);
    return fd;
}

void net_server_close(int listen_fd) {
    if (!bridge.active || listen_fd != bridge.udp_fd) {
        if (listen_fd >= 0) close(listen_fd);
        return;
    }
    bridge.active = 0;
    const char stop = 'x';
    (void)write(bridge.wake_pipe[1], &stop, 1);
    (void)pthread_join(bridge.thread, NULL);

    pthread_mutex_lock(&bridge.queue_lock);
    while (bridge.queue_count > 0) {
        int fd = bridge.accept_queue[bridge.queue_head];
        bridge.queue_head = (bridge.queue_head + 1) % UDP_ACCEPT_QUEUE;
        bridge.queue_count--;
        close(fd);
    }
    pthread_mutex_unlock(&bridge.queue_lock);

    close(bridge.wake_pipe[0]);
    close(bridge.wake_pipe[1]);
    bridge.wake_pipe[0] = bridge.wake_pipe[1] = -1;
    close(bridge.udp_fd);
    bridge.udp_fd = -1;
}

static int format_message(char *buf, size_t cap, const char *fmt, va_list ap) {
    int n = vsnprintf(buf, cap, fmt, ap);
    if (n < 0) return -1;
    if ((size_t)n + 1 > cap) {
        errno = EMSGSIZE;
        return -1;
    }
    buf[n++] = '\n';
    return n;
}

int net_send_line(int fd, const char *fmt, ...) {
    if (fd < 0 || !fmt) {
        errno = EINVAL;
        return -1;
    }

    char buf[UDP_PACKET_MAX];
    va_list ap;
    va_start(ap, fmt);
    int n = format_message(buf, sizeof buf, fmt, ap);
    va_end(ap);
    if (n < 0) return -1;

    /* И сетевые сокеты, и локальные socketpair-сессии — датаграммные.
     * Для каждого протокольного сообщения выполняется ровно один send(). */
    if (socket_type(fd) != SOCK_DGRAM) {
        errno = EPROTOTYPE;
        return -1;
    }
    ssize_t sent;
    do { sent = send(fd, buf, (size_t)n, 0); }
    while (sent < 0 && errno == EINTR);
    if (sent < 0) return -1;
    if (sent != n) { errno = EIO; return -1; }
    return n - 1;
}

int net_recv_line(int fd, char *buf, size_t max) {
    if (fd < 0 || !buf || max < 2) {
        errno = EINVAL;
        return -1;
    }
    if (socket_type(fd) != SOCK_DGRAM) {
        errno = EPROTOTYPE;
        return -1;
    }

    struct iovec iov = { .iov_base = buf, .iov_len = max - 1 };
    struct msghdr msg;
    memset(&msg, 0, sizeof msg);
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    ssize_t n;
    do { n = recvmsg(fd, &msg, 0); }
    while (n < 0 && errno == EINTR);
    if (n < 0) return -1;
    if ((msg.msg_flags & MSG_TRUNC) || (size_t)n >= max) {
        errno = EMSGSIZE;
        return -1;
    }
    size_t used = (size_t)n;
    if (used > 0 && buf[used - 1] == '\n') used--;
    if (used > 0 && buf[used - 1] == '\r') used--;
    buf[used] = '\0';
    return (int)used;
}

/* Неблокирующее чтение ровно одной датаграммы; `used` сохранён в интерфейсе
 * для совместимости с вызывающим кодом и всегда сбрасывается в 0. */
int net_recv_line_nonblock(int fd, char *buf, size_t max, size_t *used) {
    if (fd < 0 || !buf || max < 2 || !used) {
        errno = EINVAL;
        return -1;
    }
    if (socket_type(fd) != SOCK_DGRAM) {
        errno = EPROTOTYPE;
        return -1;
    }

    struct iovec iov = { .iov_base = buf, .iov_len = max - 1 };
    struct msghdr msg;
    memset(&msg, 0, sizeof msg);
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    ssize_t n;
    do { n = recvmsg(fd, &msg, MSG_DONTWAIT); }
    while (n < 0 && errno == EINTR);
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
        return -1;
    }
    if ((msg.msg_flags & MSG_TRUNC) || (size_t)n >= max) {
        errno = EMSGSIZE;
        return -1;
    }
    size_t len = (size_t)n;
    if (len > 0 && buf[len - 1] == '\n') len--;
    if (len > 0 && buf[len - 1] == '\r') len--;
    buf[len] = '\0';
    *used = 0;
    return 1;
}

int net_recv_line_timeout(int fd, char *buf, size_t max, int timeout_ms) {
    if (fd < 0 || !buf || max < 2 || timeout_ms < 0) {
        errno = EINVAL;
        return -1;
    }

    long long start = monotonic_ms();
    if (start < 0) return -1;
    if (socket_type(fd) != SOCK_DGRAM) {
        errno = EPROTOTYPE;
        return -1;
    }

    for (;;) {
        long long now = monotonic_ms();
        if (now < 0) return -1;
        long long remain = (long long)timeout_ms - (now - start);
        if (remain < 0) remain = 0;
        struct pollfd pfd = { .fd = fd, .events = POLLIN, .revents = 0 };
        int ready = poll(&pfd, 1,
                         remain > 2147483647LL ? 2147483647 : (int)remain);
        /* EINTR возвращаем вызывающему коду: для SIGINT/SIGTERM клиент
         * должен завершиться сразу, а не ждать остаток 10-секундного poll. */
        if (ready < 0 && errno == EINTR) return -1;
        if (ready == 0) { errno = ETIMEDOUT; return -1; }
        if (ready < 0) return -1;

        if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) {
            errno = ECONNRESET;
            return -1;
        }
        return net_recv_line(fd, buf, max) < 0 ? -1 : 0;
    }
}
