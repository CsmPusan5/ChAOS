#ifndef CHAOS_NET_H
#define CHAOS_NET_H

#include <stddef.h>

/* Клиентский сокет UDP, логически привязанный к host:port. */
int net_connect(const char *host, int port);

/* Серверный UDP-сокет. Адресам UDP-клиентов соответствуют локальные
 * SOCK_DGRAM socketpair-сессии адаптера. */
int net_listen(int port, int backlog);
int net_listen_host(const char *host, int port, int backlog);
int net_accept(int listen_fd);

/* Закрывает UDP-сервер и останавливает внутренний поток-маршрутизатор. */
void net_server_close(int listen_fd);

/* Каждое сообщение (включая внутренний адаптер сервера) — одна датаграмма. */
int net_send_line(int fd, const char *fmt, ...);
int net_recv_line(int fd, char *buf, size_t max);

/* Неблокирующее чтение одной датаграммы.
 * Возвращает 1 при сообщении, 0 если данных пока нет, -1 при ошибке. */
int net_recv_line_nonblock(int fd, char *buf, size_t max, size_t *used);

/* Чтение сообщения с общим предельным временем ожидания (мс).
 * Возвращает 0 при успехе и -1 при тайм-ауте/ошибке. */
int net_recv_line_timeout(int fd, char *buf, size_t max, int timeout_ms);

#endif
