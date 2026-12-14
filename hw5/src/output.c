/*  Вывод, дублирование в лог, задержка, обработчик сигналов. */
#include "sim.h"
#include <stdio.h>
#include <stdarg.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <errno.h>
#include <signal.h>

/* Записывает весь буфер, учитывая частичную запись и EINTR. */
static void write_all_fd(int fd, const char *data, size_t len) {
    size_t off = 0;
    while (fd >= 0 && off < len) {
        ssize_t n = write(fd, data + off, len - off);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        off += (size_t)n;
    }
}

/* Вывод строки с дублированием в журнал. */
void out(const char *s) {
    if (!s) return;
    size_t n = strlen(s);
    write_all_fd(STDOUT_FILENO, s, n);
    if (log_fd >= 0) write_all_fd(log_fd, s, n);
}

/* Вывод форматированной строки. При переполнении буфер безопасно обрезается. */
void outf(const char *fmt, ...) {
    char buff[4096];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buff, sizeof buff, fmt, ap);
    va_end(ap);
    if (n < 0) return;
    size_t len = (size_t)n < sizeof buff ? (size_t)n : sizeof buff - 1;
    write_all_fd(STDOUT_FILENO, buff, len);
    if (log_fd >= 0) write_all_fd(log_fd, buff, len);
}

/* Задержка между тиками; корректно досыпает после постороннего EINTR,
 * но прекращает ожидание при SIGINT/SIGTERM. */
void delay_ms(int ms) {
    if (ms <= 0) return;
    struct timespec req = { ms / 1000, (long)(ms % 1000) * 1000000L };
    while (nanosleep(&req, &req) < 0) {
        if (errno != EINTR || stop_flag) break;
    }
}

/* Обработчик сигналов прерывания. */
void on_signal(int s) {
    (void)s;
    /* Сигнал может прийти до выделения SharedState или в коротком окне
     * после его освобождения при завершении. Не разыменовываем shm == NULL. */
    if (shm != NULL) stop_flag = 1;
}

/* Запрещает повторный вход обработчика сигнала во время освобождения shm. */
void ignore_termination_signals(void) {
    struct sigaction sa = {0};
    sa.sa_handler = SIG_IGN;
    sigemptyset(&sa.sa_mask);
    (void)sigaction(SIGINT, &sa, NULL);
    (void)sigaction(SIGTERM, &sa, NULL);
}
