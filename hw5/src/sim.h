#ifndef SIM_H
#define SIM_H

#include <semaphore.h>
#include <signal.h>

#define MAX_NODES 8
#define MAX_TASKS 20

/* ---------- Состояния заданий ---------- */
typedef enum {
    WAITING,
    RUNNING,
    PREEMPTED,
    FAILED,
    DONE
} TaskStatus;

/* ---------- Состояния узлов ---------- */
typedef enum {
    NODE_OK = 0,
    NODE_FAILED,
    /* Узел существует в конфигурации, но его клиент сейчас не подключён. */
    NODE_OFFLINE
} NodeStatus;

/* ---------- Стратегии планирования ---------- */
typedef enum {
    FCFS = 0,
    PRIO = 1,
    EDF  = 2,
    SJF  = 3
} Strategies;

/* ---------- Задание ---------- */
typedef struct {
    int  id;
    char name[16];
    int  req_cores;
    int  req_ram;
    int  req_power;
    int  duration;
    int  time_remaining;
    int  arrival_time;

    int  priority;
    int  deadline;

    int  multi;
    int  preempt;
    int  checkpoint;

    TaskStatus status;
    int  node_id;

    int  start_time;
    int  finish_time;

    int  preempt_count;
    int  restart_count;
    int  arrived;       /* подтверждено сервером поступление задания */

    int  node_count;
    unsigned int used_mask;
    int  alloc_cores[MAX_NODES];
    int  alloc_mem  [MAX_NODES];
    int  alloc_power[MAX_NODES];
} Task;

/* ---------- Узел ---------- */
typedef struct {
    int  id;
    int  max_cores;
    int  max_ram;
    int  max_power;

    int  used_cores;
    int  user_ram;
    int  used_power;

    int  multi;
    NodeStatus status;
    int  repair_left;
} Node;

/* ---------- Центр ---------- */
typedef struct {
    Node nodes[MAX_NODES];
    int  power_limit;
    int  cooling_limit;
    double pue;
} ComputingCenter;

typedef struct {
    Task tasks[MAX_TASKS];
    ComputingCenter center;

    int    time_limit;
    int    tick_delay_ms;
    Strategies strategy;
    int    verbose;
    double fail_prob;
    int    repair_time;
    int    allow_preempt;

    int    cur_time;
    volatile sig_atomic_t stop_flag;

    int    stat_done, stat_failed, stat_preempt, stat_restart, stat_node_fails;
    double stat_energy;
    long long stat_wait_sum, stat_turn_sum;

    int  sem_mode;
    char sem_prefix[32];
    char shm_name[64];

    /* Встроенные семафоры  */
    sem_t sem_mtx_emb;
    sem_t node_sem_emb[MAX_NODES];
    sem_t task_sem_emb[MAX_TASKS];
    sem_t sched_sem_emb;
    sem_t ack_sem_emb;
} SharedState;

extern SharedState *shm;
extern int log_fd;

#define tasks           (shm->tasks)
#define center          (shm->center)
#define time_limit      (shm->time_limit)
#define tick_delay_ms   (shm->tick_delay_ms)
#define strategy        (shm->strategy)
#define verbose         (shm->verbose)
#define fail_prob       (shm->fail_prob)
#define repair_time     (shm->repair_time)
#define allow_preempt   (shm->allow_preempt)
#define cur_time        (shm->cur_time)
#define stop_flag       (shm->stop_flag)
#define stat_done       (shm->stat_done)
#define stat_failed     (shm->stat_failed)
#define stat_preempt    (shm->stat_preempt)
#define stat_restart    (shm->stat_restart)
#define stat_node_fails (shm->stat_node_fails)
#define stat_energy     (shm->stat_energy)
#define stat_wait_sum   (shm->stat_wait_sum)
#define stat_turn_sum   (shm->stat_turn_sum)

extern sem_t *sem_mtx_p;
extern sem_t *node_sem_p[MAX_NODES];
extern sem_t *task_sem_p[MAX_TASKS];
extern sem_t *sched_sem_p;
extern sem_t *ack_sem_p;

#define sem_mtx         (sem_mtx_p)
#define node_sem        (node_sem_p)
#define task_sem        (task_sem_p)
#define sched_sem       (sched_sem_p)
#define ack_sem         (ack_sem_p)

typedef struct { int type; int index; } WorkerArg;
/* type: 1 = узел, 2 = задание, 3 = планировщик */

void *clock_thread (void *arg);
void *worker_thread(void *arg);

/* ---------- output.c ---------- */
void out(const char *s);
void outf(const char *fmt, ...);
void delay_ms(int ms);
void on_signal(int s);
void ignore_termination_signals(void);

/* ---------- resources.c ---------- */
int  total_power(void);
int  power_ok(int add);
void alloc_take(Task *task);
void alloc_give(Task *task);
void alloc_clear(Task *task);

/* ---------- placement.c ---------- */
int try_place_single(Task *task);
int try_place_multi(Task *task);
int try_place_task(Task *task);
int try_preempt(Task *task, int t);

/* ---------- events.c ---------- */
int  can_ever_fit(Task *task);
void status(int t);
int  all_done(void);
void fail_expired_tasks(int t);
void print_summary(void);
void node_work(Node *n, int t);
void task_work(Task *task, int t);
void scheduler_work(int t);

/* ---------- config.c ---------- */
Node create_node(int ID);
void set_center(void);
void create_tasks(void);
void init_simulation(void);

/* ---------- Глобалы (определены в main.c) ---------- */
extern int log_fd;
extern volatile sig_atomic_t client_stop;   /* стоп-флаг клиента/монитора */

/* ---------- sems.c ---------- */
Strategies   parse_strategy(const char *s);
const char *strategy_name(void);
const char *sem_mode_name(void);
int         sems_init(int mode);
void        sems_destroy(void);
int         sems_attach_named(const char *prefix);

/* ---------- engine.c ---------- */
int  wait_ack_or_stop(void);
void run_clock(void);
int worker_process(WorkerArg w);
void scheduler_work_with_arrival(int t);

/* ---------- main.c ---------- */
void usage(const char *prog);
void on_signal_client(int s);

/* ---------- подкоманды ---------- */
int cmd_legacy  (int argc, char **argv);
int cmd_cluster (int argc, char **argv);
int cmd_worker  (int argc, char **argv);
int cmd_stop    (int argc, char **argv);
int cmd_server  (int argc, char **argv);
int cmd_client  (int argc, char **argv);
int cmd_monitor (int argc, char **argv);

#endif
