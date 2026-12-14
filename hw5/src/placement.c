/*  Размещение задания на одном узле или группе узлов; вытеснение. */
#include "sim.h"

/* ---------- Один узел ---------- */
int try_place_single(Task *task) {
    if (!power_ok(task->req_power)) return 0;

    for (int i = 0; i < MAX_NODES; i++) {
        Node *node = &center.nodes[i];
        if (node->status != NODE_OK) continue;
        if (node->max_cores - node->used_cores < task->req_cores) continue;
        if (node->max_ram   - node->user_ram   < task->req_ram)   continue;
        if (node->max_power - node->used_power < task->req_power) continue;

        alloc_clear(task);
        task->used_mask      = (1u << i);
        task->alloc_cores[i] = task->req_cores;
        task->alloc_mem[i]   = task->req_ram;
        task->alloc_power[i] = task->req_power;
        task->node_count     = 1;
        task->node_id        = i;
        alloc_take(task);
        return 1;
    }
    return 0;
}

/* ---------- Группа узлов (multi=1) ---------- */
int try_place_multi(Task *task) {
    int cand[MAX_NODES], nc = 0;
    int cores[MAX_NODES] = {0};
    int mem[MAX_NODES] = {0};
    int pw[MAX_NODES] = {0};
    int free_c = 0, free_m = 0, free_p = 0;

    for (int i = 0; i < MAX_NODES; i++) {
        Node *n = &center.nodes[i];
        if (n->status != NODE_OK || !n->multi) continue;
        cand[nc++] = i;
        free_c += n->max_cores - n->used_cores;
        free_m += n->max_ram - n->user_ram;
        free_p += n->max_power - n->used_power;
    }
    if (free_c < task->req_cores || free_m < task->req_ram ||
        free_p < task->req_power || !power_ok(task->req_power))
        return 0;

    /* Сначала выбираем узлы с наибольшим свободным числом ядер. */
    for (int a = 0; a < nc; a++) {
        for (int b = a + 1; b < nc; b++) {
            int free_a = center.nodes[cand[a]].max_cores - center.nodes[cand[a]].used_cores;
            int free_b = center.nodes[cand[b]].max_cores - center.nodes[cand[b]].used_cores;
            if (free_b > free_a) {
                int tmp = cand[a]; cand[a] = cand[b]; cand[b] = tmp;
            }
        }
    }

    int remaining = task->req_cores;
    for (int a = 0; a < nc && remaining > 0; a++) {
        int i = cand[a];
        int available = center.nodes[i].max_cores - center.nodes[i].used_cores;
        int take = available < remaining ? available : remaining;
        if (take > 0) {
            cores[i] = take;
            remaining -= take;
        }
    }
    if (remaining > 0) return 0;

    /* RAM и мощность распределяются независимо по всем подходящим узлам.
     * Это не теряет ёмкость узла, у которого закончились ядра, но есть RAM/Вт. */
    remaining = task->req_ram;
    for (int a = 0; a < nc && remaining > 0; a++) {
        int i = cand[a];
        int available = center.nodes[i].max_ram - center.nodes[i].user_ram;
        int take = available < remaining ? available : remaining;
        if (take > 0) {
            mem[i] = take;
            remaining -= take;
        }
    }
    if (remaining > 0) return 0;

    remaining = task->req_power;
    for (int a = 0; a < nc && remaining > 0; a++) {
        int i = cand[a];
        int available = center.nodes[i].max_power - center.nodes[i].used_power;
        int take = available < remaining ? available : remaining;
        if (take > 0) {
            pw[i] = take;
            remaining -= take;
        }
    }
    if (remaining > 0) return 0;

    alloc_clear(task);
    for (int a = 0; a < nc; a++) {
        int i = cand[a];
        if (cores[i] == 0 && mem[i] == 0 && pw[i] == 0) continue;
        task->used_mask |= (1u << i);
        task->alloc_cores[i] = cores[i];
        task->alloc_mem[i] = mem[i];
        task->alloc_power[i] = pw[i];
        task->node_count++;
    }
    task->node_id = -1;
    alloc_take(task);
    return 1;
}

/* Распределение попытки размещения по флагу multi. */
int try_place_task(Task *task) {
    return task->multi ? try_place_multi(task) : try_place_single(task);
}

/* Попытка вытеснения. */
int try_preempt(Task *task, int t) {
    /* task->preempt означает, что само задание можно вытеснить.
     * Для нового задания это свойство не требуется: фильтруются только жертвы. */
    if (!allow_preempt) return 0;

    int victims[MAX_TASKS], nv = 0;
    for (int i = 0; i < MAX_TASKS; i++) {
        Task *r = &tasks[i];
        if (r->status != RUNNING) continue;
        if (!r->preempt) continue;
        if (r->priority <= task->priority) continue;
        victims[nv++] = i;
    }
    if (nv == 0) return 0;

    for (int a = 0; a < nv; a++)
        for (int b = a + 1; b < nv; b++)
            if (tasks[victims[b]].priority > tasks[victims[a]].priority) {
                int tmp = victims[a]; victims[a] = victims[b]; victims[b] = tmp;
            }

    int taken = 0;
    for (int a = 0; a < nv; a++) {
        Task *w = &tasks[victims[a]];
        alloc_give(w);
        taken++;

        if (try_place_task(task)) {
            for (int v = 0; v < taken; v++) {
                Task *x = &tasks[victims[v]];
                x->status = PREEMPTED;
                x->preempt_count++;
                stat_preempt++;

                if (!x->checkpoint) {
                    x->time_remaining = x->duration;
                    x->restart_count++;
                    stat_restart++;
                    outf("[t=%3d] ВЫТЕСНЕНИЕ: %s вытеснено %s "
                         "(без контрольной точки -> перезапуск)\n",
                         t, x->name, task->name);
                } else {
                    outf("[t=%3d] ВЫТЕСНЕНИЕ: %s вытеснено %s (остаток %d)\n",
                         t, x->name, task->name, x->time_remaining);
                }
                alloc_clear(x);
            }
            return 1;
        }
    }

    for (int v = 0; v < taken; v++) alloc_take(&tasks[victims[v]]);
    return 0;
}
