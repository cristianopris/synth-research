/*
 * agent_sm_test.c — deterministic simulation of the agent protocol (IMPLEMENTATION-SPEC-2.md section 7.8).
 *
 * Three cells, each with a model of the PostgreSQL parts the protocol depends on (WAL as a list of record ids,
 * streaming replication with a small lag, synchronous commit that waits for every member of the synchronous set
 * in force, promotion, pg_rewind, pg_basebackup, group_state as marker records in the WAL), an agent that runs the
 * real Sm from agent_sm.c on a 10 ms loop with 25 ms heartbeats, and a network with delays, spikes, drops and
 * partitions. Faults: process crashes (the peers see the connections close), pauses (docker pause: everything in the
 * cell freezes, time goes on, incoming messages queue, connections stay open), loss of storage (a cell that keeps
 * running for a few hundred ms with its data directory gone, saying "dying", and is then killed and re-bootstrapped),
 * partitions.
 *
 * Invariants checked at every millisecond (see check_invariants):
 *   INV1 never two primaries with the same epoch
 *   INV2 a cell whose serving flag is effective has applied every acknowledged write
 *   INV3 a cell that has resumed from a pause or restarted does not serve before 2L
 *   INV4 a promotion happens only with a vote of the other standby (a majority of the group)
 *   INV5 at most one cell has an effective writes flag
 *   INV6 (end of run) no acknowledged write is missing from the final primary
 *   INV7 a cell whose data directory is gone neither serves nor accepts writes a few ticks later
 *   INV8 (single-fault mode) after a primary's crash, pause or loss of storage a new primary acknowledges writes again
 *        within 2 s of the fault (the goal is 1 s; the margin is the simulated network's delay spikes)
 * plus a liveness check after the faults have stopped (one primary writing, standbys serving, writes acknowledged).
 *
 * The serving flag the agent publishes is modelled as effective for FLAG_TTL ms after the agent loop last wrote it:
 * the serving worker must not trust a flag that an agent (frozen, stalled) did not renew.
 *
 * Usage: agent_sm_test [-n seeds] [-o seed offset] [-s seed] [-v] [-m single|chaos|both] [-d seconds]
 */
#include "agent_sm.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define LL 150
#define SLACK 30
#define VOTE_MS (8 * LL)
#define SYNC_LAG 60        /* records: a standby joins the synchronous set within this much of the primary's log */
#define MAXREC 600000
#define MAXMSG 8192
#define MAXACK 600000
#define MAXPEND 1024
#define FLAG_TTL 60        /* the serving worker trusts a flag for 60 ms after the agent last wrote it */
#define NC 3

enum { M_RUN = 0, M_DOWN, M_BOOT_WAIT, M_BOOTING, M_REJOIN_WAIT, M_REJOINING };
enum { ACT_FOLLOW = 1, ACT_DETACH, ACT_GS, ACT_MASK, ACT_UPSTREAM_NONE };

typedef struct Msg {
    int64_t at;
    int from, to;
    SmHb hb;
    bool live;
    bool linklost;            /* not a heartbeat: the connection from `from` to `to` was closed by `from`'s death */
} Msg;

typedef struct Pending {
    uint32_t id;
    int lsn;
} Pending;

typedef struct Act {
    int64_t at;
    int kind;
    int arg;
    uint32_t e;
} Act;

typedef struct Cell {
    int idx;
    int mode;
    int64_t mode_until;
    int boot_src;
    bool wipe_pending;
    bool wiped;               /* the data directory is gone but the processes still run (until wiped_kill_at) */
    bool wipe_counted;        /* disk_lost_pending already counts this loss */
    int64_t wiped_at, wiped_kill_at;
    int64_t frozen_until;
    int64_t resumed_at; /* last agent start or resume from a pause (INV3) */
    int64_t was_primary_at;
    /* PostgreSQL model */
    uint32_t *log;
    int len, recv_len, apply_len, len_prev;
    int markers[256];
    int nmark;
    bool pg_primary;
    int upstream;
    bool conn, caught;
    int64_t conn_retry_at;
    uint8_t pg_mask, agent_mask;
    Act acts[32];
    int nacts;
    bool promoting;
    int64_t promote_at;
    uint32_t promote_epoch;
    Pending pend[MAXPEND];
    int npend;
    /* agent */
    bool agent;
    Sm sm;
    int64_t next_tick, next_hb, last_run;
    uint8_t fl_serving, fl_writes;
    int64_t fl_ts;
    int verified;
    int64_t sm_started;
    uint32_t seen_vote_epoch;
    int seen_vote_for;
    uint32_t disk_vote; /* persisted vote epoch; lost with the disk */
    uint32_t disk_promote;
    int64_t rejoin_wait_start;
} Cell;

typedef struct World {
    uint64_t rng;
    int64_t t;
    Cell c[NC];
    Msg msgs[MAXMSG];
    int nmsg;
    int64_t part[NC][NC];
    uint32_t next_id;
    struct {
        uint32_t id;
        int pos;
        int64_t at;
    } *acked;
    int nacked;
    int epoch_owner[256]; /* cell that promoted to epoch e, -1 */
    int vote_given[256];  /* candidate that got a vote in epoch e (from any voter), -1 */
    int vote_by[256];
    int64_t vote_until[256];
    bool verbose, chaos;
    char ring[256][200];
    int ringn;
    int64_t last_ack_t;
    int64_t failover_from;    /* time of the last fault that took a primary away (crash / loss of storage), 0 = none pending */
    int64_t worst_failover;   /* longest time from such a fault to the next acknowledged write */
    long nfailovers;
    int64_t worst_gap;
    int64_t fault_end; /* end of the last injected fault, for gap statistics */
    int64_t last_disk_loss;
    int disk_lost_pending; /* a wiped cell that has not been bootstrapped yet */
    long npromotions, nacks, nvotes, nrejoins, nfollows;
    char fail[300];
} World;

static World *W;

static uint64_t
rnd(void)
{
    uint64_t x = W->rng;

    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    W->rng = x;
    return x * 0x2545F4914F6CDD1DULL;
}

static int64_t
rr(int64_t lo, int64_t hi)
{
    return lo + (int64_t)(rnd() % (uint64_t)(hi - lo + 1));
}

static bool
chance(int per_mille)
{
    return (int)(rnd() % 1000) < per_mille;
}

static void
tlog(int cell, const char *fmt, ...)
{
    char buf[190];
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    snprintf(W->ring[W->ringn % 256], 200, "%7lld c%d %s", (long long)W->t, cell, buf);
    W->ringn++;
    if (W->verbose)
        printf("%s\n", W->ring[(W->ringn - 1) % 256]);
}

static void
fail(const char *fmt, ...)
{
    va_list ap;

    if (W->fail[0])
        return;
    va_start(ap, fmt);
    vsnprintf(W->fail, sizeof(W->fail), fmt, ap);
    va_end(ap);
    tlog(-1, "VIOLATION: %s", W->fail);
}

static void
sm_logcb(void *ctx, const char *msg)
{
    tlog((int)(intptr_t)ctx, "sm: %s", msg);
}

static uint32_t
marker_id(uint32_t epoch, int primary)
{
    return 0x80000000u | (epoch << 4) | (uint32_t)primary;
}

/* ---------------------------------------------------------------------------------------------- */

static void
log_append(Cell *c, uint32_t id)
{
    if (c->len >= MAXREC - 1)
    {
        fail("log capacity");
        return;
    }
    c->log[c->len] = id;
    if ((id & 0x80000000u) && c->nmark < 256)
        c->markers[c->nmark++] = c->len;
    c->len++;
}

static void
log_truncate(Cell *c, int n)
{
    while (c->nmark > 0 && c->markers[c->nmark - 1] >= n)
        c->nmark--;
    c->len = n;
    if (c->recv_len > n)
        c->recv_len = n;
    if (c->apply_len > n)
        c->apply_len = n;
    c->verified = 0;
}

static void
group_state(Cell *c, uint32_t *epoch, int *primary)
{
    int lim = c->pg_primary ? c->len : c->apply_len;

    *epoch = 0;
    *primary = -1;
    for (int i = c->nmark - 1; i >= 0; i--)
        if (c->markers[i] < lim)
        {
            uint32_t id = c->log[c->markers[i]];

            *epoch = (id & 0x7fffffffu) >> 4;
            *primary = (int)(id & 15);
            return;
        }
}

static bool
partitioned(int a, int b)
{
    return W->part[a][b] > W->t;
}

static bool
cell_running(const Cell *c)
{
    return c->mode == M_RUN && c->frozen_until <= W->t;
}

static bool
is_prefix(const Cell *a, int alen, const Cell *b)
{
    if (alen > b->len)
        return false;
    return memcmp(a->log, b->log, (size_t)alen * sizeof(uint32_t)) == 0;
}

static int
common_prefix(const Cell *a, const Cell *b)
{
    int n = a->len < b->len ? a->len : b->len;
    int i = 0;

    while (i < n && a->log[i] == b->log[i])
        i++;
    return i;
}

/* ---------------------------------------------------------------------------------------------- */
/* effective flags */

static bool
serving_eff(const Cell *c)
{
    return c->mode == M_RUN && c->agent && c->frozen_until <= W->t && c->fl_serving && W->t - c->fl_ts <= FLAG_TTL;
}

static bool
writes_eff(const Cell *c)
{
    return c->mode == M_RUN && c->agent && c->frozen_until <= W->t && c->fl_writes && W->t - c->fl_ts <= FLAG_TTL;
}

/* ---------------------------------------------------------------------------------------------- */
/* process lifecycle */

static void
agent_start(Cell *c)
{
    SmParams p;

    memset(&p, 0, sizeof(p));
    p.self = c->idx;
    p.L = LL;
    p.slack = SLACK;
    p.vote_ms = VOTE_MS;
    p.sync_lag = SYNC_LAG;
    p.log = sm_logcb;
    p.log_ctx = (void *)(intptr_t)c->idx;
    sm_init(&c->sm, &p, W->t, rnd() | 1);
    c->agent = true;
    c->wiped = false;
    c->next_tick = W->t;
    c->next_hb = W->t + 10;
    c->last_run = W->t;
    c->fl_serving = c->fl_writes = 0;
    c->fl_ts = 0;
    c->resumed_at = W->t;
    c->sm_started = W->t;
    c->seen_vote_epoch = 0;
    c->seen_vote_for = -1;
    tlog(c->idx, "agent started (pg %s)", c->pg_primary ? "primary" : "standby");
}

static bool partitioned(int a, int b);

/* the connections of a dying process close: the peers' agents see EOF a moment later (not through a partition) */
static void
links_close(const Cell *c)
{
    for (int j = 0; j < NC; j++)
    {
        Msg *m;
        int64_t at = W->t + rr(1, 15);

        if (j == c->idx || partitioned(c->idx, j) || W->nmsg >= MAXMSG)
            continue;
        /* TCP is ordered: the peer sees the end of the stream only after everything the dying process had sent */
        for (int k = 0; k < W->nmsg; k++)
            if (W->msgs[k].from == c->idx && W->msgs[k].to == j && W->msgs[k].at >= at)
                at = W->msgs[k].at + 1;
        m = &W->msgs[W->nmsg++];
        memset(m, 0, sizeof(*m));
        m->live = true;
        m->linklost = true;
        m->from = c->idx;
        m->to = j;
        m->at = at;
    }
}

static void
cell_crash(Cell *c, int64_t down_ms, bool wipe)
{
    tlog(c->idx, "CRASH for %lld ms%s", (long long)down_ms, wipe ? " with loss of storage" : "");
    links_close(c);
    c->wiped = false;
    c->mode = M_DOWN;
    c->mode_until = W->t + down_ms;
    c->agent = false;
    c->npend = 0;
    c->nacts = 0;
    c->promoting = false;
    c->conn = false;
    c->caught = false;
    c->frozen_until = 0;
    c->wipe_pending = wipe;
    if (wipe)
    {
        if (!c->wipe_counted)
            W->disk_lost_pending++;
        c->wipe_counted = false;
        W->last_disk_loss = W->t;
    }
}

static Cell *
find_primary(int exclude)
{
    Cell *best = NULL;
    uint32_t be = 0;

    for (int i = 0; i < NC; i++)
    {
        Cell *c = &W->c[i];
        uint32_t e;
        int pr;

        if (i == exclude || c->mode != M_RUN || !c->pg_primary || c->frozen_until > W->t)
            continue;
        group_state(c, &e, &pr);
        if (!best || e > be)
        {
            best = c;
            be = e;
        }
    }
    return best;
}

static void
cell_restart(Cell *c)
{
    if (c->wipe_pending)
    {
        c->len = c->recv_len = c->apply_len = c->len_prev = 0;
        c->nmark = 0;
        c->disk_vote = 0;
        c->disk_promote = 0;
        c->pg_primary = false;
        c->upstream = -1;
        c->pg_mask = c->agent_mask = 0;
        c->verified = 0;
        c->mode = M_BOOT_WAIT;
        c->mode_until = W->t + 1000;
        tlog(c->idx, "restart with empty storage: waiting for a primary to copy");
        return;
    }
    c->mode = M_RUN;
    c->conn = false;
    c->caught = false;
    c->conn_retry_at = W->t + rr(200, 700);
    c->pg_mask = c->agent_mask; /* the persisted configuration */
    agent_start(c);
}

static void
cell_rejoin_begin(Cell *c, int src)
{
    tlog(c->idx, "REJOIN requested from %d: stopping postgres", src);
    links_close(c);
    W->nrejoins++;
    c->mode = M_REJOIN_WAIT;
    c->rejoin_wait_start = W->t;
    c->mode_until = W->t + rr(1200, 2500);
    c->boot_src = src;
    c->agent = false;
    c->npend = 0;
    c->nacts = 0;
    c->promoting = false;
    c->conn = false;
    c->caught = false;
}

static void
lifecycle_step(Cell *c)
{
    if (c->mode == M_DOWN && W->t >= c->mode_until)
        cell_restart(c);
    else if (c->mode == M_BOOT_WAIT && W->t >= c->mode_until)
    {
        Cell *p = find_primary(c->idx);

        if (!p)
            c->mode_until = W->t + 1000;
        else
        {
            c->mode = M_BOOTING;
            c->boot_src = p->idx;
            c->mode_until = W->t + rr(1200, 2000);
            tlog(c->idx, "pg_basebackup from %d started", p->idx);
        }
    }
    else if (c->mode == M_BOOTING && W->t >= c->mode_until)
    {
        Cell *p = &W->c[c->boot_src];

        if (p->mode != M_RUN || !p->pg_primary)
        {
            c->mode = M_BOOT_WAIT;
            c->mode_until = W->t + 1000;
            return;
        }
        memcpy(c->log, p->log, (size_t)p->len * sizeof(uint32_t));
        c->len = c->recv_len = c->apply_len = p->len;
        c->nmark = p->nmark;
        memcpy(c->markers, p->markers, sizeof(int) * (size_t)p->nmark);
        c->pg_primary = false;
        c->upstream = p->idx;
        c->pg_mask = c->agent_mask = 0;
        c->wipe_pending = false;
        W->disk_lost_pending--;
        c->mode = M_RUN;
        c->conn = false;
        c->caught = false;
        c->conn_retry_at = W->t + 100;
        tlog(c->idx, "base backup done (%d records) from %d", c->len, p->idx);
        agent_start(c);
    }
    else if (c->mode == M_REJOIN_WAIT && W->t >= c->mode_until)
    {
        Cell *p = c->boot_src >= 0 && c->boot_src < NC ? &W->c[c->boot_src] : NULL;

        if (!p || p->mode != M_RUN || !p->pg_primary || p->frozen_until > W->t)
        {
            p = find_primary(c->idx);
            if (!p)
            {
                /* the supervisor gives up after 30 s and starts postgres again as it was */
                if (W->t - c->rejoin_wait_start >= 30000)
                {
                    tlog(c->idx, "no primary for 30 s: postgres started again as it was");
                    c->mode = M_RUN;
                    c->conn = false;
                    c->caught = false;
                    c->conn_retry_at = W->t + rr(200, 700);
                    agent_start(c);
                    return;
                }
                c->mode_until = W->t + 1000;
                return;
            }
        }
        if (chance(100))
        {
            tlog(c->idx, "pg_rewind failed: wipe and base backup");
            c->wipe_pending = true;
            c->len = c->recv_len = c->apply_len = 0;
            c->nmark = 0;
            c->mode = M_BOOT_WAIT;
            c->mode_until = W->t + 500;
            W->disk_lost_pending++;
            c->pg_primary = false;
            return;
        }
        {
            int cp = common_prefix(c, p);

            tlog(c->idx, "pg_rewind from %d: kept %d of %d records", p->idx, cp, c->len);
            log_truncate(c, cp);
            c->recv_len = c->apply_len = c->len;
        }
        c->pg_primary = false;
        c->upstream = p->idx;
        c->pg_mask = c->agent_mask = 0;
        c->mode = M_RUN;
        c->conn = false;
        c->caught = false;
        c->conn_retry_at = W->t + 100;
        agent_start(c);
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* PostgreSQL model */

static bool
streaming_to(const Cell *s, const Cell *p)
{
    return s->conn && s->upstream == p->idx && s->mode == M_RUN;
}

static void
pg_step(Cell *c)
{
    if (c->mode != M_RUN || c->frozen_until > W->t)
        return;

    /* delayed actions of the agent (file writes taking effect, follow, detach, group_state update) */
    for (int i = 0; i < c->nacts;)
    {
        Act a = c->acts[i];

        if (a.at > W->t)
        {
            i++;
            continue;
        }
        c->acts[i] = c->acts[--c->nacts];
        switch (a.kind)
        {
            case ACT_MASK:
                c->pg_mask = c->agent_mask; /* a reload reads the file as it is now */
                tlog(c->idx, "postgres: synchronous set now 0x%x", c->pg_mask);
                break;
            case ACT_FOLLOW:
                if (!c->pg_primary && c->upstream != a.arg)
                {
                    c->upstream = a.arg;
                    c->conn = false;
                    c->caught = false;
                    c->conn_retry_at = W->t + rr(1, 100);
                }
                break;
            case ACT_DETACH:
                if (!c->pg_primary)
                {
                    c->upstream = -1;
                    c->conn = false;
                    c->caught = false;
                }
                break;
            case ACT_GS:
                if (c->pg_primary)
                    log_append(c, marker_id(a.e, c->idx)), c->len_prev = c->len_prev;
                break;
        }
    }

    if (c->promoting && W->t >= c->promote_at)
    {
        c->promoting = false;
        if (!c->pg_primary)
        {
            c->pg_primary = true;
            c->upstream = -1;
            c->conn = false;
            c->caught = false;
            c->apply_len = c->recv_len;
            c->len = c->recv_len;
            c->was_primary_at = W->t;
            W->npromotions++;
            tlog(c->idx, "PG promoted (epoch %u), log %d", c->promote_epoch, c->len);
            if (c->promote_epoch < 256)
            {
                if (W->epoch_owner[c->promote_epoch] >= 0 && W->epoch_owner[c->promote_epoch] != c->idx)
                    fail("INV1: epoch %u promoted by both cell %d and cell %d", c->promote_epoch, W->epoch_owner[c->promote_epoch], c->idx);
                W->epoch_owner[c->promote_epoch] = c->idx;
            }
        }
    }

    if (!c->pg_primary)
    {
        Cell *u = c->upstream >= 0 ? &W->c[c->upstream] : NULL;
        bool reach = u && u->mode == M_RUN && u->pg_primary && !partitioned(c->idx, u->idx);

        if (u && c->conn && (u->mode != M_RUN || !u->pg_primary))
        {
            c->conn = false;
            c->caught = false;
            c->conn_retry_at = W->t + rr(200, 700);
        }
        if (u && !c->conn && reach && W->t >= c->conn_retry_at && u->frozen_until <= W->t)
        {
            if (is_prefix(c, c->recv_len, u))
            {
                c->conn = true;
                c->caught = false;
            }
            else
                c->conn_retry_at = W->t + 1000; /* diverged: cannot stream until rewound */
        }
        if (c->conn && u && u->frozen_until <= W->t && !partitioned(c->idx, u->idx))
        {
            int target = u->len_prev;
            int n = target - c->recv_len;

            if (n > 0)
            {
                if (n > 50)
                    n = 50;
                memcpy(c->log + c->recv_len, u->log + c->recv_len, (size_t)n * sizeof(uint32_t));
                for (int k = c->recv_len; k < c->recv_len + n; k++)
                    if ((c->log[k] & 0x80000000u) && c->nmark < 256 && (c->nmark == 0 || c->markers[c->nmark - 1] < k))
                        c->markers[c->nmark++] = k;
                c->recv_len += n;
                c->len = c->recv_len;
            }
            if (c->recv_len >= target)
                c->caught = true;
        }
        c->apply_len = c->apply_len < c->recv_len ? (c->apply_len + 20 < c->recv_len ? c->apply_len + 20 : c->recv_len) : c->apply_len;
        c->len = c->recv_len;
    }
    else
    {
        c->apply_len = c->len;
        c->recv_len = c->len;
        /* new commits */
        if (writes_eff(c) && !c->wiped && c->npend < MAXPEND - 1 && chance(350) && c->len < MAXREC - 10)
        {
            uint32_t id = ++W->next_id;

            log_append(c, id);
            c->pend[c->npend].id = id;
            c->pend[c->npend].lsn = c->len;
            c->npend++;
        }
        /* acknowledge commits whose synchronous set has applied them */
        if (c->npend)
        {
            uint8_t m = c->pg_mask;
            int minapply = -1;
            bool ok = m != 0;

            for (int i = 0; i < NC && ok; i++)
            {
                if (!(m & (1u << i)))
                    continue;
                if (i == c->idx)
                {
                    ok = false;
                    break;
                }
                {
                    const Cell *s = &W->c[i];

                    if (!(streaming_to(s, c) && s->caught && s->frozen_until <= W->t && !partitioned(c->idx, i)))
                        ok = false;
                    else if (minapply < 0 || s->apply_len < minapply)
                        minapply = s->apply_len;
                }
            }
            if (ok)
            {
                int k = 0;

                for (int i = 0; i < c->npend; i++)
                {
                    if (c->pend[i].lsn <= minapply)
                    {
                        if (W->nacked < MAXACK)
                        {
                            W->acked[W->nacked].id = c->pend[i].id;
                            W->acked[W->nacked].pos = c->pend[i].lsn - 1;
                            W->acked[W->nacked].at = W->t;
                            W->nacked++;
                        }
                        W->nacks++;
                        W->last_ack_t = W->t;
                    }
                    else
                        c->pend[k++] = c->pend[i];
                }
                c->npend = k;
            }
        }
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* agent shell */

static void
net_send(int from, int to, const SmHb *hb)
{
    Msg *m;

    if (partitioned(from, to) || chance(W->chaos ? 40 : 20))
        return;
    if (W->nmsg >= MAXMSG)
        return;
    m = &W->msgs[W->nmsg++];
    m->live = true;
    m->linklost = false;
    m->from = from;
    m->to = to;
    m->hb = *hb;
    m->at = W->t + (chance(W->chaos ? 40 : 20) ? rr(30, W->chaos ? 250 : 120) : rr(1, 10));
}

static void
sched(Cell *c, int kind, int arg, uint32_t e, int64_t delay)
{
    if (c->nacts >= 32)
        return;
    c->acts[c->nacts].at = W->t + delay;
    c->acts[c->nacts].kind = kind;
    c->acts[c->nacts].arg = arg;
    c->acts[c->nacts].e = e;
    c->nacts++;
}

static void
agent_write_mask(Cell *c, uint8_t m)
{
    c->agent_mask = m;
    tlog(c->idx, "agent writes sync set 0x%x", m);
    sched(c, ACT_MASK, m, 0, rr(2, 20));
}

static void
agent_tick(Cell *c)
{
    SmOwn o;
    SmOut out;
    uint32_t ge;
    int gp;

    memset(&o, 0, sizeof(o));
    o.now = W->t;
    o.pg_ok = true;
    o.in_recovery = !c->pg_primary;
    group_state(c, &ge, &gp);
    o.group_epoch = ge;
    o.group_primary = gp;
    o.flush_lsn = (uint64_t)(c->pg_primary ? c->len : c->recv_len);
    o.apply_lsn = (uint64_t)(c->pg_primary ? c->len : c->apply_len);
    o.write_lsn = (uint64_t)c->len;
    o.receiving = c->conn;
    o.upstream = c->upstream;
    o.applied_sync_mask = c->agent_mask;
    /* the serving memory is built about a second after a start (a standby joins the synchronous set only afterwards) */
    o.loaded = W->t - c->sm_started >= 1000;
    o.map_version = 1;
    o.wiped = c->wiped;
    o.persisted_vote = c->disk_vote;
    o.persisted_promote = c->disk_promote;
    if (c->pg_primary)
        for (int i = 0; i < NC; i++)
        {
            const Cell *s = &W->c[i];

            if (i != c->idx && streaming_to(s, c) && s->caught && !partitioned(c->idx, i))
                o.streaming_mask |= (uint8_t)(1u << i);
        }

    sm_tick(&c->sm, &o, &out);
    c->fl_serving = out.serving;
    c->fl_writes = out.writes;
    c->fl_ts = W->t;

    /* record votes (INV4, and no two live votes for different candidates of one epoch) */
    if (c->sm.vote_for >= 0 && c->sm.voted_epoch < 256 && (c->seen_vote_epoch != c->sm.voted_epoch || c->seen_vote_for != c->sm.vote_for))
    {
        uint32_t e = c->sm.voted_epoch;

        c->seen_vote_epoch = e;
        c->seen_vote_for = c->sm.vote_for;
        if (W->vote_given[e] >= 0 && W->vote_given[e] != c->sm.vote_for && W->vote_until[e] > W->t && W->vote_by[e] != c->idx)
            fail("vote conflict: epoch %u: live vote for %d (by %d) and now for %d (by %d)", e, W->vote_given[e], W->vote_by[e], c->sm.vote_for,
                 c->idx);
        W->nvotes++;
        W->vote_given[e] = c->sm.vote_for;
        W->vote_by[e] = c->idx;
        W->vote_until[e] = c->sm.vote_until;
    }

    if (out.persist_vote)
        c->disk_vote = out.vote_epoch;
    if (out.persist_promote)
        c->disk_promote = out.promote_stored;
    if (out.update_group_state)
        sched(c, ACT_GS, 0, out.gs_epoch, rr(1, 4));
    if (out.detach)
        sched(c, ACT_DETACH, 0, 0, rr(2, 15));
    if (out.follow)
    {
        W->nfollows++;
        sched(c, ACT_FOLLOW, out.follow_idx, 0, rr(2, 15));
    }
    if (out.promote)
    {
        /* INV4: a vote of the other standby for exactly this candidate and epoch exists */
        uint32_t e = out.promote_epoch;

        if (e >= 256 || W->vote_given[e] != c->idx || W->vote_by[e] == c->idx)
            fail("INV4: cell %d promotes to epoch %u without a vote of another member (vote %d by %d)", c->idx, e,
                 e < 256 ? W->vote_given[e] : -1, e < 256 ? W->vote_by[e] : -1);
        if (!c->sm.peer[W->vote_by[e] < 0 ? 0 : W->vote_by[e]].seen)
            fail("INV4: promoter %d never heard the voter", c->idx);
        agent_write_mask(c, out.promote_sync_mask);
        c->promoting = true;
        c->promote_at = W->t + rr(60, 300);
        c->promote_epoch = out.promote_epoch;
    }
    if (out.rejoin)
    {
        if (out.clear_vote)
            c->disk_vote = 0;
        cell_rejoin_begin(c, out.rejoin_idx);
        return;
    }
    if (c->pg_primary || out.promote)
    {
        if (!out.promote && out.want_sync_mask != c->agent_mask)
            agent_write_mask(c, out.want_sync_mask);
    }
}

static void
agent_step(Cell *c)
{
    if (!c->agent || c->mode != M_RUN || c->frozen_until > W->t)
        return;
    if (W->t >= c->next_tick)
    {
        c->next_tick = W->t + rr(8, 12);
        c->last_run = W->t;
        agent_tick(c);
        if (c->mode != M_RUN || !c->agent)
            return;
    }
    if (W->t >= c->next_hb)
    {
        c->next_hb = W->t + rr(22, 28);
        for (int j = 0; j < NC; j++)
            if (j != c->idx)
            {
                SmHb hb;

                sm_make_hb(&c->sm, j, W->t, &hb);
                net_send(c->idx, j, &hb);
            }
    }
}

static void
deliver(void)
{
    for (int i = 0; i < W->nmsg;)
    {
        Msg *m = &W->msgs[i];
        Cell *d = &W->c[m->to];

        if (m->at > W->t)
        {
            i++;
            continue;
        }
        if (d->mode == M_DOWN || d->mode == M_BOOT_WAIT || d->mode == M_BOOTING || d->mode == M_REJOIN_WAIT)
        {
            W->msgs[i] = W->msgs[--W->nmsg];
            continue;
        }
        if (d->frozen_until > W->t)
        {
            m->at = d->frozen_until;
            i++;
            continue;
        }
        if (d->agent)
        {
            if (m->linklost)
                sm_on_link_lost(&d->sm, m->from, W->t);
            else
                sm_on_hb(&d->sm, m->from, W->t, &m->hb);
        }
        W->msgs[i] = W->msgs[--W->nmsg];
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* invariants */

static void
check_invariants(void)
{
    int writers = 0;

    for (int i = 0; i < NC; i++)
    {
        Cell *c = &W->c[i];

        if (writes_eff(c))
            writers++;
        /* INV7 */
        if (c->wiped && c->mode == M_RUN && W->t - c->wiped_at > 25 && (serving_eff(c) || writes_eff(c)))
            fail("INV7: cell %d serves or writes %lld ms after its data directory was lost", i, (long long)(W->t - c->wiped_at));
        if (!serving_eff(c))
            continue;
        /* INV3 */
        if (W->t < c->resumed_at + 2 * LL)
            fail("INV3: cell %d serves %lld ms after resume/start (needs %d)", i, (long long)(W->t - c->resumed_at), 2 * LL);
        /* INV2 */
        {
            int lim = c->pg_primary ? c->len : c->apply_len;

            while (c->verified < W->nacked && W->acked[c->verified].at < W->t)
            {
                int pos = W->acked[c->verified].pos;

                if (!(pos < lim && c->log[pos] == W->acked[c->verified].id))
                {
                    fail("INV2: cell %d (%s) serves at %lld without acknowledged write #%d (id %u, pos %d, acked at %lld; applied %d)", i,
                         c->pg_primary ? "primary" : "standby", (long long)W->t, c->verified, W->acked[c->verified].id, pos,
                         (long long)W->acked[c->verified].at, lim);
                    return;
                }
                c->verified++;
            }
        }
    }
    if (writers > 1)
        fail("INV5: %d cells have an effective writes flag", writers);
}

/* ---------------------------------------------------------------------------------------------- */
/* faults */

static Cell *
pick_cell(bool prefer_primary)
{
    if (prefer_primary && chance(450))
    {
        Cell *p = find_primary(-1);

        if (p)
            return p;
    }
    return &W->c[rnd() % NC];
}

static bool
cell_healthy(const Cell *c)
{
    return c->mode == M_RUN && c->frozen_until <= W->t;
}

static void
inject_fault(int64_t *end_out)
{
    int kind = (int)(rnd() % 100);
    Cell *c = pick_cell(true);
    int64_t d = 0;

    if (!cell_healthy(c))
    {
        *end_out = W->t + 500;
        return;
    }
    if (kind < 30)
    {
        d = rr(800, 3000);
        if (c->pg_primary)
            W->failover_from = W->t;
        cell_crash(c, d, false);
    }
    else if (kind < 65)
    {
        static const int pd[] = {150, 400, 800, 2000, 5000, 10000};

        d = pd[rnd() % 6];
        tlog(c->idx, "PAUSE for %lld ms", (long long)d);
        c->frozen_until = W->t + d;
        if (d + 12 > LL) /* the agent detects a loop gap longer than L; shorter pauses leave every lease valid and conservative */
            c->resumed_at = W->t + d;
    }
    else if (kind < 80)
    {
        bool others_ok = true;

        /* a lost disk on top of another failure is a double failure (defined, not required): only inject it
         * when both other cells are running, not paused and not a superseded primary */
        for (int i = 0; i < NC; i++)
            if (i != c->idx && (!cell_healthy(&W->c[i]) || (W->c[i].pg_primary && find_primary(-1) != &W->c[i])))
                others_ok = false;
        if (W->disk_lost_pending > 0 || (W->chaos && (W->t - W->last_disk_loss < 25000 || !others_ok)))
        {
            *end_out = W->t + 500;
            return;
        }
        d = rr(800, 3000);
        if (chance(700))
        {
            /* the volume is emptied while the cell runs: its agent notices within a tick, says "dying" and stops
             * serving and writing; the supervisor kills postgres a little later and bootstraps the cell again */
            c->wiped = true;
            c->wiped_at = W->t;
            c->wiped_kill_at = W->t + rr(100, 500);
            W->disk_lost_pending++;
            c->wipe_counted = true;
            W->last_disk_loss = W->t;
            tlog(c->idx, "WIPE: data directory gone, processes still running");
            d += (c->wiped_kill_at - W->t);
            W->failover_from = c->pg_primary ? W->t : 0;
        }
        else
        {
            if (c->pg_primary)
                W->failover_from = W->t;
            cell_crash(c, d, true);
        }
        d += 4000;
    }
    else
    {
        /* isolate the cell from both others */
        d = rr(200, 5000);
        tlog(c->idx, "PARTITION from both others for %lld ms", (long long)d);
        for (int j = 0; j < NC; j++)
            if (j != c->idx)
                W->part[c->idx][j] = W->part[j][c->idx] = W->t + d;
    }
    *end_out = W->t + d;
}

static void
inject_link_fault(void)
{
    int a = (int)(rnd() % NC), b = (a + 1 + (int)(rnd() % 2)) % NC;
    int64_t d = rr(100, 2500);

    tlog(a, "LINK %d-%d down for %lld ms", a, b, (long long)d);
    W->part[a][b] = W->part[b][a] = W->t + d;
}

/* ---------------------------------------------------------------------------------------------- */

static void
world_init(uint64_t seed, bool chaos, bool verbose)
{
    memset(W, 0, sizeof(*W));
    W->rng = seed * 0x9E3779B97F4A7C15ULL + 12345;
    for (int i = 0; i < 10; i++)
        rnd();
    W->chaos = chaos;
    W->verbose = verbose;
    for (int i = 0; i < 256; i++)
        W->epoch_owner[i] = W->vote_given[i] = W->vote_by[i] = -1;
    W->acked = calloc(MAXACK, sizeof(*W->acked));
    for (int i = 0; i < NC; i++)
    {
        Cell *c = &W->c[i];

        c->idx = i;
        c->log = malloc(sizeof(uint32_t) * MAXREC);
        c->upstream = i == 0 ? -1 : 0;
        c->pg_primary = i == 0;
        log_append(c, marker_id(1, 0));
        c->recv_len = c->apply_len = c->len = c->len_prev = 1;
        c->conn = i != 0;
        c->caught = i != 0;
        c->mode = M_RUN;
    }
    W->epoch_owner[1] = 0;
    for (int i = 0; i < NC; i++)
        agent_start(&W->c[i]);
}

static void
world_free(void)
{
    for (int i = 0; i < NC; i++)
        free(W->c[i].log);
    free(W->acked);
}

static int
run_seed(uint64_t seed, bool chaos, bool verbose, int64_t duration_ms)
{
    int64_t next_fault = 4000, fault_end = 0, stop_faults;
    int64_t last_progress = 0;
    int rc = 0;

    world_init(seed, chaos, verbose);
    stop_faults = duration_ms - 50000;
    for (W->t = 0; W->t < duration_ms && !W->fail[0]; W->t++)
    {
        int64_t t = W->t;

        /* faults */
        if (t >= next_fault && t < stop_faults)
        {
            if (chaos)
            {
                int64_t e;

                if (chance(300))
                    inject_link_fault();
                else
                    inject_fault(&e);
                next_fault = t + rr(400, 3500);
            }
            else
            {
                inject_fault(&fault_end);
                next_fault = fault_end + rr(7000, 10000);
            }
        }
        for (int i = 0; i < NC; i++)
        {
            Cell *c = &W->c[i];

            if (c->frozen_until == t && c->frozen_until != 0)
            {
                tlog(i, "RESUME");
                c->frozen_until = 0;
            }
        }
        for (int i = 0; i < NC; i++)
            lifecycle_step(&W->c[i]);
        deliver();
        for (int i = 0; i < NC; i++)
            pg_step(&W->c[i]);
        for (int i = 0; i < NC; i++)
            agent_step(&W->c[i]);
        for (int i = 0; i < NC; i++)
            W->c[i].len_prev = W->c[i].len;
        check_invariants();

        /* the wiped cells that have run long enough are killed (the supervisor) */
        for (int i = 0; i < NC; i++)
        {
            Cell *c = &W->c[i];

            if (c->wiped && c->mode == M_RUN && t >= c->wiped_kill_at)
                cell_crash(c, rr(800, 3000), true);
        }
        /* failover statistic: from a primary's crash or loss of storage to the next acknowledged write */
        if (W->failover_from && W->last_ack_t > W->failover_from)
        {
            int64_t g = W->last_ack_t - W->failover_from;

            if (g > W->worst_failover)
                W->worst_failover = g;
            W->nfailovers++;
            W->failover_from = 0;
        }
        /* progress statistics: longest time without an acknowledged write outside the last fault window */
        if (W->last_ack_t > last_progress)
            last_progress = W->last_ack_t;
        if (t > 3000 && t - last_progress > W->worst_gap)
            W->worst_gap = t - last_progress;
    }

    /* final checks */
    if (!W->fail[0])
    {
        Cell *p = NULL;
        int np = 0, nserve = 0, nwriter = 0;
        long acked_before = W->nacks;

        for (int i = 0; i < NC; i++)
        {
            Cell *c = &W->c[i];

            if (c->mode != M_RUN || c->frozen_until > W->t)
                fail("liveness: cell %d not running at the end (mode %d)", i, c->mode);
            if (c->pg_primary)
            {
                np++;
                p = c;
            }
            if (serving_eff(c))
                nserve++;
            if (writes_eff(c))
                nwriter++;
        }
        if (!W->fail[0])
        {
            if (np != 1)
                fail("liveness: %d primaries at the end", np);
            else if (nwriter != 1)
                fail("liveness: %d writers at the end", nwriter);
            else if (nserve != 3)
                fail("liveness: %d of 3 cells serving at the end", nserve);
            else if (W->t - W->last_ack_t > 1000)
                fail("liveness: no acknowledged write for %lld ms at the end", (long long)(W->t - W->last_ack_t));
        }
        (void)acked_before;
        /* INV8 (single-fault mode): a new primary acknowledges writes again soon after a primary's crash or loss of storage */
        if (!W->fail[0] && !chaos && W->worst_failover > 1500)
            fail("INV8: %lld ms from a primary's crash or loss of storage to the next acknowledged write (limit 1500 in the model)",
                 (long long)W->worst_failover);
        /* INV6 */
        if (!W->fail[0] && p)
        {
            for (int k = 0; k < W->nacked; k++)
            {
                int pos = W->acked[k].pos;

                if (!(pos < p->len && p->log[pos] == W->acked[k].id))
                {
                    fail("INV6: acknowledged write #%d (id %u at %d, acked at %lld) missing from the final primary", k, W->acked[k].id, pos,
                         (long long)W->acked[k].at);
                    break;
                }
            }
        }
    }

    if (W->fail[0])
    {
        int n = W->ringn < 256 ? W->ringn : 256;

        printf("seed %llu (%s): FAIL %s\n", (unsigned long long)seed, chaos ? "chaos" : "single", W->fail);
        for (int i = 0; i < NC; i++)
        {
            Cell *c = &W->c[i];
            uint32_t ge;
            int gp;

            group_state(c, &ge, &gp);
            printf("  state c%d: mode %d pg_primary %d len %d recv %d apply %d upstream %d conn %d gs_epoch %u gs_primary %d | sm: known %u max_seen %u voted %u vote_for %d "
                   "cand %u exp_primary %d primary_idx %d last_primary_rx %lld stale_since %lld serving %d writes %d\n",
                   i, c->mode, c->pg_primary, c->len, c->recv_len, c->apply_len, c->upstream, c->conn, ge, gp, c->sm.known_epoch, c->sm.max_epoch_seen,
                   c->sm.voted_epoch, c->sm.vote_for, c->sm.cand_epoch, c->sm.exp_primary, c->sm.primary_idx, (long long)c->sm.last_primary_rx,
                   (long long)c->sm.stale_since, c->fl_serving, c->fl_writes);
        }
        if (!verbose)
            for (int i = 0; i < n; i++)
                printf("  %s\n", W->ring[(W->ringn - n + i) % 256]);
        rc = 1;
    }
    else if (verbose)
        printf("seed %llu ok: acks %ld promotions %ld votes %ld rejoins %ld follows %ld worst write gap %lld ms, worst failover %lld ms (%ld)\n",
               (unsigned long long)seed, W->nacks, W->npromotions, W->nvotes, W->nrejoins, W->nfollows, (long long)W->worst_gap,
               (long long)W->worst_failover, W->nfailovers);
    {
        static long tot_acks, tot_prom, tot_rej, tot_votes;
        static int64_t worst;

        tot_acks += W->nacks;
        tot_prom += W->npromotions;
        tot_rej += W->nrejoins;
        tot_votes += W->nvotes;
        if (W->worst_gap > worst)
            worst = W->worst_gap;
        if (getenv("SIM_STATS") && seed % 50 == 0)
            printf("  (cumulative: acks %ld promotions %ld votes %ld rejoins %ld worst write gap %lld ms)\n", tot_acks, tot_prom, tot_votes, tot_rej,
                   (long long)worst);
    }
    world_free();
    return rc;
}

int
main(int argc, char **argv)
{
    int nseeds = 250;
    long only = -1, offset = 0;
    bool verbose = false;
    const char *mode = "both";
    int64_t dur = 110000;
    int bad = 0;
    long tot_acks = 0, tot_prom = 0, tot_rej = 0;
    static World world;

    W = &world;
    for (int i = 1; i < argc; i++)
    {
        if (!strcmp(argv[i], "-n") && i + 1 < argc)
            nseeds = atoi(argv[++i]);
        else if (!strcmp(argv[i], "-s") && i + 1 < argc)
            only = atol(argv[++i]);
        else if (!strcmp(argv[i], "-o") && i + 1 < argc)
            offset = atol(argv[++i]);
        else if (!strcmp(argv[i], "-v"))
            verbose = true;
        else if (!strcmp(argv[i], "-m") && i + 1 < argc)
            mode = argv[++i];
        else if (!strcmp(argv[i], "-d") && i + 1 < argc)
            dur = (int64_t)atoi(argv[++i]) * 1000;
    }
    for (int pass = 0; pass < 2; pass++)
    {
        bool chaos = pass == 1;
        int ran = 0, failed = 0;

        if (!strcmp(mode, "single") && chaos)
            continue;
        if (!strcmp(mode, "chaos") && !chaos)
            continue;
        for (long s = only >= 0 ? only : 1; s <= (only >= 0 ? only : nseeds); s++)
        {
            int r = run_seed((uint64_t)(s + offset), chaos, verbose, dur);

            ran++;
            failed += r;
            tot_acks += W->nacks;
            tot_prom += W->npromotions;
            tot_rej += W->nrejoins;
            if (r && only < 0 && failed >= 3)
                break;
        }
        printf("%s: %d seeds, %d failed\n", chaos ? "chaos (overlapping faults)" : "single faults", ran, failed);
        bad += failed;
    }
    printf("totals: %ld acknowledged writes, %ld promotions, %ld rejoins; %s\n", tot_acks, tot_prom, tot_rej, bad ? "FAILED" : "all invariants held");
    return bad ? 1 : 0;
}
