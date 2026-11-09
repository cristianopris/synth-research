/*
 * agent.c — the agent background worker (IMPLEMENTATION-SPEC-2.md section 7, 6.4, 5.3, 5.4).
 *
 * One single-threaded event loop (WaitEventSet over: the latch, the listening socket on 7001, one outgoing and one
 * incoming connection per other cell). It
 *   - exchanges heartbeats with every other cell and feeds the pure state machine of agent_sm.c with them, with the
 *     facts read from PostgreSQL (SPI) and with the clock; it executes the state machine's actions: it writes
 *     cell.auto.conf (synchronous_standby_names, primary_conninfo) and sends SIGHUP to the postmaster, calls
 *     pg_promote, updates group_state, requests a rejoin from the supervisor ($PGDATA/REJOIN), persists votes;
 *   - publishes role, epoch, serving_allowed, writes_allowed, primary_name and the cluster map in cell_status;
 *   - delivers the outbox rows to the target groups' primaries and applies the deliveries it receives through a
 *     writer slot of kind 1 (section 6.4);
 *   - streams new posts (kind 13) and like counts (kind 12) from this group's primary to every cell of the other
 *     groups and pushes what it receives into the apply queue (section 7.6).
 *
 * Wire format between agents (TCP port 7001, one outgoing connection per peer, used only for sending; a peer's
 * messages arrive on the connection that peer opened to us). Every frame:
 *     u32 len        bytes after this field (= 1 + payload length), native (little endian) byte order
 *     u8  type
 *     payload
 * Types and payloads (str16 = u16 length + bytes; uuid = 16 bytes; EffectBatch as in spec 3.1):
 *   1 HELLO         str16 sender cell name                       first frame on every connection
 *   2 HEARTBEAT     u8 version(1), str16 name, u8 group, u64 incarnation, i64 send_ts, u32 epoch, u8 role,
 *                   u8 serving, u8 writes, u8 loaded, u64 flush_lsn, u64 apply_lsn, u8 sync_mask, u64 map_version,
 *                   u32 ack_epoch, i64 ack_ts, u8 grant, u32 grant_epoch, i64 grant_echo, u32 cand_epoch,
 *                   u8 vote_for+1, u32 vote_epoch, i64 vote_req_ts
 *   3 STREAM_REQ    u64 req_id, uuid p_watermark, u64 c_inst, u64 c_seq     receiver -> source group's primary
 *   4 P_BATCH       EffectBatch of kind 13 (foreign_post)                    primary -> receiver
 *   5 C_BATCH       u64 c_inst, u64 c_seq, EffectBatch of kind 12 (count)    primary -> receiver
 *   6 SYNC_DONE     u64 req_id                                               replay finished, live from here on
 *   7 OUTBOX        u64 seq, str16 kind, u32 len, payload                    sender primary -> target primary
 *   8 OUTBOX_ACK    u64 seq, u8 group                                        target primary -> sender primary
 */
#include "cell.h"
#include "agent_sm.h"

#include "access/xact.h"
#include "common/pg_prng.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "port.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/spin.h"
#include "storage/waiteventset.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/pg_lsn.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_classes.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <malloc.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#define MAX_CONNS (2 * CELL_MAX_CELLS + 8)
#define MAX_EV (MAX_CONNS + 4)
#define MAX_FRAME (24 * 1024 * 1024)
#define WBUF_MAX (24 * 1024 * 1024)
#define SHRINK_BYTES (256 * 1024)
#define TICK_MS 10
#define FACTS_MS 20
#define PG_UNIX_MS INT64CONST(946684800000)
#define PGPORT_CELL 5432

enum {
    AF_HELLO = 1, AF_HEARTBEAT = 2, AF_STREAM_REQ = 3, AF_P_BATCH = 4, AF_C_BATCH = 5, AF_SYNC_DONE = 6,
    AF_OUTBOX = 7, AF_OUTBOX_ACK = 8
};

typedef struct Conn {
    bool used;
    int fd;
    bool outgoing, connecting;
    int peer;                 /* index into cells[], -1 until the HELLO of an incoming connection */
    int pos;                  /* position in the wait event set */
    bool want_write;
    char *rbuf;
    uint32 rlen, rcap;
    char *wbuf;
    uint32 wlen, wcap, wpos;
} Conn;

typedef struct CellInfo {
    char name[CELL_NAME_LEN];
    int group;
    int midx;                 /* member index in our own group, -1 for other groups */
    bool self;
    struct sockaddr_in addr;
    bool addr_ok;
    int64 addr_at;
    int out, in;              /* indexes into conns, -1 none */
    int64 next_try;
    uint32 out_gen;
    /* latest heartbeat */
    bool seen;
    int64 last_rx;
    uint64 incarnation;
    uint32 epoch;
    uint8 role, serving, writes, loaded;
    uint64 map_version;
} CellInfo;

static CellInfo cells[CELL_MAX_CELLS];
static int ncells;
static int self_idx = -1;
static int grp_cell[SM_N];    /* member index -> index into cells[] */
static int ngrp;
static Conn conns[MAX_CONNS];
static WaitEventSet *wes;
static bool wes_dirty = true;
static int lfd = -1;
static MemoryContext agent_ctx, tmp_ctx;
static Sm sm;
static SmOwn own;
static SmOut last_out;
static bool have_tick;
static char state_dir[MAXPGPATH];
static uint8 conf_mask;           /* synchronous set written in cell.auto.conf */
static char conf_up[CELL_NAME_LEN]; /* upstream host written in cell.auto.conf ("" = none) */
static int64 facts_at, force_facts_at;
static int wal_receiver_pid;
static bool gs_exists;
static char map_tail[CELL_MAP_BYTES + 1024];
static bool map_have;
static int64 hb_at, conn_at, map_at, tick_at;
static bool trace_on;

#define LISTEN_TAG ((void *) 1)

static int group_primary(int g, int64 now);
static void streams_conn_lost(int peer);

/* ------------------------------------------------------------------------------------------------ */
/* logging, small helpers                                                                            */
/* ------------------------------------------------------------------------------------------------ */

static void
sm_log_cb(void *ctx, const char *msg)
{
    ereport(LOG, (errmsg("agent: %s", msg)));
}

static int
member_of_name(const char *name, size_t n)
{
    for (int i = 0; i < ngrp; i++)
        if (strlen(cells[grp_cell[i]].name) == n && strncmp(cells[grp_cell[i]].name, name, n) == 0)
            return i;
    return -1;
}

static int
cell_of_name(const char *name, size_t n)
{
    for (int i = 0; i < ncells; i++)
        if (strlen(cells[i].name) == n && strncmp(cells[i].name, name, n) == 0)
            return i;
    return -1;
}

static void
parse_cells(void)
{
    char *copy = pstrdup(cell_all), *save = NULL;
    char *mcopy = pstrdup(cell_members), *msave = NULL;
    int nmem = 0;

    for (char *tok = strtok_r(copy, ",", &save); tok && ncells < CELL_MAX_CELLS; tok = strtok_r(NULL, ",", &save))
    {
        char *colon = strchr(tok, ':');

        if (!colon)
            continue;
        *colon = 0;
        memset(&cells[ncells], 0, sizeof(CellInfo));
        snprintf(cells[ncells].name, CELL_NAME_LEN, "%s", tok);
        cells[ncells].group = atoi(colon + 1);
        cells[ncells].midx = -1;
        cells[ncells].out = cells[ncells].in = -1;
        ncells++;
    }
    for (char *tok = strtok_r(mcopy, ",", &msave); tok && nmem < SM_N; tok = strtok_r(NULL, ",", &msave))
    {
        int ci = cell_of_name(tok, strlen(tok));

        if (ci < 0)
        {
            /* a member missing from cell.all: add it to the table */
            if (ncells >= CELL_MAX_CELLS)
                break;
            memset(&cells[ncells], 0, sizeof(CellInfo));
            snprintf(cells[ncells].name, CELL_NAME_LEN, "%s", tok);
            cells[ncells].group = cell_group;
            cells[ncells].out = cells[ncells].in = -1;
            ci = ncells++;
        }
        cells[ci].midx = nmem;
        grp_cell[nmem++] = ci;
    }
    ngrp = nmem;
    self_idx = cell_of_name(cell_name, strlen(cell_name));
    if (self_idx < 0 || cells[self_idx].midx < 0)
        ereport(FATAL, (errmsg("agent: cell %s is not a member of cell.members '%s'", cell_name, cell_members)));
    cells[self_idx].self = true;
    for (int i = 0; i < ncells; i++)
        if (cells[i].group == cell_group && cells[i].midx < 0)
            cells[i].midx = -1; /* not a member of our group by cell.members: treated as foreign */
}

static bool
alive(int ci, int64 now)
{
    if (ci < 0)
        return false;
    if (cells[ci].self)
        return true;
    return cells[ci].seen && now - cells[ci].last_rx < CELL_LEASE_MS;
}

/* ------------------------------------------------------------------------------------------------ */
/* stable storage for votes and promotions, cell.auto.conf                                           */
/* ------------------------------------------------------------------------------------------------ */

static void
init_state_dir(void)
{
    char *p;

    snprintf(state_dir, sizeof(state_dir), "%s", DataDir);
    p = strrchr(state_dir, '/');
    while (p && p != state_dir && p[1] == '\0')
    {
        *p = '\0';
        p = strrchr(state_dir, '/');
    }
    if (p && p != state_dir)
        *p = '\0';
    if (access(state_dir, W_OK) != 0)
        snprintf(state_dir, sizeof(state_dir), "%s", DataDir);
}

static void
fsync_path(const char *path)
{
    int fd = open(path, O_RDONLY);

    if (fd >= 0)
    {
        (void) fsync(fd);
        close(fd);
    }
}

static bool
write_file_atomic(const char *dir, const char *name, const char *content, bool durable)
{
    char path[MAXPGPATH], tmp[MAXPGPATH];
    int fd;
    size_t n = strlen(content);

    snprintf(path, sizeof(path), "%s/%s", dir, name);
    snprintf(tmp, sizeof(tmp), "%s/%s.tmp", dir, name);
    fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0)
    {
        ereport(LOG, (errmsg("agent: cannot write %s: %m", tmp)));
        return false;
    }
    if (write(fd, content, n) != (ssize_t) n)
    {
        ereport(LOG, (errmsg("agent: short write to %s: %m", tmp)));
        close(fd);
        return false;
    }
    if (durable)
        (void) fsync(fd);
    close(fd);
    if (rename(tmp, path) != 0)
    {
        ereport(LOG, (errmsg("agent: cannot rename %s: %m", tmp)));
        return false;
    }
    if (durable)
        fsync_path(dir);
    return true;
}

static uint32
read_state_epoch(const char *name)
{
    char path[MAXPGPATH], buf[64];
    int fd;
    ssize_t n;

    snprintf(path, sizeof(path), "%s/%s", state_dir, name);
    fd = open(path, O_RDONLY);
    if (fd < 0)
        return 0;
    n = read(fd, buf, sizeof(buf) - 1);
    close(fd);
    if (n <= 0)
        return 0;
    buf[n] = 0;
    return (uint32) strtoul(buf, NULL, 10);
}

static void
write_state_epoch(const char *name, uint32 v)
{
    char buf[32];

    snprintf(buf, sizeof(buf), "%u\n", v);
    (void) write_file_atomic(state_dir, name, buf, true);
}

/* "FIRST n (a, b)" -> member bitmask */
static uint8
parse_sync_names(const char *s)
{
    const char *open = strchr(s, '('), *close = strrchr(s, ')');
    uint8 mask = 0;

    if (!open || !close || close < open)
        return 0;
    for (const char *p = open + 1; p < close;)
    {
        const char *e;
        int m;

        while (p < close && (*p == ' ' || *p == ',' || *p == '"'))
            p++;
        e = p;
        while (e < close && *e != ' ' && *e != ',' && *e != '"')
            e++;
        if (e > p && (m = member_of_name(p, (size_t) (e - p))) >= 0)
            mask |= (uint8) (1u << m);
        p = e;
    }
    return mask;
}

/* "host=cell1a port=..." -> member index of the host, -1 if none */
static int
parse_conninfo_member(const char *s)
{
    const char *h = strstr(s, "host=");

    if (!h)
        return -1;
    h += 5;
    {
        const char *e = h;

        while (*e && *e != ' ' && *e != '\'')
            e++;
        return member_of_name(h, (size_t) (e - h));
    }
}

static void
conf_load(void)
{
    char path[MAXPGPATH], line[1024];
    FILE *f;

    snprintf(path, sizeof(path), "%s/cell.auto.conf", DataDir);
    conf_mask = 0;
    conf_up[0] = 0;
    f = fopen(path, "r");
    if (!f)
        return;
    while (fgets(line, sizeof(line), f))
    {
        if (strncmp(line, "synchronous_standby_names", 25) == 0)
            conf_mask = parse_sync_names(line);
        else if (strncmp(line, "primary_conninfo", 16) == 0)
        {
            int m = parse_conninfo_member(line);

            if (m >= 0)
                snprintf(conf_up, sizeof(conf_up), "%s", cells[grp_cell[m]].name);
        }
    }
    fclose(f);
}

/* Write cell.auto.conf from conf_mask / conf_up and make the postmaster reread it. */
static void
conf_write(void)
{
    char content[1024], names[512];
    int n = 0, cnt = 0;

    names[0] = 0;
    for (int i = 0; i < ngrp; i++)
        if (conf_mask & (1u << i))
        {
            n += snprintf(names + n, sizeof(names) - n, "%s%s", cnt ? ", " : "", cells[grp_cell[i]].name);
            cnt++;
        }
    if (cnt == 0)
        snprintf(content, sizeof(content),
                 "# managed by the cell agent and supervisor\nsynchronous_standby_names = 'FIRST 1 (cell_none)'\n");
    else
        snprintf(content, sizeof(content),
                 "# managed by the cell agent and supervisor\nsynchronous_standby_names = 'FIRST %d (%s)'\n", cnt, names);
    if (conf_up[0])
        snprintf(content + strlen(content), sizeof(content) - strlen(content),
                 "primary_conninfo = 'host=%s port=%d user=postgres application_name=%s connect_timeout=2'\n", conf_up, PGPORT_CELL, cell_name);
    else
        snprintf(content + strlen(content), sizeof(content) - strlen(content), "primary_conninfo = ''\n");
    if (write_file_atomic(DataDir, "cell.auto.conf", content, false))
    {
        if (kill(PostmasterPid, SIGHUP) != 0)
            ereport(LOG, (errmsg("agent: cannot signal the postmaster: %m")));
        force_facts_at = mono_ms() + 3;
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* SPI helpers                                                                                       */
/* ------------------------------------------------------------------------------------------------ */

static void
spi_begin(void)
{
    SetCurrentStatementStartTimestamp();
    StartTransactionCommand();
    SPI_connect();
    PushActiveSnapshot(GetTransactionSnapshot());
}

static void
spi_end(void)
{
    SPI_finish();
    PopActiveSnapshot();
    CommitTransactionCommand();
}

static void
spi_fail(void)
{
    EmitErrorReport();
    FlushErrorState();
    if (IsTransactionState() || IsAbortedTransactionBlockState())
        AbortCurrentTransaction();
    MemoryContextSwitchTo(tmp_ctx);
}

/* ------------------------------------------------------------------------------------------------ */
/* facts                                                                                             */
/* ------------------------------------------------------------------------------------------------ */

static bool
collect_facts(int64 now)
{
    volatile bool ok = false;
    SmOwn f = own;

    f.streaming_mask = 0;
    PG_TRY();
    {
        spi_begin();
        if (SPI_execute("SELECT pg_is_in_recovery(),"
                        " CASE WHEN pg_is_in_recovery() THEN COALESCE(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), '0/0'::pg_lsn)"
                        "      ELSE pg_current_wal_flush_lsn() END,"
                        " CASE WHEN pg_is_in_recovery() THEN COALESCE(pg_last_wal_replay_lsn(), '0/0'::pg_lsn)"
                        "      ELSE pg_current_wal_lsn() END,"
                        " CASE WHEN pg_is_in_recovery() THEN '0/0'::pg_lsn ELSE pg_current_wal_lsn() END,"
                        " current_setting('synchronous_standby_names'), current_setting('primary_conninfo'),"
                        " COALESCE((SELECT status = 'streaming' FROM pg_stat_wal_receiver LIMIT 1), false),"
                        " COALESCE((SELECT pid FROM pg_stat_wal_receiver LIMIT 1), 0),"
                        " to_regclass('group_state') IS NOT NULL", true, 1) == SPI_OK_SELECT && SPI_processed == 1)
        {
            HeapTuple t = SPI_tuptable->vals[0];
            TupleDesc d = SPI_tuptable->tupdesc;
            bool nl;
            char *s;

            f.in_recovery = DatumGetBool(SPI_getbinval(t, d, 1, &nl));
            f.flush_lsn = DatumGetLSN(SPI_getbinval(t, d, 2, &nl));
            f.apply_lsn = DatumGetLSN(SPI_getbinval(t, d, 3, &nl));
            f.write_lsn = DatumGetLSN(SPI_getbinval(t, d, 4, &nl));
            s = TextDatumGetCString(SPI_getbinval(t, d, 5, &nl));
            f.applied_sync_mask = parse_sync_names(s);
            s = TextDatumGetCString(SPI_getbinval(t, d, 6, &nl));
            f.upstream = parse_conninfo_member(s);
            f.receiving = DatumGetBool(SPI_getbinval(t, d, 7, &nl));
            wal_receiver_pid = DatumGetInt32(SPI_getbinval(t, d, 8, &nl));
            gs_exists = DatumGetBool(SPI_getbinval(t, d, 9, &nl));
            if (!f.in_recovery)
            {
                f.receiving = false;
                f.upstream = -1;
            }
            ok = true;
        }
        if (ok && !f.in_recovery &&
            SPI_execute("SELECT application_name, state FROM pg_stat_replication", true, 0) == SPI_OK_SELECT)
        {
            for (uint64 i = 0; i < SPI_processed; i++)
            {
                HeapTuple t = SPI_tuptable->vals[i];
                TupleDesc d = SPI_tuptable->tupdesc;
                bool nl;
                char *an = TextDatumGetCString(SPI_getbinval(t, d, 1, &nl));
                char *st = TextDatumGetCString(SPI_getbinval(t, d, 2, &nl));
                int m = member_of_name(an, strlen(an));

                if (m >= 0 && strcmp(st, "streaming") == 0)
                    f.streaming_mask |= (uint8) (1u << m);
            }
        }
        f.group_epoch = 0;
        f.group_primary = -1;
        if (ok && gs_exists && SPI_execute("SELECT epoch, primary_name FROM group_state WHERE id = 1", true, 1) == SPI_OK_SELECT &&
            SPI_processed == 1)
        {
            HeapTuple t = SPI_tuptable->vals[0];
            TupleDesc d = SPI_tuptable->tupdesc;
            bool nl;
            char *pn;

            f.group_epoch = (uint32) DatumGetInt64(SPI_getbinval(t, d, 1, &nl));
            pn = TextDatumGetCString(SPI_getbinval(t, d, 2, &nl));
            f.group_primary = member_of_name(pn, strlen(pn));
        }
        spi_end();
    }
    PG_CATCH();
    {
        spi_fail();
        ok = false;
    }
    PG_END_TRY();
    MemoryContextSwitchTo(tmp_ctx);
    if (ok)
    {
        f.pg_ok = true;
        own = f;
    }
    else
        own.pg_ok = false;
    return ok;
}

/* ------------------------------------------------------------------------------------------------ */
/* connections                                                                                       */
/* ------------------------------------------------------------------------------------------------ */

static int
conn_index(const Conn *c)
{
    return (int) (c - conns);
}

static void
conn_close(Conn *c, const char *why)
{
    if (!c->used)
        return;
    if (c->peer >= 0)
    {
        CellInfo *ci = &cells[c->peer];

        streams_conn_lost(c->peer);
        if (c->outgoing && ci->out == conn_index(c))
        {
            ci->out = -1;
            ci->next_try = mono_ms() + 100;
        }
        if (!c->outgoing && ci->in == conn_index(c))
            ci->in = -1;
    }
    if (c->fd >= 0)
        close(c->fd);
    c->fd = -1;
    if (c->rbuf)
        pfree(c->rbuf);
    if (c->wbuf)
        pfree(c->wbuf);
    c->rbuf = c->wbuf = NULL;
    c->used = false;
    wes_dirty = true;
    (void) why;
}

static Conn *
conn_alloc(void)
{
    for (int i = 0; i < MAX_CONNS; i++)
        if (!conns[i].used)
        {
            memset(&conns[i], 0, sizeof(Conn));
            conns[i].used = true;
            conns[i].fd = -1;
            conns[i].peer = -1;
            conns[i].pos = -1;
            wes_dirty = true;
            return &conns[i];
        }
    return NULL;
}

static void
conn_flush(Conn *c)
{
    while (c->used && c->wpos < c->wlen)
    {
        ssize_t n = send(c->fd, c->wbuf + c->wpos, c->wlen - c->wpos, MSG_NOSIGNAL);

        if (n > 0)
            c->wpos += (uint32) n;
        else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            break;
        else if (n < 0 && errno == EINTR)
            continue;
        else
        {
            conn_close(c, "send failed");
            return;
        }
    }
    if (!c->used)
        return;
    if (c->wpos == c->wlen)
    {
        c->wpos = c->wlen = 0;
        if (c->wcap > SHRINK_BYTES)
        {
            pfree(c->wbuf);       /* a burst (a stream chunk) grew it: give the memory back */
            c->wbuf = NULL;
            c->wcap = 0;
        }
    }
    if (((c->wlen - c->wpos) > 0) != c->want_write && c->pos >= 0 && wes)
    {
        c->want_write = (c->wlen - c->wpos) > 0;
        ModifyWaitEvent(wes, c->pos, WL_SOCKET_READABLE | (c->want_write || c->connecting ? WL_SOCKET_WRITEABLE : 0), NULL);
    }
}

static uint32
conn_backlog(const Conn *c)
{
    return c->wlen - c->wpos;
}

static bool
conn_send(Conn *c, uint8 type, const char *payload, uint32 n)
{
    uint32 len = 1 + n, need;

    if (!c || !c->used || c->connecting)
        return false;
    if (c->wlen - c->wpos + 5 + n > WBUF_MAX)
    {
        ereport(LOG, (errmsg("agent: write buffer to %s is full, dropping the connection", c->peer >= 0 ? cells[c->peer].name : "?")));
        conn_close(c, "backlog");
        return false;
    }
    need = c->wlen + 5 + n;
    if (need > c->wcap)
    {
        if (c->wpos > 0)
        {
            memmove(c->wbuf, c->wbuf + c->wpos, c->wlen - c->wpos);
            c->wlen -= c->wpos;
            c->wpos = 0;
            need = c->wlen + 5 + n;
        }
        if (need > c->wcap)
        {
            uint32 cap = c->wcap ? c->wcap : 4096;

            while (cap < need)
                cap *= 2;
            if (c->wbuf)
                c->wbuf = repalloc(c->wbuf, cap);
            else
                c->wbuf = MemoryContextAlloc(agent_ctx, cap);
            c->wcap = cap;
        }
    }
    memcpy(c->wbuf + c->wlen, &len, 4);
    c->wbuf[c->wlen + 4] = (char) type;
    if (n)
        memcpy(c->wbuf + c->wlen + 5, payload, n);
    c->wlen += 5 + n;
    conn_flush(c);
    return c->used;
}

static Conn *
out_conn(int ci)
{
    if (ci < 0 || cells[ci].out < 0)
        return NULL;
    return conns[cells[ci].out].connecting ? NULL : &conns[cells[ci].out];
}

static bool
resolve_cell(CellInfo *ci, int64 now)
{
    struct addrinfo hints, *res = NULL;

    if (ci->addr_ok && now - ci->addr_at < 5000)
        return true;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(ci->name, NULL, &hints, &res) != 0 || !res)
    {
        ci->addr_ok = false;
        ci->addr_at = now;
        return false;
    }
    memcpy(&ci->addr, res->ai_addr, sizeof(struct sockaddr_in));
    ci->addr.sin_port = htons(CELL_AGENT_PORT);
    freeaddrinfo(res);
    ci->addr_ok = true;
    ci->addr_at = now;
    return true;
}

static void
hello_send(Conn *c)
{
    Buf b;

    buf_init(&b, 64);
    buf_str16(&b, cell_name, strlen(cell_name));
    conn_send(c, AF_HELLO, b.data, b.len);
}

static void
try_connect(int ci, int64 now)
{
    CellInfo *cell = &cells[ci];
    Conn *c;
    int fd, one = 1, rc;

    if (cell->out >= 0 || now < cell->next_try)
        return;
    cell->next_try = now + 100;
    if (!resolve_cell(cell, now))
        return;
    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return;
    pg_set_noblock(fd);
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    rc = connect(fd, (struct sockaddr *) &cell->addr, sizeof(cell->addr));
    if (rc < 0 && errno != EINPROGRESS)
    {
        close(fd);
        return;
    }
    c = conn_alloc();
    if (!c)
    {
        close(fd);
        return;
    }
    c->fd = fd;
    c->outgoing = true;
    c->peer = ci;
    c->connecting = rc < 0;
    cell->out = conn_index(c);
    cell->out_gen++;
    if (!c->connecting)
        hello_send(c);
}

static void
accept_conns(void)
{
    for (;;)
    {
        int fd = accept(lfd, NULL, NULL);
        Conn *c;
        int one = 1;

        if (fd < 0)
            return;
        pg_set_noblock(fd);
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        c = conn_alloc();
        if (!c)
        {
            close(fd);
            continue;
        }
        c->fd = fd;
        c->outgoing = false;
    }
}

static void
wes_rebuild(void)
{
    MemoryContext old = MemoryContextSwitchTo(agent_ctx);

    if (wes)
        FreeWaitEventSet(wes);
    wes = CreateWaitEventSet(NULL, MAX_EV);
    AddWaitEventToSet(wes, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
    AddWaitEventToSet(wes, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
    AddWaitEventToSet(wes, WL_SOCKET_READABLE, lfd, NULL, LISTEN_TAG);
    for (int i = 0; i < MAX_CONNS; i++)
    {
        Conn *c = &conns[i];

        if (!c->used)
            continue;
        c->want_write = c->wlen - c->wpos > 0;
        c->pos = AddWaitEventToSet(wes, WL_SOCKET_READABLE | (c->want_write || c->connecting ? WL_SOCKET_WRITEABLE : 0), c->fd, NULL, c);
    }
    wes_dirty = false;
    MemoryContextSwitchTo(old);
}

/* ------------------------------------------------------------------------------------------------ */
/* heartbeat encoding                                                                                */
/* ------------------------------------------------------------------------------------------------ */

static void
hb_encode(Buf *b, const SmHb *h)
{
    buf_u8(b, 1);
    buf_str16(b, cell_name, strlen(cell_name));
    buf_u8(b, (uint8) cell_group);
    buf_u64(b, h->incarnation);
    buf_i64(b, h->send_ts);
    buf_u32(b, h->epoch);
    buf_u8(b, h->role);
    buf_u8(b, h->serving);
    buf_u8(b, h->writes);
    buf_u8(b, h->loaded);
    buf_u64(b, h->flush_lsn);
    buf_u64(b, h->apply_lsn);
    buf_u8(b, h->sync_mask);
    buf_u64(b, h->map_version);
    buf_u32(b, h->ack_epoch);
    buf_i64(b, h->ack_ts);
    buf_u8(b, h->grant);
    buf_u32(b, h->grant_epoch);
    buf_i64(b, h->grant_echo);
    buf_u32(b, h->cand_epoch);
    buf_u8(b, (uint8) (h->vote_for + 1));
    buf_u32(b, h->vote_epoch);
    buf_i64(b, h->vote_req_ts);
}

static bool
hb_decode(const char *p, uint32 n, SmHb *h, int *peer)
{
    Rd r;
    uint32 nl;
    const char *name;
    uint8 ver, grp;

    rd_init(&r, p, n);
    ver = rd_u8(&r);
    name = rd_str16(&r, &nl);
    grp = rd_u8(&r);
    memset(h, 0, sizeof(*h));
    h->incarnation = rd_u64(&r);
    h->send_ts = rd_i64(&r);
    h->epoch = rd_u32(&r);
    h->role = rd_u8(&r);
    h->serving = rd_u8(&r);
    h->writes = rd_u8(&r);
    h->loaded = rd_u8(&r);
    h->flush_lsn = rd_u64(&r);
    h->apply_lsn = rd_u64(&r);
    h->sync_mask = rd_u8(&r);
    h->map_version = rd_u64(&r);
    h->ack_epoch = rd_u32(&r);
    h->ack_ts = rd_i64(&r);
    h->grant = rd_u8(&r);
    h->grant_epoch = rd_u32(&r);
    h->grant_echo = rd_i64(&r);
    h->cand_epoch = rd_u32(&r);
    h->vote_for = (int8) ((int) rd_u8(&r) - 1);
    h->vote_epoch = rd_u32(&r);
    h->vote_req_ts = rd_i64(&r);
    if (r.err || ver != 1 || !name)
        return false;
    *peer = cell_of_name(name, nl);
    return *peer >= 0 && cells[*peer].group == grp;
}

static void
send_heartbeats(int64 now)
{
    SmHb gen;
    Buf gb;
    bool have_gen = false;

    if (!have_tick)
        return;
    for (int i = 0; i < ncells; i++)
    {
        Conn *c;

        if (cells[i].self || !(c = out_conn(i)) || conn_backlog(c) > 16384)
            continue;
        if (cells[i].midx >= 0)
        {
            SmHb hb;
            Buf b;

            sm_make_hb(&sm, cells[i].midx, now, &hb);
            buf_init(&b, 160);
            hb_encode(&b, &hb);
            conn_send(c, AF_HEARTBEAT, b.data, b.len);
        }
        else
        {
            if (!have_gen)
            {
                sm_make_hb(&sm, -1, now, &gen);
                buf_init(&gb, 160);
                hb_encode(&gb, &gen);
                have_gen = true;
            }
            conn_send(c, AF_HEARTBEAT, gb.data, gb.len);
        }
    }
}

static void
on_heartbeat(Conn *c, const char *p, uint32 n)
{
    SmHb hb;
    int peer;
    CellInfo *ci;
    int64 now = mono_ms();

    if (!hb_decode(p, n, &hb, &peer) || cells[peer].self)
        return;
    ci = &cells[peer];
    if (c->peer != peer)
        return;
    ci->seen = true;
    ci->last_rx = now;
    ci->incarnation = hb.incarnation;
    ci->epoch = hb.epoch;
    ci->role = hb.role;
    ci->serving = hb.serving;
    ci->writes = hb.writes;
    ci->loaded = hb.loaded;
    ci->map_version = hb.map_version;
    if (ci->midx >= 0)
        sm_on_hb(&sm, ci->midx, now, &hb);
}

/* ------------------------------------------------------------------------------------------------ */
/* frame dispatch                                                                                    */
/* ------------------------------------------------------------------------------------------------ */

static void on_other_frame(Conn *c, uint8 type, const char *p, uint32 n);

static void
handle_frame(Conn *c, uint8 type, const char *p, uint32 n)
{
    if (type == AF_HELLO)
    {
        Rd r;
        uint32 nl;
        const char *name;
        int ci;

        rd_init(&r, p, n);
        name = rd_str16(&r, &nl);
        ci = (r.err || !name) ? -1 : cell_of_name(name, nl);
        if (ci < 0 || cells[ci].self || c->outgoing)
        {
            conn_close(c, "bad hello");
            return;
        }
        if (cells[ci].in >= 0 && cells[ci].in != conn_index(c))
            conn_close(&conns[cells[ci].in], "replaced");
        c->peer = ci;
        cells[ci].in = conn_index(c);
        return;
    }
    if (c->peer < 0)
    {
        conn_close(c, "no hello");
        return;
    }
    if (type == AF_HEARTBEAT)
        on_heartbeat(c, p, n);
    else
        on_other_frame(c, type, p, n);
}

static void
conn_readable(Conn *c)
{
    for (;;)
    {
        ssize_t n;
        uint32 off = 0;

        if (!c->used)
            return;
        if (c->rcap - c->rlen < 16384)
        {
            uint32 cap = c->rcap ? c->rcap * 2 : 32768;

            if (c->rbuf)
                c->rbuf = repalloc(c->rbuf, cap);
            else
                c->rbuf = MemoryContextAlloc(agent_ctx, cap);
            c->rcap = cap;
        }
        n = recv(c->fd, c->rbuf + c->rlen, c->rcap - c->rlen, 0);
        if (n == 0)
        {
            conn_close(c, "eof");
            return;
        }
        if (n < 0)
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                return;
            if (errno == EINTR)
                continue;
            conn_close(c, "recv failed");
            return;
        }
        c->rlen += (uint32) n;
        while (c->used && c->rlen - off >= 4)
        {
            uint32 len;

            memcpy(&len, c->rbuf + off, 4);
            if (len == 0 || len > MAX_FRAME)
            {
                conn_close(c, "bad frame");
                return;
            }
            if (c->rlen - off < 4 + len)
                break;
            handle_frame(c, (uint8) c->rbuf[off + 4], c->rbuf + off + 5, len - 1);
            off += 4 + len;
        }
        if (!c->used)
            return;
        if (off > 0)
        {
            memmove(c->rbuf, c->rbuf + off, c->rlen - off);
            c->rlen -= off;
        }
        if (c->rlen == 0 && c->rcap > SHRINK_BYTES)
        {
            pfree(c->rbuf);
            c->rbuf = NULL;
            c->rcap = 0;
        }
        if ((uint32) n < 16384)
            return;
    }
}

static void
conn_writable(Conn *c)
{
    if (c->connecting)
    {
        int err = 0;
        socklen_t l = sizeof(err);

        if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &err, &l) != 0 || err != 0)
        {
            conn_close(c, "connect failed");
            return;
        }
        c->connecting = false;
        ModifyWaitEvent(wes, c->pos, WL_SOCKET_READABLE, NULL);
        hello_send(c);
    }
    conn_flush(c);
}

/* ------------------------------------------------------------------------------------------------ */
/* outbox delivery (sender: the primary that wrote the rows; receiver: the target group's primary)    */
/* ------------------------------------------------------------------------------------------------ */

#define MAX_FLIGHTS 256
#define MAX_PEND 256
#define OUTBOX_RESEND_MS 500

typedef struct Flight { bool used; uint64 seq; int64 sent_at; } Flight;
typedef struct RecvJob { bool used; int src; uint64 seq; } RecvJob;
typedef struct PendDeliv { int src; uint64 seq; char *kind; char *payload; uint32 plen; } PendDeliv;
typedef struct AckItem { uint64 seq; int group; } AckItem;

static Flight flights[MAX_FLIGHTS];
static RecvJob rjobs[CELL_WRITERS];
static PendDeliv pend[MAX_PEND];
static int npend;
static AckItem acklist[MAX_FLIGHTS];
static int nacklist;
static bool outbox_kick;
static int64 outbox_at;

static bool
am_primary(void)
{
    return have_tick && !own.in_recovery && last_out.role == SM_ROLE_PRIMARY;
}

static Flight *
flight_find(uint64 seq, bool create)
{
    Flight *free_slot = NULL;

    for (int i = 0; i < MAX_FLIGHTS; i++)
    {
        if (flights[i].used && flights[i].seq == seq)
            return &flights[i];
        if (!flights[i].used && !free_slot)
            free_slot = &flights[i];
    }
    if (create && free_slot)
    {
        free_slot->used = true;
        free_slot->seq = seq;
        free_slot->sent_at = 0;
        return free_slot;
    }
    return NULL;
}

typedef struct ObRow { uint64 seq; int target; char kind[40]; uint32 plen; char *payload; } ObRow;

static void
outbox_poll(int64 now)
{
    ObRow *rows = MemoryContextAlloc(tmp_ctx, sizeof(ObRow) * 64);
    volatile int n = 0;
    MemoryContext old = CurrentMemoryContext;

    PG_TRY();
    {
        spi_begin();
        if (SPI_execute("SELECT seq, target_group, kind, payload FROM outbox ORDER BY seq LIMIT 64", true, 0) == SPI_OK_SELECT)
        {
            for (uint64 i = 0; i < SPI_processed && n < 64; i++)
            {
                HeapTuple tup = SPI_tuptable->vals[i];
                TupleDesc td = SPI_tuptable->tupdesc;
                bool nl;
                bytea *pl;
                char *kind;
                MemoryContext o2 = MemoryContextSwitchTo(tmp_ctx);

                rows[n].seq = (uint64) DatumGetInt64(SPI_getbinval(tup, td, 1, &nl));
                rows[n].target = DatumGetInt32(SPI_getbinval(tup, td, 2, &nl));
                kind = TextDatumGetCString(SPI_getbinval(tup, td, 3, &nl));
                snprintf(rows[n].kind, sizeof(rows[n].kind), "%s", kind);
                pl = DatumGetByteaPP(SPI_getbinval(tup, td, 4, &nl));
                rows[n].plen = VARSIZE_ANY_EXHDR(pl);
                rows[n].payload = palloc(rows[n].plen + 1);
                memcpy(rows[n].payload, VARDATA_ANY(pl), rows[n].plen);
                MemoryContextSwitchTo(o2);
                n++;
            }
        }
        spi_end();
    }
    PG_CATCH();
    {
        spi_fail();
        n = 0;
    }
    PG_END_TRY();
    MemoryContextSwitchTo(old);

    for (int i = 0; i < n; i++)
    {
        Flight *f = flight_find(rows[i].seq, true);
        int tp;
        Conn *c;
        Buf b;

        if (!f || (f->sent_at != 0 && now - f->sent_at < OUTBOX_RESEND_MS))
            continue;
        tp = group_primary(rows[i].target, now);
        if (tp < 0 || !(c = out_conn(tp)) || conn_backlog(c) > (1u << 20))
            continue;
        buf_init(&b, rows[i].plen + 64);
        buf_u64(&b, rows[i].seq);
        buf_str16(&b, rows[i].kind, strlen(rows[i].kind));
        buf_str(&b, rows[i].payload, rows[i].plen);
        if (conn_send(c, AF_OUTBOX, b.data, b.len))
            f->sent_at = now;
    }
}

/* the target acknowledged: delete the rows, then release the waiting writers (ack_group) */
static void
ack_flush(void)
{
    char q[4096];
    int len;

    if (nacklist == 0)
        return;
    len = snprintf(q, sizeof(q), "SET LOCAL synchronous_commit = local; DELETE FROM outbox WHERE seq IN (");
    for (int i = 0; i < nacklist && len < (int) sizeof(q) - 64; i++)
        len += snprintf(q + len, sizeof(q) - len, "%s" UINT64_FORMAT, i ? "," : "", acklist[i].seq);
    snprintf(q + len, sizeof(q) - len, ")");
    if (am_primary())
    {
        PG_TRY();
        {
            spi_begin();
            SPI_execute(q, false, 0);
            spi_end();
        }
        PG_CATCH();
        {
            spi_fail();
        }
        PG_END_TRY();
        MemoryContextSwitchTo(tmp_ctx);
    }
    for (int i = 0; i < nacklist; i++)
    {
        Flight *f = flight_find(acklist[i].seq, false);

        if (f)
            f->used = false;
        ack_group(acklist[i].seq, acklist[i].group);
    }
    nacklist = 0;
}

static void
on_outbox_ack(Conn *c, const char *p, uint32 n)
{
    Rd r;
    uint64 seq;
    uint8 group;

    rd_init(&r, p, n);
    seq = rd_u64(&r);
    group = rd_u8(&r);
    if (r.err || !am_primary())
        return;
    for (int i = 0; i < nacklist; i++)
        if (acklist[i].seq == seq && acklist[i].group == group)
            return;
    if (nacklist < MAX_FLIGHTS)
    {
        acklist[nacklist].seq = seq;
        acklist[nacklist].group = group;
        nacklist++;
    }
}

static bool
submit_delivery(int src, uint64 seq, const char *kind, const char *payload, uint32 plen)
{
    uint32 klen = strlen(kind);

    if (klen + 1 + plen > CELL_SLOT_REQUEST_BYTES)
    {
        ereport(LOG, (errmsg("agent: outbox delivery %llu is too large (%u bytes): dropped", (unsigned long long) seq, plen)));
        return true;
    }
    /* outbox applications (kind 1) are accepted only by the upper half of the slots; the lower half is for client changes */
    for (int i = CELL_WRITERS / 2; i < CELL_WRITERS; i++)
    {
        WriterSlot *s = &cell_slots[i];
        bool got = false;

        if (*(volatile uint8 *) &s->state != SLOT_FREE || s->writer_latch == NULL || rjobs[i].used)
            continue;
        SpinLockAcquire(&s->mutex);
        if (s->state == SLOT_FREE)
        {
            s->kind = 1;
            memcpy(s->request, kind, klen + 1);
            memcpy(s->request + klen + 1, payload, plen);
            s->request_len = klen + 1 + plen;
            s->deadline_ms = (uint32) mono_ms() + 3000;
            s->outbox_seq_first = seq;
            s->answer_len = 0;
            s->submitter_latch = MyLatch;
            s->state = SLOT_SUBMITTED;
            got = true;
        }
        SpinLockRelease(&s->mutex);
        if (!got)
            continue;
        rjobs[i].used = true;
        rjobs[i].src = src;
        rjobs[i].seq = seq;
        SetLatch(s->writer_latch);
        return true;
    }
    return false;
}

static void
on_outbox(Conn *c, const char *p, uint32 n)
{
    Rd r;
    uint64 seq;
    uint32 kl, pl;
    const char *kind, *payload;
    char kbuf[64];

    rd_init(&r, p, n);
    seq = rd_u64(&r);
    kind = rd_str16(&r, &kl);
    payload = rd_str(&r, &pl);
    if (r.err || !kind || kl >= sizeof(kbuf) || !am_primary())
        return;
    memcpy(kbuf, kind, kl);
    kbuf[kl] = 0;
    for (int i = 0; i < CELL_WRITERS; i++)
        if (rjobs[i].used && rjobs[i].src == c->peer && rjobs[i].seq == seq)
            return;
    for (int i = 0; i < npend; i++)
        if (pend[i].src == c->peer && pend[i].seq == seq)
            return;
    if (submit_delivery(c->peer, seq, kbuf, payload, pl))
        return;
    if (npend < MAX_PEND)
    {
        pend[npend].src = c->peer;
        pend[npend].seq = seq;
        pend[npend].kind = MemoryContextStrdup(agent_ctx, kbuf);
        pend[npend].payload = MemoryContextAlloc(agent_ctx, pl + 1);
        memcpy(pend[npend].payload, payload, pl);
        pend[npend].plen = pl;
        npend++;
    }
}

static bool
jobs_active(void)
{
    if (npend > 0)
        return true;
    for (int i = 0; i < CELL_WRITERS; i++)
        if (rjobs[i].used)
            return true;
    return false;
}

static void
recv_jobs_poll(void)
{
    for (int i = 0; i < CELL_WRITERS; i++)
    {
        WriterSlot *s = &cell_slots[i];

        if (!rjobs[i].used || *(volatile uint8 *) &s->state != SLOT_DONE)
            continue;
        {
            uint8 oc = s->outcome;
            Conn *c = out_conn(rjobs[i].src);

            SpinLockAcquire(&s->mutex);
            s->state = SLOT_FREE;
            SpinLockRelease(&s->mutex);
            if (oc == OC_OK && c)
            {
                Buf b;

                buf_init(&b, 16);
                buf_u64(&b, rjobs[i].seq);
                buf_u8(&b, (uint8) cell_group);
                conn_send(c, AF_OUTBOX_ACK, b.data, b.len);
            }
            else if (oc != OC_OK)
                ereport(LOG, (errmsg("agent: outbox delivery %llu from %s failed with outcome %d", (unsigned long long) rjobs[i].seq,
                                     cells[rjobs[i].src].name, (int) oc)));
            rjobs[i].used = false;
        }
    }
    for (int i = 0; i < npend;)
    {
        if (!am_primary())
        {
            pfree(pend[i].kind);
            pfree(pend[i].payload);
            pend[i] = pend[--npend];
            continue;
        }
        if (submit_delivery(pend[i].src, pend[i].seq, pend[i].kind, pend[i].payload, pend[i].plen))
        {
            pfree(pend[i].kind);
            pfree(pend[i].payload);
            pend[i] = pend[--npend];
        }
        else
            break;
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* the P and C streams (spec 7.6)                                                                     */
/* ------------------------------------------------------------------------------------------------ */

#define CRING 4096
#define CAP_MAX_BYTES (4u * 1024 * 1024)
#define REPLAY_SLACK_MS 10000
#define CHUNK 500
#define MAX_GROUPS 65

typedef struct CapItem { uint8 type; uint32 len; char *data; } CapItem;
enum { ST_IDLE = 0, ST_REPLAY = 1, ST_LIVE = 2 };

typedef struct SendStream {
    int state;
    uint64 req_id;
    bool heavy;
    bool have_cursor;
    pg_uuid_t cursor;
    uint64 bytes_sent, budget;
    uint64 c_start_seq;       /* my_c_seq when the sync started: what the receiver stores */
    uint64 c_from;            /* light: ring entries after this seq are replayed */
    bool ring_done;
    CapItem *cap;
    int ncap, capcap;
    uint64 cap_bytes;
    bool cap_overflow;
} SendStream;

typedef struct CRingEnt { pg_uuid_t author, post; uint32 count; } CRingEnt;

typedef struct RecvSrc {
    uint64 req_id;
    pg_uuid_t p_wm;
    bool wm_valid;            /* p_wm is complete up to here (a sync finished) */
    uint64 c_inst, c_seq;
    bool caught_up;
    int primary_cell;
    uint32 primary_epoch;
    uint64 primary_inc;
    uint32 primary_gen;
    int64 req_at;
    bool lost;
} RecvSrc;

static SendStream sstream[CELL_MAX_CELLS];
static CRingEnt cring[CRING];
static uint64 my_c_inst, my_c_seq;
static RecvSrc rsrc[MAX_GROUPS];
static int stream_rr;
static int64 rtick_at;

static void
stream_reset(SendStream *ss)
{
    for (int i = 0; i < ss->ncap; i++)
        pfree(ss->cap[i].data);
    ss->ncap = 0;
    ss->cap_bytes = 0;
    ss->cap_overflow = false;
    ss->state = ST_IDLE;
}

static void
stream_capture(SendStream *ss, uint8 type, const char *data, uint32 len)
{
    if (ss->cap_overflow)
        return;
    if (ss->cap_bytes + len > CAP_MAX_BYTES)
    {
        ss->cap_overflow = true;
        return;
    }
    if (ss->ncap == ss->capcap)
    {
        ss->capcap = ss->capcap ? ss->capcap * 2 : 64;
        ss->cap = ss->cap ? repalloc(ss->cap, sizeof(CapItem) * ss->capcap) : MemoryContextAlloc(agent_ctx, sizeof(CapItem) * ss->capcap);
    }
    ss->cap[ss->ncap].type = type;
    ss->cap[ss->ncap].len = len;
    ss->cap[ss->ncap].data = MemoryContextAlloc(agent_ctx, len);
    memcpy(ss->cap[ss->ncap].data, data, len);
    ss->ncap++;
    ss->cap_bytes += len;
}

/* the uuid just below every v7 id of (ms of wm) - slack */
static void
uuid_floor(const pg_uuid_t *wm, pg_uuid_t *out)
{
    int64 ms = uuid_v7_ms(wm) - REPLAY_SLACK_MS;

    memset(out, 0, sizeof(*out));
    if (ms < 0)
        ms = 0;
    for (int i = 0; i < 6; i++)
        out->data[i] = (unsigned char) ((ms >> (8 * (5 - i))) & 0xff);
}

static void
on_stream_req(Conn *c, const char *p, uint32 n)
{
    Rd r;
    uint64 req_id, c_inst, c_seq;
    pg_uuid_t wm;
    SendStream *ss;
    int x = c->peer;
    bool zero = true;

    rd_init(&r, p, n);
    req_id = rd_u64(&r);
    rd_uuid(&r, &wm);
    c_inst = rd_u64(&r);
    c_seq = rd_u64(&r);
    if (r.err || !am_primary() || cells[x].group == cell_group)
        return;
    ss = &sstream[x];
    if (ss->state != ST_IDLE && ss->req_id == req_id)
        return;
    stream_reset(ss);
    for (int i = 0; i < 16; i++)
        if (wm.data[i])
            zero = false;
    ss->req_id = req_id;
    ss->state = ST_REPLAY;
    ss->bytes_sent = 0;
    ss->budget = (uint64) cell_p_budget_mb * 1024 * 1024;
    ss->have_cursor = false;
    ss->c_start_seq = my_c_seq;
    ss->ring_done = false;
    ss->heavy = zero || c_inst != my_c_inst || c_seq > my_c_seq || my_c_seq - c_seq > CRING - 64;
    if (!ss->heavy)
    {
        uuid_floor(&wm, &ss->cursor);
        ss->have_cursor = true;
        ss->c_from = c_seq;
    }
    ereport(LOG, (errmsg("agent: stream to %s starts (%s sync)", cells[x].name, ss->heavy ? "full" : "incremental")));
}

static void
send_p_batch(Conn *c, Buf *b, uint32 count)
{
    batch_end(b, count);
    conn_send(c, AF_P_BATCH, b->data, b->len);
}

static void
send_c_batch(Conn *c, uint64 seq, const char *batch, uint32 len)
{
    Buf b;

    buf_init(&b, len + 16);
    buf_u64(&b, my_c_inst);
    buf_u64(&b, seq);
    buf_put(&b, batch, len);
    conn_send(c, AF_C_BATCH, b.data, b.len);
}

static void
stream_finish(int x, SendStream *ss, Conn *c)
{
    Buf b;

    for (int i = 0; i < ss->ncap; i++)
        conn_send(c, ss->cap[i].type, ss->cap[i].data, ss->cap[i].len);
    for (int i = 0; i < ss->ncap; i++)
        pfree(ss->cap[i].data);
    ss->ncap = 0;
    ss->cap_bytes = 0;
    buf_init(&b, 16);
    buf_u64(&b, ss->req_id);
    conn_send(c, AF_SYNC_DONE, b.data, b.len);
    ss->state = ST_LIVE;
    (void) malloc_trim(0);
    ereport(LOG, (errmsg("agent: stream to %s is live (%llu bytes of posts sent)", cells[x].name, (unsigned long long) ss->bytes_sent)));
}

/* one chunk of the replay of stream x */
static void
stream_chunk(int x)
{
    SendStream *ss = &sstream[x];
    Conn *c = out_conn(x);
    char q[512], cur[40];
    Buf pb, cb;
    volatile uint32 pcount = 0, ccount = 0;
    volatile uint32 nrows = 0;
    pg_uuid_t lo, hi;
    volatile bool have_lo = false;
    MemoryContext old = CurrentMemoryContext;
    volatile bool ok = false;

    if (!c)
        return;
    if (ss->cap_overflow)
    {
        /* too much arrived while replaying: start the replay over as a full sync (the live part is re-sent with it) */
        bool heavy_next = true;

        stream_reset(ss);
        ss->state = ST_REPLAY;
        ss->heavy = heavy_next;
        ss->have_cursor = false;
        ss->bytes_sent = 0;
        ss->c_start_seq = my_c_seq;
        return;
    }
    if (ss->have_cursor)
        uuid_to_text(&ss->cursor, cur);
    if (ss->heavy)
        snprintf(q, sizeof(q),
                 "SELECT author_id, post_id, post_ts, body, media_key, entity_version FROM posts WHERE state = 'LIVE'%s%s%s "
                 "ORDER BY post_id DESC LIMIT %d",
                 ss->have_cursor ? " AND post_id < '" : "", ss->have_cursor ? cur : "", ss->have_cursor ? "'" : "", CHUNK);
    else
        snprintf(q, sizeof(q),
                 "SELECT author_id, post_id, post_ts, body, media_key, entity_version FROM posts WHERE state = 'LIVE' AND post_id > '%s' "
                 "ORDER BY post_id LIMIT %d",
                 cur, CHUNK);
    buf_init(&pb, 8192);
    batch_begin(&pb);
    buf_init(&cb, 1024);
    batch_begin(&cb);
    PG_TRY();
    {
        spi_begin();
        if (SPI_execute(q, true, 0) == SPI_OK_SELECT)
        {
            for (uint64 i = 0; i < SPI_processed; i++)
            {
                HeapTuple tup = SPI_tuptable->vals[i];
                TupleDesc td = SPI_tuptable->tupdesc;
                bool nl, nlm;
                pg_uuid_t *au = DatumGetUUIDP(SPI_getbinval(tup, td, 1, &nl));
                pg_uuid_t *po = DatumGetUUIDP(SPI_getbinval(tup, td, 2, &nl));
                int64 ts = DatumGetTimestampTz(SPI_getbinval(tup, td, 3, &nl)) / 1000 + PG_UNIX_MS;
                char *body = TextDatumGetCString(SPI_getbinval(tup, td, 4, &nl));
                Datum md = SPI_getbinval(tup, td, 5, &nlm);
                char *media = nlm ? NULL : TextDatumGetCString(md);
                uint64 ver = (uint64) DatumGetInt64(SPI_getbinval(tup, td, 6, &nl));
                uint32 m = effect_begin(&pb, EF_FOREIGN_POST);

                buf_uuid(&pb, au); buf_uuid(&pb, po); buf_i64(&pb, ts); buf_str(&pb, body, strlen(body));
                buf_u8(&pb, media != NULL); buf_str(&pb, media ? media : "", media ? strlen(media) : 0);
                buf_u8(&pb, 1); buf_u64(&pb, ver); buf_u8(&pb, 0); buf_i64(&pb, 0);
                effect_end(&pb, m);
                pcount++;
                nrows++;
                ss->bytes_sent += 96 + strlen(body) + (media ? strlen(media) : 0);
                if (!have_lo)
                {
                    lo = hi = *po;
                    have_lo = true;
                }
                else
                {
                    if (cell_uuid_cmp(po, &lo) < 0)
                        lo = *po;
                    if (cell_uuid_cmp(po, &hi) > 0)
                        hi = *po;
                }
                ss->cursor = *po;
                ss->have_cursor = true;
            }
        }
        if (have_lo)
        {
            char lot[37], hit[37];
            char q2[400];

            uuid_to_text(&lo, lot);
            uuid_to_text(&hi, hit);
            snprintf(q2, sizeof(q2),
                     "SELECT post_author_id, post_id, count(*) FROM like_marks WHERE post_id >= '%s' AND post_id <= '%s' AND active GROUP BY 1, 2",
                     lot, hit);
            if (SPI_execute(q2, true, 0) == SPI_OK_SELECT)
                for (uint64 i = 0; i < SPI_processed; i++)
                {
                    HeapTuple tup = SPI_tuptable->vals[i];
                    TupleDesc td = SPI_tuptable->tupdesc;
                    bool nl;
                    pg_uuid_t *au = DatumGetUUIDP(SPI_getbinval(tup, td, 1, &nl));
                    pg_uuid_t *po = DatumGetUUIDP(SPI_getbinval(tup, td, 2, &nl));
                    int64 cnt = DatumGetInt64(SPI_getbinval(tup, td, 3, &nl));
                    uint32 m = effect_begin(&cb, EF_COUNT);

                    buf_uuid(&cb, au); buf_uuid(&cb, po); buf_u32(&cb, (uint32) cnt);
                    effect_end(&cb, m);
                    ccount++;
                }
        }
        spi_end();
        ok = true;
    }
    PG_CATCH();
    {
        spi_fail();
    }
    PG_END_TRY();
    MemoryContextSwitchTo(old);
    if (!ok)
        return;
    if (pcount > 0)
        send_p_batch(c, &pb, pcount);
    if (ccount > 0)
    {
        batch_end(&cb, ccount);
        send_c_batch(c, ss->c_start_seq, cb.data, cb.len);
    }
    if (nrows < CHUNK || (ss->heavy && ss->bytes_sent >= ss->budget))
    {
        /* incremental: the counts that changed while the receiver was away */
        if (!ss->heavy && !ss->ring_done)
        {
            Buf rb;
            uint32 rc = 0;

            ss->ring_done = true;
            buf_init(&rb, 1024);
            batch_begin(&rb);
            for (uint64 s = ss->c_from + 1; s <= my_c_seq; s++)
            {
                const CRingEnt *e = &cring[s % CRING];
                uint32 m = effect_begin(&rb, EF_COUNT);

                buf_uuid(&rb, &e->author); buf_uuid(&rb, &e->post); buf_u32(&rb, e->count);
                effect_end(&rb, m);
                rc++;
            }
            if (rc > 0)
            {
                batch_end(&rb, rc);
                send_c_batch(c, my_c_seq, rb.data, rb.len);
            }
        }
        stream_finish(x, ss, c);
    }
}

static void
streams_step(void)
{
    for (int k = 0; k < ncells; k++)
    {
        int x = (stream_rr + k) % ncells;

        if (sstream[x].state == ST_REPLAY && out_conn(x) && conn_backlog(out_conn(x)) < (1u << 20))
        {
            stream_rr = x + 1;
            if (!am_primary())
                stream_reset(&sstream[x]);
            else
                stream_chunk(x);
            return;
        }
    }
}

/* ---- live: the broadcast queue ---- */

static void
ring_add(const pg_uuid_t *author, const pg_uuid_t *post, uint32 count)
{
    CRingEnt *e;

    my_c_seq++;
    e = &cring[my_c_seq % CRING];
    e->author = *author;
    e->post = *post;
    e->count = count;
}

static uint32
count_marks(const pg_uuid_t *author, const pg_uuid_t *post, bool *ok)
{
    char q[256], at[37], pt[37];
    volatile uint32 cnt = 0;

    uuid_to_text(author, at);
    uuid_to_text(post, pt);
    snprintf(q, sizeof(q), "SELECT count(*) FROM like_marks WHERE post_author_id = '%s' AND post_id = '%s' AND active", at, pt);
    *ok = false;
    PG_TRY();
    {
        spi_begin();
        if (SPI_execute(q, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
        {
            bool nl;

            cnt = (uint32) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &nl));
            *ok = true;
        }
        spi_end();
    }
    PG_CATCH();
    {
        spi_fail();
    }
    PG_END_TRY();
    MemoryContextSwitchTo(tmp_ctx);
    return cnt;
}

#define MAX_MARKS 64

static void
bcast_one(const char *batch, uint32 len)
{
    Rd r;
    uint32 count;
    Buf pb, cb;
    uint32 np = 0, nc = 0, nmarks = 0;
    pg_uuid_t mk_a[MAX_MARKS], mk_p[MAX_MARKS];
    bool mk_done[MAX_MARKS];
    bool any = false;

    for (int x = 0; x < ncells; x++)
        if (sstream[x].state != ST_IDLE)
            any = true;
    if (!any)
        return;
    buf_init(&pb, 1024);
    batch_begin(&pb);
    buf_init(&cb, 256);
    batch_begin(&cb);
    rd_init(&r, batch, len);
    count = rd_u32(&r);
    for (uint32 i = 0; i < count && !r.err; i++)
    {
        uint8 kind = rd_u8(&r);
        uint32 elen = rd_u32(&r);
        const char *body = r.p;

        if (r.err || (uint32) (r.end - r.p) < elen)
            break;
        r.p += elen;
        if (kind == EF_POST)
        {
            uint32 m = effect_begin(&pb, EF_FOREIGN_POST);

            buf_put(&pb, body, elen);
            effect_end(&pb, m);
            np++;
        }
        else if (kind == EF_COUNT && elen >= 36)
        {
            pg_uuid_t a, p;
            uint32 cnt;
            uint32 m = effect_begin(&cb, EF_COUNT);

            memcpy(&a, body, 16);
            memcpy(&p, body + 16, 16);
            memcpy(&cnt, body + 32, 4);
            buf_put(&cb, body, elen);
            effect_end(&cb, m);
            nc++;
            ring_add(&a, &p, cnt);
            for (uint32 k = 0; k < nmarks; k++)
                if (memcmp(&mk_a[k], &a, 16) == 0 && memcmp(&mk_p[k], &p, 16) == 0)
                    mk_done[k] = true;
        }
        else if (kind == EF_LIKE_MARK && elen >= 32 && nmarks < MAX_MARKS)
        {
            memcpy(&mk_a[nmarks], body, 16);
            memcpy(&mk_p[nmarks], body + 16, 16);
            mk_done[nmarks] = false;
            nmarks++;
        }
    }
    /* a like mark whose batch carried no count: ask the table */
    for (uint32 k = 0; k < nmarks; k++)
    {
        bool done = mk_done[k];

        for (uint32 j = 0; j < k && !done; j++)
            if (memcmp(&mk_a[j], &mk_a[k], 16) == 0 && memcmp(&mk_p[j], &mk_p[k], 16) == 0)
                done = true;
        if (!done)
        {
            bool ok;
            uint32 cnt = count_marks(&mk_a[k], &mk_p[k], &ok);

            if (ok)
            {
                uint32 m = effect_begin(&cb, EF_COUNT);

                buf_uuid(&cb, &mk_a[k]); buf_uuid(&cb, &mk_p[k]); buf_u32(&cb, cnt);
                effect_end(&cb, m);
                nc++;
                ring_add(&mk_a[k], &mk_p[k], cnt);
            }
        }
    }
    if (np == 0 && nc == 0)
        return;
    batch_end(&pb, np);
    batch_end(&cb, nc);
    for (int x = 0; x < ncells; x++)
    {
        SendStream *ss = &sstream[x];
        Conn *c;
        Buf cf;

        if (ss->state == ST_IDLE)
            continue;
        if (ss->state == ST_REPLAY)
        {
            if (np)
                stream_capture(ss, AF_P_BATCH, pb.data, pb.len);
            if (nc)
            {
                buf_init(&cf, cb.len + 16);
                buf_u64(&cf, my_c_inst);
                buf_u64(&cf, my_c_seq);
                buf_put(&cf, cb.data, cb.len);
                stream_capture(ss, AF_C_BATCH, cf.data, cf.len);
            }
            continue;
        }
        if (!(c = out_conn(x)))
        {
            stream_reset(ss);
            continue;
        }
        if (np)
            conn_send(c, AF_P_BATCH, pb.data, pb.len);
        if (nc && c->used)
            send_c_batch(c, my_c_seq, cb.data, cb.len);
    }
}

static void
bcast_drain(void)
{
    QueueEntry e;
    int n = 0;
    bool primary = am_primary() && cell_k > 1;

    while (n < 64 && queue_pop(Q_BCAST, &e))
    {
        n++;
        if (primary)
            bcast_one(e.batch, e.len);
    }
}

/* ---- receiving side ---- */

static void
on_p_batch(Conn *c, const char *p, uint32 n)
{
    int g = cells[c->peer].group;
    Rd r;
    uint32 count;

    if (g <= 0 || g >= MAX_GROUPS || g == cell_group)
        return;
    if (queue_depth(Q_APPLY) > 32)
    {
        rsrc[g].lost = true;
        return;
    }
    rd_init(&r, p, n);
    count = rd_u32(&r);
    for (uint32 i = 0; i < count && !r.err; i++)
    {
        uint8 kind = rd_u8(&r);
        uint32 elen = rd_u32(&r);
        const char *body = r.p;

        if (r.err || (uint32) (r.end - r.p) < elen)
            break;
        r.p += elen;
        if (kind == EF_FOREIGN_POST && elen >= 32)
        {
            pg_uuid_t pid;

            memcpy(&pid, body + 16, 16);
            if (cell_uuid_cmp(&pid, &rsrc[g].p_wm) > 0)
                rsrc[g].p_wm = pid;
        }
    }
    queue_push(Q_APPLY, 0, p, n);
}

static void
on_c_batch(Conn *c, const char *p, uint32 n)
{
    int g = cells[c->peer].group;
    Rd r;
    uint64 inst, seq;

    if (g <= 0 || g >= MAX_GROUPS || g == cell_group || n < 16)
        return;
    rd_init(&r, p, n);
    inst = rd_u64(&r);
    seq = rd_u64(&r);
    if (queue_depth(Q_APPLY) > 32)
    {
        rsrc[g].lost = true;
        return;
    }
    if (rsrc[g].c_inst != inst)
    {
        rsrc[g].c_inst = inst;
        rsrc[g].c_seq = seq;
    }
    else if (seq > rsrc[g].c_seq)
        rsrc[g].c_seq = seq;
    queue_push(Q_APPLY, 0, p + 16, n - 16);
}

static void
on_sync_done(Conn *c, const char *p, uint32 n)
{
    int g = cells[c->peer].group;
    Rd r;
    uint64 req_id;

    rd_init(&r, p, n);
    req_id = rd_u64(&r);
    if (g <= 0 || g >= MAX_GROUPS || r.err)
        return;
    if (rsrc[g].req_id == req_id && !rsrc[g].lost)
    {
        rsrc[g].caught_up = true;
        rsrc[g].wm_valid = true;
    }
}

static void
streams_receiver_tick(int64 now)
{
    bool all = true;
    bool resync = false;

    if (cell_k <= 1)
    {
        if (!cell_status->p_caught_up)
        {
            SpinLockAcquire(&cell_status->mutex);
            cell_status->p_caught_up = 1;
            SpinLockRelease(&cell_status->mutex);
        }
        return;
    }
    if (cell_status->resync_p)
    {
        SpinLockAcquire(&cell_status->mutex);
        cell_status->resync_p = 0;
        SpinLockRelease(&cell_status->mutex);
        resync = true;
        ereport(LOG, (errmsg("agent: the serving worker asked for a new P sync")));
    }
    for (int g = 1; g <= cell_k && g < MAX_GROUPS; g++)
    {
        RecvSrc *rs = &rsrc[g];
        int p;
        bool fresh = false;

        if (g == cell_group)
            continue;
        if (resync)
        {
            memset(&rs->p_wm, 0, sizeof(rs->p_wm));
            rs->wm_valid = false;
            rs->c_inst = rs->c_seq = 0;
            rs->caught_up = false;
            rs->lost = true;
        }
        if (rs->lost && queue_depth(Q_APPLY) < 8)
        {
            rs->lost = false;
            rs->wm_valid = false;
            memset(&rs->p_wm, 0, sizeof(rs->p_wm));
            rs->c_inst = rs->c_seq = 0;
            rs->caught_up = false;
            fresh = true;
        }
        p = group_primary(g, now);
        if (p < 0)
        {
            rs->caught_up = false;
            rs->primary_cell = -1;
            all = false;
            continue;
        }
        if (rs->primary_cell != p || rs->primary_epoch != cells[p].epoch || rs->primary_inc != cells[p].incarnation ||
            rs->primary_gen != cells[p].out_gen)
        {
            rs->primary_cell = p;
            rs->primary_epoch = cells[p].epoch;
            rs->primary_inc = cells[p].incarnation;
            rs->primary_gen = cells[p].out_gen;
            rs->caught_up = false;
            fresh = true;
        }
        if (fresh)
            rs->req_id = pg_prng_uint64(&pg_global_prng_state) | 1;
        if (!rs->caught_up)
            all = false;
        if (fresh || now - rs->req_at >= (rs->caught_up ? 5000 : 1000))
        {
            Conn *c = out_conn(p);

            if (c)
            {
                Buf b;
                pg_uuid_t wm = rs->p_wm;

                if (!rs->wm_valid)
                    memset(&wm, 0, sizeof(wm));
                buf_init(&b, 64);
                buf_u64(&b, rs->req_id);
                buf_uuid(&b, &wm);
                buf_u64(&b, rs->wm_valid ? rs->c_inst : 0);
                buf_u64(&b, rs->wm_valid ? rs->c_seq : 0);
                conn_send(c, AF_STREAM_REQ, b.data, b.len);
                rs->req_at = now;
            }
        }
    }
    if (cell_status->p_caught_up != (all ? 1 : 0))
    {
        SpinLockAcquire(&cell_status->mutex);
        cell_status->p_caught_up = all ? 1 : 0;
        SpinLockRelease(&cell_status->mutex);
    }
}

/* a connection from a source group's primary closed: it has to be asked again */
static void
streams_conn_lost(int peer)
{
    int g = cells[peer].group;

    if (g > 0 && g < MAX_GROUPS && g != cell_group && rsrc[g].primary_cell == peer)
        rsrc[g].caught_up = false;
    stream_reset(&sstream[peer]);
}

static void
on_other_frame(Conn *c, uint8 type, const char *p, uint32 n)
{
    switch (type)
    {
        case AF_STREAM_REQ:
            on_stream_req(c, p, n);
            break;
        case AF_P_BATCH:
            on_p_batch(c, p, n);
            break;
        case AF_C_BATCH:
            on_c_batch(c, p, n);
            break;
        case AF_SYNC_DONE:
            on_sync_done(c, p, n);
            break;
        case AF_OUTBOX:
            on_outbox(c, p, n);
            break;
        case AF_OUTBOX_ACK:
            on_outbox_ack(c, p, n);
            break;
        default:
            break;
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* the cluster map and the status block                                                              */
/* ------------------------------------------------------------------------------------------------ */

/* the elected primary of group g: live claimant of the highest epoch */
static int
group_primary(int g, int64 now)
{
    int best = -1;
    uint32 be = 0;

    if (g == cell_group)
    {
        int p = last_out.primary;

        return (p >= 0 && p < ngrp) ? grp_cell[p] : -1;
    }
    for (int i = 0; i < ncells; i++)
    {
        if (cells[i].group != g || !alive(i, now) || cells[i].role != SM_ROLE_PRIMARY)
            continue;
        if (best < 0 || cells[i].epoch > be)
        {
            best = i;
            be = cells[i].epoch;
        }
    }
    return best;
}

static void
render_map(int64 now)
{
    char *t = map_tail;
    size_t cap = sizeof(map_tail), used = 0;
    char full[CELL_MAP_BYTES + 1024];

#define APP(...) do { if (used < cap) used += (size_t) snprintf(t + used, cap - used, __VA_ARGS__); } while (0)
    APP("\"k\":%d,\"groups\":[", cell_k);
    for (int g = 1; g <= cell_k; g++)
    {
        int p = group_primary(g, now);
        uint32 epoch = 0;
        bool first = true;

        for (int i = 0; i < ncells; i++)
            if (cells[i].group == g)
            {
                uint32 e = cells[i].self ? last_out.epoch : cells[i].epoch;

                if (cells[i].self || cells[i].seen)
                    epoch = Max(epoch, e);
            }
        if (p >= 0)
            epoch = cells[p].self ? last_out.epoch : cells[p].epoch;
        APP("%s{\"g\":%d,\"epoch\":%u,\"primary\":\"%s\",\"members\":[", g > 1 ? "," : "", g, epoch, p >= 0 ? cells[p].name : "");
        for (int i = 0; i < ncells; i++)
        {
            bool al, srv, ld;

            if (cells[i].group != g)
                continue;
            al = alive(i, now);
            if (cells[i].self)
            {
                srv = last_out.serving != 0;
                ld = cell_status->loaded != 0;
            }
            else
            {
                srv = al && cells[i].serving;
                ld = al && cells[i].loaded;
            }
            APP("%s{\"name\":\"%s\",\"host\":\"%s\",\"port\":%d,\"role\":\"%s\",\"serving\":%s,\"loaded\":%s,\"alive\":%s}", first ? "" : ",",
                cells[i].name, cells[i].name, CELL_SERVING_PORT, i == p ? "primary" : "standby", srv ? "true" : "false", ld ? "true" : "false",
                al ? "true" : "false");
            first = false;
        }
        APP("]}");
    }
    APP("]}");
#undef APP
    if (map_have && strcmp(map_tail, "") != 0)
    {
        /* unchanged? compare with what is in the status block */
    }
    {
        static char prev[sizeof(map_tail)];
        uint64 ver;
        int len;

        if (map_have && strcmp(prev, map_tail) == 0)
            return;
        memcpy(prev, map_tail, sizeof(prev));
        SpinLockAcquire(&cell_status->mutex);
        ver = cell_status->map_version + 1;
        SpinLockRelease(&cell_status->mutex);
        len = snprintf(full, sizeof(full), "{\"version\":" UINT64_FORMAT ",%s", ver, map_tail);
        if (len >= CELL_MAP_BYTES)
        {
            ereport(LOG, (errmsg("agent: the cluster map (%d bytes) does not fit the status block", len)));
            return;
        }
        SpinLockAcquire(&cell_status->mutex);
        memcpy(cell_status->map_json, full, (size_t) len);
        cell_status->map_len = (uint32) len;
        cell_status->map_version = ver;
        SpinLockRelease(&cell_status->mutex);
        map_have = true;
        ereport(LOG, (errmsg("agent: cluster map version " UINT64_FORMAT ": %s", ver, full)));
    }
}

static void
publish_status(void)
{
    const SmOut *o = &last_out;
    const char *pn = (o->primary >= 0 && o->primary < ngrp) ? cells[grp_cell[o->primary]].name : "";

    SpinLockAcquire(&cell_status->mutex);
    cell_status->epoch = o->epoch;
    cell_status->role = o->role;
    cell_status->serving_allowed = o->serving;
    cell_status->writes_allowed = o->writes;
#ifdef CELL_STATUS_HAS_SERVING_UNTIL
    cell_status->serving_until_ms = mono_ms() + 60;
#endif
    snprintf(cell_status->primary_name, CELL_NAME_LEN, "%s", pn);
    SpinLockRelease(&cell_status->mutex);
}

static void
agent_exit_cb(int code, Datum arg)
{
    if (cell_status)
    {
        SpinLockAcquire(&cell_status->mutex);
        cell_status->serving_allowed = 0;
        cell_status->writes_allowed = 0;
        cell_status->agent_latch = NULL;
        SpinLockRelease(&cell_status->mutex);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* actions of the state machine                                                                      */
/* ------------------------------------------------------------------------------------------------ */

static void
do_promote(const SmOut *o)
{
    volatile bool ok = false;

    conf_mask = o->promote_sync_mask;
    conf_write();
    PG_TRY();
    {
        spi_begin();
        if (SPI_execute("SELECT pg_promote(false)", false, 0) == SPI_OK_SELECT)
            ok = true;
        spi_end();
    }
    PG_CATCH();
    {
        spi_fail();
    }
    PG_END_TRY();
    MemoryContextSwitchTo(tmp_ctx);
    ereport(LOG, (errmsg("agent: pg_promote requested for epoch %u: %s", o->promote_epoch, ok ? "ok" : "failed")));
    force_facts_at = mono_ms() + 5;
}

static void
do_update_group_state(uint32 epoch)
{
    char q[256];

    snprintf(q, sizeof(q),
             "SET LOCAL synchronous_commit = local; "
             "INSERT INTO group_state(id, epoch, primary_name) VALUES (1, %u, '%s') "
             "ON CONFLICT (id) DO UPDATE SET epoch = EXCLUDED.epoch, primary_name = EXCLUDED.primary_name",
             epoch, cell_name);
    PG_TRY();
    {
        spi_begin();
        SPI_execute(q, false, 0);
        spi_end();
    }
    PG_CATCH();
    {
        spi_fail();
    }
    PG_END_TRY();
    MemoryContextSwitchTo(tmp_ctx);
    ereport(LOG, (errmsg("agent: group_state updated: epoch %u, primary %s", epoch, cell_name)));
    force_facts_at = mono_ms() + 1;
}

static void
do_rejoin(int member, bool clear_vote)
{
    char path[MAXPGPATH];
    const char *src = (member >= 0 && member < ngrp) ? cells[grp_cell[member]].name : "";
    char content[64];

    if (clear_vote)
    {
        snprintf(path, sizeof(path), "%s/cell-vote", state_dir);
        unlink(path);
        own.persisted_vote = 0;
    }
    snprintf(content, sizeof(content), "%s\n", src);
    (void) write_file_atomic(DataDir, "REJOIN", content, true);
    SpinLockAcquire(&cell_status->mutex);
    cell_status->rejoin_requested = 1;
    snprintf(cell_status->rejoin_source, CELL_NAME_LEN, "%s", src);
    SpinLockRelease(&cell_status->mutex);
    ereport(LOG, (errmsg("agent: rejoin requested from %s", src[0] ? src : "(unknown)")));
}

static void
exec_actions(const SmOut *o)
{
    if (o->persist_vote)
    {
        write_state_epoch("cell-vote", o->vote_epoch);
        own.persisted_vote = o->vote_epoch;
    }
    if (o->persist_promote)
    {
        if (o->promote_stored == 0)
        {
            char path[MAXPGPATH];

            snprintf(path, sizeof(path), "%s/cell-promoted", state_dir);
            unlink(path);
        }
        else
            write_state_epoch("cell-promoted", o->promote_stored);
        own.persisted_promote = o->promote_stored;
    }
    if (o->detach)
    {
        conf_up[0] = 0;
        conf_write();
        if (wal_receiver_pid > 0)
            (void) kill(wal_receiver_pid, SIGTERM);
    }
    if (o->follow && o->follow_idx >= 0 && o->follow_idx < ngrp)
    {
        snprintf(conf_up, sizeof(conf_up), "%s", cells[grp_cell[o->follow_idx]].name);
        conf_write();
    }
    if (o->promote)
        do_promote(o);
    if (o->update_group_state)
        do_update_group_state(o->gs_epoch);
    if (o->rejoin)
        do_rejoin(o->rejoin_idx, o->clear_vote);
    /* the synchronous set the state machine wants (primary) */
    if (!own.in_recovery && o->role == SM_ROLE_PRIMARY && !o->promote && o->want_sync_mask != conf_mask)
    {
        ereport(LOG, (errmsg("agent: synchronous set 0x%x -> 0x%x", conf_mask, o->want_sync_mask)));
        conf_mask = o->want_sync_mask;
        conf_write();
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* the tick                                                                                          */
/* ------------------------------------------------------------------------------------------------ */

static void
trace_state(int64 now)
{
    static int64 next;
    char buf[600];
    int n;

    if (!trace_on || now < next)
        return;
    next = now + 250;
    n = snprintf(buf, sizeof(buf), "trace: %s role=%d epoch=%u srv=%d wr=%d mask=%x streaming=%x recv=%d up=%d lease_ok=%d quiet=%d flush=%llu apply=%llu",
                 own.in_recovery ? "standby" : "primary", last_out.role, last_out.epoch, last_out.serving, last_out.writes, own.applied_sync_mask,
                 own.streaming_mask, own.receiving, own.upstream, sm.lease_ok, sm_in_quiet(&sm, now), (unsigned long long) own.flush_lsn,
                 (unsigned long long) own.apply_lsn);
    for (int i = 0; i < ngrp; i++)
    {
        const SmPeer *q = &sm.peer[i];

        if (i == sm.p.self)
            continue;
        n += snprintf(buf + n, sizeof(buf) - n, " | m%d alive=%d ackage=%lld cfg=%d wadd=%d/%llu papply=%llu role=%d ep=%u g=%d", i, sm_peer_alive(&sm, i, now),
                      q->acked_send ? (long long) (now - q->acked_send) : -1LL, q->in_cfg, q->w_add_valid, (unsigned long long) q->w_add,
                      (unsigned long long) q->hb.apply_lsn, q->hb.role, q->hb.epoch, q->hb.grant);
    }
    n += snprintf(buf + n, sizeof(buf) - n, " | lease_until_in=%lld lp=%d le=%u primary_idx=%d", (long long) (sm.lease_until - now), sm.lease_primary, sm.lease_epoch,
                  sm.primary_idx);
    ereport(LOG, (errmsg("agent: %s", buf)));
}

static void
agent_tick(int64 now)
{
    SmOut out;

    if (now >= facts_at + FACTS_MS || (force_facts_at && now >= force_facts_at))
    {
        facts_at = now;
        force_facts_at = 0;
        (void) collect_facts(now);
    }
    own.now = now;
    own.loaded = cell_status->loaded;
    own.map_version = cell_status->map_version;
    sm_tick(&sm, &own, &out);
    have_tick = true;
    last_out = out;
    exec_actions(&out);
    /* the flags persist, the edge actions of this tick are consumed */
    last_out.promote = last_out.follow = last_out.detach = last_out.rejoin = last_out.update_group_state = false;
    publish_status();
    trace_state(now);
}

/* ------------------------------------------------------------------------------------------------ */

void
agent_worker_main(Datum arg)
{
    struct sockaddr_in a;
    int one = 1;
    SmParams sp;

    /* Big buffers (stream chunks) must go back to the system when freed: no dynamic mmap threshold, small trim threshold. */
    (void) mallopt(M_MMAP_THRESHOLD, 64 * 1024);
    (void) mallopt(M_TRIM_THRESHOLD, 256 * 1024);
    pqsignal(SIGTERM, die);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);

    agent_ctx = AllocSetContextCreate(TopMemoryContext, "cell agent", ALLOCSET_DEFAULT_SIZES);
    tmp_ctx = AllocSetContextCreate(agent_ctx, "cell agent tmp", ALLOCSET_DEFAULT_SIZES);
    MemoryContextSwitchTo(tmp_ctx);
    parse_cells();
    init_state_dir();
    conf_load();
    trace_on = getenv("CELL_AGENT_TRACE") != NULL;
    memset(&own, 0, sizeof(own));
    own.upstream = -1;
    own.persisted_vote = read_state_epoch("cell-vote");
    own.persisted_promote = read_state_epoch("cell-promoted");

    memset(&sp, 0, sizeof(sp));
    sp.self = cells[self_idx].midx;
    sp.L = CELL_LEASE_MS;
    sp.slack = 30;
    sp.vote_ms = 5 * CELL_LEASE_MS;
    sp.log = sm_log_cb;
    sm_init(&sm, &sp, mono_ms(), pg_prng_uint64(&pg_global_prng_state) | 1);

    SpinLockAcquire(&cell_status->mutex);
    cell_status->agent_latch = MyLatch;
    cell_status->agent_pid = MyProcPid;
    cell_status->serving_allowed = 0;
    cell_status->writes_allowed = 0;
    cell_status->rejoin_requested = 0;
    SpinLockRelease(&cell_status->mutex);
    on_proc_exit(agent_exit_cb, 0);
    queue_attach(Q_BCAST);
    my_c_inst = pg_prng_uint64(&pg_global_prng_state) | 1;

    lfd = socket(AF_INET, SOCK_STREAM, 0);
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons(CELL_AGENT_PORT);
    if (bind(lfd, (struct sockaddr *) &a, sizeof(a)) < 0 || listen(lfd, 64) < 0)
        ereport(FATAL, (errmsg("agent: cannot listen on %d: %m", CELL_AGENT_PORT)));
    pg_set_noblock(lfd);
    ereport(LOG, (errmsg("agent: %s (group %d, member %d of %d) listening on %d; %d cells; state in %s", cell_name, cell_group, cells[self_idx].midx, ngrp,
                         CELL_AGENT_PORT, ncells, state_dir)));

    for (;;)
    {
        WaitEvent ev[MAX_EV];
        int64 now = mono_ms(), next, timeout;
        int nev;

        MemoryContextSwitchTo(tmp_ctx);
        PG_TRY();
        {
            next = Min(Min(hb_at, conn_at), Min(map_at, tick_at));
            if (force_facts_at && force_facts_at < next)
                next = force_facts_at;
            timeout = next - now;
            if (timeout < 1)
                timeout = 1;
            if (timeout > 50)
                timeout = 50;
            if (jobs_active() && timeout > 2)
                timeout = 2;
            for (int i = 0; i < ncells; i++)
                if (sstream[i].state == ST_REPLAY && timeout > 1)
                    timeout = 1;
            if (wes_dirty)
                wes_rebuild();
            nev = WaitEventSetWait(wes, timeout, ev, MAX_EV, PG_WAIT_EXTENSION);
            for (int i = 0; i < nev; i++)
            {
                if (ev[i].events & WL_LATCH_SET)
                {
                    ResetLatch(MyLatch);
                    outbox_kick = true;
                }
                else if (ev[i].user_data == LISTEN_TAG)
                    accept_conns();
                else if (ev[i].user_data)
                {
                    Conn *c = ev[i].user_data;

                    if (!c->used)
                        continue;
                    if (ev[i].events & WL_SOCKET_WRITEABLE)
                        conn_writable(c);
                    if (c->used && (ev[i].events & WL_SOCKET_READABLE))
                        conn_readable(c);
                }
            }
            CHECK_FOR_INTERRUPTS();
            if (ConfigReloadPending)
            {
                ConfigReloadPending = false;
                ProcessConfigFile(PGC_SIGHUP);
                force_facts_at = mono_ms();
            }
            now = mono_ms();
            if (now >= conn_at)
            {
                conn_at = now + 50;
                for (int i = 0; i < ncells; i++)
                    if (!cells[i].self)
                        try_connect(i, now);
            }
            if (now >= tick_at || (force_facts_at && now >= force_facts_at))
            {
                tick_at = now + TICK_MS;
                agent_tick(now);
            }
            if (now >= hb_at)
            {
                hb_at = now + CELL_HEARTBEAT_MS;
                send_heartbeats(now);
            }
            bcast_drain();
            recv_jobs_poll();
            ack_flush();
            streams_step();
            if (now >= rtick_at)
            {
                rtick_at = now + 100;
                streams_receiver_tick(now);
            }
            if (am_primary() && (outbox_kick || now >= outbox_at))
            {
                bool inflight = false;

                for (int i = 0; i < MAX_FLIGHTS && !inflight; i++)
                    inflight = flights[i].used;
                outbox_kick = false;
                outbox_at = now + (inflight ? 20 : 200);
                outbox_poll(now);
            }
            if (now >= map_at)
            {
                map_at = now + 50;
                render_map(now);
            }
        }
        PG_CATCH();
        {
            EmitErrorReport();
            FlushErrorState();
            if (IsTransactionState() || IsAbortedTransactionBlockState())
                AbortCurrentTransaction();
            MemoryContextSwitchTo(tmp_ctx);
            pg_usleep(10000);
        }
        PG_END_TRY();
        MemoryContextReset(tmp_ctx);
        MemoryContextSwitchTo(tmp_ctx);
    }
}
