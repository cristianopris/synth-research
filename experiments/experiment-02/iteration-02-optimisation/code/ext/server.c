/*
 * server.c — the serving background worker (IMPLEMENTATION-SPEC-2.md sections 3, 5.1, 5.2, 6.1, 9). Owner: Coder 2.
 *
 * One single-threaded event loop (WaitEventSet over: the worker's latch, the listening socket on 7000, every
 * client and peer socket) that owns the serving memory (a State). Each iteration first drains the apply queue
 * (so every acknowledged write is in memory before any request that follows it is looked at), then handles the
 * socket events, then the writer completions, deadlines and maintenance.
 *
 * Frames: u32 len (bytes after this field), u32 req_id, u8 type, payload (little-endian). Types are cell.h's
 * CellFrameType. Everything is non-blocking; partial frames are buffered per connection. Requests that wait for
 * something (a writer slot, a peer, a scatter gather, an `exists` answer) live in a Pend until they finish.
 *
 * Test hook: with the environment variable CELL_FORCE_ALLOWED=1 the worker behaves as if the agent had set
 * role = primary, serving_allowed = 1 and writes_allowed = 1 (a single cell without an agent); =2: as a standby
 * holding a valid lease (serving only).
 */
#include "cell.h"
#include "proto.h"

#include "access/transam.h"
#include "access/xact.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "replication/walreceiver.h"
#include "postmaster/interrupt.h"
#include "replication/syncrep.h"
#include "replication/walsender.h"
#include "replication/walsender_private.h"
#include "storage/lwlock.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/spin.h"
#include "storage/waiteventset.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdarg.h>
#include <sys/socket.h>
#include <unistd.h>

/* ---------------------------------------------------------------------------------------------- */
/* Limits                                                                                           */
/* ---------------------------------------------------------------------------------------------- */

#define MAX_CONNS 1024
#define MAX_PENDS 8192
#define MAX_RPCS 16384
#define WQ_CAP 256                  /* bounded wait queue for writer slots */
#define MAX_INFLIGHT 4096           /* above this: overloaded */
#define MAX_FRAME_BYTES (32 * 1024 * 1024)
#define MAX_GROUPS 64
#define MAX_MEMBERS 8
#define SCATTER_DEADLINE_MS 200
#define EXISTS_DEADLINE_MS 100
#define MAX_HOPS 2
#define SUSPECT_SLOTS 8192

enum PendKind { PK_FREE = 0, PK_WQ, PK_SLOT, PK_FWD, PK_SCATTER, PK_EXISTS };
enum RpcKind { RK_FWD = 1, RK_SCATTER, RK_EXISTS };

typedef struct Conn Conn;
struct Conn {
    int fd;
    uint32 id;                 /* 0 = free / closed */
    bool outgoing;             /* connection to a peer cell */
    int peer;                  /* peer index when outgoing */
    bool connecting;
    bool dead;
    bool dirty;                /* has unsent output */
    bool want_write;
    int pos;                   /* position in the wait event set */
    int64 connect_started;
    char *in;
    uint32 in_len, in_off, in_cap;
    char *out;
    uint32 out_len, out_off, out_cap;
    uint64 queued_total;       /* bytes ever queued / sent (outgoing: to tell whether a frame left) */
    uint64 sent_total;
    Conn *next_free;
};

typedef struct ClientRef { Conn *c; uint32 id; } ClientRef;

struct ScatterState;
typedef struct Pend {
    uint8 kind;
    uint8 op;
    uint8 hops;
    bool change;
    bool orphan;               /* the client was answered already (timed out in a writer slot) */
    uint32 gen;
    ClientRef ref;
    uint32 req_id;
    int64 start, deadline, orig_deadline;
    pg_uuid_t actor, key;
    char *payload;             /* copy of the type-1 payload (queued writes, exists continuation) */
    uint32 plen;
    int slot;
    uint32 rpc;
    struct ScatterState *sc;
    int next_free;
} Pend;

typedef struct Rpc {
    uint32 gen;
    bool used;
    uint8 kind;
    int pend;
    uint32 pend_gen;
    int peer;
    int group;
    uint64 frame_end;
    int next_free;
} Rpc;

typedef struct Peer {
    char name[CELL_NAME_LEN];
    char host[64];
    int group;
    int port;
    bool resolved;
    struct sockaddr_in addr;
    Conn *conn;
    int64 next_attempt;
    bool is_self;
} Peer;

typedef struct MapMember {
    char name[CELL_NAME_LEN];
    int peer;                  /* index into peers, -1 for this cell */
    bool serving, loaded, alive, primary;
} MapMember;

typedef struct MapGroup {
    int nmem;
    char primary[CELL_NAME_LEN];
    MapMember mem[MAX_MEMBERS];
    int rr;
} MapGroup;

typedef struct ScatterState {
    MemoryContext cx;
    FeedLocal *fl;
    FeedCand *extra;
    int n_extra, cap_extra;
    int outstanding;
    bool incomplete;
    pg_uuid_t viewer;
} ScatterState;

typedef struct Suspect {
    pg_uuid_t actor, key;
    int64 hard_until;          /* mono ms; 0 = free; the entry is dropped after this */
    bool in_flight;
    uint64 seq_first, seq_last;     /* outbox acknowledgement range of a timed-out change (0 = none) */
    XLogRecPtr lsn;                 /* WAL position that must be confirmed by the synchronous standbys */
} Suspect;

typedef struct PendingApply {
    TransactionId xid;
    uint32 len;
    char *batch;
} PendingApply;

/* ---------------------------------------------------------------------------------------------- */
/* Globals                                                                                          */
/* ---------------------------------------------------------------------------------------------- */

static MemoryContext srv_ctx;      /* lives as long as the worker */
static MemoryContext req_ctx;      /* reset after every loop iteration */
static State *state = NULL;
static WaitEventSet *wes = NULL;
static bool wes_dirty = true;
static int listen_fd = -1;
static int64 now = 0;
static bool loaded = false;

static Conn **conns = NULL;        /* active connections */
static int nconns = 0;
static Conn *conn_freelist = NULL;
static uint32 next_conn_id = 1;

static Pend *pends = NULL;
static int pend_free = -1;
static int pend_hw = 0;
static int n_pend = 0;

static Rpc *rpcs = NULL;
static int rpc_free = -1;
static int rpc_hw = 0;

static struct { int idx; uint32 gen; } wq[WQ_CAP];
static int wq_head = 0, wq_len = 0;
static int slot_pend[CELL_WRITERS];
static uint32 slot_pend_gen[CELL_WRITERS];

static Peer peers[CELL_MAX_CELLS];
static int npeers = 0;
static MapGroup map_groups[MAX_GROUPS + 1];
static uint64 map_version_seen = (uint64) -1;
static bool map_valid = false;

static Suspect suspects[SUSPECT_SLOTS];

static PendingApply *pending_apply = NULL;
static int n_pending_apply = 0, cap_pending_apply = 0;

static int64 last_scan = 0;
static int64 last_load_attempt = 0;

/* statistics */
static const char *const op_names[24] = {
    "other", "register", "change_display_name", "delete_account", "lookup_user", "lookup_handle", "follow",
    "unfollow", "block", "unblock", "list_following", "create_post", "delete_post", "read_post", "like", "unlike",
    "comment", "reply", "delete_comment", "read_comments", "read_replies", "read_feed", "read_author_posts",
    "request_outcome"
};
static uint64 st_counts[24][8];
static const int64 lat_edges_us[13] = {100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000, 250000,
                                       500000, 1000000};
static uint64 st_lat[2][14];
static uint64 st_forwarded, st_fwd_failed, st_scatters, st_scatter_incomplete, st_exists, st_orphans;
static uint64 st_rebuilds;
static double st_last_rebuild_s;

/* ---------------------------------------------------------------------------------------------- */
/* Small helpers                                                                                    */
/* ---------------------------------------------------------------------------------------------- */

/* force_mode (test hook, env CELL_FORCE_ALLOWED): 1 = act as a primary whose agent allows serving and writing,
 * 2 = act as a standby whose lease is valid (serving only); 0 = follow the agent's status block. */
static int force_mode = 0;
/* The agent refreshes serving_until_ms every tick: after a pause (docker unpause) both processes were frozen and the
 * flags are stale, so they count as 0 once the bound has passed. */
static inline bool status_fresh(void) { return mono_ms() <= cell_status->serving_until_ms; }
/* A cell serves reads only with a valid lease AND P in place (p_ready: every other group's P sync completed since the
 * last rebuild); the agent folds both into serving_allowed, and p_ready is checked here again because a rebuild clears
 * it at once while serving_allowed is refreshed by the agent's next tick. */
static inline bool serving_ok(void) { return force_mode != 0 || (cell_status->serving_allowed && cell_status->p_ready && status_fresh()); }
static inline bool writes_ok(void) { return force_mode == 1 || (force_mode == 0 && cell_status->writes_allowed && status_fresh()); }
static inline bool is_primary(void) { return force_mode == 1 || (force_mode == 0 && cell_status->role == 1); }

static void bprintf(Buf *b, const char *fmt, ...) pg_attribute_printf(2, 3);
static void
bprintf(Buf *b, const char *fmt, ...)
{
    char tmp[512];
    va_list ap;
    int n;

    va_start(ap, fmt);
    n = vsnprintf(tmp, sizeof(tmp), fmt, ap);
    va_end(ap);
    if (n < 0)
        return;
    if ((size_t) n < sizeof(tmp))
        buf_put(b, tmp, (uint32) n);
    else
    {
        char *big = palloc(n + 1);

        va_start(ap, fmt);
        vsnprintf(big, n + 1, fmt, ap);
        va_end(ap);
        buf_put(b, big, (uint32) n);
        pfree(big);
    }
}

static void
bputs(Buf *b, const char *s)
{
    buf_put(b, s, (uint32) strlen(s));
}

static inline uint32 le32(const char *p) { uint32 v; memcpy(&v, p, 4); return v; }

static bool
uuid_eq(const pg_uuid_t *a, const pg_uuid_t *b)
{
    return memcmp(a->data, b->data, UUID_LEN) == 0;
}

static uint32
uuid_hash32(const pg_uuid_t *a, const pg_uuid_t *b)
{
    return (uint32) (fnv1a64(a->data, UUID_LEN) ^ (fnv1a64(b->data, UUID_LEN) * 31));
}

/*
 * ---- suspect keys: changes whose settlement is unknown ------------------------------------------------
 * A change is acknowledged only after its commit is replicated to the synchronous set and its safety facts are in
 * every other group. Memory already holds it once the writer has committed (and pushed) it, so a retry or a
 * request_outcome must not be answered from memory while that is not yet true. A key is suspect while its request is
 * in flight, and after a timed_out answer until (a) the WAL position that was current then has been confirmed by the
 * synchronous standbys (WalSndCtl->lsn) and (b) every outbox acknowledgement of the change is done. A hard cap of ten
 * minutes bounds the entries; retries of a suspect key always go through a writer, which settles before it answers.
 */

#define SUSPECT_PROBE 8

static Suspect *
suspect_find(const pg_uuid_t *actor, const pg_uuid_t *key)
{
    uint32 h = uuid_hash32(actor, key);

    for (int i = 0; i < SUSPECT_PROBE; i++)
    {
        Suspect *s = &suspects[(h + i) % SUSPECT_SLOTS];

        if (s->hard_until != 0 && uuid_eq(&s->actor, actor) && uuid_eq(&s->key, key))
            return s;
    }
    return NULL;
}

static Suspect *
suspect_slot(const pg_uuid_t *actor, const pg_uuid_t *key)
{
    Suspect *s = suspect_find(actor, key);
    uint32 h = uuid_hash32(actor, key);

    if (s == NULL)
    {
        Suspect *victim = NULL;

        for (int i = 0; i < SUSPECT_PROBE; i++)
        {
            Suspect *c = &suspects[(h + i) % SUSPECT_SLOTS];

            if (c->hard_until == 0 || c->hard_until < now)
            {
                victim = c;
                break;
            }
            if (victim == NULL || c->hard_until < victim->hard_until)
                victim = c;
        }
        s = victim;
        s->actor = *actor;
        s->key = *key;
    }
    return s;
}

/* The request is on its way to a writer. */
static void
suspect_inflight(const pg_uuid_t *actor, const pg_uuid_t *key)
{
    Suspect *s = suspect_slot(actor, key);

    s->in_flight = true;
    s->hard_until = now + 120000;
    s->seq_first = s->seq_last = 0;
    s->lsn = 0;
}

/* The writer answered timed_out: the commit may be local only, its acknowledgements (seq range) may be pending. */
static void
suspect_timed_out(const pg_uuid_t *actor, const pg_uuid_t *key, uint64 seq_first, uint64 seq_last)
{
    Suspect *s = suspect_slot(actor, key);

    s->in_flight = false;
    s->hard_until = now + 600000;
    s->seq_first = seq_first;
    s->seq_last = seq_last;
    s->lsn = GetXLogInsertRecPtr();
}

static void
suspect_clear(const pg_uuid_t *actor, const pg_uuid_t *key)
{
    Suspect *s = suspect_find(actor, key);

    if (s)
        s->hard_until = 0;
}

/* Have the synchronous standbys confirmed everything up to `lsn`? (Nothing to wait for without a sync standby.) */
static bool
repl_settled(XLogRecPtr lsn)
{
    bool ok;
    int mode;

    if (WalSndCtl == NULL || max_wal_senders <= 0 || synchronous_commit <= SYNCHRONOUS_COMMIT_LOCAL_FLUSH)
        return true;
    mode = synchronous_commit == SYNCHRONOUS_COMMIT_REMOTE_APPLY ? SYNC_REP_WAIT_APPLY :
        synchronous_commit == SYNCHRONOUS_COMMIT_ON ? SYNC_REP_WAIT_FLUSH : SYNC_REP_WAIT_WRITE;
    LWLockAcquire(SyncRepLock, LW_SHARED);
    ok = !(WalSndCtl->sync_standbys_status & SYNC_STANDBY_DEFINED) || lsn <= WalSndCtl->lsn[mode];
    LWLockRelease(SyncRepLock);
    return ok;
}

static bool
suspect_unsettled(const pg_uuid_t *actor, const pg_uuid_t *key)
{
    Suspect *s = suspect_find(actor, key);

    if (s == NULL)
        return false;
    if (s->hard_until < now)
    {
        s->hard_until = 0;
        return false;
    }
    if (s->in_flight)
        return true;
    if (s->seq_first != 0)
    {
        for (uint64 q = s->seq_first; q <= s->seq_last && q - s->seq_first < CELL_ACK_RING; q++)
        {
            OutboxAck *a = ack_find(q);

            if (a != NULL && a->groups_needed != 0 && !a->done)
                return true;
        }
    }
    if (s->lsn != 0 && !repl_settled(s->lsn))
        return true;
    s->hard_until = 0;
    return false;
}

/* ---------------------------------------------------------------------------------------------- */
/* Connections                                                                                      */
/* ---------------------------------------------------------------------------------------------- */

static Conn *
conn_new(int fd, bool outgoing, int peer, bool connecting)
{
    Conn *c = conn_freelist;

    if (c != NULL)
        conn_freelist = c->next_free;
    else
        c = MemoryContextAllocZero(srv_ctx, sizeof(Conn));
    {
        char *in = c->in, *out = c->out;
        uint32 incap = c->in_cap, outcap = c->out_cap;

        memset(c, 0, sizeof(Conn));
        c->in = in;
        c->in_cap = incap;
        c->out = out;
        c->out_cap = outcap;
    }
    c->fd = fd;
    c->id = next_conn_id++;
    if (next_conn_id == 0)
        next_conn_id = 1;
    c->outgoing = outgoing;
    c->peer = peer;
    c->connecting = connecting;
    c->connect_started = now;
    c->pos = -1;
    if (nconns < MAX_CONNS)
        conns[nconns++] = c;
    wes_dirty = true;
    return c;
}

static void
conn_close(Conn *c)
{
    if (c->dead)
        return;
    c->dead = true;
    c->id = 0;              /* invalidates every ClientRef */
    if (c->fd >= 0)
        close(c->fd);
    c->fd = -1;
    wes_dirty = true;
}

/* Fail every rpc that was sent over a peer connection (called when it closes). */
static void rpc_fail_peer(int peer);

static void
conns_sweep(void)
{
    int j = 0;
    int failed[CELL_MAX_CELLS];
    int nfailed = 0;

    for (int i = 0; i < nconns; i++)
    {
        Conn *c = conns[i];

        if (c->dead)
        {
            if (c->outgoing && c->peer >= 0 && peers[c->peer].conn == c)
            {
                peers[c->peer].conn = NULL;
                peers[c->peer].next_attempt = now + 100;
                peers[c->peer].resolved = false;
                if (nfailed < CELL_MAX_CELLS)
                    failed[nfailed++] = c->peer;
            }
            c->next_free = conn_freelist;
            conn_freelist = c;
            c->in_len = c->in_off = c->out_len = c->out_off = 0;
        }
        else
            conns[j++] = c;
    }
    nconns = j;
    /* the callbacks may open connections, so they run once the table is consistent */
    for (int i = 0; i < nfailed; i++)
        rpc_fail_peer(failed[i]);
}

static void
out_reserve(Conn *c, uint32 extra)
{
    uint64 want = (uint64) c->out_len + extra;

    if (c->out_off == c->out_len)
        c->out_off = c->out_len = 0;
    want = (uint64) c->out_len + extra;
    if (want <= c->out_cap)
        return;
    {
        uint64 ncap = c->out_cap ? c->out_cap : 4096;

        while (ncap < want)
            ncap *= 2;
        if (c->out)
            c->out = repalloc(c->out, (Size) ncap);
        else
            c->out = MemoryContextAlloc(srv_ctx, (Size) ncap);
        c->out_cap = (uint32) ncap;
    }
}

static inline void
out_put(Conn *c, const void *p, uint32 n)
{
    memcpy(c->out + c->out_len, p, n);
    c->out_len += n;
    c->queued_total += n;
}

/* Frame in one piece: the caller guarantees the capacity it reserved. */
static void
send_frame(Conn *c, uint32 req_id, uint8 type, const char *hdr, uint32 hn, const char *body, uint32 bn)
{
    uint32 len = 5 + hn + bn;

    if (c == NULL || c->dead)
        return;
    out_reserve(c, 9 + hn + bn);
    out_put(c, &len, 4);
    out_put(c, &req_id, 4);
    out_put(c, &type, 1);
    if (hn)
        out_put(c, hdr, hn);
    if (bn)
        out_put(c, body, bn);
    c->dirty = true;
    if (c->out_len - c->out_off > (uint32) 256 * 1024 * 1024)
        conn_close(c);
}

static inline Conn *
deref(ClientRef r)
{
    return (r.c != NULL && r.c->id != 0 && r.c->id == r.id) ? r.c : NULL;
}

/* Type-2 response to a client or peer. cred may be NULL. */
static void
reply(Conn *c, uint32 req_id, uint8 outcome, const char *cred, const char *body, uint32 blen)
{
    char hdr[18];
    uint32 hn = 2;

    if (c == NULL)
        return;
    hdr[0] = (char) outcome;
    hdr[1] = cred ? 1 : 0;
    if (cred)
    {
        memcpy(hdr + 2, cred, 16);
        hn = 18;
    }
    send_frame(c, req_id, FT_RESPONSE, hdr, hn, body, blen);
}

static void
reply_outcome(Conn *c, uint32 req_id, uint8 outcome)
{
    char body[48];
    int n = snprintf(body, sizeof(body), "{\"outcome\":\"%s\"}", cell_outcome_names[outcome]);

    reply(c, req_id, outcome, NULL, body, (uint32) n);
}

static void
record_stat(uint8 op, uint8 outcome, int64 start)
{
    int64 us = (now - start) * 1000;
    int b = 13;
    int kind = OP_IS_CHANGE(op) ? 1 : 0;

    if (op > 23)
        op = 0;
    if (outcome > 7)
        outcome = OC_UNAVAILABLE;
    st_counts[op][outcome]++;
    for (int i = 0; i < 13; i++)
        if (us <= lat_edges_us[i])
        {
            b = i;
            break;
        }
    st_lat[kind][b]++;
}

/* ---------------------------------------------------------------------------------------------- */
/* Wait event set                                                                                   */
/* ---------------------------------------------------------------------------------------------- */

static void
wes_rebuild(void)
{
    MemoryContext old;

    if (wes != NULL)
        FreeWaitEventSet(wes);
    old = MemoryContextSwitchTo(srv_ctx);
    wes = CreateWaitEventSet(NULL, MAX_CONNS + 4);
    MemoryContextSwitchTo(old);
    AddWaitEventToSet(wes, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
    AddWaitEventToSet(wes, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
    AddWaitEventToSet(wes, WL_SOCKET_READABLE, listen_fd, NULL, NULL);
    for (int i = 0; i < nconns; i++)
    {
        Conn *c = conns[i];
        uint32 ev;

        if (c->dead)
            continue;
        ev = WL_SOCKET_READABLE;
        if (c->connecting || c->want_write)
            ev |= WL_SOCKET_WRITEABLE;
        c->pos = AddWaitEventToSet(wes, ev, c->fd, NULL, c);
    }
    wes_dirty = false;
}

static void
conn_want_write(Conn *c, bool on)
{
    if (c->want_write != on)
    {
        c->want_write = on;
        wes_dirty = true;
    }
}

/* Write what is queued. Returns false if the connection was closed. */
static bool
conn_flush(Conn *c)
{
    if (c->dead)
        return false;
    if (c->connecting)
        return true;
    while (c->out_off < c->out_len)
    {
        ssize_t n = send(c->fd, c->out + c->out_off, c->out_len - c->out_off, MSG_NOSIGNAL);

        if (n > 0)
        {
            c->out_off += (uint32) n;
            c->sent_total += (uint64) n;
        }
        else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            if (!c->want_write)
                conn_want_write(c, true);
            return true;
        }
        else if (n < 0 && errno == EINTR)
            continue;
        else
        {
            conn_close(c);
            return false;
        }
    }
    c->out_off = c->out_len = 0;
    c->dirty = false;
    if (c->want_write)
        conn_want_write(c, false);
    return true;
}

static void
flush_dirty(void)
{
    for (int i = 0; i < nconns; i++)
        if (conns[i]->dirty && !conns[i]->dead)
            conn_flush(conns[i]);
}

/* ---------------------------------------------------------------------------------------------- */
/* Pends and rpcs                                                                                   */
/* ---------------------------------------------------------------------------------------------- */

static int
pend_alloc(void)
{
    int i;

    if (pend_free >= 0)
    {
        i = pend_free;
        pend_free = pends[i].next_free;
    }
    else if (pend_hw < MAX_PENDS)
        i = pend_hw++;
    else
        return -1;
    {
        uint32 g = pends[i].gen + 1;

        memset(&pends[i], 0, sizeof(Pend));
        pends[i].gen = g;
    }
    pends[i].slot = -1;
    n_pend++;
    return i;
}

static void
scatter_free(Pend *p)
{
    if (p->sc)
    {
        MemoryContextDelete(p->sc->cx);
        p->sc = NULL;
    }
}

static void
pend_release(int i)
{
    Pend *p = &pends[i];

    if (p->payload)
        pfree(p->payload);
    p->payload = NULL;
    scatter_free(p);
    p->kind = PK_FREE;
    p->next_free = pend_free;
    pend_free = i;
    n_pend--;
}

static int
rpc_alloc(uint8 kind, int pend, int peer, int group)
{
    int i;
    Rpc *r;

    if (rpc_free >= 0)
    {
        i = rpc_free;
        rpc_free = rpcs[i].next_free;
    }
    else if (rpc_hw < MAX_RPCS)
        i = rpc_hw++;
    else
        return -1;
    r = &rpcs[i];
    r->gen = (r->gen + 1) & 0xffff;
    r->used = true;
    r->kind = kind;
    r->pend = pend;
    r->pend_gen = pends[pend].gen;
    r->peer = peer;
    r->group = group;
    r->frame_end = 0;
    return i;
}

static inline uint32 rpc_id(int i) { return (rpcs[i].gen << 16) | (uint32) i; }

static Rpc *
rpc_lookup(uint32 id)
{
    uint32 i = id & 0xffff;

    if (i >= (uint32) rpc_hw)
        return NULL;
    if (!rpcs[i].used || rpcs[i].gen != (id >> 16))
        return NULL;
    return &rpcs[i];
}

static void
rpc_release(Rpc *r)
{
    int i = (int) (r - rpcs);

    r->used = false;
    r->next_free = rpc_free;
    rpc_free = i;
}

/* ---------------------------------------------------------------------------------------------- */
/* The cluster map and peers                                                                        */
/* ---------------------------------------------------------------------------------------------- */

typedef struct JV {
    int t;                     /* 0 null, 1 bool, 2 number, 3 string, 4 array, 5 object */
    double num;
    bool b;
    char *s;
    struct JV **kids;
    char **keys;
    int n, cap;
} JV;

static void
jskip(const char **p, const char *end)
{
    while (*p < end && (**p == ' ' || **p == '\n' || **p == '\t' || **p == '\r'))
        (*p)++;
}

static JV *jvalue(const char **p, const char *end, int depth);

static char *
jstring(const char **p, const char *end)
{
    Buf b;

    buf_init(&b, 32);
    (*p)++;                        /* opening quote */
    while (*p < end && **p != '"')
    {
        char c = **p;

        if (c == '\\' && *p + 1 < end)
        {
            (*p)++;
            c = **p;
            switch (c)
            {
                case 'n': c = '\n'; break;
                case 't': c = '\t'; break;
                case 'r': c = '\r'; break;
                case 'u':
                    /* map \uXXXX to '?': names and hosts are ASCII */
                    *p += 4;
                    c = '?';
                    break;
                default: break;
            }
        }
        buf_u8(&b, (uint8) c);
        (*p)++;
    }
    if (*p < end)
        (*p)++;                    /* closing quote */
    buf_u8(&b, 0);
    return b.data;
}

static void
jadd(JV *o, JV *v, char *key)
{
    if (o->n == o->cap)
    {
        o->cap = o->cap ? o->cap * 2 : 4;
        o->kids = o->kids ? repalloc(o->kids, sizeof(JV *) * o->cap) : palloc(sizeof(JV *) * o->cap);
        o->keys = o->keys ? repalloc(o->keys, sizeof(char *) * o->cap) : palloc(sizeof(char *) * o->cap);
    }
    o->kids[o->n] = v;
    o->keys[o->n] = key;
    o->n++;
}

static JV *
jvalue(const char **p, const char *end, int depth)
{
    JV *v = palloc0(sizeof(JV));

    jskip(p, end);
    if (*p >= end || depth > 12)
        return v;
    if (**p == '{')
    {
        v->t = 5;
        (*p)++;
        for (;;)
        {
            char *key;
            JV *kid;

            jskip(p, end);
            if (*p >= end)
                break;
            if (**p == '}')
            {
                (*p)++;
                break;
            }
            if (**p == ',')
            {
                (*p)++;
                continue;
            }
            if (**p != '"')
                break;
            key = jstring(p, end);
            jskip(p, end);
            if (*p < end && **p == ':')
                (*p)++;
            kid = jvalue(p, end, depth + 1);
            jadd(v, kid, key);
        }
    }
    else if (**p == '[')
    {
        v->t = 4;
        (*p)++;
        for (;;)
        {
            jskip(p, end);
            if (*p >= end)
                break;
            if (**p == ']')
            {
                (*p)++;
                break;
            }
            if (**p == ',')
            {
                (*p)++;
                continue;
            }
            jadd(v, jvalue(p, end, depth + 1), NULL);
        }
    }
    else if (**p == '"')
    {
        v->t = 3;
        v->s = jstring(p, end);
    }
    else if (end - *p >= 4 && strncmp(*p, "true", 4) == 0)
    {
        v->t = 1;
        v->b = true;
        *p += 4;
    }
    else if (end - *p >= 5 && strncmp(*p, "false", 5) == 0)
    {
        v->t = 1;
        *p += 5;
    }
    else if (end - *p >= 4 && strncmp(*p, "null", 4) == 0)
        *p += 4;
    else
    {
        char *e;

        v->t = 2;
        v->num = strtod(*p, &e);
        if (e == *p)
            (*p)++;
        else
            *p = e;
    }
    return v;
}

static JV *
jget(const JV *o, const char *key)
{
    if (o == NULL || o->t != 5)
        return NULL;
    for (int i = 0; i < o->n; i++)
        if (strcmp(o->keys[i], key) == 0)
            return o->kids[i];
    return NULL;
}

static int
peer_index(const char *name)
{
    for (int i = 0; i < npeers; i++)
        if (strcmp(peers[i].name, name) == 0)
            return i;
    return -1;
}

/* Parse cell.all ("name:group,...") into peers[]. */
static void
peers_init(void)
{
    char *copy = pstrdup(cell_all);
    char *save = NULL;

    for (char *tok = strtok_r(copy, ",", &save); tok != NULL && npeers < CELL_MAX_CELLS; tok = strtok_r(NULL, ",", &save))
    {
        char *colon = strchr(tok, ':');
        Peer *p = &peers[npeers];

        while (*tok == ' ')
            tok++;
        if (colon == NULL)
            continue;
        *colon = 0;
        memset(p, 0, sizeof(*p));
        snprintf(p->name, sizeof(p->name), "%s", tok);
        snprintf(p->host, sizeof(p->host), "%s", tok);
        p->group = atoi(colon + 1);
        p->port = CELL_SERVING_PORT;
        p->is_self = strcmp(tok, cell_name) == 0;
        npeers++;
    }
    pfree(copy);
}

static void
map_refresh(void)
{
    uint64 ver = cell_status->map_version;
    char *copy;
    uint32 len;
    const char *p;
    JV *root, *groups;
    MemoryContext old;

    if (ver == map_version_seen)
        return;
    SpinLockAcquire(&cell_status->mutex);
    ver = cell_status->map_version;
    len = cell_status->map_len;
    if (len > CELL_MAP_BYTES)
        len = CELL_MAP_BYTES;
    copy = palloc(len + 1);
    memcpy(copy, cell_status->map_json, len);
    SpinLockRelease(&cell_status->mutex);
    copy[len] = 0;
    map_version_seen = ver;
    if (len == 0)
    {
        map_valid = false;
        return;
    }
    old = MemoryContextSwitchTo(req_ctx);
    p = copy;
    root = jvalue(&p, copy + len, 0);
    groups = jget(root, "groups");
    memset(map_groups, 0, sizeof(map_groups));
    if (groups != NULL && groups->t == 4)
    {
        for (int i = 0; i < groups->n; i++)
        {
            JV *g = groups->kids[i], *gn = jget(g, "g"), *prim = jget(g, "primary"), *mem = jget(g, "members");
            int gi;
            MapGroup *mg;

            if (gn == NULL || gn->t != 2)
                continue;
            gi = (int) gn->num;
            if (gi < 1 || gi > MAX_GROUPS)
                continue;
            mg = &map_groups[gi];
            if (prim != NULL && prim->t == 3)
                snprintf(mg->primary, sizeof(mg->primary), "%s", prim->s);
            if (mem != NULL && mem->t == 4)
            {
                for (int k = 0; k < mem->n && mg->nmem < MAX_MEMBERS; k++)
                {
                    JV *m = mem->kids[k], *nm = jget(m, "name"), *sv = jget(m, "serving"), *ld = jget(m, "loaded"),
                       *al = jget(m, "alive"), *rl = jget(m, "role"), *hs = jget(m, "host");
                    MapMember *mm = &mg->mem[mg->nmem];

                    if (nm == NULL || nm->t != 3)
                        continue;
                    snprintf(mm->name, sizeof(mm->name), "%s", nm->s);
                    mm->peer = peer_index(mm->name);
                    if (mm->peer >= 0 && hs != NULL && hs->t == 3 && strcmp(peers[mm->peer].host, hs->s) != 0)
                    {
                        snprintf(peers[mm->peer].host, sizeof(peers[mm->peer].host), "%s", hs->s);
                        peers[mm->peer].resolved = false;
                    }
                    mm->serving = sv != NULL && sv->t == 1 && sv->b;
                    mm->loaded = ld != NULL && ld->t == 1 && ld->b;
                    mm->alive = al == NULL || (al->t == 1 && al->b);
                    mm->primary = rl != NULL && rl->t == 3 && strcmp(rl->s, "primary") == 0;
                    mg->nmem++;
                }
            }
        }
        map_valid = true;
    }
    MemoryContextSwitchTo(old);
}

/* The peer to which changes of `group` go: its primary. Returns -1 for "no target", -2 for "this cell". */
static int
pick_primary(int group)
{
    MapGroup *mg;

    if (group == cell_group)
    {
        char name[CELL_NAME_LEN];

        if (is_primary())
            return -2;
        SpinLockAcquire(&cell_status->mutex);
        memcpy(name, cell_status->primary_name, CELL_NAME_LEN);
        SpinLockRelease(&cell_status->mutex);
        name[CELL_NAME_LEN - 1] = 0;
        if (name[0] == 0 || strcmp(name, cell_name) == 0)
            return -1;
        return peer_index(name);
    }
    if (group < 1 || group > MAX_GROUPS || !map_valid)
        return -1;
    mg = &map_groups[group];
    for (int i = 0; i < mg->nmem; i++)
    {
        MapMember *m = &mg->mem[i];

        if (m->alive && ((mg->primary[0] && strcmp(m->name, mg->primary) == 0) || (mg->primary[0] == 0 && m->primary)))
            return m->peer;
    }
    return -1;
}

/* A serving member of `group` other than this cell, round robin. -1 if none. */
static int
pick_reader(int group)
{
    MapGroup *mg;

    if (group < 1 || group > MAX_GROUPS || !map_valid)
        return -1;
    mg = &map_groups[group];
    for (int k = 0; k < mg->nmem; k++)
    {
        MapMember *m = &mg->mem[(mg->rr + k) % mg->nmem];

        if (m->alive && m->serving && m->loaded && m->peer >= 0 && !peers[m->peer].is_self)
        {
            mg->rr = (mg->rr + k + 1) % mg->nmem;
            return m->peer;
        }
    }
    return -1;
}

/* The connection to a peer, connecting if needed (non-blocking). NULL if there is none (yet). */
static Conn *
peer_conn(int pi)
{
    Peer *p;
    int fd;
    int rc;
    int one = 1;

    if (pi < 0 || pi >= npeers)
        return NULL;
    p = &peers[pi];
    if (p->is_self)
        return NULL;
    if (p->conn != NULL && !p->conn->dead)
        return p->conn;
    if (now < p->next_attempt)
        return NULL;
    p->next_attempt = now + 100;
    if (!p->resolved)
    {
        struct addrinfo hints, *res = NULL;
        char port[16];

        memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_STREAM;
        snprintf(port, sizeof(port), "%d", p->port);
        if (getaddrinfo(p->host, port, &hints, &res) != 0 || res == NULL)
            return NULL;
        memcpy(&p->addr, res->ai_addr, sizeof(p->addr));
        freeaddrinfo(res);
        p->resolved = true;
    }
    fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return NULL;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    rc = connect(fd, (struct sockaddr *) &p->addr, sizeof(p->addr));
    if (rc < 0 && errno != EINPROGRESS)
    {
        close(fd);
        p->resolved = false;
        return NULL;
    }
    p->conn = conn_new(fd, true, pi, rc != 0);
    return p->conn;
}

/* ---------------------------------------------------------------------------------------------- */
/* Apply queue                                                                                      */
/* ---------------------------------------------------------------------------------------------- */

enum XidState { XS_COMMITTED, XS_PENDING, XS_ABORTED };

static int
xid_state(TransactionId xid)
{
    if (TransactionIdIsInProgress(xid))
        return XS_PENDING;
    return TransactionIdDidCommit(xid) ? XS_COMMITTED : XS_ABORTED;
}

static void
pending_add(TransactionId xid, const char *batch, uint32 len)
{
    if (n_pending_apply == cap_pending_apply)
    {
        cap_pending_apply = cap_pending_apply ? cap_pending_apply * 2 : 64;
        if (pending_apply)
            pending_apply = repalloc(pending_apply, sizeof(PendingApply) * cap_pending_apply);
        else
            pending_apply = MemoryContextAlloc(srv_ctx, sizeof(PendingApply) * cap_pending_apply);
    }
    pending_apply[n_pending_apply].xid = xid;
    pending_apply[n_pending_apply].len = len;
    pending_apply[n_pending_apply].batch = MemoryContextAlloc(srv_ctx, len);
    memcpy(pending_apply[n_pending_apply].batch, batch, len);
    n_pending_apply++;
}

static void
drain_apply(void)
{
    QueueEntry e;

    if (state == NULL)
        return;
    while (queue_pop(Q_APPLY, &e))
    {
        if (e.xid == 0)
            state_apply_batch(state, e.batch, e.len);
        else
        {
            switch (xid_state(e.xid))
            {
                case XS_COMMITTED:
                    state_apply_batch(state, e.batch, e.len);
                    break;
                case XS_PENDING:
                    pending_add(e.xid, e.batch, e.len);
                    break;
                default:
                    break;
            }
        }
    }
    if (n_pending_apply > 0)
    {
        int j = 0;

        for (int i = 0; i < n_pending_apply; i++)
        {
            PendingApply *pa = &pending_apply[i];

            switch (xid_state(pa->xid))
            {
                case XS_COMMITTED:
                    state_apply_batch(state, pa->batch, pa->len);
                    pfree(pa->batch);
                    break;
                case XS_PENDING:
                    pending_apply[j++] = *pa;
                    break;
                default:
                    pfree(pa->batch);
                    break;
            }
        }
        n_pending_apply = j;
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* Finishing requests                                                                               */
/* ---------------------------------------------------------------------------------------------- */

static void
finish_pend(int pi, uint8 outcome, const char *cred, const char *body, uint32 blen)
{
    Pend *p = &pends[pi];
    Conn *c = deref(p->ref);

    if (c != NULL)
    {
        if (body == NULL)
            reply_outcome(c, p->req_id, outcome);
        else
            reply(c, p->req_id, outcome, cred, body, blen);
    }
    else
        st_orphans++;
    if (!p->orphan)
        record_stat(p->op, outcome, p->start);
    pend_release(pi);
}

/* A response frame received from a peer is relayed verbatim (payload starts with the outcome byte). */
static void
finish_pend_raw(int pi, const char *payload, uint32 n)
{
    Pend *p = &pends[pi];
    Conn *c = deref(p->ref);

    if (c != NULL)
        send_frame(c, p->req_id, FT_RESPONSE, NULL, 0, payload, n);
    pend_release(pi);
}

/* ---------------------------------------------------------------------------------------------- */
/* Rpc sending                                                                                      */
/* ---------------------------------------------------------------------------------------------- */

/* Send a frame to a peer under an rpc id. Returns false if the peer has no connection. */
static bool
rpc_send(Rpc *r, uint8 type, const char *hdr, uint32 hn, const char *body, uint32 bn)
{
    Conn *c = peer_conn(r->peer);

    if (c == NULL)
        return false;
    send_frame(c, rpc_id((int) (r - rpcs)), type, hdr, hn, body, bn);
    r->frame_end = c->queued_total;
    return true;
}

/* ---------------------------------------------------------------------------------------------- */
/* Validation and pre-checks (spec 6.1 steps 1 and 4)                                                */
/* ---------------------------------------------------------------------------------------------- */

static bool
valid_text_bytes(const char *s, uint32 n, uint32 max)
{
    if (n > max)
        return false;
    return n == 0 || pg_verify_mbstr(PG_UTF8, s, (int) n, true);
}

static bool
valid_display_name(const char *s, uint32 n)
{
    uint32 chars = 0;

    if (n > 80 * 4)
        return false;
    if (n > 0 && !pg_verify_mbstr(PG_UTF8, s, (int) n, true))
        return false;
    for (uint32 i = 0; i < n; i++)
        if (((uint8) s[i] & 0xC0) != 0x80)
            chars++;
    return chars <= 80;
}

static bool
valid_handle(const char *s, uint32 n)
{
    if (n < 3 || n > 32)
        return false;
    for (uint32 i = 0; i < n; i++)
    {
        char c = s[i];

        if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'))
            return false;
    }
    return true;
}

/* Shape rules of USER-ACTIONS.md section 3. Returns OC_OK or OC_INVALID. */
static uint8
validate_request(const ReqFrame *r)
{
    switch (r->op)
    {
        case OP_REGISTER:
            if (!valid_handle(r->s1, r->s1n) || !valid_display_name(r->s2, r->s2n))
                return OC_INVALID;
            break;
        case OP_CHANGE_DISPLAY_NAME:
            if (!valid_display_name(r->s1, r->s1n))
                return OC_INVALID;
            break;
        case OP_CREATE_POST:
            if (!valid_text_bytes(r->s1, r->s1n, 2048))
                return OC_INVALID;
            if (r->has_media && !valid_text_bytes(r->s2, r->s2n, 512))
                return OC_INVALID;
            break;
        case OP_COMMENT:
        case OP_REPLY:
            if (!valid_text_bytes(r->s1, r->s1n, 2048))
                return OC_INVALID;
            break;
        default:
            break;
    }
    return OC_OK;
}

#define ACTOR_MAX_FOLLOWING 5000

/* Visible post of `author` to `actor`: known live, author active, no block either way. */
static bool
post_visible(const pg_uuid_t *actor, const pg_uuid_t *author, const pg_uuid_t *post)
{
    return state_post_known(state, author, post) == 1 && state_user_active(state, author) &&
        !state_blocked_either(state, actor, author);
}

/*
 * Memory pre-checks. Returns OC_OK to go on; *need_exists = true when a like targets a post of another group that
 * is unknown here (the type-12 RPC decides).
 */
static uint8
precheck(const ReqFrame *r, bool *need_exists)
{
    const pg_uuid_t *actor = &r->user;

    *need_exists = false;
    if (r->op == OP_REGISTER)
        return state_handle_taken(state, r->s1, r->s1n) ? OC_INVALID : OC_OK;
    if (!state_user_active(state, actor))
        return OC_NOT_FOUND;
    switch (r->op)
    {
        case OP_FOLLOW:
            if (uuid_eq(&r->u1, actor))
                return OC_INVALID;
            if (!state_user_active(state, &r->u1) || state_blocked_either(state, actor, &r->u1))
                return OC_NOT_FOUND;
            if (state_following_count(state, actor) >= ACTOR_MAX_FOLLOWING)
                return OC_INVALID;
            break;
        case OP_UNFOLLOW:
            if (uuid_eq(&r->u1, actor))
                return OC_INVALID;
            break;
        case OP_BLOCK:
        case OP_UNBLOCK:
            if (uuid_eq(&r->u1, actor))
                return OC_INVALID;
            if (!state_user_active(state, &r->u1))
                return OC_NOT_FOUND;
            break;
        case OP_LIKE:
        {
            int known = state_post_known(state, &r->u1, &r->u2);

            if (known == 2)
                return OC_NOT_FOUND;
            if (known == 0)
            {
                if (shard_of_uuid(&r->u1) + 1 == cell_group)
                    return OC_NOT_FOUND;
                if (!state_user_active(state, &r->u1) || state_blocked_either(state, actor, &r->u1))
                    return OC_NOT_FOUND;
                *need_exists = true;
            }
            else if (!post_visible(actor, &r->u1, &r->u2))
                return OC_NOT_FOUND;
            break;
        }
        case OP_COMMENT:
            if (!post_visible(actor, &r->u1, &r->u2))
                return OC_NOT_FOUND;
            break;
        case OP_REPLY:
        {
            pg_uuid_t root, pa, post;
            uint8 depth;
            bool live;

            if (!post_visible(actor, &r->u1, &r->u2))
                return OC_NOT_FOUND;
            if (!state_comment_lookup(state, &r->u3, &root, &pa, &post, &depth, &live))
                return OC_NOT_FOUND;
            if (!uuid_eq(&root, &r->u4) || !uuid_eq(&post, &r->u2) || !uuid_eq(&pa, &r->u1))
                return OC_NOT_FOUND;
            if (!live || depth >= 63)
                return OC_INVALID;
            break;
        }
        case OP_DELETE_POST:
            if (!uuid_eq(&r->u1, actor))
                return OC_FORBIDDEN;
            if (state_post_known(state, &r->u1, &r->u2) == 0)
                return OC_NOT_FOUND;
            break;
        case OP_DELETE_COMMENT:
        {
            pg_uuid_t root, pa, post;
            uint8 depth;
            bool live;

            if (!state_comment_lookup(state, &r->u3, &root, &pa, &post, &depth, &live))
                return OC_NOT_FOUND;
            if (!uuid_eq(&root, &r->u4))
                return OC_NOT_FOUND;
            break;
        }
        default:
            break;
    }
    return OC_OK;
}

/* ---------------------------------------------------------------------------------------------- */
/* Writer slots                                                                                     */
/* ---------------------------------------------------------------------------------------------- */

/* Try to hand the pend to a free writer slot. Returns true if submitted. */
static bool
slot_submit(int pi)
{
    Pend *p = &pends[pi];
    int32 rem = (int32) (p->deadline - now);

    /* Client changes use only the slots below CELL_CLIENT_SLOTS; the others are reserved for the agent's outbox
     * applications (writer.c refuses kind 1 below CELL_CLIENT_SLOTS). Sharing them deadlocked concurrent
     * registrations across groups: every slot held a change waiting for another group's application. */
    for (int i = 0; i < CELL_CLIENT_SLOTS; i++)
    {
        WriterSlot *s = &cell_slots[i];
        bool got = false;

        if (s->state != SLOT_FREE || s->writer_latch == NULL)
            continue;
        SpinLockAcquire(&s->mutex);
        if (s->state == SLOT_FREE)
        {
            s->kind = 0;
            s->request_len = p->plen;
            memcpy(s->request, p->payload, p->plen);
            s->deadline_ms = (uint32) (now + (rem > 0 ? rem : 1));
            s->answer_len = 0;
            s->outbox_seq_first = s->outbox_seq_last = 0;
            s->submitter_latch = MyLatch;
            s->state = SLOT_SUBMITTED;
            got = true;
        }
        SpinLockRelease(&s->mutex);
        if (got)
        {
            p->kind = PK_SLOT;
            p->slot = i;
            slot_pend[i] = pi;
            slot_pend_gen[i] = p->gen;
            pfree(p->payload);
            p->payload = NULL;
            SetLatch(s->writer_latch);
            return true;
        }
    }
    return false;
}

static void
wq_pump(void)
{
    while (wq_len > 0)
    {
        int idx = wq[wq_head].idx;
        uint32 gen = wq[wq_head].gen;
        Pend *p = &pends[idx];

        if (p->kind != PK_WQ || p->gen != gen)
        {
            wq_head = (wq_head + 1) % WQ_CAP;
            wq_len--;
            continue;
        }
        if (!slot_submit(idx))
            break;
        wq_head = (wq_head + 1) % WQ_CAP;
        wq_len--;
    }
}

/* Queue a change for a writer; the pend takes a copy of the payload. Answers at once if it cannot. */
static void
submit_change(Conn *c, uint32 req_id, const ReqFrame *r, const char *payload, uint32 plen, int64 start, int64 deadline)
{
    int pi;
    Pend *p;

    if (plen > CELL_SLOT_REQUEST_BYTES)
    {
        reply_outcome(c, req_id, OC_INVALID);
        record_stat(r->op, OC_INVALID, start);
        return;
    }
    if (n_pend >= MAX_INFLIGHT || wq_len >= WQ_CAP || (pi = pend_alloc()) < 0)
    {
        reply_outcome(c, req_id, OC_OVERLOADED);
        record_stat(r->op, OC_OVERLOADED, start);
        return;
    }
    p = &pends[pi];
    p->kind = PK_WQ;
    p->op = r->op;
    p->change = true;
    p->ref.c = c;
    p->ref.id = c->id;
    p->req_id = req_id;
    p->start = start;
    p->deadline = deadline;
    p->actor = r->user;
    p->key = r->key;
    p->payload = MemoryContextAlloc(srv_ctx, plen);
    memcpy(p->payload, payload, plen);
    p->plen = plen;
    suspect_inflight(&r->user, &r->key);
    if (wq_len == 0 && slot_submit(pi))
        return;
    wq[(wq_head + wq_len) % WQ_CAP].idx = pi;
    wq[(wq_head + wq_len) % WQ_CAP].gen = p->gen;
    wq_len++;
}

static void
slots_check(void)
{
    for (int i = 0; i < CELL_WRITERS; i++)
    {
        WriterSlot *s = &cell_slots[i];
        int pi;
        Pend *p;
        uint8 outcome;
        bool has_cred;
        char cred[16];
        uint32 alen;
        uint64 sf, sl;

        if (s->state != SLOT_DONE || s->kind != 0)
            continue;
        pi = slot_pend[i];
        SpinLockAcquire(&s->mutex);
        outcome = s->outcome;
        has_cred = s->has_credential != 0;
        if (has_cred)
            memcpy(cred, s->credential, 16);
        alen = s->answer_len;
        sf = s->outbox_seq_first;
        sl = s->outbox_seq_last;
        SpinLockRelease(&s->mutex);

        /* apply before acknowledgement: whatever the writer pushed is in memory before the answer leaves */
        drain_apply();

        if (pi >= 0 && pends[pi].kind == PK_SLOT && pends[pi].gen == slot_pend_gen[i] && pends[pi].slot == i)
        {
            p = &pends[pi];
            if (outcome == OC_TIMED_OUT)
                suspect_timed_out(&p->actor, &p->key, sf, sl);
            else
                suspect_clear(&p->actor, &p->key);      /* ok: settled; anything else: nothing took effect */
            if (outcome == OC_OK && alen > 0)
                finish_pend(pi, outcome, has_cred ? cred : NULL, s->answer, alen);
            else
                finish_pend(pi, outcome, NULL, NULL, 0);
        }
        /* else: an orphan (the request already timed out or the serving worker restarted) */
        slot_pend[i] = -1;
        SpinLockAcquire(&s->mutex);
        s->state = SLOT_FREE;
        SpinLockRelease(&s->mutex);
    }
    wq_pump();
}

/* ---------------------------------------------------------------------------------------------- */
/* Reads                                                                                            */
/* ---------------------------------------------------------------------------------------------- */

static FeedLocal *feed_scratch = NULL;

/* Copy everything a FeedLocal points to out of the State into `cx`. */
static void
feed_detach(FeedLocal *fl, MemoryContext cx)
{
    for (int i = 0; i < fl->n; i++)
    {
        FeedCand *c = &fl->cands[i];

        if (c->body_len > 0)
        {
            char *b = MemoryContextAlloc(cx, c->body_len);

            memcpy(b, c->body, c->body_len);
            c->body = b;
        }
        else
            c->body = "";
        if (c->has_media && c->media_len > 0)
        {
            char *m = MemoryContextAlloc(cx, c->media_len);

            memcpy(m, c->media, c->media_len);
            c->media = m;
        }
        else
            c->media = "";
    }
}

static void
scatter_finish(int pi)
{
    Pend *p = &pends[pi];
    ScatterState *sc = p->sc;
    Buf out;
    int rc;

    buf_init(&out, 8192);
    rc = read_feed_render(state, &sc->viewer, sc->fl, sc->extra, sc->n_extra, sc->incomplete, &out);
    if (sc->incomplete)
        st_scatter_incomplete++;
    if (rc == OC_OK && out.len > 0)
        finish_pend(pi, OC_OK, NULL, out.data, out.len);
    else
        finish_pend(pi, (uint8) rc, NULL, out.len > 0 ? out.data : NULL, out.len);
    pfree(out.data);
}

/* An rpc of a scatter finished (answer, failure or timeout). payload NULL = failure. */
static void
scatter_rpc_done(Rpc *r, const char *payload, uint32 n)
{
    int pi = r->pend;
    Pend *p = &pends[pi];
    ScatterState *sc;

    if (p->kind != PK_SCATTER || p->gen != r->pend_gen)
    {
        rpc_release(r);
        return;
    }
    sc = p->sc;
    rpc_release(r);
    sc->outstanding--;
    if (payload == NULL)
        sc->incomplete = true;
    else
    {
        MemoryContext old = MemoryContextSwitchTo(sc->cx);
        char *copy = palloc(n + 1);
        int got;

        memcpy(copy, payload, n);
        if (sc->n_extra + 50 > sc->cap_extra)
        {
            sc->cap_extra = Max(sc->cap_extra * 2, sc->n_extra + 50 + 100);
            sc->extra = sc->extra ? repalloc(sc->extra, sizeof(FeedCand) * sc->cap_extra) : palloc(sizeof(FeedCand) * sc->cap_extra);
        }
        got = scatter_decode(copy, n, sc->extra + sc->n_extra, 50);
        MemoryContextSwitchTo(old);
        if (got < 0)
            sc->incomplete = true;
        else
            sc->n_extra += got;
    }
    if (sc->outstanding == 0)
        scatter_finish(pi);
}

/* Start the gather of a feed page that needs older posts from other groups. */
static void
scatter_start(Conn *c, uint32 req_id, const ReqFrame *rq, FeedLocal *fl, int64 start, int64 deadline)
{
    int pi;
    Pend *p;
    ScatterState *sc;
    MemoryContext cx;
    int counts[MAX_GROUPS + 1];
    pg_uuid_t **lists;
    int sent = 0;
    int64 scat_deadline;

    memset(counts, 0, sizeof(counts));
    for (int i = 0; i < fl->n_foreign; i++)
    {
        int g = shard_of_uuid(&fl->foreign_authors[i]) + 1;

        if (g >= 1 && g <= MAX_GROUPS && g != cell_group)
            counts[g]++;
    }
    if (n_pend >= MAX_INFLIGHT || (pi = pend_alloc()) < 0)
    {
        reply_outcome(c, req_id, OC_OVERLOADED);
        record_stat(rq->op, OC_OVERLOADED, start);
        return;
    }
    cx = AllocSetContextCreate(srv_ctx, "cell scatter", ALLOCSET_DEFAULT_SIZES);
    sc = MemoryContextAllocZero(cx, sizeof(ScatterState));
    sc->cx = cx;
    sc->fl = MemoryContextAlloc(cx, sizeof(FeedLocal));
    memcpy(sc->fl, fl, sizeof(FeedLocal));
    feed_detach(sc->fl, cx);
    sc->viewer = rq->user;
    p = &pends[pi];
    p->kind = PK_SCATTER;
    p->op = rq->op;
    p->ref.c = c;
    p->ref.id = c->id;
    p->req_id = req_id;
    p->start = start;
    p->deadline = deadline;
    p->sc = sc;
    st_scatters++;
    scat_deadline = Min(deadline, now + SCATTER_DEADLINE_MS);
    p->deadline = scat_deadline;

    lists = palloc0(sizeof(pg_uuid_t *) * (MAX_GROUPS + 1));
    for (int g = 1; g <= MAX_GROUPS; g++)
        if (counts[g] > 0)
            lists[g] = palloc(sizeof(pg_uuid_t) * counts[g]);
    {
        int fill[MAX_GROUPS + 1];

        memset(fill, 0, sizeof(fill));
        for (int i = 0; i < fl->n_foreign; i++)
        {
            int g = shard_of_uuid(&fl->foreign_authors[i]) + 1;

            if (g >= 1 && g <= MAX_GROUPS && g != cell_group)
                lists[g][fill[g]++] = fl->foreign_authors[i];
        }
    }
    for (int g = 1; g <= MAX_GROUPS; g++)
    {
        int pr, ri;
        Rpc *r;
        Buf b;

        if (counts[g] == 0)
            continue;
        pr = pick_reader(g);
        ri = pr >= 0 ? rpc_alloc(RK_SCATTER, pi, pr, g) : -1;
        if (ri < 0)
        {
            sc->incomplete = true;
            continue;
        }
        r = &rpcs[ri];
        buf_init(&b, 64 + counts[g] * 16);
        buf_uuid(&b, &sc->viewer);
        buf_i64(&b, fl->window_start);
        buf_uuid(&b, &fl->bound);
        buf_u16(&b, (uint16) Min(counts[g], 65535));
        for (int i = 0; i < Min(counts[g], 65535); i++)
            buf_uuid(&b, &lists[g][i]);
        if (!rpc_send(r, FT_SCATTER_REQ, NULL, 0, b.data, b.len))
        {
            rpc_release(r);
            sc->incomplete = true;
        }
        else
        {
            sc->outstanding++;
            sent++;
        }
        pfree(b.data);
    }
    pfree(lists);
    if (sent == 0)
        scatter_finish(pi);
}

static void
local_read(Conn *c, uint32 req_id, const ReqFrame *r, int64 start, int64 deadline)
{
    Buf out;
    int rc = OC_UNAVAILABLE;
    const char *cred = r->has_cred ? r->cred : NULL;

    buf_init(&out, 4096);
    switch (r->op)
    {
        case OP_LOOKUP_USER:
            rc = read_lookup_user(state, &r->user, cred, &r->u1, &out);
            break;
        case OP_LOOKUP_HANDLE:
            rc = read_lookup_handle(state, &r->user, cred, r->s1, r->s1n, &out);
            break;
        case OP_LIST_FOLLOWING:
            rc = read_following(state, &r->user, cred, r->s1, r->s1n, &out);
            break;
        case OP_READ_POST:
            rc = read_post(state, &r->user, cred, &r->u1, &r->u2, &out);
            break;
        case OP_READ_COMMENTS:
            rc = read_comments(state, &r->user, cred, &r->u1, &r->u2, r->s1, r->s1n, &out);
            break;
        case OP_READ_REPLIES:
            rc = read_replies(state, &r->user, cred, &r->u1, &r->u2, &r->u3, &r->u4, r->s1, r->s1n, &out);
            break;
        case OP_READ_AUTHOR_POSTS:
            rc = read_author_posts(state, &r->user, cred, &r->u1, r->s1, r->s1n, &out);
            break;
        case OP_READ_FEED:
        {
            Buf err;

            buf_init(&err, 64);
            rc = read_feed_local(state, &r->user, cred, r->s1, r->s1n, feed_scratch, &err);
            if (rc != OC_OK)
            {
                if (err.len > 0)
                    reply(c, req_id, (uint8) rc, NULL, err.data, err.len);
                else
                    reply_outcome(c, req_id, (uint8) rc);
                record_stat(r->op, (uint8) rc, start);
                return;
            }
            if (feed_scratch->need_scatter && feed_scratch->n_foreign > 0)
            {
                scatter_start(c, req_id, r, feed_scratch, start, deadline);
                return;
            }
            rc = read_feed_render(state, &r->user, feed_scratch, NULL, 0, false, &out);
            break;
        }
        default:
            rc = OC_INVALID;
            break;
    }
    if (rc == OC_OK && out.len > 0)
        reply(c, req_id, OC_OK, NULL, out.data, out.len);
    else if (out.len > 0)
        reply(c, req_id, (uint8) rc, NULL, out.data, out.len);
    else
        reply_outcome(c, req_id, (uint8) rc);
    record_stat(r->op, (uint8) rc, start);
}

/* ---------------------------------------------------------------------------------------------- */
/* Forwarding                                                                                       */
/* ---------------------------------------------------------------------------------------------- */

static void
forward(Conn *c, uint32 req_id, const ReqFrame *r, const char *payload, uint32 plen, uint8 hops, int peer,
        int64 start, int64 deadline)
{
    int pi, ri;
    Pend *p;
    char h;

    if (hops >= MAX_HOPS || peer < 0)
        goto fail;
    if (n_pend >= MAX_INFLIGHT || (pi = pend_alloc()) < 0)
    {
        reply_outcome(c, req_id, OC_OVERLOADED);
        record_stat(r->op, OC_OVERLOADED, start);
        return;
    }
    p = &pends[pi];
    p->kind = PK_FWD;
    p->op = r->op;
    p->change = OP_IS_CHANGE(r->op);
    p->ref.c = c;
    p->ref.id = c->id;
    p->req_id = req_id;
    p->start = start;
    p->deadline = deadline;
    ri = rpc_alloc(RK_FWD, pi, peer, 0);
    if (ri < 0)
    {
        pend_release(pi);
        goto fail;
    }
    p->rpc = rpc_id(ri);
    h = (char) (hops + 1);
    if (!rpc_send(&rpcs[ri], FT_FORWARD, &h, 1, payload, plen))
    {
        rpc_release(&rpcs[ri]);
        pend_release(pi);
        goto fail;
    }
    st_forwarded++;
    return;
fail:
    st_fwd_failed++;
    reply_outcome(c, req_id, OC_UNAVAILABLE);
    record_stat(r->op, OC_UNAVAILABLE, start);
}

static void
rpc_fwd_done(Rpc *r, const char *payload, uint32 n)
{
    int pi = r->pend;
    Pend *p = &pends[pi];

    if (p->kind != PK_FWD || p->gen != r->pend_gen)
    {
        rpc_release(r);
        return;
    }
    rpc_release(r);
    if (payload == NULL || n < 2)
    {
        /* unknown whether a change took effect once the frame has left */
        finish_pend(pi, p->change ? OC_TIMED_OUT : OC_UNAVAILABLE, NULL, NULL, 0);
        return;
    }
    finish_pend_raw(pi, payload, n);
}

/* ---------------------------------------------------------------------------------------------- */
/* exists (type 12 / 13) for likes on posts of other groups                                          */
/* ---------------------------------------------------------------------------------------------- */

static void
exists_start(Conn *c, uint32 req_id, const ReqFrame *r, const char *payload, uint32 plen, int64 start, int64 deadline)
{
    int pi, ri, pr;
    Pend *p;
    Buf b;
    int g = shard_of_uuid(&r->u1) + 1;

    pr = pick_reader(g);
    if (pr < 0 || n_pend >= MAX_INFLIGHT || (pi = pend_alloc()) < 0)
    {
        uint8 oc = pr < 0 ? OC_UNAVAILABLE : OC_OVERLOADED;

        reply_outcome(c, req_id, oc);
        record_stat(r->op, oc, start);
        return;
    }
    p = &pends[pi];
    p->kind = PK_EXISTS;
    p->op = r->op;
    p->change = true;
    p->ref.c = c;
    p->ref.id = c->id;
    p->req_id = req_id;
    p->start = start;
    p->deadline = Min(deadline, now + EXISTS_DEADLINE_MS);
    p->orig_deadline = deadline;
    p->actor = r->user;
    p->key = r->key;
    p->payload = MemoryContextAlloc(srv_ctx, plen);
    memcpy(p->payload, payload, plen);
    p->plen = plen;
    p->hops = 0;
    ri = rpc_alloc(RK_EXISTS, pi, pr, g);
    if (ri < 0)
    {
        finish_pend(pi, OC_OVERLOADED, NULL, NULL, 0);
        return;
    }
    p->rpc = rpc_id(ri);
    buf_init(&b, 32);
    buf_uuid(&b, &r->u1);
    buf_uuid(&b, &r->u2);
    st_exists++;
    if (!rpc_send(&rpcs[ri], FT_EXISTS_REQ, NULL, 0, b.data, b.len))
    {
        rpc_release(&rpcs[ri]);
        finish_pend(pi, OC_UNAVAILABLE, NULL, NULL, 0);
    }
    pfree(b.data);
}

static void
rpc_exists_done(Rpc *r, const char *payload, uint32 n)
{
    int pi = r->pend;
    Pend *p = &pends[pi];

    if (p->kind != PK_EXISTS || p->gen != r->pend_gen)
    {
        rpc_release(r);
        return;
    }
    rpc_release(r);
    if (payload == NULL || n < 1)
    {
        finish_pend(pi, OC_UNAVAILABLE, NULL, NULL, 0);
        return;
    }
    if (payload[0] != 1)
    {
        finish_pend(pi, OC_NOT_FOUND, NULL, NULL, 0);
        return;
    }
    /* the post is live in its group: go on to the writer with the payload we kept */
    {
        Conn *c = deref(p->ref);
        ReqFrame rq;
        char *payload_copy = p->payload;
        uint32 plen = p->plen;
        uint32 req_id = p->req_id;
        int64 start = p->start, deadline = p->orig_deadline;

        p->payload = NULL;
        if (c == NULL || !rq_parse(payload_copy, plen, &rq))
        {
            if (payload_copy)
                pfree(payload_copy);
            pend_release(pi);
            return;
        }
        pend_release(pi);
        submit_change(c, req_id, &rq, payload_copy, plen, start, deadline);
        pfree(payload_copy);
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* Failure of peers and deadlines                                                                   */
/* ---------------------------------------------------------------------------------------------- */

static void
rpc_dispatch(Rpc *r, const char *payload, uint32 n)
{
    switch (r->kind)
    {
        case RK_FWD: rpc_fwd_done(r, payload, n); break;
        case RK_SCATTER: scatter_rpc_done(r, payload, n); break;
        case RK_EXISTS: rpc_exists_done(r, payload, n); break;
        default: rpc_release(r); break;
    }
}

static void
rpc_fail_peer(int peer)
{
    for (int i = 0; i < rpc_hw; i++)
        if (rpcs[i].used && rpcs[i].peer == peer)
            rpc_dispatch(&rpcs[i], NULL, 0);
}

static void
check_deadlines(void)
{
    if (n_pend == 0)
        return;
    for (int i = 0; i < pend_hw; i++)
    {
        Pend *p = &pends[i];

        if (p->kind == PK_FREE || p->deadline > now)
            continue;
        switch (p->kind)
        {
            case PK_WQ:
                finish_pend(i, OC_OVERLOADED, NULL, NULL, 0);       /* no effect: never reached a writer */
                break;
            case PK_SLOT:
            {
                /* answer the client now; the slot is freed when its writer finishes */
                Conn *c = deref(p->ref);

                if (c != NULL)
                    reply_outcome(c, p->req_id, OC_TIMED_OUT);
                record_stat(p->op, OC_TIMED_OUT, p->start);
                p->ref.c = NULL;
                p->orphan = true;
                p->deadline = INT64_MAX;
                break;
            }
            case PK_FWD:
            {
                Rpc *r = rpc_lookup(p->rpc);

                if (r)
                    rpc_release(r);
                finish_pend(i, p->change ? OC_TIMED_OUT : OC_UNAVAILABLE, NULL, NULL, 0);
                break;
            }
            case PK_EXISTS:
            {
                Rpc *r = rpc_lookup(p->rpc);

                if (r)
                    rpc_release(r);
                finish_pend(i, OC_UNAVAILABLE, NULL, NULL, 0);
                break;
            }
            case PK_SCATTER:
            {
                ScatterState *sc = p->sc;

                /* give up on whoever has not answered */
                for (int k = 0; k < rpc_hw; k++)
                    if (rpcs[k].used && rpcs[k].kind == RK_SCATTER && rpcs[k].pend == i && rpcs[k].pend_gen == p->gen)
                    {
                        rpc_release(&rpcs[k]);
                        sc->incomplete = true;
                    }
                sc->outstanding = 0;
                scatter_finish(i);
                break;
            }
            default:
                break;
        }
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* verify: the hash of the tables is computed by a short-lived background worker                      */
/* ---------------------------------------------------------------------------------------------- */

/*
 * `verify` compares the canonical hash of the live State with the hash of the tables streamed in one snapshot
 * (state_rebuild_hash). That takes seconds on a real share, and the serving worker must keep answering pings and
 * requests meanwhile, so a dynamic background worker computes it (a writer would do too, but standbys run none) and
 * hands the 64 hex characters back through a dynamic shared memory segment. One verify at a time.
 */
typedef struct VerifyShared {
    volatile uint32 state;         /* 0 running, 1 done, 2 failed */
    char hex[65];
} VerifyShared;

static struct {
    bool active;
    ClientRef ref;
    uint32 req_id;
    char live[65];
    dsm_segment *seg;
    BackgroundWorkerHandle *handle;
    int64 t0;
} verify_job;

extern PGDLLEXPORT void verify_worker_main(Datum arg);

void
verify_worker_main(Datum arg)
{
    dsm_segment *seg;
    VerifyShared *vs;
    char hex[65];
    bool ok;

    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);
    seg = dsm_attach(DatumGetUInt32(arg));
    if (seg == NULL)
        proc_exit(1);
    vs = (VerifyShared *) dsm_segment_address(seg);
    ok = state_rebuild_hash(hex);
    if (ok)
        memcpy(vs->hex, hex, sizeof(hex));
    pg_write_barrier();
    vs->state = ok ? 1 : 2;
    dsm_detach(seg);
    proc_exit(0);
}

static void
verify_reply(const char *msg_json, size_t n)
{
    Conn *c = deref(verify_job.ref);

    if (c != NULL)
        send_frame(c, verify_job.req_id, FT_ADMIN_RESP, NULL, 0, msg_json, (uint32) n);
}

static void
verify_finish(void)
{
    if (verify_job.seg)
        dsm_detach(verify_job.seg);
    if (verify_job.handle)
        pfree(verify_job.handle);
    verify_job.seg = NULL;
    verify_job.handle = NULL;
    verify_job.active = false;
}

/* Polled by the main loop while a verify runs. */
static void
verify_poll(void)
{
    VerifyShared *vs;
    char msg[320];
    int n;
    pid_t pid;

    if (!verify_job.active)
        return;
    vs = (VerifyShared *) dsm_segment_address(verify_job.seg);
    if (vs->state == 1)
    {
        n = snprintf(msg, sizeof(msg), "{\"equal\":%s,\"live\":\"%s\",\"rebuilt\":\"%s\",\"seconds\":%.3f}",
                     strcmp(verify_job.live, vs->hex) == 0 ? "true" : "false", verify_job.live, vs->hex,
                     (double) (mono_ms() - verify_job.t0) / 1000.0);
        verify_reply(msg, (size_t) n);
        verify_finish();
    }
    else if (vs->state == 2 || GetBackgroundWorkerPid(verify_job.handle, &pid) == BGWH_STOPPED ||
             mono_ms() - verify_job.t0 > 600000)
    {
        n = snprintf(msg, sizeof(msg), "{\"error\":\"verify failed\"}");
        verify_reply(msg, (size_t) n);
        verify_finish();
    }
}

/* Start a verify for the request on `c`; the answer is sent when the worker is done. */
static void
verify_start(Conn *c, uint32 req_id)
{
    BackgroundWorker w;
    VerifyShared *vs;
    MemoryContext old;
    bool registered;
    char msg[96];
    int n;

    if (verify_job.active)
    {
        n = snprintf(msg, sizeof(msg), "{\"error\":\"verify already running\"}");
        send_frame(c, req_id, FT_ADMIN_RESP, NULL, 0, msg, (uint32) n);
        return;
    }
    drain_apply();
    state_hash(state, verify_job.live);
    verify_job.seg = dsm_create(sizeof(VerifyShared), 0);
    dsm_pin_mapping(verify_job.seg);
    vs = (VerifyShared *) dsm_segment_address(verify_job.seg);
    memset(vs, 0, sizeof(*vs));
    memset(&w, 0, sizeof(w));
    snprintf(w.bgw_name, BGW_MAXLEN, "cell verify");
    snprintf(w.bgw_type, BGW_MAXLEN, "cell");
    w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    w.bgw_start_time = BgWorkerStart_ConsistentState;
    w.bgw_restart_time = BGW_NEVER_RESTART;
    snprintf(w.bgw_library_name, BGW_MAXLEN, "cell");
    snprintf(w.bgw_function_name, BGW_MAXLEN, "verify_worker_main");
    w.bgw_main_arg = UInt32GetDatum(dsm_segment_handle(verify_job.seg));
    w.bgw_notify_pid = MyProcPid;
    /* The handle is palloc'd in the current context, which is the per-request one (reset after this request): it must
     * live as long as the verify, so it is registered in the serving worker's own context. */
    old = MemoryContextSwitchTo(srv_ctx);
    registered = RegisterDynamicBackgroundWorker(&w, &verify_job.handle);
    MemoryContextSwitchTo(old);
    if (!registered)
    {
        dsm_detach(verify_job.seg);
        verify_job.seg = NULL;
        n = snprintf(msg, sizeof(msg), "{\"error\":\"no background worker slot for verify\"}");
        send_frame(c, req_id, FT_ADMIN_RESP, NULL, 0, msg, (uint32) n);
        return;
    }
    verify_job.active = true;
    verify_job.ref.c = c;
    verify_job.ref.id = c->id;
    verify_job.req_id = req_id;
    verify_job.t0 = mono_ms();
}

/* ---------------------------------------------------------------------------------------------- */
/* Admin                                                                                            */
/* ---------------------------------------------------------------------------------------------- */

/* Value of "key":"..." or "key":123 in a flat JSON object. */
static bool
json_str_field(const char *p, uint32 n, const char *key, char *out, size_t cap)
{
    char pat[48];
    const char *q, *end = p + n;
    size_t l;

    snprintf(pat, sizeof(pat), "\"%s\"", key);
    q = strstr(p, pat);
    if (q == NULL || q >= end)
        return false;
    q += strlen(pat);
    while (q < end && (*q == ' ' || *q == ':'))
        q++;
    if (q >= end || *q != '"')
        return false;
    q++;
    l = 0;
    while (q < end && *q != '"' && l + 1 < cap)
        out[l++] = *q++;
    out[l] = 0;
    return true;
}

static int64
json_int_field(const char *p, uint32 n, const char *key, int64 dflt)
{
    char pat[48];
    const char *q, *end = p + n;

    snprintf(pat, sizeof(pat), "\"%s\"", key);
    q = strstr(p, pat);
    if (q == NULL || q >= end)
        return dflt;
    q += strlen(pat);
    while (q < end && (*q == ' ' || *q == ':'))
        q++;
    if (q >= end || !((*q >= '0' && *q <= '9') || *q == '-'))
        return dflt;
    return strtoll(q, NULL, 10);
}

static bool
do_rebuild(double *seconds)
{
    State *ns;
    MemoryContext old;
    int64 t0 = mono_ms();
    bool ok;

    old = MemoryContextSwitchTo(srv_ctx);
    ns = state_new();
    ok = state_rebuild(ns);
    MemoryContextSwitchTo(old);
    if (!ok)
    {
        state_free(ns);
        return false;
    }
    if (state != NULL)
        state_free(state);
    state = ns;
    loaded = true;
    /* P is empty after a rebuild: serve no read until the agent has refilled it (p_ready), and ask it to */
    SpinLockAcquire(&cell_status->mutex);
    cell_status->p_ready = 0;
    cell_status->resync_p = 1;
    SpinLockRelease(&cell_status->mutex);
    cell_status->loaded = 1;
    st_rebuilds++;
    st_last_rebuild_s = (double) (mono_ms() - t0) / 1000.0;
    if (seconds)
        *seconds = st_last_rebuild_s;
    now = mono_ms();
    return true;
}

static void
stats_json(Buf *b)
{
    SpinLockAcquire(&cell_status->mutex);
    bprintf(b, "{\"cell\":\"%s\",\"group\":%d,\"k\":%d,\"role\":%d,\"epoch\":%u,\"serving_allowed\":%d,"
            "\"writes_allowed\":%d,\"loaded\":%d,\"p_caught_up\":%d,\"p_ready\":%d,\"map_version\":" UINT64_FORMAT ",",
            cell_name, cell_group, cell_k, (int) (force_mode == 1 ? 1 : force_mode == 2 ? 2 : cell_status->role), cell_status->epoch,
            serving_ok() ? 1 : 0, writes_ok() ? 1 : 0, loaded ? 1 : 0, (int) cell_status->p_caught_up, (int) cell_status->p_ready,
            cell_status->map_version);
    SpinLockRelease(&cell_status->mutex);
    bprintf(b, "\"inflight\":%d,\"wait_queue\":%d,\"pending_apply\":%d,\"apply_queue_depth\":%u,"
            "\"bcast_queue_depth\":%u,\"forwarded\":" UINT64_FORMAT ",\"forward_failed\":" UINT64_FORMAT ","
            "\"scatters\":" UINT64_FORMAT ",\"scatter_incomplete\":" UINT64_FORMAT ",\"exists_rpcs\":" UINT64_FORMAT ","
            "\"orphaned_answers\":" UINT64_FORMAT ",\"rebuilds\":" UINT64_FORMAT ",\"last_rebuild_seconds\":%.3f,",
            n_pend, wq_len, n_pending_apply, queue_depth(Q_APPLY), queue_depth(Q_BCAST), st_forwarded,
            st_fwd_failed, st_scatters, st_scatter_incomplete, st_exists, st_orphans, st_rebuilds,
            st_last_rebuild_s);
    bputs(b, "\"actions\":{");
    {
        bool first = true;

        for (int op = 0; op < 24; op++)
        {
            bool any = false;

            for (int o = 0; o < 8; o++)
                if (st_counts[op][o])
                    any = true;
            if (!any)
                continue;
            bprintf(b, "%s\"%s\":{", first ? "" : ",", op_names[op]);
            first = false;
            {
                bool f2 = true;

                for (int o = 0; o < 8; o++)
                    if (st_counts[op][o])
                    {
                        bprintf(b, "%s\"%s\":" UINT64_FORMAT, f2 ? "" : ",", cell_outcome_names[o], st_counts[op][o]);
                        f2 = false;
                    }
            }
            buf_put(b, "}", 1);
        }
    }
    bputs(b, "},\"latency\":{");
    for (int k = 0; k < 2; k++)
    {
        bprintf(b, "%s\"%s\":{", k ? "," : "", k ? "change" : "read");
        for (int i = 0; i < 13; i++)
            bprintf(b, "\"le_%lldus\":" UINT64_FORMAT ",", (long long) lat_edges_us[i], st_lat[k][i]);
        bprintf(b, "\"inf\":" UINT64_FORMAT "}", st_lat[k][13]);
    }
    bputs(b, "},\"counts\":");
    state_counts_json(state, b);
    buf_put(b, "}", 1);
}

static void
handle_admin(Conn *c, uint32 req_id, const char *p, uint32 n)
{
    char cmd[32];
    Buf out;

    buf_init(&out, 1024);
    if (!json_str_field(p, n, "cmd", cmd, sizeof(cmd)))
    {
        bprintf(&out, "{\"error\":\"missing cmd\"}");
    }
    else if (strcmp(cmd, "stats") == 0)
    {
        if (state == NULL)
            bprintf(&out, "{\"cell\":\"%s\",\"loaded\":0}", cell_name);
        else
            stats_json(&out);
    }
    else if (strcmp(cmd, "rebuild") == 0)
    {
        double secs = 0;

        drain_apply();
        if (do_rebuild(&secs))
            bprintf(&out, "{\"seconds\":%.3f}", secs);
        else
            bprintf(&out, "{\"error\":\"rebuild failed\"}");
    }
    else if (strcmp(cmd, "verify") == 0)
    {
        if (state == NULL)
            bprintf(&out, "{\"error\":\"not loaded\"}");
        else
        {
            verify_start(c, req_id);
            pfree(out.data);
            return;                 /* answered by verify_poll() */
        }
    }
    else if (strcmp(cmd, "hash") == 0)
    {
        char h[65];

        if (state == NULL)
            bprintf(&out, "{\"error\":\"not loaded\"}");
        else
        {
            drain_apply();
            state_hash(state, h);
            bprintf(&out, "{\"hash\":\"%s\"}", h);
        }
    }
    else if (strcmp(cmd, "sample") == 0)
    {
        if (state == NULL)
            bprintf(&out, "{\"users\":[],\"posts\":[]}");
        else
        {
            drain_apply();
            state_sample_json(state, (int) json_int_field(p, n, "users", 100), (int) json_int_field(p, n, "posts", 100),
                              &out);
        }
    }
    else if (strcmp(cmd, "like_counts") == 0)
    {
        Buf lines;

        buf_init(&lines, 4096);
        if (state != NULL)
        {
            drain_apply();
            state_like_counts(state, &lines);
        }
        bprintf(&out, "{\"lines\":");
        json_escape(&out, lines.data ? lines.data : "", lines.len);
        buf_put(&out, "}", 1);
        pfree(lines.data);
    }
    else if (strcmp(cmd, "resync_p") == 0)
    {
        if (state != NULL)
            state_drop_p(state);
        SpinLockAcquire(&cell_status->mutex);
        cell_status->p_ready = 0;
        cell_status->resync_p = 1;
        SpinLockRelease(&cell_status->mutex);
        bprintf(&out, "{\"ok\":true}");
    }
    else
        bprintf(&out, "{\"error\":\"unknown cmd\"}");
    send_frame(c, req_id, FT_ADMIN_RESP, NULL, 0, out.data, out.len);
    pfree(out.data);
}

/* ---------------------------------------------------------------------------------------------- */
/* Frame handling                                                                                   */
/* ---------------------------------------------------------------------------------------------- */

static void
handle_request(Conn *c, uint32 req_id, uint8 type, const char *p, uint32 n)
{
    ReqFrame rq;
    uint8 hops = 0;
    const char *payload = p;
    uint32 plen = n;
    int64 start = now;
    int64 deadline;
    uint8 oc;
    bool change;
    int home;

    if (type == FT_FORWARD)
    {
        if (n < 1)
        {
            reply_outcome(c, req_id, OC_INVALID);
            return;
        }
        hops = (uint8) p[0];
        payload = p + 1;
        plen = n - 1;
    }
    if (!rq_parse(payload, plen, &rq))
    {
        reply_outcome(c, req_id, OC_INVALID);
        record_stat(0, OC_INVALID, start);
        return;
    }
    {
        int64 dl = rq.deadline_ms ? rq.deadline_ms : 1000;

        if (dl > 30000)
            dl = 30000;
        deadline = start + Max(dl - 20, 5);
    }
    if (!loaded || state == NULL)
    {
        reply_outcome(c, req_id, OC_UNAVAILABLE);
        record_stat(rq.op, OC_UNAVAILABLE, start);
        return;
    }
    if ((oc = validate_request(&rq)) != OC_OK)
    {
        reply_outcome(c, req_id, oc);
        record_stat(rq.op, oc, start);
        return;
    }
    change = OP_IS_CHANGE(rq.op);

    /* ---- changes and request_outcome: the primary of the home group ---- */
    if (change || rq.op == OP_REQUEST_OUTCOME)
    {
        int target;

        if (change)
        {
            /* authenticate first: register has no user */
            if (rq.op != OP_REGISTER && (!rq.has_cred || !cred_check(&rq.user, rq.cred)))
            {
                reply_outcome(c, req_id, OC_NOT_FOUND);
                record_stat(rq.op, OC_NOT_FOUND, start);
                return;
            }
            home = rq_home_group(&rq);
        }
        else
            home = cell_group;      /* the driver routes request_outcome to the group that holds the request */
        target = pick_primary(home);
        if (target != -2)
        {
            forward(c, req_id, &rq, payload, plen, hops, target, start, deadline);
            return;
        }
        if (!change)
        {
            /* request_outcome on the primary */
            Buf out;
            int rc;

            if (!serving_ok())
            {
                reply_outcome(c, req_id, OC_UNAVAILABLE);
                record_stat(rq.op, OC_UNAVAILABLE, start);
                return;
            }
            if (suspect_unsettled(&rq.user, &rq.key))
            {
                reply_outcome(c, req_id, OC_UNAVAILABLE);
                record_stat(rq.op, OC_UNAVAILABLE, start);
                return;
            }
            buf_init(&out, 256);
            rc = read_request_outcome(state, &rq.user, rq.has_cred ? rq.cred : NULL, &rq.key, &out);
            if (out.len > 0)
                reply(c, req_id, (uint8) rc, NULL, out.data, out.len);
            else
                reply_outcome(c, req_id, (uint8) rc);
            record_stat(rq.op, (uint8) rc, start);
            return;
        }
        /* a change that is ours */
        if (!writes_ok())
        {
            reply_outcome(c, req_id, OC_UNAVAILABLE);
            record_stat(rq.op, OC_UNAVAILABLE, start);
            return;
        }
        {
            const char *outcome, *result, *hash;
            const pg_uuid_t *lookup_actor = &rq.user;
            bool found;
            bool need_exists = false;

            found = state_request_lookup(state, lookup_actor, &rq.key, &outcome, &result, &hash);
            if (found)
            {
                if (hash != NULL && memcmp(hash, rq.hash, 32) != 0)
                {
                    reply_outcome(c, req_id, OC_INVALID);
                    record_stat(rq.op, OC_INVALID, start);
                    return;
                }
                if (!rq_needs_acks(rq.op) && !suspect_unsettled(&rq.user, &rq.key) && strcmp(outcome, "ok") == 0)
                {
                    Buf out;

                    buf_init(&out, 64 + strlen(result));
                    bputs(&out, "{\"outcome\":\"ok\",\"result\":");
                    buf_put(&out, result, (uint32) strlen(result));
                    buf_put(&out, "}", 1);
                    reply(c, req_id, OC_OK, NULL, out.data, out.len);
                    record_stat(rq.op, OC_OK, start);
                    pfree(out.data);
                    return;
                }
                /* otherwise the writer settles it (replication and acknowledgements) and answers the stored result */
            }
            else
            {
                oc = precheck(&rq, &need_exists);
                if (oc != OC_OK)
                {
                    reply_outcome(c, req_id, oc);
                    record_stat(rq.op, oc, start);
                    return;
                }
                if (need_exists)
                {
                    exists_start(c, req_id, &rq, payload, plen, start, deadline);
                    return;
                }
            }
            submit_change(c, req_id, &rq, payload, plen, start, deadline);
        }
        return;
    }

    /* ---- reads ---- */
    home = rq_home_group(&rq);
    if (rq.op != OP_LOOKUP_USER && rq.op != OP_LOOKUP_HANDLE && home != cell_group)
    {
        forward(c, req_id, &rq, payload, plen, hops, pick_reader(home), start, deadline);
        return;
    }
    if (!serving_ok())
    {
        /* no valid lease here: a serving sibling of the group can answer instead */
        int sib = hops < MAX_HOPS ? pick_reader(cell_group) : -1;

        if (sib >= 0)
        {
            forward(c, req_id, &rq, payload, plen, hops, sib, start, deadline);
            return;
        }
        reply_outcome(c, req_id, OC_UNAVAILABLE);
        record_stat(rq.op, OC_UNAVAILABLE, start);
        return;
    }
    local_read(c, req_id, &rq, start, deadline);
}

static void
handle_scatter_req(Conn *c, uint32 req_id, const char *p, uint32 n)
{
    Rd r;
    pg_uuid_t viewer, below;
    int64 ws;
    uint16 cnt;
    pg_uuid_t *authors;
    Buf out;

    if (!loaded || state == NULL || !serving_ok())
        return;                 /* no answer: the gatherer marks the page incomplete */
    rd_init(&r, p, n);
    rd_uuid(&r, &viewer);
    ws = rd_i64(&r);
    rd_uuid(&r, &below);
    cnt = rd_u16(&r);
    if (r.err || (uint32) (r.end - r.p) < (uint32) cnt * 16)
        return;
    authors = palloc(sizeof(pg_uuid_t) * (cnt ? cnt : 1));
    for (int i = 0; i < cnt; i++)
        rd_uuid(&r, &authors[i]);
    buf_init(&out, 4096);
    read_scatter(state, &viewer, ws, &below, authors, cnt, &out);
    send_frame(c, req_id, FT_SCATTER_RESP, NULL, 0, out.data, out.len);
    pfree(out.data);
    pfree(authors);
}

static void
handle_exists_req(Conn *c, uint32 req_id, const char *p, uint32 n)
{
    Rd r;
    pg_uuid_t author, post;
    char res;

    if (!loaded || state == NULL || !serving_ok())
        return;
    rd_init(&r, p, n);
    rd_uuid(&r, &author);
    rd_uuid(&r, &post);
    if (r.err)
        return;
    res = (char) state_post_known(state, &author, &post);
    send_frame(c, req_id, FT_EXISTS_RESP, NULL, 0, &res, 1);
}

static void
handle_frame(Conn *c, uint32 req_id, uint8 type, const char *p, uint32 n)
{
    switch (type)
    {
        case FT_REQUEST:
        case FT_FORWARD:
            handle_request(c, req_id, type, p, n);
            break;
        case FT_PING:
        {
            char pl[10];
            uint64 mv;

            pl[0] = serving_ok() ? 1 : 0;
            pl[1] = loaded ? 1 : 0;
            mv = cell_status->map_version;
            memcpy(pl + 2, &mv, 8);
            send_frame(c, req_id, FT_PONG, NULL, 0, pl, 10);
            break;
        }
        case FT_MAP_REQ:
        {
            char *copy;
            uint32 len;

            SpinLockAcquire(&cell_status->mutex);
            len = Min(cell_status->map_len, (uint32) CELL_MAP_BYTES);
            copy = palloc(len + 1);
            memcpy(copy, cell_status->map_json, len);
            SpinLockRelease(&cell_status->mutex);
            send_frame(c, req_id, FT_MAP_RESP, NULL, 0, copy, len);
            pfree(copy);
            break;
        }
        case FT_ADMIN_REQ:
            handle_admin(c, req_id, p, n);
            break;
        case FT_SCATTER_REQ:
            handle_scatter_req(c, req_id, p, n);
            break;
        case FT_EXISTS_REQ:
            handle_exists_req(c, req_id, p, n);
            break;
        case FT_RESPONSE:
        case FT_SCATTER_RESP:
        case FT_EXISTS_RESP:
        {
            Rpc *r = rpc_lookup(req_id);

            if (r != NULL)
                rpc_dispatch(r, p, n);
            break;
        }
        default:
            break;
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* Socket events                                                                                    */
/* ---------------------------------------------------------------------------------------------- */

static void
in_reserve(Conn *c, uint32 want_free)
{
    if (c->in_off == c->in_len)
        c->in_off = c->in_len = 0;
    if (c->in_cap - c->in_len >= want_free)
        return;
    if (c->in_off > 0)
    {
        memmove(c->in, c->in + c->in_off, c->in_len - c->in_off);
        c->in_len -= c->in_off;
        c->in_off = 0;
        if (c->in_cap - c->in_len >= want_free)
            return;
    }
    {
        uint64 ncap = c->in_cap ? c->in_cap : 16384;

        while (ncap - c->in_len < want_free)
            ncap *= 2;
        if (c->in)
            c->in = repalloc(c->in, (Size) ncap);
        else
            c->in = MemoryContextAlloc(srv_ctx, (Size) ncap);
        c->in_cap = (uint32) ncap;
    }
}

static void
conn_read(Conn *c)
{
    for (int rounds = 0; rounds < 4; rounds++)
    {
        ssize_t n;
        uint32 free_bytes;

        in_reserve(c, 4096);
        free_bytes = c->in_cap - c->in_len;
        n = recv(c->fd, c->in + c->in_len, free_bytes, 0);
        if (n > 0)
        {
            c->in_len += (uint32) n;
            /* parse complete frames */
            while (c->in_len - c->in_off >= 4)
            {
                uint32 len = le32(c->in + c->in_off);
                const char *f;
                uint32 req_id;
                uint8 type;

                if (len < 5 || len > MAX_FRAME_BYTES)
                {
                    conn_close(c);
                    return;
                }
                if (c->in_len - c->in_off < 4 + len)
                {
                    in_reserve(c, 4 + len - (c->in_len - c->in_off) + 4096);     /* room for the rest of a big frame */
                    break;
                }
                f = c->in + c->in_off + 4;
                memcpy(&req_id, f, 4);
                type = (uint8) f[4];
                handle_frame(c, req_id, type, f + 5, len - 5);
                if (c->dead)
                    return;
                c->in_off += 4 + len;
            }
            if (c->in_off == c->in_len)
                c->in_off = c->in_len = 0;
            if ((uint32) n < free_bytes)
                return;             /* drained the socket */
        }
        else if (n == 0)
        {
            conn_close(c);
            return;
        }
        else if (errno == EAGAIN || errno == EWOULDBLOCK)
            return;
        else if (errno == EINTR)
            continue;
        else
        {
            conn_close(c);
            return;
        }
    }
}

static void
conn_connected(Conn *c)
{
    int err = 0;
    socklen_t l = sizeof(err);

    if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &err, &l) < 0 || err != 0)
    {
        conn_close(c);
        return;
    }
    c->connecting = false;
    wes_dirty = true;
    conn_flush(c);
}

static void
accept_clients(void)
{
    for (int i = 0; i < 64; i++)
    {
        int fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        int one = 1;

        if (fd < 0)
            return;
        if (nconns >= MAX_CONNS)
        {
            close(fd);
            continue;
        }
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        (void) conn_new(fd, false, -1, false);
    }
}

static void
start_listening(void)
{
    struct sockaddr_in a;
    int one = 1;

    listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listen_fd < 0)
        ereport(FATAL, (errmsg("cell serving: socket: %m")));
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons(CELL_SERVING_PORT);
    if (bind(listen_fd, (struct sockaddr *) &a, sizeof(a)) < 0)
        ereport(FATAL, (errmsg("cell serving: bind to port %d: %m", CELL_SERVING_PORT)));
    if (listen(listen_fd, 512) < 0)
        ereport(FATAL, (errmsg("cell serving: listen: %m")));
}

/* ---------------------------------------------------------------------------------------------- */
/* The worker                                                                                       */
/* ---------------------------------------------------------------------------------------------- */

/*
 * A rebuild reads the tables as of the replay position of a server that is still in recovery, and what is replayed
 * afterwards reaches the state only through effect records, which bulk loads (the migration) and other direct SQL do not
 * have. A state built in the middle of replay (a standby that restarted, replaying from its last restartpoint, or a
 * promotion that came before replay was done) would therefore miss everything replayed after the snapshot. So the
 * automatic rebuild of a server in recovery waits until replay has caught up with the WAL it can get: the WAL receiver
 * is streaming and replay is within 64 KiB of what it has flushed, or replay has made no progress for 500 ms.
 * Promotion ends recovery, and with it the wait. (Once such a state exists, every later change is covered by effects.)
 */
static bool load_waits_for_replay = false;

static bool
recovery_settled(void)
{
    static XLogRecPtr last_replay = 0;
    static int64 last_change = 0;
    XLogRecPtr replay;

    if (!RecoveryInProgress())
        return true;
    replay = GetXLogReplayRecPtr(NULL);
    if (replay != last_replay || last_change == 0)
    {
        last_replay = replay;
        last_change = mono_ms();
    }
    if (WalRcvStreaming())
    {
        XLogRecPtr flush = GetWalRcvFlushRecPtr(NULL, NULL);

        if (flush != 0 && replay + 65536 >= flush)
            return true;
    }
    return mono_ms() - last_change >= 500;
}

/* Rebuild the state if the tables can be trusted as of now. */
static void
try_load(void)
{
    double secs;

    last_load_attempt = now;
    if (!recovery_settled())
    {
        if (!load_waits_for_replay)
            ereport(LOG, (errmsg("cell serving: waiting for WAL replay to catch up before building the state")));
        load_waits_for_replay = true;
        return;
    }
    load_waits_for_replay = false;
    if (do_rebuild(&secs))
        ereport(LOG, (errmsg("cell serving: state loaded in %.2f s", secs)));
}

static void
maintenance(void)
{
    /* connection attempts that hang */
    for (int i = 0; i < nconns; i++)
    {
        Conn *c = conns[i];

        if (!c->dead && c->connecting && now - c->connect_started > 1000)
            conn_close(c);
    }
    map_refresh();

    /* a state is needed before anything is served */
    if (!loaded && now - last_load_attempt >= (load_waits_for_replay ? 200 : 1000))
        try_load();
}

/* background worker entry points must be visible to the postmaster (the extension builds with -fvisibility=hidden) */
extern PGDLLEXPORT void serving_worker_main(Datum arg);

void
serving_worker_main(Datum arg)
{
    WaitEvent evs[128];
    const char *fa = getenv("CELL_FORCE_ALLOWED");

    force_mode = (fa != NULL && (fa[0] == '1' || fa[0] == '2')) ? fa[0] - '0' : 0;

    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);

    srv_ctx = AllocSetContextCreate(TopMemoryContext, "cell serving", ALLOCSET_DEFAULT_SIZES);
    req_ctx = AllocSetContextCreate(TopMemoryContext, "cell serving request", ALLOCSET_DEFAULT_SIZES);
    MemoryContextSwitchTo(srv_ctx);
    conns = palloc0(sizeof(Conn *) * MAX_CONNS);
    pends = palloc0(sizeof(Pend) * MAX_PENDS);
    rpcs = palloc0(sizeof(Rpc) * MAX_RPCS);
    feed_scratch = palloc(sizeof(FeedLocal));
    for (int i = 0; i < CELL_WRITERS; i++)
        slot_pend[i] = -1;
    pend_free = -1;
    rpc_free = -1;
    peers_init();

    /* serving slots left DONE by a previous incarnation of this worker belong to nobody */
    for (int i = 0; i < CELL_WRITERS; i++)
    {
        WriterSlot *s = &cell_slots[i];

        SpinLockAcquire(&s->mutex);
        if (s->state == SLOT_DONE && s->kind == 0)
            s->state = SLOT_FREE;
        SpinLockRelease(&s->mutex);
    }

    SpinLockAcquire(&cell_status->mutex);
    cell_status->serving_latch = MyLatch;
    cell_status->serving_pid = MyProcPid;
    cell_status->loaded = 0;
    if (cell_k > 1)
        cell_status->p_ready = 0;       /* a new serving worker starts with an empty P */
    SpinLockRelease(&cell_status->mutex);

    start_listening();
    now = mono_ms();
    ereport(LOG, (errmsg("cell serving: listening on port %d%s", CELL_SERVING_PORT, force_mode ? " (forced mode)" : "")));

    /* the first rebuild, then serve (maintenance retries every second until it works) */
    try_load();

    for (;;)
    {
        int nev;

        if (wes_dirty)
            wes_rebuild();
        /* 1 ms while anything is waiting (pending xids, requests in flight); idle: a push to the apply queue, a writer
         * completion and every socket event wake the loop by themselves */
        nev = WaitEventSetWait(wes, (n_pend > 0 || n_pending_apply > 0 || wq_len > 0 || !loaded || verify_job.active) ? 1 : 10, evs, 128,
                               PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);
        now = mono_ms();
        MemoryContextSwitchTo(req_ctx);
        CHECK_FOR_INTERRUPTS();
        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }

        drain_apply();

        for (int i = 0; i < nev; i++)
        {
            WaitEvent *ev = &evs[i];
            Conn *c = (Conn *) ev->user_data;

            if (c == NULL)
            {
                if ((ev->events & WL_SOCKET_READABLE) && ev->fd == listen_fd)
                    accept_clients();
                continue;
            }
            if (c->dead)
                continue;
            if (c->connecting)
            {
                if (ev->events & (WL_SOCKET_WRITEABLE | WL_SOCKET_READABLE))
                    conn_connected(c);
                continue;
            }
            if (ev->events & WL_SOCKET_WRITEABLE)
                conn_flush(c);
            if (!c->dead && (ev->events & WL_SOCKET_READABLE))
                conn_read(c);
        }

        slots_check();
        verify_poll();
        if (n_pend > 0 && now - last_scan >= 2)
        {
            last_scan = now;
            check_deadlines();
        }
        if (wq_len > 0)
            wq_pump();
        maintenance();
        flush_dirty();
        conns_sweep();
        MemoryContextReset(req_ctx);
    }
}
