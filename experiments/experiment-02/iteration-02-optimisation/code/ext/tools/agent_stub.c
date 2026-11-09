/*
 * agent_stub.c — a stand-in for ext/agent.c (Coder 3) for tests of the serving and writer workers (Coder 2).
 * NOT part of the extension build (it lives in ext/tools/; ext/tools/build_so.sh links it instead of agent.c).
 *
 * What it does, for a test cluster of primaries only (member 'a' of every group, or any single cell):
 *   - publishes a static cluster map built from cell.all into the status block (every cell alive, serving and
 *     loaded; the cell named cell<g>a is the primary of group g);
 *   - delivers the outbox: every 10 ms it reads the undelivered rows, sends each to the target group's cell on
 *     port 7001, which applies it through a writer slot of kind 1 and answers; then it deletes the row and sets the
 *     acknowledgement (ack_group);
 *   - streams the posts (kind 13) and like counts (kind 12) of its group to every other group's cell, so that the
 *     peers' P and counts fill (every 200 ms, watermark by post id for posts, all counts every second);
 *   - sets p_caught_up after the first full pass.
 * The wire format between stubs is private to this file: 'D' delivery, 'P' a batch to push into the apply queue.
 * Run the cells with CELL_FORCE_ALLOWED=1 (the stub does not manage roles or leases).
 */
#include "cell.h"

#define uuid_cmp pg_builtin_uuid_cmp
#include "access/xact.h"
#include "access/xlog.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/latch.h"
#include "storage/spin.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_classes.h"
#undef uuid_cmp

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#define MAXPEER 16
#define PG_UNIX_MS INT64CONST(946684800000)

typedef struct StubCell { char name[CELL_NAME_LEN]; int group; } StubCell;
static StubCell cells[CELL_MAX_CELLS];
static int ncells;
static MemoryContext stub_ctx;
static int lfd = -1;
static char post_wm[CELL_MAX_CELLS][40];      /* per peer cell index: last streamed post id (text) */

static void
parse_cells(void)
{
    char *copy = pstrdup(cell_all), *save = NULL;

    for (char *tok = strtok_r(copy, ",", &save); tok && ncells < CELL_MAX_CELLS; tok = strtok_r(NULL, ",", &save))
    {
        char *colon = strchr(tok, ':');

        if (!colon)
            continue;
        *colon = 0;
        snprintf(cells[ncells].name, CELL_NAME_LEN, "%s", tok);
        cells[ncells].group = atoi(colon + 1);
        ncells++;
    }
}

static bool
is_primary_name(const char *n)
{
    size_t l = strlen(n);

    return l > 0 && n[l - 1] == 'a';
}

static const char *group_host(int g);

static void
publish_map(void)
{
    Buf b;
    char tmp[512];

    buf_init(&b, 1024);
    snprintf(tmp, sizeof(tmp), "{\"version\":1,\"k\":%d,\"groups\":[", cell_k);
    buf_put(&b, tmp, strlen(tmp));
    for (int g = 1; g <= cell_k; g++)
    {
        const char *prim = "";
        bool first = true;

        for (int i = 0; i < ncells; i++)
            if (cells[i].group == g && is_primary_name(cells[i].name))
                prim = cells[i].name;
        snprintf(tmp, sizeof(tmp), "%s{\"g\":%d,\"epoch\":1,\"primary\":\"%s\",\"members\":[", g > 1 ? "," : "", g, prim);
        buf_put(&b, tmp, strlen(tmp));
        for (int i = 0; i < ncells; i++)
        {
            if (cells[i].group != g)
                continue;
            snprintf(tmp, sizeof(tmp),
                     "%s{\"name\":\"%s\",\"host\":\"%s\",\"port\":7000,\"role\":\"%s\",\"serving\":true,\"loaded\":true,\"alive\":true}",
                     first ? "" : ",", cells[i].name, cells[i].name, is_primary_name(cells[i].name) ? "primary" : "standby");
            buf_put(&b, tmp, strlen(tmp));
            first = false;
        }
        buf_put(&b, "]}", 2);
    }
    buf_put(&b, "]}", 2);
    SpinLockAcquire(&cell_status->mutex);
    memcpy(cell_status->map_json, b.data, Min(b.len, (uint32) CELL_MAP_BYTES));
    cell_status->map_len = Min(b.len, (uint32) CELL_MAP_BYTES);
    cell_status->map_version = 1;
    cell_status->epoch = 1;
    {
        const char *pn = group_host(cell_group);

        snprintf(cell_status->primary_name, CELL_NAME_LEN, "%s", pn ? pn : "");
    }
    SpinLockRelease(&cell_status->mutex);
    pfree(b.data);
}

/* ---- sockets ------------------------------------------------------------------------------------- */

static int
connect_cell(const char *host, int timeout_ms)
{
    struct addrinfo hints, *res = NULL;
    int fd;
    struct timeval tv = {timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    int one = 1;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, "7001", &hints, &res) != 0 || !res)
        return -1;
    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
    {
        freeaddrinfo(res);
        return -1;
    }
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (connect(fd, res->ai_addr, res->ai_addrlen) < 0)
    {
        close(fd);
        freeaddrinfo(res);
        return -1;
    }
    freeaddrinfo(res);
    return fd;
}

static bool
send_all(int fd, const void *p, size_t n)
{
    const char *c = p;

    while (n > 0)
    {
        ssize_t w = send(fd, c, n, MSG_NOSIGNAL);

        if (w <= 0)
            return false;
        c += w;
        n -= (size_t) w;
    }
    return true;
}

static bool
recv_all(int fd, void *p, size_t n)
{
    char *c = p;

    while (n > 0)
    {
        ssize_t r = recv(fd, c, n, 0);

        if (r <= 0)
            return false;
        c += r;
        n -= (size_t) r;
    }
    return true;
}

static const char *
group_host(int g)
{
    for (int i = 0; i < ncells; i++)
        if (cells[i].group == g && is_primary_name(cells[i].name))
            return cells[i].name;
    return NULL;
}

/* ---- receiving ------------------------------------------------------------------------------------ */

static uint8
apply_through_slot(const char *kind, const char *batch, uint32 blen, uint64 seq)
{
    int64 deadline = mono_ms() + 3000;
    uint8 outcome = OC_UNAVAILABLE;
    uint32 klen = strlen(kind);

    /* the slot request of a delivery batch (one row here): u16 n, n x (str16 kind, u32 len, EffectBatch) */
    if (2 + 2 + klen + 4 + blen > CELL_SLOT_REQUEST_BYTES)
        return OC_INVALID;
    while (mono_ms() < deadline)
    {
        for (int i = CELL_CLIENT_SLOTS; i < CELL_WRITERS; i++)      /* kind 1 only on the application slots */
        {
            WriterSlot *s = &cell_slots[i];
            bool got = false;

            if (s->state != SLOT_FREE || s->writer_latch == NULL)
                continue;
            SpinLockAcquire(&s->mutex);
            if (s->state == SLOT_FREE)
            {
                s->kind = 1;
                {
                    uint16 one = 1, kl16 = (uint16) klen;
                    uint32 bl32 = blen;
                    char *q = s->request;

                    memcpy(q, &one, 2);
                    memcpy(q + 2, &kl16, 2);
                    memcpy(q + 4, kind, klen);
                    memcpy(q + 4 + klen, &bl32, 4);
                    memcpy(q + 8 + klen, batch, blen);
                    s->request_len = 8 + klen + blen;
                }
                s->outbox_seq_first = seq;
                s->answer_len = 0;
                s->submitter_latch = MyLatch;
                s->state = SLOT_SUBMITTED;
                got = true;
            }
            SpinLockRelease(&s->mutex);
            if (!got)
                continue;
            SetLatch(s->writer_latch);
            while (mono_ms() < deadline && s->state != SLOT_DONE)
            {
                (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 2, PG_WAIT_EXTENSION);
                ResetLatch(MyLatch);
                CHECK_FOR_INTERRUPTS();
            }
            if (s->state == SLOT_DONE)
            {
                outcome = s->outcome;
                SpinLockAcquire(&s->mutex);
                s->state = SLOT_FREE;
                SpinLockRelease(&s->mutex);
            }
            else
                outcome = OC_TIMED_OUT;
            return outcome;
        }
        pg_usleep(1000);
    }
    return outcome;
}

static void
handle_incoming(int fd)
{
    uint8 t;

    if (!recv_all(fd, &t, 1))
        return;
    if (t == 'D')
    {
        uint64 seq;
        uint16 kl;
        uint32 bl;
        char kind[64];
        char *batch;
        uint8 oc;

        if (!recv_all(fd, &seq, 8) || !recv_all(fd, &kl, 2) || kl >= sizeof(kind) || !recv_all(fd, kind, kl))
            return;
        kind[kl] = 0;
        if (!recv_all(fd, &bl, 4) || bl > CELL_SLOT_REQUEST_BYTES)
            return;
        batch = palloc(bl + 1);
        if (!recv_all(fd, batch, bl))
            return;
        oc = apply_through_slot(kind, batch, bl, seq);
        send_all(fd, &oc, 1);
    }
    else if (t == 'P')
    {
        uint32 bl;
        char *batch;
        uint8 ok = 1;

        if (!recv_all(fd, &bl, 4) || bl > 4 * 1024 * 1024)
            return;
        batch = palloc(bl + 1);
        if (!recv_all(fd, batch, bl))
            return;
        queue_push(Q_APPLY, 0, batch, bl);
        send_all(fd, &ok, 1);
    }
}

static void
accept_one(void)
{
    int fd = accept(lfd, NULL, NULL);

    if (fd >= 0)
    {
        struct timeval tv = {3, 0};

        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        handle_incoming(fd);
        close(fd);
    }
}

/* Wait for a one-byte reply on fd while still serving incoming deliveries (two stubs that deliver to each other
 * at the same time would otherwise wait for one another). */
static bool
recv_reply(int fd, uint8 *out)
{
    int64 deadline = mono_ms() + 3000;

    while (mono_ms() < deadline)
    {
        struct pollfd pf[2] = {{fd, POLLIN, 0}, {lfd, POLLIN, 0}};

        if (poll(pf, 2, 20) > 0)
        {
            if (pf[1].revents & POLLIN)
                accept_one();
            if (pf[0].revents & (POLLIN | POLLHUP))
                return recv(fd, out, 1, 0) == 1;
        }
        CHECK_FOR_INTERRUPTS();
    }
    return false;
}

/* ---- sending -------------------------------------------------------------------------------------- */

typedef struct ObRow { uint64 seq; int target; char kind[32]; uint32 plen; char *payload; } ObRow;

static void
deliver_outbox(void)
{
    ObRow rows[50];
    int n = 0;

    SetCurrentStatementStartTimestamp();
    StartTransactionCommand();
    SPI_connect();
    PushActiveSnapshot(GetTransactionSnapshot());
    if (SPI_execute("SELECT seq, target_group, kind, payload FROM outbox ORDER BY seq LIMIT 50", true, 0) == SPI_OK_SELECT)
    {
        for (uint64 i = 0; i < SPI_processed && n < 50; i++)
        {
            HeapTuple tup = SPI_tuptable->vals[i];
            TupleDesc td = SPI_tuptable->tupdesc;
            bool nl;
            bytea *pl;
            char *kind;
            MemoryContext old = MemoryContextSwitchTo(stub_ctx);

            rows[n].seq = (uint64) DatumGetInt64(SPI_getbinval(tup, td, 1, &nl));
            rows[n].target = DatumGetInt32(SPI_getbinval(tup, td, 2, &nl));
            kind = TextDatumGetCString(SPI_getbinval(tup, td, 3, &nl));
            snprintf(rows[n].kind, sizeof(rows[n].kind), "%s", kind);
            pl = DatumGetByteaPP(SPI_getbinval(tup, td, 4, &nl));
            rows[n].plen = VARSIZE_ANY_EXHDR(pl);
            rows[n].payload = palloc(rows[n].plen + 1);
            memcpy(rows[n].payload, VARDATA_ANY(pl), rows[n].plen);
            MemoryContextSwitchTo(old);
            n++;
        }
    }
    SPI_finish();
    PopActiveSnapshot();
    CommitTransactionCommand();

    for (int i = 0; i < n; i++)
    {
        const char *host = group_host(rows[i].target);
        int fd;
        uint8 oc = 255;
        uint16 kl = strlen(rows[i].kind);
        uint8 t = 'D';

        if (host == NULL || (fd = connect_cell(host, 3000)) < 0)
            continue;
        if (send_all(fd, &t, 1) && send_all(fd, &rows[i].seq, 8) && send_all(fd, &kl, 2) &&
            send_all(fd, rows[i].kind, kl) && send_all(fd, &rows[i].plen, 4) &&
            send_all(fd, rows[i].payload, rows[i].plen))
            (void) recv_reply(fd, &oc);
        close(fd);
        if (oc != OC_OK)
            continue;
        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        SPI_connect();
        PushActiveSnapshot(GetTransactionSnapshot());
        {
            char q[96];

            snprintf(q, sizeof(q), "DELETE FROM outbox WHERE seq = " UINT64_FORMAT, rows[i].seq);
            SPI_execute(q, false, 0);
        }
        SPI_finish();
        PopActiveSnapshot();
        CommitTransactionCommand();
        ack_group(rows[i].seq, rows[i].target);
    }
    MemoryContextReset(stub_ctx);
}

static void
push_to_peer(const char *host, const Buf *batch)
{
    int fd = connect_cell(host, 2000);
    uint8 t = 'P', ok;
    uint32 bl = batch->len;

    if (fd < 0)
        return;
    if (send_all(fd, &t, 1) && send_all(fd, &bl, 4) && send_all(fd, batch->data, bl))
        (void) recv_reply(fd, &ok);
    close(fd);
}

/* Stream live posts above the per-peer watermark as foreign_post (kind 13), and all counts as count (kind 12). */
static void
stream_posts(bool with_counts)
{
    for (int pi = 0; pi < ncells; pi++)
    {
        Buf b;
        uint32 count = 0;
        char q[400];
        bool more = true;

        if (cells[pi].group == cell_group || !is_primary_name(cells[pi].name))
            continue;
        while (more)
        {
            more = false;
            buf_init(&b, 4096);
            batch_begin(&b);
            count = 0;
            SetCurrentStatementStartTimestamp();
            StartTransactionCommand();
            SPI_connect();
            PushActiveSnapshot(GetTransactionSnapshot());
            snprintf(q, sizeof(q),
                     "SELECT p.author_id, p.post_id, p.post_ts, p.body, p.media_key, p.entity_version, "
                     "COALESCE(c.like_count, 0), COALESCE(c.count_version, 0) "
                     "FROM posts p LEFT JOIN post_counts c ON c.post_id = p.post_id "
                     "WHERE p.state = 'LIVE' AND p.post_id > '%s' ORDER BY p.post_id LIMIT 500",
                     post_wm[pi][0] ? post_wm[pi] : "00000000-0000-0000-0000-000000000000");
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
                    uint32 lc = (uint32) DatumGetInt32(SPI_getbinval(tup, td, 7, &nl));
                    uint64 cv = (uint64) DatumGetInt64(SPI_getbinval(tup, td, 8, &nl));
                    uint32 m = effect_begin(&b, EF_FOREIGN_POST);

                    buf_uuid(&b, au); buf_uuid(&b, po); buf_i64(&b, ts); buf_str(&b, body, strlen(body));
                    buf_u8(&b, media != NULL); buf_str(&b, media ? media : "", media ? strlen(media) : 0);
                    buf_u8(&b, 1); buf_u64(&b, ver); buf_u8(&b, 0); buf_i64(&b, 0);
                    buf_u32(&b, lc); buf_u64(&b, cv);
                    effect_end(&b, m);
                    count++;
                    uuid_to_text(po, post_wm[pi]);
                }
                more = SPI_processed == 500;
            }
            if (with_counts && !more)
            {
                if (SPI_execute("SELECT post_author_id, post_id, like_count, count_version FROM post_counts", true, 0) == SPI_OK_SELECT)
                {
                    for (uint64 i = 0; i < SPI_processed; i++)
                    {
                        HeapTuple tup = SPI_tuptable->vals[i];
                        TupleDesc td = SPI_tuptable->tupdesc;
                        bool nl;
                        pg_uuid_t *au = DatumGetUUIDP(SPI_getbinval(tup, td, 1, &nl));
                        pg_uuid_t *po = DatumGetUUIDP(SPI_getbinval(tup, td, 2, &nl));
                        int32 c = DatumGetInt32(SPI_getbinval(tup, td, 3, &nl));
                        int64 cv = DatumGetInt64(SPI_getbinval(tup, td, 4, &nl));
                        uint32 m = effect_begin(&b, EF_COUNT);

                        buf_uuid(&b, au); buf_uuid(&b, po); buf_u32(&b, (uint32) c); buf_u64(&b, (uint64) cv);
                        effect_end(&b, m);
                        count++;
                    }
                }
            }
            SPI_finish();
            PopActiveSnapshot();
            CommitTransactionCommand();
            batch_end(&b, count);
            if (count > 0)
                push_to_peer(cells[pi].name, &b);
            pfree(b.data);
        }
    }
}

extern PGDLLEXPORT void agent_worker_main(Datum arg);

void
agent_worker_main(Datum arg)
{
    struct sockaddr_in a;
    int one = 1;
    int64 next_deliver = 0, next_stream = 0, next_counts = 0;
    bool streamed = false;

    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);
    stub_ctx = AllocSetContextCreate(TopMemoryContext, "agent stub", ALLOCSET_DEFAULT_SIZES);
    MemoryContextSwitchTo(TopMemoryContext);
    parse_cells();
    SpinLockAcquire(&cell_status->mutex);
    cell_status->agent_latch = MyLatch;
    cell_status->agent_pid = MyProcPid;
    SpinLockRelease(&cell_status->mutex);
    publish_map();

    lfd = socket(AF_INET, SOCK_STREAM, 0);
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons(CELL_AGENT_PORT);
    if (bind(lfd, (struct sockaddr *) &a, sizeof(a)) < 0 || listen(lfd, 64) < 0)
        ereport(FATAL, (errmsg("agent stub: cannot listen on %d: %m", CELL_AGENT_PORT)));
    ereport(LOG, (errmsg("agent stub: listening on %d, %d cells", CELL_AGENT_PORT, ncells)));

    for (;;)
    {
        struct pollfd pfd = {lfd, POLLIN, 0};
        int64 t;

        if (poll(&pfd, 1, 5) > 0 && (pfd.revents & POLLIN))
            accept_one();
        CHECK_FOR_INTERRUPTS();
        t = mono_ms();
        if (RecoveryInProgress())
            continue;               /* a standby neither delivers nor streams */
        if (t >= next_deliver)
        {
            next_deliver = t + 10;
            deliver_outbox();
        }
        if (t >= next_stream)
        {
            next_stream = t + 200;
            if (t >= next_counts)
            {
                next_counts = t + 1000;
                stream_posts(true);
            }
            else
                stream_posts(false);
            if (!streamed)
            {
                streamed = true;
                cell_status->p_caught_up = 1;
            }
        }
    }
}
