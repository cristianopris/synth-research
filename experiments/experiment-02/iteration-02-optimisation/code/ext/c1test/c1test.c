/*
 * c1test.c — test-only PostgreSQL module for Coder 1's server-side code (shmem.c, rmgr.c, state_rebuild, queues).
 *
 * It links util.c, shmem.c, rmgr.c, state.c and reads.c (not the real serving worker, writers or agent) and
 * adds: SQL functions that drive the queues and the WAL resource manager, and one background worker that
 * rebuilds a State from the tables (hot standby included), drains the apply queue the way the serving worker
 * must, and reports hashes to /tmp/c1_report_<port>.txt. Driven by ext/c1test/run.sh. Not part of cell.so.
 */
#include "postgres.h"

#include "cell.h"
#include "state.h"

#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/transam.h"
#include "access/xact.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/wait_classes.h"

PG_MODULE_MAGIC;

char *cell_name;
int cell_group;
char *cell_member;
char *cell_members;
char *cell_all;
int cell_k;
char *cell_secret;
int cell_p_budget_mb;

static shmem_request_hook_type prev_request = NULL;
static shmem_startup_hook_type prev_startup = NULL;

static void
t_request(void)
{
    if (prev_request)
        prev_request();
    cell_shmem_request();
}

static void
t_startup(void)
{
    if (prev_startup)
        prev_startup();
    cell_shmem_startup();
}

PGDLLEXPORT void c1_worker_main(Datum arg);

void
_PG_init(void)
{
    BackgroundWorker w;

    if (!process_shared_preload_libraries_in_progress)
        ereport(ERROR, (errmsg("c1test must be loaded via shared_preload_libraries")));
    DefineCustomStringVariable("cell.name", "", NULL, &cell_name, "cell1a", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("cell.group", "", NULL, &cell_group, 1, 1, 64, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.member", "", NULL, &cell_member, "a", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.members", "", NULL, &cell_members, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.all", "", NULL, &cell_all, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("cell.k", "", NULL, &cell_k, 1, 1, 64, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.secret", "", NULL, &cell_secret, "00", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("cell.p_budget_mb", "", NULL, &cell_p_budget_mb, 128, 1, 4096, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    MarkGUCPrefixReserved("cell");
    prev_request = shmem_request_hook;
    shmem_request_hook = t_request;
    prev_startup = shmem_startup_hook;
    shmem_startup_hook = t_startup;
    rmgr_register();

    memset(&w, 0, sizeof(w));
    snprintf(w.bgw_name, BGW_MAXLEN, "c1test rebuild worker");
    snprintf(w.bgw_type, BGW_MAXLEN, "c1test");
    w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    w.bgw_start_time = BgWorkerStart_ConsistentState;
    w.bgw_restart_time = 1;
    snprintf(w.bgw_library_name, BGW_MAXLEN, "/tmp/c1test");
    snprintf(w.bgw_function_name, BGW_MAXLEN, "c1_worker_main");
    RegisterBackgroundWorker(&w);
}

/* ------------------------------------------------------------------------------------------------ */
/* SQL functions                                                                                     */
/* ------------------------------------------------------------------------------------------------ */

static void
fill_payload(char *p, uint32 len, uint64 seq)
{
    for (uint32 i = 0; i < len; i++)
        p[i] = (char) ((seq * 131 + i * 7) & 0xff);
    if (len >= 8)
        memcpy(p, &seq, 8);
}

static bool
check_payload(const char *p, uint32 len, uint64 seq)
{
    if (len >= 8)
    {
        uint64 s;

        memcpy(&s, p, 8);
        if (s != seq)
            return false;
    }
    for (uint32 i = 8; i < len; i++)
        if (p[i] != (char) ((seq * 131 + i * 7) & 0xff))
            return false;
    return true;
}

PG_FUNCTION_INFO_V1(c1_produce);
Datum
c1_produce(PG_FUNCTION_ARGS)
{
    int32 n = PG_GETARG_INT32(0), size = PG_GETARG_INT32(1);
    char *buf = palloc(size);
    int64 t0 = mono_ms();

    for (int32 i = 0; i < n; i++)
    {
        fill_payload(buf, (uint32) size, (uint64) i);
        queue_push(Q_APPLY, 0, buf, (uint32) size);
    }
    PG_RETURN_INT64(mono_ms() - t0);
}

PG_FUNCTION_INFO_V1(c1_consume);
Datum
c1_consume(PG_FUNCTION_ARGS)
{
    int32 n = PG_GETARG_INT32(0), sleep_ms = PG_GETARG_INT32(1), size = PG_GETARG_INT32(2);
    QueueEntry e;
    int32 got = 0;
    int64 t0;
    StringInfoData out;

    queue_attach(Q_APPLY);
    pg_usleep(sleep_ms * 1000L);
    t0 = mono_ms();
    initStringInfo(&out);
    while (got < n && mono_ms() - t0 < 60000)
    {
        if (!queue_pop(Q_APPLY, &e))
        {
            pg_usleep(500);
            CHECK_FOR_INTERRUPTS();
            continue;
        }
        if (e.len != (uint32) size || !check_payload(e.batch, e.len, (uint64) got))
        {
            appendStringInfo(&out, "BAD entry %d (len %u)", got, e.len);
            PG_RETURN_TEXT_P(cstring_to_text(out.data));
        }
        got++;
    }
    appendStringInfo(&out, got == n ? "OK %d entries" : "SHORT %d of %d entries", got, n);
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

#define T_CHECK(c) do { if (!(c)) { appendStringInfo(&out, "FAIL line %d: %s\n", __LINE__, #c); failures++; } } while (0)

/* Single-process queue behaviour. */
PG_FUNCTION_INFO_V1(c1_queue_selftest);
Datum
c1_queue_selftest(PG_FUNCTION_ARGS)
{
    StringInfoData out;
    int failures = 0;
    QueueEntry e;
    char *buf = palloc(8192);
    uint64 seq = 1000000;

    initStringInfo(&out);

    /* order, xid, content, depth */
    queue_attach(Q_APPLY);
    while (queue_pop(Q_APPLY, &e))
        ;
    for (int i = 0; i < 100; i++)
    {
        uint32 len = (uint32) ((i * 37) % 5000);

        fill_payload(buf, len, seq + i);
        queue_push(Q_APPLY, (TransactionId) (i + 1), buf, len);
    }
    T_CHECK(queue_depth(Q_APPLY) == 100);
    for (int i = 0; i < 100; i++)
    {
        uint32 len = (uint32) ((i * 37) % 5000);

        T_CHECK(queue_pop(Q_APPLY, &e));
        T_CHECK(e.len == len && e.xid == (TransactionId) (i + 1) && check_payload(e.batch, e.len, seq + i));
    }
    T_CHECK(!queue_pop(Q_APPLY, &e));
    T_CHECK(queue_depth(Q_APPLY) == 0);
    appendStringInfo(&out, "order ok\n");

    /* wrap-around: ~40 MiB through a 32 MiB ring, popping as we go */
    {
        uint64 pushed = 0, popped = 0, bytes = 0;

        while (bytes < 40ULL * 1024 * 1024)
        {
            int burst = 1 + (int) (pushed % 50);

            for (int i = 0; i < burst; i++)
            {
                uint32 len = (uint32) (1 + (pushed * 2654435761ULL) % 8000);

                fill_payload(buf, len, pushed);
                queue_push(Q_APPLY, (TransactionId) (pushed % 1000 + 1), buf, len);
                bytes += len + 8;
                pushed++;
            }
            while (queue_pop(Q_APPLY, &e))
            {
                uint32 len = (uint32) (1 + (popped * 2654435761ULL) % 8000);

                T_CHECK(e.len == len && check_payload(e.batch, e.len, popped));
                popped++;
            }
        }
        T_CHECK(popped == pushed);
        appendStringInfo(&out, "wraparound ok (%lu entries)\n", (unsigned long) pushed);
    }

    /* retention: after attach the consumer reads the already consumed entries again */
    {
        for (int i = 0; i < 10; i++)
        {
            fill_payload(buf, 100, 5000 + i);
            queue_push(Q_APPLY, 7, buf, 100);
        }
        for (int i = 0; i < 10; i++)
            T_CHECK(queue_pop(Q_APPLY, &e));
        T_CHECK(!queue_pop(Q_APPLY, &e));
        queue_attach(Q_APPLY);
        T_CHECK(queue_depth(Q_APPLY) > 10);     /* the retained history, the newest 10 last */
        {
            uint64 n = 0, tail[10];

            memset(tail, 0, sizeof(tail));
            while (queue_pop(Q_APPLY, &e))
            {
                uint64 s = 0;

                if (e.len >= 8)
                    memcpy(&s, e.batch, 8);
                memmove(tail, tail + 1, sizeof(tail) - sizeof(uint64));
                tail[9] = (e.len == 100 && e.xid == 7) ? s : 0;
                n++;
            }
            T_CHECK(n > 10);
            for (int i = 0; i < 10; i++)
                T_CHECK(tail[i] == (uint64) (5000 + i));
        }
        appendStringInfo(&out, "retention ok\n");
    }

    /* Q_BCAST does not rewind on attach */
    {
        for (int i = 0; i < 5; i++)
        {
            fill_payload(buf, 64, 9000 + i);
            queue_push(Q_BCAST, 0, buf, 64);
        }
        T_CHECK(queue_pop(Q_BCAST, &e) && check_payload(e.batch, 64, 9000));
        T_CHECK(queue_pop(Q_BCAST, &e) && check_payload(e.batch, 64, 9001));
        queue_attach(Q_BCAST);
        T_CHECK(queue_depth(Q_BCAST) == 3);
        T_CHECK(queue_pop(Q_BCAST, &e) && check_payload(e.batch, 64, 9002));
        while (queue_pop(Q_BCAST, &e))
            ;
        appendStringInfo(&out, "bcast ok\n");
    }

    appendStringInfo(&out, failures == 0 ? "PASS\n" : "FAILED (%d)\n", failures);
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

/* Detached overflow: run in a session that has never attached (consumer_pid == 0 after the previous exit). */
PG_FUNCTION_INFO_V1(c1_queue_detached_test);
Datum
c1_queue_detached_test(PG_FUNCTION_ARGS)
{
    StringInfoData out;
    int failures = 0;
    QueueEntry e;
    char *buf = palloc(8192);
    uint64 total = 0, first_seen = 0, n = 0, prev = 0;
    int64 t0 = mono_ms();

    initStringInfo(&out);
    /* ~50 MiB in 8 KiB entries without any consumer: must not block, newest 32 MiB survive */
    for (uint64 i = 0; i < 6400; i++)
    {
        fill_payload(buf, 8000, i);
        queue_push(Q_APPLY, 0, buf, 8000);
        total++;
    }
    T_CHECK(mono_ms() - t0 < 20000);
    T_CHECK(queue_depth(Q_APPLY) > 1000 && queue_depth(Q_APPLY) < 6400);
    while (queue_pop(Q_APPLY, &e))
    {
        uint64 s;

        memcpy(&s, e.batch, 8);
        if (n == 0)
            first_seen = s;
        else
            T_CHECK(s == prev + 1);
        T_CHECK(check_payload(e.batch, e.len, s));
        prev = s;
        n++;
    }
    T_CHECK(prev == total - 1);
    T_CHECK(first_seen > 0);
    appendStringInfo(&out, "detached overflow: kept %lu of %lu entries, oldest kept %lu\n", (unsigned long) n,
                     (unsigned long) total, (unsigned long) first_seen);
    appendStringInfo(&out, failures == 0 ? "PASS\n" : "FAILED (%d)\n", failures);
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

/* Attach, sleep without consuming (interruptibly), then pop everything. */
PG_FUNCTION_INFO_V1(c1_slow_drain);
Datum
c1_slow_drain(PG_FUNCTION_ARGS)
{
    int32 sleep_ms = PG_GETARG_INT32(0);
    QueueEntry e;
    int64 n = 0;

    queue_attach(Q_APPLY);
    for (int32 t = 0; t < sleep_ms; t += 50)
    {
        pg_usleep(50 * 1000L);
        CHECK_FOR_INTERRUPTS();
    }
    while (queue_pop(Q_APPLY, &e))
        n++;
    PG_RETURN_INT64(n);
}

/* Outbox acknowledgement table. */
PG_FUNCTION_INFO_V1(c1_ack_selftest);
Datum
c1_ack_selftest(PG_FUNCTION_ARGS)
{
    StringInfoData out;
    int failures = 0;
    OutboxAck *a;

    initStringInfo(&out);
    /* make this backend the "writer" whose latch is woken */
    cell_slots[0].writer_latch = MyLatch;
    ResetLatch(MyLatch);

    a = ack_register(5, 0x6, MyProcPid);
    T_CHECK(a != NULL && a->seq == 5 && !a->done);
    ack_group(5, 2);
    T_CHECK(!ack_find(5)->done && ack_find(5)->groups_acked == 0x2);
    T_CHECK(!MyLatch->is_set);
    ack_group(5, 3);
    T_CHECK(ack_find(5)->done);
    T_CHECK(MyLatch->is_set);                   /* the waiter was woken */
    ResetLatch(MyLatch);
    ack_group(5, 3);                            /* idempotent */
    T_CHECK(ack_find(5)->done && ack_find(5)->groups_acked == 0x6);

    /* an acknowledgement that arrives before the registration is kept */
    ack_group(300, 1);
    T_CHECK(ack_find(300) != NULL && !ack_find(300)->done);   /* not registered: never done */
    a = ack_register(300, 0x1, MyProcPid);
    T_CHECK(a != NULL && a->done);
    ack_group(301, 2);
    a = ack_register(301, 0x3, MyProcPid);
    T_CHECK(a != NULL && !a->done);
    ack_group(301, 1);
    T_CHECK(ack_find(301)->done);

    /* nothing to wait for */
    a = ack_register(600, 0, 0);
    T_CHECK(a != NULL && a->done);

    /* ring collision with a pending registration is refused; a finished or empty slot is reusable */
    a = ack_register(10, 0x1, 0);
    T_CHECK(a != NULL && !a->done);
    T_CHECK(ack_register(10 + CELL_ACK_RING, 0x1, 0) == NULL);
    ack_group(10, 1);
    T_CHECK(ack_register(10 + CELL_ACK_RING, 0x1, 0) != NULL);
    T_CHECK(ack_find(10) == NULL);              /* overwritten */
    ack_group(77777, 4);                        /* unknown seq, free slot */
    ack_group(77777, 4);
    T_CHECK(ack_find(12345) == NULL);
    cell_slots[0].writer_latch = NULL;
    appendStringInfo(&out, failures == 0 ? "PASS\n" : "FAILED (%d)\n", failures);
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

PG_FUNCTION_INFO_V1(c1_insert_record);
Datum
c1_insert_record(PG_FUNCTION_ARGS)
{
    bytea *b = PG_GETARG_BYTEA_PP(0);
    XLogRecPtr lsn = rmgr_insert(VARDATA_ANY(b), (uint32) VARSIZE_ANY_EXHDR(b));
    StringInfoData out;

    initStringInfo(&out);
    appendStringInfo(&out, "%u:%X/%X", (unsigned) GetCurrentTransactionId(), (uint32) (lsn >> 32), (uint32) lsn);
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

/* Pop everything and describe it: "xid len committed in_progress checksum" per entry. */
PG_FUNCTION_INFO_V1(c1_dump_apply_queue);
Datum
c1_dump_apply_queue(PG_FUNCTION_ARGS)
{
    StringInfoData out;
    QueueEntry e;

    initStringInfo(&out);
    while (queue_pop(Q_APPLY, &e))
        appendStringInfo(&out, "%u %u %d %d %016lx\n", (unsigned) e.xid, e.len,
                         e.xid != 0 && TransactionIdDidCommit(e.xid),
                         e.xid != 0 && TransactionIdIsInProgress(e.xid),
                         (unsigned long) fnv1a64(e.batch, e.len));
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

/* ------------------------------------------------------------------------------------------------ */
/* The worker: rebuild, drain like the serving worker must, report                                   */
/* ------------------------------------------------------------------------------------------------ */

typedef struct Pend {
    TransactionId xid;
    char *batch;
    uint32 len;
} Pend;

static State *live = NULL;
static Pend *pend = NULL;
static int n_pend = 0, cap_pend = 0;
static long n_applied = 0, n_dropped = 0, n_replayed_zero = 0;

static bool
file_exists(const char *path)
{
    struct stat st;

    return stat(path, &st) == 0;
}

/* /tmp/c1_<what>_<port>: the primary and the standby of the test share /tmp */
static const char *
fpath(const char *what)
{
    static char p[4][96];
    static int k = 0;
    char *b = p[k++ & 3];

    snprintf(b, 96, "/tmp/c1_%s_%d", what, PostPortNumber);
    return b;
}

static void
apply_entry(const QueueEntry *e)
{
    state_apply_batch(live, e->batch, e->len);
    n_applied++;
}

static void
drain(void)
{
    QueueEntry e;
    int keep = 0;

    /* re-check the pending list first */
    for (int i = 0; i < n_pend; i++)
    {
        if (TransactionIdIsInProgress(pend[i].xid))
            pend[keep++] = pend[i];
        else
        {
            if (TransactionIdDidCommit(pend[i].xid))
            {
                state_apply_batch(live, pend[i].batch, pend[i].len);
                n_applied++;
            }
            else
                n_dropped++;
            pfree(pend[i].batch);
        }
    }
    n_pend = keep;
    while (queue_pop(Q_APPLY, &e))
    {
        if (e.xid != 0)
            elog(LOG, "c1 drain: xid %u len %u in_progress %d committed %d", (unsigned) e.xid, e.len,
                 TransactionIdIsInProgress(e.xid), TransactionIdDidCommit(e.xid));
        if (e.xid == 0)
        {
            n_replayed_zero++;
            apply_entry(&e);
        }
        else if (TransactionIdIsInProgress(e.xid))
        {
            if (n_pend == cap_pend)
            {
                cap_pend = cap_pend ? cap_pend * 2 : 16;
                pend = pend ? repalloc(pend, sizeof(Pend) * cap_pend) : MemoryContextAlloc(TopMemoryContext, sizeof(Pend) * cap_pend);
            }
            pend[n_pend].xid = e.xid;
            pend[n_pend].len = e.len;
            pend[n_pend].batch = MemoryContextAlloc(TopMemoryContext, e.len);
            memcpy(pend[n_pend].batch, e.batch, e.len);
            n_pend++;
        }
        else if (TransactionIdDidCommit(e.xid))
            apply_entry(&e);
        else
            n_dropped++;
    }
}

/* Load files of [u32 len][batch] frames into a fresh State. */
static State *
state_from_file(State *s, const char *path)
{
    FILE *f = fopen(path, "rb");
    uint32 len;

    if (!f)
        return s;
    while (fread(&len, 4, 1, f) == 1)
    {
        char *b = palloc(len);

        if (fread(b, 1, len, f) != len)
            break;
        state_apply_batch(s, b, len);
        pfree(b);
    }
    fclose(f);
    return s;
}

static long
proc_kb(const char *key)
{
    FILE *f = fopen("/proc/self/status", "r");
    char line[256];
    long v = -1;

    if (!f)
        return -1;
    while (fgets(line, sizeof(line), f))
        if (strncmp(line, key, strlen(key)) == 0)
        {
            v = atol(line + strlen(key));
            break;
        }
    fclose(f);
    return v;
}

/* Footprint of a State built from /tmp/scaled.bin, by effect kind. */
static void
do_mem(void)
{
    State *m = state_new();
    FILE *f = fopen("/tmp/scaled.bin", "rb");
    FILE *out;
    uint32 len;
    long delta[16], cnt[16];
    char hex[65];
    int64 t0 = mono_ms(), t1, t2;
    Size prev = 0;
    Buf counts;

    memset(delta, 0, sizeof(delta));
    memset(cnt, 0, sizeof(cnt));
    if (!f)
        return;
    while (fread(&len, 4, 1, f) == 1)
    {
        char *b = palloc(len);
        Size now;
        int kind;

        if (fread(b, 1, len, f) != len)
            break;
        kind = (unsigned char) b[4];
        state_apply_batch(m, b, len);
        now = MemoryContextMemAllocated(m->cx, true);
        if (kind < 16)
        {
            delta[kind] += (long) now - (long) prev;
            cnt[kind]++;
        }
        prev = now;
        pfree(b);
    }
    fclose(f);
    t1 = mono_ms();
    state_hash(m, hex);
    t2 = mono_ms();
    out = fopen(fpath("mem"), "w");
    fprintf(out, "apply_ms=%ld hash_ms=%ld\n", (long) (t1 - t0), (long) (t2 - t1));
    fprintf(out, "state_total_bytes=%lu bulk_bytes=%lu\n", (unsigned long) MemoryContextMemAllocated(m->cx, true),
            (unsigned long) MemoryContextMemAllocated(m->bcx, false));
    fprintf(out, "VmRSS_kB=%ld VmHWM_kB=%ld\n", proc_kb("VmRSS:"), proc_kb("VmHWM:"));
    for (int k = 1; k < 14; k++)
        if (cnt[k])
            fprintf(out, "kind %d: %ld frames, %.1f MB\n", k, cnt[k], delta[k] / 1048576.0);
    buf_init(&counts, 128);
    state_counts_json(m, &counts);
    buf_put(&counts, "", 1);
    fprintf(out, "%s\nhash=%s\ndone=1\n", counts.data, hex);
    fclose(out);
    /* the script measures the process while this state is alive: it removes the hold file when it is done */
    for (int i = 0; i < 600 && file_exists(fpath("mem_hold")); i++)
        pg_usleep(100000);
    state_free(m);
}

static void
do_rebuild(void)
{
    int64 t0 = mono_ms();
    State *n = state_new();
    bool ok = state_rebuild(n);
    char path[128];
    FILE *f;

    snprintf(path, sizeof(path), "%s", fpath("rebuild"));
    f = fopen(path, "w");
    fprintf(f, "ok=%d\nrebuild_ms=%ld\n", ok, (long) (mono_ms() - t0));
    if (ok)
        fprintf(f, "state_total_bytes=%lu VmRSS_kB=%ld VmHWM_kB=%ld\n", (unsigned long) MemoryContextMemAllocated(n->cx, true),
                proc_kb("VmRSS:"), proc_kb("VmHWM:"));
    if (ok)
    {
        char hex[65];

        char hex2[65];
        int64 t1 = mono_ms();
        bool ok2;

        state_hash(n, hex);
        fprintf(f, "hash=%s\n", hex);
        ok2 = state_rebuild_hash(hex2);
        fprintf(f, "stream_ok=%d stream_ms=%ld\nstream_hash=%s\n", ok2, (long) (mono_ms() - t1), ok2 ? hex2 : "none");
    }
    fclose(f);
    if (ok)
    {
        if (live)
            state_free(live);
        live = n;
    }
    else
        state_free(n);
}

static void
do_report(void)
{
    char path[128], hex[65], hex2[65];
    FILE *f;
    State *eff = state_new();
    Buf counts, counts2, sample;
    int feeds_equal = 0, feeds_total = 0;

    snprintf(path, sizeof(path), "%s", fpath("report"));
    state_from_file(eff, "/tmp/c1d/base.bin");
    if (file_exists(fpath("include_delta")))
        state_from_file(eff, "/tmp/c1d/delta.bin");
    f = fopen(path, "w");
    if (live == NULL)
    {
        fprintf(f, "live=none\n");
        fclose(f);
        state_free(eff);
        return;
    }
    state_hash(live, hex);
    state_hash(eff, hex2);
    buf_init(&counts, 128);
    buf_init(&counts2, 128);
    state_counts_json(live, &counts);
    state_counts_json(eff, &counts2);
    buf_put(&counts, "", 1);
    buf_put(&counts2, "", 1);
    fprintf(f, "live_hash=%s\neffects_hash=%s\nequal=%d\napplied=%ld dropped=%ld zero_xid=%ld pending=%d\n", hex, hex2,
            strcmp(hex, hex2) == 0, n_applied, n_dropped, n_replayed_zero, n_pend);
    fprintf(f, "live_counts=%s\neffects_counts=%s\n", counts.data, counts2.data);

    /* the same feeds from both states */
    buf_init(&sample, 256);
    state_sample_json(live, 12, 0, &sample);
    {
        /* extract the quoted uuids after "users":[ */
        const char *p = sample.data;
        pg_uuid_t u;
        char t[37];

        p = strstr(p, "\"users\":[");
        if (p)
        {
            p += 9;
            while (*p == '"')
            {
                memcpy(t, p + 1, 36);
                t[36] = 0;
                p += 39;
                if (*p == ',')
                    p++;
                if (uuid_from_text(t, &u))
                {
                    FeedLocal *fl = palloc(sizeof(FeedLocal));
                    Buf o1, o2, e1, e2;
                    char cred[16];

                    cred_make(&u, cred);
                    buf_init(&o1, 256);
                    buf_init(&o2, 256);
                    buf_init(&e1, 64);
                    buf_init(&e2, 64);
                    if (read_feed_local(live, &u, cred, NULL, 0, fl, &e1) == OC_OK)
                        read_feed_render(live, &u, fl, NULL, 0, false, &o1);
                    if (read_feed_local(eff, &u, cred, NULL, 0, fl, &e2) == OC_OK)
                        read_feed_render(eff, &u, fl, NULL, 0, false, &o2);
                    feeds_total++;
                    if (o1.len > 0 && o1.len == o2.len && memcmp(o1.data, o2.data, o1.len) == 0)
                        feeds_equal++;
                    pfree(fl);
                    pfree(o1.data);
                    pfree(o2.data);
                    pfree(e1.data);
                    pfree(e2.data);
                }
            }
        }
    }
    fprintf(f, "feeds_equal=%d/%d\n", feeds_equal, feeds_total);
    fprintf(f, "done=1\n");
    fclose(f);
    state_free(eff);
}

void
c1_worker_main(Datum arg)
{
    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);

    for (;;)
    {
        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 100, PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        if (file_exists(fpath("trigger_free_live")))
        {
            unlink(fpath("trigger_free_live"));
            if (live)
                state_free(live);
            live = NULL;
        }
        if (file_exists(fpath("trigger_mem")))
        {
            unlink(fpath("trigger_mem"));
            do_mem();
        }
        if (file_exists(fpath("trigger_rebuild")))
        {
            unlink(fpath("trigger_rebuild"));
            do_rebuild();
        }
        if (live)
            drain();
        if (file_exists(fpath("trigger_report")))
        {
            unlink(fpath("trigger_report"));
            do_report();
        }
    }
}
