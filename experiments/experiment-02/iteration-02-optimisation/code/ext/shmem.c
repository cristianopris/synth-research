/*
 * shmem.c — shared memory of the extension: the cluster status block, the writer slots, the two ring queues
 * and the outbox acknowledgement table (Coder 1).
 *
 * Queue semantics (see also the report to Designer):
 *  - A ring of `cap` bytes holds entries [u32 len][u32 xid][payload, padded to 8]. Positions are absolute,
 *    monotonically increasing byte offsets; the physical offset is position % cap.
 *  - `read` is the consumer's position, `head` the producers'. For Q_APPLY the ring also *retains* the entries
 *    already consumed (space is reclaimed oldest first only when a producer needs it): a consumer that
 *    attaches (queue_attach, called by state_rebuild before it takes its snapshot, or implicitly by the first
 *    queue_pop) starts reading at the oldest retained entry. Everything applied twice is idempotent, and no
 *    transaction that was in flight when a snapshot was taken can have been consumed and forgotten.
 *  - While no consumer is attached, a full ring drops its oldest unconsumed entries instead of blocking (a
 *    standby's redo must not stall recovery before the serving worker exists; the worker rebuilds from the
 *    tables when it attaches). Once a consumer is attached, producers block (1 ms latch waits) until space
 *    appears.
 */
#include "postgres.h"

#include "cell.h"

#include "miscadmin.h"
#include "postmaster/startup.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/memutils.h"
#include "utils/wait_classes.h"

ClusterStatus *cell_status = NULL;
WriterSlot *cell_slots = NULL;

typedef struct SharedQueue {
    uint64 cap;             /* ring bytes, multiple of 8 */
    uint64 head;            /* next write position */
    uint64 read;            /* next unread entry */
    uint64 oldest;          /* oldest retained entry (== read when the queue does not retain) */
    uint64 depth;           /* unread entries */
    uint64 pushes, pops, dropped;
    int consumer_pid;       /* 0 = no consumer attached */
    Latch *consumer_latch;
    bool retain;
    char data[FLEXIBLE_ARRAY_MEMBER];
} SharedQueue;

typedef struct EntryHdr {
    uint32 len;
    uint32 xid;
} EntryHdr;

#define ENTRY_SIZE(len) ((uint64) sizeof(EntryHdr) + (((uint64) (len) + 7) & ~(uint64) 7))

static SharedQueue *queues[2] = {NULL, NULL};
static LWLock *queue_locks[2] = {NULL, NULL};

/* Per-process pop buffers (one per queue). */
static char *pop_buf[2] = {NULL, NULL};
static Size pop_cap[2] = {0, 0};
static bool detach_registered = false;

static Size
queue_bytes(int qi)
{
    return qi == Q_APPLY ? CELL_APPLY_QUEUE_BYTES : CELL_BCAST_QUEUE_BYTES;
}

static Size
cell_shmem_size(void)
{
    Size sz = 0;

    sz = add_size(sz, MAXALIGN(sizeof(ClusterStatus)));
    sz = add_size(sz, mul_size(MAXALIGN(sizeof(WriterSlot)), CELL_WRITERS));
    sz = add_size(sz, MAXALIGN(offsetof(SharedQueue, data) + CELL_APPLY_QUEUE_BYTES));
    sz = add_size(sz, MAXALIGN(offsetof(SharedQueue, data) + CELL_BCAST_QUEUE_BYTES));
    return add_size(sz, 4096);
}

void
cell_shmem_request(void)
{
    RequestAddinShmemSpace(cell_shmem_size());
    RequestNamedLWLockTranche("cell", 2);
}

void
cell_shmem_startup(void)
{
    bool found;
    LWLockPadded *tranche;

    LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

    cell_status = ShmemInitStruct("cell cluster status", sizeof(ClusterStatus), &found);
    if (!found)
    {
        memset(cell_status, 0, sizeof(ClusterStatus));
        SpinLockInit(&cell_status->mutex);
    }

    cell_slots = ShmemInitStruct("cell writer slots", mul_size(sizeof(WriterSlot), CELL_WRITERS), &found);
    if (!found)
    {
        memset(cell_slots, 0, mul_size(sizeof(WriterSlot), CELL_WRITERS));
        for (int i = 0; i < CELL_WRITERS; i++)
            SpinLockInit(&cell_slots[i].mutex);
    }

    tranche = GetNamedLWLockTranche("cell");
    for (int qi = 0; qi < 2; qi++)
    {
        Size bytes = queue_bytes(qi);

        queues[qi] = ShmemInitStruct(qi == Q_APPLY ? "cell apply queue" : "cell broadcast queue",
                                     offsetof(SharedQueue, data) + bytes, &found);
        queue_locks[qi] = &tranche[qi].lock;
        if (!found)
        {
            memset(queues[qi], 0, offsetof(SharedQueue, data));
            queues[qi]->cap = bytes;
            queues[qi]->retain = (qi == Q_APPLY);
        }
    }

    LWLockRelease(AddinShmemInitLock);
}

/* ------------------------------------------------------------------------------------------------ */
/* Ring helpers (called with the queue's lock held)                                                  */
/* ------------------------------------------------------------------------------------------------ */

static void
ring_write(SharedQueue *q, uint64 pos, const void *src, uint64 n)
{
    uint64 off = pos % q->cap;
    uint64 first = Min(n, q->cap - off);

    memcpy(q->data + off, src, first);
    if (first < n)
        memcpy(q->data, (const char *) src + first, n - first);
}

static void
ring_read(SharedQueue *q, uint64 pos, void *dst, uint64 n)
{
    uint64 off = pos % q->cap;
    uint64 first = Min(n, q->cap - off);

    memcpy(dst, q->data + off, first);
    if (first < n)
        memcpy((char *) dst + first, q->data, n - first);
}

static uint64
entry_size_at(SharedQueue *q, uint64 pos)
{
    EntryHdr h;

    ring_read(q, pos, &h, sizeof(h));
    return ENTRY_SIZE(h.len);
}

/* ------------------------------------------------------------------------------------------------ */
/* Queues                                                                                            */
/* ------------------------------------------------------------------------------------------------ */

static void
queue_detach_cb(int code, Datum arg)
{
    for (int qi = 0; qi < 2; qi++)
    {
        SharedQueue *q = queues[qi];

        if (q == NULL)
            continue;
        LWLockAcquire(queue_locks[qi], LW_EXCLUSIVE);
        if (q->consumer_pid == MyProcPid)
        {
            q->consumer_pid = 0;
            q->consumer_latch = NULL;
#ifdef CELL_QUEUE_DEBUG
            elog(LOG, "cell queue %d: consumer %d detached", qi, MyProcPid);
#endif
        }
        LWLockRelease(queue_locks[qi]);
    }
}

void
queue_attach(enum CellQueue qi)
{
    SharedQueue *q = queues[qi];

    if (!detach_registered)
    {
        before_shmem_exit(queue_detach_cb, 0);
        detach_registered = true;
    }
    LWLockAcquire(queue_locks[qi], LW_EXCLUSIVE);
#ifdef CELL_QUEUE_DEBUG
    elog(LOG, "cell queue %d: pid %d attaches (previous consumer %d)", qi, MyProcPid, q->consumer_pid);
#endif
    q->consumer_pid = MyProcPid;
    q->consumer_latch = MyLatch;
    if (q->retain)
    {
        uint64 n = 0;

        q->read = q->oldest;
        for (uint64 pos = q->read; pos < q->head; pos += entry_size_at(q, pos))
            n++;
        q->depth = n;
    }
    LWLockRelease(queue_locks[qi]);
}

void
queue_push(enum CellQueue qi, TransactionId xid, const char *batch, uint32 len)
{
    SharedQueue *q = queues[qi];
    uint64 need = ENTRY_SIZE(len);
    bool swallowed = false;

    if (need > q->cap / 2)
        ereport(ERROR, (errmsg("cell: effect batch of %u bytes is too large for the queue", len)));

    for (;;)
    {
        bool pushed = false;
        Latch *wake = NULL;

        LWLockAcquire(queue_locks[qi], LW_EXCLUSIVE);
        if (q->head - q->read + need > q->cap && q->consumer_pid == 0)
        {
            /* Nobody consumes: drop the oldest unread entries (the consumer rebuilds from the tables). */
            while (q->head - q->read + need > q->cap && q->read < q->head)
            {
                q->read += entry_size_at(q, q->read);
                q->depth--;
                q->dropped++;
            }
            if (q->oldest < q->read && !q->retain)
                q->oldest = q->read;
        }
        if (q->head - q->read + need <= q->cap)
        {
            EntryHdr h;

            /* Reclaim retained (already consumed) entries, oldest first, until the new entry fits. */
            while (q->head + need - q->oldest > q->cap && q->oldest < q->read)
                q->oldest += entry_size_at(q, q->oldest);
            h.len = len;
            h.xid = (uint32) xid;
            ring_write(q, q->head, &h, sizeof(h));
            ring_write(q, q->head + sizeof(h), batch, len);
            q->head += need;
            q->depth++;
            q->pushes++;
            if (q->depth == 1)
                wake = q->consumer_latch;
            pushed = true;
        }
        LWLockRelease(queue_locks[qi]);

        if (pushed)
        {
            if (wake != NULL)
                SetLatch(wake);
            break;
        }

        /* Full with a live consumer: wait for room. */
        {
            int ev = WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1, PG_WAIT_EXTENSION);

            if (ev & WL_LATCH_SET)
            {
                ResetLatch(MyLatch);
                swallowed = true;
            }
            if (AmStartupProcess())
                ProcessStartupProcInterrupts();
            else
                CHECK_FOR_INTERRUPTS();
        }
    }
    if (swallowed)
        SetLatch(MyLatch);      /* give the wake-up we consumed back to the caller's own loop */
}

bool
queue_pop(enum CellQueue qi, QueueEntry *out)
{
    SharedQueue *q = queues[qi];

    if (q->consumer_pid != MyProcPid)
        queue_attach(qi);

    for (;;)
    {
        EntryHdr h;

        LWLockAcquire(queue_locks[qi], LW_EXCLUSIVE);
        if (q->read == q->head)
        {
            LWLockRelease(queue_locks[qi]);
            return false;
        }
        ring_read(q, q->read, &h, sizeof(h));
        if (pop_buf[qi] == NULL || pop_cap[qi] < h.len)
        {
            Size ncap = Max((Size) 65536, (Size) h.len);

            LWLockRelease(queue_locks[qi]);
            if (pop_buf[qi] != NULL)
                pfree(pop_buf[qi]);
            pop_buf[qi] = MemoryContextAlloc(TopMemoryContext, ncap);
            pop_cap[qi] = ncap;
            continue;
        }
        ring_read(q, q->read + sizeof(h), pop_buf[qi], h.len);
        q->read += ENTRY_SIZE(h.len);
        q->depth--;
        q->pops++;
        if (!q->retain)
            q->oldest = q->read;
        LWLockRelease(queue_locks[qi]);
        out->len = h.len;
        out->xid = (TransactionId) h.xid;
        out->batch = pop_buf[qi];
        return true;
    }
}

uint32
queue_depth(enum CellQueue qi)
{
    SharedQueue *q = queues[qi];
    uint64 d;

    LWLockAcquire(queue_locks[qi], LW_SHARED);
    d = q->depth;
    LWLockRelease(queue_locks[qi]);
    return d > PG_UINT32_MAX ? PG_UINT32_MAX : (uint32) d;
}

uint64
queue_used_bytes(enum CellQueue qi)
{
    SharedQueue *q = queues[qi];
    uint64 d;

    LWLockAcquire(queue_locks[qi], LW_SHARED);
    d = q->head - q->read;
    LWLockRelease(queue_locks[qi]);
    return d;
}

/* ------------------------------------------------------------------------------------------------ */
/* Outbox acknowledgement table                                                                      */
/* ------------------------------------------------------------------------------------------------ */

static void
wake_pid(int pid)
{
    if (pid <= 0)
        return;
    for (int i = 0; i < CELL_WRITERS; i++)
    {
        Latch *l = cell_slots[i].writer_latch;

        if (l != NULL && l->owner_pid == pid)
        {
            SetLatch(l);
            return;
        }
    }
}

/* A slot can be taken over when it is empty, finished, or only holds an early acknowledgement. */
static bool
ack_slot_free(const OutboxAck *a)
{
    return a->seq == 0 || a->done || a->groups_needed == 0;
}

OutboxAck *
ack_register(uint64 seq, uint32 groups_needed, int waiter_pid)
{
    OutboxAck *a = &cell_status->acks[seq % CELL_ACK_RING];

    SpinLockAcquire(&cell_status->mutex);
    if (a->seq == seq)
    {
        /* acknowledgements that arrived before the registration are kept */
        a->groups_needed = groups_needed;
        a->waiter_pid = waiter_pid;
        a->done = (groups_needed == 0 || (a->groups_acked & groups_needed) == groups_needed) ? 1 : 0;
    }
    else if (ack_slot_free(a))
    {
        a->seq = seq;
        a->groups_needed = groups_needed;
        a->groups_acked = 0;
        a->waiter_pid = waiter_pid;
        a->done = groups_needed == 0 ? 1 : 0;
    }
    else
        a = NULL;
    SpinLockRelease(&cell_status->mutex);
    return a;
}

void
ack_group(uint64 seq, int group)
{
    OutboxAck *a = &cell_status->acks[seq % CELL_ACK_RING];
    uint32 bit = (group >= 1 && group <= 32) ? ((uint32) 1 << (group - 1)) : 0;
    int wake = 0;

    SpinLockAcquire(&cell_status->mutex);
    if (a->seq != seq)
    {
        if (ack_slot_free(a))
        {
            a->seq = seq;
            a->groups_needed = 0;       /* not registered yet: never "done" */
            a->groups_acked = 0;
            a->waiter_pid = 0;
            a->done = 0;
        }
        else
            bit = 0;
    }
    if (a->seq == seq)
    {
        a->groups_acked |= bit;
        if (a->groups_needed != 0 && !a->done && (a->groups_acked & a->groups_needed) == a->groups_needed)
        {
            a->done = 1;
            wake = a->waiter_pid;
        }
    }
    SpinLockRelease(&cell_status->mutex);
    wake_pid(wake);
}

OutboxAck *
ack_find(uint64 seq)
{
    OutboxAck *a = &cell_status->acks[seq % CELL_ACK_RING];

    return a->seq == seq ? a : NULL;
}
