/*
 * heap.c — direct heap and index access for the hot write path (IMPLEMENTATION-SPEC-OPT.md A5 / D5). See heap.h.
 *
 * Each table the hot changes touch has a descriptor: its columns (checked against the catalog at first use, so a
 * change of sql/schema.sql cannot silently misalign these numbers), its primary key index (btree, uuid columns).
 * Per transaction a table is opened once (RowExclusiveLock), with a slot for lookups, a slot for new tuples and, only
 * when a row is inserted or an update was not HOT, its indexes (ExecOpenIndices) for ExecInsertIndexTuples. All the
 * memory is the caller's current context (the writer's per-request context), all the locks are the transaction's.
 */
#include "postgres.h"

#include "cell.h"
#include "heap.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/pg_namespace_d.h"
#include "commands/sequence.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

typedef struct HTab {
    const char *rel;
    const char *pk;
    int natts;
    int nkey;
    const char *const *cols;        /* the expected column names, in order */
    Oid relid, pkid;                /* resolved once per process */
    /* per transaction */
    bool open;
    Relation r, pkr;
    TupleTableSlot *slot;           /* lookups */
    TupleTableSlot *nslot;          /* the tuple being added to the indexes */
    IndexScanDesc scan;             /* the primary key scan (nkey keys), reused by rescans */
    ResultRelInfo *rri;             /* indexes opened for modification, lazily */
} HTab;

static const char *const c_users[] = {"id", "handle", "display_name", "state", "version", "created_at", "deleted_at"};
static const char *const c_posts[] = {"author_id", "post_id", "post_ts", "body", "media_key", "state", "entity_version", "deleted_at"};
static const char *const c_likes[] = {"user_id", "post_author_id", "post_id", "active", "edge_version", "updated_at"};
static const char *const c_marks[] = {"post_author_id", "post_id", "liker_id", "active", "edge_version"};
static const char *const c_counts[] = {"post_id", "post_author_id", "like_count", "count_version"};
static const char *const c_req[] = {"actor_id", "request_key", "action", "args_hash", "outcome", "result", "created_at"};
static const char *const c_follows[] = {"follower_id", "followee_id", "active", "edge_version", "updated_at"};
static const char *const c_comments[] = {"root_id", "comment_id", "post_author_id", "post_id", "author_id", "parent_id", "depth",
                                         "body", "state", "entity_version", "created_at"};
static const char *const c_sprof[] = {"id", "handle", "display_name", "active", "version"};
static const char *const c_tomb[] = {"post_author_id", "post_id"};
static const char *const c_sblk[] = {"lo_id", "hi_id", "lo_blocks_hi", "hi_blocks_lo", "version"};
static const char *const c_outbox[] = {"seq", "target_group", "kind", "payload", "created_at"};

static HTab tabs[HT_N] = {
    [HT_USERS] = {"users", "users_pkey", 7, 1, c_users},
    [HT_POSTS] = {"posts", "posts_pkey", 8, 2, c_posts},
    [HT_LIKES] = {"likes", "likes_pkey", 6, 3, c_likes},
    [HT_LIKE_MARKS] = {"like_marks", "like_marks_pkey", 5, 3, c_marks},
    [HT_POST_COUNTS] = {"post_counts", "post_counts_pkey", 4, 1, c_counts},
    [HT_REQUESTS] = {"request_results", "request_results_pkey", 7, 2, c_req},
    [HT_FOLLOWS] = {"follows", "follows_pkey", 5, 2, c_follows},
    [HT_COMMENTS] = {"comments", "comments_pkey", 11, 2, c_comments},
    [HT_S_PROFILES] = {"s_profiles", "s_profiles_pkey", 5, 1, c_sprof},
    [HT_S_TOMBSTONES] = {"s_tombstones", "s_tombstones_pkey", 2, 2, c_tomb},
    [HT_S_BLOCKS] = {"s_blocks", "s_blocks_pkey", 5, 2, c_sblk},
    [HT_OUTBOX] = {"outbox", "outbox_pkey", 5, 1, c_outbox},
};

static bool resolved;
static Oid outbox_seq_oid;
static EState *estate;

static void
hz_resolve(void)
{
    for (int i = 0; i < HT_N; i++)
    {
        HTab *t = &tabs[i];

        t->relid = get_relname_relid(t->rel, PG_PUBLIC_NAMESPACE);
        t->pkid = get_relname_relid(t->pk, PG_PUBLIC_NAMESPACE);
        if (!OidIsValid(t->relid) || !OidIsValid(t->pkid))
            elog(ERROR, "cell heap: table %s or its index %s not found", t->rel, t->pk);
    }
    outbox_seq_oid = get_relname_relid("outbox_seq_seq", PG_PUBLIC_NAMESPACE);
    if (!OidIsValid(outbox_seq_oid))
        elog(ERROR, "cell heap: sequence outbox_seq_seq not found");
    resolved = true;
}

void
hz_begin(void)
{
    if (!resolved)
        hz_resolve();
    for (int i = 0; i < HT_N; i++)
    {
        HTab *t = &tabs[i];

        t->open = false;
        t->r = t->pkr = NULL;
        t->slot = t->nslot = NULL;
        t->scan = NULL;
        t->rri = NULL;
    }
    estate = NULL;
}

static HTab *
hz_open(int ti)
{
    HTab *t = &tabs[ti];
    TupleDesc d;

    if (t->open)
        return t;
    t->r = table_open(t->relid, RowExclusiveLock);
    t->pkr = index_open(t->pkid, RowExclusiveLock);
    d = RelationGetDescr(t->r);
    if (d->natts != t->natts)
        elog(ERROR, "cell heap: table %s has %d columns, expected %d", t->rel, d->natts, t->natts);
    for (int i = 0; i < t->natts; i++)
        if (strcmp(NameStr(TupleDescAttr(d, i)->attname), t->cols[i]) != 0)
            elog(ERROR, "cell heap: column %d of %s is %s, expected %s", i + 1, t->rel, NameStr(TupleDescAttr(d, i)->attname), t->cols[i]);
    t->slot = table_slot_create(t->r, NULL);
    t->nslot = MakeSingleTupleTableSlot(d, &TTSOpsHeapTuple);
    t->open = true;
    return t;
}

static void
hz_end_scans(void)
{
    for (int i = 0; i < HT_N; i++)
        if (tabs[i].open && tabs[i].scan != NULL)
        {
            index_endscan(tabs[i].scan);
            tabs[i].scan = NULL;
        }
}

void
hz_end(void)
{
    hz_end_scans();
    for (int i = 0; i < HT_N; i++)
    {
        HTab *t = &tabs[i];

        if (!t->open)
            continue;
        ExecDropSingleTupleTableSlot(t->slot);
        ExecDropSingleTupleTableSlot(t->nslot);
        if (t->rri != NULL)
            ExecCloseIndices(t->rri);
        index_close(t->pkr, NoLock);
        table_close(t->r, NoLock);
        t->open = false;
        t->rri = NULL;
    }
    if (estate != NULL)
    {
        FreeExecutorState(estate);
        estate = NULL;
    }
}

void
hz_refresh_snapshot(void)
{
    hz_end_scans();
    if (ActiveSnapshotSet())
        PopActiveSnapshot();
    PushActiveSnapshot(GetTransactionSnapshot());
}

void
hz_cci(void)
{
    CommandCounterIncrement();
}

TupleTableSlot *
hz_get(int ti, int nkeys, const pg_uuid_t *const *keys)
{
    HTab *t = hz_open(ti);
    ScanKeyData sk[3];
    bool found;

    Assert(nkeys == t->nkey && nkeys <= 3);
    for (int i = 0; i < nkeys; i++)
        ScanKeyInit(&sk[i], (AttrNumber) (i + 1), BTEqualStrategyNumber, F_UUID_EQ, PointerGetDatum(keys[i]));
    if (t->scan == NULL)
        t->scan = index_beginscan(t->r, t->pkr, GetActiveSnapshot(), NULL, nkeys, 0);
    index_rescan(t->scan, sk, nkeys, NULL, 0);
    ExecClearTuple(t->slot);
    found = index_getnext_slot(t->scan, ForwardScanDirection, t->slot);
    return found ? t->slot : NULL;
}

int
hz_count_follows(const pg_uuid_t *follower, int limit)
{
    HTab *t = hz_open(HT_FOLLOWS);
    ScanKeyData sk[1];
    IndexScanDesc sc;
    int n = 0;

    ScanKeyInit(&sk[0], 1, BTEqualStrategyNumber, F_UUID_EQ, PointerGetDatum(follower));
    sc = index_beginscan(t->r, t->pkr, GetActiveSnapshot(), NULL, 1, 0);
    index_rescan(sc, sk, 1, NULL, 0);
    ExecClearTuple(t->slot);
    while (n < limit && index_getnext_slot(sc, ForwardScanDirection, t->slot))
        if (hz_bool(t->slot, FOLLOWS_ACTIVE))
            n++;
    index_endscan(sc);
    ExecClearTuple(t->slot);
    return n;
}

static void
hz_index_tuple(HTab *t, HeapTuple tup, bool update, TU_UpdateIndexes ui)
{
    List *recheck;

    if (estate == NULL)
        estate = CreateExecutorState();
    if (t->rri == NULL)
    {
        t->rri = makeNode(ResultRelInfo);
        InitResultRelInfo(t->rri, t->r, 1, NULL, 0);
        ExecOpenIndices(t->rri, false);
    }
    ExecStoreHeapTuple(tup, t->nslot, false);
    /* `update` is passed as false even for the new version of an updated row: with true, ExecInsertIndexTuples asks
     * ExecGetUpdatedCols for the "index unchanged" hint, which needs a range table entry of the executor state that
     * this code does not have (a crash). The hint only helps bottom-up index deletion; the uniqueness check is the same:
     * the old version is deleted by this transaction and does not conflict. */
    (void) update;
    recheck = ExecInsertIndexTuples(t->rri, t->nslot, estate, false, false, NULL, NIL, ui == TU_Summarizing);
    list_free(recheck);
    ExecClearTuple(t->nslot);
}

void
hz_insert(int ti, Datum *values, bool *nulls)
{
    HTab *t = hz_open(ti);
    HeapTuple tup = heap_form_tuple(RelationGetDescr(t->r), values, nulls);

    simple_heap_insert(t->r, tup);
    hz_index_tuple(t, tup, false, TU_All);
    heap_freetuple(tup);
}

void
hz_update(int ti, TupleTableSlot *old, int n, const int *cols, Datum *values, bool *nulls)
{
    HTab *t = hz_open(ti);
    bool shouldFree;
    HeapTuple oldtup = ExecFetchSlotHeapTuple(old, false, &shouldFree);
    HeapTuple newtup = heap_modify_tuple_by_cols(oldtup, RelationGetDescr(t->r), n, (int *) cols, values, nulls);
    ItemPointerData otid = old->tts_tid;
    TU_UpdateIndexes ui;

    simple_heap_update(t->r, &otid, newtup, &ui);
    if (ui != TU_None)
        hz_index_tuple(t, newtup, true, ui);
    heap_freetuple(newtup);
    if (shouldFree)
        heap_freetuple(oldtup);
    ExecClearTuple(old);
}

/* ---------------------------------------------------------------------------------------------- */

static void
lock_adv(uint64 h, uint8 field4)
{
    LOCKTAG tag;

    SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) (h >> 32), (uint32) h, field4);
    (void) LockAcquire(&tag, ExclusiveLock, false, false);
    CHECK_FOR_INTERRUPTS();
}

void
hz_lock_request(const pg_uuid_t *actor, const pg_uuid_t *key)
{
    char buf[32];

    memcpy(buf, actor->data, 16);
    memcpy(buf + 16, key->data, 16);
    lock_adv(fnv1a64(buf, 32), 1);
}

void
hz_lock_post(const pg_uuid_t *post)
{
    lock_adv(fnv1a64(post->data, 16), 2);
}

void
hz_lock_hash(uint64 h)
{
    lock_adv(h, 2);
}

TimestampTz
hz_now_ms(void)
{
    TimestampTz ts = GetCurrentTransactionStartTimestamp();

    return ts - (ts % 1000);
}

int64
hz_outbox_nextval(void)
{
    if (!resolved)
        hz_resolve();
    return nextval_internal(outbox_seq_oid, false);
}
