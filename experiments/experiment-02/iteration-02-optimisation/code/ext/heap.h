/*
 * heap.h — direct heap and index access for the hot write path (IMPLEMENTATION-SPEC-OPT.md A5 / D5).
 *
 * The writer workers apply their changes with these functions instead of PL/pgSQL through SPI: no parsing, no
 * planning, no executor. Every table of the cell schema that a hot change touches has a fixed descriptor (columns by
 * number, primary key index by name); a lookup is an index scan on the primary key, an insert is simple_heap_insert +
 * ExecInsertIndexTuples, an update is simple_heap_update (+ index entries unless it was HOT).
 *
 * Usage inside a transaction (writer.c): hz_begin(); ... hz_get / hz_insert / hz_update ...; hz_end() before commit
 * or abort handling. Locks are the transaction's own (released at commit); nothing here commits.
 */
#ifndef CELL_HEAP_H
#define CELL_HEAP_H

#include "postgres.h"

#include "access/htup_details.h"
#include "executor/tuptable.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"

/* The tables (descriptors in heap.c). Column numbers are the schema's (sql/schema.sql), checked at first use. */
enum HzTable {
    HT_USERS = 0, HT_POSTS, HT_LIKES, HT_LIKE_MARKS, HT_POST_COUNTS, HT_REQUESTS, HT_FOLLOWS, HT_COMMENTS,
    HT_S_PROFILES, HT_S_TOMBSTONES, HT_S_BLOCKS, HT_OUTBOX, HT_N
};

/* column numbers */
enum { USERS_ID = 1, USERS_HANDLE, USERS_NAME, USERS_STATE, USERS_VERSION, USERS_CREATED, USERS_DELETED };
enum { POSTS_AUTHOR = 1, POSTS_ID, POSTS_TS, POSTS_BODY, POSTS_MEDIA, POSTS_STATE, POSTS_VERSION, POSTS_DELETED };
enum { LIKES_USER = 1, LIKES_AUTHOR, LIKES_POST, LIKES_ACTIVE, LIKES_VERSION, LIKES_UPDATED };
enum { MARKS_AUTHOR = 1, MARKS_POST, MARKS_LIKER, MARKS_ACTIVE, MARKS_VERSION };
enum { COUNTS_POST = 1, COUNTS_AUTHOR, COUNTS_COUNT, COUNTS_VERSION };
enum { REQ_ACTOR = 1, REQ_KEY, REQ_ACTION, REQ_HASH, REQ_OUTCOME, REQ_RESULT, REQ_CREATED };
enum { FOLLOWS_FOLLOWER = 1, FOLLOWS_FOLLOWEE, FOLLOWS_ACTIVE, FOLLOWS_VERSION, FOLLOWS_UPDATED };
enum { COMMENTS_ROOT = 1, COMMENTS_ID, COMMENTS_PAUTHOR, COMMENTS_POST, COMMENTS_AUTHOR, COMMENTS_PARENT, COMMENTS_DEPTH,
       COMMENTS_BODY, COMMENTS_STATE, COMMENTS_VERSION, COMMENTS_CREATED };
enum { SPROF_ID = 1, SPROF_HANDLE, SPROF_NAME, SPROF_ACTIVE, SPROF_VERSION };
enum { TOMB_AUTHOR = 1, TOMB_POST };
enum { SBLK_LO = 1, SBLK_HI, SBLK_LOHI, SBLK_HILO, SBLK_VERSION };
enum { OUTBOX_SEQ = 1, OUTBOX_TARGET, OUTBOX_KIND, OUTBOX_PAYLOAD, OUTBOX_CREATED };

void hz_begin(void);                 /* start of a transaction's table access (after StartTransactionCommand) */
void hz_end(void);                   /* close everything opened; call before CommitTransactionCommand / abort */
void hz_refresh_snapshot(void);      /* a new snapshot (READ COMMITTED sees what the lock holders committed); ends open scans */

/* Primary key lookup: key values are uuid datums (UUIDPGetDatum) in key order. Returns the table's slot positioned on
 * the row (valid until the next hz_get on the same table, hz_insert/hz_update on it, or hz_end) or NULL. */
TupleTableSlot *hz_get(int t, int nkeys, const pg_uuid_t *const *keys);
/* the same with a text key (users, s_profiles are uuid; used by none of the hot paths) */

/* Insert a row (values for every column, in column order; nulls) and its index entries. */
void hz_insert(int t, Datum *values, bool *nulls);
/* Update the row `old` (the slot returned by hz_get) replacing the columns cols[0..n) by values/nulls; the index entries
 * are added unless the update was HOT. */
void hz_update(int t, TupleTableSlot *old, int n, const int *cols, Datum *values, bool *nulls);
/* Make the transaction's own changes visible to the following lookups. */
void hz_cci(void);

/* Count the active rows of `follows` for one follower, stopping at `limit`. */
int hz_count_follows(const pg_uuid_t *follower, int limit);

/* Advisory locks (transaction level): the request lock of (actor, key) and the per-post lock. */
void hz_lock_request(const pg_uuid_t *actor, const pg_uuid_t *key);
void hz_lock_post(const pg_uuid_t *post);
/* the entity lock space of hz_lock_post: any 64-bit key (fnv1a64 of the entity's bytes) */
void hz_lock_hash(uint64 h);

/* The transaction's start time truncated to milliseconds (what date_trunc('milliseconds', now()) gives in SQL). */
TimestampTz hz_now_ms(void);

/* nextval of the outbox sequence */
int64 hz_outbox_nextval(void);

/* column readers on a slot */
static inline const pg_uuid_t *
hz_uuid(TupleTableSlot *s, int attno)
{
    bool isnull;
    Datum d = slot_getattr(s, attno, &isnull);

    return isnull ? NULL : DatumGetUUIDP(d);
}
static inline bool
hz_bool(TupleTableSlot *s, int attno)
{
    bool isnull;
    Datum d = slot_getattr(s, attno, &isnull);

    return !isnull && DatumGetBool(d);
}
static inline int64
hz_i64(TupleTableSlot *s, int attno)
{
    bool isnull;
    Datum d = slot_getattr(s, attno, &isnull);

    return isnull ? 0 : DatumGetInt64(d);
}
static inline int32
hz_i32(TupleTableSlot *s, int attno)
{
    bool isnull;
    Datum d = slot_getattr(s, attno, &isnull);

    return isnull ? 0 : DatumGetInt32(d);
}
static inline int16
hz_i16(TupleTableSlot *s, int attno)
{
    bool isnull;
    Datum d = slot_getattr(s, attno, &isnull);

    return isnull ? 0 : DatumGetInt16(d);
}
static inline int64
hz_ts(TupleTableSlot *s, int attno, bool *isnull)
{
    Datum d = slot_getattr(s, attno, isnull);

    return *isnull ? 0 : DatumGetTimestampTz(d);
}

#endif /* CELL_HEAP_H */
