/*
 * writer.c — writer background workers (IMPLEMENTATION-SPEC-2.md 6.2, 6.3). Owner: Coder 2.
 *
 * One worker per slot (CELL_WRITERS of them, started when recovery has finished). A worker sleeps on its
 * latch; when its slot is SUBMITTED it runs ONE transaction:
 *   kind 0  a client change (payload = the type-1 request payload, deadline_ms = absolute CLOCK_MONOTONIC
 *           milliseconds modulo 2^32): call the w_* function, build the EffectBatch and the outbox rows from
 *           the returned columns, insert them, XLogInsert the batch (rmgr_insert), commit (remote_apply
 *           replication wait included), push the batch to the apply (and broadcast) queue, wait for the
 *           outbox acknowledgements when the change needs them, post the answer.
 *   kind 1  an outbox delivery handed over by the agent on a slot with index >= CELL_CLIENT_SLOTS (payload = kind
 *           string, NUL, EffectBatch; lower slots answer OC_UNAVAILABLE): apply it
 *           idempotently (w_apply_*), WAL-log what changed, commit, push, answer OC_OK. The answer body is the
 *           8-byte little-endian copy of slot->outbox_seq_first (the seq the agent stored there, if any).
 * Answers: slot->outcome (CellOutcome), slot->has_credential/credential, slot->answer = the complete JSON body for
 * OC_OK ({"outcome":"ok","result":...}); for every other outcome the body is empty and the caller renders
 * {"outcome":"<name>"}.
 */
#include "cell.h"
#include "heap.h"
#include "proto.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "replication/syncrep.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/spin.h"
#include "tcop/tcopprot.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timeout.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"

/* ---------------------------------------------------------------------------------------------- */
/* Prepared statements                                                                              */
/* ---------------------------------------------------------------------------------------------- */

enum StmtId {
    S_REGISTER, S_NAME, S_DELACCT, S_BLOCK, S_DELPOST, S_DELCOMMENT,
    S_OB_INSERT, S_OB_PENDING, S_OB_PRESENT,
    S_COUNT
};

typedef struct Stmt {
    const char *sql;
    int nargs;
    Oid argt[10];
    SPIPlanPtr plan;
} Stmt;

#define U UUIDOID
#define B BYTEAOID
#define T TEXTOID
#define BL BOOLOID
#define TS TIMESTAMPTZOID
#define I8 INT8OID
#define I4 INT4OID

static Stmt stmts[S_COUNT] = {
    [S_REGISTER] = {"SELECT stored, outcome, result::text, id, version, created_at, req_at FROM w_register($1,$2,$3,$4,$5,$6,$7)",
                    7, {U, B, T, T, U, TS, BL}},
    [S_NAME] = {"SELECT stored, outcome, result::text, version, display_name, handle, created_at, req_at FROM w_display_name($1,$2,$3,$4)",
                4, {U, U, B, T}},
    [S_DELACCT] = {"SELECT stored, outcome, result::text, version, deleted_at, handle, display_name, created_at, req_at FROM w_delete_account($1,$2,$3)",
                   3, {U, U, B}},
    [S_BLOCK] = {"SELECT stored, outcome, result::text, lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version, updated_at, req_at FROM w_block($1,$2,$3,$4,$5)",
                 5, {U, U, B, U, BL}},
    [S_DELPOST] = {"SELECT stored, outcome, result::text, entity_version, deleted_at, req_at FROM w_delete_post($1,$2,$3,$4,$5)",
                   5, {U, U, B, U, U}},
    [S_DELCOMMENT] = {"SELECT stored, outcome, result::text, entity_version, post_author_id, post_id, parent_id, depth, created_at, req_at FROM w_delete_comment($1,$2,$3,$4,$5)",
                      5, {U, U, B, U, U}},
    [S_OB_INSERT] = {"INSERT INTO outbox(target_group, kind, payload) VALUES($1,$2,$3) RETURNING seq", 3, {I4, T, B}},
    [S_OB_PENDING] = {"SELECT seq, target_group FROM outbox ORDER BY seq LIMIT 64", 0, {0}},
    [S_OB_PRESENT] = {"SELECT seq FROM outbox WHERE seq = ANY($1)", 1, {INT8ARRAYOID}},
};

#undef U
#undef B
#undef T
#undef BL
#undef TS
#undef I8
#undef I4

static MemoryContext req_ctx;      /* reset after every request */

static SPIPlanPtr
get_plan(int id)
{
    Stmt *s = &stmts[id];

    if (s->plan == NULL)
    {
        SPIPlanPtr p = SPI_prepare(s->sql, s->nargs, s->argt);

        if (p == NULL)
            elog(ERROR, "cell writer: SPI_prepare(%d) failed: %s", id, SPI_result_code_string(SPI_result));
        if (SPI_keepplan(p))
            elog(ERROR, "cell writer: SPI_keepplan failed");
        s->plan = p;
    }
    return s->plan;
}

/* ---------------------------------------------------------------------------------------------- */
/* Argument and column helpers                                                                      */
/* ---------------------------------------------------------------------------------------------- */

typedef struct Args {
    Datum v[12];
    char n[12];
    int cnt;
} Args;

static void a_uuid(Args *a, const pg_uuid_t *u) { pg_uuid_t *c = palloc(UUID_LEN); memcpy(c, u, UUID_LEN); a->v[a->cnt] = UUIDPGetDatum(c); a->n[a->cnt++] = ' '; }
static void a_bool(Args *a, bool b) { a->v[a->cnt] = BoolGetDatum(b); a->n[a->cnt++] = ' '; }
static void a_i32(Args *a, int32 x) { a->v[a->cnt] = Int32GetDatum(x); a->n[a->cnt++] = ' '; }
static void a_ts(Args *a, int64 ms) { a->v[a->cnt] = TimestampTzGetDatum(ms_to_ts(ms)); a->n[a->cnt++] = ' '; }
static void a_text(Args *a, const char *s, uint32 n) { a->v[a->cnt] = PointerGetDatum(cstring_to_text_with_len(s, n)); a->n[a->cnt++] = ' '; }
static void
a_bytea(Args *a, const char *p, uint32 n)
{
    bytea *b = (bytea *) palloc(VARHDRSZ + n);

    SET_VARSIZE(b, VARHDRSZ + n);
    memcpy(VARDATA(b), p, n);
    a->v[a->cnt] = PointerGetDatum(b);
    a->n[a->cnt++] = ' ';
}

/* Run a prepared statement; `expect` is the SPI_OK_* code. */
static void
run(int id, Args *a, int expect)
{
    int rc = SPI_execute_plan(get_plan(id), a->v, a->n, false, 0);

    /* SPI leaves its procedure context current; everything we keep must be allocated in the request context */
    MemoryContextSwitchTo(req_ctx);
    if (rc != expect)
        elog(ERROR, "cell writer: statement %d returned %d", id, rc);
}

static Datum
col(int i, bool *isnull)
{
    return SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, i, isnull);
}
static bool c_bool(int i) { bool nl; Datum d = col(i, &nl); return !nl && DatumGetBool(d); }
static int64 c_i64(int i) { bool nl; Datum d = col(i, &nl); return nl ? 0 : DatumGetInt64(d); }
static int c_i16(int i) { bool nl; Datum d = col(i, &nl); return nl ? 0 : DatumGetInt16(d); }
static bool c_isnull(int i) { bool nl; (void) col(i, &nl); return nl; }
static int64 c_ms(int i) { bool nl; Datum d = col(i, &nl); return nl ? 0 : ts_to_ms(DatumGetTimestampTz(d)); }
static char *c_text(int i, uint32 *n) { bool nl; Datum d = col(i, &nl); char *s; if (nl) { if (n) *n = 0; return pstrdup(""); } s = TextDatumGetCString(d); if (n) *n = strlen(s); return s; }
static void c_uuid(int i, pg_uuid_t *u) { bool nl; Datum d = col(i, &nl); if (nl) memset(u, 0, UUID_LEN); else memcpy(u, DatumGetUUIDP(d), UUID_LEN); }

/* ---------------------------------------------------------------------------------------------- */
/* Effect builders (section 3.1)                                                                    */
/* ---------------------------------------------------------------------------------------------- */

static const pg_uuid_t ZERO_UUID;

static void
e_user(Buf *b, uint32 *cnt, const pg_uuid_t *id, const char *h, uint32 hn, const char *dn, uint32 dnn,
       bool active, uint64 ver, int64 created, bool has_del, int64 del)
{
    uint32 m = effect_begin(b, EF_USER);

    buf_uuid(b, id); buf_str(b, h, hn); buf_str(b, dn, dnn); buf_u8(b, active); buf_u64(b, ver);
    buf_i64(b, created); buf_u8(b, has_del); buf_i64(b, has_del ? del : 0);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_handle(Buf *b, uint32 *cnt, const char *h, uint32 hn, const pg_uuid_t *uid, int64 created)
{
    uint32 m = effect_begin(b, EF_HANDLE);

    buf_str(b, h, hn); buf_uuid(b, uid); buf_i64(b, created);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_follow(Buf *b, uint32 *cnt, const pg_uuid_t *follower, const pg_uuid_t *followee, bool active, uint64 ver, int64 upd)
{
    uint32 m = effect_begin(b, EF_FOLLOW);

    buf_uuid(b, follower); buf_uuid(b, followee); buf_u8(b, active); buf_u64(b, ver); buf_i64(b, upd);
    effect_end(b, m);
    (*cnt)++;
}

/* kind 4: the post fields, then the post's like count and its version (create_post and delete_post carry 0, 0: a
 * version of 0 never replaces a count, the count of a new post is 0 and a deleted post's count is not changed) */
static void
e_post(Buf *b, uint32 *cnt, const pg_uuid_t *author, const pg_uuid_t *id, int64 ts, const char *body, uint32 bn,
       bool has_media, const char *media, uint32 mn, bool live, uint64 ver, bool has_del, int64 del)
{
    uint32 m = effect_begin(b, EF_POST);

    buf_uuid(b, author); buf_uuid(b, id); buf_i64(b, ts); buf_str(b, body, bn); buf_u8(b, has_media);
    buf_str(b, has_media ? media : "", has_media ? mn : 0); buf_u8(b, live); buf_u64(b, ver);
    buf_u8(b, has_del); buf_i64(b, has_del ? del : 0);
    buf_u32(b, 0); buf_u64(b, 0);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_like(Buf *b, uint32 *cnt, const pg_uuid_t *user, const pg_uuid_t *pauthor, const pg_uuid_t *post, bool active,
       uint64 ver, int64 upd)
{
    uint32 m = effect_begin(b, EF_LIKE);

    buf_uuid(b, user); buf_uuid(b, pauthor); buf_uuid(b, post); buf_u8(b, active); buf_u64(b, ver); buf_i64(b, upd);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_block(Buf *b, uint32 *cnt, const pg_uuid_t *lo, const pg_uuid_t *hi, bool lo_hi, bool hi_lo, uint64 ver, int64 upd)
{
    uint32 m = effect_begin(b, EF_BLOCK);

    buf_uuid(b, lo); buf_uuid(b, hi); buf_u8(b, lo_hi); buf_u8(b, hi_lo); buf_u64(b, ver); buf_i64(b, upd);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_comment(Buf *b, uint32 *cnt, const pg_uuid_t *root, const pg_uuid_t *id, const pg_uuid_t *pauthor,
          const pg_uuid_t *post, const pg_uuid_t *author, bool has_parent, const pg_uuid_t *parent, uint8 depth,
          const char *body, uint32 bn, bool live, uint64 ver, int64 created)
{
    uint32 m = effect_begin(b, EF_COMMENT);

    buf_uuid(b, root); buf_uuid(b, id); buf_uuid(b, pauthor); buf_uuid(b, post); buf_uuid(b, author);
    buf_u8(b, has_parent); buf_uuid(b, has_parent ? parent : &ZERO_UUID); buf_u8(b, depth);
    buf_str(b, body, bn); buf_u8(b, live); buf_u64(b, ver); buf_i64(b, created);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_request(Buf *b, uint32 *cnt, const pg_uuid_t *actor, const pg_uuid_t *key, const char *action, const char *hash,
          const char *result, uint32 rn, int64 created)
{
    uint32 m = effect_begin(b, EF_REQUEST);
    static const char zero_hash[32];

    buf_uuid(b, actor); buf_uuid(b, key); buf_str(b, action, strlen(action));
    buf_u8(b, hash != NULL); buf_put(b, hash ? hash : zero_hash, 32);
    buf_str(b, "ok", 2); buf_str(b, result, rn); buf_i64(b, created);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_mark(Buf *b, uint32 *cnt, const pg_uuid_t *pauthor, const pg_uuid_t *post, const pg_uuid_t *liker, bool active, uint64 ver)
{
    uint32 m = effect_begin(b, EF_LIKE_MARK);

    buf_uuid(b, pauthor); buf_uuid(b, post); buf_uuid(b, liker); buf_u8(b, active); buf_u64(b, ver);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_profile(Buf *b, uint32 *cnt, const pg_uuid_t *id, const char *h, uint32 hn, const char *dn, uint32 dnn, bool active, uint64 ver)
{
    uint32 m = effect_begin(b, EF_PROFILE);

    buf_uuid(b, id); buf_str(b, h, hn); buf_str(b, dn, dnn); buf_u8(b, active); buf_u64(b, ver);
    effect_end(b, m);
    (*cnt)++;
}

static void
e_tomb(Buf *b, uint32 *cnt, const pg_uuid_t *pauthor, const pg_uuid_t *post)
{
    uint32 m = effect_begin(b, EF_TOMBSTONE);

    buf_uuid(b, pauthor); buf_uuid(b, post);
    effect_end(b, m);
    (*cnt)++;
}

/* kind 12: uuid post_author, uuid post_id, u32 like_count, u64 count_version (the version of the post_counts row) */
static void
e_count(Buf *b, uint32 *cnt, const pg_uuid_t *pauthor, const pg_uuid_t *post, uint32 n, uint64 version)
{
    uint32 m = effect_begin(b, EF_COUNT);

    buf_uuid(b, pauthor); buf_uuid(b, post); buf_u32(b, n); buf_u64(b, version);
    effect_end(b, m);
    (*cnt)++;
}

/* Copy the effects of the wanted kinds of `src` (an EffectBatch) into the open batch `dst`. */
static void
copy_kinds(Buf *dst, uint32 *cnt, const char *src, uint32 n, const uint8 *kinds, int nkinds)
{
    Rd r;
    uint32 count;

    rd_init(&r, src, n);
    count = rd_u32(&r);
    for (uint32 i = 0; i < count && !r.err; i++)
    {
        uint8 kind = rd_u8(&r);
        uint32 len = rd_u32(&r);
        const char *p = r.p;

        if (r.err || (uint32) (r.end - r.p) < len)
            break;
        for (int k = 0; k < nkinds; k++)
            if (kinds[k] == kind)
            {
                buf_u8(dst, kind);
                buf_u32(dst, len);
                buf_put(dst, p, len);
                (*cnt)++;
                break;
            }
        r.p += len;
    }
}

/* ---------------------------------------------------------------------------------------------- */
/* One transaction                                                                                   */
/* ---------------------------------------------------------------------------------------------- */

typedef struct ObRow {
    int target;              /* group 1..K */
    const char *kind;
    Buf *payload;            /* EffectBatch, shared between rows */
    bool ack;                /* the answer waits for this row */
    uint64 seq;
} ObRow;

typedef struct WTx {
    const ReqFrame *r;
    bool stored;
    char *outcome_txt;
    char *result;            /* jsonb as text */
    uint32 result_len;
    Buf batch;               /* the WAL EffectBatch (open until finish) */
    uint32 nbatch;
    ObRow *ob;
    int nob;
    pg_uuid_t new_user;      /* register */
    bool register_ok;
} WTx;

static Buf *
new_payload(void)
{
    Buf *b = palloc(sizeof(Buf));

    buf_init(b, 256);
    batch_begin(b);
    return b;
}

static void
add_ob(WTx *tx, int target, const char *kind, Buf *payload, bool ack)
{
    ObRow *o = &tx->ob[tx->nob++];

    o->target = target;
    o->kind = kind;
    o->payload = payload;
    o->ack = ack;
    o->seq = 0;
}

static void
open_stored_columns(WTx *tx)
{
    tx->stored = c_bool(1);
    tx->outcome_txt = c_text(2, NULL);
    tx->result = c_text(3, &tx->result_len);
}

/* ---- per-operation: call, fill effects and outbox rows ------------------------------------------ */

static void
op_register(WTx *tx)
{
    const ReqFrame *r = tx->r;
    Args a = {0};
    pg_uuid_t id, nid;
    int ug;
    bool local;
    int64 now = now_ms();
    uint32 pn = 0;
    Buf *prof = NULL;

    uuid_v7_new(&nid);
    ug = shard_of_uuid(&nid) + 1;
    local = (ug == cell_group);
    a_uuid(&a, &r->key); a_bytea(&a, r->hash, 32); a_text(&a, r->s1, r->s1n); a_text(&a, r->s2, r->s2n);
    a_uuid(&a, &nid); a_ts(&a, now); a_bool(&a, local);
    run(S_REGISTER, &a, SPI_OK_SELECT);
    if (SPI_processed != 1)
        elog(ERROR, "w_register returned %lu rows", (unsigned long) SPI_processed);
    open_stored_columns(tx);
    if (tx->stored)
        return;
    c_uuid(4, &id);
    {
        int64 created = c_ms(6);
        int64 req_at = c_ms(7);

        tx->new_user = id;
        tx->register_ok = true;
        e_handle(&tx->batch, &tx->nbatch, r->s1, r->s1n, &id, created);
        if (local)
            e_user(&tx->batch, &tx->nbatch, &id, r->s1, r->s1n, r->s2, r->s2n, true, 1, created, false, 0);
        e_profile(&tx->batch, &tx->nbatch, &id, r->s1, r->s1n, r->s2, r->s2n, true, 1);
        e_request(&tx->batch, &tx->nbatch, &ZERO_UUID, &r->key, "register", r->hash, tx->result, tx->result_len, req_at);
        if (cell_k > 1)
        {
            prof = new_payload();
            e_profile(prof, &pn, &id, r->s1, r->s1n, r->s2, r->s2n, true, 1);
            batch_end(prof, pn);
            for (int g = 1; g <= cell_k; g++)
            {
                if (g == cell_group)
                    continue;
                if (g == ug)
                {
                    Buf *cu = new_payload();
                    uint32 cn = 0;

                    e_user(cu, &cn, &id, r->s1, r->s1n, r->s2, r->s2n, true, 1, created, false, 0);
                    e_profile(cu, &cn, &id, r->s1, r->s1n, r->s2, r->s2n, true, 1);
                    batch_end(cu, cn);
                    add_ob(tx, g, "create_user", cu, true);
                }
                else
                    add_ob(tx, g, "s_profile", prof, true);
            }
        }
    }
}

static void
op_name(WTx *tx)
{
    const ReqFrame *r = tx->r;
    Args a = {0};
    uint32 pn = 0;

    a_uuid(&a, &r->user); a_uuid(&a, &r->key); a_bytea(&a, r->hash, 32); a_text(&a, r->s1, r->s1n);
    run(S_NAME, &a, SPI_OK_SELECT);
    open_stored_columns(tx);
    if (tx->stored)
        return;
    {
        uint64 ver = c_i64(4);
        uint32 dn, hn;
        char *dname = c_text(5, &dn);
        char *handle = c_text(6, &hn);
        int64 created = c_ms(7), req_at = c_ms(8);

        e_user(&tx->batch, &tx->nbatch, &r->user, handle, hn, dname, dn, true, ver, created, false, 0);
        e_profile(&tx->batch, &tx->nbatch, &r->user, handle, hn, dname, dn, true, ver);
        e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, "change_display_name", r->hash, tx->result, tx->result_len, req_at);
        if (cell_k > 1)
        {
            Buf *prof = new_payload();

            e_profile(prof, &pn, &r->user, handle, hn, dname, dn, true, ver);
            batch_end(prof, pn);
            for (int g = 1; g <= cell_k; g++)
                if (g != cell_group)
                    add_ob(tx, g, "s_profile", prof, true);
        }
    }
}

static void
op_delacct(WTx *tx)
{
    const ReqFrame *r = tx->r;
    Args a = {0};
    uint32 pn = 0;

    a_uuid(&a, &r->user); a_uuid(&a, &r->key); a_bytea(&a, r->hash, 32);
    run(S_DELACCT, &a, SPI_OK_SELECT);
    open_stored_columns(tx);
    if (tx->stored)
        return;
    {
        uint64 ver = c_i64(4);
        int64 deleted = c_ms(5);
        uint32 hn, dn;
        char *handle = c_text(6, &hn);
        char *dname = c_text(7, &dn);
        int64 created = c_ms(8), req_at = c_ms(9);

        e_user(&tx->batch, &tx->nbatch, &r->user, handle, hn, dname, dn, false, ver, created, true, deleted);
        e_profile(&tx->batch, &tx->nbatch, &r->user, handle, hn, dname, dn, false, ver);
        e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, "delete_account", r->hash, tx->result, tx->result_len, req_at);
        if (cell_k > 1)
        {
            Buf *prof = new_payload();

            e_profile(prof, &pn, &r->user, handle, hn, dname, dn, false, ver);
            batch_end(prof, pn);
            for (int g = 1; g <= cell_k; g++)
                if (g != cell_group)
                    add_ob(tx, g, "s_profile", prof, true);
        }
    }
}

static void
op_block(WTx *tx)
{
    const ReqFrame *r = tx->r;
    Args a = {0};
    bool want = (r->op == OP_BLOCK);

    a_uuid(&a, &r->user); a_uuid(&a, &r->key); a_bytea(&a, r->hash, 32); a_uuid(&a, &r->u1); a_bool(&a, want);
    run(S_BLOCK, &a, SPI_OK_SELECT);
    open_stored_columns(tx);
    if (tx->stored)
        return;
    {
        pg_uuid_t lo, hi;
        bool lo_hi, hi_lo;
        int64 ver, upd, req_at;

        c_uuid(4, &lo); c_uuid(5, &hi);
        lo_hi = c_bool(6); hi_lo = c_bool(7); ver = c_i64(8);
        upd = c_isnull(9) ? 0 : c_ms(9);
        req_at = c_ms(10);
        if (ver > 0)
        {
            uint32 pn = 0;

            e_block(&tx->batch, &tx->nbatch, &lo, &hi, lo_hi, hi_lo, ver, upd);
            if (cell_k > 1)
            {
                Buf *p = new_payload();

                e_block(p, &pn, &lo, &hi, lo_hi, hi_lo, ver, upd);
                batch_end(p, pn);
                for (int g = 1; g <= cell_k; g++)
                    if (g != cell_group)
                        add_ob(tx, g, "s_block", p, true);
            }
        }
        e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, rq_action_name(r->op), r->hash, tx->result, tx->result_len, req_at);
    }
}

static void
op_delpost(WTx *tx)
{
    const ReqFrame *r = tx->r;
    Args a = {0};

    a_uuid(&a, &r->user); a_uuid(&a, &r->key); a_bytea(&a, r->hash, 32); a_uuid(&a, &r->u1); a_uuid(&a, &r->u2);
    run(S_DELPOST, &a, SPI_OK_SELECT);
    open_stored_columns(tx);
    if (tx->stored)
        return;
    {
        int64 ver = c_i64(4), deleted = c_ms(5), req_at = c_ms(6);
        int64 pts = uuid_v7_ms(&r->u2);

        e_post(&tx->batch, &tx->nbatch, &r->u1, &r->u2, pts, "", 0, false, "", 0, false, ver, true, deleted);
        e_tomb(&tx->batch, &tx->nbatch, &r->u1, &r->u2);
        e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, "delete_post", r->hash, tx->result, tx->result_len, req_at);
        if (cell_k > 1)
        {
            uint32 pn = 0;
            Buf *p = new_payload();

            e_tomb(p, &pn, &r->u1, &r->u2);
            batch_end(p, pn);
            for (int g = 1; g <= cell_k; g++)
                if (g != cell_group)
                    add_ob(tx, g, "s_tombstone", p, true);
        }
    }
}

static void
op_delcomment(WTx *tx)
{
    const ReqFrame *r = tx->r;
    Args a = {0};

    /* args: author, post, comment (u3), top (u4); the function takes (root = top, comment). */
    a_uuid(&a, &r->user); a_uuid(&a, &r->key); a_bytea(&a, r->hash, 32); a_uuid(&a, &r->u4); a_uuid(&a, &r->u3);
    run(S_DELCOMMENT, &a, SPI_OK_SELECT);
    open_stored_columns(tx);
    if (tx->stored)
        return;
    {
        int64 ver = c_i64(4);
        pg_uuid_t pa, post, parent;
        bool has_parent = !c_isnull(7);
        int depth;
        int64 created, req_at;

        c_uuid(5, &pa); c_uuid(6, &post); c_uuid(7, &parent);
        depth = c_i16(8); created = c_ms(9); req_at = c_ms(10);
        e_comment(&tx->batch, &tx->nbatch, &r->u4, &r->u3, &pa, &post, &r->user, has_parent, &parent, (uint8) depth,
                  "", 0, false, ver, created);
        e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, "delete_comment", r->hash, tx->result, tx->result_len, req_at);
    }
}

/* ---- the hot changes in C (IMPLEMENTATION-SPEC-OPT.md A5): direct heap and index access, no SPI, no planner ------- */
/*
 * Each function does what the PL/pgSQL function of the same name in sql/functions.sql does, statement by statement and
 * in the same order, with the same checks, the same rows (same timestamps, versions, result JSON) and the same coded
 * failures; the effects and outbox rows are built exactly as the op_* functions above build them from the columns the
 * SQL function returns. Differences: no FOR SHARE lock on the actor's users row; the unique-violation race of two
 * concurrent first inserts of one key is an error (the request is retried by the client), not an upsert.
 */

static bool
uuid_eq_(const pg_uuid_t *a, const pg_uuid_t *b)
{
    return memcmp(a->data, b->data, UUID_LEN) == 0;
}

static bool
op_is_c(uint8 op)
{
    return op == OP_LIKE || op == OP_UNLIKE || op == OP_FOLLOW || op == OP_UNFOLLOW || op == OP_CREATE_POST ||
        op == OP_COMMENT || op == OP_REPLY;
}

static void
coded(const char *what)
{
    ereport(ERROR, (errcode(ERRCODE_RAISE_EXCEPTION), errmsg("%s", what)));
}

static Datum
t_datum(const char *s, uint32 n)
{
    return PointerGetDatum(cstring_to_text_with_len(s, (int) n));
}

static Datum
t_lit(const char *s)
{
    return t_datum(s, (uint32) strlen(s));
}

static Datum
bytea_datum(const char *p, uint32 n)
{
    bytea *b = (bytea *) palloc(VARHDRSZ + n);

    SET_VARSIZE(b, VARHDRSZ + n);
    memcpy(VARDATA(b), p, n);
    return PointerGetDatum(b);
}

static Datum
jsonb_datum(const char *json)
{
    return DirectFunctionCall1(jsonb_in, CStringGetDatum(json));
}

/* text column equals a literal */
static bool
text_is(TupleTableSlot *s, int attno, const char *lit)
{
    bool isnull;
    Datum d = slot_getattr(s, attno, &isnull);
    size_t n = strlen(lit);

    if (isnull)
        return false;
    return VARSIZE_ANY_EXHDR(DatumGetTextPP(d)) == n && memcmp(VARDATA_ANY(DatumGetTextPP(d)), lit, n) == 0;
}

static char *
text_col(TupleTableSlot *s, int attno, uint32 *n)
{
    bool isnull;
    Datum d = slot_getattr(s, attno, &isnull);
    char *r;

    if (isnull)
    {
        if (n)
            *n = 0;
        return pstrdup("");
    }
    r = TextDatumGetCString(d);
    if (n)
        *n = (uint32) strlen(r);
    return r;
}

/* The stored request of (actor, key), if there is one: the SQL functions return it (stored = true) after checking the
 * arguments' hash. Returns true when the request is a replay (tx->stored etc. are set). */
static bool
cop_stored(WTx *tx)
{
    const ReqFrame *r = tx->r;
    const pg_uuid_t *k[2] = {&r->user, &r->key};
    TupleTableSlot *rs = hz_get(HT_REQUESTS, 2, k);
    bool isnull;
    Datum h;

    if (rs == NULL)
        return false;
    h = slot_getattr(rs, REQ_HASH, &isnull);
    if (!isnull)
    {
        bytea *b = DatumGetByteaPP(h);

        if (VARSIZE_ANY_EXHDR(b) != 32 || memcmp(VARDATA_ANY(b), r->hash, 32) != 0)
            coded("INVALID");
    }
    tx->stored = true;
    tx->outcome_txt = text_col(rs, REQ_OUTCOME, NULL);
    {
        Datum jd = slot_getattr(rs, REQ_RESULT, &isnull);

        tx->result = isnull ? pstrdup("{}") : JsonbToCString(NULL, &DatumGetJsonbP(jd)->root, VARSIZE_ANY(DatumGetPointer(jd)));
        tx->result_len = (uint32) strlen(tx->result);
    }
    return true;
}

/* the common start of a hot change: the request's lock, a snapshot that sees what the lock holders committed, the
 * replay check, and (when asked) the actor's users row must be ACTIVE */
static bool
cop_begin(WTx *tx, bool actor_in_users)
{
    const ReqFrame *r = tx->r;

    hz_lock_request(&r->user, &r->key);
    hz_refresh_snapshot();
    if (cop_stored(tx))
        return true;
    if (actor_in_users)
    {
        const pg_uuid_t *k[1] = {&r->user};
        TupleTableSlot *us = hz_get(HT_USERS, 1, k);

        if (us == NULL || !text_is(us, USERS_STATE, "ACTIVE"))
            coded("NOT_FOUND");
    }
    return false;
}

/* record the outcome of the request (the last statement of every SQL function) */
static void
cop_record(WTx *tx, const char *action, const char *result_json)
{
    const ReqFrame *r = tx->r;
    Datum v[7];
    bool n[7] = {false, false, false, false, false, false, false};

    v[REQ_ACTOR - 1] = UUIDPGetDatum(&r->user);
    v[REQ_KEY - 1] = UUIDPGetDatum(&r->key);
    v[REQ_ACTION - 1] = t_lit(action);
    v[REQ_HASH - 1] = bytea_datum(r->hash, 32);
    v[REQ_OUTCOME - 1] = t_lit("ok");
    v[REQ_RESULT - 1] = jsonb_datum(result_json);
    v[REQ_CREATED - 1] = TimestampTzGetDatum(hz_now_ms());
    hz_insert(HT_REQUESTS, v, n);
    tx->result = pstrdup(result_json);
    tx->result_len = (uint32) strlen(result_json);
}

static int64
now_ms_tx(void)
{
    return ts_to_ms(hz_now_ms());
}

/* ---- follow / unfollow (w_follow) ---- */
static void
cop_follow(WTx *tx)
{
    const ReqFrame *r = tx->r;
    bool want = (r->op == OP_FOLLOW);
    const pg_uuid_t *k2[2] = {&r->user, &r->u1};
    TupleTableSlot *fs;
    TimestampTz now;
    bool active = false, have_upd = false;
    int64 ver = 0, upd = 0;

    if (cop_begin(tx, true))
        return;
    if (uuid_eq_(&r->user, &r->u1))
        coded("INVALID");
    now = hz_now_ms();
    if (want)
    {
        const pg_uuid_t *kp[1] = {&r->u1};
        TupleTableSlot *ps = hz_get(HT_S_PROFILES, 1, kp);

        if (ps == NULL || !hz_bool(ps, SPROF_ACTIVE))
            coded("NOT_FOUND");
        if (hz_count_follows(&r->user, 5000) >= 5000)
            coded("INVALID");
    }
    fs = hz_get(HT_FOLLOWS, 2, k2);
    if (want)
    {
        if (fs == NULL)
        {
            Datum v[5];
            bool n[5] = {false, false, false, false, false};

            v[FOLLOWS_FOLLOWER - 1] = UUIDPGetDatum(&r->user);
            v[FOLLOWS_FOLLOWEE - 1] = UUIDPGetDatum(&r->u1);
            v[FOLLOWS_ACTIVE - 1] = BoolGetDatum(true);
            v[FOLLOWS_VERSION - 1] = Int64GetDatum(1);
            v[FOLLOWS_UPDATED - 1] = TimestampTzGetDatum(now);
            hz_insert(HT_FOLLOWS, v, n);
            active = true; ver = 1; upd = ts_to_ms(now); have_upd = true;
        }
        else if (!hz_bool(fs, FOLLOWS_ACTIVE))
        {
            static const int cols[3] = {FOLLOWS_ACTIVE, FOLLOWS_VERSION, FOLLOWS_UPDATED};
            Datum v[3];
            bool n[3] = {false, false, false};
            int64 old = hz_i64(fs, FOLLOWS_VERSION);

            v[0] = BoolGetDatum(true);
            v[1] = Int64GetDatum(old + 1);
            v[2] = TimestampTzGetDatum(now);
            hz_update(HT_FOLLOWS, fs, 3, cols, v, n);
            active = true; ver = old + 1; upd = ts_to_ms(now); have_upd = true;
        }
        else
        {
            bool nl;
            int64 u = hz_ts(fs, FOLLOWS_UPDATED, &nl);

            active = true; ver = hz_i64(fs, FOLLOWS_VERSION); have_upd = !nl; upd = nl ? 0 : ts_to_ms(u);
        }
    }
    else
    {
        if (fs != NULL && hz_bool(fs, FOLLOWS_ACTIVE))
        {
            static const int cols[3] = {FOLLOWS_ACTIVE, FOLLOWS_VERSION, FOLLOWS_UPDATED};
            Datum v[3];
            bool n[3] = {false, false, false};
            int64 old = hz_i64(fs, FOLLOWS_VERSION);

            v[0] = BoolGetDatum(false);
            v[1] = Int64GetDatum(old + 1);
            v[2] = TimestampTzGetDatum(now);
            hz_update(HT_FOLLOWS, fs, 3, cols, v, n);
            active = false; ver = old + 1; upd = ts_to_ms(now); have_upd = true;
        }
        else if (fs != NULL)
        {
            bool nl;
            int64 u = hz_ts(fs, FOLLOWS_UPDATED, &nl);

            active = hz_bool(fs, FOLLOWS_ACTIVE); ver = hz_i64(fs, FOLLOWS_VERSION); have_upd = !nl; upd = nl ? 0 : ts_to_ms(u);
        }
        /* else: no row, active false, version 0 */
    }
    (void) have_upd;
    cop_record(tx, rq_action_name(r->op), "{}");
    if (ver > 0)
        e_follow(&tx->batch, &tx->nbatch, &r->user, &r->u1, active, ver, upd);
    e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, rq_action_name(r->op), r->hash, tx->result, tx->result_len, now_ms_tx());
}

/* ---- create_post (w_post) ---- */
static void
cop_post(WTx *tx)
{
    const ReqFrame *r = tx->r;
    pg_uuid_t pid;
    int64 ts_ms;
    char rfc[25], idt[37], res[128];
    Datum v[8];
    bool n[8] = {false, false, false, false, false, false, false, true};

    uuid_v7_new(&pid);
    if (cop_begin(tx, true))
        return;
    ts_ms = uuid_v7_ms(&pid);
    v[POSTS_AUTHOR - 1] = UUIDPGetDatum(&r->user);
    v[POSTS_ID - 1] = UUIDPGetDatum(&pid);
    v[POSTS_TS - 1] = TimestampTzGetDatum(ms_to_ts(ts_ms));
    v[POSTS_BODY - 1] = t_datum(r->s1, r->s1n);
    if (r->has_media)
        v[POSTS_MEDIA - 1] = t_datum(r->s2, r->s2n);
    else
    {
        v[POSTS_MEDIA - 1] = (Datum) 0;
        n[POSTS_MEDIA - 1] = true;
    }
    v[POSTS_STATE - 1] = t_lit("LIVE");
    v[POSTS_VERSION - 1] = Int64GetDatum(1);
    v[POSTS_DELETED - 1] = (Datum) 0;
    /* posts.media_key is nullable only through has_media; deleted_at is always NULL here */
    n[POSTS_MEDIA - 1] = !r->has_media;
    n[POSTS_DELETED - 1] = true;
    hz_insert(HT_POSTS, v, n);
    uuid_to_text(&pid, idt);
    rfc3339_ms(ts_ms, rfc);
    snprintf(res, sizeof(res), "{\"post_id\": \"%s\", \"created_at\": \"%s\"}", idt, rfc);
    cop_record(tx, "create_post", res);
    e_post(&tx->batch, &tx->nbatch, &r->user, &pid, ts_ms, r->s1, r->s1n, r->has_media, r->s2, r->s2n, true, 1, false, 0);
    e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, "create_post", r->hash, tx->result, tx->result_len, now_ms_tx());
}

/* ---- comment / reply (w_comment) ---- */
static void
cop_comment(WTx *tx)
{
    const ReqFrame *r = tx->r;
    bool reply = (r->op == OP_REPLY);
    pg_uuid_t cid, root;
    int depth = 0;
    const pg_uuid_t *kp[1] = {&r->user};
    const pg_uuid_t *kpost[2] = {&r->u1, &r->u2};
    TupleTableSlot *ps;
    int64 created;
    char idt[37], res[96];
    Datum v[11];
    bool n[11] = {false, false, false, false, false, false, false, false, false, false, false};

    uuid_v7_new(&cid);
    if (cop_begin(tx, false))
        return;
    ps = hz_get(HT_S_PROFILES, 1, kp);
    if (ps == NULL || !hz_bool(ps, SPROF_ACTIVE))
        coded("NOT_FOUND");
    ps = hz_get(HT_POSTS, 2, kpost);
    if (ps == NULL || !text_is(ps, POSTS_STATE, "LIVE"))
        coded("NOT_FOUND");
    if (!reply)
        root = cid;
    else
    {
        const pg_uuid_t *kc[2] = {&r->u4, &r->u3};
        TupleTableSlot *cs = hz_get(HT_COMMENTS, 2, kc);

        if (cs == NULL || memcmp(hz_uuid(cs, COMMENTS_PAUTHOR), &r->u1, 16) != 0 || memcmp(hz_uuid(cs, COMMENTS_POST), &r->u2, 16) != 0)
            coded("NOT_FOUND");
        if (!text_is(cs, COMMENTS_STATE, "LIVE") || hz_i16(cs, COMMENTS_DEPTH) >= 63)
            coded("INVALID");
        root = r->u4;
        depth = hz_i16(cs, COMMENTS_DEPTH) + 1;
    }
    created = now_ms_tx();
    v[COMMENTS_ROOT - 1] = UUIDPGetDatum(&root);
    v[COMMENTS_ID - 1] = UUIDPGetDatum(&cid);
    v[COMMENTS_PAUTHOR - 1] = UUIDPGetDatum(&r->u1);
    v[COMMENTS_POST - 1] = UUIDPGetDatum(&r->u2);
    v[COMMENTS_AUTHOR - 1] = UUIDPGetDatum(&r->user);
    if (reply)
        v[COMMENTS_PARENT - 1] = UUIDPGetDatum(&r->u3);
    else
    {
        v[COMMENTS_PARENT - 1] = (Datum) 0;
        n[COMMENTS_PARENT - 1] = true;
    }
    v[COMMENTS_DEPTH - 1] = Int16GetDatum((int16) depth);
    v[COMMENTS_BODY - 1] = t_datum(r->s1, r->s1n);
    v[COMMENTS_STATE - 1] = t_lit("LIVE");
    v[COMMENTS_VERSION - 1] = Int64GetDatum(1);
    v[COMMENTS_CREATED - 1] = TimestampTzGetDatum(hz_now_ms());
    hz_insert(HT_COMMENTS, v, n);
    uuid_to_text(&cid, idt);
    snprintf(res, sizeof(res), "{\"comment_id\": \"%s\"}", idt);
    cop_record(tx, rq_action_name(r->op), res);
    e_comment(&tx->batch, &tx->nbatch, &root, &cid, &r->u1, &r->u2, &r->user, reply, reply ? &r->u3 : &ZERO_UUID, (uint8) depth,
              r->s1, r->s1n, true, 1, created);
    e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, rq_action_name(r->op), r->hash, tx->result, tx->result_len, created);
}

/* The mark of (post, liker) moves to (active, edge_version) if that is newer, and the post's count by the flip of the
 * mark (absent = inactive), its version by one: the single place where marks and counts change (a like of a post of
 * this group, and the application of a delivered like_mark). Returns true if the mark changed. The post's lock is held
 * by the caller. */
static bool
cop_mark(const pg_uuid_t *pauthor, const pg_uuid_t *post, const pg_uuid_t *liker, bool active, int64 ver, int32 *cnt_out,
         int64 *cver_out)
{
    const pg_uuid_t *km[3] = {pauthor, post, liker};
    const pg_uuid_t *kc[1] = {post};
    TupleTableSlot *ms = hz_get(HT_LIKE_MARKS, 3, km);
    bool old_active = false;
    int flip;
    TupleTableSlot *cs;

    if (ms == NULL)
    {
        Datum v[5];
        bool n[5] = {false, false, false, false, false};

        v[MARKS_AUTHOR - 1] = UUIDPGetDatum(pauthor);
        v[MARKS_POST - 1] = UUIDPGetDatum(post);
        v[MARKS_LIKER - 1] = UUIDPGetDatum(liker);
        v[MARKS_ACTIVE - 1] = BoolGetDatum(active);
        v[MARKS_VERSION - 1] = Int64GetDatum(ver);
        hz_insert(HT_LIKE_MARKS, v, n);
    }
    else
    {
        static const int cols[2] = {MARKS_ACTIVE, MARKS_VERSION};
        Datum v[2];
        bool n[2] = {false, false};

        if (hz_i64(ms, MARKS_VERSION) >= ver)
            return false;
        old_active = hz_bool(ms, MARKS_ACTIVE);
        v[0] = BoolGetDatum(active);
        v[1] = Int64GetDatum(ver);
        hz_update(HT_LIKE_MARKS, ms, 2, cols, v, n);
    }
    flip = (int) active - (int) old_active;
    cs = hz_get(HT_POST_COUNTS, 1, kc);
    if (cs != NULL)
    {
        static const int cols[2] = {COUNTS_COUNT, COUNTS_VERSION};
        Datum v[2];
        bool n[2] = {false, false};
        int32 c = hz_i32(cs, COUNTS_COUNT) + flip;
        int64 cv = hz_i64(cs, COUNTS_VERSION) + 1;

        if (c < 0)
            c = 0;
        v[0] = Int32GetDatum(c);
        v[1] = Int64GetDatum(cv);
        hz_update(HT_POST_COUNTS, cs, 2, cols, v, n);
        *cnt_out = c;
        *cver_out = cv;
    }
    else
    {
        Datum v[4];
        bool n[4] = {false, false, false, false};
        int32 c = flip > 0 ? flip : 0;

        v[COUNTS_POST - 1] = UUIDPGetDatum(post);
        v[COUNTS_AUTHOR - 1] = UUIDPGetDatum(pauthor);
        v[COUNTS_COUNT - 1] = Int32GetDatum(c);
        v[COUNTS_VERSION - 1] = Int64GetDatum(1);
        hz_insert(HT_POST_COUNTS, v, n);
        *cnt_out = c;
        *cver_out = 1;
    }
    return true;
}

/* ---- like / unlike (w_like) ---- */
static void
cop_like(WTx *tx)
{
    const ReqFrame *r = tx->r;
    bool want = (r->op == OP_LIKE);
    int pg = shard_of_uuid(&r->u1) + 1;
    bool local = (pg == cell_group);
    const pg_uuid_t *kl[3] = {&r->user, &r->u1, &r->u2};
    TupleTableSlot *ls;
    TimestampTz now;
    bool active = false, changed = false, has_cnt = false;
    int64 ver = 0, upd = 0, cver = 0;
    int32 cnt = 0;

    if (cop_begin(tx, true))
        return;
    now = hz_now_ms();
    if (want)
    {
        if (local)
        {
            const pg_uuid_t *kp[2] = {&r->u1, &r->u2};
            TupleTableSlot *ps = hz_get(HT_POSTS, 2, kp);

            if (ps == NULL || !text_is(ps, POSTS_STATE, "LIVE"))
                coded("NOT_FOUND");
        }
        else
        {
            const pg_uuid_t *kt[2] = {&r->u1, &r->u2};

            if (hz_get(HT_S_TOMBSTONES, 2, kt) != NULL)
                coded("NOT_FOUND");
        }
    }
    ls = hz_get(HT_LIKES, 3, kl);
    if (want)
    {
        if (ls == NULL)
        {
            Datum v[6];
            bool n[6] = {false, false, false, false, false, false};

            v[LIKES_USER - 1] = UUIDPGetDatum(&r->user);
            v[LIKES_AUTHOR - 1] = UUIDPGetDatum(&r->u1);
            v[LIKES_POST - 1] = UUIDPGetDatum(&r->u2);
            v[LIKES_ACTIVE - 1] = BoolGetDatum(true);
            v[LIKES_VERSION - 1] = Int64GetDatum(1);
            v[LIKES_UPDATED - 1] = TimestampTzGetDatum(now);
            hz_insert(HT_LIKES, v, n);
            active = true; ver = 1; upd = ts_to_ms(now); changed = true;
        }
        else if (!hz_bool(ls, LIKES_ACTIVE))
        {
            static const int cols[3] = {LIKES_ACTIVE, LIKES_VERSION, LIKES_UPDATED};
            Datum v[3];
            bool n[3] = {false, false, false};
            int64 old = hz_i64(ls, LIKES_VERSION);

            v[0] = BoolGetDatum(true);
            v[1] = Int64GetDatum(old + 1);
            v[2] = TimestampTzGetDatum(now);
            hz_update(HT_LIKES, ls, 3, cols, v, n);
            active = true; ver = old + 1; upd = ts_to_ms(now); changed = true;
        }
        else
        {
            bool nl;
            int64 u = hz_ts(ls, LIKES_UPDATED, &nl);

            active = true; ver = hz_i64(ls, LIKES_VERSION); upd = nl ? 0 : ts_to_ms(u);
        }
    }
    else
    {
        if (ls != NULL && hz_bool(ls, LIKES_ACTIVE))
        {
            static const int cols[3] = {LIKES_ACTIVE, LIKES_VERSION, LIKES_UPDATED};
            Datum v[3];
            bool n[3] = {false, false, false};
            int64 old = hz_i64(ls, LIKES_VERSION);

            v[0] = BoolGetDatum(false);
            v[1] = Int64GetDatum(old + 1);
            v[2] = TimestampTzGetDatum(now);
            hz_update(HT_LIKES, ls, 3, cols, v, n);
            active = false; ver = old + 1; upd = ts_to_ms(now); changed = true;
        }
        else if (ls != NULL)
        {
            bool nl;
            int64 u = hz_ts(ls, LIKES_UPDATED, &nl);

            active = hz_bool(ls, LIKES_ACTIVE); ver = hz_i64(ls, LIKES_VERSION); upd = nl ? 0 : ts_to_ms(u);
        }
    }
    if (changed && local)
    {
        /* the mark and the post's count change under the post's lock, so that two concurrent likes of one post never
         * meet in a concurrent update */
        hz_lock_post(&r->u2);
        hz_refresh_snapshot();
        has_cnt = cop_mark(&r->u1, &r->u2, &r->user, active, ver, &cnt, &cver);
    }
    cop_record(tx, want ? "like" : "unlike", "{}");
    if (ver > 0)
    {
        e_like(&tx->batch, &tx->nbatch, &r->user, &r->u1, &r->u2, active, ver, upd);
        if (local)
        {
            e_mark(&tx->batch, &tx->nbatch, &r->u1, &r->u2, &r->user, active, ver);
            if (has_cnt)
                e_count(&tx->batch, &tx->nbatch, &r->u1, &r->u2, (uint32) cnt, (uint64) cver);
        }
        else
        {
            uint32 pn = 0;
            Buf *p = new_payload();

            e_mark(p, &pn, &r->u1, &r->u2, &r->user, active, ver);
            batch_end(p, pn);
            add_ob(tx, pg, "like_mark", p, true);     /* own actions are visible at the post's group at once */
        }
    }
    e_request(&tx->batch, &tx->nbatch, &r->user, &r->key, rq_action_name(r->op), r->hash, tx->result, tx->result_len, now_ms_tx());
}

/* an outbox row inserted by the C path (the SQL path uses S_OB_INSERT) */
static uint64
c_outbox_insert(const ObRow *o)
{
    Datum v[5];
    bool n[5] = {false, false, false, false, false};
    int64 seq = hz_outbox_nextval();

    v[OUTBOX_SEQ - 1] = Int64GetDatum(seq);
    v[OUTBOX_TARGET - 1] = Int32GetDatum(o->target);
    v[OUTBOX_KIND - 1] = t_lit(o->kind);
    v[OUTBOX_PAYLOAD - 1] = bytea_datum(o->payload->data, o->payload->len);
    v[OUTBOX_CREATED - 1] = TimestampTzGetDatum(GetCurrentTransactionStartTimestamp());
    hz_insert(HT_OUTBOX, v, n);
    return (uint64) seq;
}

/* ---- waiting --------------------------------------------------------------------------------------- */

/* Wait for `n` outbox acknowledgements (ack_find(seq)->done) until the absolute CLOCK_MONOTONIC `deadline`. */
static bool
wait_acks(const uint64 *seqs, int n, int64 deadline)
{
    for (;;)
    {
        bool all = true;
        int64 rem;

        for (int i = 0; i < n; i++)
        {
            OutboxAck *ak = ack_find(seqs[i]);

            if (ak == NULL || !ak->done)
            {
                all = false;
                break;
            }
        }
        if (all)
            return true;
        rem = deadline - mono_ms();
        if (rem <= 0)
            return false;
        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, Min(rem, 5), PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
    }
}

static void
arm_timeout(int64 ms)
{
    if (ms < 5)
        ms = 5;
    if (ms > 60000)
        ms = 60000;
    enable_timeout_after(STATEMENT_TIMEOUT, (int) ms);
}

/* Clear every trace of the statement timer (after commit or abort). Returns whether it had fired. */
static bool
disarm_timeout(void)
{
    bool fired;

    disable_timeout(STATEMENT_TIMEOUT, true);
    fired = get_timeout_indicator(STATEMENT_TIMEOUT, true);
    QueryCancelPending = false;
    return fired;
}

/*
 * A replay (stored = true) of a change that needs acknowledgements: the first attempt may have timed out while
 * its side effects were still travelling. Wait until every row that is in the outbox now has been delivered and
 * acknowledged. The seqs are registered in the acknowledgement table
 * first, then the table is read again: a row that has disappeared in the meantime was delivered (the agent
 * deletes the row before it sets the acknowledgement), so its acknowledgement is recorded here.
 */
static bool
settle_outbox(int64 deadline, uint64 *seq_lo, uint64 *seq_hi)
{
    uint64 seqs[64];
    int groups[64];
    volatile int n = 0;
    volatile bool ok = true;

    *seq_lo = *seq_hi = 0;

    PG_TRY();
    {
        Args a = {0};

        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        SPI_connect();
        MemoryContextSwitchTo(req_ctx);
        PushActiveSnapshot(GetTransactionSnapshot());
        run(S_OB_PENDING, &a, SPI_OK_SELECT);
        for (uint64 i = 0; i < SPI_processed && n < 64; i++)
        {
            bool nl;

            seqs[n] = (uint64) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &nl));
            groups[n] = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2, &nl));
            n++;
        }
        for (int i = 0; i < n; i++)
            if (ack_register(seqs[i], 1u << (groups[i] - 1), MyProcPid) == NULL)
                elog(ERROR, "cell writer: acknowledgement table full");
        SPI_finish();
        PopActiveSnapshot();
        CommitTransactionCommand();
        MemoryContextSwitchTo(req_ctx);

        if (n > 0)
        {
            Datum *el = palloc(sizeof(Datum) * n);
            Args b = {0};
            bool present[64] = {false};

            for (int i = 0; i < n; i++)
                el[i] = Int64GetDatum((int64) seqs[i]);
            SetCurrentStatementStartTimestamp();
            StartTransactionCommand();
            SPI_connect();
            MemoryContextSwitchTo(req_ctx);
            PushActiveSnapshot(GetTransactionSnapshot());
            b.v[0] = PointerGetDatum(construct_array_builtin(el, n, INT8OID));
            b.n[0] = ' ';
            b.cnt = 1;
            run(S_OB_PRESENT, &b, SPI_OK_SELECT);
            for (uint64 i = 0; i < SPI_processed; i++)
            {
                bool nl;
                uint64 sq = (uint64) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &nl));

                for (int k = 0; k < n; k++)
                    if (seqs[k] == sq)
                        present[k] = true;
            }
            SPI_finish();
            PopActiveSnapshot();
            CommitTransactionCommand();
            MemoryContextSwitchTo(req_ctx);
            for (int k = 0; k < n; k++)
                if (!present[k])
                    ack_group(seqs[k], groups[k]);
        }
    }
    PG_CATCH();
    {
        ErrorData *edata;

        MemoryContextSwitchTo(req_ctx);
        edata = CopyErrorData();
        FlushErrorState();
        HOLD_INTERRUPTS();
        AbortCurrentTransaction();
        RESUME_INTERRUPTS();
        MemoryContextSwitchTo(req_ctx);
        ereport(LOG, (errmsg("cell writer: settling the outbox failed: %s", edata->message ? edata->message : "?")));
        ok = false;
    }
    PG_END_TRY();
    if (!ok)
        return false;
    {
        int nn = n;

        *seq_lo = *seq_hi = 0;
        for (int i = 0; i < nn; i++)
        {
            if (*seq_lo == 0 || seqs[i] < *seq_lo)
                *seq_lo = seqs[i];
            if (seqs[i] > *seq_hi)
                *seq_hi = seqs[i];
        }
        return nn == 0 || wait_acks(seqs, nn, deadline);
    }
}

/* ---- answer ---------------------------------------------------------------------------------------- */

typedef struct Ans {
    uint8 outcome;
    bool has_cred;
    char cred[16];
    char *body;
    uint32 body_len;
    uint64 seq_first, seq_last;     /* outbox acknowledgement range the change waits for (0 = none): for timed_out */
} Ans;

static int
outcome_from_name(const char *s)
{
    for (int i = 0; i < 8; i++)
        if (strcmp(cell_outcome_names[i], s) == 0)
            return i;
    return OC_UNAVAILABLE;
}

static void
ans_ok(Ans *ans, const char *result, uint32 rn)
{
    Buf b;
    static const char pre[] = "{\"outcome\":\"ok\",\"result\":";

    buf_init(&b, rn + 40);
    buf_put(&b, pre, sizeof(pre) - 1);
    buf_put(&b, result, rn);
    buf_u8(&b, '}');
    ans->outcome = OC_OK;
    ans->body = b.data;
    ans->body_len = b.len;
}

/* The user id inside {"user_id": "..."} (a register result), for credentials on replays. */
static bool
user_id_of_result(const char *res, pg_uuid_t *out)
{
    const char *p = strstr(res, "\"user_id\"");
    char t[37];

    if (!p)
        return false;
    p = strchr(p + 9, '"');
    if (!p || strlen(p + 1) < 36)
        return false;
    memcpy(t, p + 1, 36);
    t[36] = 0;
    return uuid_from_text(t, out);
}

/* ---- the client change ------------------------------------------------------------------------------ */

static void
post_answer(WriterSlot *slot, Ans *ans)
{
    uint32 n = ans->body_len;

    if (n > CELL_SLOT_ANSWER_BYTES)
    {
        /* cannot happen (results are tiny); fail safe */
        ans->outcome = OC_UNAVAILABLE;
        n = 0;
    }
    if (n > 0 && ans->outcome == OC_OK)
        memcpy(slot->answer, ans->body, n);
    else
        n = 0;
    SpinLockAcquire(&slot->mutex);
    slot->outcome = ans->outcome;
    slot->has_credential = ans->has_cred ? 1 : 0;
    if (ans->has_cred)
        memcpy(slot->credential, ans->cred, 16);
    slot->answer_len = n;
    slot->outbox_seq_first = ans->seq_first;
    slot->outbox_seq_last = ans->seq_last;
    slot->state = SLOT_DONE;
    SpinLockRelease(&slot->mutex);
    if (slot->submitter_latch)
        SetLatch(slot->submitter_latch);
}

/* The coded errors of the w_* functions. Returns -1 for anything else. */
static int
coded_outcome(const ErrorData *e)
{
    if (e->sqlerrcode == ERRCODE_RAISE_EXCEPTION && e->message)
    {
        if (strcmp(e->message, "INVALID") == 0)
            return OC_INVALID;
        if (strcmp(e->message, "NOT_FOUND") == 0)
            return OC_NOT_FOUND;
        if (strcmp(e->message, "FORBIDDEN") == 0)
            return OC_FORBIDDEN;
    }
    return -1;
}

static void
push_effects(WTx *tx)
{
    /* apply queue: the whole batch, already committed (xid = 0); broadcast queue (the agent streams it to the other
     * groups' P): the posts (kind 4, forwarded as kind 13) and the counts (kind 12, with their versions) */
    Buf bc;
    uint32 bn = 0;
    static const uint8 kinds[] = {EF_POST, EF_COUNT};

    if (tx->nbatch == 0)
        return;
    queue_push(Q_APPLY, 0, tx->batch.data, tx->batch.len);
    buf_init(&bc, 256);
    batch_begin(&bc);
    copy_kinds(&bc, &bn, tx->batch.data, tx->batch.len, kinds, 2);
    batch_end(&bc, bn);
    if (bn > 0)
        queue_push(Q_BCAST, 0, bc.data, bc.len);
}

static void
process_change(WriterSlot *slot)
{
    ReqFrame rq;
    ReqFrame *r = &rq;
    Ans ans;
    WTx *tx;
    volatile bool committed = false;
    volatile int fail = -1;           /* outcome code decided in the error handler */
    int32 rem;
    int64 deadline;
    int64 budget;
    volatile bool commit_timeout = false;
    bool c_path;

    memset(&ans, 0, sizeof(ans));
    if (!rq_parse(slot->request, slot->request_len, r) || !OP_IS_CHANGE(r->op) || r->hash == NULL)
    {
        ans.outcome = OC_INVALID;
        post_answer(slot, &ans);
        return;
    }
    rem = (int32) (slot->deadline_ms - (uint32) mono_ms());
    if (rem > 10000 || rem < -10000)
        rem = 1000;
    deadline = mono_ms() + rem;
    budget = Min(rem - 50, 950);
    if (budget < 10)
        budget = 10;

    c_path = op_is_c(r->op);
    tx = (WTx *) palloc0(sizeof(WTx));
    tx->r = r;
    buf_init(&tx->batch, 512);
    batch_begin(&tx->batch);
    tx->ob = (ObRow *) palloc0(sizeof(ObRow) * (cell_k + 1));

    PG_TRY();
    {
        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        if (c_path)
            hz_begin();
        else
            SPI_connect();
        MemoryContextSwitchTo(req_ctx);
        PushActiveSnapshot(GetTransactionSnapshot());
        arm_timeout(budget);

        switch (r->op)
        {
            case OP_REGISTER: op_register(tx); break;
            case OP_CHANGE_DISPLAY_NAME: op_name(tx); break;
            case OP_DELETE_ACCOUNT: op_delacct(tx); break;
            case OP_FOLLOW: case OP_UNFOLLOW: cop_follow(tx); break;
            case OP_BLOCK: case OP_UNBLOCK: op_block(tx); break;
            case OP_CREATE_POST: cop_post(tx); break;
            case OP_DELETE_POST: op_delpost(tx); break;
            case OP_LIKE: case OP_UNLIKE: cop_like(tx); break;
            case OP_COMMENT: case OP_REPLY: cop_comment(tx); break;
            case OP_DELETE_COMMENT: op_delcomment(tx); break;
            default: elog(ERROR, "cell writer: bad op %d", r->op);
        }

        if (!tx->stored)
        {
            batch_end(&tx->batch, tx->nbatch);
            /* outbox rows (spec 6.2 step 5) */
            for (int i = 0; i < tx->nob; i++)
            {
                ObRow *o = &tx->ob[i];

                if (c_path)
                    o->seq = c_outbox_insert(o);
                else
                {
                    Args a = {0};

                    a_i32(&a, o->target);
                    a_text(&a, o->kind, strlen(o->kind));
                    a_bytea(&a, o->payload->data, o->payload->len);
                    run(S_OB_INSERT, &a, SPI_OK_INSERT_RETURNING);
                    if (SPI_processed != 1)
                        elog(ERROR, "cell writer: outbox insert returned %lu rows", (unsigned long) SPI_processed);
                    o->seq = (uint64) c_i64(1);
                }
                if (o->ack && ack_register(o->seq, 1u << (o->target - 1), MyProcPid) == NULL)
                    elog(ERROR, "cell writer: acknowledgement table full");
            }
            rmgr_insert(tx->batch.data, tx->batch.len);
        }
        else if (outcome_from_name(tx->outcome_txt) == OC_OK)
        {
            /*
             * A replay: the first attempt may have committed without its replication wait finishing. Make this a
             * real transaction that emits WAL (an empty batch), so that its commit record carries the standbys'
             * apply feedback and the commit itself waits for them (a bare SyncRepWaitForLSN would sit out the
             * standby's 1 s status interval).
             */
            batch_end(&tx->batch, 0);
            rmgr_insert(tx->batch.data, tx->batch.len);
        }
        if (c_path)
            hz_end();
        else
            SPI_finish();
        PopActiveSnapshot();
        (void) disarm_timeout();
        /* the commit waits for the synchronous standbys (remote_apply): bound it by the deadline */
        arm_timeout(deadline - mono_ms() - 20);
        CommitTransactionCommand();
        committed = true;
        MemoryContextSwitchTo(req_ctx);
        commit_timeout = disarm_timeout();
    }
    PG_CATCH();
    {
        ErrorData *edata;

        MemoryContextSwitchTo(req_ctx);
        edata = CopyErrorData();
        FlushErrorState();
        HOLD_INTERRUPTS();
        (void) disarm_timeout();
        AbortCurrentTransaction();
        RESUME_INTERRUPTS();
        MemoryContextSwitchTo(req_ctx);
        fail = coded_outcome(edata);
        if (fail < 0)
        {
            fail = OC_UNAVAILABLE;
            ereport(LOG, (errmsg("cell writer: op %d failed: %s", r->op, edata->message ? edata->message : "?")));
        }
    }
    PG_END_TRY();

    if (!committed)
    {
        ans.outcome = (uint8) (fail < 0 ? OC_UNAVAILABLE : fail);
        post_answer(slot, &ans);
        return;
    }

    /* committed: memory first (apply before acknowledgement), then the acknowledgement waits */
    if (tx->stored)
    {
        int oc = outcome_from_name(tx->outcome_txt);
        bool repl = true;

        /* The first attempt may have committed without finishing its replication wait or its outbox
         * acknowledgements (timed_out): a replay answers only once both hold. */
        if (oc == OC_OK)
        {
            if (rq_needs_acks(r->op) && cell_k > 1)
                repl = settle_outbox(deadline - 10, &ans.seq_first, &ans.seq_last);
            if (commit_timeout)
                repl = false;           /* the replay's own commit could not finish its replication wait */
        }
        if (!repl)
            ans.outcome = OC_TIMED_OUT;
        else if (oc == OC_OK)
        {
            ans_ok(&ans, tx->result, tx->result_len);
            if (r->op == OP_REGISTER)
            {
                pg_uuid_t uid;

                if (user_id_of_result(tx->result, &uid))
                {
                    ans.has_cred = true;
                    cred_make(&uid, ans.cred);
                }
            }
        }
        else
            ans.outcome = (uint8) oc;
        post_answer(slot, &ans);
        return;
    }

    push_effects(tx);
    {
        bool have_ob = tx->nob > 0;
        bool acks_ok = true;

        if (have_ob && cell_status->agent_latch)
            SetLatch(cell_status->agent_latch);
        {
            uint64 seqs[64];
            int ns = 0;

            for (int i = 0; i < tx->nob && ns < 64; i++)
                if (tx->ob[i].ack)
                {
                    seqs[ns++] = tx->ob[i].seq;
                    if (ans.seq_first == 0 || tx->ob[i].seq < ans.seq_first)
                        ans.seq_first = tx->ob[i].seq;
                    if (tx->ob[i].seq > ans.seq_last)
                        ans.seq_last = tx->ob[i].seq;
                }
            if (commit_timeout)
                acks_ok = false;
            else if (ns > 0)
                acks_ok = wait_acks(seqs, ns, deadline - 10);
        }
        if (!acks_ok)
            ans.outcome = OC_TIMED_OUT;
        else
        {
            ans_ok(&ans, tx->result, tx->result_len);
            if (r->op == OP_REGISTER && tx->register_ok)
            {
                ans.has_cred = true;
                cred_make(&tx->new_user, ans.cred);
            }
        }
    }
    post_answer(slot, &ans);
}


/* ---- the outbox delivery (kind 1) --------------------------------------------------------------------- */

static void
post_seq_answer(WriterSlot *slot, uint8 outcome, uint64 seq)
{
    SpinLockAcquire(&slot->mutex);
    slot->outcome = outcome;
    slot->has_credential = 0;
    memcpy(slot->answer, &seq, 8);
    slot->answer_len = 8;
    slot->state = SLOT_DONE;
    SpinLockRelease(&slot->mutex);
    if (slot->submitter_latch)
        SetLatch(slot->submitter_latch);
}

/* Apply one effect of an outbox payload (C: heap and index access, idempotent, version-ordered, exactly what the
 * w_apply_* functions of sql/functions.sql do); adds to tx what changed. The locks of the batch's posts are held. */
static bool
s_profile_upsert(const pg_uuid_t *id, const char *h, uint32 hn, const char *d, uint32 dn, bool active, uint64 ver)
{
    const pg_uuid_t *k[1] = {id};
    TupleTableSlot *ps = hz_get(HT_S_PROFILES, 1, k);

    if (ps == NULL)
    {
        Datum v[5];
        bool n[5] = {false, false, false, false, false};

        v[SPROF_ID - 1] = UUIDPGetDatum(id);
        v[SPROF_HANDLE - 1] = t_datum(h, hn);
        v[SPROF_NAME - 1] = t_datum(d, dn);
        v[SPROF_ACTIVE - 1] = BoolGetDatum(active);
        v[SPROF_VERSION - 1] = Int64GetDatum((int64) ver);
        hz_insert(HT_S_PROFILES, v, n);
        return true;
    }
    if ((uint64) hz_i64(ps, SPROF_VERSION) >= ver)
        return false;
    {
        static const int cols[4] = {SPROF_HANDLE, SPROF_NAME, SPROF_ACTIVE, SPROF_VERSION};
        Datum v[4];
        bool n[4] = {false, false, false, false};

        v[0] = t_datum(h, hn);
        v[1] = t_datum(d, dn);
        v[2] = BoolGetDatum(active);
        v[3] = Int64GetDatum((int64) ver);
        hz_update(HT_S_PROFILES, ps, 4, cols, v, n);
    }
    return true;
}

static void
apply_one(WTx *tx, uint8 kind, Rd *f)
{
    switch (kind)
    {
        case EF_PROFILE:
        {
            pg_uuid_t id;
            uint32 hn, dn;
            const char *h, *d;
            bool active;
            uint64 ver;

            rd_uuid(f, &id); h = rd_str(f, &hn); d = rd_str(f, &dn); active = rd_u8(f) != 0; ver = rd_u64(f);
            if (f->err)
                elog(ERROR, "cell writer: bad profile effect");
            if (s_profile_upsert(&id, h, hn, d, dn, active, ver))
                e_profile(&tx->batch, &tx->nbatch, &id, h, hn, d, dn, active, ver);
            break;
        }
        case EF_BLOCK:
        {
            pg_uuid_t lo, hi;
            bool lo_hi, hi_lo;
            uint64 ver;
            int64 upd;
            const pg_uuid_t *k[2];
            TupleTableSlot *bs;

            rd_uuid(f, &lo); rd_uuid(f, &hi); lo_hi = rd_u8(f) != 0; hi_lo = rd_u8(f) != 0; ver = rd_u64(f); upd = rd_i64(f);
            if (f->err)
                elog(ERROR, "cell writer: bad block effect");
            k[0] = &lo; k[1] = &hi;
            bs = hz_get(HT_S_BLOCKS, 2, k);
            if (bs == NULL)
            {
                Datum v[5];
                bool n[5] = {false, false, false, false, false};

                v[SBLK_LO - 1] = UUIDPGetDatum(&lo);
                v[SBLK_HI - 1] = UUIDPGetDatum(&hi);
                v[SBLK_LOHI - 1] = BoolGetDatum(lo_hi);
                v[SBLK_HILO - 1] = BoolGetDatum(hi_lo);
                v[SBLK_VERSION - 1] = Int64GetDatum((int64) ver);
                hz_insert(HT_S_BLOCKS, v, n);
            }
            else if ((uint64) hz_i64(bs, SBLK_VERSION) < ver)
            {
                static const int cols[3] = {SBLK_LOHI, SBLK_HILO, SBLK_VERSION};
                Datum v[3];
                bool n[3] = {false, false, false};

                v[0] = BoolGetDatum(lo_hi);
                v[1] = BoolGetDatum(hi_lo);
                v[2] = Int64GetDatum((int64) ver);
                hz_update(HT_S_BLOCKS, bs, 3, cols, v, n);
            }
            else
                break;
            e_block(&tx->batch, &tx->nbatch, &lo, &hi, lo_hi, hi_lo, ver, upd);
            break;
        }
        case EF_TOMBSTONE:
        {
            pg_uuid_t pa, po;
            const pg_uuid_t *k[2];

            rd_uuid(f, &pa); rd_uuid(f, &po);
            if (f->err)
                elog(ERROR, "cell writer: bad tombstone effect");
            k[0] = &pa; k[1] = &po;
            if (hz_get(HT_S_TOMBSTONES, 2, k) == NULL)
            {
                Datum v[2];
                bool n[2] = {false, false};

                v[TOMB_AUTHOR - 1] = UUIDPGetDatum(&pa);
                v[TOMB_POST - 1] = UUIDPGetDatum(&po);
                hz_insert(HT_S_TOMBSTONES, v, n);
                e_tomb(&tx->batch, &tx->nbatch, &pa, &po);
            }
            break;
        }
        case EF_LIKE_MARK:
        {
            pg_uuid_t pa, po, liker;
            bool active;
            uint64 ver;
            int32 cnt = 0;
            int64 cver = 0;

            rd_uuid(f, &pa); rd_uuid(f, &po); rd_uuid(f, &liker); active = rd_u8(f) != 0; ver = rd_u64(f);
            if (f->err)
                elog(ERROR, "cell writer: bad like_mark effect");
            if (cop_mark(&pa, &po, &liker, active, (int64) ver, &cnt, &cver))
            {
                e_mark(&tx->batch, &tx->nbatch, &pa, &po, &liker, active, ver);
                e_count(&tx->batch, &tx->nbatch, &pa, &po, cnt < 0 ? 0 : (uint32) cnt, (uint64) cver);
            }
            break;
        }
        case EF_USER:
        {
            pg_uuid_t id;
            uint32 hn, dn;
            const char *h, *d;
            bool active, has_del;
            uint64 ver;
            int64 created, del;
            const pg_uuid_t *k[1];
            bool user_created = false;

            rd_uuid(f, &id); h = rd_str(f, &hn); d = rd_str(f, &dn); active = rd_u8(f) != 0; ver = rd_u64(f);
            created = rd_i64(f); has_del = rd_u8(f) != 0; del = rd_i64(f);
            if (f->err)
                elog(ERROR, "cell writer: bad user effect");
            k[0] = &id;
            if (hz_get(HT_USERS, 1, k) == NULL)
            {
                Datum v[7];
                bool n[7] = {false, false, false, false, false, false, false};

                v[USERS_ID - 1] = UUIDPGetDatum(&id);
                v[USERS_HANDLE - 1] = t_datum(h, hn);
                v[USERS_NAME - 1] = t_datum(d, dn);
                v[USERS_STATE - 1] = t_lit(active ? "ACTIVE" : "DELETED");
                v[USERS_VERSION - 1] = Int64GetDatum((int64) ver);
                v[USERS_CREATED - 1] = TimestampTzGetDatum(ms_to_ts(created));
                if (has_del)
                    v[USERS_DELETED - 1] = TimestampTzGetDatum(ms_to_ts(del));
                else
                {
                    v[USERS_DELETED - 1] = (Datum) 0;
                    n[USERS_DELETED - 1] = true;
                }
                hz_insert(HT_USERS, v, n);
                user_created = true;
            }
            hz_cci();
            hz_refresh_snapshot();
            if (user_created)
                e_user(&tx->batch, &tx->nbatch, &id, h, hn, d, dn, active, ver, created, has_del, del);
            if (s_profile_upsert(&id, h, hn, d, dn, active, ver))
                e_profile(&tx->batch, &tx->nbatch, &id, h, hn, d, dn, active, ver);
            break;
        }
        default:
            elog(ERROR, "cell writer: unexpected effect kind %d in an outbox payload", kind);
    }
}

static int
cmp_u64_(const void *a, const void *b)
{
    uint64 x = *(const uint64 *) a, y = *(const uint64 *) b;

    return x < y ? -1 : x > y ? 1 : 0;
}

#define BATCH_MAX_KEYS (CELL_BATCH_ITEMS * 8)

/* The entities a delivery batch changes, as the 64-bit keys of their locks, sorted and unique: the post of a like mark
 * (its count), the user of a profile or user effect, the pair of a block. The locks are taken in this order before the
 * first change, so that two batches (from different source groups, in different slots) that touch the same entity
 * serialise and can never wait for each other, and never meet in a concurrent update or a duplicate insert. */
static int
batch_lock_keys(const char *p, uint32 n, uint64 *out, int max)
{
    Rd r;
    uint16 items;
    int cnt = 0;

    rd_init(&r, p, n);
    items = rd_u16(&r);
    for (uint16 i = 0; i < items && !r.err; i++)
    {
        uint32 kl, len;
        Rd b;
        uint32 ecount;

        (void) rd_str16(&r, &kl);
        len = rd_u32(&r);
        if (r.err || (uint32) (r.end - r.p) < len)
            break;
        rd_init(&b, r.p, len);
        r.p += len;
        ecount = rd_u32(&b);
        for (uint32 e = 0; e < ecount && !b.err; e++)
        {
            uint8 kind = rd_u8(&b);
            uint32 elen = rd_u32(&b);

            if (b.err || (uint32) (b.end - b.p) < elen)
                break;
            if (cnt < max)
            {
                if (kind == EF_LIKE_MARK && elen >= 32)
                    out[cnt++] = fnv1a64(b.p + 16, 16);     /* the post id follows the post author's */
                else if ((kind == EF_PROFILE || kind == EF_USER) && elen >= 16)
                    out[cnt++] = fnv1a64(b.p, 16);          /* the user id comes first */
                else if (kind == EF_BLOCK && elen >= 32)
                    out[cnt++] = fnv1a64(b.p, 32);          /* lo, hi */
            }
            b.p += elen;
        }
    }
    if (cnt > 1)
    {
        int u = 1;

        qsort(out, (size_t) cnt, sizeof(uint64), cmp_u64_);
        for (int i = 1; i < cnt; i++)
            if (out[i] != out[u - 1])
                out[u++] = out[i];
        cnt = u;
    }
    return cnt;
}

/*
 * An outbox delivery batch (kind 1): u16 n, n x (str16 kind, u32 len, EffectBatch). Every item is applied in ONE
 * transaction (idempotent and version-ordered, so a batch that is delivered again changes nothing), one effect record
 * is emitted, one commit. The answer is OC_OK for the whole batch, or nothing is acknowledged and the sender sends the
 * rows again.
 */
static void
process_outbox(WriterSlot *slot)
{
    const char *p = slot->request;
    uint32 n = slot->request_len;
    volatile uint64 seq = slot->outbox_seq_first;
    WTx *tx;
    volatile bool committed = false;
    volatile bool commit_timeout = false;
    volatile bool failed = false;

    if (n < 2)
    {
        post_seq_answer(slot, OC_INVALID, seq);
        return;
    }
    tx = (WTx *) palloc0(sizeof(WTx));
    buf_init(&tx->batch, 256);
    batch_begin(&tx->batch);

    PG_TRY();
    {
        Rd r;
        uint16 items;
        uint64 keys[BATCH_MAX_KEYS];
        int nk;

        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        hz_begin();
        MemoryContextSwitchTo(req_ctx);
        PushActiveSnapshot(GetTransactionSnapshot());
        arm_timeout(1500);

        nk = batch_lock_keys(p, n, keys, BATCH_MAX_KEYS);
        for (int i = 0; i < nk; i++)
            hz_lock_hash(keys[i]);
        hz_refresh_snapshot();

        rd_init(&r, p, n);
        items = rd_u16(&r);
        for (uint16 i = 0; i < items; i++)
        {
            uint32 kl, len, count;
            Rd b;

            (void) rd_str16(&r, &kl);
            len = rd_u32(&r);
            if (r.err || (uint32) (r.end - r.p) < len)
                elog(ERROR, "cell writer: truncated outbox payload");
            rd_init(&b, r.p, len);
            r.p += len;
            count = rd_u32(&b);
            if (b.err || count > 1000)
                elog(ERROR, "cell writer: bad outbox payload");
            for (uint32 e = 0; e < count; e++)
            {
                uint8 kind = rd_u8(&b);
                uint32 elen = rd_u32(&b);
                Rd f;

                if (b.err || (uint32) (b.end - b.p) < elen)
                    elog(ERROR, "cell writer: truncated outbox payload");
                rd_init(&f, b.p, elen);
                b.p += elen;
                apply_one(tx, kind, &f);
                hz_cci();               /* the next effect sees this one (the same row twice in a batch) */
                hz_refresh_snapshot();
            }
        }
        batch_end(&tx->batch, tx->nbatch);
        /* Even when nothing changed (a redelivery) the transaction emits WAL: its commit record carries the standbys'
         * apply feedback, so the commit waits for exactly what the earlier application may have left unconfirmed. */
        rmgr_insert(tx->batch.data, tx->batch.len);
        hz_end();
        PopActiveSnapshot();
        (void) disarm_timeout();
        arm_timeout(1800);
        CommitTransactionCommand();
        committed = true;
        MemoryContextSwitchTo(req_ctx);
        commit_timeout = disarm_timeout();
    }
    PG_CATCH();
    {
        ErrorData *edata;

        MemoryContextSwitchTo(req_ctx);
        edata = CopyErrorData();
        FlushErrorState();
        HOLD_INTERRUPTS();
        (void) disarm_timeout();
        AbortCurrentTransaction();
        RESUME_INTERRUPTS();
        MemoryContextSwitchTo(req_ctx);
        ereport(LOG, (errmsg("cell writer: outbox application failed: %s", edata->message ? edata->message : "?")));
        failed = true;
    }
    PG_END_TRY();

    if (failed || !committed)
    {
        post_seq_answer(slot, OC_UNAVAILABLE, seq);
        return;
    }
    push_effects(tx);
    if (commit_timeout)
    {
        post_seq_answer(slot, OC_TIMED_OUT, seq);
        return;
    }
    post_seq_answer(slot, OC_OK, seq);
}

/* ---- the worker -------------------------------------------------------------------------------------- */

/* background worker entry points must be visible to the postmaster (the extension builds with -fvisibility=hidden) */
extern PGDLLEXPORT void writer_worker_main(Datum arg);

void
writer_worker_main(Datum arg)
{
    int idx = DatumGetInt32(arg);
    WriterSlot *slot = &cell_slots[idx];

    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);

    req_ctx = AllocSetContextCreate(TopMemoryContext, "cell writer request", ALLOCSET_DEFAULT_SIZES);
    MemoryContextSwitchTo(req_ctx);

    SpinLockAcquire(&slot->mutex);
    slot->writer_latch = MyLatch;
    if (slot->state == SLOT_RUNNING)
    {
        /* the previous incarnation died with this request in hand: its outcome is unknown */
        slot->outcome = OC_TIMED_OUT;
        slot->has_credential = 0;
        slot->answer_len = 0;
        slot->state = SLOT_DONE;
        if (slot->submitter_latch)
            SetLatch(slot->submitter_latch);
    }
    SpinLockRelease(&slot->mutex);
    elog(LOG, "cell writer %d started", idx);

    for (;;)
    {
        bool got = false;

        SpinLockAcquire(&slot->mutex);
        if (slot->state == SLOT_SUBMITTED)
        {
            slot->state = SLOT_RUNNING;
            got = true;
        }
        SpinLockRelease(&slot->mutex);

        if (got)
        {
            if (slot->kind == 1)
            {
                /* outbox applications may use only the slots from CELL_CLIENT_SLOTS up, so that redeliveries after a
                 * failover can never occupy every writer and starve client changes */
                if (idx < CELL_CLIENT_SLOTS)
                    post_seq_answer(slot, OC_UNAVAILABLE, slot->outbox_seq_first);
                else
                    process_outbox(slot);
            }
            else if (slot->kind == 0)
                process_change(slot);
            else
            {
                Ans ans = {0};

                ans.outcome = OC_INVALID;
                post_answer(slot, &ans);
            }
            MemoryContextSwitchTo(req_ctx);
            MemoryContextReset(req_ctx);
            continue;
        }

        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 200, PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
    }
}
