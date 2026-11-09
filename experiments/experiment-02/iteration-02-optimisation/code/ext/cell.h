/*
 * cell.h — fixed interfaces of the `cell` extension (IMPLEMENTATION-SPEC-2.md).
 *
 * Owner of this file: Designer. Coders add declarations for the functions they implement in the section
 * assigned to them, and never change a constant or struct another Coder depends on without telling Designer.
 *
 * Processes: serving worker (server.c), writer workers (writer.c), agent worker (agent.c), the startup
 * process running rmgr redo (rmgr.c). Shared memory is laid out by shmem.c.
 */
#ifndef CELL_H
#define CELL_H

#include "postgres.h"
#include "access/xlogdefs.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/uuid.h"

/* ------------------------------------------------------------------------------------------------ */
/* Constants                                                                                         */
/* ------------------------------------------------------------------------------------------------ */

#define CELL_SERVING_PORT 7000
#define CELL_AGENT_PORT 7001
#define CELL_WRITERS 8                   /* W writer workers: slots 0..CELL_CLIENT_SLOTS-1 for client changes, the rest for outbox applications */
#define CELL_CLIENT_SLOTS 6
#define CELL_LEASE_MS 150                /* L */
#define CELL_HEARTBEAT_MS 25             /* heartbeats between the members of a group */
#define CELL_FOREIGN_HB_MS 100           /* heartbeats to the cells of other groups (liveness, roles and the map only) */
#define CELL_SYNC_LAG_BYTES (1024 * 1024) /* a standby joins the synchronous set only within this much WAL of the primary */
#define CELL_APPLY_QUEUE_BYTES (8 * 1024 * 1024)
#define CELL_BCAST_QUEUE_BYTES (2 * 1024 * 1024)
#define CELL_SLOT_REQUEST_BYTES (8 * 1024)
#define CELL_BATCH_ITEMS 32               /* outbox rows per delivery frame (and per application transaction) */
#define CELL_SLOT_ANSWER_BYTES (4 * 1024)
#define CELL_MAP_BYTES 8192
#define CELL_ACK_RING 256
#define CELL_NAME_LEN 32
#define CELL_MAX_CELLS 48
#define CELL_RMGR_ID 130                 /* custom resource manager id (RM_MIN_CUSTOM_ID = 128) */
#define CELL_RMGR_NAME "cell"
#define CELL_XLOG_EFFECTS 0x00           /* the one record type: an EffectBatch */
#define CELL_STATUS_HAS_SERVING_UNTIL 1  /* ClusterStatus.serving_until_ms exists (freshness bound on serving_allowed) */

/* Frame types (section 5) */
enum CellFrameType {
    FT_REQUEST = 1, FT_RESPONSE = 2, FT_PING = 3, FT_PONG = 4, FT_MAP_REQ = 5, FT_MAP_RESP = 6,
    FT_ADMIN_REQ = 7, FT_ADMIN_RESP = 8, FT_FORWARD = 9, FT_SCATTER_REQ = 10, FT_SCATTER_RESP = 11,
    FT_EXISTS_REQ = 12, FT_EXISTS_RESP = 13
};

/* Request opcodes (section 5.1) */
enum CellOp {
    OP_REGISTER = 1, OP_CHANGE_DISPLAY_NAME = 2, OP_DELETE_ACCOUNT = 3, OP_LOOKUP_USER = 4, OP_LOOKUP_HANDLE = 5,
    OP_FOLLOW = 6, OP_UNFOLLOW = 7, OP_BLOCK = 8, OP_UNBLOCK = 9, OP_LIST_FOLLOWING = 10, OP_CREATE_POST = 11,
    OP_DELETE_POST = 12, OP_READ_POST = 13, OP_LIKE = 14, OP_UNLIKE = 15, OP_COMMENT = 16, OP_REPLY = 17,
    OP_DELETE_COMMENT = 18, OP_READ_COMMENTS = 19, OP_READ_REPLIES = 20, OP_READ_FEED = 21,
    OP_READ_AUTHOR_POSTS = 22, OP_REQUEST_OUTCOME = 23
};
#define OP_IS_CHANGE(op) ((op) == OP_REGISTER || (op) == OP_CHANGE_DISPLAY_NAME || (op) == OP_DELETE_ACCOUNT || \
    ((op) >= OP_FOLLOW && (op) <= OP_UNBLOCK) || (op) == OP_CREATE_POST || (op) == OP_DELETE_POST || \
    (op) == OP_LIKE || (op) == OP_UNLIKE || (op) == OP_COMMENT || (op) == OP_REPLY || (op) == OP_DELETE_COMMENT)

/* Outcome codes (section 5.1, type 2) */
enum CellOutcome {
    OC_OK = 0, OC_INVALID = 1, OC_NOT_FOUND = 2, OC_FORBIDDEN = 3, OC_OVERLOADED = 4, OC_UNAVAILABLE = 5,
    OC_TIMED_OUT = 6, OC_RESTART_PAGING = 7
};
extern const char *const cell_outcome_names[8];   /* "ok", "invalid", ... (util.c) */

/* Effect kinds (section 3.1) */
enum CellEffectKind {
    EF_USER = 1, EF_HANDLE = 2, EF_FOLLOW = 3, EF_POST = 4, EF_LIKE = 5, EF_BLOCK = 6, EF_COMMENT = 7,
    EF_REQUEST = 8, EF_LIKE_MARK = 9, EF_PROFILE = 10, EF_TOMBSTONE = 11, EF_COUNT = 12, EF_FOREIGN_POST = 13
};

/* ------------------------------------------------------------------------------------------------ */
/* GUCs (set by the supervisor in postgresql.conf; defined in cell.c)                                */
/* ------------------------------------------------------------------------------------------------ */
extern char *cell_name;        /* cell.name     e.g. "cell1a" */
extern int cell_group;         /* cell.group    1..K */
extern char *cell_member;      /* cell.member   "a" | "b" | "c" */
extern char *cell_members;     /* cell.members  "cell1a,cell1b,cell1c" */
extern char *cell_all;         /* cell.all      "cell1a:1,cell1b:1,cell1c:1,cell2a:2,..." */
extern int cell_k;             /* cell.k */
extern char *cell_secret;      /* cell.secret   hex, 32 bytes */
extern int cell_p_budget_mb;   /* cell.p_budget_mb, default 128 */

/* ------------------------------------------------------------------------------------------------ */
/* Shared memory (shmem.c, Coder 1)                                                                  */
/* ------------------------------------------------------------------------------------------------ */

typedef struct OutboxAck {
    uint64 seq;            /* outbox seq; 0 = unused */
    uint32 groups_needed;  /* bitmap of target groups (bit g-1) */
    uint32 groups_acked;
    uint8 done;
    int waiter_pid;        /* writer waiting, 0 if none */
} OutboxAck;

typedef struct ClusterStatus {
    slock_t mutex;
    uint32 epoch;
    uint8 role;             /* 0 unknown, 1 primary, 2 standby */
    uint8 serving_allowed;
    uint8 writes_allowed;
    uint8 loaded;           /* written by the serving worker */
    uint8 rejoin_requested; /* agent -> supervisor (also writes $PGDATA/REJOIN) */
    uint8 resync_p;         /* serving worker -> agent: drop P watermarks and resync */
    uint8 p_caught_up;      /* agent -> everyone: every group's P stream is caught up right now (the live flag; migrator, stats) */
    uint8 p_ready;          /* every other group's P sync has completed at least once since the last rebuild or resync_p (sticky: a
                             * source group losing its primary does not clear it). A cell serves reads only with p_ready (K = 1: set) */
    int64 serving_until_ms; /* agent writes mono_ms()+60 every tick; serving_allowed counts as 0 once mono_ms() > this (a resumed pause) */
    char primary_name[CELL_NAME_LEN];
    char rejoin_source[CELL_NAME_LEN]; /* the primary to rewind from */
    uint64 map_version;
    uint32 map_len;
    char map_json[CELL_MAP_BYTES];
    OutboxAck acks[CELL_ACK_RING];
    int serving_pid;        /* serving worker pid for SetLatch via ProcSendSignal/latches */
    int agent_pid;
    Latch *serving_latch;   /* &MyProc->procLatch of the serving worker (set by it at start) */
    Latch *agent_latch;
} ClusterStatus;

typedef struct QueueEntry {
    uint32 len;             /* bytes of batch */
    TransactionId xid;      /* 0 = committed already */
    const char *batch;      /* points into a caller-owned copy returned by queue_pop */
} QueueEntry;

enum CellQueue { Q_APPLY = 0, Q_BCAST = 1 };

/* Writer slots (section 3.2). Kind: 0 = client request (payload = type-1 request payload),
 * 1 = outbox application (payload = kind string + '\0' + effect batch), 2 = control (reserved). */
enum SlotState { SLOT_FREE = 0, SLOT_SUBMITTED = 1, SLOT_RUNNING = 2, SLOT_DONE = 3 };
typedef struct WriterSlot {
    slock_t mutex;
    uint8 state;
    uint8 kind;
    uint32 request_len;
    uint32 deadline_ms;
    uint32 answer_len;
    uint8 outcome;
    uint8 has_credential;
    char credential[16];
    uint64 outbox_seq_first, outbox_seq_last; /* set by the writer for ack waits */
    Latch *writer_latch;    /* set by the writer at start */
    Latch *submitter_latch; /* set by the submitter (serving worker or agent) */
    char request[CELL_SLOT_REQUEST_BYTES];
    char answer[CELL_SLOT_ANSWER_BYTES];
} WriterSlot;

extern ClusterStatus *cell_status;      /* attached in every process by shmem_startup (shmem.c) */
extern WriterSlot *cell_slots;          /* CELL_WRITERS slots */

void cell_shmem_request(void);          /* shmem_request_hook */
void cell_shmem_startup(void);          /* shmem_startup_hook: allocates and initialises everything */

/* Queues. push blocks while full (waits on the producer's latch, 1 ms polls, respects shutdown).
 * pop returns false when empty; the returned batch pointer is valid until the next pop (per consumer). */
void queue_push(enum CellQueue q, TransactionId xid, const char *batch, uint32 len);
bool queue_pop(enum CellQueue q, QueueEntry *out);
uint32 queue_depth(enum CellQueue q);
uint64 queue_used_bytes(enum CellQueue q);      /* bytes of the ring holding entries not yet consumed */
/* Added by Coder 1: make the calling process the queue's consumer. Producers then block instead of dropping
 * the oldest entries when the ring is full, and (Q_APPLY only) the read position is rewound to the oldest
 * retained entry so a snapshot taken afterwards cannot miss an in-flight transaction. state_rebuild() calls it
 * before taking its snapshot; queue_pop() calls it implicitly on the first pop of a process. Idempotent. */
void queue_attach(enum CellQueue q);

/* Outbox acknowledgement table helpers (agent sets acks, writer waits). */
OutboxAck *ack_register(uint64 seq, uint32 groups_needed, int waiter_pid);
void ack_group(uint64 seq, int group);  /* marks a group acked; sets done + writer latch when complete */
OutboxAck *ack_find(uint64 seq);

/* ------------------------------------------------------------------------------------------------ */
/* Custom resource manager (rmgr.c, Coder 1)                                                         */
/* ------------------------------------------------------------------------------------------------ */
void rmgr_register(void);                                   /* called from _PG_init */
XLogRecPtr rmgr_insert(const char *batch, uint32 len);      /* inside a transaction, before commit */
/* redo (startup process): queue_push(Q_APPLY, record xid, batch, len) */

/* ------------------------------------------------------------------------------------------------ */
/* Effect batch encoding helpers (util.c, Coder 1)                                                   */
/* ------------------------------------------------------------------------------------------------ */
typedef struct Buf { char *data; uint32 len, cap; } Buf;     /* growable byte buffer (palloc) */
void buf_init(Buf *b, uint32 cap);
void buf_put(Buf *b, const void *p, uint32 n);
void buf_u8(Buf *b, uint8 v); void buf_u16(Buf *b, uint16 v); void buf_u32(Buf *b, uint32 v);
void buf_u64(Buf *b, uint64 v); void buf_i64(Buf *b, int64 v);
void buf_uuid(Buf *b, const pg_uuid_t *u); void buf_str(Buf *b, const char *s, uint32 n); /* u32 len + bytes */
void buf_str16(Buf *b, const char *s, uint32 n);                                            /* u16 len + bytes */
/* Batch builder: begin writes a u32 count placeholder; effect_begin writes kind + u32 len placeholder;
 * effect_end patches the len; batch_end patches the count. */
void batch_begin(Buf *b); uint32 effect_begin(Buf *b, uint8 kind); void effect_end(Buf *b, uint32 mark);
void batch_end(Buf *b, uint32 count);
/* Reader */
typedef struct Rd { const char *p, *end; bool err; } Rd;
void rd_init(Rd *r, const char *p, uint32 n);
uint8 rd_u8(Rd *r); uint16 rd_u16(Rd *r); uint32 rd_u32(Rd *r); uint64 rd_u64(Rd *r); int64 rd_i64(Rd *r);
void rd_uuid(Rd *r, pg_uuid_t *u); const char *rd_str(Rd *r, uint32 *n); const char *rd_str16(Rd *r, uint32 *n);

/* Misc (util.c) */
uint64 fnv1a64(const void *p, size_t n);
int shard_of_uuid(const pg_uuid_t *u);                      /* fnv1a64(16 bytes) % cell_k */
int shard_of_handle(const char *h, size_t n);
void uuid_v7_new(pg_uuid_t *out);                           /* monotonic within the process */
int64 uuid_v7_ms(const pg_uuid_t *u);
int cell_uuid_cmp(const pg_uuid_t *a, const pg_uuid_t *b);        /* 128-bit big-endian order */
void uuid_to_text(const pg_uuid_t *u, char out[37]);
bool uuid_from_text(const char *s, pg_uuid_t *out);
int64 now_ms(void);                                         /* wall clock ms */
int64 mono_ms(void);                                        /* CLOCK_MONOTONIC ms */
void hmac16(const char *key, size_t klen, const void *msg, size_t n, char out[16]);  /* HMAC-SHA256[0..16] */
void json_escape(Buf *b, const char *s, uint32 n);          /* writes a quoted, escaped JSON string */
void rfc3339_ms(int64 ms, char out[25]);                    /* YYYY-MM-DDTHH:MM:SS.mmmZ */
size_t b64url_encode(const void *p, size_t n, char *out);   /* no padding; returns length */
size_t b64url_decode(const char *s, size_t n, void *out);   /* returns length, (size_t)-1 on error */

/* ------------------------------------------------------------------------------------------------ */
/* Serving memory (state.c / reads.c, Coder 1). The serving worker owns one State.                   */
/* ------------------------------------------------------------------------------------------------ */
typedef struct State State;
State *state_new(void);
void state_free(State *s);
void state_apply_batch(State *s, const char *batch, uint32 len);    /* every kind, idempotent, version-ordered */
bool state_rebuild(State *s);                                        /* SPI, one snapshot; returns false on error */
/* Added by Coder 1: the canonical hash of what the tables hold, streamed from them in one snapshot (read-only, works on
 * a standby) without building a second State: equals state_hash() of a State rebuilt now. For `verify`. */
bool state_rebuild_hash(char hex[65]);
void state_hash(State *s, char hex[65]);                             /* canonical hash (no P, no counts) */
void state_counts_json(State *s, Buf *out);                          /* {"users":..,"posts":..,...,"p_posts":..,"p_bytes":..,"p_horizon":..} */
bool state_request_lookup(State *s, const pg_uuid_t *actor, const pg_uuid_t *key, const char **outcome, const char **result_json, const char **hash32);
/* Visibility helpers used by the writer's pre-checks (section 6.1) */
bool state_user_active(State *s, const pg_uuid_t *u);               /* from S */
bool state_blocked_either(State *s, const pg_uuid_t *a, const pg_uuid_t *b);
int state_post_known(State *s, const pg_uuid_t *author, const pg_uuid_t *post); /* 0 unknown, 1 live (local or P), 2 deleted (local or tombstone) */
int state_following_count(State *s, const pg_uuid_t *u);
bool state_comment_lookup(State *s, const pg_uuid_t *comment, pg_uuid_t *root, pg_uuid_t *post_author, pg_uuid_t *post, uint8 *depth, bool *live);
bool state_handle_taken(State *s, const char *handle, uint32 n);    /* added by Coder 1: handles table (own shard) */
void state_drop_p(State *s);                                         /* added by Coder 1: admin resync_p: drop every foreign post and count */
void state_sample_json(State *s, int users, int posts, Buf *out);
void state_like_counts(State *s, Buf *out);                          /* "author\tpost\tcount\n" lines for live local posts */

/* Reads: each renders the complete JSON answer body into out and returns the outcome code.
 * `cred` is the 16-byte credential or NULL; every read authenticates and requires an active viewer. */
typedef struct FeedCand { pg_uuid_t post, author; int64 ts; uint32 like_count; const char *body; uint32 body_len; const char *media; uint32 media_len; bool has_media; } FeedCand;
typedef struct FeedLocal {
    FeedCand cands[50]; int n;          /* local merge result, newest first */
    bool need_scatter;                  /* P ran out for some foreign authors (section 9) */
    pg_uuid_t bound;                    /* min(below, horizon) for the scatter */
    int64 window_start; pg_uuid_t below; bool has_below;
    pg_uuid_t foreign_authors[5000]; int n_foreign; /* authors with possible older posts, grouped by caller */
    bool partial;
} FeedLocal;
int read_feed_local(State *s, const pg_uuid_t *viewer, const char *cred, const char *cursor, uint32 cursor_len, FeedLocal *out, Buf *err_body);
/* Merge `extra` (gathered, raw) into fl below fl->bound, keep 50 newest, then render. incomplete marks groups that did not answer. */
int read_feed_render(State *s, const pg_uuid_t *viewer, FeedLocal *fl, const FeedCand *extra, int n_extra, bool incomplete, Buf *out);
int read_post(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author, const pg_uuid_t *post, Buf *out);
int read_author_posts(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author, const char *cursor, uint32 cursor_len, Buf *out);
int read_comments(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author, const pg_uuid_t *post, const char *cursor, uint32 cursor_len, Buf *out);
int read_replies(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author, const pg_uuid_t *post, const pg_uuid_t *comment, const pg_uuid_t *top, const char *cursor, uint32 cursor_len, Buf *out);
int read_following(State *s, const pg_uuid_t *viewer, const char *cred, const char *cursor, uint32 cursor_len, Buf *out);
int read_lookup_user(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *subject, Buf *out);
int read_lookup_handle(State *s, const pg_uuid_t *viewer, const char *cred, const char *handle, uint32 n, Buf *out);
int read_request_outcome(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *key, Buf *out);
/* Scatter answer side (section 5.2, type 11): newest <= 50 live local posts of the listed authors below `below`. */
int read_scatter(State *s, const pg_uuid_t *viewer, int64 window_start, const pg_uuid_t *below, const pg_uuid_t *authors, int n, Buf *out);
/* read_scatter appends the type-11 payload to `out`: u16 n, then n x (uuid post_id, uuid author, i64 post_ts,
 * u32 like_count, u16-length text, u8 has_media, u16-length media); `below` may be NULL (= no bound). Added by
 * Coder 1: scatter_decode() parses such a payload into `out[0..max)` (bodies point into `p`), returns the
 * number of posts or -1 if malformed. Pass the result to read_feed_render() as `extra`. */
int scatter_decode(const char *p, uint32 n, FeedCand *out, int max);
bool cred_check(const pg_uuid_t *user, const char *cred16);          /* HMAC with cell_secret */
void cred_make(const pg_uuid_t *user, char out16[16]);
void outcome_body(uint8 outcome, Buf *out);                          /* {"outcome":"..."} */

/* ------------------------------------------------------------------------------------------------ */
/* Serving worker (server.c, Coder 2) and writers (writer.c, Coder 2)                                 */
/* ------------------------------------------------------------------------------------------------ */
extern PGDLLEXPORT void serving_worker_main(Datum arg);
extern PGDLLEXPORT void writer_worker_main(Datum arg);   /* arg = writer index */

/* ------------------------------------------------------------------------------------------------ */
/* Agent (agent.c, Coder 3)                                                                           */
/* ------------------------------------------------------------------------------------------------ */
extern PGDLLEXPORT void agent_worker_main(Datum arg);

#endif
