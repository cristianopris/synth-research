/*
 * state.h — private definitions shared by util.c, state.c, reads.c and state_test.c (Coder 1).
 *
 * `cell.h` is the contract with the other Coders. This header holds the State structure itself and the
 * helpers that only my files and the standalone test use. With -DCELL_STANDALONE the same sources are
 * compiled into ext/state_test (no server: allocation, logging and SPI are stubbed by the test).
 */
#ifndef CELL_STATE_H
#define CELL_STATE_H

#include "cell.h"

#ifdef CELL_STANDALONE
#include <stdio.h>
#include <stdlib.h>
#define CELL_LOG(...) do { fprintf(stderr, "cell: " __VA_ARGS__); fputc('\n', stderr); } while (0)
#include <execinfo.h>
#define CELL_ERROR(...) do { void *bt_[24]; int nbt_; fprintf(stderr, "cell error: " __VA_ARGS__); fputc('\n', stderr); \
    nbt_ = backtrace(bt_, 24); backtrace_symbols_fd(bt_, nbt_, 2); abort(); } while (0)
#else
#define CELL_LOG(...) elog(LOG, __VA_ARGS__)
#define CELL_ERROR(...) elog(ERROR, __VA_ARGS__)
#endif

#include "utils/memutils.h"

/* ---------------------------------------------------------------------------------------------- */
/* util.c helpers that are not part of the contract                                                 */
/* ---------------------------------------------------------------------------------------------- */
typedef struct Sha256 Sha256;
Sha256 *sha256_new(void);
void sha256_update(Sha256 *h, const void *p, size_t n);
void sha256_peek(Sha256 *h, char hex[65]);              /* digest so far, hash continues */
void sha256_final(Sha256 *h, uint8 out[32]);    /* also frees h */
void cell_hex_encode(const uint8 *p, size_t n, char *out);   /* writes 2n chars + NUL */
void buf_puts(Buf *b, const char *s);                    /* NUL-terminated text */
void buf_printf(Buf *b, const char *fmt, ...) pg_attribute_printf(2, 3);
void buf_ensure(Buf *b, uint32 extra);                   /* capacity for `extra` more bytes */
void uuid_to_json(Buf *b, const pg_uuid_t *u);          /* "xxxxxxxx-xxxx-..." with quotes */
bool uuid_is_zero(const pg_uuid_t *u);
int64 floor_div(int64 a, int64 b);
void uuid_succ(pg_uuid_t *u);                            /* u + 1 (128-bit), saturating */

/* ---------------------------------------------------------------------------------------------- */
/* Serving memory                                                                                    */
/* ---------------------------------------------------------------------------------------------- */

typedef struct StrKey { const char *p; uint32 n; } StrKey;
typedef struct PairKey { pg_uuid_t a, b; } PairKey;
typedef struct U32Pair { uint32 a, b; } U32Pair;

/* Posts: local (own-shard author, with version/deleted state) and foreign (P). */
#define PF_LIVE 1
#define PF_HAS_MEDIA 2
#define PF_HAS_DELETED 4
#define PF_FOREIGN 8
/* A like mark: the post's group keeps one per (post, liker); a local post holds its marks sorted by liker. */
typedef struct MarkRec { pg_uuid_t liker; uint32 version; uint32 active; } MarkRec;
/* marks that arrived before their post (only out-of-order application produces them) */
typedef struct MarkList { MarkRec *v; uint32 n, cap; } MarkList;

typedef struct Post {
    pg_uuid_t id;
    int64 ts;
    int64 deleted_at;
    MarkRec *marks;         /* local posts: like marks sorted by liker (viewer_liked and the canonical hash; not the count) */
    uint32 author;          /* uid */
    uint32 like_count;      /* the latest count effect applied (post_counts / kind 12 / kind 4 and 13 fields) */
    uint32 version;         /* saturating */
    uint32 count_version;   /* version of like_count (saturating); a count is applied only if its version is newer */
    uint32 hidx;            /* index in the P eviction heap (foreign posts) */
    uint32 n_marks, cap_marks;
    uint16 body_len, media_len;
    uint16 cap;             /* bytes available in data */
    uint8 flags;
    char data[FLEXIBLE_ARRAY_MEMBER];   /* body, then media */
} Post;
#define POST_BODY(p) ((p)->data)
#define POST_MEDIA(p) ((p)->data + (p)->body_len)
#define POST_LIVE(p) (((p)->flags & PF_LIVE) != 0)

/* Versions of edges, likes and marks are kept in 32 bits (saturating): they count toggles of one pair. */
typedef struct Edge { uint32 to_act; uint32 version; int64 updated_at; } Edge;     /* followee uid | active << 31 */
#define EDGE_TO(e) ((e)->to_act & 0x7fffffffu)
#define EDGE_ACT(e) ((e)->to_act >> 31)
typedef struct LikeRec { pg_uuid_t post; int64 updated_at; uint32 version; uint32 active; } LikeRec;
#define V32(v) ((v) > 0xffffffffULL ? 0xffffffffu : (uint32) (v))

typedef struct OwnUser {
    char *handle, *dname;
    uint32 handle_len, dname_len;
    uint64 version;
    int64 created_at, deleted_at;
    uint8 active, has_deleted;
} OwnUser;

/* One entry per user id ever mentioned: the S profile plus the own-shard data of the user. */
typedef struct Prof {
    pg_uuid_t id;
    uint32 uid;                         /* dense index in State.profs */
    char *handle, *dname;               /* S profile (handle immutable) */
    uint32 handle_len, dname_len;
    uint64 pver;
    uint8 known, active;                /* S profile received / active */
    OwnUser *own;                       /* users row (own shard) */
    Edge *edges; uint32 n_edges, cap_edges, n_active;   /* follows rows, sorted by Edge.to (uid) */
    Post **posts; uint32 n_posts, cap_posts;            /* posts of this author (local or P), sorted by id */
    LikeRec *likes; uint32 n_likes, cap_likes, n_liked; /* likes rows, sorted by post uuid */
    uint32 *blocked; uint32 n_blocked, cap_blocked;     /* peers blocked in either direction, sorted by uid */
} Prof;

typedef struct Comment {
    pg_uuid_t id, root, post, post_author;
    uint32 author;          /* uid */
    uint32 parent;          /* cidx or CIDX_NONE */
    uint32 *kids; uint32 n_kids, cap_kids;   /* direct replies, sorted by comment uuid */
    char *body; uint32 body_len;
    uint64 version;
    int64 created_at;
    uint8 depth, live, known, has_parent;
} Comment;
#define CIDX_NONE 0xffffffffu

typedef struct TopList { uint32 *v; uint32 n, cap; } TopList;

typedef struct ReqRec {
    pg_uuid_t actor, key;
    int64 created_at;
    uint32 result_len;
    uint8 action_id, outcome_id, has_hash, pad;
    /* followed by the hash (32 bytes, if has_hash), the result bytes and a NUL, padded to 8 bytes */
} ReqRec;

/* what a lookup returns */
typedef struct ReqView {
    int64 created_at;
    const char *action, *outcome;       /* interned */
    const char *result;                 /* NUL-terminated */
    uint32 result_len;
    const uint8 *hash;                  /* 32 bytes or NULL */
} ReqView;

/* simplehash instances (defined in state.c) */
struct uumap_hash;      /* uuid -> uint64 or pointer */
struct blktab_hash;     /* (lo uid, hi uid) -> block flags */
struct strtab_hash;     /* string -> handle record */

struct State {
    MemoryContext cx;       /* general context */
    MemoryContext bcx;      /* bulk context for posts, comment bodies, request blocks */
    MemoryContext acx;      /* per-user arrays (edges, likes, posts): exact sizes, no power-of-two rounding */

    Prof **profs; uint32 n_profs, cap_profs;
    struct uumap_hash *uidmap;          /* uuid -> uid */
    struct strtab_hash *s_handles;        /* S: handle -> uid */
    struct strtab_hash *own_handles;      /* handles table (own shard): handle -> user uuid, created_at */

    struct uumap_hash *postmap;         /* local posts: uuid -> Post* */
    struct uumap_hash *pmap;            /* P: uuid -> Post* */
    struct uumap_hash *orphans;            /* post uuid -> MarkList*: marks that arrived before their post */
    struct blktab_hash *blkmap;           /* (lo uid, hi uid) -> flags */
    struct uumap_hash *tombmap;         /* tombstones: post uuid -> author uid */
    char **req_blocks; uint32 req_nblocks, req_capblocks, req_used;   /* request arena (1 MiB blocks) */
    uint32 *req_slots; uint32 req_nslots;                              /* open-addressing index of references */
    struct uumap_hash *cmap;            /* comment uuid -> cidx */
    struct uumap_hash *topmap;          /* post uuid -> TopList* */
    Comment **comments; uint32 n_comments, cap_comments;

    /* P budget */
    uint64 p_budget;                    /* bytes */
    uint64 p_bytes;
    uint64 p_count;
    Post **p_heap; uint32 p_heap_n, p_heap_cap;     /* min-heap by id, for eviction */
    bool has_horizon;
    pg_uuid_t horizon;                  /* smallest retained foreign post id once something was evicted */
    uint64 p_evicted;
    pg_uuid_t last_evicted;

    /* interned strings (action / outcome) */
    char **interned; uint32 n_interned;

    /* row counts (as the tables hold them) */
    uint64 n_orphans;                   /* post uuids with parked marks */
    uint64 c_users, c_handles, c_follows, c_posts, c_likes, c_marks, c_blocks, c_comments, c_requests,
           c_profiles, c_tombs;
    uint64 c_counts;                    /* own posts with count_version > 0 (the rows of post_counts) */
    uint64 skipped;                     /* malformed effects */
};

/* state.c internals the test and reads.c use */
void st_reserve_edges(State *s, const pg_uuid_t *follower, uint32 n);   /* exact-size arrays before a bulk load */
void st_reserve_likes(State *s, const pg_uuid_t *user, uint32 n);
void st_reserve_posts(State *s, const pg_uuid_t *author, uint32 n);
void st_reserve_marks(State *s, const pg_uuid_t *post, uint32 n);       /* the post must be known */
Prof *st_prof(State *s, const pg_uuid_t *id);                    /* NULL if never mentioned */
Prof *st_prof_uid(State *s, uint32 uid);
Prof *st_prof_by_handle(State *s, const char *handle, uint32 n);   /* S: handle -> profile */
uint32 st_uid(State *s, const pg_uuid_t *id);                    /* UINT32_MAX if unknown */
Post *st_local_post(State *s, const pg_uuid_t *id);
Post *st_foreign_post(State *s, const pg_uuid_t *id);
bool st_tombstoned(State *s, const pg_uuid_t *post);
bool st_blocked(const Prof *a, uint32 b_uid);                    /* b blocked in either direction with a */
bool st_user_visible(State *s, const Prof *viewer, uint32 viewer_uid, const Prof *u);
Comment *st_comment(State *s, const pg_uuid_t *id);              /* known comments only */
uint32 st_comment_index(State *s, const pg_uuid_t *id);          /* CIDX_NONE if unknown */
TopList *st_top_list(State *s, const pg_uuid_t *post);
uint32 st_post_lower_bound(Prof *a, const pg_uuid_t *below);     /* first index with id >= below */
bool st_is_foreign_author(const pg_uuid_t *author);              /* shard(author) != this group */
bool st_request(State *s, const pg_uuid_t *actor, const pg_uuid_t *key, ReqView *out);
bool st_mark_active(State *s, const pg_uuid_t *post, const pg_uuid_t *liker);
void st_drop_p(State *s);                                        /* drop every foreign post and count */
void st_p_enforce_budget(State *s);                              /* test: evict down to the (changed) budget */
void st_check_invariants(State *s);                              /* test: abort on a broken invariant */

/* row-level apply functions (also used by the SPI rebuild) */
void st_apply_user(State *s, const pg_uuid_t *id, const char *handle, uint32 hn, const char *dn, uint32 dnn,
                   bool active, uint64 version, int64 created_at, bool has_deleted, int64 deleted_at);
void st_apply_handle(State *s, const char *handle, uint32 hn, const pg_uuid_t *user, int64 created_at);
void st_apply_follow(State *s, const pg_uuid_t *follower, const pg_uuid_t *followee, bool active, uint64 version, int64 updated_at);
void st_apply_post(State *s, const pg_uuid_t *author, const pg_uuid_t *id, int64 ts, const char *body, uint32 bn,
                   bool has_media, const char *media, uint32 mn, bool live, uint64 version, bool has_deleted, int64 deleted_at,
                   uint32 like_count, uint64 count_version);
void st_apply_like(State *s, const pg_uuid_t *user, const pg_uuid_t *post_author, const pg_uuid_t *post, bool active, uint64 version, int64 updated_at);
void st_apply_block(State *s, const pg_uuid_t *lo, const pg_uuid_t *hi, bool lo_blocks_hi, bool hi_blocks_lo, uint64 version);
void st_apply_comment(State *s, const pg_uuid_t *root, const pg_uuid_t *id, const pg_uuid_t *post_author, const pg_uuid_t *post,
                      const pg_uuid_t *author, bool has_parent, const pg_uuid_t *parent, uint8 depth, const char *body, uint32 bn,
                      bool live, uint64 version, int64 created_at);
void st_apply_request(State *s, const pg_uuid_t *actor, const pg_uuid_t *key, const char *action, uint32 an, bool has_hash,
                      const uint8 *hash, const char *outcome, uint32 on, const char *result, uint32 rn, int64 created_at);
void st_apply_mark(State *s, const pg_uuid_t *post_author, const pg_uuid_t *post, const pg_uuid_t *liker, bool active, uint64 edge_version);
void st_apply_profile(State *s, const pg_uuid_t *id, const char *handle, uint32 hn, const char *dn, uint32 dnn, bool active, uint64 version);
void st_apply_tombstone(State *s, const pg_uuid_t *post_author, const pg_uuid_t *post);
void st_apply_count(State *s, const pg_uuid_t *post_author, const pg_uuid_t *post, uint32 count, uint64 version);
void st_apply_foreign_post(State *s, const pg_uuid_t *author, const pg_uuid_t *id, int64 ts, const char *body, uint32 bn,
                           bool has_media, const char *media, uint32 mn, bool live, uint64 version,
                           uint32 like_count, uint64 count_version);

/* reads.c: cursors and keys (public to the test) */
enum CursorKind { CK_FEED = 1, CK_AUTHOR = 2, CK_COMMENTS = 3, CK_REPLIES = 4, CK_FOLLOWING = 5 };
typedef struct Cursor {
    uint8 kind;
    pg_uuid_t viewer;
    int64 expires_s;
    int64 window_start_ms;      /* feed */
    pg_uuid_t a, b;             /* author/post/comment and below/last; following uses b as `last` */
} Cursor;
enum CursorStatus { CS_OK = 0, CS_INVALID = 1, CS_RESTART = 2 };
size_t cursor_sign(const Cursor *c, char *out, size_t cap);              /* base64url token, returns length */
int cursor_verify(const char *tok, uint32 n, int64 now_s, Cursor *out);  /* CursorStatus */
extern int64 cell_test_now_ms;                                           /* 0 = wall clock; the test sets it */
void cell_keys_reset(void);                                              /* forget the cached secret (test) */

#endif /* CELL_STATE_H */
