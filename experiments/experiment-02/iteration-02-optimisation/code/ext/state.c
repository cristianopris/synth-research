/*
 * state.c — the serving memory (IMPLEMENTATION-SPEC-2.md section 9) (Coder 1).
 *
 * One State holds, in private memory of the serving worker, everything the reads need:
 *   - Prof (one per user id ever mentioned): the S profile (every user), plus for own-shard users the users
 *     row, the follows rows, the likes rows, and for any author the posts (local rows, or foreign posts of P).
 *   - local posts (postmap), P = foreign posts (pmap) under a byte budget, like counts, like marks,
 *     blocks (S), tombstones (S), comments, request outcomes, handles.
 * Every apply function is idempotent and version-ordered, and tolerates arriving in any order (an unknown
 * referenced entity becomes an empty placeholder that a later effect fills), so the canonical hash does not
 * depend on the order effects were applied in.
 */
#include "state.h"

#include <string.h>

#ifndef CELL_STANDALONE
#include "access/xact.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "storage/spin.h"
#include "utils/array.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#endif

#define U2P(v) ((void *) (uintptr_t) (v))
#define P2U(p) ((uint64) (uintptr_t) (p))
#define P_POST_OVERHEAD 96
#define P_SIZE(p) ((uint64) P_POST_OVERHEAD + (p)->body_len + (p)->media_len)

/* ------------------------------------------------------------------------------------------------ */
/* Hash tables                                                                                       */
/* ------------------------------------------------------------------------------------------------ */

static inline uint32
hash_uuid(const pg_uuid_t *u)
{
    uint64 a, b, h;

    memcpy(&a, u->data, 8);
    memcpy(&b, u->data + 8, 8);
    h = (a ^ (b * 0x9E3779B97F4A7C15ULL)) * 0xC2B2AE3D27D4EB4FULL;
    h ^= h >> 32;
    h *= 0x165667B19E3779F9ULL;
    h ^= h >> 29;
    return (uint32) h;
}

static inline uint32
hash_pair(const PairKey *k)
{
    uint32 h = hash_uuid(&k->a) ^ (hash_uuid(&k->b) * 0x9E3779B1u);

    h ^= h >> 15;
    h *= 0x85EBCA6Bu;
    h ^= h >> 13;
    return h;
}

static inline uint32
hash_u32pair(U32Pair k)
{
    uint32 h = k.a * 0x9E3779B1u ^ (k.b + 0x7F4A7C15u) * 0x85EBCA6Bu;

    h ^= h >> 16;
    h *= 0xC2B2AE35u;
    h ^= h >> 13;
    return h;
}

static inline uint32
hash_strkey(StrKey k)
{
    uint64 h = fnv1a64(k.p, k.n);

    return (uint32) (h ^ (h >> 32));
}

typedef struct UEnt {
    pg_uuid_t key;
    uint64 val;
    char status;
} UEnt;

typedef struct BlkEnt {
    U32Pair key;                /* (lo uid, hi uid), lo < hi by uuid order */
    uint64 version;
    uint8 lo_blocks_hi, hi_blocks_lo;
    char status;
} BlkEnt;

typedef struct StrEnt {
    StrKey key;
    uint32 uid;                 /* S handle index */
    pg_uuid_t user;             /* handles table */
    int64 created_at;
    char status;
} StrEnt;

#define SH_PREFIX uumap
#define SH_ELEMENT_TYPE UEnt
#define SH_KEY_TYPE pg_uuid_t
#define SH_KEY key
#define SH_HASH_KEY(tb, key) hash_uuid(&(key))
#define SH_EQUAL(tb, a, b) (memcmp((a).data, (b).data, UUID_LEN) == 0)
#define SH_SCOPE static inline
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

#define SH_PREFIX blktab
#define SH_ELEMENT_TYPE BlkEnt
#define SH_KEY_TYPE U32Pair
#define SH_KEY key
#define SH_HASH_KEY(tb, key) hash_u32pair(key)
#define SH_EQUAL(tb, x, y) ((x).a == (y).a && (x).b == (y).b)
#define SH_SCOPE static inline
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

#define SH_PREFIX strtab
#define SH_ELEMENT_TYPE StrEnt
#define SH_KEY_TYPE StrKey
#define SH_KEY key
#define SH_HASH_KEY(tb, key) hash_strkey(key)
#define SH_EQUAL(tb, a, b) ((a).n == (b).n && memcmp((a).p, (b).p, (a).n) == 0)
#define SH_SCOPE static inline
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

/* The State holds these as opaque struct pointers (state.h); the simplehash types are the same structs. */
#define T_UU(p) ((uumap_hash *) (p))

/* ------------------------------------------------------------------------------------------------ */
/* Small helpers                                                                                     */
/* ------------------------------------------------------------------------------------------------ */

static char *
str_dup(MemoryContext cx, const char *p, uint32 n)
{
    char *d = MemoryContextAlloc(cx, (Size) n + 1);

    if (n > 0)
        memcpy(d, p, n);
    d[n] = '\0';
    return d;
}

static void *
arr_grow(MemoryContext cx, void *arr, uint32 *cap, uint32 need, Size esz)
{
    uint32 ncap;

    if (need <= *cap)
        return arr;
    ncap = *cap ? *cap : 4;
    while (ncap < need)
        ncap *= 2;
    arr = arr ? repalloc(arr, (Size) ncap * esz) : MemoryContextAlloc(cx, (Size) ncap * esz);
    *cap = ncap;
    return arr;
}

/* Arrays of the acx context: a Generation context has no size classes, so capacities are exact; growth adds a
 * quarter (a grown chunk leaves a hole until its block is empty, so growth must stay rare). */
static void *
arr_grow_x(MemoryContext cx, void *arr, uint32 *cap, uint32 need, Size esz)
{
    uint32 ncap;

    if (need <= *cap)
        return arr;
    ncap = *cap + *cap / 4 + 2;
    if (ncap < need)
        ncap = need;
    arr = arr ? repalloc(arr, (Size) ncap * esz) : MemoryContextAlloc(cx, (Size) ncap * esz);
    *cap = ncap;
    return arr;
}

static void *
arr_reserve(MemoryContext cx, void *arr, uint32 *cap, uint32 n, Size esz)
{
    if (n <= *cap)
        return arr;
    arr = arr ? repalloc(arr, (Size) n * esz) : MemoryContextAlloc(cx, (Size) n * esz);
    *cap = n;
    return arr;
}

/* index of the first element >= v in a sorted uint32 array */
static uint32
u32_lower_bound(const uint32 *a, uint32 n, uint32 v)
{
    uint32 lo = 0, hi = n;

    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (a[mid] < v)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

bool
st_is_foreign_author(const pg_uuid_t *author)
{
    return shard_of_uuid(author) != cell_group - 1;
}

/* ------------------------------------------------------------------------------------------------ */
/* Profiles                                                                                          */
/* ------------------------------------------------------------------------------------------------ */

Prof *
st_prof(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->uidmap), *id);

    return e ? s->profs[e->val] : NULL;
}

Prof *
st_prof_uid(State *s, uint32 uid)
{
    return uid < s->n_profs ? s->profs[uid] : NULL;
}

uint32
st_uid(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->uidmap), *id);

    return e ? (uint32) e->val : 0xffffffffu;
}

static Prof *
prof_get(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->uidmap), *id);
    Prof *p;
    bool found;

    if (e)
        return s->profs[e->val];
    p = MemoryContextAllocZero(s->cx, sizeof(Prof));
    p->id = *id;
    s->profs = arr_grow(s->cx, s->profs, &s->cap_profs, s->n_profs + 1, sizeof(Prof *));
    p->uid = s->n_profs;
    s->profs[s->n_profs++] = p;
    e = uumap_insert(T_UU(s->uidmap), *id, &found);
    e->val = p->uid;
    return p;
}

static bool
prof_blocked_has(const Prof *p, uint32 uid)
{
    uint32 i = u32_lower_bound(p->blocked, p->n_blocked, uid);

    return i < p->n_blocked && p->blocked[i] == uid;
}

bool
st_blocked(const Prof *a, uint32 b_uid)
{
    return prof_blocked_has(a, b_uid);
}

static void
prof_blocked_set(State *s, Prof *p, uint32 uid, bool blocked)
{
    uint32 i = u32_lower_bound(p->blocked, p->n_blocked, uid);
    bool present = i < p->n_blocked && p->blocked[i] == uid;

    if (blocked && !present)
    {
        p->blocked = arr_grow(s->cx, p->blocked, &p->cap_blocked, p->n_blocked + 1, sizeof(uint32));
        memmove(p->blocked + i + 1, p->blocked + i, (p->n_blocked - i) * sizeof(uint32));
        p->blocked[i] = uid;
        p->n_blocked++;
    }
    else if (!blocked && present)
    {
        memmove(p->blocked + i, p->blocked + i + 1, (p->n_blocked - i - 1) * sizeof(uint32));
        p->n_blocked--;
    }
}

/* viewer may see user u: u known and active, and (u is the viewer or no block either way) */
bool
st_user_visible(State *s, const Prof *viewer, uint32 viewer_uid, const Prof *u)
{
    if (u == NULL || !u->known || !u->active)
        return false;
    if (u->uid == viewer_uid)
        return true;
    return !prof_blocked_has(viewer, u->uid);
}

void
st_apply_profile(State *s, const pg_uuid_t *id, const char *handle, uint32 hn, const char *dn, uint32 dnn,
                 bool active, uint64 version)
{
    Prof *p = prof_get(s, id);

    if (!p->known)
    {
        StrKey k;
        StrEnt *e;
        bool found;

        p->handle = str_dup(s->bcx, handle, hn);
        p->handle_len = hn;
        p->dname = str_dup(s->bcx, dn, dnn);
        p->dname_len = dnn;
        p->pver = version;
        p->active = active;
        p->known = 1;
        s->c_profiles++;
        k.p = p->handle;
        k.n = hn;
        e = strtab_insert((strtab_hash *) s->s_handles, k, &found);
        if (!found)
        {
            e->uid = p->uid;
            memset(&e->user, 0, sizeof(e->user));
            e->created_at = 0;
        }
        return;
    }
    if (version > p->pver)
    {
        if (dnn != p->dname_len || memcmp(dn, p->dname, dnn) != 0)
        {
            pfree(p->dname);
            p->dname = str_dup(s->bcx, dn, dnn);
            p->dname_len = dnn;
        }
        p->active = active;
        p->pver = version;
    }
}

void
st_apply_user(State *s, const pg_uuid_t *id, const char *handle, uint32 hn, const char *dn, uint32 dnn,
              bool active, uint64 version, int64 created_at, bool has_deleted, int64 deleted_at)
{
    Prof *p = prof_get(s, id);
    OwnUser *o = p->own;

    if (o == NULL)
    {
        o = MemoryContextAllocZero(s->bcx, sizeof(OwnUser));
        o->handle = str_dup(s->bcx, handle, hn);
        o->handle_len = hn;
        o->dname = str_dup(s->bcx, dn, dnn);
        o->dname_len = dnn;
        o->active = active;
        o->version = version;
        o->created_at = created_at;
        o->has_deleted = has_deleted;
        o->deleted_at = has_deleted ? deleted_at : 0;
        p->own = o;
        s->c_users++;
        return;
    }
    if (version > o->version)
    {
        if (dnn != o->dname_len || memcmp(dn, o->dname, dnn) != 0)
        {
            pfree(o->dname);
            o->dname = str_dup(s->bcx, dn, dnn);
            o->dname_len = dnn;
        }
        o->active = active;
        o->version = version;
        o->has_deleted = has_deleted;
        o->deleted_at = has_deleted ? deleted_at : 0;
    }
}

void
st_apply_handle(State *s, const char *handle, uint32 hn, const pg_uuid_t *user, int64 created_at)
{
    StrKey k;
    StrEnt *e;
    bool found;

    k.p = handle;
    k.n = hn;
    e = strtab_insert((strtab_hash *) s->own_handles, k, &found);
    if (found)
        return;
    e->key.p = str_dup(s->bcx, handle, hn);
    e->key.n = hn;
    e->user = *user;
    e->created_at = created_at;
    e->uid = 0;
    s->c_handles++;
}

/* ------------------------------------------------------------------------------------------------ */
/* Follows                                                                                           */
/* ------------------------------------------------------------------------------------------------ */

void
st_reserve_edges(State *s, const pg_uuid_t *follower, uint32 n)
{
    Prof *f = prof_get(s, follower);

    f->edges = arr_reserve(s->acx, f->edges, &f->cap_edges, n, sizeof(Edge));
}

void
st_apply_follow(State *s, const pg_uuid_t *follower, const pg_uuid_t *followee, bool active, uint64 version,
                int64 updated_at)
{
    Prof *f = prof_get(s, follower);
    Prof *t = prof_get(s, followee);
    uint32 lo = 0, hi = f->n_edges;
    uint32 v32 = V32(version);
    uint32 ta = t->uid | (active ? 0x80000000u : 0);

    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (EDGE_TO(&f->edges[mid]) < t->uid)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < f->n_edges && EDGE_TO(&f->edges[lo]) == t->uid)
    {
        Edge *e = &f->edges[lo];

        if (v32 <= e->version)
            return;
        if (EDGE_ACT(e) && !active)
            f->n_active--;
        else if (!EDGE_ACT(e) && active)
            f->n_active++;
        e->to_act = ta;
        e->version = v32;
        e->updated_at = updated_at;
        return;
    }
    f->edges = arr_grow_x(s->acx, f->edges, &f->cap_edges, f->n_edges + 1, sizeof(Edge));
    memmove(f->edges + lo + 1, f->edges + lo, (f->n_edges - lo) * sizeof(Edge));
    f->edges[lo].to_act = ta;
    f->edges[lo].version = v32;
    f->edges[lo].updated_at = updated_at;
    f->n_edges++;
    if (active)
        f->n_active++;
    s->c_follows++;
}

/* ------------------------------------------------------------------------------------------------ */
/* Posts (local rows and P)                                                                          */
/* ------------------------------------------------------------------------------------------------ */

Post *
st_local_post(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->postmap), *id);

    return e ? (Post *) U2P(e->val) : NULL;
}

Post *
st_foreign_post(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->pmap), *id);

    return e ? (Post *) U2P(e->val) : NULL;
}

bool
st_tombstoned(State *s, const pg_uuid_t *post)
{
    return uumap_lookup(T_UU(s->tombmap), *post) != NULL;
}

static Post *
post_alloc(State *s, uint32 body_len, uint32 media_len)
{
    Post *p;

    if (body_len + media_len > 0xffff)
    {
        CELL_LOG("cell: post body and media exceed 64 KiB: truncating");
        body_len = Min(body_len, 0xfff0);
        media_len = Min(media_len, 0xf);
    }
    p = MemoryContextAllocZero(s->bcx, offsetof(Post, data) + (Size) body_len + media_len + 1);
    p->cap = (uint16) (body_len + media_len);
    return p;
}

static void
post_fill(Post *p, const char *body, uint32 bn, bool has_media, const char *media, uint32 mn, bool live)
{
    uint32 mlen = has_media ? mn : 0;

    if (bn + mlen > p->cap)
    {
        mlen = mlen > p->cap ? p->cap : mlen;
        bn = Min(bn, (uint32) p->cap - mlen);
    }
    p->body_len = (uint16) bn;
    p->media_len = (uint16) mlen;
    if (bn > 0)
        memcpy(p->data, body, bn);
    if (mlen > 0)
        memcpy(p->data + bn, media, mlen);
    p->flags = (uint8) ((p->flags & (PF_HAS_DELETED | PF_FOREIGN)) | (live ? PF_LIVE : 0) | (has_media ? PF_HAS_MEDIA : 0));
}

/* index of the first post of `a` with id >= below */
uint32
st_post_lower_bound(Prof *a, const pg_uuid_t *below)
{
    uint32 lo = 0, hi = a->n_posts;

    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (cell_uuid_cmp(&a->posts[mid]->id, below) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

void
st_reserve_posts(State *s, const pg_uuid_t *author, uint32 n)
{
    Prof *a = prof_get(s, author);

    a->posts = arr_reserve(s->acx, a->posts, &a->cap_posts, n, sizeof(Post *));
}

static void
prof_add_post(State *s, Prof *a, Post *p)
{
    uint32 i;

    a->posts = arr_grow_x(s->acx, a->posts, &a->cap_posts, a->n_posts + 1, sizeof(Post *));
    if (a->n_posts == 0 || cell_uuid_cmp(&a->posts[a->n_posts - 1]->id, &p->id) < 0)
        i = a->n_posts;
    else
    {
        i = st_post_lower_bound(a, &p->id);
        memmove(a->posts + i + 1, a->posts + i, (a->n_posts - i) * sizeof(Post *));
    }
    a->posts[i] = p;
    a->n_posts++;
}

static void
prof_del_post(Prof *a, const Post *p)
{
    uint32 i = st_post_lower_bound(a, &p->id);

    if (i < a->n_posts && a->posts[i] == p)
    {
        memmove(a->posts + i, a->posts + i + 1, (a->n_posts - i - 1) * sizeof(Post *));
        a->n_posts--;
    }
}

/*
 * A like count and its version (kind 12, the count fields of kinds 4 and 13, a post_counts row) are applied to a post
 * only if the version is newer than the post's: a stale count arriving late (an older snapshot, another path) can
 * never overwrite a newer one. Own and foreign posts alike. c_counts follows the rows of post_counts.
 */
static void
post_set_count(State *s, Post *p, uint32 count, uint64 version)
{
    uint32 v32 = V32(version);

    if (v32 > p->count_version || p->count_version == 0 || v32 == 0xffffffffu)
    {
        if (p->count_version == 0 && v32 > 0 && !(p->flags & PF_FOREIGN))
            s->c_counts++;
        p->like_count = count;
        p->count_version = v32;
    }
}

/* marks that arrived before their post wait in `orphans` and move into the post when it appears */
static MarkList *
orphan_list(State *s, const pg_uuid_t *post, bool create)
{
    UEnt *e = uumap_lookup(T_UU(s->orphans), *post);
    MarkList *ml;
    bool found;

    if (e)
        return (MarkList *) U2P(e->val);
    if (!create)
        return NULL;
    ml = MemoryContextAllocZero(s->cx, sizeof(MarkList));
    e = uumap_insert(T_UU(s->orphans), *post, &found);
    e->val = P2U(ml);
    return ml;
}

static void
adopt_orphan_marks(State *s, Post *p)
{
    MarkList *ml;

    if (s->n_orphans == 0)
        return;
    ml = orphan_list(s, &p->id, false);
    if (ml == NULL)
        return;
    p->marks = ml->v;
    p->n_marks = ml->n;
    p->cap_marks = ml->cap;
    uumap_delete(T_UU(s->orphans), p->id);
    pfree(ml);
    s->n_orphans--;
}

void
st_reserve_marks(State *s, const pg_uuid_t *post, uint32 n)
{
    Post *p = st_local_post(s, post);

    if (p != NULL)
        p->marks = arr_reserve(s->acx, p->marks, &p->cap_marks, n, sizeof(MarkRec));
}

void
st_apply_post(State *s, const pg_uuid_t *author, const pg_uuid_t *id, int64 ts, const char *body, uint32 bn,
              bool has_media, const char *media, uint32 mn, bool live, uint64 version, bool has_deleted,
              int64 deleted_at, uint32 like_count, uint64 count_version)
{
    UEnt *e = uumap_lookup(T_UU(s->postmap), *id);
    Post *p;

    if (e)
    {
        Post *old = (Post *) U2P(e->val);
        uint32 need = bn + (has_media ? mn : 0);

        if (V32(version) <= old->version)
        {
            post_set_count(s, old, like_count, count_version);
            return;
        }
        if (need > old->cap)
        {
            Prof *a = s->profs[old->author];

            p = post_alloc(s, bn, has_media ? mn : 0);
            {
                uint16 keep_cap = p->cap;

                *p = *old;
                p->cap = keep_cap;
            }
            prof_del_post(a, old);
            e->val = P2U(p);
            prof_add_post(s, a, p);
            pfree(old);
            old = p;
        }
        post_fill(old, body, bn, has_media, media, mn, live);
        old->version = V32(version);
        if (has_deleted)
        {
            old->flags |= PF_HAS_DELETED;
            old->deleted_at = deleted_at;
        }
        else
        {
            old->flags &= (uint8) ~PF_HAS_DELETED;
            old->deleted_at = 0;
        }
        post_set_count(s, old, like_count, count_version);
        return;
    }
    {
        Prof *a = prof_get(s, author);
        bool found;

        p = post_alloc(s, bn, has_media ? mn : 0);
        p->id = *id;
        p->author = a->uid;
        p->ts = ts;
        p->version = V32(version);
        post_fill(p, body, bn, has_media, media, mn, live);
        if (has_deleted)
        {
            p->flags |= PF_HAS_DELETED;
            p->deleted_at = deleted_at;
        }
        adopt_orphan_marks(s, p);
        e = uumap_insert(T_UU(s->postmap), *id, &found);
        e->val = P2U(p);
        prof_add_post(s, a, p);
        s->c_posts++;
        post_set_count(s, p, like_count, count_version);
    }
}

/* ---- P: min-heap by id for eviction ---- */

static inline void
heap_put(State *s, uint32 i, Post *p)
{
    s->p_heap[i] = p;
    p->hidx = i;
}

static void
heap_up(State *s, uint32 i)
{
    Post *p = s->p_heap[i];

    while (i > 0)
    {
        uint32 par = (i - 1) / 2;

        if (cell_uuid_cmp(&s->p_heap[par]->id, &p->id) <= 0)
            break;
        heap_put(s, i, s->p_heap[par]);
        i = par;
    }
    heap_put(s, i, p);
}

static void
heap_down(State *s, uint32 i)
{
    Post *p = s->p_heap[i];
    uint32 n = s->p_heap_n;

    for (;;)
    {
        uint32 c = 2 * i + 1;

        if (c >= n)
            break;
        if (c + 1 < n && cell_uuid_cmp(&s->p_heap[c + 1]->id, &s->p_heap[c]->id) < 0)
            c++;
        if (cell_uuid_cmp(&s->p_heap[c]->id, &p->id) >= 0)
            break;
        heap_put(s, i, s->p_heap[c]);
        i = c;
    }
    heap_put(s, i, p);
}

static void
heap_push(State *s, Post *p)
{
    s->p_heap = arr_grow(s->cx, s->p_heap, &s->p_heap_cap, s->p_heap_n + 1, sizeof(Post *));
    heap_put(s, s->p_heap_n, p);
    s->p_heap_n++;
    heap_up(s, p->hidx);
}

static void
heap_remove(State *s, Post *p)
{
    uint32 i = p->hidx;
    Post *last = s->p_heap[--s->p_heap_n];

    if (last != p)
    {
        heap_put(s, i, last);
        heap_down(s, i);
        heap_up(s, last->hidx);
    }
}

static void
p_remove(State *s, Post *p)
{
    Prof *a = s->profs[p->author];

    heap_remove(s, p);
    uumap_delete(T_UU(s->pmap), p->id);
    prof_del_post(a, p);
    s->p_bytes -= P_SIZE(p);
    s->p_count--;
    pfree(p);
}

static void
p_evict(State *s)
{
    bool evicted = false;

    while (s->p_bytes > s->p_budget && s->p_heap_n > 0)
    {
        Post *v = s->p_heap[0];

        s->last_evicted = v->id;
        p_remove(s, v);
        s->p_evicted++;
        evicted = true;
    }
    if (evicted)
    {
        s->has_horizon = true;
        if (s->p_heap_n > 0)
            s->horizon = s->p_heap[0]->id;
        else
        {
            s->horizon = s->last_evicted;
            uuid_succ(&s->horizon);
        }
    }
}

/* test hook: the budget is a postmaster setting; a test that changes it makes the change take effect like the next insert */
void
st_p_enforce_budget(State *s)
{
    p_evict(s);
}

void
st_apply_foreign_post(State *s, const pg_uuid_t *author, const pg_uuid_t *id, int64 ts, const char *body,
                      uint32 bn, bool has_media, const char *media, uint32 mn, bool live, uint64 version,
                      uint32 like_count, uint64 count_version)
{
    UEnt *e = uumap_lookup(T_UU(s->pmap), *id);
    Prof *a;
    Post *p;
    bool found;

    if (!live)
    {
        if (e)
            p_remove(s, (Post *) U2P(e->val));
        return;
    }
    if (e)
    {
        post_set_count(s, (Post *) U2P(e->val), like_count, count_version);     /* a re-sent post refreshes its count */
        return;
    }
    if (uumap_lookup(T_UU(s->postmap), *id))
        return;
    if (s->has_horizon && cell_uuid_cmp(id, &s->horizon) < 0)
        return;
    a = prof_get(s, author);
    p = post_alloc(s, bn, has_media ? mn : 0);
    p->id = *id;
    p->author = a->uid;
    p->ts = ts;
    p->version = V32(version);
    post_fill(p, body, bn, has_media, media, mn, true);
    p->flags |= PF_FOREIGN;
    post_set_count(s, p, like_count, count_version);
    e = uumap_insert(T_UU(s->pmap), *id, &found);
    e->val = P2U(p);
    prof_add_post(s, a, p);
    heap_push(s, p);
    s->p_bytes += P_SIZE(p);
    s->p_count++;
    p_evict(s);
}

void
st_apply_count(State *s, const pg_uuid_t *post_author, const pg_uuid_t *post, uint32 count, uint64 version)
{
    Post *p = st_local_post(s, post);

    if (p == NULL)
        p = st_foreign_post(s, post);
    if (p == NULL)
        return;                 /* the post's own effect or sync carries its count */
    post_set_count(s, p, count, version);
}

void
st_drop_p(State *s)
{
    for (uint32 i = 0; i < s->n_profs; i++)
    {
        Prof *p = s->profs[i];

        if (p->n_posts > 0 && (p->posts[0]->flags & PF_FOREIGN))
        {
            for (uint32 j = 0; j < p->n_posts; j++)
                pfree(p->posts[j]);
            p->n_posts = 0;
        }
    }
    uumap_reset(T_UU(s->pmap));
    s->p_heap_n = 0;
    s->p_bytes = 0;
    s->p_count = 0;
    s->has_horizon = false;
    memset(&s->horizon, 0, sizeof(s->horizon));
}

/* ------------------------------------------------------------------------------------------------ */
/* Likes, like marks, blocks, tombstones                                                             */
/* ------------------------------------------------------------------------------------------------ */

static uint32
like_lower_bound(const Prof *p, const pg_uuid_t *post)
{
    uint32 lo = 0, hi = p->n_likes;

    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (cell_uuid_cmp(&p->likes[mid].post, post) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

void
st_reserve_likes(State *s, const pg_uuid_t *user, uint32 n)
{
    Prof *u = prof_get(s, user);

    u->likes = arr_reserve(s->acx, u->likes, &u->cap_likes, n, sizeof(LikeRec));
}

void
st_apply_like(State *s, const pg_uuid_t *user, const pg_uuid_t *post_author, const pg_uuid_t *post, bool active,
              uint64 version, int64 updated_at)
{
    Prof *u = prof_get(s, user);
    uint32 i = like_lower_bound(u, post);
    uint32 v32 = V32(version);

    if (i < u->n_likes && cell_uuid_cmp(&u->likes[i].post, post) == 0)
    {
        LikeRec *r = &u->likes[i];

        if (v32 <= r->version)
            return;
        if (r->active && !active)
            u->n_liked--;
        else if (!r->active && active)
            u->n_liked++;
        r->active = active;
        r->version = v32;
        r->updated_at = updated_at;
        return;
    }
    u->likes = arr_grow_x(s->acx, u->likes, &u->cap_likes, u->n_likes + 1, sizeof(LikeRec));
    memmove(u->likes + i + 1, u->likes + i, (u->n_likes - i) * sizeof(LikeRec));
    u->likes[i].post = *post;
    u->likes[i].active = active;
    u->likes[i].version = v32;
    u->likes[i].updated_at = updated_at;
    u->n_likes++;
    if (active)
        u->n_liked++;
    s->c_likes++;
}

void
st_apply_mark(State *s, const pg_uuid_t *post_author, const pg_uuid_t *post, const pg_uuid_t *liker, bool active,
              uint64 edge_version)
{
    Post *p = st_local_post(s, post);
    MarkList *ol = NULL;
    MarkRec **vp;
    uint32 *np, *cp, lo, hi, v32 = V32(edge_version);
    MarkRec *r;

    if (p != NULL)
    {
        vp = &p->marks;
        np = &p->n_marks;
        cp = &p->cap_marks;
    }
    else
    {
        if (orphan_list(s, post, false) == NULL)
            s->n_orphans++;
        ol = orphan_list(s, post, true);
        vp = &ol->v;
        np = &ol->n;
        cp = &ol->cap;
    }
    lo = 0;
    hi = *np;
    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (cell_uuid_cmp(&(*vp)[mid].liker, liker) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < *np && cell_uuid_cmp(&(*vp)[lo].liker, liker) == 0)
    {
        r = &(*vp)[lo];
        if (v32 <= r->version)
            return;
        r->version = v32;
        r->active = active;
        return;
    }
    *vp = arr_grow_x(s->acx, *vp, cp, *np + 1, sizeof(MarkRec));
    memmove(*vp + lo + 1, *vp + lo, (*np - lo) * sizeof(MarkRec));
    r = &(*vp)[lo];
    r->liker = *liker;
    r->version = v32;
    r->active = active;
    (*np)++;
    s->c_marks++;
}

void
st_apply_block(State *s, const pg_uuid_t *lo, const pg_uuid_t *hi, bool lo_blocks_hi, bool hi_blocks_lo,
               uint64 version)
{
    const pg_uuid_t *l = lo, *h = hi;
    Prof *a, *b;
    U32Pair k;
    BlkEnt *e;
    bool found, blocked;

    if (cell_uuid_cmp(lo, hi) > 0)
    {
        bool t = lo_blocks_hi;

        l = hi;
        h = lo;
        lo_blocks_hi = hi_blocks_lo;
        hi_blocks_lo = t;
    }
    else if (cell_uuid_cmp(lo, hi) == 0)
        return;
    a = prof_get(s, l);
    b = prof_get(s, h);
    k.a = a->uid;
    k.b = b->uid;
    e = blktab_insert((blktab_hash *) s->blkmap, k, &found);
    if (found && version <= e->version)
        return;
    if (!found)
        s->c_blocks++;
    e->version = version;
    e->lo_blocks_hi = lo_blocks_hi;
    e->hi_blocks_lo = hi_blocks_lo;
    blocked = lo_blocks_hi || hi_blocks_lo;
    prof_blocked_set(s, a, b->uid, blocked);
    prof_blocked_set(s, b, a->uid, blocked);
}

void
st_apply_tombstone(State *s, const pg_uuid_t *post_author, const pg_uuid_t *post)
{
    Prof *a = prof_get(s, post_author);
    UEnt *e;
    bool found;

    e = uumap_insert(T_UU(s->tombmap), *post, &found);
    if (found)
        return;
    e->val = a->uid;
    s->c_tombs++;
}

/* ------------------------------------------------------------------------------------------------ */
/* Comments                                                                                          */
/* ------------------------------------------------------------------------------------------------ */

Comment *
st_comment(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->cmap), *id);
    Comment *c;

    if (!e)
        return NULL;
    c = s->comments[e->val];
    return c->known ? c : NULL;
}

uint32
st_comment_index(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->cmap), *id);

    return (e && s->comments[e->val]->known) ? (uint32) e->val : CIDX_NONE;
}

TopList *
st_top_list(State *s, const pg_uuid_t *post)
{
    UEnt *e = uumap_lookup(T_UU(s->topmap), *post);

    return e ? (TopList *) U2P(e->val) : NULL;
}

static uint32
comment_slot(State *s, const pg_uuid_t *id)
{
    UEnt *e = uumap_lookup(T_UU(s->cmap), *id);
    Comment *c;
    bool found;

    if (e)
        return (uint32) e->val;
    c = MemoryContextAllocZero(s->bcx, sizeof(Comment));
    c->id = *id;
    c->parent = CIDX_NONE;
    s->comments = arr_grow(s->cx, s->comments, &s->cap_comments, s->n_comments + 1, sizeof(Comment *));
    s->comments[s->n_comments] = c;
    e = uumap_insert(T_UU(s->cmap), *id, &found);
    e->val = s->n_comments;
    return s->n_comments++;
}

/* insert comment index `ci` into a list sorted by comment uuid */
static void
cidx_insert(State *s, uint32 **v, uint32 *n, uint32 *cap, uint32 ci)
{
    uint32 lo = 0, hi = *n;
    const pg_uuid_t *id = &s->comments[ci]->id;

    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (cell_uuid_cmp(&s->comments[(*v)[mid]]->id, id) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < *n && (*v)[lo] == ci)
        return;
    *v = arr_grow(s->cx, *v, cap, *n + 1, sizeof(uint32));
    memmove(*v + lo + 1, *v + lo, (*n - lo) * sizeof(uint32));
    (*v)[lo] = ci;
    (*n)++;
}

void
st_apply_comment(State *s, const pg_uuid_t *root, const pg_uuid_t *id, const pg_uuid_t *post_author,
                 const pg_uuid_t *post, const pg_uuid_t *author, bool has_parent, const pg_uuid_t *parent,
                 uint8 depth, const char *body, uint32 bn, bool live, uint64 version, int64 created_at)
{
    uint32 ci = comment_slot(s, id);
    Comment *c = s->comments[ci];
    Prof *a;

    if (c->known)
    {
        if (version > c->version)
        {
            c->live = live;
            if (bn != c->body_len || memcmp(body, c->body, bn) != 0)
            {
                pfree(c->body);
                c->body = str_dup(s->bcx, body, bn);
                c->body_len = bn;
            }
            c->version = version;
        }
        return;
    }
    a = prof_get(s, author);
    c->known = 1;
    c->root = *root;
    c->post = *post;
    c->post_author = *post_author;
    c->author = a->uid;
    c->depth = depth;
    c->live = live;
    c->version = version;
    c->created_at = created_at;
    c->has_parent = has_parent;
    c->body = str_dup(s->bcx, body, bn);
    c->body_len = bn;
    s->c_comments++;
    if (has_parent)
    {
        uint32 pi = comment_slot(s, parent);
        Comment *pc = s->comments[pi];

        c->parent = pi;
        cidx_insert(s, &pc->kids, &pc->n_kids, &pc->cap_kids, ci);
    }
    else
    {
        UEnt *e = uumap_lookup(T_UU(s->topmap), *post);
        TopList *t;
        bool found;

        if (e == NULL)
        {
            t = MemoryContextAllocZero(s->cx, sizeof(TopList));
            e = uumap_insert(T_UU(s->topmap), *post, &found);
            e->val = P2U(t);
        }
        else
            t = (TopList *) U2P(e->val);
        cidx_insert(s, &t->v, &t->n, &t->cap, ci);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Requests                                                                                          */
/* ------------------------------------------------------------------------------------------------ */

/* action / outcome strings are interned; a request record keeps the 8-bit index */
static uint8
intern_id(State *s, const char *p, uint32 n)
{
    for (uint32 i = 0; i < s->n_interned; i++)
        if (strlen(s->interned[i]) == n && memcmp(s->interned[i], p, n) == 0)
            return (uint8) i;
    if (s->interned == NULL)
        s->interned = MemoryContextAlloc(s->cx, sizeof(char *) * 256);
    if (s->n_interned < 256)
    {
        s->interned[s->n_interned] = str_dup(s->cx, p, n);
        return (uint8) s->n_interned++;
    }
    CELL_LOG("cell: more than 256 distinct action/outcome strings; recording \"%s\" as \"%s\"", p, s->interned[255]);
    return 255;
}

/* an active like mark by `liker` on local post `post` (the post's group keeps every liker's mark) */
bool
st_mark_active(State *s, const pg_uuid_t *post, const pg_uuid_t *liker)
{
    const Post *p = st_local_post(s, post);
    uint32 lo = 0, hi;

    if (p == NULL)
        return false;
    hi = p->n_marks;
    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (cell_uuid_cmp(&p->marks[mid].liker, liker) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < p->n_marks && cell_uuid_cmp(&p->marks[lo].liker, liker) == 0 && p->marks[lo].active;
}

/*
 * Requests live in a compact arena (1 MiB blocks of 8-byte units) with an open-addressing index of 32-bit
 * references: about 6 bytes of index plus the record itself per request.
 *   ReqRec | hash (32 bytes, if has_hash) | result bytes | NUL    (padded to 8)
 */
#define REQ_BLOCK_BYTES (1u << 20)
#define REQ_UNIT_BITS 17
#define REQ_UNIT_MASK ((1u << REQ_UNIT_BITS) - 1)

static inline ReqRec *
req_at(State *s, uint32 ref)
{
    ref--;
    return (ReqRec *) (s->req_blocks[ref >> REQ_UNIT_BITS] + ((size_t) (ref & REQ_UNIT_MASK) << 3));
}

static inline uint32
req_hash(const pg_uuid_t *actor, const pg_uuid_t *key)
{
    PairKey k;

    k.a = *actor;
    k.b = *key;
    return hash_pair(&k);
}

/* slot holding the record for (actor, key), or the empty slot where it would go */
static uint32
req_probe(State *s, const pg_uuid_t *actor, const pg_uuid_t *key)
{
    uint32 mask = s->req_nslots - 1;
    uint32 i = req_hash(actor, key) & mask;

    for (;;)
    {
        uint32 ref = s->req_slots[i];

        if (ref == 0)
            return i;
        {
            const ReqRec *r = req_at(s, ref);

            if (memcmp(&r->actor, actor, UUID_LEN) == 0 && memcmp(&r->key, key, UUID_LEN) == 0)
                return i;
        }
        i = (i + 1) & mask;
    }
}

static void
req_grow(State *s)
{
    uint32 old_n = s->req_nslots, new_n = old_n ? old_n * 2 : 1024;
    uint32 *old = s->req_slots;

    s->req_slots = MemoryContextAllocExtended(s->cx, (Size) new_n * sizeof(uint32), MCXT_ALLOC_HUGE | MCXT_ALLOC_ZERO);
    s->req_nslots = new_n;
    for (uint32 i = 0; i < old_n; i++)
        if (old[i] != 0)
        {
            const ReqRec *r = req_at(s, old[i]);
            uint32 j = req_hash(&r->actor, &r->key) & (new_n - 1);

            while (s->req_slots[j] != 0)
                j = (j + 1) & (new_n - 1);
            s->req_slots[j] = old[i];
        }
    if (old)
        pfree(old);
}

/* a view of the stored request */
bool
st_request(State *s, const pg_uuid_t *actor, const pg_uuid_t *key, ReqView *out)
{
    uint32 slot, ref;
    const ReqRec *r;
    const char *p;

    if (s->req_nslots == 0)
        return false;
    slot = req_probe(s, actor, key);
    ref = s->req_slots[slot];
    if (ref == 0)
        return false;
    r = req_at(s, ref);
    p = (const char *) (r + 1);
    out->created_at = r->created_at;
    out->action = s->interned[r->action_id];
    out->outcome = s->interned[r->outcome_id];
    out->hash = NULL;
    if (r->has_hash)
    {
        out->hash = (const uint8 *) p;
        p += 32;
    }
    out->result = p;
    out->result_len = r->result_len;
    return true;
}

void
st_apply_request(State *s, const pg_uuid_t *actor, const pg_uuid_t *key, const char *action, uint32 an,
                 bool has_hash, const uint8 *hash, const char *outcome, uint32 on, const char *result,
                 uint32 rn, int64 created_at)
{
    uint32 slot, ref;
    size_t size;
    ReqRec *r;
    char *p;

    if (s->req_nslots == 0 || (uint64) (s->c_requests + 1) * 10 > (uint64) s->req_nslots * 7)
        req_grow(s);
    slot = req_probe(s, actor, key);
    if (s->req_slots[slot] != 0)
        return;                                         /* insert-if-absent */
    if (rn > REQ_BLOCK_BYTES / 2)
        rn = REQ_BLOCK_BYTES / 2;
    size = (sizeof(ReqRec) + (has_hash ? 32 : 0) + rn + 1 + 7) & ~(size_t) 7;
    if (s->req_nblocks == 0 || s->req_used + size > REQ_BLOCK_BYTES)
    {
        if (s->req_nblocks == s->req_capblocks)
            s->req_blocks = arr_grow(s->cx, s->req_blocks, &s->req_capblocks, s->req_nblocks + 1, sizeof(char *));
        s->req_blocks[s->req_nblocks++] = MemoryContextAlloc(s->bcx, REQ_BLOCK_BYTES);
        s->req_used = 0;
    }
    ref = ((s->req_nblocks - 1) << REQ_UNIT_BITS) + (s->req_used >> 3) + 1;
    r = (ReqRec *) (s->req_blocks[s->req_nblocks - 1] + s->req_used);
    s->req_used += (uint32) size;
    r->actor = *actor;
    r->key = *key;
    r->created_at = created_at;
    r->result_len = rn;
    r->action_id = intern_id(s, action, an);
    r->outcome_id = intern_id(s, outcome, on);
    r->has_hash = has_hash;
    r->pad = 0;
    p = (char *) (r + 1);
    if (has_hash)
    {
        memcpy(p, hash, 32);
        p += 32;
    }
    memcpy(p, result, rn);
    p[rn] = '\0';
    s->req_slots[slot] = ref;
    s->c_requests++;
}

bool
state_request_lookup(State *s, const pg_uuid_t *actor, const pg_uuid_t *key, const char **outcome,
                     const char **result_json, const char **hash32)
{
    ReqView v;

    if (!st_request(s, actor, key, &v))
        return false;
    if (outcome)
        *outcome = v.outcome;
    if (result_json)
        *result_json = v.result;
    if (hash32)
        *hash32 = (const char *) v.hash;
    return true;
}

/* ------------------------------------------------------------------------------------------------ */
/* Construction                                                                                      */
/* ------------------------------------------------------------------------------------------------ */

State *
state_new(void)
{
    MemoryContext cx = AllocSetContextCreate(TopMemoryContext, "cell state", ALLOCSET_DEFAULT_SIZES);
    MemoryContext bcx = GenerationContextCreate(cx, "cell state bulk", 0, 64 * 1024, 4 * 1024 * 1024);
    MemoryContext acx = GenerationContextCreate(cx, "cell state arrays", 0, 64 * 1024, 1024 * 1024);
    State *s = MemoryContextAllocZero(cx, sizeof(State));

    s->cx = cx;
    s->bcx = bcx;
    s->acx = acx;
    s->uidmap = uumap_create(cx, 1024, NULL);
    s->s_handles = strtab_create(cx, 1024, NULL);
    s->own_handles = strtab_create(cx, 1024, NULL);
    s->postmap = uumap_create(cx, 1024, NULL);
    s->pmap = uumap_create(cx, 1024, NULL);
    s->orphans = uumap_create(cx, 16, NULL);
    s->blkmap = blktab_create(cx, 256, NULL);
    s->tombmap = uumap_create(cx, 256, NULL);
    s->cmap = uumap_create(cx, 256, NULL);
    s->topmap = uumap_create(cx, 256, NULL);
    s->p_budget = (uint64) cell_p_budget_mb * 1024 * 1024;
    return s;
}

void
state_free(State *s)
{
    if (s != NULL)
        MemoryContextDelete(s->cx);     /* also deletes the bulk context */
}

/* ------------------------------------------------------------------------------------------------ */
/* Applying an effect batch                                                                          */
/* ------------------------------------------------------------------------------------------------ */

static void
rd_hash32(Rd *r, uint8 out[32])
{
    if (r->err || (size_t) (r->end - r->p) < 32)
    {
        r->err = true;
        memset(out, 0, 32);
        return;
    }
    memcpy(out, r->p, 32);
    r->p += 32;
}

static void
apply_effect(State *s, uint8 kind, Rd *e)
{
    switch (kind)
    {
        case EF_USER:
            {
                pg_uuid_t id;
                uint32 hn, dn;
                const char *h, *d;
                bool active, has_del;
                uint64 version;
                int64 created, deleted;

                rd_uuid(e, &id);
                h = rd_str(e, &hn);
                d = rd_str(e, &dn);
                active = rd_u8(e) != 0;
                version = rd_u64(e);
                created = rd_i64(e);
                has_del = rd_u8(e) != 0;
                deleted = rd_i64(e);
                if (!e->err)
                    st_apply_user(s, &id, h, hn, d, dn, active, version, created, has_del, deleted);
                break;
            }
        case EF_HANDLE:
            {
                pg_uuid_t user;
                uint32 hn;
                const char *h = rd_str(e, &hn);
                int64 created;

                rd_uuid(e, &user);
                created = rd_i64(e);
                if (!e->err)
                    st_apply_handle(s, h, hn, &user, created);
                break;
            }
        case EF_FOLLOW:
            {
                pg_uuid_t a, b;
                bool active;
                uint64 version;
                int64 upd;

                rd_uuid(e, &a);
                rd_uuid(e, &b);
                active = rd_u8(e) != 0;
                version = rd_u64(e);
                upd = rd_i64(e);
                if (!e->err)
                    st_apply_follow(s, &a, &b, active, version, upd);
                break;
            }
        case EF_POST:
        case EF_FOREIGN_POST:
            {
                pg_uuid_t author, id;
                int64 ts, deleted;
                uint32 bn, mn;
                const char *body, *media;
                bool has_media, live, has_del;
                uint64 version, cver;
                uint32 cnt;

                rd_uuid(e, &author);
                rd_uuid(e, &id);
                ts = rd_i64(e);
                body = rd_str(e, &bn);
                has_media = rd_u8(e) != 0;
                media = rd_str(e, &mn);
                live = rd_u8(e) != 0;
                version = rd_u64(e);
                has_del = rd_u8(e) != 0;
                deleted = rd_i64(e);
                cnt = rd_u32(e);
                cver = rd_u64(e);
                if (e->err)
                    break;
                if (kind == EF_POST)
                    st_apply_post(s, &author, &id, ts, body, bn, has_media, media, mn, live, version, has_del, deleted,
                                  cnt, cver);
                else
                    st_apply_foreign_post(s, &author, &id, ts, body, bn, has_media, media, mn, live, version, cnt, cver);
                break;
            }
        case EF_LIKE:
            {
                pg_uuid_t user, pa, post;
                bool active;
                uint64 version;
                int64 upd;

                rd_uuid(e, &user);
                rd_uuid(e, &pa);
                rd_uuid(e, &post);
                active = rd_u8(e) != 0;
                version = rd_u64(e);
                upd = rd_i64(e);
                if (!e->err)
                    st_apply_like(s, &user, &pa, &post, active, version, upd);
                break;
            }
        case EF_BLOCK:
            {
                pg_uuid_t lo, hi;
                bool a, b;
                uint64 version;

                rd_uuid(e, &lo);
                rd_uuid(e, &hi);
                a = rd_u8(e) != 0;
                b = rd_u8(e) != 0;
                version = rd_u64(e);
                (void) rd_i64(e);       /* updated_at: not kept (s_blocks has no such column) */
                if (!e->err)
                    st_apply_block(s, &lo, &hi, a, b, version);
                break;
            }
        case EF_COMMENT:
            {
                pg_uuid_t root, id, pa, post, author, parent;
                bool has_parent, live;
                uint8 depth;
                uint32 bn;
                const char *body;
                uint64 version;
                int64 created;

                rd_uuid(e, &root);
                rd_uuid(e, &id);
                rd_uuid(e, &pa);
                rd_uuid(e, &post);
                rd_uuid(e, &author);
                has_parent = rd_u8(e) != 0;
                rd_uuid(e, &parent);
                depth = rd_u8(e);
                body = rd_str(e, &bn);
                live = rd_u8(e) != 0;
                version = rd_u64(e);
                created = rd_i64(e);
                if (!e->err)
                    st_apply_comment(s, &root, &id, &pa, &post, &author, has_parent, &parent, depth, body, bn, live,
                                     version, created);
                break;
            }
        case EF_REQUEST:
            {
                pg_uuid_t actor, key;
                uint32 an, on, rn;
                const char *action, *outcome, *result;
                bool has_hash;
                uint8 hash[32];
                int64 created;

                rd_uuid(e, &actor);
                rd_uuid(e, &key);
                action = rd_str(e, &an);
                has_hash = rd_u8(e) != 0;
                rd_hash32(e, hash);
                outcome = rd_str(e, &on);
                result = rd_str(e, &rn);
                created = rd_i64(e);
                if (!e->err)
                    st_apply_request(s, &actor, &key, action, an, has_hash, hash, outcome, on, result, rn, created);
                break;
            }
        case EF_LIKE_MARK:
            {
                pg_uuid_t pa, post, liker;
                bool active;
                uint64 version;

                rd_uuid(e, &pa);
                rd_uuid(e, &post);
                rd_uuid(e, &liker);
                active = rd_u8(e) != 0;
                version = rd_u64(e);
                if (!e->err)
                    st_apply_mark(s, &pa, &post, &liker, active, version);
                break;
            }
        case EF_PROFILE:
            {
                pg_uuid_t id;
                uint32 hn, dn;
                const char *h, *d;
                bool active;
                uint64 version;

                rd_uuid(e, &id);
                h = rd_str(e, &hn);
                d = rd_str(e, &dn);
                active = rd_u8(e) != 0;
                version = rd_u64(e);
                if (!e->err)
                    st_apply_profile(s, &id, h, hn, d, dn, active, version);
                break;
            }
        case EF_TOMBSTONE:
            {
                pg_uuid_t pa, post;

                rd_uuid(e, &pa);
                rd_uuid(e, &post);
                if (!e->err)
                    st_apply_tombstone(s, &pa, &post);
                break;
            }
        case EF_COUNT:
            {
                pg_uuid_t pa, post;
                uint32 n;
                uint64 ver;

                rd_uuid(e, &pa);
                rd_uuid(e, &post);
                n = rd_u32(e);
                ver = rd_u64(e);
                if (!e->err)
                    st_apply_count(s, &pa, &post, n, ver);
                break;
            }
        default:
            e->err = true;      /* unknown kind: skipped (counted) */
            break;
    }
}

void
state_apply_batch(State *s, const char *batch, uint32 len)
{
    Rd r;
    uint32 count;

    rd_init(&r, batch, len);
    count = rd_u32(&r);
    for (uint32 i = 0; i < count && !r.err; i++)
    {
        uint8 kind = rd_u8(&r);
        uint32 elen = rd_u32(&r);
        Rd e;

        if (r.err || (size_t) (r.end - r.p) < elen)
        {
            s->skipped++;
            break;
        }
        rd_init(&e, r.p, elen);
        r.p += elen;
        apply_effect(s, kind, &e);
        if (e.err)
            s->skipped++;
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Canonical hash                                                                                    */
/* ------------------------------------------------------------------------------------------------ */

typedef struct HW {
    Sha256 *sha;
    uint32 n;
    bool log;               /* log the running digest before every section (verify diagnostics) */
    uint8 buf[8192];
} HW;

static void
hw_flush(HW *h)
{
    sha256_update(h->sha, h->buf, h->n);
    h->n = 0;
}

static void
hw_put(HW *h, const void *p, size_t n)
{
    if (n >= sizeof(h->buf))
    {
        hw_flush(h);
        sha256_update(h->sha, p, n);
        return;
    }
    if (h->n + n > sizeof(h->buf))
        hw_flush(h);
    memcpy(h->buf + h->n, p, n);
    h->n += (uint32) n;
}

static void
hw_u8(HW *h, uint8 v)
{
    hw_put(h, &v, 1);
}

static void
hw_u64(HW *h, uint64 v)
{
    uint8 t[8];

    for (int i = 0; i < 8; i++)
        t[i] = (uint8) (v >> (56 - 8 * i));
    hw_put(h, t, 8);
}

static void
hw_uuid(HW *h, const pg_uuid_t *u)
{
    hw_put(h, u->data, UUID_LEN);
}

static void
hw_str(HW *h, const char *p, uint32 n)
{
    hw_u64(h, n);
    hw_put(h, p, n);
}

static void
hw_coll(HW *h, const char *name, uint64 count)
{
#ifndef CELL_STANDALONE
    if (h->log)
    {
        char hx[65];

        hw_flush(h);
        sha256_peek(h->sha, hx);
        elog(LOG, "cell hash: before %s (%llu rows) the digest is %.16s", name, (unsigned long long) count, hx);
    }
#endif
    hw_str(h, name, (uint32) strlen(name));
    hw_u64(h, count);
}

static int
cmp_prof_ptr(const void *a, const void *b)
{
    return cell_uuid_cmp(&(*(Prof *const *) a)->id, &(*(Prof *const *) b)->id);
}

typedef struct EdgeRef {
    const pg_uuid_t *to;
    const Edge *e;
} EdgeRef;

static int
cmp_edge_ref(const void *a, const void *b)
{
    return cell_uuid_cmp(((const EdgeRef *) a)->to, ((const EdgeRef *) b)->to);
}

static int
cmp_uuid_ptr(const void *a, const void *b)
{
    return cell_uuid_cmp(*(const pg_uuid_t *const *) a, *(const pg_uuid_t *const *) b);
}

static int
cmp_str_ent(const void *a, const void *b)
{
    const StrEnt *x = *(const StrEnt *const *) a, *y = *(const StrEnt *const *) b;
    uint32 n = Min(x->key.n, y->key.n);
    int c = memcmp(x->key.p, y->key.p, n);

    if (c != 0)
        return c;
    return (x->key.n > y->key.n) - (x->key.n < y->key.n);
}

/* Post, Comment: the id is the first member */
static int
cmp_first_uuid(const void *a, const void *b)
{
    return cell_uuid_cmp(*(const pg_uuid_t *const *) a, *(const pg_uuid_t *const *) b);
}

typedef struct TombRef {
    pg_uuid_t post;
    pg_uuid_t author;
} TombRef;

static int
cmp_tomb(const void *a, const void *b)
{
    return cell_uuid_cmp(&((const TombRef *) a)->post, &((const TombRef *) b)->post);
}

typedef struct BlkRef {
    pg_uuid_t lo, hi;
    uint8 a, b;
    uint64 version;
} BlkRef;

/* array of structs whose first member is the uuid */
static int
cmp_first_uuid_val(const void *a, const void *b)
{
    return cell_uuid_cmp((const pg_uuid_t *) a, (const pg_uuid_t *) b);
}

static int
cmp_req_ptr(const void *a, const void *b)
{
    return memcmp(*(ReqRec *const *) a, *(ReqRec *const *) b, 2 * UUID_LEN);
}

static int
cmp_blk(const void *a, const void *b)
{
    const BlkRef *x = a, *y = b;
    int c = cell_uuid_cmp(&x->lo, &y->lo);

    return c != 0 ? c : cell_uuid_cmp(&x->hi, &y->hi);
}

void
state_hash(State *s, char hex[65])
{
    HW *h = palloc(sizeof(HW));
    Prof **sorted = palloc(sizeof(Prof *) * (s->n_profs + 1));
    uint32 n_sorted = 0;
    uint8 digest[32];

    h->sha = sha256_new();
    h->n = 0;
    h->log = true;
    for (uint32 i = 0; i < s->n_profs; i++)
        sorted[n_sorted++] = s->profs[i];
    qsort(sorted, n_sorted, sizeof(Prof *), cmp_prof_ptr);

    /* users (own shard) */
    hw_coll(h, "users", s->c_users);
    for (uint32 i = 0; i < n_sorted; i++)
    {
        OwnUser *o = sorted[i]->own;

        if (o == NULL)
            continue;
        hw_uuid(h, &sorted[i]->id);
        hw_str(h, o->handle, o->handle_len);
        hw_str(h, o->dname, o->dname_len);
        hw_u8(h, o->active);
        hw_u64(h, o->version);
        hw_u64(h, (uint64) o->created_at);
        hw_u8(h, o->has_deleted);
        hw_u64(h, (uint64) o->deleted_at);
    }

    /* handles */
    {
        StrEnt **hs = palloc(sizeof(StrEnt *) * (s->c_handles + 1));
        uint32 n = 0;
        strtab_iterator it;
        StrEnt *e;

        strtab_start_iterate((strtab_hash *) s->own_handles, &it);
        while ((e = strtab_iterate((strtab_hash *) s->own_handles, &it)) != NULL)
            hs[n++] = e;
        qsort(hs, n, sizeof(StrEnt *), cmp_str_ent);
        hw_coll(h, "handles", n);
        for (uint32 i = 0; i < n; i++)
        {
            hw_str(h, hs[i]->key.p, hs[i]->key.n);
            hw_uuid(h, &hs[i]->user);
            hw_u64(h, (uint64) hs[i]->created_at);
        }
        pfree(hs);
    }

    /* follows, with the per-user active count */
    {
        uint32 maxe = 0;
        EdgeRef *refs;

        for (uint32 i = 0; i < s->n_profs; i++)
            maxe = Max(maxe, s->profs[i]->n_edges);
        refs = palloc(sizeof(EdgeRef) * (maxe + 1));
        hw_coll(h, "follows", s->c_follows);
        for (uint32 i = 0; i < n_sorted; i++)
        {
            Prof *p = sorted[i];

            if (p->n_edges == 0)
                continue;
            for (uint32 j = 0; j < p->n_edges; j++)
            {
                refs[j].to = &s->profs[EDGE_TO(&p->edges[j])]->id;
                refs[j].e = &p->edges[j];
            }
            qsort(refs, p->n_edges, sizeof(EdgeRef), cmp_edge_ref);
            hw_uuid(h, &p->id);
            hw_u64(h, p->n_edges);
            hw_u64(h, p->n_active);
            for (uint32 j = 0; j < p->n_edges; j++)
            {
                hw_uuid(h, refs[j].to);
                hw_u8(h, (uint8) EDGE_ACT(refs[j].e));
                hw_u64(h, refs[j].e->version);
                hw_u64(h, (uint64) refs[j].e->updated_at);
            }
        }
        pfree(refs);
    }

    /* posts (local rows) */
    {
        Post **ps = palloc(sizeof(Post *) * (s->c_posts + 1));
        uint32 n = 0;
        uumap_iterator it;
        UEnt *e;

        uumap_start_iterate(T_UU(s->postmap), &it);
        while ((e = uumap_iterate(T_UU(s->postmap), &it)) != NULL)
            ps[n++] = (Post *) U2P(e->val);
        qsort(ps, n, sizeof(Post *), cmp_first_uuid);
        hw_coll(h, "posts", n);
        for (uint32 i = 0; i < n; i++)
        {
            Post *p = ps[i];

            hw_uuid(h, &s->profs[p->author]->id);
            hw_uuid(h, &p->id);
            hw_u64(h, (uint64) p->ts);
            hw_str(h, POST_BODY(p), p->body_len);
            hw_u8(h, (p->flags & PF_HAS_MEDIA) != 0);
            hw_str(h, POST_MEDIA(p), p->media_len);
            hw_u8(h, POST_LIVE(p));
            hw_u64(h, p->version);
            hw_u8(h, (p->flags & PF_HAS_DELETED) != 0);
            hw_u64(h, (uint64) p->deleted_at);
        }

        /* post_counts: the own posts that have a count row (count_version > 0), by post id */
        {
            uint32 nc = 0;

            for (uint32 i = 0; i < n; i++)
                if (ps[i]->count_version > 0)
                    nc++;
            hw_coll(h, "post_counts", nc);
            for (uint32 i = 0; i < n; i++)
            {
                Post *p = ps[i];

                if (p->count_version == 0)
                    continue;
                hw_uuid(h, &p->id);
                hw_u64(h, p->like_count);
                hw_u64(h, p->count_version);
            }
        }
        pfree(ps);
    }

    /* likes */
    hw_coll(h, "likes", s->c_likes);
    for (uint32 i = 0; i < n_sorted; i++)
    {
        Prof *p = sorted[i];

        if (p->n_likes == 0)
            continue;
        hw_uuid(h, &p->id);
        hw_u64(h, p->n_likes);
        hw_u64(h, p->n_liked);
        for (uint32 j = 0; j < p->n_likes; j++)
        {
            hw_uuid(h, &p->likes[j].post);
            hw_u8(h, (uint8) p->likes[j].active);
            hw_u64(h, p->likes[j].version);
            hw_u64(h, (uint64) p->likes[j].updated_at);
        }
    }

    /* like marks, by (post, liker): the marks of local posts, and any that still wait for their post */
    {
        typedef struct MRef {
            pg_uuid_t post;
            const MarkRec *v;
            uint32 n;
        } MRef;
        MRef *ms = palloc(sizeof(MRef) * (s->c_posts + s->n_orphans + 1));
        uint32 n = 0;
        uumap_iterator it;
        UEnt *e;
        uint64 total = 0;

        uumap_start_iterate(T_UU(s->postmap), &it);
        while ((e = uumap_iterate(T_UU(s->postmap), &it)) != NULL)
        {
            const Post *p = (const Post *) U2P(e->val);

            if (p->n_marks > 0)
            {
                ms[n].post = p->id;
                ms[n].v = p->marks;
                ms[n++].n = p->n_marks;
            }
        }
        uumap_start_iterate(T_UU(s->orphans), &it);
        while ((e = uumap_iterate(T_UU(s->orphans), &it)) != NULL)
        {
            const MarkList *ml = (const MarkList *) U2P(e->val);

            if (ml->n > 0)
            {
                ms[n].post = e->key;
                ms[n].v = ml->v;
                ms[n++].n = ml->n;
            }
        }
        qsort(ms, n, sizeof(MRef), cmp_first_uuid_val);
        for (uint32 i = 0; i < n; i++)
            total += ms[i].n;
        hw_coll(h, "like_marks", total);
        for (uint32 i = 0; i < n; i++)
            for (uint32 j = 0; j < ms[i].n; j++)
            {
                hw_uuid(h, &ms[i].post);
                hw_uuid(h, &ms[i].v[j].liker);
                hw_u8(h, (uint8) ms[i].v[j].active);
                hw_u64(h, ms[i].v[j].version);
            }
        pfree(ms);
    }

    /* comments (known ones), their reply lists, then the top-level lists per post */
    {
        Comment **cs = palloc(sizeof(Comment *) * (s->n_comments + 1));
        uint32 n = 0;
        uumap_iterator it;
        UEnt *e;
        pg_uuid_t **tops;
        uint32 nt = 0;

        for (uint32 i = 0; i < s->n_comments; i++)
            if (s->comments[i]->known)
                cs[n++] = s->comments[i];
        qsort(cs, n, sizeof(Comment *), cmp_first_uuid);
        hw_coll(h, "comments", n);
        for (uint32 i = 0; i < n; i++)
        {
            Comment *c = cs[i];

            hw_uuid(h, &c->root);
            hw_uuid(h, &c->id);
            hw_uuid(h, &c->post);
            hw_uuid(h, &c->post_author);
            hw_uuid(h, &s->profs[c->author]->id);
            hw_u8(h, c->has_parent);
            if (c->has_parent)
                hw_uuid(h, &s->comments[c->parent]->id);
            hw_u8(h, c->depth);
            hw_str(h, c->body, c->body_len);
            hw_u8(h, c->live);
            hw_u64(h, c->version);
            hw_u64(h, (uint64) c->created_at);
            hw_u64(h, c->n_kids);
            for (uint32 j = 0; j < c->n_kids; j++)
                hw_uuid(h, &s->comments[c->kids[j]]->id);
        }
        pfree(cs);

        tops = palloc(sizeof(pg_uuid_t *) * (T_UU(s->topmap)->members + 1));
        uumap_start_iterate(T_UU(s->topmap), &it);
        while ((e = uumap_iterate(T_UU(s->topmap), &it)) != NULL)
            if (((TopList *) U2P(e->val))->n > 0)
                tops[nt++] = &e->key;
        qsort(tops, nt, sizeof(pg_uuid_t *), cmp_uuid_ptr);
        hw_coll(h, "top_comments", nt);
        for (uint32 i = 0; i < nt; i++)
        {
            UEnt *te = uumap_lookup(T_UU(s->topmap), *tops[i]);
            TopList *t = (TopList *) U2P(te->val);

            hw_uuid(h, tops[i]);
            hw_u64(h, t->n);
            for (uint32 j = 0; j < t->n; j++)
                hw_uuid(h, &s->comments[t->v[j]]->id);
        }
        pfree(tops);
    }

    /* requests */
    {
        ReqRec **rs = palloc(sizeof(ReqRec *) * (s->c_requests + 1));
        uint32 n = 0;

        for (uint32 i = 0; i < s->req_nslots; i++)
            if (s->req_slots[i] != 0)
                rs[n++] = req_at(s, s->req_slots[i]);
        qsort(rs, n, sizeof(ReqRec *), cmp_req_ptr);
        hw_coll(h, "requests", n);
        for (uint32 i = 0; i < n; i++)
        {
            const ReqRec *r = rs[i];
            const char *p = (const char *) (r + 1);
            const char *act = s->interned[r->action_id], *out = s->interned[r->outcome_id];

            hw_uuid(h, &r->actor);
            hw_uuid(h, &r->key);
            hw_str(h, act, (uint32) strlen(act));
            hw_u8(h, r->has_hash != 0);
            if (r->has_hash)
            {
                hw_put(h, p, 32);
                p += 32;
            }
            hw_str(h, out, (uint32) strlen(out));
            hw_str(h, p, r->result_len);
            hw_u64(h, (uint64) r->created_at);
        }
        pfree(rs);
    }

    /* S: profiles and the blocked-peer lists derived from the blocks */
    hw_coll(h, "s_profiles", s->c_profiles);
    for (uint32 i = 0; i < n_sorted; i++)
    {
        Prof *p = sorted[i];

        if (!p->known)
            continue;
        hw_uuid(h, &p->id);
        hw_str(h, p->handle, p->handle_len);
        hw_str(h, p->dname, p->dname_len);
        hw_u8(h, p->active);
        hw_u64(h, p->pver);
    }
    {
        BlkRef *bs = palloc(sizeof(BlkRef) * (s->c_blocks + 1));
        uint32 n = 0;
        blktab_iterator it;
        BlkEnt *e;

        blktab_start_iterate((blktab_hash *) s->blkmap, &it);
        while ((e = blktab_iterate((blktab_hash *) s->blkmap, &it)) != NULL)
        {
            bs[n].lo = s->profs[e->key.a]->id;
            bs[n].hi = s->profs[e->key.b]->id;
            bs[n].a = e->lo_blocks_hi;
            bs[n].b = e->hi_blocks_lo;
            bs[n].version = e->version;
            n++;
        }
        qsort(bs, n, sizeof(BlkRef), cmp_blk);
        hw_coll(h, "s_blocks", n);
        for (uint32 i = 0; i < n; i++)
        {
            hw_uuid(h, &bs[i].lo);
            hw_uuid(h, &bs[i].hi);
            hw_u8(h, bs[i].a);
            hw_u8(h, bs[i].b);
            hw_u64(h, bs[i].version);
        }
        pfree(bs);
    }
    {
        uint32 nb = 0;

        for (uint32 i = 0; i < s->n_profs; i++)
            nb += s->profs[i]->n_blocked;
        hw_coll(h, "blocked_peers", nb);
        for (uint32 i = 0; i < n_sorted; i++)
        {
            Prof *p = sorted[i];
            pg_uuid_t **peers;

            if (p->n_blocked == 0)
                continue;
            peers = palloc(sizeof(pg_uuid_t *) * p->n_blocked);
            for (uint32 j = 0; j < p->n_blocked; j++)
                peers[j] = &s->profs[p->blocked[j]]->id;
            qsort(peers, p->n_blocked, sizeof(pg_uuid_t *), cmp_uuid_ptr);
            hw_uuid(h, &p->id);
            hw_u64(h, p->n_blocked);
            for (uint32 j = 0; j < p->n_blocked; j++)
                hw_uuid(h, peers[j]);
            pfree(peers);
        }
    }

    /* S: tombstones */
    {
        TombRef *ts = palloc(sizeof(TombRef) * (s->c_tombs + 1));
        uint32 n = 0;
        uumap_iterator it;
        UEnt *e;

        uumap_start_iterate(T_UU(s->tombmap), &it);
        while ((e = uumap_iterate(T_UU(s->tombmap), &it)) != NULL)
        {
            ts[n].post = e->key;
            ts[n].author = s->profs[e->val]->id;
            n++;
        }
        qsort(ts, n, sizeof(TombRef), cmp_tomb);
        hw_coll(h, "s_tombstones", n);
        for (uint32 i = 0; i < n; i++)
        {
            hw_uuid(h, &ts[i].author);
            hw_uuid(h, &ts[i].post);
        }
        pfree(ts);
    }

    hw_flush(h);
    sha256_final(h->sha, digest);
    cell_hex_encode(digest, 32, hex);
    pfree(sorted);
    pfree(h);
}

/* ------------------------------------------------------------------------------------------------ */
/* Visibility helpers for the writers' pre-checks                                                    */
/* ------------------------------------------------------------------------------------------------ */

bool
state_user_active(State *s, const pg_uuid_t *u)
{
    Prof *p = st_prof(s, u);

    return p != NULL && p->known && p->active;
}

bool
state_blocked_either(State *s, const pg_uuid_t *a, const pg_uuid_t *b)
{
    Prof *pa = st_prof(s, a), *pb = st_prof(s, b);

    return pa != NULL && pb != NULL && prof_blocked_has(pa, pb->uid);
}

Prof *
st_prof_by_handle(State *s, const char *handle, uint32 n)
{
    StrKey k;
    StrEnt *e;

    k.p = handle;
    k.n = n;
    e = strtab_lookup((strtab_hash *) s->s_handles, k);
    return e ? s->profs[e->uid] : NULL;
}

bool
state_handle_taken(State *s, const char *handle, uint32 n)
{
    StrKey k;

    k.p = handle;
    k.n = n;
    return strtab_lookup((strtab_hash *) s->own_handles, k) != NULL;
}

int
state_post_known(State *s, const pg_uuid_t *author, const pg_uuid_t *post)
{
    Post *p = st_local_post(s, post);

    if (p != NULL)
    {
        if (cell_uuid_cmp(&s->profs[p->author]->id, author) != 0)
            return 0;
        return POST_LIVE(p) && !st_tombstoned(s, post) ? 1 : 2;
    }
    if (st_tombstoned(s, post))
        return 2;
    p = st_foreign_post(s, post);
    if (p != NULL && cell_uuid_cmp(&s->profs[p->author]->id, author) == 0)
        return 1;
    return 0;
}

int
state_following_count(State *s, const pg_uuid_t *u)
{
    Prof *p = st_prof(s, u);

    return p ? (int) p->n_active : 0;
}

bool
state_comment_lookup(State *s, const pg_uuid_t *comment, pg_uuid_t *root, pg_uuid_t *post_author, pg_uuid_t *post,
                     uint8 *depth, bool *live)
{
    Comment *c = st_comment(s, comment);

    if (c == NULL)
        return false;
    if (root)
        *root = c->root;
    if (post_author)
        *post_author = c->post_author;
    if (post)
        *post = c->post;
    if (depth)
        *depth = c->depth;
    if (live)
        *live = c->live != 0;
    return true;
}

void
state_drop_p(State *s)
{
    st_drop_p(s);
}

/* ------------------------------------------------------------------------------------------------ */
/* Counts, samples, like counts                                                                      */
/* ------------------------------------------------------------------------------------------------ */

void
state_counts_json(State *s, Buf *out)
{
    buf_printf(out,
               "{\"users\":%llu,\"handles\":%llu,\"follows\":%llu,\"posts\":%llu,\"likes\":%llu,\"like_marks\":%llu,"
               "\"blocks\":%llu,\"comments\":%llu,\"requests\":%llu,\"s_profiles\":%llu,\"s_blocks\":%llu,"
               "\"s_tombstones\":%llu,\"post_counts\":%llu,\"skipped\":%llu,\"p_posts\":%llu,\"p_bytes\":%llu,"
               "\"p_budget\":%llu,\"p_evicted\":%llu,\"p_horizon\":",
               (unsigned long long) s->c_users, (unsigned long long) s->c_handles,
               (unsigned long long) s->c_follows, (unsigned long long) s->c_posts,
               (unsigned long long) s->c_likes, (unsigned long long) s->c_marks,
               (unsigned long long) s->c_blocks, (unsigned long long) s->c_comments,
               (unsigned long long) s->c_requests, (unsigned long long) s->c_profiles,
               (unsigned long long) s->c_blocks, (unsigned long long) s->c_tombs,
               (unsigned long long) s->c_counts, (unsigned long long) s->skipped, (unsigned long long) s->p_count,
               (unsigned long long) s->p_bytes, (unsigned long long) s->p_budget,
               (unsigned long long) s->p_evicted);
    if (s->has_horizon)
        uuid_to_json(out, &s->horizon);
    else
        buf_puts(out, "null");
    buf_puts(out, "}");
}

static uint64
rng_next(void)
{
    static uint64 x = 0;

    if (x == 0)
        x = (uint64) now_ms() * 0x9E3779B97F4A7C15ULL | 1;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    return x;
}

void
state_sample_json(State *s, int users, int posts, Buf *out)
{
    uint32 *ures = palloc(sizeof(uint32) * (users > 0 ? users : 1));
    Post **pres = palloc(sizeof(Post *) * (posts > 0 ? posts : 1));
    uint64 seen = 0;
    int nu = 0, np = 0;
    uumap_iterator it;
    UEnt *e;

    for (uint32 i = 0; i < s->n_profs && users > 0; i++)
    {
        Prof *p = s->profs[i];

        if (p->own == NULL || !p->known || !p->active)
            continue;
        seen++;
        if (nu < users)
            ures[nu++] = i;
        else
        {
            uint64 j = rng_next() % seen;

            if (j < (uint64) users)
                ures[j] = i;
        }
    }
    seen = 0;
    uumap_start_iterate(T_UU(s->postmap), &it);
    while (posts > 0 && (e = uumap_iterate(T_UU(s->postmap), &it)) != NULL)
    {
        Post *p = (Post *) U2P(e->val);
        Prof *a = s->profs[p->author];

        if (!POST_LIVE(p) || !a->known || !a->active || st_tombstoned(s, &p->id))
            continue;
        seen++;
        if (np < posts)
            pres[np++] = p;
        else
        {
            uint64 j = rng_next() % seen;

            if (j < (uint64) posts)
                pres[j] = p;
        }
    }
    buf_puts(out, "{\"users\":[");
    for (int i = 0; i < nu; i++)
    {
        if (i > 0)
            buf_puts(out, ",");
        uuid_to_json(out, &s->profs[ures[i]]->id);
    }
    buf_puts(out, "],\"posts\":[");
    for (int i = 0; i < np; i++)
    {
        if (i > 0)
            buf_puts(out, ",");
        buf_puts(out, "{\"author_id\":");
        uuid_to_json(out, &s->profs[pres[i]->author]->id);
        buf_puts(out, ",\"post_id\":");
        uuid_to_json(out, &pres[i]->id);
        buf_puts(out, "}");
    }
    buf_puts(out, "]}");
    pfree(ures);
    pfree(pres);
}

void
state_like_counts(State *s, Buf *out)
{
    Post **ps = palloc(sizeof(Post *) * (s->c_posts + 1));
    uint32 n = 0;
    uumap_iterator it;
    UEnt *e;

    uumap_start_iterate(T_UU(s->postmap), &it);
    while ((e = uumap_iterate(T_UU(s->postmap), &it)) != NULL)
    {
        Post *p = (Post *) U2P(e->val);

        if (POST_LIVE(p) && !st_tombstoned(s, &p->id))
            ps[n++] = p;
    }
    qsort(ps, n, sizeof(Post *), cmp_first_uuid);
    for (uint32 i = 0; i < n; i++)
    {
        char a[37], b[37];

        uuid_to_text(&s->profs[ps[i]->author]->id, a);
        uuid_to_text(&ps[i]->id, b);
        buf_printf(out, "%s\t%s\t%u\n", a, b, ps[i]->like_count);
    }
    pfree(ps);
}

/* ------------------------------------------------------------------------------------------------ */
/* Invariants (tests)                                                                                */
/* ------------------------------------------------------------------------------------------------ */

#define INV(c) do { if (!(c)) CELL_ERROR("state invariant violated: %s (line %d)", #c, __LINE__); } while (0)

void
st_check_invariants(State *s)
{
    uint64 posts = 0, marks = 0, counts = 0;
    uumap_iterator it;
    UEnt *e;
    uint64 pbytes = 0, pcount = 0;

    for (uint32 i = 0; i < s->n_profs; i++)
    {
        Prof *p = s->profs[i];
        uint32 act = 0, liked = 0;

        INV(p->uid == i);
        for (uint32 j = 0; j < p->n_edges; j++)
        {
            INV(j == 0 || EDGE_TO(&p->edges[j - 1]) < EDGE_TO(&p->edges[j]));
            INV(EDGE_TO(&p->edges[j]) < s->n_profs);
            act += EDGE_ACT(&p->edges[j]);
        }
        INV(act == p->n_active);
        for (uint32 j = 0; j < p->n_likes; j++)
        {
            INV(j == 0 || cell_uuid_cmp(&p->likes[j - 1].post, &p->likes[j].post) < 0);
            liked += p->likes[j].active;
        }
        INV(liked == p->n_liked);
        for (uint32 j = 0; j < p->n_posts; j++)
        {
            INV(j == 0 || cell_uuid_cmp(&p->posts[j - 1]->id, &p->posts[j]->id) < 0);
            INV(p->posts[j]->author == i);
            INV((p->posts[j]->flags & PF_FOREIGN) == (p->posts[0]->flags & PF_FOREIGN));
        }
        for (uint32 j = 0; j < p->n_blocked; j++)
        {
            INV(j == 0 || p->blocked[j - 1] < p->blocked[j]);
            INV(prof_blocked_has(s->profs[p->blocked[j]], i));
        }
    }
    uumap_start_iterate(T_UU(s->postmap), &it);
    while ((e = uumap_iterate(T_UU(s->postmap), &it)) != NULL)
    {
        Post *p = (Post *) U2P(e->val);
        Prof *a = s->profs[p->author];
        uint32 i = st_post_lower_bound(a, &p->id);

        posts++;
        INV(i < a->n_posts && a->posts[i] == p);
        INV(!(p->flags & PF_FOREIGN));
    }
    INV(posts == s->c_posts);
    uumap_start_iterate(T_UU(s->pmap), &it);
    while ((e = uumap_iterate(T_UU(s->pmap), &it)) != NULL)
    {
        Post *p = (Post *) U2P(e->val);
        Prof *a = s->profs[p->author];
        uint32 i = st_post_lower_bound(a, &p->id);

        pcount++;
        pbytes += P_SIZE(p);
        INV(i < a->n_posts && a->posts[i] == p);
        INV(p->flags & PF_FOREIGN);
        INV(p->hidx < s->p_heap_n && s->p_heap[p->hidx] == p);
        INV(!s->has_horizon || cell_uuid_cmp(&p->id, &s->horizon) >= 0);
    }
    INV(pcount == s->p_count && pcount == s->p_heap_n && pbytes == s->p_bytes);
    for (uint32 i = 1; i < s->p_heap_n; i++)
        INV(cell_uuid_cmp(&s->p_heap[(i - 1) / 2]->id, &s->p_heap[i]->id) <= 0);
    INV(s->p_bytes <= s->p_budget || s->p_heap_n == 0);
    uumap_start_iterate(T_UU(s->postmap), &it);
    while ((e = uumap_iterate(T_UU(s->postmap), &it)) != NULL)
    {
        const Post *p = (const Post *) U2P(e->val);
        for (uint32 j = 0; j < p->n_marks; j++)
            INV(j == 0 || cell_uuid_cmp(&p->marks[j - 1].liker, &p->marks[j].liker) < 0);
        INV(p->count_version > 0 || p->like_count == 0);
        counts += p->count_version > 0;
        marks += p->n_marks;
    }
    uumap_start_iterate(T_UU(s->orphans), &it);
    while ((e = uumap_iterate(T_UU(s->orphans), &it)) != NULL)
    {
        const MarkList *ml = (const MarkList *) U2P(e->val);

        INV(st_local_post(s, &e->key) == NULL);
        for (uint32 j = 0; j < ml->n; j++)
            INV(j == 0 || cell_uuid_cmp(&ml->v[j - 1].liker, &ml->v[j].liker) < 0);
        marks += ml->n;
    }
    INV(marks == s->c_marks);
    INV(counts == s->c_counts);
    for (uint32 i = 0; i < s->n_comments; i++)
    {
        Comment *c = s->comments[i];

        for (uint32 j = 1; j < c->n_kids; j++)
            INV(cell_uuid_cmp(&s->comments[c->kids[j - 1]]->id, &s->comments[c->kids[j]]->id) < 0);
        for (uint32 j = 0; j < c->n_kids; j++)
            INV(s->comments[c->kids[j]]->known && s->comments[c->kids[j]]->parent == i);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Rebuild from the tables (SPI)                                                                     */
/* ------------------------------------------------------------------------------------------------ */

#ifndef CELL_STANDALONE

#define PG_EPOCH_UNIX_US INT64CONST(946684800000000)

static const pg_uuid_t *
col_uuid(HeapTuple t, TupleDesc d, int c)
{
    bool isnull;
    Datum v = SPI_getbinval(t, d, c, &isnull);

    if (isnull)
        elog(ERROR, "cell rebuild: unexpected NULL in column %d", c);
    return DatumGetUUIDP(v);
}

static const char *
col_text(HeapTuple t, TupleDesc d, int c, uint32 *n, bool nullable, bool *isnull_out)
{
    bool isnull;
    Datum v = SPI_getbinval(t, d, c, &isnull);
    text *x;

    if (isnull)
    {
        if (!nullable)
            elog(ERROR, "cell rebuild: unexpected NULL in column %d", c);
        *isnull_out = true;
        *n = 0;
        return "";
    }
    if (isnull_out)
        *isnull_out = false;
    x = DatumGetTextPP(v);
    *n = (uint32) VARSIZE_ANY_EXHDR(x);
    return VARDATA_ANY(x);
}

static bool
col_bool(HeapTuple t, TupleDesc d, int c)
{
    bool isnull;
    Datum v = SPI_getbinval(t, d, c, &isnull);

    if (isnull)
        elog(ERROR, "cell rebuild: unexpected NULL in column %d", c);
    return DatumGetBool(v);
}

static int64
col_i64(HeapTuple t, TupleDesc d, int c)
{
    bool isnull;
    Datum v = SPI_getbinval(t, d, c, &isnull);

    if (isnull)
        elog(ERROR, "cell rebuild: unexpected NULL in column %d", c);
    return DatumGetInt64(v);
}

static int32
col_i32(HeapTuple t, TupleDesc d, int c)
{
    bool isnull;
    Datum v = SPI_getbinval(t, d, c, &isnull);

    if (isnull)
        elog(ERROR, "cell rebuild: unexpected NULL in column %d", c);
    return DatumGetInt32(v);
}

static int
col_i16(HeapTuple t, TupleDesc d, int c)
{
    bool isnull;
    Datum v = SPI_getbinval(t, d, c, &isnull);

    if (isnull)
        elog(ERROR, "cell rebuild: unexpected NULL in column %d", c);
    return (int) DatumGetInt16(v);
}

/* timestamptz -> unix ms; *isnull set for NULL when nullable */
static int64
col_ts(HeapTuple t, TupleDesc d, int c, bool *isnull_out)
{
    bool isnull;
    Datum v = SPI_getbinval(t, d, c, &isnull);

    if (isnull)
    {
        if (isnull_out == NULL)
            elog(ERROR, "cell rebuild: unexpected NULL in column %d", c);
        *isnull_out = true;
        return 0;
    }
    if (isnull_out)
        *isnull_out = false;
    return floor_div(DatumGetTimestampTz(v) + PG_EPOCH_UNIX_US, 1000);
}

static bool
col_state(HeapTuple t, TupleDesc d, int c, const char *yes, const char *no)
{
    uint32 n;
    const char *p = col_text(t, d, c, &n, false, NULL);

    if (n == strlen(yes) && memcmp(p, yes, n) == 0)
        return true;
    if (n == strlen(no) && memcmp(p, no, n) == 0)
        return false;
    elog(ERROR, "cell rebuild: unexpected state value in column %d", c);
    return false;
}

typedef void (*RowFn)(State *s, HeapTuple t, TupleDesc d);

/* row counts per owner, to allocate the per-user arrays at their final size before the bulk load */
static void
row_reserve_edges(State *s, HeapTuple t, TupleDesc d)
{
    st_reserve_edges(s, col_uuid(t, d, 1), (uint32) col_i32(t, d, 2));
}

static void
row_reserve_likes(State *s, HeapTuple t, TupleDesc d)
{
    st_reserve_likes(s, col_uuid(t, d, 1), (uint32) col_i32(t, d, 2));
}

static void
row_reserve_posts(State *s, HeapTuple t, TupleDesc d)
{
    st_reserve_posts(s, col_uuid(t, d, 1), (uint32) col_i32(t, d, 2));
}

static void
row_reserve_marks(State *s, HeapTuple t, TupleDesc d)
{
    st_reserve_marks(s, col_uuid(t, d, 1), (uint32) col_i32(t, d, 2));
}

static void
row_profile(State *s, HeapTuple t, TupleDesc d)
{
    uint32 hn, dn;
    const char *h = col_text(t, d, 2, &hn, false, NULL);
    const char *dnm = col_text(t, d, 3, &dn, false, NULL);

    st_apply_profile(s, col_uuid(t, d, 1), h, hn, dnm, dn, col_bool(t, d, 4), (uint64) col_i64(t, d, 5));
}

static void
row_user(State *s, HeapTuple t, TupleDesc d)
{
    uint32 hn, dn;
    bool del_null;
    const char *h = col_text(t, d, 2, &hn, false, NULL);
    const char *dnm = col_text(t, d, 3, &dn, false, NULL);
    int64 created = col_ts(t, d, 6, NULL);
    int64 deleted = col_ts(t, d, 7, &del_null);

    st_apply_user(s, col_uuid(t, d, 1), h, hn, dnm, dn, col_state(t, d, 4, "ACTIVE", "DELETED"),
                  (uint64) col_i64(t, d, 5), created, !del_null, deleted);
}

static void
row_handle(State *s, HeapTuple t, TupleDesc d)
{
    uint32 hn;
    const char *h = col_text(t, d, 1, &hn, false, NULL);

    st_apply_handle(s, h, hn, col_uuid(t, d, 2), col_ts(t, d, 3, NULL));
}

static void
row_follow(State *s, HeapTuple t, TupleDesc d)
{
    st_apply_follow(s, col_uuid(t, d, 1), col_uuid(t, d, 2), col_bool(t, d, 3), (uint64) col_i64(t, d, 4),
                    col_ts(t, d, 5, NULL));
}

static void
row_post(State *s, HeapTuple t, TupleDesc d)
{
    uint32 bn, mn;
    bool media_null, del_null;
    const char *body = col_text(t, d, 4, &bn, false, NULL);
    const char *media = col_text(t, d, 5, &mn, true, &media_null);
    bool live = col_state(t, d, 6, "LIVE", "DELETED");
    uint64 version = (uint64) col_i64(t, d, 7);
    int64 ts = col_ts(t, d, 3, NULL);
    int64 deleted = col_ts(t, d, 8, &del_null);

    st_apply_post(s, col_uuid(t, d, 1), col_uuid(t, d, 2), ts, body, bn, !media_null, media, mn, live, version,
                  !del_null, deleted, 0, 0);
}

static void
row_count(State *s, HeapTuple t, TupleDesc d)
{
    st_apply_count(s, col_uuid(t, d, 1), col_uuid(t, d, 2), (uint32) col_i32(t, d, 3), (uint64) col_i64(t, d, 4));
}

static void
row_like(State *s, HeapTuple t, TupleDesc d)
{
    st_apply_like(s, col_uuid(t, d, 1), col_uuid(t, d, 2), col_uuid(t, d, 3), col_bool(t, d, 4),
                  (uint64) col_i64(t, d, 5), col_ts(t, d, 6, NULL));
}

static void
row_mark(State *s, HeapTuple t, TupleDesc d)
{
    st_apply_mark(s, col_uuid(t, d, 1), col_uuid(t, d, 2), col_uuid(t, d, 3), col_bool(t, d, 4),
                  (uint64) col_i64(t, d, 5));
}

static void
row_comment(State *s, HeapTuple t, TupleDesc d)
{
    uint32 bn;
    bool parent_null;
    Datum pv = SPI_getbinval(t, d, 6, &parent_null);
    const pg_uuid_t *parent = parent_null ? NULL : DatumGetUUIDP(pv);
    pg_uuid_t zero;
    const char *body = col_text(t, d, 8, &bn, false, NULL);

    memset(&zero, 0, sizeof(zero));
    st_apply_comment(s, col_uuid(t, d, 1), col_uuid(t, d, 2), col_uuid(t, d, 3), col_uuid(t, d, 4),
                     col_uuid(t, d, 5), !parent_null, parent ? parent : &zero, (uint8) col_i16(t, d, 7), body, bn,
                     col_state(t, d, 9, "LIVE", "DELETED"), (uint64) col_i64(t, d, 10), col_ts(t, d, 11, NULL));
}

static void
row_request(State *s, HeapTuple t, TupleDesc d)
{
    uint32 an, on, rn;
    bool hash_null;
    Datum hv = SPI_getbinval(t, d, 4, &hash_null);
    const char *action = col_text(t, d, 3, &an, false, NULL);
    const char *outcome = col_text(t, d, 5, &on, false, NULL);
    const char *result = col_text(t, d, 6, &rn, false, NULL);
    uint8 hash[32];

    if (!hash_null)
    {
        bytea *b = DatumGetByteaPP(hv);

        if (VARSIZE_ANY_EXHDR(b) != 32)
            elog(ERROR, "cell rebuild: request_results.args_hash is not 32 bytes");
        memcpy(hash, VARDATA_ANY(b), 32);
    }
    st_apply_request(s, col_uuid(t, d, 1), col_uuid(t, d, 2), action, an, !hash_null, hash, outcome, on, result, rn,
                     col_ts(t, d, 7, NULL));
}

static void
row_block(State *s, HeapTuple t, TupleDesc d)
{
    st_apply_block(s, col_uuid(t, d, 1), col_uuid(t, d, 2), col_bool(t, d, 3), col_bool(t, d, 4),
                   (uint64) col_i64(t, d, 5));
}

static void
row_tomb(State *s, HeapTuple t, TupleDesc d)
{
    st_apply_tombstone(s, col_uuid(t, d, 1), col_uuid(t, d, 2));
}

static void
rebuild_query(State *s, const char *sql, RowFn fn, MemoryContext tmp)
{
    SPIPlanPtr plan = SPI_prepare(sql, 0, NULL);
    Portal portal;

    if (plan == NULL)
        elog(ERROR, "cell rebuild: SPI_prepare failed: %s", SPI_result_code_string(SPI_result));
    portal = SPI_cursor_open(NULL, plan, NULL, NULL, true);
    if (portal == NULL)
        elog(ERROR, "cell rebuild: SPI_cursor_open failed");
    for (;;)
    {
        MemoryContext old;
        uint64 n;

        SPI_cursor_fetch(portal, true, 10000);
        n = SPI_processed;
        if (n == 0)
            break;
        old = MemoryContextSwitchTo(tmp);
        for (uint64 i = 0; i < n; i++)
            fn(s, SPI_tuptable->vals[i], SPI_tuptable->tupdesc);
        MemoryContextSwitchTo(old);
        MemoryContextReset(tmp);
        SPI_freetuptable(SPI_tuptable);
        CHECK_FOR_INTERRUPTS();
    }
    SPI_cursor_close(portal);
    SPI_freeplan(plan);
    elog(DEBUG1, "cell rebuild: %.60s: state now %lu bytes", sql, (unsigned long) MemoryContextMemAllocated(s->cx, true));
}

static uint64 hq_count(const char *sql);

/* What was loaded must be what the snapshot holds: a short read (an error swallowed, a cursor that ended early) must never be served. */
static void
rebuild_check_counts(State *s)
{
    static const struct {
        const char *sql;
        bool at_most;
    } q[12] = {
        {"SELECT count(*) FROM users", false}, {"SELECT count(*) FROM handles", false},
        {"SELECT count(*) FROM follows", false}, {"SELECT count(*) FROM posts", false},
        {"SELECT count(*) FROM likes", false}, {"SELECT count(*) FROM like_marks", false},
        {"SELECT count(*) FROM comments", false}, {"SELECT count(*) FROM request_results", false},
        {"SELECT count(*) FROM s_profiles", false}, {"SELECT count(*) FROM s_blocks", true},
        {"SELECT count(*) FROM s_tombstones", false}, {"SELECT count(*) FROM post_counts", false}
    };
    const uint64 got[12] = {s->c_users, s->c_handles, s->c_follows, s->c_posts, s->c_likes, s->c_marks,
                            s->c_comments, s->c_requests, s->c_profiles, s->c_blocks, s->c_tombs, s->c_counts};

    for (int i = 0; i < 12; i++)
    {
        uint64 want = hq_count(q[i].sql);

        if (q[i].at_most ? got[i] > want : got[i] != want)
            elog(ERROR, "cell rebuild: \"%s\" is %llu but %llu rows were loaded", q[i].sql, (unsigned long long) want,
                 (unsigned long long) got[i]);
    }
}

bool
state_rebuild(State *s)
{
    MemoryContext oldcx = CurrentMemoryContext;
    MemoryContext tmp = AllocSetContextCreate(oldcx, "cell rebuild tmp", ALLOCSET_DEFAULT_SIZES);
    bool ok = true;

    /* Consume from the oldest retained entry on, and stop producers from dropping, before the snapshot. */
    queue_attach(Q_APPLY);

    PG_TRY();
    {
        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        XactIsoLevel = XACT_REPEATABLE_READ;
        if (SPI_connect() != SPI_OK_CONNECT)
            elog(ERROR, "cell rebuild: SPI_connect failed");
        PushActiveSnapshot(GetTransactionSnapshot());

        /* The column positions below start at 1; the queries select exactly these columns. */
        rebuild_query(s, "SELECT id, handle, display_name, active, version FROM s_profiles", row_profile, tmp);
        rebuild_query(s, "SELECT follower_id, count(*)::int4 FROM follows GROUP BY follower_id", row_reserve_edges, tmp);
        rebuild_query(s, "SELECT user_id, count(*)::int4 FROM likes GROUP BY user_id", row_reserve_likes, tmp);
        rebuild_query(s, "SELECT author_id, count(*)::int4 FROM posts GROUP BY author_id", row_reserve_posts, tmp);
        rebuild_query(s, "SELECT id, handle, display_name, state, version, created_at, deleted_at FROM users",
                      row_user, tmp);
        rebuild_query(s, "SELECT handle, user_id, created_at FROM handles", row_handle, tmp);
        rebuild_query(s, "SELECT follower_id, followee_id, active, edge_version, updated_at FROM follows",
                      row_follow, tmp);
        rebuild_query(s,
                      "SELECT author_id, post_id, post_ts, body, media_key, state, entity_version, deleted_at "
                      "FROM posts",
                      row_post, tmp);
        rebuild_query(s, "SELECT post_author_id, post_id, like_count, count_version FROM post_counts", row_count, tmp);
        rebuild_query(s,
                      "SELECT user_id, post_author_id, post_id, active, edge_version, updated_at FROM likes",
                      row_like, tmp);
        rebuild_query(s, "SELECT post_id, count(*)::int4 FROM like_marks GROUP BY post_id", row_reserve_marks, tmp);
        rebuild_query(s,
                      "SELECT post_author_id, post_id, liker_id, active, edge_version FROM like_marks",
                      row_mark, tmp);
        rebuild_query(s,
                      "SELECT root_id, comment_id, post_author_id, post_id, author_id, parent_id, depth, body, "
                      "state, entity_version, created_at FROM comments ORDER BY depth, comment_id",
                      row_comment, tmp);
        rebuild_query(s,
                      "SELECT actor_id, request_key, action, args_hash, outcome, result::text, created_at "
                      "FROM request_results",
                      row_request, tmp);
        rebuild_query(s, "SELECT lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version FROM s_blocks", row_block, tmp);
        rebuild_query(s, "SELECT post_author_id, post_id FROM s_tombstones", row_tomb, tmp);

        rebuild_check_counts(s);
        PopActiveSnapshot();
        SPI_finish();
        CommitTransactionCommand();
    }
    PG_CATCH();
    {
        ErrorData *ed;

        MemoryContextSwitchTo(oldcx);
        ed = CopyErrorData();
        FlushErrorState();
        ereport(LOG, (errmsg("cell: rebuild failed: %s", ed->message)));
        FreeErrorData(ed);
        AbortCurrentTransaction();
        MemoryContextSwitchTo(oldcx);
        ok = false;
    }
    PG_END_TRY();

    MemoryContextSwitchTo(oldcx);
    MemoryContextDelete(tmp);
    if (ok && cell_status != NULL)
    {
        SpinLockAcquire(&cell_status->mutex);
        cell_status->resync_p = 1;
        SpinLockRelease(&cell_status->mutex);
    }
    return ok;
}

/* ------------------------------------------------------------------------------------------------ */
/* Streaming rebuild hash: the canonical hash of what the tables hold, without building a State        */
/* ------------------------------------------------------------------------------------------------ */

typedef void (*HRowFn)(void *ctx, HeapTuple t, TupleDesc d);

static void
hq_run(const char *sql, HRowFn fn, void *ctx, MemoryContext tmp)
{
    SPIPlanPtr plan = SPI_prepare(sql, 0, NULL);
    Portal portal;

    if (plan == NULL)
        elog(ERROR, "cell verify: SPI_prepare failed: %s", SPI_result_code_string(SPI_result));
    portal = SPI_cursor_open(NULL, plan, NULL, NULL, true);
    if (portal == NULL)
        elog(ERROR, "cell verify: SPI_cursor_open failed");
    for (;;)
    {
        MemoryContext old;
        uint64 n;

        SPI_cursor_fetch(portal, true, 10000);
        n = SPI_processed;
        if (n == 0)
            break;
        old = MemoryContextSwitchTo(tmp);
        for (uint64 i = 0; i < n; i++)
            fn(ctx, SPI_tuptable->vals[i], SPI_tuptable->tupdesc);
        MemoryContextSwitchTo(old);
        MemoryContextReset(tmp);
        SPI_freetuptable(SPI_tuptable);
        CHECK_FOR_INTERRUPTS();
    }
    SPI_cursor_close(portal);
    SPI_freeplan(plan);
}

static uint64
hq_count(const char *sql)
{
    bool isnull;
    uint64 n;

    if (SPI_execute(sql, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "cell verify: count query failed");
    n = (uint64) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
    SPI_freetuptable(SPI_tuptable);
    return n;
}

typedef struct HCtx {
    HW *h;
    pg_uuid_t prev;
    bool have_prev;
} HCtx;

static void
hr_users(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;
    uint32 hn, dn;
    bool del_null;
    const char *hd = col_text(t, d, 2, &hn, false, NULL);
    const char *dnm = col_text(t, d, 3, &dn, false, NULL);
    int64 created = col_ts(t, d, 6, NULL);
    int64 deleted = col_ts(t, d, 7, &del_null);

    hw_uuid(h, col_uuid(t, d, 1));
    hw_str(h, hd, hn);
    hw_str(h, dnm, dn);
    hw_u8(h, col_state(t, d, 4, "ACTIVE", "DELETED"));
    hw_u64(h, (uint64) col_i64(t, d, 5));
    hw_u64(h, (uint64) created);
    hw_u8(h, !del_null);
    hw_u64(h, del_null ? 0 : (uint64) deleted);
}

static void
hr_handles(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;
    uint32 hn;
    const char *hd = col_text(t, d, 1, &hn, false, NULL);

    hw_str(h, hd, hn);
    hw_uuid(h, col_uuid(t, d, 2));
    hw_u64(h, (uint64) col_ts(t, d, 3, NULL));
}

/* follows: follower, followee, active, edge_version, updated_at, n_rows, n_active (window counts per follower) */
static void
hr_follows(void *c, HeapTuple t, TupleDesc d)
{
    HCtx *x = c;
    const pg_uuid_t *f = col_uuid(t, d, 1);

    if (!x->have_prev || cell_uuid_cmp(&x->prev, f) != 0)
    {
        x->prev = *f;
        x->have_prev = true;
        hw_uuid(x->h, f);
        hw_u64(x->h, (uint64) col_i64(t, d, 6));
        hw_u64(x->h, (uint64) col_i64(t, d, 7));
    }
    hw_uuid(x->h, col_uuid(t, d, 2));
    hw_u8(x->h, col_bool(t, d, 3));
    hw_u64(x->h, V32((uint64) col_i64(t, d, 4)));
    hw_u64(x->h, (uint64) col_ts(t, d, 5, NULL));
}

static void
hr_posts(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;
    uint32 bn, mn;
    bool media_null, del_null;
    const char *body = col_text(t, d, 4, &bn, false, NULL);
    const char *media = col_text(t, d, 5, &mn, true, &media_null);
    int64 ts = col_ts(t, d, 3, NULL);
    int64 deleted = col_ts(t, d, 8, &del_null);

    hw_uuid(h, col_uuid(t, d, 1));
    hw_uuid(h, col_uuid(t, d, 2));
    hw_u64(h, (uint64) ts);
    hw_str(h, body, bn);
    hw_u8(h, !media_null);
    hw_str(h, media, media_null ? 0 : mn);
    hw_u8(h, col_state(t, d, 6, "LIVE", "DELETED"));
    hw_u64(h, V32((uint64) col_i64(t, d, 7)));
    hw_u8(h, !del_null);
    hw_u64(h, del_null ? 0 : (uint64) deleted);
}

/* post_counts: post, like_count, count_version */
static void
hr_post_counts(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;

    hw_uuid(h, col_uuid(t, d, 1));
    hw_u64(h, (uint64) (uint32) col_i32(t, d, 2));
    hw_u64(h, V32((uint64) col_i64(t, d, 3)));
}

/* likes: user, post, active, edge_version, updated_at, n_rows, n_active per user */
static void
hr_likes(void *c, HeapTuple t, TupleDesc d)
{
    HCtx *x = c;
    const pg_uuid_t *u = col_uuid(t, d, 1);

    if (!x->have_prev || cell_uuid_cmp(&x->prev, u) != 0)
    {
        x->prev = *u;
        x->have_prev = true;
        hw_uuid(x->h, u);
        hw_u64(x->h, (uint64) col_i64(t, d, 6));
        hw_u64(x->h, (uint64) col_i64(t, d, 7));
    }
    hw_uuid(x->h, col_uuid(t, d, 2));
    hw_u8(x->h, col_bool(t, d, 3));
    hw_u64(x->h, V32((uint64) col_i64(t, d, 4)));
    hw_u64(x->h, (uint64) col_ts(t, d, 5, NULL));
}

static void
hr_marks(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;

    hw_uuid(h, col_uuid(t, d, 1));
    hw_uuid(h, col_uuid(t, d, 2));
    hw_u8(h, col_bool(t, d, 3));
    hw_u64(h, V32((uint64) col_i64(t, d, 4)));
}

/* comments, with the sorted ids of the direct replies as an aggregated uuid[] (column 12, NULL if none) */
static void
hr_comments(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;
    uint32 bn;
    bool parent_null, kids_null;
    Datum pv = SPI_getbinval(t, d, 6, &parent_null);
    Datum kv = SPI_getbinval(t, d, 12, &kids_null);
    const char *body = col_text(t, d, 8, &bn, false, NULL);

    hw_uuid(h, col_uuid(t, d, 1));
    hw_uuid(h, col_uuid(t, d, 2));
    hw_uuid(h, col_uuid(t, d, 4));          /* post */
    hw_uuid(h, col_uuid(t, d, 3));          /* post author */
    hw_uuid(h, col_uuid(t, d, 5));
    hw_u8(h, !parent_null);
    if (!parent_null)
        hw_uuid(h, DatumGetUUIDP(pv));
    hw_u8(h, (uint8) col_i16(t, d, 7));
    hw_str(h, body, bn);
    hw_u8(h, col_state(t, d, 9, "LIVE", "DELETED"));
    hw_u64(h, (uint64) col_i64(t, d, 10));
    hw_u64(h, (uint64) col_ts(t, d, 11, NULL));
    if (kids_null)
        hw_u64(h, 0);
    else
    {
        ArrayType *arr = DatumGetArrayTypeP(kv);
        int n = ArrayGetNItems(ARR_NDIM(arr), ARR_DIMS(arr));
        const char *p = (const char *) ARR_DATA_PTR(arr);

        hw_u64(h, (uint64) n);
        for (int i = 0; i < n; i++)
            hw_put(h, p + (size_t) i * UUID_LEN, UUID_LEN);
    }
}

/* top-level comments: post, comment, n per post */
static void
hr_tops(void *c, HeapTuple t, TupleDesc d)
{
    HCtx *x = c;
    const pg_uuid_t *post = col_uuid(t, d, 1);

    if (!x->have_prev || cell_uuid_cmp(&x->prev, post) != 0)
    {
        x->prev = *post;
        x->have_prev = true;
        hw_uuid(x->h, post);
        hw_u64(x->h, (uint64) col_i64(t, d, 3));
    }
    hw_uuid(x->h, col_uuid(t, d, 2));
}

static void
hr_requests(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;
    uint32 an, on, rn;
    bool hash_null;
    Datum hv = SPI_getbinval(t, d, 4, &hash_null);
    const char *action = col_text(t, d, 3, &an, false, NULL);
    const char *outcome = col_text(t, d, 5, &on, false, NULL);
    const char *result = col_text(t, d, 6, &rn, false, NULL);

    hw_uuid(h, col_uuid(t, d, 1));
    hw_uuid(h, col_uuid(t, d, 2));
    hw_str(h, action, an);
    hw_u8(h, !hash_null);
    if (!hash_null)
    {
        bytea *b = DatumGetByteaPP(hv);

        if (VARSIZE_ANY_EXHDR(b) != 32)
            elog(ERROR, "cell verify: request_results.args_hash is not 32 bytes");
        hw_put(h, VARDATA_ANY(b), 32);
    }
    hw_str(h, outcome, on);
    hw_str(h, result, rn);
    hw_u64(h, (uint64) col_ts(t, d, 7, NULL));
}

static void
hr_profiles(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;
    uint32 hn, dn;
    const char *hd = col_text(t, d, 2, &hn, false, NULL);
    const char *dnm = col_text(t, d, 3, &dn, false, NULL);

    hw_uuid(h, col_uuid(t, d, 1));
    hw_str(h, hd, hn);
    hw_str(h, dnm, dn);
    hw_u8(h, col_bool(t, d, 4));
    hw_u64(h, (uint64) col_i64(t, d, 5));
}

static void
hr_sblocks(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;

    hw_uuid(h, col_uuid(t, d, 1));
    hw_uuid(h, col_uuid(t, d, 2));
    hw_u8(h, col_bool(t, d, 3));
    hw_u8(h, col_bool(t, d, 4));
    hw_u64(h, (uint64) col_i64(t, d, 5));
}

/* blocked peers: user, peer, n per user */
static void
hr_peers(void *c, HeapTuple t, TupleDesc d)
{
    HCtx *x = c;
    const pg_uuid_t *u = col_uuid(t, d, 1);

    if (!x->have_prev || cell_uuid_cmp(&x->prev, u) != 0)
    {
        x->prev = *u;
        x->have_prev = true;
        hw_uuid(x->h, u);
        hw_u64(x->h, (uint64) col_i64(t, d, 3));
    }
    hw_uuid(x->h, col_uuid(t, d, 2));
}

static void
hr_tombs(void *c, HeapTuple t, TupleDesc d)
{
    HW *h = ((HCtx *) c)->h;

    hw_uuid(h, col_uuid(t, d, 1));
    hw_uuid(h, col_uuid(t, d, 2));
}

/*
 * The canonical hash of the tables as state_hash() would compute it on a State rebuilt from them, streaming the
 * tables in canonical order inside one snapshot (no second State in memory). The queries mirror state_hash's
 * sections one to one; the version-saturating fields use the same clamp.
 */
bool
state_rebuild_hash(char hex[65])
{
    MemoryContext oldcx = CurrentMemoryContext;
    MemoryContext tmp = AllocSetContextCreate(oldcx, "cell verify tmp", ALLOCSET_DEFAULT_SIZES);
    HCtx x;
    bool ok = true;
    uint8 digest[32];

    x.h = NULL;
    PG_TRY();
    {
        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();
        XactIsoLevel = XACT_REPEATABLE_READ;
        if (SPI_connect() != SPI_OK_CONNECT)
            elog(ERROR, "cell verify: SPI_connect failed");
        PushActiveSnapshot(GetTransactionSnapshot());

        x.h = MemoryContextAlloc(TopMemoryContext, sizeof(HW));
        x.h->sha = sha256_new();
        x.h->n = 0;
        x.h->log = true;

#define SECTION(name, count_sql, stream_sql, fn) \
        do { \
            hw_coll(x.h, name, hq_count(count_sql)); \
            x.have_prev = false; \
            hq_run(stream_sql, fn, &x, tmp); \
        } while (0)

        SECTION("users", "SELECT count(*) FROM users",
                "SELECT id, handle, display_name, state, version, created_at, deleted_at FROM users ORDER BY id",
                hr_users);
        SECTION("handles", "SELECT count(*) FROM handles",
                "SELECT handle, user_id, created_at FROM handles ORDER BY handle COLLATE \"C\"", hr_handles);
        SECTION("follows", "SELECT count(*) FROM follows",
                "SELECT follower_id, followee_id, active, edge_version, updated_at, "
                "count(*) OVER (PARTITION BY follower_id), (count(*) FILTER (WHERE active) OVER (PARTITION BY follower_id)) "
                "FROM follows ORDER BY follower_id, followee_id",
                hr_follows);
        SECTION("posts", "SELECT count(*) FROM posts",
                "SELECT author_id, post_id, post_ts, body, media_key, state, entity_version, deleted_at "
                "FROM posts ORDER BY post_id",
                hr_posts);
        SECTION("post_counts", "SELECT count(*) FROM post_counts WHERE count_version > 0",
                "SELECT post_id, like_count, count_version FROM post_counts WHERE count_version > 0 ORDER BY post_id",
                hr_post_counts);
        SECTION("likes", "SELECT count(*) FROM likes",
                "SELECT user_id, post_id, active, edge_version, updated_at, count(*) OVER (PARTITION BY user_id), "
                "(count(*) FILTER (WHERE active) OVER (PARTITION BY user_id)) FROM likes ORDER BY user_id, post_id",
                hr_likes);
        SECTION("like_marks", "SELECT count(*) FROM like_marks",
                "SELECT post_id, liker_id, active, edge_version FROM like_marks ORDER BY post_id, liker_id", hr_marks);
        SECTION("comments", "SELECT count(*) FROM comments",
                "SELECT c.root_id, c.comment_id, c.post_author_id, c.post_id, c.author_id, c.parent_id, c.depth, c.body, "
                "c.state, c.entity_version, c.created_at, k.kids FROM comments c LEFT JOIN (SELECT parent_id, "
                "array_agg(comment_id ORDER BY comment_id) AS kids FROM comments WHERE parent_id IS NOT NULL "
                "GROUP BY parent_id) k ON k.parent_id = c.comment_id ORDER BY c.comment_id",
                hr_comments);
        SECTION("top_comments", "SELECT count(DISTINCT post_id) FROM comments WHERE parent_id IS NULL",
                "SELECT post_id, comment_id, count(*) OVER (PARTITION BY post_id) FROM comments "
                "WHERE parent_id IS NULL ORDER BY post_id, comment_id",
                hr_tops);
        SECTION("requests", "SELECT count(*) FROM request_results",
                "SELECT actor_id, request_key, action, args_hash, outcome, result::text, created_at FROM request_results "
                "ORDER BY actor_id, request_key",
                hr_requests);
        SECTION("s_profiles", "SELECT count(*) FROM s_profiles",
                "SELECT id, handle, display_name, active, version FROM s_profiles ORDER BY id", hr_profiles);
        SECTION("s_blocks", "SELECT count(*) FROM s_blocks WHERE lo_id <> hi_id",
                "SELECT least(lo_id, hi_id), greatest(lo_id, hi_id), "
                "CASE WHEN lo_id < hi_id THEN lo_blocks_hi ELSE hi_blocks_lo END, "
                "CASE WHEN lo_id < hi_id THEN hi_blocks_lo ELSE lo_blocks_hi END, version "
                "FROM s_blocks WHERE lo_id <> hi_id ORDER BY 1, 2",
                hr_sblocks);
        SECTION("blocked_peers", "SELECT 2 * count(*) FROM s_blocks WHERE lo_id <> hi_id AND (lo_blocks_hi OR hi_blocks_lo)",
                "SELECT x, y, count(*) OVER (PARTITION BY x) FROM (SELECT lo_id AS x, hi_id AS y FROM s_blocks "
                "WHERE lo_id <> hi_id AND (lo_blocks_hi OR hi_blocks_lo) UNION ALL SELECT hi_id, lo_id FROM s_blocks "
                "WHERE lo_id <> hi_id AND (lo_blocks_hi OR hi_blocks_lo)) b ORDER BY x, y",
                hr_peers);
        SECTION("s_tombstones", "SELECT count(*) FROM s_tombstones",
                "SELECT post_author_id, post_id FROM s_tombstones ORDER BY post_id", hr_tombs);
#undef SECTION

        hw_flush(x.h);
        sha256_final(x.h->sha, digest);
        x.h->sha = NULL;
        cell_hex_encode(digest, 32, hex);
        PopActiveSnapshot();
        SPI_finish();
        CommitTransactionCommand();
    }
    PG_CATCH();
    {
        ErrorData *ed;

        MemoryContextSwitchTo(oldcx);
        ed = CopyErrorData();
        FlushErrorState();
        ereport(LOG, (errmsg("cell: streaming rebuild hash failed: %s", ed->message)));
        FreeErrorData(ed);
        AbortCurrentTransaction();
        MemoryContextSwitchTo(oldcx);
        ok = false;
    }
    PG_END_TRY();

    MemoryContextSwitchTo(oldcx);
    MemoryContextDelete(tmp);
    if (x.h != NULL)
        pfree(x.h);
    return ok;
}

#endif /* !CELL_STANDALONE */
