/*
 * state_test.c — standalone tests of util.c, state.c and reads.c (Coder 1).
 *
 * Built by `make state_test` (scripts/pgxs.sh state_test) with -DCELL_STANDALONE: no server is linked. The memory
 * contexts, error reporting and printf family the sources need are stubbed here; the stubs track every
 * allocation so the tests can assert that reads do not leak.
 */
#include "state.h"

#include <stdarg.h>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <math.h>

/* ------------------------------------------------------------------------------------------------ */
/* Globals normally defined by cell.c                                                                */
/* ------------------------------------------------------------------------------------------------ */
char *cell_name = "cell1a";
int cell_group = 1;
char *cell_member = "a";
char *cell_members = "";
char *cell_all = "";
int cell_k = 1;
char *cell_secret = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
int cell_p_budget_mb = 128;
ClusterStatus *cell_status = NULL;
WriterSlot *cell_slots = NULL;

/* ------------------------------------------------------------------------------------------------ */
/* Stubs: printf family, error reporting, memory contexts                                            */
/* ------------------------------------------------------------------------------------------------ */
#undef vsnprintf
#undef snprintf
#undef sprintf
#undef vfprintf
#undef fprintf
#undef printf
#undef qsort
#undef vsprintf
#undef vprintf

int
pg_vsnprintf(char *str, size_t count, const char *fmt, va_list args)
{
    return vsnprintf(str, count, fmt, args);
}

int
pg_snprintf(char *str, size_t count, const char *fmt, ...)
{
    va_list ap;
    int r;

    va_start(ap, fmt);
    r = vsnprintf(str, count, fmt, ap);
    va_end(ap);
    return r;
}

int
pg_sprintf(char *str, const char *fmt, ...)
{
    va_list ap;
    int r;

    va_start(ap, fmt);
    r = vsprintf(str, fmt, ap);
    va_end(ap);
    return r;
}

int
pg_vfprintf(FILE *stream, const char *fmt, va_list args)
{
    return vfprintf(stream, fmt, args);
}

int
pg_fprintf(FILE *stream, const char *fmt, ...)
{
    va_list ap;
    int r;

    va_start(ap, fmt);
    r = vfprintf(stream, fmt, ap);
    va_end(ap);
    return r;
}

int
pg_printf(const char *fmt, ...)
{
    va_list ap;
    int r;

    va_start(ap, fmt);
    r = vprintf(fmt, ap);
    va_end(ap);
    return r;
}

void
pg_qsort(void *base, size_t nel, size_t elsize, int (*cmp) (const void *, const void *))
{
    qsort(base, nel, elsize, cmp);
}

int
pg_vsprintf(char *str, const char *fmt, va_list args)
{
    return vsprintf(str, fmt, args);
}

int
pg_vprintf(const char *fmt, va_list args)
{
    return vprintf(fmt, args);
}

bool
errstart(int elevel, const char *domain)
{
    return true;
}

bool
errstart_cold(int elevel, const char *domain)
{
    return true;
}

int
errmsg_internal(const char *fmt, ...)
{
    va_list ap;

    va_start(ap, fmt);
    fprintf(stderr, "error: ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n");
    va_end(ap);
    return 0;
}

void
errfinish(const char *filename, int lineno, const char *funcname)
{
    fprintf(stderr, "errfinish at %s:%d\n", filename, lineno);
    abort();
}

typedef struct Blk {
    struct Blk *prev, *next;
    struct TCtx *ctx;
    size_t size;
} Blk;                                  /* 32 bytes: keeps the payload 16-byte aligned */

typedef struct TCtx {
    struct MemoryContextData real;      /* opaque storage so the pointer can be used as a MemoryContext */
    Blk *head;
    struct TCtx *parent;
    struct TCtx *next_ctx;
    bool dead;
} TCtx;

static TCtx *all_ctx = NULL;
static long live_blocks = 0;

static TCtx *
tctx_new(TCtx *parent)
{
    TCtx *c = calloc(1, sizeof(TCtx));

    c->parent = parent;
    c->next_ctx = all_ctx;
    all_ctx = c;
    return c;
}

static TCtx root_ctx_storage;
MemoryContext TopMemoryContext = (MemoryContext) &root_ctx_storage;
MemoryContext CurrentMemoryContext = (MemoryContext) &root_ctx_storage;

static void *
blk_alloc(TCtx *c, size_t n, bool zero)
{
    Blk *b = malloc(sizeof(Blk) + n);

    if (b == NULL)
        abort();
    b->ctx = c;
    b->size = n;
    b->prev = NULL;
    b->next = c->head;
    if (c->head)
        c->head->prev = b;
    c->head = b;
    live_blocks++;
    if (zero)
        memset(b + 1, 0, n);
    return b + 1;
}

static void
blk_unlink(Blk *b)
{
    if (b->prev)
        b->prev->next = b->next;
    else
        b->ctx->head = b->next;
    if (b->next)
        b->next->prev = b->prev;
}

void *
MemoryContextAlloc(MemoryContext cx, Size size)
{
    return blk_alloc((TCtx *) cx, size, false);
}

void *
MemoryContextAllocZero(MemoryContext cx, Size size)
{
    return blk_alloc((TCtx *) cx, size, true);
}

void *
MemoryContextAllocExtended(MemoryContext cx, Size size, int flags)
{
    return blk_alloc((TCtx *) cx, size, (flags & MCXT_ALLOC_ZERO) != 0);
}

void *
palloc(Size size)
{
    return blk_alloc((TCtx *) CurrentMemoryContext, size, false);
}

void *
palloc0(Size size)
{
    return blk_alloc((TCtx *) CurrentMemoryContext, size, true);
}

void *
repalloc(void *p, Size size)
{
    Blk *b = (Blk *) p - 1;
    TCtx *c = b->ctx;
    Blk *nb;

    blk_unlink(b);
    nb = realloc(b, sizeof(Blk) + size);
    if (nb == NULL)
        abort();
    nb->size = size;
    nb->prev = NULL;
    nb->next = c->head;
    if (c->head)
        c->head->prev = nb;
    c->head = nb;
    return nb + 1;
}

void
pfree(void *p)
{
    Blk *b = (Blk *) p - 1;

    blk_unlink(b);
    live_blocks--;
    free(b);
}

MemoryContext
AllocSetContextCreateInternal(MemoryContext parent, const char *name, Size minContextSize, Size initBlockSize,
                              Size maxBlockSize)
{
    return (MemoryContext) tctx_new((TCtx *) parent);
}

MemoryContext
GenerationContextCreate(MemoryContext parent, const char *name, Size minContextSize, Size initBlockSize,
                        Size maxBlockSize)
{
    return (MemoryContext) tctx_new((TCtx *) parent);
}

void
MemoryContextDelete(MemoryContext cx)
{
    TCtx *c = (TCtx *) cx;

    for (TCtx *k = all_ctx; k; k = k->next_ctx)
        if (!k->dead && k->parent == c)
            MemoryContextDelete((MemoryContext) k);
    while (c->head)
    {
        Blk *b = c->head;

        blk_unlink(b);
        live_blocks--;
        free(b);
    }
    c->dead = true;
}

/* ------------------------------------------------------------------------------------------------ */
/* Test plumbing                                                                                     */
/* ------------------------------------------------------------------------------------------------ */
static int fails = 0;
static int checks = 0;

#define CHECK(c) do { checks++; if (!(c)) { fails++; fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c); } } while (0)
#define CHECKF(c, ...) do { checks++; if (!(c)) { fails++; fprintf(stderr, "FAIL %s:%d: ", __FILE__, __LINE__); \
    fprintf(stderr, __VA_ARGS__); fprintf(stderr, "\n"); } } while (0)

static uint64 rng_state = 88172645463325252ULL;

static uint64
rnd(void)
{
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

static uint32
rndn(uint32 n)
{
    return (uint32) (rnd() % n);
}

static void
seed_rng(uint64 s)
{
    rng_state = s * 0x9E3779B97F4A7C15ULL + 88172645463325252ULL;
    if (rng_state == 0)
        rng_state = 1;
    for (int i = 0; i < 4; i++)
        rnd();
}

/* ------------------------------------------------------------------------------------------------ */
/* A minimal JSON parser (validates what the renderers write)                                        */
/* ------------------------------------------------------------------------------------------------ */
typedef struct J J;
struct J {
    char t;                 /* n b d s a o */
    bool b;
    double d;
    char *s;
    uint32 slen;
    int n;
    J **v;
    char **k;
};

static void
skip_ws(const char **p)
{
    while (**p == ' ' || **p == '\n' || **p == '\t' || **p == '\r')
        (*p)++;
}

static J *jparse_value(const char **p);

static char *
jparse_string(const char **p, uint32 *len)
{
    char *out = malloc(strlen(*p) + 1);
    uint32 n = 0;

    if (**p != '"')
    {
        free(out);
        return NULL;
    }
    (*p)++;
    while (**p && **p != '"')
    {
        unsigned char c = (unsigned char) **p;

        if (c < 0x20)
        {
            free(out);
            return NULL;            /* raw control characters are not allowed */
        }
        if (c == '\\')
        {
            (*p)++;
            switch (**p)
            {
                case '"': out[n++] = '"'; break;
                case '\\': out[n++] = '\\'; break;
                case '/': out[n++] = '/'; break;
                case 'b': out[n++] = '\b'; break;
                case 'f': out[n++] = '\f'; break;
                case 'n': out[n++] = '\n'; break;
                case 'r': out[n++] = '\r'; break;
                case 't': out[n++] = '\t'; break;
                case 'u':
                    {
                        unsigned cp = 0;

                        for (int i = 1; i <= 4; i++)
                        {
                            char h = (*p)[i];
                            int v = (h >= '0' && h <= '9') ? h - '0' : (h >= 'a' && h <= 'f') ? h - 'a' + 10 :
                                (h >= 'A' && h <= 'F') ? h - 'A' + 10 : -1;

                            if (v < 0)
                            {
                                free(out);
                                return NULL;
                            }
                            cp = cp * 16 + (unsigned) v;
                        }
                        *p += 4;
                        if (cp < 0x80)
                            out[n++] = (char) cp;
                        else if (cp < 0x800)
                        {
                            out[n++] = (char) (0xc0 | (cp >> 6));
                            out[n++] = (char) (0x80 | (cp & 63));
                        }
                        else
                        {
                            out[n++] = (char) (0xe0 | (cp >> 12));
                            out[n++] = (char) (0x80 | ((cp >> 6) & 63));
                            out[n++] = (char) (0x80 | (cp & 63));
                        }
                        break;
                    }
                default:
                    free(out);
                    return NULL;
            }
            (*p)++;
            continue;
        }
        out[n++] = (char) c;
        (*p)++;
    }
    if (**p != '"')
    {
        free(out);
        return NULL;
    }
    (*p)++;
    out[n] = '\0';
    *len = n;
    return out;
}

static J *
jnew(char t)
{
    J *j = calloc(1, sizeof(J));

    j->t = t;
    return j;
}

static J *
jparse_value(const char **p)
{
    J *j;

    skip_ws(p);
    if (**p == '{')
    {
        j = jnew('o');
        (*p)++;
        skip_ws(p);
        if (**p == '}')
        {
            (*p)++;
            return j;
        }
        for (;;)
        {
            uint32 kl;
            char *k;
            J *v;

            skip_ws(p);
            k = jparse_string(p, &kl);
            if (!k)
                return NULL;
            skip_ws(p);
            if (**p != ':')
                return NULL;
            (*p)++;
            v = jparse_value(p);
            if (!v)
                return NULL;
            j->k = realloc(j->k, sizeof(char *) * (j->n + 1));
            j->v = realloc(j->v, sizeof(J *) * (j->n + 1));
            j->k[j->n] = k;
            j->v[j->n] = v;
            j->n++;
            skip_ws(p);
            if (**p == ',')
            {
                (*p)++;
                continue;
            }
            if (**p == '}')
            {
                (*p)++;
                return j;
            }
            return NULL;
        }
    }
    if (**p == '[')
    {
        j = jnew('a');
        (*p)++;
        skip_ws(p);
        if (**p == ']')
        {
            (*p)++;
            return j;
        }
        for (;;)
        {
            J *v = jparse_value(p);

            if (!v)
                return NULL;
            j->v = realloc(j->v, sizeof(J *) * (j->n + 1));
            j->v[j->n++] = v;
            skip_ws(p);
            if (**p == ',')
            {
                (*p)++;
                continue;
            }
            if (**p == ']')
            {
                (*p)++;
                return j;
            }
            return NULL;
        }
    }
    if (**p == '"')
    {
        j = jnew('s');
        j->s = jparse_string(p, &j->slen);
        return j->s ? j : NULL;
    }
    if (strncmp(*p, "true", 4) == 0)
    {
        j = jnew('b');
        j->b = true;
        *p += 4;
        return j;
    }
    if (strncmp(*p, "false", 5) == 0)
    {
        j = jnew('b');
        *p += 5;
        return j;
    }
    if (strncmp(*p, "null", 4) == 0)
    {
        j = jnew('n');
        *p += 4;
        return j;
    }
    {
        char *end;
        double d = strtod(*p, &end);

        if (end == *p)
            return NULL;
        j = jnew('d');
        j->d = d;
        *p = end;
        return j;
    }
}

static J *
jparse(const char *text, uint32 n)
{
    char *z = malloc(n + 1);
    const char *p = z;
    J *j;

    memcpy(z, text, n);
    z[n] = '\0';
    j = jparse_value(&p);
    skip_ws(&p);
    if (j && *p != '\0')
        j = NULL;
    /* z is intentionally kept: strings were copied, but keep it simple and leak the small buffer */
    free(z);
    return j;
}

static J *
jget(const J *o, const char *key)
{
    if (!o || o->t != 'o')
        return NULL;
    for (int i = 0; i < o->n; i++)
        if (strcmp(o->k[i], key) == 0)
            return o->v[i];
    return NULL;
}

static const char *
jstr(const J *j)
{
    return (j && j->t == 's') ? j->s : NULL;
}

static void
jfree(J *j)
{
    if (!j)
        return;
    for (int i = 0; i < j->n; i++)
    {
        jfree(j->v[i]);
        if (j->k)
            free(j->k[i]);
    }
    free(j->v);
    free(j->k);
    free(j->s);
    free(j);
}

/* ------------------------------------------------------------------------------------------------ */
/* UUID helpers                                                                                      */
/* ------------------------------------------------------------------------------------------------ */
#define NOW INT64CONST(110000040000)
#define DAY INT64CONST(86400000)

static pg_uuid_t
mkid(int64 ms, uint64 r)
{
    pg_uuid_t u;

    u.data[0] = (uint8) (ms >> 40);
    u.data[1] = (uint8) (ms >> 32);
    u.data[2] = (uint8) (ms >> 24);
    u.data[3] = (uint8) (ms >> 16);
    u.data[4] = (uint8) (ms >> 8);
    u.data[5] = (uint8) ms;
    u.data[6] = (uint8) (0x70 | ((r >> 60) & 0x0f));
    u.data[7] = (uint8) (r >> 52);
    for (int i = 0; i < 8; i++)
        u.data[8 + i] = (uint8) (r >> (8 * i));
    u.data[8] = (uint8) ((u.data[8] & 0x3f) | 0x80);
    return u;
}

static pg_uuid_t
n2u(uint64 n)
{
    pg_uuid_t u;

    memset(&u, 0, sizeof(u));
    for (int i = 0; i < 8; i++)
        u.data[15 - i] = (uint8) (n >> (8 * i));
    return u;
}

static pg_uuid_t
rand_uuid_in_shard(int shard)
{
    for (;;)
    {
        pg_uuid_t u;

        for (int i = 0; i < 16; i++)
            u.data[i] = (uint8) rnd();
        if (shard < 0 || shard_of_uuid(&u) == shard)
            return u;
    }
}

static char *
utxt(const pg_uuid_t *u)
{
    static char bufs[8][37];
    static int k = 0;
    char *b = bufs[k++ & 7];

    uuid_to_text(u, b);
    return b;
}

/* ------------------------------------------------------------------------------------------------ */
/* Effect builders                                                                                   */
/* ------------------------------------------------------------------------------------------------ */
typedef struct Eb {
    uint8 *p;
    uint32 n;
    uint8 kind;
    int shard;              /* owner group (shard), -1 = every group */
} Eb;

static Eb
eb_done(Buf *b, uint8 kind, int shard)
{
    Eb e;

    e.p = malloc(b->len);
    memcpy(e.p, b->data, b->len);
    e.n = b->len;
    e.kind = kind;
    e.shard = shard;
    pfree(b->data);
    return e;
}

#define EBEGIN(kind) Buf b; uint32 m; buf_init(&b, 128); m = effect_begin(&b, kind)
#define EEND(kind, shard) effect_end(&b, m); return eb_done(&b, kind, shard)

static Eb
ef_user(const pg_uuid_t *id, const char *h, const char *dn, bool active, uint64 ver, int64 created, bool has_del,
        int64 del, int shard)
{
    EBEGIN(EF_USER);
    buf_uuid(&b, id);
    buf_str(&b, h, (uint32) strlen(h));
    buf_str(&b, dn, (uint32) strlen(dn));
    buf_u8(&b, active);
    buf_u64(&b, ver);
    buf_i64(&b, created);
    buf_u8(&b, has_del);
    buf_i64(&b, del);
    EEND(EF_USER, shard);
}

static Eb
ef_handle(const char *h, const pg_uuid_t *u, int64 created, int shard)
{
    EBEGIN(EF_HANDLE);
    buf_str(&b, h, (uint32) strlen(h));
    buf_uuid(&b, u);
    buf_i64(&b, created);
    EEND(EF_HANDLE, shard);
}

static Eb
ef_follow(const pg_uuid_t *a, const pg_uuid_t *c, bool active, uint64 ver, int64 upd, int shard)
{
    EBEGIN(EF_FOLLOW);
    buf_uuid(&b, a);
    buf_uuid(&b, c);
    buf_u8(&b, active);
    buf_u64(&b, ver);
    buf_i64(&b, upd);
    EEND(EF_FOLLOW, shard);
}

static Eb
ef_post_kc(uint8 kind, const pg_uuid_t *author, const pg_uuid_t *id, int64 ts, const char *body, bool has_media,
           const char *media, bool live, uint64 ver, bool has_del, int64 del, int shard, uint32 cnt, uint64 cver)
{
    EBEGIN(kind);
    buf_uuid(&b, author);
    buf_uuid(&b, id);
    buf_i64(&b, ts);
    buf_str(&b, body, (uint32) strlen(body));
    buf_u8(&b, has_media);
    buf_str(&b, media, (uint32) strlen(media));
    buf_u8(&b, live);
    buf_u64(&b, ver);
    buf_u8(&b, has_del);
    buf_i64(&b, del);
    buf_u32(&b, cnt);
    buf_u64(&b, cver);
    EEND(kind, shard);
}

/* a post effect that carries no count (create_post and delete_post: 0, 0) */
static Eb
ef_post_k(uint8 kind, const pg_uuid_t *author, const pg_uuid_t *id, int64 ts, const char *body, bool has_media,
          const char *media, bool live, uint64 ver, bool has_del, int64 del, int shard)
{
    return ef_post_kc(kind, author, id, ts, body, has_media, media, live, ver, has_del, del, shard, 0, 0);
}

static Eb
ef_like(const pg_uuid_t *u, const pg_uuid_t *pa, const pg_uuid_t *p, bool active, uint64 ver, int64 upd, int shard)
{
    EBEGIN(EF_LIKE);
    buf_uuid(&b, u);
    buf_uuid(&b, pa);
    buf_uuid(&b, p);
    buf_u8(&b, active);
    buf_u64(&b, ver);
    buf_i64(&b, upd);
    EEND(EF_LIKE, shard);
}

static Eb
ef_block(const pg_uuid_t *lo, const pg_uuid_t *hi, bool a, bool c, uint64 ver, int shard)
{
    EBEGIN(EF_BLOCK);
    buf_uuid(&b, lo);
    buf_uuid(&b, hi);
    buf_u8(&b, a);
    buf_u8(&b, c);
    buf_u64(&b, ver);
    buf_i64(&b, 5);
    EEND(EF_BLOCK, shard);
}

static Eb
ef_comment(const pg_uuid_t *root, const pg_uuid_t *id, const pg_uuid_t *pa, const pg_uuid_t *post,
           const pg_uuid_t *author, bool has_parent, const pg_uuid_t *parent, uint8 depth, const char *body,
           bool live, uint64 ver, int64 created, int shard)
{
    pg_uuid_t z;

    memset(&z, 0, sizeof(z));
    {
        EBEGIN(EF_COMMENT);
        buf_uuid(&b, root);
        buf_uuid(&b, id);
        buf_uuid(&b, pa);
        buf_uuid(&b, post);
        buf_uuid(&b, author);
        buf_u8(&b, has_parent);
        buf_uuid(&b, has_parent ? parent : &z);
        buf_u8(&b, depth);
        buf_str(&b, body, (uint32) strlen(body));
        buf_u8(&b, live);
        buf_u64(&b, ver);
        buf_i64(&b, created);
        EEND(EF_COMMENT, shard);
    }
}

static Eb
ef_request(const pg_uuid_t *actor, const pg_uuid_t *key, const char *action, bool has_hash, uint8 hv,
           const char *outcome, const char *result, int64 created, int shard)
{
    uint8 hash[32];

    memset(hash, has_hash ? hv : 0, 32);
    {
        EBEGIN(EF_REQUEST);
        buf_uuid(&b, actor);
        buf_uuid(&b, key);
        buf_str(&b, action, (uint32) strlen(action));
        buf_u8(&b, has_hash);
        buf_put(&b, hash, 32);
        buf_str(&b, outcome, (uint32) strlen(outcome));
        buf_str(&b, result, (uint32) strlen(result));
        buf_i64(&b, created);
        EEND(EF_REQUEST, shard);
    }
}

static Eb
ef_mark(const pg_uuid_t *pa, const pg_uuid_t *p, const pg_uuid_t *liker, bool active, uint64 ver, int shard)
{
    EBEGIN(EF_LIKE_MARK);
    buf_uuid(&b, pa);
    buf_uuid(&b, p);
    buf_uuid(&b, liker);
    buf_u8(&b, active);
    buf_u64(&b, ver);
    EEND(EF_LIKE_MARK, shard);
}

static Eb
ef_profile(const pg_uuid_t *id, const char *h, const char *dn, bool active, uint64 ver)
{
    EBEGIN(EF_PROFILE);
    buf_uuid(&b, id);
    buf_str(&b, h, (uint32) strlen(h));
    buf_str(&b, dn, (uint32) strlen(dn));
    buf_u8(&b, active);
    buf_u64(&b, ver);
    EEND(EF_PROFILE, -1);
}

static Eb
ef_tomb(const pg_uuid_t *pa, const pg_uuid_t *p)
{
    EBEGIN(EF_TOMBSTONE);
    buf_uuid(&b, pa);
    buf_uuid(&b, p);
    EEND(EF_TOMBSTONE, -1);
}

/* kind 12: the count of a post and the version of its post_counts row; `shard` = the post's group (-2: P traffic) */
static Eb
ef_count_sh(const pg_uuid_t *pa, const pg_uuid_t *p, uint32 n, uint64 ver, int shard)
{
    EBEGIN(EF_COUNT);
    buf_uuid(&b, pa);
    buf_uuid(&b, p);
    buf_u32(&b, n);
    buf_u64(&b, ver);
    EEND(EF_COUNT, shard);
}

static Eb
ef_count(const pg_uuid_t *pa, const pg_uuid_t *p, uint32 n, uint64 ver)
{
    return ef_count_sh(pa, p, n, ver, -2);
}

/* Apply a list of effects in the given order, grouped into batches of 1..max_batch. */
static void
apply_list(State *s, Eb *list, int n, const int *order, int max_batch, int only_shard)
{
    /* two passes: every effect but the counts, then the counts (a count of a post that is not in memory is dropped;
     * in production a post's effect always precedes its counts, the order inside each pass is the caller's) */
    for (int pass = 0; pass < 2; pass++)
    {
        int i = 0;

        while (i < n)
        {
            int take = 1 + (int) rndn((uint32) max_batch);
            Buf b;
            int cnt = 0;

            buf_init(&b, 256);
            batch_begin(&b);
            for (; take > 0 && i < n; i++)
            {
                const Eb *e = &list[order ? order[i] : i];

                if ((e->kind == EF_COUNT) != (pass == 1))
                    continue;
                if (only_shard >= 0 && e->shard >= 0 && e->shard != only_shard)
                    continue;
                buf_put(&b, e->p, e->n);
                cnt++;
                take--;
            }
            batch_end(&b, (uint32) cnt);
            if (cnt > 0)
                state_apply_batch(s, b.data, b.len);
            pfree(b.data);
        }
    }
}

static int *
shuffled(int n)
{
    int *o = malloc(sizeof(int) * (n + 1));

    for (int i = 0; i < n; i++)
        o[i] = i;
    for (int i = n - 1; i > 0; i--)
    {
        int j = (int) rndn((uint32) (i + 1));
        int t = o[i];

        o[i] = o[j];
        o[j] = t;
    }
    return o;
}

/* ------------------------------------------------------------------------------------------------ */
/* The random world: effects plus the truth they must produce                                        */
/* ------------------------------------------------------------------------------------------------ */
#define MAXU 40
#define MAXP 420
#define MAXC 600

typedef struct World {
    int nu;
    pg_uuid_t uid[MAXU];
    bool uactive[MAXU];
    char handle[MAXU][16];
    char dname[MAXU][40];
    int shard[MAXU];
    bool follow[MAXU][MAXU];
    bool block[MAXU][MAXU];             /* symmetric: blocked either way */
    int np;
    struct {
        int author;
        pg_uuid_t id;
        int64 ts;
        char body[80];
        bool has_media;
        char media[24];
        bool live;
    } post[MAXP];
    bool liked[MAXU][MAXP];
    int cnt[MAXP];                      /* the running like count of a post and the version of its last count effect */
    uint64 cver[MAXP];
    int nc;
    struct {
        int post;
        pg_uuid_t id, root;
        int author;
        int parent;
        int depth;
        char body[48];
        bool live;
    } com[MAXC];
    Eb *eff;
    int neff, cap;
    int nreq;
    struct {
        pg_uuid_t actor, key;
        char action[16];
        bool has_hash;
        uint8 hv;
        char result[40];
        int shard;
    } req[16];
} World;

static void
w_add(World *w, Eb e)
{
    if (w->neff == w->cap)
    {
        w->cap = w->cap ? w->cap * 2 : 256;
        w->eff = realloc(w->eff, sizeof(Eb) * w->cap);
    }
    w->eff[w->neff++] = e;
}

static const char *words[] = {"alpha", "beta \"quoted\"", "line\nbreak", "tab\there", "back\\slash", "caf\xc3\xa9 \xe2\x9c\x93",
                              "emoji \xf0\x9f\x98\x80", "ctl\x01\x1f", "plain", "slash/ok", "<b>&amp;</b>"};

static void
gen_world(World *w, uint64 seed, int nu, int np, int k)
{
    int tops_by_post[MAXP];

    memset(w, 0, sizeof(*w));
    seed_rng(seed);
    cell_k = k;
    w->nu = nu;
    for (int i = 0; i < nu; i++)
    {
        int sh = k > 1 ? (int) rndn((uint32) k) : 0;
        bool active = rndn(100) < 85;

        w->shard[i] = sh;
        w->uid[i] = rand_uuid_in_shard(sh);
        w->uactive[i] = active;
        snprintf(w->handle[i], sizeof(w->handle[i]), "h%d_%d", (int) (seed % 100), i);
        snprintf(w->dname[i], sizeof(w->dname[i]), "%s %d", words[rndn(11)], i);
        if (!active)
        {
            w_add(w, ef_user(&w->uid[i], w->handle[i], "old name", true, 1, NOW - 10 * DAY, false, 0, sh));
            w_add(w, ef_profile(&w->uid[i], w->handle[i], "old name", true, 1));
        }
        w_add(w, ef_user(&w->uid[i], w->handle[i], w->dname[i], active, active ? 1 : 2, NOW - 10 * DAY, !active,
                         NOW - DAY, sh));
        w_add(w, ef_profile(&w->uid[i], w->handle[i], w->dname[i], active, active ? 1 : 2));
        w_add(w, ef_handle(w->handle[i], &w->uid[i], NOW - 10 * DAY, sh));
    }
    w_add(w, ef_handle("reserved", &w->uid[0], NOW - 10 * DAY, 0));

    for (int a = 0; a < nu; a++)
        for (int b = 0; b < nu; b++)
            if (a != b && rndn(100) < 30)
            {
                int toggles = 1 + (int) rndn(3);
                bool act = false;

                for (int v = 1; v <= toggles; v++)
                {
                    act = (v == 1) || rndn(100) < 60;
                    w_add(w, ef_follow(&w->uid[a], &w->uid[b], act, (uint64) v, NOW, w->shard[a]));
                }
                w->follow[a][b] = act;
            }

    w->np = np;
    for (int p = 0; p < np; p++)
    {
        int a = (int) rndn((uint32) nu);
        int64 ts = NOW - (int64) rndn((uint32) (10 * 24 * 3600)) * 1000 - (int64) rndn(1000);
        bool live = rndn(100) < 85;
        bool media = rndn(100) < 30;

        w->post[p].author = a;
        w->post[p].id = mkid(ts, rnd());
        w->post[p].ts = ts;
        snprintf(w->post[p].body, sizeof(w->post[p].body), "post %d %s", p, words[rndn(11)]);
        w->post[p].has_media = media;
        snprintf(w->post[p].media, sizeof(w->post[p].media), media ? "m/%d" : "", (int) rndn(1000));
        w->post[p].live = live;
        if (!live)
        {
            w_add(w, ef_post_k(EF_POST, &w->uid[a], &w->post[p].id, ts, "x", false, "", true, 1, false, 0, w->shard[a]));
            w_add(w, ef_post_k(EF_POST, &w->uid[a], &w->post[p].id, ts, "", false, "", false, 2, true, ts + 1000,
                               w->shard[a]));
            w_add(w, ef_tomb(&w->uid[a], &w->post[p].id));
        }
        else
            w_add(w, ef_post_k(EF_POST, &w->uid[a], &w->post[p].id, ts, w->post[p].body, media, w->post[p].media, true,
                               1, false, 0, w->shard[a]));
    }
    for (int u = 0; u < nu; u++)
        for (int p = 0; p < np; p++)
            if (rndn(100) < 10)
            {
                int n = 1 + (int) rndn(3);
                bool act = false, prev = false;

                for (int v = 1; v <= n; v++)
                {
                    act = rndn(100) < 60;
                    w_add(w, ef_like(&w->uid[u], &w->uid[w->post[p].author], &w->post[p].id, act, (uint64) v, NOW,
                                     w->shard[u]));
                    w_add(w, ef_mark(&w->uid[w->post[p].author], &w->post[p].id, &w->uid[u], act, (uint64) v,
                                     w->shard[w->post[p].author]));
                    /* the count effect the writer emits for a mark change: the flip, and the next version */
                    w->cnt[p] += (int) act - (int) prev;
                    prev = act;
                    w->cver[p]++;
                    w_add(w, ef_count_sh(&w->uid[w->post[p].author], &w->post[p].id, (uint32) w->cnt[p], w->cver[p],
                                         w->shard[w->post[p].author]));
                }
                w->liked[u][p] = act;
            }
    for (int a = 0; a < nu; a++)
        for (int b = a + 1; b < nu; b++)
            if (rndn(100) < 8)
            {
                int n = 1 + (int) rndn(2);
                bool x = false, y = false;
                const pg_uuid_t *lo = cell_uuid_cmp(&w->uid[a], &w->uid[b]) < 0 ? &w->uid[a] : &w->uid[b];
                const pg_uuid_t *hi = lo == &w->uid[a] ? &w->uid[b] : &w->uid[a];

                for (int v = 1; v <= n; v++)
                {
                    x = rndn(2);
                    y = rndn(100) < 40;
                    w_add(w, ef_block(lo, hi, x, y, (uint64) v, -1));
                }
                w->block[a][b] = w->block[b][a] = x || y;
            }
    /* comments */
    memset(tops_by_post, 0, sizeof(tops_by_post));
    for (int p = 0; p < np; p++)
    {
        int n, first = w->nc;

        if (rndn(100) >= 40)
            continue;
        n = 1 + (int) rndn(13);
        for (int i = 0; i < n && w->nc < MAXC; i++)
        {
            int c = w->nc++;
            int64 created = NOW - (int64) rndn((uint32) DAY / 1000) * 1000;
            int par = (w->nc - 1 == first || rndn(100) < 40) ? -1 : first + (int) rndn((uint32) (c - first));
            int a = (int) rndn((uint32) nu);
            bool live = rndn(100) < 85;

            w->com[c].post = p;
            w->com[c].id = mkid(created, rnd() ^ (uint64) c);
            w->com[c].author = a;
            w->com[c].parent = par;
            w->com[c].depth = par < 0 ? 0 : w->com[par].depth + 1;
            w->com[c].root = par < 0 ? w->com[c].id : w->com[par].root;
            snprintf(w->com[c].body, sizeof(w->com[c].body), "c%d %s", c, words[rndn(11)]);
            w->com[c].live = live;
            if (!live)
                w_add(w, ef_comment(&w->com[c].root, &w->com[c].id, &w->uid[w->post[p].author], &w->post[p].id,
                                    &w->uid[a], par >= 0, par >= 0 ? &w->com[par].id : NULL, (uint8) w->com[c].depth,
                                    "orig", true, 1, created, w->shard[w->post[p].author]));
            w_add(w, ef_comment(&w->com[c].root, &w->com[c].id, &w->uid[w->post[p].author], &w->post[p].id, &w->uid[a],
                                par >= 0, par >= 0 ? &w->com[par].id : NULL, (uint8) w->com[c].depth,
                                live ? w->com[c].body : "", live, live ? 1 : 2, created, w->shard[w->post[p].author]));
        }
    }
    for (int i = 0; i < 5; i++)
    {
        w->req[i].actor = w->uid[rndn((uint32) nu)];
        w->req[i].key = mkid(NOW - 1000 - i, rnd());
        snprintf(w->req[i].action, sizeof(w->req[i].action), "%s", i % 2 ? "like" : "create_post");
        w->req[i].has_hash = i % 2 == 0;
        w->req[i].hv = (uint8) (i + 1);
        snprintf(w->req[i].result, sizeof(w->req[i].result), "{\"k\": [1, 2], \"post_id\": \"%d\"}", i);
        w->req[i].shard = 0;
        w_add(w, ef_request(&w->req[i].actor, &w->req[i].key, w->req[i].action, w->req[i].has_hash, w->req[i].hv, "ok",
                            w->req[i].result, NOW - 500, 0));
    }
    w->nreq = 5;
}

static void
free_world(World *w)
{
    for (int i = 0; i < w->neff; i++)
        free(w->eff[i].p);
    free(w->eff);
}

/* ------------------------------------------------------------------------------------------------ */
/* Read helpers                                                                                      */
/* ------------------------------------------------------------------------------------------------ */
typedef struct R {
    int oc;
    J *root;            /* parsed body */
    J *result;          /* root.result */
} R;

static void
r_free(R *r)
{
    jfree(r->root);
}

static void
r_parse(R *r, Buf *b, int oc)
{
    r->oc = oc;
    r->root = jparse(b->data, b->len);
    CHECKF(r->root != NULL, "response is not valid JSON: %.*s", (int) b->len, b->data);
    r->result = jget(r->root, "result");
    if (r->root)
    {
        const char *o = jstr(jget(r->root, "outcome"));

        CHECKF(o && strcmp(o, cell_outcome_names[oc]) == 0, "outcome field %s vs code %d", o ? o : "(null)", oc);
        CHECK((oc == OC_OK) == (r->result != NULL));
        CHECK(r->root->n == (oc == OC_OK ? 2 : 1));
    }
}

static void
credof(const pg_uuid_t *u, char out[16])
{
    cred_make(u, out);
}

static bool feed_tolerates_scatter;     /* the fuzz evicts P at random: a page may legitimately need a scatter */

static R
do_feed(State *s, const pg_uuid_t *viewer, const char *cursor, long *leak)
{
    long before = live_blocks;
    FeedLocal *fl = malloc(sizeof(FeedLocal));
    Buf err, out;
    char cred[16];
    R r;
    int oc;

    credof(viewer, cred);
    buf_init(&err, 64);
    buf_init(&out, 256);
    oc = read_feed_local(s, viewer, cred, cursor, cursor ? (uint32) strlen(cursor) : 0, fl, &err);
    if (oc != OC_OK)
    {
        r_parse(&r, &err, oc);
    }
    else
    {
        CHECK(feed_tolerates_scatter || !fl->need_scatter);
        oc = read_feed_render(s, viewer, fl, NULL, 0, false, &out);
        r_parse(&r, &out, oc);
    }
    pfree(err.data);
    pfree(out.data);
    free(fl);
    if (leak)
        *leak += live_blocks - before;
    return r;
}

#define READ_WRAP(call) \
    long before = live_blocks; \
    Buf out; \
    char cred[16]; \
    R r; \
    int oc; \
    credof(viewer, cred); \
    buf_init(&out, 256); \
    oc = call; \
    r_parse(&r, &out, oc); \
    pfree(out.data); \
    if (leak) *leak += live_blocks - before; \
    return r

static R
do_post(State *s, const pg_uuid_t *viewer, const pg_uuid_t *author, const pg_uuid_t *post, long *leak)
{
    READ_WRAP(read_post(s, viewer, cred, author, post, &out));
}

static R
do_author(State *s, const pg_uuid_t *viewer, const pg_uuid_t *author, const char *cursor, long *leak)
{
    READ_WRAP(read_author_posts(s, viewer, cred, author, cursor, cursor ? (uint32) strlen(cursor) : 0, &out));
}

static R
do_comments(State *s, const pg_uuid_t *viewer, const pg_uuid_t *author, const pg_uuid_t *post, const char *cursor,
            long *leak)
{
    READ_WRAP(read_comments(s, viewer, cred, author, post, cursor, cursor ? (uint32) strlen(cursor) : 0, &out));
}

static R
do_replies(State *s, const pg_uuid_t *viewer, const pg_uuid_t *author, const pg_uuid_t *post, const pg_uuid_t *comment,
           const pg_uuid_t *top, const char *cursor, long *leak)
{
    READ_WRAP(read_replies(s, viewer, cred, author, post, comment, top, cursor, cursor ? (uint32) strlen(cursor) : 0,
                           &out));
}

static R
do_following(State *s, const pg_uuid_t *viewer, const char *cursor, long *leak)
{
    READ_WRAP(read_following(s, viewer, cred, cursor, cursor ? (uint32) strlen(cursor) : 0, &out));
}

static R
do_lookup_user(State *s, const pg_uuid_t *viewer, const pg_uuid_t *subject, long *leak)
{
    READ_WRAP(read_lookup_user(s, viewer, cred, subject, &out));
}

static R
do_lookup_handle(State *s, const pg_uuid_t *viewer, const char *handle, long *leak)
{
    READ_WRAP(read_lookup_handle(s, viewer, cred, handle, (uint32) strlen(handle), &out));
}

static R
do_request(State *s, const pg_uuid_t *viewer, const pg_uuid_t *key, long *leak)
{
    READ_WRAP(read_request_outcome(s, viewer, cred, key, &out));
}

/* Collect the string field `key` of every element of array `arr` into a malloc'ed array of malloc'ed strings. */
static char **
col_strings(const J *arr, const char *key, int *n)
{
    char **v = calloc((size_t) (arr ? arr->n : 0) + 1, sizeof(char *));

    *n = arr ? arr->n : 0;
    for (int i = 0; i < *n; i++)
    {
        const J *e = arr->v[i];
        const char *s = key ? jstr(jget(e, key)) : jstr(e);

        v[i] = strdup(s ? s : "(missing)");
    }
    return v;
}

static void
free_strings(char **v, int n)
{
    for (int i = 0; i < n; i++)
        free(v[i]);
    free(v);
}

/* Walk every page of a paged read; fn(cursor) returns the response. Returns all items (strings of `key`). */
typedef R (*PageFn)(void *ctx, const char *cursor);

static char **
walk_pages(PageFn fn, void *ctx, const char *list, const char *key, int *total, int *sizes, int *npages)
{
    char **all = NULL;
    char *cursor = NULL;

    *total = 0;
    *npages = 0;
    for (int guard = 0; guard < 1000; guard++)
    {
        R r = fn(ctx, cursor);
        int n;
        char **v;
        const J *nc;

        free(cursor);
        cursor = NULL;
        CHECKF(r.oc == OC_OK, "paging step failed with outcome %d", r.oc);
        if (r.oc != OC_OK)
        {
            r_free(&r);
            break;
        }
        v = col_strings(jget(r.result, list), key, &n);
        all = realloc(all, sizeof(char *) * (*total + n + 1));
        for (int i = 0; i < n; i++)
            all[*total + i] = v[i];
        free(v);
        *total += n;
        if (sizes && *npages < 200)
            sizes[*npages] = n;
        (*npages)++;
        nc = jget(r.result, "next_cursor");
        CHECK(nc != NULL);
        if (nc && nc->t == 's')
            cursor = strdup(nc->s);
        r_free(&r);
        if (!cursor)
            break;
    }
    free(cursor);
    return all;
}

/* ------------------------------------------------------------------------------------------------ */
/* Naive references over the truth                                                                   */
/* ------------------------------------------------------------------------------------------------ */
static int
cmp_uuid_desc(const void *a, const void *b)
{
    return cell_uuid_cmp((const pg_uuid_t *) b, (const pg_uuid_t *) a);
}

static int
cmp_uuid_asc(const void *a, const void *b)
{
    return cell_uuid_cmp((const pg_uuid_t *) a, (const pg_uuid_t *) b);
}

static bool
w_user_ok(const World *w, int viewer, int u)
{
    return w->uactive[u] && (u == viewer || !w->block[viewer][u]);
}

static int
naive_feed(const World *w, int viewer, pg_uuid_t *out)
{
    int n = 0;

    for (int p = 0; p < w->np; p++)
    {
        int a = w->post[p].author;

        if (!w->post[p].live || w->post[p].ts < NOW - 7 * DAY)
            continue;
        if (a == viewer || (w->follow[viewer][a] && w_user_ok(w, viewer, a)))
            out[n++] = w->post[p].id;
    }
    qsort(out, (size_t) n, sizeof(pg_uuid_t), cmp_uuid_desc);
    return n;
}

static int
w_like_count(const World *w, int p)
{
    int n = 0;

    for (int u = 0; u < w->nu; u++)
        n += w->liked[u][p];
    return n;
}

static int
w_post_index(const World *w, const pg_uuid_t *id)
{
    for (int p = 0; p < w->np; p++)
        if (cell_uuid_cmp(&w->post[p].id, id) == 0)
            return p;
    return -1;
}

static int
w_user_index(const World *w, const char *txt)
{
    for (int u = 0; u < w->nu; u++)
        if (strcmp(utxt(&w->uid[u]), txt) == 0)
            return u;
    return -1;
}

static void
check_post_view(const World *w, int viewer, const J *v)
{
    const char *pid = jstr(jget(v, "post_id"));
    pg_uuid_t id;
    int p;
    char ts[25];

    CHECK(v && v->n == 9);
    if (!pid || !uuid_from_text(pid, &id))
    {
        CHECK(false);
        return;
    }
    p = w_post_index(w, &id);
    CHECK(p >= 0);
    if (p < 0)
        return;
    {
        int a = w->post[p].author;

        CHECK(strcmp(jstr(jget(v, "author_id")), utxt(&w->uid[a])) == 0);
        CHECK(strcmp(jstr(jget(v, "author_handle")), w->handle[a]) == 0);
        CHECK(strcmp(jstr(jget(v, "author_display_name")), w->dname[a]) == 0);
        CHECKF(strcmp(jstr(jget(v, "text")), w->post[p].body) == 0, "text %s vs %s", jstr(jget(v, "text")),
               w->post[p].body);
        if (w->post[p].has_media)
            CHECK(strcmp(jstr(jget(v, "media")), w->post[p].media) == 0);
        else
            CHECK(jget(v, "media") && jget(v, "media")->t == 'n');
        rfc3339_ms(w->post[p].ts, ts);
        CHECK(strcmp(jstr(jget(v, "created_at")), ts) == 0);
        CHECKF((int) jget(v, "like_count")->d == w_like_count(w, p), "like_count %d vs %d",
               (int) jget(v, "like_count")->d, w_like_count(w, p));
        CHECK(jget(v, "viewer_liked")->b == w->liked[viewer][p]);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: util                                                                                       */
/* ------------------------------------------------------------------------------------------------ */
static void
test_util(void)
{
    char t[37];
    pg_uuid_t u, v;
    Buf b;
    Rd r;
    char ts[25];
    char mac[16];
    char out[64];

    /* FNV-1a vectors */
    CHECK(fnv1a64("", 0) == 0xcbf29ce484222325ULL);
    CHECK(fnv1a64("a", 1) == 0xaf63dc4c8601ec8cULL);
    CHECK(fnv1a64("foobar", 6) == 0x85944171f73967e8ULL);

    /* HMAC-SHA256, RFC 4231 test case 2 (first 16 bytes) */
    hmac16("Jefe", 4, "what do ya want for nothing?", 28, mac);
    {
        static const uint8 want[16] = {0x5b, 0xdc, 0xc1, 0x46, 0xbf, 0x60, 0x75, 0x4e, 0x6a, 0x04, 0x24, 0x26, 0x08, 0x95, 0x75, 0xc7};

        CHECK(memcmp(mac, want, 16) == 0);
    }

    /* uuid text */
    for (int i = 0; i < 16; i++)
        u.data[i] = (uint8) (i * 17 + 3);
    uuid_to_text(&u, t);
    CHECK(strlen(t) == 36 && t[8] == '-' && t[13] == '-' && t[18] == '-' && t[23] == '-');
    CHECK(uuid_from_text(t, &v) && cell_uuid_cmp(&u, &v) == 0);
    {
        char nohy[33];
        int o = 0;

        for (int i = 0; i < 36; i++)
            if (t[i] != '-')
                nohy[o++] = t[i];
        nohy[o] = 0;
        CHECK(uuid_from_text(nohy, &v) && cell_uuid_cmp(&u, &v) == 0);
    }
    CHECK(!uuid_from_text("", &v));
    CHECK(!uuid_from_text("00000000-0001-7bbb-8ccc-0123456789a", &v));
    CHECK(!uuid_from_text("00000000-0001-7bbb-8ccc-0123456789ag", &v));
    CHECK(!uuid_from_text("000000000001-7bbb-8ccc-0123456789ab-", &v));
    CHECK(uuid_from_text("00000000-0690-7000-8000-000000000000", &v));

    /* UUIDv7: strictly increasing, correct version/variant, plausible time */
    {
        pg_uuid_t prev, cur;
        int64 t0 = now_ms();

        uuid_v7_new(&prev);
        CHECK((prev.data[6] >> 4) == 7 && (prev.data[8] >> 6) == 2);
        CHECK(llabs(uuid_v7_ms(&prev) - t0) < 2000);
        for (int i = 0; i < 20000; i++)
        {
            uuid_v7_new(&cur);
            CHECKF(cell_uuid_cmp(&prev, &cur) < 0, "uuid v7 not increasing at %d", i);
            CHECK((cur.data[6] >> 4) == 7 && (cur.data[8] >> 6) == 2);
            prev = cur;
        }
    }

    /* base64url */
    for (int n = 0; n < 70; n++)
    {
        uint8 data[80], back[80];
        char enc[128];
        size_t el, dl;

        for (int i = 0; i < n; i++)
            data[i] = (uint8) rnd();
        el = b64url_encode(data, (size_t) n, enc);
        CHECK(el == (size_t) ((n * 4 + 2) / 3));
        for (size_t i = 0; i < el; i++)
            CHECK((enc[i] >= 'A' && enc[i] <= 'Z') || (enc[i] >= 'a' && enc[i] <= 'z') || (enc[i] >= '0' && enc[i] <= '9') ||
                  enc[i] == '-' || enc[i] == '_');
        dl = b64url_decode(enc, el, back);
        CHECK(dl == (size_t) n && memcmp(data, back, (size_t) n) == 0);
    }
    CHECK(b64url_decode("A", 1, out) == (size_t) -1);
    CHECK(b64url_decode("AA==", 4, out) == (size_t) -1);
    CHECK(b64url_decode("A+AA", 4, out) == (size_t) -1);
    CHECK(b64url_decode("AB", 2, out) == (size_t) -1);          /* non-canonical trailing bits */
    CHECK(b64url_decode("AA", 2, out) == 1);
    CHECK(b64url_decode("", 0, out) == 0);

    /* RFC 3339 */
    rfc3339_ms(0, ts);
    CHECK(strcmp(ts, "1970-01-01T00:00:00.000Z") == 0);
    rfc3339_ms(INT64CONST(101000040123), ts);
    CHECK(strcmp(ts, "1973-03-14T23:34:00.123Z") == 0);
    rfc3339_ms(INT64CONST(951782400000), ts);       /* 2000-02-29T00:00:00Z */
    CHECK(strcmp(ts, "2000-02-29T00:00:00.000Z") == 0);
    rfc3339_ms(INT64CONST(4107542399999), ts);      /* 2100-02-28T23:59:59.999Z (2100 is not a leap year) */
    CHECK(strcmp(ts, "2100-02-28T23:59:59.999Z") == 0);
    rfc3339_ms(INT64CONST(4107542400000), ts);
    CHECK(strcmp(ts, "2100-03-01T00:00:00.000Z") == 0);
    rfc3339_ms(-1, ts);
    CHECK(strcmp(ts, "1969-12-31T23:59:59.999Z") == 0);

    /* JSON escaping: exact outputs and a full round trip through an independent parser */
    buf_init(&b, 16);
    json_escape(&b, "a\"b\\c\n\r\t\b\f\x01\x1f /", 14);
    buf_put(&b, "", 1);
    CHECKF(strcmp(b.data, "\"a\\\"b\\\\c\\n\\r\\t\\b\\f\\u0001\\u001f /\"") == 0, "escaped: %s", b.data);
    b.len = 0;
    json_escape(&b, "caf\xc3\xa9 \xe2\x9c\x93 \xf0\x9f\x98\x80 \x7f", 16);
    CHECK(memcmp(b.data, "\"caf\xc3\xa9 \xe2\x9c\x93 \xf0\x9f\x98\x80 \x7f\"", 18) == 0 && b.len == 18);
    b.len = 0;
    json_escape(&b, "", 0);
    CHECK(b.len == 2 && memcmp(b.data, "\"\"", 2) == 0);
    for (int round = 0; round < 200; round++)
    {
        char raw[300];
        int n = (int) rndn(200);
        J *j;

        for (int i = 0; i < n; i++)
        {
            unsigned c = rndn(100) < 60 ? rndn(0x80) : 0x20 + rndn(0x5f);

            raw[i] = (char) (c == 0 ? 'z' : c);
        }
        b.len = 0;
        json_escape(&b, raw, (uint32) n);
        j = jparse(b.data, b.len);
        CHECK(j != NULL && j->t == 's' && j->slen == (uint32) n && memcmp(j->s, raw, (size_t) n) == 0);
        jfree(j);
    }
    pfree(b.data);

    /* Buf / Rd round trip */
    buf_init(&b, 4);
    batch_begin(&b);
    {
        uint32 m = effect_begin(&b, 7);
        pg_uuid_t id = n2u(0x1234);

        buf_u8(&b, 200);
        buf_u16(&b, 0xbeef);
        buf_u32(&b, 0xdeadbeef);
        buf_u64(&b, 0x0102030405060708ULL);
        buf_i64(&b, -42);
        buf_uuid(&b, &id);
        buf_str(&b, "hello", 5);
        buf_str16(&b, "wörld", 6);
        effect_end(&b, m);
    }
    batch_end(&b, 1);
    rd_init(&r, b.data, b.len);
    CHECK(rd_u32(&r) == 1);
    CHECK(rd_u8(&r) == 7);
    {
        uint32 elen = rd_u32(&r);
        uint32 n;
        const char *s;

        CHECK(elen == (uint32) (b.len - 9));
        CHECK(rd_u8(&r) == 200 && rd_u16(&r) == 0xbeef && rd_u32(&r) == 0xdeadbeef);
        CHECK(rd_u64(&r) == 0x0102030405060708ULL && rd_i64(&r) == -42);
        rd_uuid(&r, &u);
        CHECK(cell_uuid_cmp(&u, &(pg_uuid_t){{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x12, 0x34}}) == 0);
        s = rd_str(&r, &n);
        CHECK(n == 5 && memcmp(s, "hello", 5) == 0);
        s = rd_str16(&r, &n);
        CHECK(n == 6 && memcmp(s, "w\xc3\xb6rld", 6) == 0);
        CHECK(!r.err && r.p == r.end);
        (void) rd_u8(&r);
        CHECK(r.err);
        (void) rd_u64(&r);
        CHECK(r.err);
    }
    /* little-endian layout */
    CHECK((uint8) b.data[0] == 1 && b.data[1] == 0);
    /* truncated string */
    rd_init(&r, "\x05\x00\x00\x00hi", 6);
    {
        uint32 n;

        (void) rd_str(&r, &n);
        CHECK(r.err && n == 0);
    }
    pfree(b.data);

    /* shards: deterministic, in range */
    cell_k = 5;
    {
        int hist[5] = {0};

        for (int i = 0; i < 1000; i++)
        {
            pg_uuid_t x = rand_uuid_in_shard(-1);
            int s1 = shard_of_uuid(&x);

            CHECK(s1 >= 0 && s1 < 5 && s1 == shard_of_uuid(&x));
            hist[s1]++;
        }
        for (int i = 0; i < 5; i++)
            CHECK(hist[i] > 100);
        CHECK(shard_of_handle("alice", 5) == (int) (fnv1a64("alice", 5) % 5));
    }
    cell_k = 1;
    CHECK(floor_div(-1, 1000) == -1 && floor_div(1999, 1000) == 1 && floor_div(-1000, 1000) == -1 &&
          floor_div(-1001, 1000) == -2);
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: apply order independence, idempotence                                                      */
/* ------------------------------------------------------------------------------------------------ */
static void
hash_of(State *s, char hex[65])
{
    state_hash(s, hex);
}

static void
test_apply_order(void)
{
    for (uint64 seed = 1; seed <= 8; seed++)
    {
        World w;
        State *base;
        char h0[65], h1[65];

        gen_world(&w, seed, 14, 70, 1);
        base = state_new();
        apply_list(base, w.eff, w.neff, NULL, 1000000, -1);
        st_check_invariants(base);
        hash_of(base, h0);
        hash_of(base, h1);
        CHECK(strcmp(h0, h1) == 0);

        /* applying everything a second time changes nothing (idempotence) */
        apply_list(base, w.eff, w.neff, NULL, 7, -1);
        st_check_invariants(base);
        hash_of(base, h1);
        CHECKF(strcmp(h0, h1) == 0, "seed %llu: second application changed the hash", (unsigned long long) seed);

        for (int sh = 0; sh < 6; sh++)
        {
            State *s = state_new();
            int *order;

            seed_rng(seed * 1000 + (uint64) sh);
            for (int u = 0; u < w.nu; u++)      /* arbitrary (often wrong) reservations must not change anything */
            {
                st_reserve_edges(s, &w.uid[u], rndn(30));
                st_reserve_likes(s, &w.uid[u], rndn(20));
                st_reserve_posts(s, &w.uid[u], rndn(40));
            }
            order = shuffled(w.neff);
            apply_list(s, w.eff, w.neff, order, 1 + sh * 3, -1);
            st_check_invariants(s);
            hash_of(s, h1);
            CHECKF(strcmp(h0, h1) == 0, "seed %llu shuffle %d: hash differs", (unsigned long long) seed, sh);
            /* duplicates interleaved: apply the shuffled list twice more with a different shuffle */
            free(order);
            order = shuffled(w.neff);
            apply_list(s, w.eff, w.neff, order, 5, -1);
            hash_of(s, h1);
            CHECK(strcmp(h0, h1) == 0);
            free(order);
            state_free(s);
        }
        /* counts */
        {
            Buf b;
            J *j;

            buf_init(&b, 64);
            state_counts_json(base, &b);
            j = jparse(b.data, b.len);
            CHECK(j != NULL);
            CHECK((int) jget(j, "users")->d == 14);
            CHECK((int) jget(j, "s_profiles")->d == 14);
            CHECK((int) jget(j, "handles")->d == 15);
            CHECK((int) jget(j, "requests")->d == 5);
            CHECK(jget(j, "p_horizon")->t == 'n');
            CHECK((int) jget(j, "skipped")->d == 0);
            jfree(j);
            pfree(b.data);
        }
        state_free(base);
        free_world(&w);
    }

    /* a changed row changes the hash */
    {
        World w;
        State *a, *b;
        char h0[65], h1[65];

        gen_world(&w, 99, 10, 30, 1);
        a = state_new();
        b = state_new();
        apply_list(a, w.eff, w.neff, NULL, 100, -1);
        apply_list(b, w.eff, w.neff, NULL, 100, -1);
        hash_of(a, h0);
        {
            Eb e = ef_user(&w.uid[0], w.handle[0], "changed name", true, 50, NOW, false, 0, 0);
            Buf bb;

            buf_init(&bb, 64);
            batch_begin(&bb);
            buf_put(&bb, e.p, e.n);
            batch_end(&bb, 1);
            state_apply_batch(b, bb.data, bb.len);
            pfree(bb.data);
            free(e.p);
        }
        hash_of(b, h1);
        CHECK(strcmp(h0, h1) != 0);
        state_free(a);
        state_free(b);
        free_world(&w);
    }

    /* malformed batches are skipped without damage */
    {
        State *s = state_new();
        char h0[65], h1[65];
        World w;

        gen_world(&w, 5, 6, 10, 1);
        apply_list(s, w.eff, w.neff, NULL, 10, -1);
        hash_of(s, h0);
        state_apply_batch(s, "", 0);
        state_apply_batch(s, "\x05\x00\x00\x00\x01", 5);
        state_apply_batch(s, "\x01\x00\x00\x00\x63\x04\x00\x00\x00" "abcd", 13);   /* unknown kind 99 */
        state_apply_batch(s, "\x01\x00\x00\x00\x01\xff\x00\x00\x00", 9);        /* truncated user */
        hash_of(s, h1);
        CHECK(strcmp(h0, h1) == 0);
        CHECK(s->skipped >= 3);
        state_free(s);
        free_world(&w);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: reads against naive references                                                             */
/* ------------------------------------------------------------------------------------------------ */
typedef struct FeedCtx {
    State *s;
    pg_uuid_t viewer;
    long *leak;
} FeedCtx;

static R
feed_page(void *c, const char *cursor)
{
    FeedCtx *f = c;

    return do_feed(f->s, &f->viewer, cursor, f->leak);
}

typedef struct AuthCtx {
    State *s;
    pg_uuid_t viewer, author;
    long *leak;
} AuthCtx;

static R
author_page(void *c, const char *cursor)
{
    AuthCtx *a = c;

    return do_author(a->s, &a->viewer, &a->author, cursor, a->leak);
}

typedef struct ComCtx {
    State *s;
    pg_uuid_t viewer, author, post, comment, top;
    long *leak;
} ComCtx;

static R
comments_page(void *c, const char *cursor)
{
    ComCtx *a = c;

    return do_comments(a->s, &a->viewer, &a->author, &a->post, cursor, a->leak);
}

static R
replies_page(void *c, const char *cursor)
{
    ComCtx *a = c;

    return do_replies(a->s, &a->viewer, &a->author, &a->post, &a->comment, &a->top, cursor, a->leak);
}

static R
following_page(void *c, const char *cursor)
{
    FeedCtx *f = c;

    return do_following(f->s, &f->viewer, cursor, f->leak);
}

static void
naive_dfs(const World *w, int c, int *out, int *n)
{
    int kids[MAXC], nk = 0;

    out[(*n)++] = c;
    for (int i = 0; i < w->nc; i++)
        if (w->com[i].parent == c)
            kids[nk++] = i;
    for (int i = 1; i < nk; i++)
        for (int j = i; j > 0 && cell_uuid_cmp(&w->com[kids[j]].id, &w->com[kids[j - 1]].id) < 0; j--)
        {
            int t = kids[j];

            kids[j] = kids[j - 1];
            kids[j - 1] = t;
        }
    for (int i = 0; i < nk; i++)
        naive_dfs(w, kids[i], out, n);
}

static void
check_comment_view(const World *w, int viewer, int c, const J *v)
{
    bool ph = !w->com[c].live || !w->uactive[w->com[c].author] || w->block[viewer][w->com[c].author];

    CHECK(jget(v, "placeholder") && jget(v, "placeholder")->b == ph);
    CHECK(strcmp(jstr(jget(v, "comment_id")), utxt(&w->com[c].id)) == 0);
    CHECK(strcmp(jstr(jget(v, "top_comment_id")), utxt(&w->com[c].root)) == 0);
    if (w->com[c].parent < 0)
        CHECK(jget(v, "parent_id")->t == 'n');
    else
        CHECK(strcmp(jstr(jget(v, "parent_id")), utxt(&w->com[w->com[c].parent].id)) == 0);
    if (ph)
        CHECK(v->n == 4);
    else
    {
        CHECK(v->n == 6);
        CHECK(strcmp(jstr(jget(v, "author_id")), utxt(&w->uid[w->com[c].author])) == 0);
        CHECK(strcmp(jstr(jget(v, "text")), w->com[c].body) == 0);
    }
}

static void
test_reads(void)
{
    long leak = 0;
    int multi = 0;

    cell_test_now_ms = NOW;
    for (uint64 seed = 1; seed <= 6; seed++)
    {
        World w;
        State *s;
        int *order;

        gen_world(&w, seed, 16, 380, 1);
        s = state_new();
        seed_rng(seed + 500);
        order = shuffled(w.neff);
        apply_list(s, w.eff, w.neff, order, 20, -1);
        free(order);
        st_check_invariants(s);

        for (int v = 0; v < w.nu; v++)
        {
            pg_uuid_t want[MAXP];
            int nw;

            if (!w.uactive[v])
            {
                R r = do_feed(s, &w.uid[v], NULL, &leak);

                CHECK(r.oc == OC_NOT_FOUND);
                r_free(&r);
                continue;
            }
            /* feed */
            nw = naive_feed(&w, v, want);
            {
                FeedCtx fc = {s, w.uid[v], &leak};
                int total, sizes[200], np;
                char **got = walk_pages(feed_page, &fc, "posts", "post_id", &total, sizes, &np);

                CHECKF(total == nw, "seed %llu viewer %d: feed has %d posts, expected %d", (unsigned long long) seed, v, total, nw);
                for (int i = 0; i < total && i < nw; i++)
                    CHECKF(strcmp(got[i], utxt(&want[i])) == 0, "feed order differs at %d", i);
                for (int i = 0; i + 1 < np; i++)
                    CHECK(sizes[i] == 50);
                if (np > 1)
                    multi++;
                free_strings(got, total);
            }
            /* the first page's views against the truth */
            {
                R r = do_feed(s, &w.uid[v], NULL, &leak);
                const J *posts = jget(r.result, "posts");

                CHECK(posts != NULL);
                if (posts)
                    for (int i = 0; i < posts->n; i++)
                        check_post_view(&w, v, posts->v[i]);
                CHECK(jget(r.result, "partial") && !jget(r.result, "partial")->b);
                CHECK(jget(r.result, "incomplete") && !jget(r.result, "incomplete")->b);
                CHECK(r.result && r.result->n == 4);
                r_free(&r);
            }
            /* author pages and single posts */
            for (int a = 0; a < w.nu; a++)
            {
                AuthCtx ac = {s, w.uid[v], w.uid[a], &leak};
                R r = do_author(s, &w.uid[v], &w.uid[a], NULL, &leak);

                if (!w_user_ok(&w, v, a))
                {
                    CHECK(r.oc == OC_NOT_FOUND);
                    r_free(&r);
                }
                else
                {
                    pg_uuid_t ap[MAXP];
                    int n = 0, total, sizes[200], np;
                    char **got;

                    r_free(&r);
                    for (int p = 0; p < w.np; p++)
                        if (w.post[p].author == a && w.post[p].live)
                            ap[n++] = w.post[p].id;
                    qsort(ap, (size_t) n, sizeof(pg_uuid_t), cmp_uuid_desc);
                    got = walk_pages(author_page, &ac, "posts", "post_id", &total, sizes, &np);
                    CHECKF(total == n, "author page total %d vs %d", total, n);
                    for (int i = 0; i < total && i < n; i++)
                        CHECK(strcmp(got[i], utxt(&ap[i])) == 0);
                    for (int i = 0; i + 1 < np; i++)
                        CHECK(sizes[i] == 50);
                    free_strings(got, total);
                }
            }
            for (int p = 0; p < w.np; p += 3)
            {
                R r = do_post(s, &w.uid[v], &w.uid[w.post[p].author], &w.post[p].id, &leak);
                bool vis = w.post[p].live && w_user_ok(&w, v, w.post[p].author);

                CHECKF((r.oc == OC_OK) == vis, "read_post viewer %d post %d", v, p);
                if (vis)
                    check_post_view(&w, v, jget(r.result, "post"));
                else
                    CHECK(r.oc == OC_NOT_FOUND);
                r_free(&r);
            }
            /* following: uuid order, every followee exactly once, deleted ones included */
            {
                pg_uuid_t fo[MAXU];
                int n = 0, total, np, sizes[200];
                FeedCtx fc = {s, w.uid[v], &leak};
                char **got;

                for (int u = 0; u < w.nu; u++)
                    if (w.follow[v][u])
                        fo[n++] = w.uid[u];
                qsort(fo, (size_t) n, sizeof(pg_uuid_t), cmp_uuid_asc);
                got = walk_pages(following_page, &fc, "users", NULL, &total, sizes, &np);
                CHECK(total == n);
                for (int i = 0; i < total && i < n; i++)
                    CHECK(strcmp(got[i], utxt(&fo[i])) == 0);
                free_strings(got, total);
            }
            /* comments and replies */
            for (int p = 0; p < w.np; p++)
            {
                int tops[MAXC], nt = 0;
                bool vis = w.post[p].live && w_user_ok(&w, v, w.post[p].author);
                R r = do_comments(s, &w.uid[v], &w.uid[w.post[p].author], &w.post[p].id, NULL, &leak);

                CHECK((r.oc == OC_OK) == vis);
                r_free(&r);
                if (!vis)
                    continue;
                for (int c = 0; c < w.nc; c++)
                    if (w.com[c].post == p && w.com[c].parent < 0)
                        tops[nt++] = c;
                for (int i = 1; i < nt; i++)
                    for (int j = i; j > 0 && cell_uuid_cmp(&w.com[tops[j]].id, &w.com[tops[j - 1]].id) > 0; j--)
                    {
                        int t = tops[j];

                        tops[j] = tops[j - 1];
                        tops[j - 1] = t;
                    }
                {
                    ComCtx cc = {s, w.uid[v], w.uid[w.post[p].author], w.post[p].id, {{0}}, {{0}}, &leak};
                    int total, np2, sizes[200];
                    char **got = walk_pages(comments_page, &cc, "comments", "comment_id", &total, sizes, &np2);

                    CHECKF(total == nt, "top comments %d vs %d", total, nt);
                    for (int i = 0; i < total && i < nt; i++)
                        CHECK(strcmp(got[i], utxt(&w.com[tops[i]].id)) == 0);
                    free_strings(got, total);
                }
                {
                    R r1 = do_comments(s, &w.uid[v], &w.uid[w.post[p].author], &w.post[p].id, NULL, &leak);
                    const J *cs = jget(r1.result, "comments");

                    for (int i = 0; cs && i < cs->n && i < nt; i++)
                        check_comment_view(&w, v, tops[i], cs->v[i]);
                    r_free(&r1);
                }
                for (int i = 0; i < nt; i++)
                {
                    int order2[MAXC], no = 0;
                    ComCtx cc = {s, w.uid[v], w.uid[w.post[p].author], w.post[p].id, w.com[tops[i]].id,
                                 w.com[tops[i]].id, &leak};
                    int total, np2, sizes[200];
                    char **got;

                    naive_dfs(&w, tops[i], order2, &no);
                    got = walk_pages(replies_page, &cc, "comments", "comment_id", &total, sizes, &np2);
                    CHECKF(total == no, "replies %d vs %d", total, no);
                    for (int k2 = 0; k2 < total && k2 < no; k2++)
                        CHECK(strcmp(got[k2], utxt(&w.com[order2[k2]].id)) == 0);
                    free_strings(got, total);
                    if (no > 0)
                    {
                        R r2 = do_replies(s, &w.uid[v], &w.uid[w.post[p].author], &w.post[p].id, &cc.comment,
                                          &cc.top, NULL, &leak);
                        const J *cs2 = jget(r2.result, "comments");

                        for (int k2 = 0; cs2 && k2 < cs2->n && k2 < no; k2++)
                            check_comment_view(&w, v, order2[k2], cs2->v[k2]);
                        r_free(&r2);
                    }
                }
            }
            /* lookups */
            for (int u = 0; u < w.nu; u++)
            {
                R r = do_lookup_user(s, &w.uid[v], &w.uid[u], &leak);
                R r2 = do_lookup_handle(s, &w.uid[v], w.handle[u], &leak);
                bool vis = w_user_ok(&w, v, u);

                CHECK((r.oc == OC_OK) == vis && (r2.oc == OC_OK) == vis);
                if (vis)
                {
                    CHECK(strcmp(jstr(jget(r.result, "user_id")), utxt(&w.uid[u])) == 0);
                    CHECK(strcmp(jstr(jget(r.result, "handle")), w.handle[u]) == 0);
                    CHECK(strcmp(jstr(jget(r.result, "display_name")), w.dname[u]) == 0);
                    CHECK(r.result->n == 3);
                    CHECK(strcmp(jstr(jget(r2.result, "user_id")), utxt(&w.uid[u])) == 0);
                }
                r_free(&r);
                r_free(&r2);
            }
            {
                R r = do_lookup_handle(s, &w.uid[v], "nobody", &leak);

                CHECK(r.oc == OC_NOT_FOUND);
                r_free(&r);
                r = do_lookup_handle(s, &w.uid[v], "reserved", &leak);
                CHECK(r.oc == OC_NOT_FOUND);        /* a reserved handle without profile is not a user */
                r_free(&r);
            }
        }
        /* request outcomes */
        for (int i = 0; i < w.nreq; i++)
        {
            R r = do_request(s, &w.req[i].actor, &w.req[i].key, &leak);
            const char *rs;
            char want[64];

            CHECK(r.oc == OC_OK);
            CHECK(jget(r.result, "outcome") && strcmp(jstr(jget(r.result, "outcome")), "ok") == 0);
            CHECK(jget(r.result, "result") && jget(r.result, "result")->t == 'o');
            (void) rs;
            (void) want;
            r_free(&r);
            {
                pg_uuid_t other = w.uid[(i + 1) % w.nu];

                if (cell_uuid_cmp(&other, &w.req[i].actor) != 0)
                {
                    r = do_request(s, &other, &w.req[i].key, &leak);
                    CHECK(r.oc == OC_NOT_FOUND);
                    r_free(&r);
                }
            }
            {
                const char *o, *res, *h;
                pg_uuid_t nk = mkid(1, 1);

                CHECK(state_request_lookup(s, &w.req[i].actor, &w.req[i].key, &o, &res, &h));
                CHECK(strcmp(o, "ok") == 0 && strcmp(res, w.req[i].result) == 0);
                CHECK((h != NULL) == w.req[i].has_hash);
                if (h)
                    CHECK(h[0] == (char) w.req[i].hv && h[31] == (char) w.req[i].hv);
                CHECK(!state_request_lookup(s, &w.req[i].actor, &nk, &o, &res, &h));
            }
        }
        /* like counts and sample */
        {
            Buf b;
            int live_posts = 0;

            buf_init(&b, 64);
            state_like_counts(s, &b);
            buf_put(&b, "", 1);     /* NUL terminator for strstr */
            b.len--;
            for (int p = 0; p < w.np; p++)
                if (w.post[p].live)
                {
                    char line[160];

                    snprintf(line, sizeof(line), "%s\t%s\t%d\n", utxt(&w.uid[w.post[p].author]), utxt(&w.post[p].id),
                             w_like_count(&w, p));
                    CHECKF(strstr(b.data, line) != NULL, "like count line missing: %s", line);
                    live_posts++;
                }
            {
                int lines = 0;

                for (uint32 i = 0; i < b.len; i++)
                    lines += b.data[i] == '\n';
                CHECK(lines == live_posts);
            }
            pfree(b.data);
            buf_init(&b, 64);
            state_sample_json(s, 5, 5, &b);
            {
                J *j = jparse(b.data, b.len);
                const J *us = jget(j, "users"), *ps = jget(j, "posts");

                CHECK(j && us && ps);
                for (int i = 0; us && i < us->n; i++)
                {
                    int u = w_user_index(&w, jstr(us->v[i]));

                    CHECK(u >= 0 && w.uactive[u]);
                }
                for (int i = 0; ps && i < ps->n; i++)
                {
                    pg_uuid_t id;
                    int p;

                    CHECK(uuid_from_text(jstr(jget(ps->v[i], "post_id")), &id));
                    p = w_post_index(&w, &id);
                    CHECK(p >= 0 && w.post[p].live && w.uactive[w.post[p].author]);
                    CHECK(strcmp(jstr(jget(ps->v[i], "author_id")), utxt(&w.uid[w.post[p].author])) == 0);
                }
                CHECK(us && us->n == 5 && ps && ps->n == 5);
                jfree(j);
            }
            pfree(b.data);
        }
        /* helpers used by the writers' pre-checks */
        for (int a = 0; a < w.nu; a++)
        {
            CHECK(state_user_active(s, &w.uid[a]) == w.uactive[a]);
            for (int b2 = 0; b2 < w.nu; b2++)
                if (a != b2)
                    CHECK(state_blocked_either(s, &w.uid[a], &w.uid[b2]) == w.block[a][b2]);
            {
                int n = 0;

                for (int u = 0; u < w.nu; u++)
                    n += w.follow[a][u];
                CHECK(state_following_count(s, &w.uid[a]) == n);
            }
            CHECK(state_handle_taken(s, w.handle[a], (uint32) strlen(w.handle[a])));
        }
        CHECK(state_handle_taken(s, "reserved", 8) && !state_handle_taken(s, "reserve", 7));
        for (int p = 0; p < w.np; p++)
            CHECK(state_post_known(s, &w.uid[w.post[p].author], &w.post[p].id) == (w.post[p].live ? 1 : 2));
        CHECK(state_post_known(s, &w.uid[0], &w.post[0].id) == (w.post[0].author == 0 ? (w.post[0].live ? 1 : 2) : 0));
        {
            pg_uuid_t nx = mkid(5, 5);

            CHECK(state_post_known(s, &w.uid[0], &nx) == 0);
        }
        for (int c = 0; c < w.nc; c++)
        {
            pg_uuid_t root, pa, post;
            uint8 depth;
            bool live;

            CHECK(state_comment_lookup(s, &w.com[c].id, &root, &pa, &post, &depth, &live));
            CHECK(cell_uuid_cmp(&root, &w.com[c].root) == 0 && cell_uuid_cmp(&post, &w.post[w.com[c].post].id) == 0);
            CHECK(depth == w.com[c].depth && live == w.com[c].live);
            CHECK(cell_uuid_cmp(&pa, &w.uid[w.post[w.com[c].post].author]) == 0);
        }
        state_free(s);
        free_world(&w);
    }
    CHECKF(leak == 0, "reads leaked %ld blocks", leak);
    CHECKF(multi > 5, "need multi-page feeds in the random data (got %d)", multi);
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: feed edge cases                                                                            */
/* ------------------------------------------------------------------------------------------------ */
static void
apply_one(State *s, Eb e)
{
    Buf b;

    buf_init(&b, 64);
    batch_begin(&b);
    buf_put(&b, e.p, e.n);
    batch_end(&b, 1);
    state_apply_batch(s, b.data, b.len);
    pfree(b.data);
    free(e.p);
}

static void
test_feed_edges(void)
{
    cell_test_now_ms = NOW;
    cell_k = 1;
    /* page boundaries 49, 50, 51, 100, 101 */
    for (int ni = 0; ni < 5; ni++)
    {
        static const int ns[5] = {49, 50, 51, 100, 101};
        int n = ns[ni];
        State *s = state_new();
        pg_uuid_t me = n2u(1);
        int total, np, sizes[200];
        FeedCtx fc = {s, me, NULL};
        char **got;
        int want_pages, expect_sizes[3];

        apply_one(s, ef_user(&me, "me", "Me", true, 1, 0, false, 0, 0));
        apply_one(s, ef_profile(&me, "me", "Me", true, 1));
        for (int i = 0; i < n; i++)
        {
            pg_uuid_t id = mkid(NOW - 1000 - i, (uint64) i + 1);

            apply_one(s, ef_post_k(EF_POST, &me, &id, NOW - 1000 - i, "t\n", false, "", true, 1, false, 0, 0));
        }
        got = walk_pages(feed_page, &fc, "posts", "post_id", &total, sizes, &np);
        want_pages = n <= 50 ? 1 : (n <= 100 ? 2 : 3);
        expect_sizes[0] = Min(n, 50);
        expect_sizes[1] = n > 50 ? Min(n - 50, 50) : 0;
        expect_sizes[2] = n > 100 ? n - 100 : 0;
        CHECKF(total == n && np == want_pages, "n=%d total=%d pages=%d", n, total, np);
        for (int i = 0; i < np && i < 3; i++)
            CHECKF(sizes[i] == expect_sizes[i], "n=%d page %d size %d", n, i, sizes[i]);
        free_strings(got, total);
        state_free(s);
    }
    /* window and deleted runs: 70 newest deleted, 60 live a day old, 5 beyond the window */
    {
        State *s = state_new();
        pg_uuid_t me = n2u(1);
        int total, np, sizes[200];
        FeedCtx fc = {s, me, NULL};
        char **got;
        R r;
        char *cur;

        apply_one(s, ef_user(&me, "me", "Me", true, 1, 0, false, 0, 0));
        apply_one(s, ef_profile(&me, "me", "Me", true, 1));
        for (int i = 0; i < 70; i++)
        {
            pg_uuid_t id = mkid(NOW - 10 - i, (uint64) i + 1);

            apply_one(s, ef_post_k(EF_POST, &me, &id, NOW - 10 - i, "", false, "", false, 2, true, NOW, 0));
        }
        for (int i = 0; i < 60; i++)
        {
            pg_uuid_t id = mkid(NOW - DAY - i, 100 + (uint64) i);

            apply_one(s, ef_post_k(EF_POST, &me, &id, NOW - DAY - i, "l", false, "", true, 1, false, 0, 0));
        }
        for (int i = 0; i < 5; i++)
        {
            pg_uuid_t id = mkid(NOW - 8 * DAY - i, 200 + (uint64) i);

            apply_one(s, ef_post_k(EF_POST, &me, &id, NOW - 8 * DAY - i, "old", false, "", true, 1, false, 0, 0));
        }
        got = walk_pages(feed_page, &fc, "posts", "post_id", &total, sizes, &np);
        CHECK(total == 60 && np == 2 && sizes[0] == 50 && sizes[1] == 10);
        free_strings(got, total);
        /* a continuation keeps the first page's window even when read later */
        r = do_feed(s, &me, NULL, NULL);
        cur = strdup(jstr(jget(r.result, "next_cursor")));
        r_free(&r);
        cell_test_now_ms = NOW + 60000;
        r = do_feed(s, &me, cur, NULL);
        CHECK(r.oc == OC_OK && jget(r.result, "posts")->n == 10);
        r_free(&r);
        /* expiry: 5 minutes */
        cell_test_now_ms = NOW + 299000;
        r = do_feed(s, &me, cur, NULL);
        CHECK(r.oc == OC_OK);
        r_free(&r);
        cell_test_now_ms = NOW + 301000;
        r = do_feed(s, &me, cur, NULL);
        CHECK(r.oc == OC_RESTART_PAGING);
        r_free(&r);
        cell_test_now_ms = NOW;
        free(cur);
        state_free(s);
    }
    /* media, escapes, viewer_liked, exact JSON of one post */
    {
        State *s = state_new();
        pg_uuid_t me = n2u(1), pid = mkid(NOW - 5, 1);
        Buf out;
        char cred[16];
        char expect[600];
        char ts[25];

        apply_one(s, ef_user(&me, "me", "Me \"q\"", true, 1, 0, false, 0, 0));
        apply_one(s, ef_profile(&me, "me", "Me \"q\"", true, 1));
        apply_one(s, ef_post_k(EF_POST, &me, &pid, NOW - 5, "a\"b", true, "media/x", true, 1, false, 0, 0));
        apply_one(s, ef_like(&me, &me, &pid, true, 1, 0, 0));
        apply_one(s, ef_mark(&me, &pid, &me, true, 1, 0));
        apply_one(s, ef_count_sh(&me, &pid, 1, 1, 0));
        credof(&me, cred);
        buf_init(&out, 64);
        CHECK(read_post(s, &me, cred, &me, &pid, &out) == OC_OK);
        rfc3339_ms(NOW - 5, ts);
        snprintf(expect, sizeof(expect),
                 "{\"outcome\":\"ok\",\"result\":{\"post\":{\"post_id\":\"%s\",\"author_id\":\"%s\",\"author_handle\":\"me\","
                 "\"author_display_name\":\"Me \\\"q\\\"\",\"text\":\"a\\\"b\",\"media\":\"media/x\",\"created_at\":\"%s\","
                 "\"like_count\":1,\"viewer_liked\":true}}}",
                 utxt(&pid), utxt(&me), ts);
        CHECKF(out.len == strlen(expect) && memcmp(out.data, expect, out.len) == 0, "post JSON:\n%.*s\n%s", (int) out.len,
               out.data, expect);
        /* wrong credential, wrong user */
        out.len = 0;
        cred[3] ^= 1;
        CHECK(read_post(s, &me, cred, &me, &pid, &out) == OC_NOT_FOUND && out.len == 23 &&
              memcmp(out.data, "{\"outcome\":\"not_found\"}", 23) == 0);
        out.len = 0;
        CHECK(read_post(s, &me, NULL, &me, &pid, &out) == OC_NOT_FOUND);
        pfree(out.data);
        state_free(s);
    }
    /* like counts: only count effects move a count (never a mark), a count is applied only if its version is newer */
    {
        State *s = state_new();
        pg_uuid_t u1 = n2u(1), u2 = n2u(2), pid = mkid(NOW - 5, 1);
        R r;

        for (int i = 1; i <= 2; i++)
        {
            pg_uuid_t u = n2u((uint64) i);

            apply_one(s, ef_user(&u, i == 1 ? "u1" : "u2", "N", true, 1, 0, false, 0, 0));
            apply_one(s, ef_profile(&u, i == 1 ? "u1" : "u2", "N", true, 1));
        }
        /* a count before the post exists is dropped (the post's own effect carries its count); marks wait for it */
        apply_one(s, ef_count_sh(&u1, &pid, 7, 4, 0));
        apply_one(s, ef_mark(&u1, &pid, &u2, true, 1, 0));
        apply_one(s, ef_mark(&u1, &pid, &u1, true, 1, 0));
        apply_one(s, ef_post_k(EF_POST, &u1, &pid, NOW - 5, "t", false, "", true, 1, false, 0, 0));
        r = do_post(s, &u1, &u1, &pid, NULL);
        CHECK((int) jget(jget(r.result, "post"), "like_count")->d == 0);       /* marks do not count */
        r_free(&r);
        CHECK(st_mark_active(s, &pid, &u2) && st_mark_active(s, &pid, &u1));
        apply_one(s, ef_count_sh(&u1, &pid, 2, 2, 0));
        r = do_post(s, &u1, &u1, &pid, NULL);
        CHECK((int) jget(jget(r.result, "post"), "like_count")->d == 2);
        r_free(&r);
        apply_one(s, ef_mark(&u1, &pid, &u2, false, 3, 0));
        apply_one(s, ef_count_sh(&u1, &pid, 1, 3, 0));
        apply_one(s, ef_count_sh(&u1, &pid, 2, 2, 0));          /* stale: an older version never wins */
        apply_one(s, ef_count_sh(&u1, &pid, 9, 1, 0));          /* stale */
        r = do_post(s, &u1, &u1, &pid, NULL);
        CHECK((int) jget(jget(r.result, "post"), "like_count")->d == 1);
        r_free(&r);
        apply_one(s, ef_count_sh(&u1, &pid, 1, 3, 0));          /* the same version again: no change */
        apply_one(s, ef_count_sh(&u1, &pid, 5, 3, 0));          /* equal version, other count: not newer, ignored */
        r = do_post(s, &u1, &u1, &pid, NULL);
        CHECK((int) jget(jget(r.result, "post"), "like_count")->d == 1);
        r_free(&r);
        /* a post effect with a count (a re-delivered post) follows the same rule; a delete (0, 0) leaves the count */
        apply_one(s, ef_post_kc(EF_POST, &u1, &pid, NOW - 5, "t", false, "", true, 1, false, 0, 0, 3, 2));
        CHECK(st_local_post(s, &pid)->like_count == 1 && st_local_post(s, &pid)->count_version == 3);
        apply_one(s, ef_post_kc(EF_POST, &u1, &pid, NOW - 5, "t", false, "", true, 1, false, 0, 0, 8, 6));
        CHECK(st_local_post(s, &pid)->like_count == 8 && st_local_post(s, &pid)->count_version == 6);
        apply_one(s, ef_post_k(EF_POST, &u1, &pid, NOW - 5, "", false, "", false, 2, true, NOW, 0));
        CHECK(st_local_post(s, &pid)->like_count == 8 && st_local_post(s, &pid)->count_version == 6);
        CHECK(s->c_counts == 1);
        st_check_invariants(s);
        state_free(s);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: visibility table                                                                           */
/* ------------------------------------------------------------------------------------------------ */
static void
test_visibility(void)
{
    cell_test_now_ms = NOW;
    cell_k = 1;
    for (int va = 0; va < 2; va++)
        for (int aa = 0; aa < 2; aa++)
            for (int live = 0; live < 2; live++)
                for (int bl = 0; bl < 4; bl++)
                    for (int vlo = 0; vlo < 2; vlo++)
                        for (int self = 0; self < 2; self++)
                        {
                            State *s = state_new();
                            pg_uuid_t a = vlo ? n2u(1) : n2u(2), b = vlo ? n2u(2) : n2u(1);
                            pg_uuid_t lo = n2u(1), hi = n2u(2);
                            pg_uuid_t viewer = a, author = self ? a : b, pid = mkid(NOW - 100, 7);
                            bool lo_hi = bl & 1, hi_lo = bl & 2, blocked = lo_hi || hi_lo;
                            bool want = va && (self ? va : aa) && live && (self || !blocked);
                            R r;

                            apply_one(s, ef_user(&a, "va", "V", va, 1, 0, false, 0, 0));
                            apply_one(s, ef_profile(&a, "va", "V", va, 1));
                            apply_one(s, ef_user(&b, "vb", "A", aa, 1, 0, false, 0, 0));
                            apply_one(s, ef_profile(&b, "vb", "A", aa, 1));
                            apply_one(s, ef_block(&lo, &hi, lo_hi, hi_lo, 1, -1));
                            apply_one(s, ef_post_k(EF_POST, &author, &pid, NOW - 100, "t", false, "", live, 1, false, 0, 0));
                            r = do_post(s, &viewer, &author, &pid, NULL);
                            CHECKF((r.oc == OC_OK) == want, "va=%d aa=%d live=%d bl=%d vlo=%d self=%d got %d", va, aa, live,
                                   bl, vlo, self, r.oc);
                            r_free(&r);
                            CHECK(state_blocked_either(s, &a, &b) == blocked);
                            CHECK(state_blocked_either(s, &b, &a) == blocked);
                            /* tombstone hides a live local post too */
                            if (want)
                            {
                                apply_one(s, ef_tomb(&author, &pid));
                                r = do_post(s, &viewer, &author, &pid, NULL);
                                CHECK(r.oc == OC_NOT_FOUND);
                                r_free(&r);
                            }
                            state_free(s);
                        }
    /* block / unblock updates, stale versions */
    {
        State *s = state_new();
        pg_uuid_t u1 = n2u(1), u2 = n2u(2), u3 = n2u(3);
        R r;

        for (int i = 1; i <= 3; i++)
        {
            pg_uuid_t u = n2u((uint64) i);

            apply_one(s, ef_user(&u, i == 1 ? "u1" : i == 2 ? "u2" : "u3", "N", true, 1, 0, false, 0, 0));
            apply_one(s, ef_profile(&u, i == 1 ? "u1" : i == 2 ? "u2" : "u3", "N", true, 1));
        }
        apply_one(s, ef_block(&u1, &u2, true, false, 1, -1));
        apply_one(s, ef_block(&u1, &u3, false, true, 1, -1));
        CHECK(state_blocked_either(s, &u1, &u2) && state_blocked_either(s, &u1, &u3) && !state_blocked_either(s, &u2, &u3));
        apply_one(s, ef_block(&u1, &u2, false, false, 2, -1));
        CHECK(!state_blocked_either(s, &u1, &u2) && !state_blocked_either(s, &u2, &u1));
        apply_one(s, ef_block(&u1, &u2, true, true, 1, -1));     /* stale */
        CHECK(!state_blocked_either(s, &u1, &u2));
        /* reversed argument order is normalised */
        apply_one(s, ef_block(&u3, &u1, false, false, 5, -1));
        CHECK(!state_blocked_either(s, &u1, &u3));
        st_check_invariants(s);
        r = do_lookup_user(s, &u1, &u2, NULL);
        CHECK(r.oc == OC_OK);
        r_free(&r);
        state_free(s);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: cursors and credentials                                                                    */
/* ------------------------------------------------------------------------------------------------ */
static void
test_cursors(void)
{
    Cursor c, back;
    char tok[256];
    int64 exp = 1000;
    pg_uuid_t v = n2u(1), a = n2u(3), b = n2u(4);
    char cred[16], cred2[16];

    cell_test_now_ms = 0;
    cell_keys_reset();
    for (uint8 kind = 1; kind <= 5; kind++)
    {
        size_t n;

        memset(&c, 0, sizeof(c));
        c.kind = kind;
        c.viewer = v;
        c.expires_s = exp;
        c.window_start_ms = kind == CK_FEED ? INT64CONST(10000040123) : 0;
        if (kind != CK_FEED && kind != CK_FOLLOWING)
            c.a = a;
        c.b = b;
        n = cursor_sign(&c, tok, sizeof(tok));
        CHECK(n > 0);
        for (size_t i = 0; i < n; i++)
            CHECK((tok[i] >= 'A' && tok[i] <= 'Z') || (tok[i] >= 'a' && tok[i] <= 'z') || (tok[i] >= '0' && tok[i] <= '9') ||
                  tok[i] == '-' || tok[i] == '_');
        CHECK(cursor_verify(tok, (uint32) n, 999, &back) == CS_OK);
        CHECK(back.kind == kind && cell_uuid_cmp(&back.viewer, &v) == 0 && back.expires_s == exp);
        CHECK(back.window_start_ms == c.window_start_ms && cell_uuid_cmp(&back.b, &b) == 0 && cell_uuid_cmp(&back.a, &c.a) == 0);
        CHECK(cursor_verify(tok, (uint32) n, 1000, &back) == CS_RESTART);
        CHECK(cursor_verify(tok, (uint32) n, 5000, &back) == CS_RESTART);
        /* every single-bit flip is rejected */
        {
            uint8 raw[256];
            size_t rl = b64url_decode(tok, n, raw);

            for (size_t i = 0; i < rl; i++)
                for (int bit = 0; bit < 8; bit += 3)
                {
                    char t2[256];
                    size_t n2;

                    raw[i] ^= (uint8) (1 << bit);
                    n2 = b64url_encode(raw, rl, t2);
                    CHECKF(cursor_verify(t2, (uint32) n2, 0, &back) == CS_INVALID, "tampered byte %zu accepted", i);
                    raw[i] ^= (uint8) (1 << bit);
                }
            {
                char t2[256];
                size_t n2 = b64url_encode(raw, rl - 1, t2);

                CHECK(cursor_verify(t2, (uint32) n2, 0, &back) == CS_INVALID);
            }
        }
    }
    CHECK(cursor_verify("", 0, 0, &back) == CS_INVALID);
    CHECK(cursor_verify("!!!", 3, 0, &back) == CS_INVALID);
    CHECK(cursor_verify("AAAA", 4, 0, &back) == CS_INVALID);
    /* another key rejects */
    memset(&c, 0, sizeof(c));
    c.kind = CK_FOLLOWING;
    c.viewer = v;
    c.expires_s = exp;
    c.b = b;
    {
        size_t n = cursor_sign(&c, tok, sizeof(tok));

        cell_secret = "ffffffffffffffffffffffffffffffff";
        cell_keys_reset();
        CHECK(cursor_verify(tok, (uint32) n, 0, &back) == CS_INVALID);
        credof(&v, cred2);
        cell_secret = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        cell_keys_reset();
        credof(&v, cred);
        CHECK(memcmp(cred, cred2, 16) != 0);
        CHECK(cursor_verify(tok, (uint32) n, 0, &back) == CS_OK);
    }
    /* credentials */
    CHECK(cred_check(&v, cred));
    CHECK(!cred_check(&a, cred));
    CHECK(!cred_check(&v, NULL));
    cred[15] ^= 0x80;
    CHECK(!cred_check(&v, cred));
    /* the key is the hex-decoded secret: the credential is HMAC(key bytes, user) */
    {
        uint8 key[32];
        char want[16], got[16];

        for (int i = 0; i < 32; i++)
            key[i] = (uint8) i;
        hmac16((const char *) key, 32, v.data, 16, want);
        cred_make(&v, got);
        CHECK(memcmp(want, got, 16) == 0);
    }

    /* behaviour through the reads: foreign viewer, wrong kind, wrong subject, garbage */
    {
        World w;
        State *s;
        int viewer = -1;
        char *c1;
        R r;
        Cursor k;
        size_t n;
        pg_uuid_t other;

        cell_test_now_ms = NOW;
        gen_world(&w, 9, 10, 400, 1);
        s = state_new();
        apply_list(s, w.eff, w.neff, NULL, 100, -1);
        for (int i = 0; i < w.nu && viewer < 0; i++)
        {
            pg_uuid_t want[MAXP];

            if (w.uactive[i] && naive_feed(&w, i, want) > 50)
                viewer = i;
        }
        CHECK(viewer >= 0);
        if (viewer >= 0)
        {
            int oth = -1;

            for (int i = 0; i < w.nu; i++)
                if (i != viewer && w.uactive[i])
                {
                    oth = i;
                    break;
                }
            other = w.uid[oth];
            r = do_feed(s, &w.uid[viewer], NULL, NULL);
            c1 = strdup(jstr(jget(r.result, "next_cursor")));
            r_free(&r);
            r = do_feed(s, &other, c1, NULL);
            CHECK(r.oc == OC_RESTART_PAGING);
            r_free(&r);
            r = do_feed(s, &w.uid[viewer], "garbage", NULL);
            CHECK(r.oc == OC_INVALID);
            r_free(&r);
            {
                char *t2 = strdup(c1);
                size_t tl = strlen(t2);

                t2[tl - 3] = t2[tl - 3] == 'A' ? 'B' : 'A';
                r = do_feed(s, &w.uid[viewer], t2, NULL);
                CHECK(r.oc == OC_INVALID);
                r_free(&r);
                free(t2);
            }
            memset(&k, 0, sizeof(k));
            k.kind = CK_FOLLOWING;
            k.viewer = w.uid[viewer];
            k.expires_s = NOW / 1000 + 100;
            k.b = n2u(0);
            n = cursor_sign(&k, tok, sizeof(tok));
            tok[n] = 0;
            r = do_feed(s, &w.uid[viewer], tok, NULL);
            CHECK(r.oc == OC_RESTART_PAGING);
            r_free(&r);
            r = do_following(s, &w.uid[viewer], c1, NULL);
            CHECK(r.oc == OC_RESTART_PAGING);
            r_free(&r);
            /* another subject */
            memset(&k, 0, sizeof(k));
            k.kind = CK_AUTHOR;
            k.viewer = w.uid[viewer];
            k.expires_s = NOW / 1000 + 100;
            k.a = w.uid[0];
            memset(k.b.data, 0xff, 16);
            n = cursor_sign(&k, tok, sizeof(tok));
            tok[n] = 0;
            r = do_author(s, &w.uid[viewer], &w.uid[1], tok, NULL);
            CHECK(r.oc == OC_RESTART_PAGING);
            r_free(&r);
            k.kind = CK_COMMENTS;
            k.a = n2u(77);
            n = cursor_sign(&k, tok, sizeof(tok));
            tok[n] = 0;
            r = do_comments(s, &w.uid[viewer], &w.uid[w.post[0].author], &w.post[0].id, tok, NULL);
            CHECK(r.oc == OC_RESTART_PAGING || r.oc == OC_NOT_FOUND);
            r_free(&r);
            {
                pg_uuid_t c2 = n2u(2);

                k.kind = CK_REPLIES;
                k.a = n2u(1);
                n = cursor_sign(&k, tok, sizeof(tok));
                tok[n] = 0;
                r = do_replies(s, &w.uid[viewer], &w.uid[w.post[0].author], &w.post[0].id, &c2, &c2, tok, NULL);
                CHECK(r.oc == OC_RESTART_PAGING);
                r_free(&r);
            }
            free(c1);
        }
        state_free(s);
        free_world(&w);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: P (foreign posts), eviction, horizon                                                       */
/* ------------------------------------------------------------------------------------------------ */
static void
test_p(void)
{
    cell_k = 3;
    cell_group = 1;
    {
        State *s = state_new();
        pg_uuid_t fa = rand_uuid_in_shard(1);
        pg_uuid_t ids[40];
        uint64 per = 96 + 10 + 5;

        apply_one(s, ef_profile(&fa, "far", "Far", true, 1));
        s->p_budget = per * 10;
        /* 30 posts arriving in random order */
        for (int i = 0; i < 40; i++)
            ids[i] = mkid(NOW - (int64) (i + 1) * 1000, 1000 + (uint64) i);
        {
            int *order = shuffled(30);

            for (int i = 0; i < 30; i++)
            {
                int k = order[i];

                apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &ids[k], NOW - (int64) (k + 1) * 1000, "0123456789", true,
                                       "abcde", true, 1, false, 0, -2));
                st_check_invariants(s);
                CHECK(s->p_bytes <= s->p_budget);
            }
            free(order);
        }
        /* the 10 newest ids remain: ids[0..9] are the newest */
        CHECK(s->p_count == 10 && s->p_bytes == per * 10);
        CHECK(s->has_horizon && cell_uuid_cmp(&s->horizon, &ids[9]) == 0);
        for (int i = 0; i < 10; i++)
            CHECK(st_foreign_post(s, &ids[i]) != NULL);
        for (int i = 10; i < 30; i++)
            CHECK(st_foreign_post(s, &ids[i]) == NULL);
        /* below the horizon: dropped on arrival; at or above: kept */
        apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &ids[35], NOW - 36000, "0123456789", true, "abcde", true, 1, false, 0, -2));
        CHECK(st_foreign_post(s, &ids[35]) == NULL && s->p_count == 10);
        /* a newer post evicts exactly the oldest */
        {
            pg_uuid_t newer = mkid(NOW - 500, 1);

            apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &newer, NOW - 500, "0123456789", true, "abcde", true, 1, false, 0, -2));
            CHECK(st_foreign_post(s, &newer) != NULL && st_foreign_post(s, &ids[9]) == NULL);
            CHECK(s->p_count == 10 && cell_uuid_cmp(&s->horizon, &ids[8]) == 0);
            st_check_invariants(s);
        }
        /* duplicates are no-ops */
        {
            char h0[65], h1[65];

            apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &ids[0], NOW - 1000, "0123456789", true, "abcde", true, 1, false, 0, -2));
            CHECK(s->p_count == 10);
            hash_of(s, h0);
            apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &ids[0], NOW - 1000, "0123456789", true, "abcde", true, 1, false, 0, -2));
            hash_of(s, h1);
            CHECK(strcmp(h0, h1) == 0);
        }
        /* P is excluded from the canonical hash; a live=false foreign post removes it */
        {
            State *s2 = state_new();
            char h0[65], h1[65];

            apply_one(s2, ef_profile(&fa, "far", "Far", true, 1));
            hash_of(s2, h0);
            apply_one(s2, ef_post_k(EF_FOREIGN_POST, &fa, &ids[0], NOW - 1000, "x", false, "", true, 1, false, 0, -2));
            apply_one(s2, ef_count(&fa, &ids[0], 7, 7));
            hash_of(s2, h1);
            CHECK(strcmp(h0, h1) == 0);
            CHECK(st_foreign_post(s2, &ids[0])->like_count == 7);
            apply_one(s2, ef_post_k(EF_FOREIGN_POST, &fa, &ids[0], NOW - 1000, "", false, "", false, 2, true, NOW, -2));
            CHECK(st_foreign_post(s2, &ids[0]) == NULL && s2->p_count == 0 && s2->p_bytes == 0);
            st_check_invariants(s2);
            state_free(s2);
        }
        /* counts: before the post (dropped), carried by the post, updates by version, stale ones ignored */
        {
            State *s2 = state_new();
            pg_uuid_t p1 = mkid(NOW - 100, 1);

            apply_one(s2, ef_count(&fa, &p1, 4, 4));
            apply_one(s2, ef_post_k(EF_FOREIGN_POST, &fa, &p1, NOW - 100, "x", false, "", true, 1, false, 0, -2));
            CHECK(st_foreign_post(s2, &p1)->like_count == 0 && st_foreign_post(s2, &p1)->count_version == 0);
            apply_one(s2, ef_post_kc(EF_FOREIGN_POST, &fa, &p1, NOW - 100, "x", false, "", true, 1, false, 0, -2, 4, 4));
            CHECK(st_foreign_post(s2, &p1)->like_count == 4);       /* a re-sent post refreshes its count */
            apply_one(s2, ef_count(&fa, &p1, 9, 9));
            CHECK(st_foreign_post(s2, &p1)->like_count == 9);
            apply_one(s2, ef_count(&fa, &p1, 3, 5));                /* a stale count (an older sync) */
            apply_one(s2, ef_post_kc(EF_FOREIGN_POST, &fa, &p1, NOW - 100, "x", false, "", true, 1, false, 0, -2, 2, 2));
            CHECK(st_foreign_post(s2, &p1)->like_count == 9 && st_foreign_post(s2, &p1)->count_version == 9);
            apply_one(s2, ef_count(&fa, &p1, 0, 10));               /* unlike down to zero */
            CHECK(st_foreign_post(s2, &p1)->like_count == 0 && st_foreign_post(s2, &p1)->count_version == 10);
            st_drop_p(s2);
            CHECK(s2->p_count == 0 && s2->p_bytes == 0 && !s2->has_horizon && st_foreign_post(s2, &p1) == NULL);
            apply_one(s2, ef_post_k(EF_FOREIGN_POST, &fa, &p1, NOW - 100, "x", false, "", true, 1, false, 0, -2));
            CHECK(st_foreign_post(s2, &p1)->like_count == 0);
            st_check_invariants(s2);
            state_free(s2);
        }
        state_free(s);
    }
    /* eviction down to empty: horizon is the successor of the last evicted id */
    {
        State *s = state_new();
        pg_uuid_t fa = rand_uuid_in_shard(2), p1 = mkid(NOW - 100, 1);
        pg_uuid_t succ;

        apply_one(s, ef_profile(&fa, "far", "Far", true, 1));
        s->p_budget = 50;
        apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &p1, NOW - 100, "x", false, "", true, 1, false, 0, -2));
        CHECK(s->p_count == 0 && s->has_horizon);
        succ = p1;
        uuid_succ(&succ);
        CHECK(cell_uuid_cmp(&s->horizon, &succ) == 0);
        st_check_invariants(s);
        state_free(s);
    }
}

/* ------------------------------------------------------------------------------------------------ */
/* Tests: K=3 groups, P with a small budget, scatter, the complete feed protocol                     */
/* ------------------------------------------------------------------------------------------------ */
static void
test_scatter(void)
{
    const int K = 3;
    int scatter_pages = 0, pages = 0;
    int budget_variants[] = {0, 600, 1500, 4000, 100000};

    cell_test_now_ms = NOW;
    for (uint64 seed = 1; seed <= 4; seed++)
        for (size_t bv = 0; bv < sizeof(budget_variants) / sizeof(budget_variants[0]); bv++)
        {
            World w;
            State *g[3];

            gen_world(&w, 300 + seed, 20, 400, K);
            /* the effects of each group: own ones, S ones; then P and counts for the other groups' posts */
            for (int gi = 0; gi < K; gi++)
            {
                int *order;

                cell_group = gi + 1;
                g[gi] = state_new();
                seed_rng(seed * 77 + (uint64) gi);
                order = shuffled(w.neff);
                apply_list(g[gi], w.eff, w.neff, order, 12, gi);
                free(order);
                g[gi]->p_budget = (uint64) budget_variants[bv];
                if (budget_variants[bv] == 0)
                    g[gi]->p_budget = 1ULL << 40;
            }
            for (int gi = 0; gi < K; gi++)
            {
                int cnt = 0;
                Eb *pe = malloc(sizeof(Eb) * (w.np * 3 + 1));
                int *order;

                cell_group = gi + 1;
                for (int p = 0; p < w.np; p++)
                {
                    int a = w.post[p].author;

                    if (w.shard[a] == gi || !w.post[p].live)
                        continue;
                    pe[cnt++] = ef_post_kc(EF_FOREIGN_POST, &w.uid[a], &w.post[p].id, w.post[p].ts, w.post[p].body,
                                           w.post[p].has_media, w.post[p].media, true, 1, false, 0, -2,
                                           (uint32) w_like_count(&w, p), w.cver[p]);
                    if (w.cver[p] > 1)      /* an older count (an earlier sync, a late batch) must never win */
                        pe[cnt++] = ef_count(&w.uid[a], &w.post[p].id, 1 + rndn(9), 1 + rndn((uint32) w.cver[p] - 1));
                    if (w_like_count(&w, p) > 0)
                        pe[cnt++] = ef_count(&w.uid[a], &w.post[p].id, (uint32) w_like_count(&w, p), w.cver[p]);
                }
                seed_rng(seed * 91 + (uint64) gi);
                order = shuffled(cnt);
                apply_list(g[gi], pe, cnt, order, 9, -1);
                free(order);
                for (int i = 0; i < cnt; i++)
                    free(pe[i].p);
                free(pe);
                cell_group = gi + 1;
                st_check_invariants(g[gi]);
                if (budget_variants[bv] > 0 && budget_variants[bv] < 100000)
                    CHECK(g[gi]->p_bytes <= g[gi]->p_budget);
            }

            for (int v = 0; v < w.nu; v++)
            {
                pg_uuid_t want[MAXP];
                int nw, gi = w.shard[v];
                char *cursor = NULL;
                int got_n = 0;

                if (!w.uactive[v])
                    continue;
                nw = naive_feed(&w, v, want);
                for (int guard = 0; guard < 100; guard++)
                {
                    FeedLocal *fl = malloc(sizeof(FeedLocal));
                    Buf err, out;
                    char cred[16];
                    int oc;
                    FeedCand extra[300];
                    int n_extra = 0;
                    bool incomplete = false;
                    R r;

                    cell_group = gi + 1;
                    credof(&w.uid[v], cred);
                    buf_init(&err, 64);
                    buf_init(&out, 256);
                    oc = read_feed_local(g[gi], &w.uid[v], cred, cursor, cursor ? (uint32) strlen(cursor) : 0, fl, &err);
                    CHECK(oc == OC_OK);
                    if (oc != OC_OK)
                    {
                        free(fl);
                        break;
                    }
                    pages++;
                    if (fl->need_scatter)
                    {
                        Buf resp[3];

                        scatter_pages++;
                        CHECK(fl->n_foreign > 0);
                        for (int h = 0; h < K; h++)
                        {
                            pg_uuid_t authors[5000];
                            int na = 0;
                            int cnt;

                            if (h == gi)
                                continue;
                            for (int i = 0; i < fl->n_foreign; i++)
                            {
                                CHECK(shard_of_uuid(&fl->foreign_authors[i]) != gi);
                                if (shard_of_uuid(&fl->foreign_authors[i]) == h)
                                    authors[na++] = fl->foreign_authors[i];
                            }
                            buf_init(&resp[h], 64);
                            cell_group = h + 1;
                            CHECK(read_scatter(g[h], &w.uid[v], fl->window_start, &fl->bound, authors, na, &resp[h]) == OC_OK);
                            cnt = scatter_decode(resp[h].data, resp[h].len, extra + n_extra, 300 - n_extra);
                            CHECK(cnt >= 0 && cnt <= 50);
                            if (cnt > 0)
                                n_extra += cnt;
                        }
                        cell_group = gi + 1;
                        oc = read_feed_render(g[gi], &w.uid[v], fl, extra, n_extra, incomplete, &out);
                        for (int h = 0; h < K; h++)
                            if (h != gi)
                                pfree(resp[h].data);
                    }
                    else
                        oc = read_feed_render(g[gi], &w.uid[v], fl, NULL, 0, false, &out);
                    r_parse(&r, &out, oc);
                    CHECK(oc == OC_OK);
                    if (oc == OC_OK)
                    {
                        const J *posts = jget(r.result, "posts");
                        const J *nc = jget(r.result, "next_cursor");

                        CHECK(!jget(r.result, "partial")->b && !jget(r.result, "incomplete")->b);
                        for (int i = 0; posts && i < posts->n; i++)
                        {
                            CHECKF(got_n + i < nw && strcmp(jstr(jget(posts->v[i], "post_id")), utxt(&want[got_n + i])) == 0,
                                   "seed %llu budget %d viewer %d: feed differs at %d", (unsigned long long) seed,
                                   budget_variants[bv], v, got_n + i);
                            check_post_view(&w, v, posts->v[i]);
                        }
                        got_n += posts ? posts->n : 0;
                        free(cursor);
                        cursor = (nc && nc->t == 's') ? strdup(nc->s) : NULL;
                        if (posts && posts->n < 50)
                            CHECK(cursor == NULL);
                    }
                    r_free(&r);
                    pfree(err.data);
                    pfree(out.data);
                    free(fl);
                    if (!cursor)
                        break;
                }
                free(cursor);
                CHECKF(got_n == nw, "seed %llu budget %d viewer %d: %d posts, expected %d", (unsigned long long) seed,
                       budget_variants[bv], v, got_n, nw);
            }
            /* a tombstone arriving after the foreign post hides it everywhere, in P and via scatter */
            for (int gi = 0; gi < K; gi++)
                state_free(g[gi]);
            free_world(&w);
        }
    cell_group = 1;
    cell_k = 1;
    CHECKF(scatter_pages > 20, "the scatter path must be exercised (got %d of %d pages)", scatter_pages, pages);
}


/* One page of the complete feed protocol over K group states (local phase, scatter, render). */
static R
protocol_page(State **g, int K, int gi, const pg_uuid_t *viewer, const char *cursor)
{
    FeedLocal *fl = malloc(sizeof(FeedLocal));
    Buf err, out, resp[8];
    int nresp = 0;
    char cred[16];
    FeedCand extra[300];
    int n_extra = 0, oc;
    R r;

    cell_group = gi + 1;
    credof(viewer, cred);
    buf_init(&err, 64);
    buf_init(&out, 256);
    oc = read_feed_local(g[gi], viewer, cred, cursor, cursor ? (uint32) strlen(cursor) : 0, fl, &err);
    CHECK(oc == OC_OK);
    if (oc == OC_OK && fl->need_scatter)
    {
        for (int h = 0; h < K; h++)
        {
            pg_uuid_t authors[5000];
            int na = 0, cnt;

            if (h == gi)
                continue;
            for (int i = 0; i < fl->n_foreign; i++)
                if (shard_of_uuid(&fl->foreign_authors[i]) == h)
                    authors[na++] = fl->foreign_authors[i];
            buf_init(&resp[nresp], 64);
            cell_group = h + 1;
            CHECK(read_scatter(g[h], viewer, fl->window_start, &fl->bound, authors, na, &resp[nresp]) == OC_OK);
            cnt = scatter_decode(resp[nresp].data, resp[nresp].len, extra + n_extra, 300 - n_extra);
            CHECK(cnt >= 0);
            if (cnt > 0)
                n_extra += cnt;
            nresp++;
        }
        cell_group = gi + 1;
        oc = read_feed_render(g[gi], viewer, fl, extra, n_extra, false, &out);
    }
    else if (oc == OC_OK)
        oc = read_feed_render(g[gi], viewer, fl, NULL, 0, false, &out);
    else
        outcome_body((uint8) oc, &out);
    r_parse(&r, &out, oc);
    for (int i = 0; i < nresp; i++)
        pfree(resp[i].data);
    pfree(err.data);
    pfree(out.data);
    free(fl);
    return r;
}

/* Every page comes from the scatter (P holds nothing): the cap of 50 per group answer must not truncate. */
static void
test_scatter_full_pages(void)
{
    static const int ns[] = {1, 49, 50, 51, 99, 100, 101, 150, 175};

    cell_k = 3;
    cell_test_now_ms = NOW;
    for (size_t ni = 0; ni < sizeof(ns) / sizeof(ns[0]); ni++)
    {
        int n = ns[ni];
        State *g[3];
        pg_uuid_t viewer = rand_uuid_in_shard(0), author = rand_uuid_in_shard(1);
        char *cursor = NULL;
        int total = 0, pages = 0;

        for (int gi = 0; gi < 3; gi++)
        {
            cell_group = gi + 1;
            g[gi] = state_new();
            apply_one(g[gi], ef_profile(&viewer, "viewer", "V", true, 1));
            apply_one(g[gi], ef_profile(&author, "author", "A", true, 1));
        }
        cell_group = 1;
        apply_one(g[0], ef_user(&viewer, "viewer", "V", true, 1, 0, false, 0, 0));
        apply_one(g[0], ef_follow(&viewer, &author, true, 1, 0, 0));
        g[0]->p_budget = 1;                 /* P keeps nothing: every post lives in the author's group */
        cell_group = 2;
        apply_one(g[1], ef_user(&author, "author", "A", true, 1, 0, false, 0, 1));
        for (int i = 0; i < n; i++)
        {
            pg_uuid_t id = mkid(NOW - 1000 - (int64) i * 100, (uint64) i + 1);

            cell_group = 2;
            apply_one(g[1], ef_post_k(EF_POST, &author, &id, NOW - 1000 - (int64) i * 100, "2KiB-ish body", false, "", true,
                                      1, false, 0, 1));
            cell_group = 1;
            apply_one(g[0], ef_post_k(EF_FOREIGN_POST, &author, &id, NOW - 1000 - (int64) i * 100, "2KiB-ish body", false,
                                      "", true, 1, false, 0, -2));
        }
        CHECK(g[0]->p_count == 0 && g[0]->has_horizon);
        for (int guard = 0; guard < 20; guard++)
        {
            R r = protocol_page(g, 3, 0, &viewer, cursor);
            const J *posts = jget(r.result, "posts"), *nc = jget(r.result, "next_cursor");

            CHECK(r.oc == OC_OK);
            pages++;
            total += posts ? posts->n : 0;
            free(cursor);
            cursor = (nc && nc->t == 's') ? strdup(nc->s) : NULL;
            r_free(&r);
            if (!cursor)
                break;
        }
        free(cursor);
        CHECKF(total == n, "scatter-only feed of %d posts returned %d in %d pages", n, total, pages);
        for (int gi = 0; gi < 3; gi++)
            state_free(g[gi]);
    }
    cell_group = 1;
    cell_k = 1;
}


/* viewer_liked on reads served by the author's group comes from the post's like marks. */
static void
test_viewer_liked_marks(void)
{
    State *s = state_new();
    pg_uuid_t au, lk, own, pid = mkid(NOW - 100, 1), pid2 = mkid(NOW - 200, 2);
    R r;

    cell_k = 3;
    cell_group = 1;
    cell_test_now_ms = NOW;
    au = rand_uuid_in_shard(0);
    lk = rand_uuid_in_shard(1);         /* a user of another group: its likes rows live there */
    own = rand_uuid_in_shard(0);
    for (int i = 0; i < 3; i++)
    {
        const pg_uuid_t *u = i == 0 ? &au : i == 1 ? &lk : &own;

        apply_one(s, ef_profile(u, i == 0 ? "au" : i == 1 ? "lk" : "own", "N", true, 1));
    }
    apply_one(s, ef_user(&au, "au", "N", true, 1, 0, false, 0, 0));
    apply_one(s, ef_user(&own, "own", "N", true, 1, 0, false, 0, 0));
    apply_one(s, ef_post_k(EF_POST, &au, &pid, NOW - 100, "a", false, "", true, 1, false, 0, 0));
    apply_one(s, ef_post_k(EF_POST, &au, &pid2, NOW - 200, "b", false, "", true, 1, false, 0, 0));
    /* no mark: not liked */
    r = do_post(s, &lk, &au, &pid, NULL);
    CHECK(r.oc == OC_OK && !jget(jget(r.result, "post"), "viewer_liked")->b);
    r_free(&r);
    apply_one(s, ef_mark(&au, &pid, &lk, true, 1, 0));
    apply_one(s, ef_count_sh(&au, &pid, 1, 1, 0));
    r = do_post(s, &lk, &au, &pid, NULL);
    CHECK(r.oc == OC_OK && jget(jget(r.result, "post"), "viewer_liked")->b);
    CHECK((int) jget(jget(r.result, "post"), "like_count")->d == 1);
    r_free(&r);
    r = do_author(s, &lk, &au, NULL, NULL);
    CHECK(r.oc == OC_OK && jget(jget(r.result, "posts")->v[0], "viewer_liked")->b);        /* newest first: pid */
    CHECK(!jget(jget(r.result, "posts")->v[1], "viewer_liked")->b);
    r_free(&r);
    apply_one(s, ef_mark(&au, &pid, &lk, false, 2, 0));
    r = do_post(s, &lk, &au, &pid, NULL);
    CHECK(!jget(jget(r.result, "post"), "viewer_liked")->b);
    r_free(&r);
    /* a local viewer's own like row counts too, with or without the mark */
    apply_one(s, ef_like(&own, &au, &pid2, true, 1, 0, 0));
    r = do_post(s, &own, &au, &pid2, NULL);
    CHECK(jget(jget(r.result, "post"), "viewer_liked")->b);
    r_free(&r);
    /* feeds use the viewer's own likes only: a mark of another viewer does not leak into it */
    apply_one(s, ef_follow(&own, &au, true, 1, 0, 0));
    apply_one(s, ef_mark(&au, &pid, &own, true, 1, 0));     /* mark without a like row (as if the like row lived elsewhere) */
    r = do_feed(s, &own, NULL, NULL);
    CHECK(r.oc == OC_OK && jget(r.result, "posts")->n == 2);
    for (int i = 0; i < 2; i++)
    {
        const J *p = jget(r.result, "posts")->v[i];

        CHECK(jget(p, "viewer_liked")->b == (strcmp(jstr(jget(p, "post_id")), utxt(&pid2)) == 0));
    }
    r_free(&r);
    state_free(s);
    cell_k = 1;
}


/* ------------------------------------------------------------------------------------------------ */
/* Fuzz: K = 3, own and S effects in random order interleaved with P traffic, P drops and budget changes */
/* ------------------------------------------------------------------------------------------------ */
static void
test_fuzz(void)
{
    cell_test_now_ms = NOW;
    for (uint64 seed = 1; seed <= 12; seed++)
    {
        World w;
        State *s = state_new(), *ref = state_new();
        Eb *own = malloc(sizeof(Eb) * 4000), *pe = malloc(sizeof(Eb) * 2000);
        int n_own = 0, n_p = 0;
        int *order;
        char h1[65], h2[65];
        int ops_done = 0;

        gen_world(&w, 1000 + seed, 16, 140, 3);
        cell_group = 1;
        for (int i = 0; i < w.neff; i++)
            if (w.eff[i].shard < 0 || w.eff[i].shard == 0)
                own[n_own++] = w.eff[i];
        for (int p = 0; p < w.np; p++)
        {
            int a = w.post[p].author;

            if (w.shard[a] == 0)
                continue;
            if (w.post[p].live || rndn(4) == 0)
                pe[n_p++] = ef_post_k(EF_FOREIGN_POST, &w.uid[a], &w.post[p].id, w.post[p].ts, w.post[p].body, w.post[p].has_media,
                                      w.post[p].media, w.post[p].live, 1, false, 0, -2);
            if (rndn(3) == 0)
                pe[n_p++] = ef_count(&w.uid[a], &w.post[p].id, 1 + rndn(9), 1 + rndn(20));
            if (rndn(5) == 0)       /* a duplicate delivery */
                pe[n_p++] = ef_post_k(EF_FOREIGN_POST, &w.uid[a], &w.post[p].id, w.post[p].ts, w.post[p].body, w.post[p].has_media,
                                      w.post[p].media, true, 1, false, 0, -2);
        }
        apply_list(ref, own, n_own, NULL, 1000000, -1);
        st_check_invariants(ref);
        state_hash(ref, h2);

        seed_rng(seed * 7919);
        order = shuffled(n_own);
        {
            /* the counts of a post follow its effects (stable partition of the shuffled order), as in production */
            int *o2 = malloc(sizeof(int) * (n_own + 1)), k = 0;

            for (int i = 0; i < n_own; i++)
                if (own[order[i]].kind != EF_COUNT)
                    o2[k++] = order[i];
            for (int i = 0; i < n_own; i++)
                if (own[order[i]].kind == EF_COUNT)
                    o2[k++] = order[i];
            free(order);
            order = o2;
        }
        {
            int io = 0, ip = 0;

            s->p_budget = 2000 + rndn(20000);
            feed_tolerates_scatter = true;
            while (io < n_own || ip < n_p)
            {
                uint32 r = rndn(100);

                if (r < 3)
                {
                    st_drop_p(s);
                    st_check_invariants(s);
                }
                else if (r < 6)
                    s->p_budget = 500 + rndn(30000);
                else if (r < 9)
                {
                    char hx[65];

                    state_hash(s, hx);
                }
                else if (r < 14)
                {
                    st_p_enforce_budget(s);     /* a lowered budget takes effect at the next insert; here, before the check */
                    st_check_invariants(s);
                }
                else if (r < 20)
                {
                    int v = (int) rndn((uint32) w.nu);
                    R rr = do_feed(s, &w.uid[v], NULL, NULL);

                    r_free(&rr);
                }
                else if (r < 60 && io < n_own)
                {
                    int cnt = 1 + (int) rndn(6);
                    Buf b;
                    int taken = 0;

                    buf_init(&b, 256);
                    batch_begin(&b);
                    for (; cnt > 0 && io < n_own; cnt--, io++)
                    {
                        buf_put(&b, own[order[io]].p, own[order[io]].n);
                        taken++;
                    }
                    batch_end(&b, (uint32) taken);
                    state_apply_batch(s, b.data, b.len);
                    pfree(b.data);
                }
                else if (ip < n_p)
                {
                    int cnt = 1 + (int) rndn(4);
                    Buf b;
                    int taken = 0;

                    buf_init(&b, 256);
                    batch_begin(&b);
                    for (; cnt > 0 && ip < n_p; cnt--, ip++)
                    {
                        buf_put(&b, pe[ip].p, pe[ip].n);
                        taken++;
                    }
                    batch_end(&b, (uint32) taken);
                    state_apply_batch(s, b.data, b.len);
                    pfree(b.data);
                }
                ops_done++;
                if (io < n_own && ip >= n_p && rndn(3) == 0)
                    ip = 0;             /* replay the whole P stream again (resync) */
                if (ops_done > 6000)
                    break;
            }
        }
        feed_tolerates_scatter = false;
        st_p_enforce_budget(s);
        st_check_invariants(s);
        state_hash(s, h1);
        CHECKF(strcmp(h1, h2) == 0, "fuzz seed %llu: hash differs from the canonical-order state", (unsigned long long) seed);
        st_drop_p(s);
        st_check_invariants(s);
        state_hash(s, h1);
        CHECKF(strcmp(h1, h2) == 0, "fuzz seed %llu: hash differs after dropping P", (unsigned long long) seed);
        free(order);
        for (int i = 0; i < n_p; i++)
            free(pe[i].p);
        free(pe);
        free(own);
        state_free(s);
        state_free(ref);
        free_world(&w);
    }
    cell_group = 1;
    cell_k = 1;
}

/* A foreign post tombstoned after it entered P disappears from the feed at once. */
static void
test_tombstone_p(void)
{
    State *s = state_new();
    pg_uuid_t me, fa, pid = mkid(NOW - 1000, 1), pid2 = mkid(NOW - 2000, 2);
    R r;

    cell_k = 3;
    cell_group = 1;
    cell_test_now_ms = NOW;
    me = rand_uuid_in_shard(0);
    fa = rand_uuid_in_shard(1);
    apply_one(s, ef_user(&me, "me", "Me", true, 1, 0, false, 0, 0));
    apply_one(s, ef_profile(&me, "me", "Me", true, 1));
    apply_one(s, ef_profile(&fa, "far", "Far", true, 1));
    apply_one(s, ef_follow(&me, &fa, true, 1, 0, 0));
    apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &pid, NOW - 1000, "a", false, "", true, 1, false, 0, -2));
    apply_one(s, ef_post_k(EF_FOREIGN_POST, &fa, &pid2, NOW - 2000, "b", false, "", true, 1, false, 0, -2));
    r = do_feed(s, &me, NULL, NULL);
    CHECK(jget(r.result, "posts")->n == 2);
    r_free(&r);
    apply_one(s, ef_tomb(&fa, &pid));
    r = do_feed(s, &me, NULL, NULL);
    CHECK(jget(r.result, "posts")->n == 1 && strcmp(jstr(jget(jget(r.result, "posts")->v[0], "post_id")), utxt(&pid2)) == 0);
    r_free(&r);
    /* author deactivated: hidden; blocked: hidden */
    apply_one(s, ef_profile(&fa, "far", "Far", false, 2));
    r = do_feed(s, &me, NULL, NULL);
    CHECK(jget(r.result, "posts")->n == 0);
    r_free(&r);
    apply_one(s, ef_profile(&fa, "far", "Far renamed", true, 3));
    r = do_feed(s, &me, NULL, NULL);
    CHECK(jget(r.result, "posts")->n == 1);
    CHECK(strcmp(jstr(jget(jget(r.result, "posts")->v[0], "author_display_name")), "Far renamed") == 0);
    r_free(&r);
    {
        const pg_uuid_t *lo = cell_uuid_cmp(&me, &fa) < 0 ? &me : &fa, *hi = lo == &me ? &fa : &me;

        apply_one(s, ef_block(lo, hi, true, false, 1, -1));
        r = do_feed(s, &me, NULL, NULL);
        CHECK(jget(r.result, "posts")->n == 0);
        r_free(&r);
    }
    st_check_invariants(s);
    state_free(s);
    cell_k = 1;
}


/* ------------------------------------------------------------------------------------------------ */
/* --dump DIR: a world as SQL (for the tables) and as effect batches (for the live state), for c1test  */
/* ------------------------------------------------------------------------------------------------ */
static void
sq_text(FILE *f, const char *p, uint32 n)
{
    if (n == 0)
    {
        fputs("''", f);
        return;
    }
    fputs("convert_from('\\x", f);
    for (uint32 i = 0; i < n; i++)
        fprintf(f, "%02x", (unsigned char) p[i]);
    fputs("'::bytea,'UTF8')", f);
}

static void
sq_uuid(FILE *f, const pg_uuid_t *u)
{
    fprintf(f, "'%s'::uuid", utxt(u));
}

static void
sq_ts(FILE *f, int64 ms)
{
    fprintf(f, "(timestamptz 'epoch' + %lld * interval '1 millisecond')", (long long) ms);
}

static void
sq_bool(FILE *f, bool b)
{
    fputs(b ? "true" : "false", f);
}

/* Emit one upsert for the effect (kinds the tables hold). */
static void
emit_sql(FILE *f, const Eb *e)
{
    Rd r;
    pg_uuid_t a, b, c, d, x;
    uint32 n1 = 0, n2 = 0, n3 = 0;
    const char *s1 = "", *s2 = "", *s3 = "";

    rd_init(&r, (const char *) e->p + 5, e->n - 5);
    switch (e->kind)
    {
        case EF_USER:
        case EF_PROFILE:
            {
                bool active, has_del = false;
                uint64 ver;
                int64 created = 0, del = 0;

                rd_uuid(&r, &a);
                s1 = rd_str(&r, &n1);
                s2 = rd_str(&r, &n2);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                if (e->kind == EF_USER)
                {
                    created = rd_i64(&r);
                    has_del = rd_u8(&r);
                    del = rd_i64(&r);
                    fputs("INSERT INTO users(id,handle,display_name,state,version,created_at,deleted_at) VALUES(", f);
                    sq_uuid(f, &a);
                    fputs(",", f);
                    sq_text(f, s1, n1);
                    fputs(",", f);
                    sq_text(f, s2, n2);
                    fprintf(f, ",'%s',%llu,", active ? "ACTIVE" : "DELETED", (unsigned long long) ver);
                    sq_ts(f, created);
                    fputs(",", f);
                    if (has_del)
                        sq_ts(f, del);
                    else
                        fputs("NULL", f);
                    fputs(") ON CONFLICT (id) DO UPDATE SET display_name=EXCLUDED.display_name,state=EXCLUDED.state,"
                          "version=EXCLUDED.version,deleted_at=EXCLUDED.deleted_at WHERE users.version<EXCLUDED.version;\n", f);
                }
                else
                {
                    fputs("INSERT INTO s_profiles(id,handle,display_name,active,version) VALUES(", f);
                    sq_uuid(f, &a);
                    fputs(",", f);
                    sq_text(f, s1, n1);
                    fputs(",", f);
                    sq_text(f, s2, n2);
                    fputs(",", f);
                    sq_bool(f, active);
                    fprintf(f, ",%llu) ON CONFLICT (id) DO UPDATE SET display_name=EXCLUDED.display_name,"
                               "active=EXCLUDED.active,version=EXCLUDED.version WHERE s_profiles.version<EXCLUDED.version;\n",
                            (unsigned long long) ver);
                }
            }
            break;
        case EF_HANDLE:
            {
                int64 created;

                s1 = rd_str(&r, &n1);
                rd_uuid(&r, &a);
                created = rd_i64(&r);
                fputs("INSERT INTO handles(handle,user_id,created_at) VALUES(", f);
                sq_text(f, s1, n1);
                fputs(",", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_ts(f, created);
                fputs(") ON CONFLICT DO NOTHING;\n", f);
            }
            break;
        case EF_FOLLOW:
            {
                bool active;
                uint64 ver;
                int64 upd;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                upd = rd_i64(&r);
                fputs("INSERT INTO follows(follower_id,followee_id,active,edge_version,updated_at) VALUES(", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_bool(f, active);
                fprintf(f, ",%llu,", (unsigned long long) ver);
                sq_ts(f, upd);
                fputs(") ON CONFLICT (follower_id,followee_id) DO UPDATE SET active=EXCLUDED.active,"
                      "edge_version=EXCLUDED.edge_version,updated_at=EXCLUDED.updated_at "
                      "WHERE follows.edge_version<EXCLUDED.edge_version;\n", f);
            }
            break;
        case EF_POST:
            {
                int64 ts, del;
                bool has_media, live, has_del;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                ts = rd_i64(&r);
                s1 = rd_str(&r, &n1);
                has_media = rd_u8(&r);
                s2 = rd_str(&r, &n2);
                live = rd_u8(&r);
                ver = rd_u64(&r);
                has_del = rd_u8(&r);
                del = rd_i64(&r);
                fputs("INSERT INTO posts(author_id,post_id,post_ts,body,media_key,state,entity_version,deleted_at) VALUES(", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_ts(f, ts);
                fputs(",", f);
                sq_text(f, s1, n1);
                fputs(",", f);
                if (has_media)
                    sq_text(f, s2, n2);
                else
                    fputs("NULL", f);
                fprintf(f, ",'%s',%llu,", live ? "LIVE" : "DELETED", (unsigned long long) ver);
                if (has_del)
                    sq_ts(f, del);
                else
                    fputs("NULL", f);
                fputs(") ON CONFLICT (author_id,post_id) DO UPDATE SET body=EXCLUDED.body,media_key=EXCLUDED.media_key,"
                      "state=EXCLUDED.state,entity_version=EXCLUDED.entity_version,deleted_at=EXCLUDED.deleted_at "
                      "WHERE posts.entity_version<EXCLUDED.entity_version;\n", f);
            }
            break;
        case EF_LIKE:
            {
                bool active;
                uint64 ver;
                int64 upd;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                rd_uuid(&r, &c);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                upd = rd_i64(&r);
                fputs("INSERT INTO likes(user_id,post_author_id,post_id,active,edge_version,updated_at) VALUES(", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_uuid(f, &c);
                fputs(",", f);
                sq_bool(f, active);
                fprintf(f, ",%llu,", (unsigned long long) ver);
                sq_ts(f, upd);
                fputs(") ON CONFLICT (user_id,post_author_id,post_id) DO UPDATE SET active=EXCLUDED.active,"
                      "edge_version=EXCLUDED.edge_version,updated_at=EXCLUDED.updated_at "
                      "WHERE likes.edge_version<EXCLUDED.edge_version;\n", f);
            }
            break;
        case EF_LIKE_MARK:
            {
                bool active;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                rd_uuid(&r, &c);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                fputs("INSERT INTO like_marks(post_author_id,post_id,liker_id,active,edge_version) VALUES(", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_uuid(f, &c);
                fputs(",", f);
                sq_bool(f, active);
                fprintf(f, ",%llu) ON CONFLICT (post_author_id,post_id,liker_id) DO UPDATE SET active=EXCLUDED.active,"
                           "edge_version=EXCLUDED.edge_version WHERE like_marks.edge_version<EXCLUDED.edge_version;\n",
                        (unsigned long long) ver);
            }
            break;
        case EF_BLOCK:
            {
                bool x1, x2;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                x1 = rd_u8(&r);
                x2 = rd_u8(&r);
                ver = rd_u64(&r);
                fputs("INSERT INTO s_blocks(lo_id,hi_id,lo_blocks_hi,hi_blocks_lo,version) VALUES(", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_bool(f, x1);
                fputs(",", f);
                sq_bool(f, x2);
                fprintf(f, ",%llu) ON CONFLICT (lo_id,hi_id) DO UPDATE SET lo_blocks_hi=EXCLUDED.lo_blocks_hi,"
                           "hi_blocks_lo=EXCLUDED.hi_blocks_lo,version=EXCLUDED.version WHERE s_blocks.version<EXCLUDED.version;\n",
                        (unsigned long long) ver);
            }
            break;
        case EF_COUNT:
            {
                uint32 cn;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                cn = rd_u32(&r);
                ver = rd_u64(&r);
                fputs("INSERT INTO post_counts(post_id,post_author_id,like_count,count_version) VALUES(", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_uuid(f, &a);
                fprintf(f, ",%u,%llu) ON CONFLICT (post_id) DO UPDATE SET like_count=EXCLUDED.like_count,"
                           "count_version=EXCLUDED.count_version WHERE post_counts.count_version<EXCLUDED.count_version;\n",
                        cn, (unsigned long long) ver);
            }
            break;
        case EF_TOMBSTONE:
            rd_uuid(&r, &a);
            rd_uuid(&r, &b);
            fputs("INSERT INTO s_tombstones(post_author_id,post_id) VALUES(", f);
            sq_uuid(f, &a);
            fputs(",", f);
            sq_uuid(f, &b);
            fputs(") ON CONFLICT DO NOTHING;\n", f);
            break;
        case EF_COMMENT:
            {
                bool has_parent, live;
                pg_uuid_t parent;
                uint8 depth;
                uint64 ver;
                int64 created;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                rd_uuid(&r, &c);
                rd_uuid(&r, &d);
                rd_uuid(&r, &x);
                has_parent = rd_u8(&r);
                rd_uuid(&r, &parent);
                depth = rd_u8(&r);
                s1 = rd_str(&r, &n1);
                live = rd_u8(&r);
                ver = rd_u64(&r);
                created = rd_i64(&r);
                fputs("INSERT INTO comments(root_id,comment_id,post_author_id,post_id,author_id,parent_id,depth,body,state,"
                      "entity_version,created_at) VALUES(", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_uuid(f, &c);
                fputs(",", f);
                sq_uuid(f, &d);
                fputs(",", f);
                sq_uuid(f, &x);
                fputs(",", f);
                if (has_parent)
                    sq_uuid(f, &parent);
                else
                    fputs("NULL", f);
                fprintf(f, ",%u,", depth);
                sq_text(f, s1, n1);
                fprintf(f, ",'%s',%llu,", live ? "LIVE" : "DELETED", (unsigned long long) ver);
                sq_ts(f, created);
                fputs(") ON CONFLICT (root_id,comment_id) DO UPDATE SET body=EXCLUDED.body,state=EXCLUDED.state,"
                      "entity_version=EXCLUDED.entity_version WHERE comments.entity_version<EXCLUDED.entity_version;\n", f);
            }
            break;
        case EF_REQUEST:
            {
                bool has_hash;
                const uint8 *hash;
                int64 created;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                s1 = rd_str(&r, &n1);
                has_hash = rd_u8(&r);
                hash = (const uint8 *) r.p;
                r.p += 32;
                s2 = rd_str(&r, &n2);
                s3 = rd_str(&r, &n3);
                created = rd_i64(&r);
                fputs("INSERT INTO request_results(actor_id,request_key,action,args_hash,outcome,result,created_at) VALUES(", f);
                sq_uuid(f, &a);
                fputs(",", f);
                sq_uuid(f, &b);
                fputs(",", f);
                sq_text(f, s1, n1);
                fputs(",", f);
                if (has_hash)
                {
                    fputs("decode('", f);
                    for (int i = 0; i < 32; i++)
                        fprintf(f, "%02x", hash[i]);
                    fputs("','hex')", f);
                }
                else
                    fputs("NULL", f);
                fputs(",", f);
                sq_text(f, s2, n2);
                fputs(",", f);
                sq_text(f, s3, n3);
                fputs("::jsonb,", f);
                sq_ts(f, created);
                fputs(") ON CONFLICT DO NOTHING;\n", f);
            }
            break;
        default:
            break;
    }
}

/* [u32 len][batch] frames of up to 20 effects each */
static void
write_frames(FILE *f, Eb *list, int n)
{
    int i = 0;

    while (i < n)
    {
        Buf b;
        int cnt = 0;
        uint32 len;

        buf_init(&b, 256);
        batch_begin(&b);
        for (; i < n && cnt < 20; i++, cnt++)
            buf_put(&b, list[i].p, list[i].n);
        batch_end(&b, (uint32) cnt);
        len = b.len;
        fwrite(&len, 4, 1, f);
        fwrite(b.data, 1, b.len, f);
        pfree(b.data);
    }
}

/* Effects of group 1 (shard 0) and of S, in list order. */
static int
filter_group0(const World *w, Eb *out, int extra_n, const Eb *extra)
{
    int n = 0;

    for (int i = 0; i < w->neff; i++)
        if (w->eff[i].shard < 0 || w->eff[i].shard == 0)
            out[n++] = w->eff[i];
    for (int i = 0; i < extra_n; i++)
        if (extra[i].shard < 0 || extra[i].shard == 0)
            out[n++] = extra[i];
    return n;
}

static void
write_tx_sql(const char *path, Eb *list, int n, bool commit)
{
    FILE *f = fopen(path, "w");
    Buf b;

    buf_init(&b, 256);
    batch_begin(&b);
    for (int i = 0; i < n; i++)
        buf_put(&b, list[i].p, list[i].n);
    batch_end(&b, (uint32) n);
    fputs("BEGIN;\n", f);
    for (int i = 0; i < n; i++)
        emit_sql(f, &list[i]);
    fputs("SELECT c1_insert_record('\\x", f);
    for (uint32 i = 0; i < b.len; i++)
        fprintf(f, "%02x", (unsigned char) b.data[i]);
    fputs("'::bytea);\n", f);
    fputs(commit ? "COMMIT;\n" : "ROLLBACK;\n", f);
    fclose(f);
    pfree(b.data);
}

static int
dump_world(const char *dir, uint64 seed)
{
    World base, delta, aborted;
    Eb *list = malloc(sizeof(Eb) * 8000);
    Eb extra[16];
    int nx = 0, n;
    char path[512];
    FILE *f;
    int dp = -1, fu[2] = {-1, -1}, lu = -1, lp = -1;

    cell_group = 1;
    gen_world(&base, seed, 30, 300, 3);
    gen_world(&delta, seed + 1, 8, 40, 3);
    gen_world(&aborted, seed + 2, 3, 12, 3);
    /* effects of the delta that touch base entities (all of group 1 / S) */
    for (int p = 0; p < base.np && dp < 0; p++)
        if (base.post[p].live && base.shard[base.post[p].author] == 0)
            dp = p;
    for (int u = 0; u < base.nu; u++)
        if (base.uactive[u] && base.shard[u] == 0)
        {
            if (fu[0] < 0)
                fu[0] = u;
            else if (fu[1] < 0)
                fu[1] = u;
            else if (lu < 0)
                lu = u;
        }
    for (int p = 0; p < base.np && lp < 0; p++)
        if (base.post[p].live && base.shard[base.post[p].author] == 0 && p != dp)
            lp = p;
    if (dp >= 0)
    {
        int a = base.post[dp].author;

        extra[nx++] = ef_post_k(EF_POST, &base.uid[a], &base.post[dp].id, base.post[dp].ts, "", false, "", false, 3, true,
                                NOW, 0);
        extra[nx++] = ef_tomb(&base.uid[a], &base.post[dp].id);
    }
    if (fu[0] >= 0 && fu[1] >= 0)
        extra[nx++] = ef_follow(&base.uid[fu[0]], &base.uid[fu[1]], true, 9, NOW, 0);
    if (lu >= 0 && lp >= 0)
    {
        extra[nx++] = ef_like(&base.uid[lu], &base.uid[base.post[lp].author], &base.post[lp].id, true, 9, NOW, 0);
        extra[nx++] = ef_mark(&base.uid[base.post[lp].author], &base.post[lp].id, &base.uid[lu], true, 9, 0);
        extra[nx++] = ef_count_sh(&base.uid[base.post[lp].author], &base.post[lp].id,
                                  (uint32) (base.cnt[lp] + (base.liked[lu][lp] ? 0 : 1)), base.cver[lp] + 1, 0);
    }
    if (fu[0] >= 0)
    {
        extra[nx++] = ef_user(&base.uid[fu[0]], base.handle[fu[0]], "renamed user", true, 7, NOW - 10 * DAY, false, 0, 0);
        extra[nx++] = ef_profile(&base.uid[fu[0]], base.handle[fu[0]], "renamed user", true, 7);
    }

    snprintf(path, sizeof(path), "%s/base.sql", dir);
    f = fopen(path, "w");
    n = filter_group0(&base, list, 0, NULL);
    fputs("BEGIN;\n", f);
    for (int i = 0; i < n; i++)
        emit_sql(f, &list[i]);
    fputs("COMMIT;\n", f);
    fclose(f);
    snprintf(path, sizeof(path), "%s/base.bin", dir);
    f = fopen(path, "wb");
    write_frames(f, list, n);
    fclose(f);

    n = filter_group0(&delta, list, nx, extra);
    snprintf(path, sizeof(path), "%s/delta_commit.sql", dir);
    write_tx_sql(path, list, n, true);
    snprintf(path, sizeof(path), "%s/delta.bin", dir);
    f = fopen(path, "wb");
    write_frames(f, list, n);
    fclose(f);

    n = filter_group0(&aborted, list, 0, NULL);
    snprintf(path, sizeof(path), "%s/delta_abort.sql", dir);
    write_tx_sql(path, list, n, false);
    printf("dumped world seed %llu to %s (%d base users, %d base posts)\n", (unsigned long long) seed, dir, base.nu, base.np);
    return 0;
}


/* ------------------------------------------------------------------------------------------------ */
/* --gen-scaled FILE [requests]: a half-1x share (group 1 of 2) as effect frames, for footprint tests  */
/* ------------------------------------------------------------------------------------------------ */

/* COPY text for the same effects (the tables the rebuild reads) */
typedef struct CopyOut {
    FILE *f[16];
} CopyOut;

static void
cp_text(FILE *f, const char *p, uint32 n)
{
    for (uint32 i = 0; i < n; i++)
    {
        char c = p[i];

        if (c == '\\')
            fputs("\\\\", f);
        else if (c == '\t')
            fputs("\\t", f);
        else if (c == '\n')
            fputs("\\n", f);
        else if (c == '\r')
            fputs("\\r", f);
        else
            fputc(c, f);
    }
}

static void
cp_ts(FILE *f, int64 ms)
{
    char t[25];

    rfc3339_ms(ms, t);
    fputs(t, f);
}

static void
emit_copy(CopyOut *c, const Eb *e)
{
    Rd r;
    pg_uuid_t a, b, d, x, y;
    uint32 n1 = 0, n2 = 0, n3 = 0;
    const char *s1 = "", *s2 = "", *s3 = "";
    FILE *f;

    rd_init(&r, (const char *) e->p + 5, e->n - 5);
    switch (e->kind)
    {
        case EF_USER:
        case EF_PROFILE:
            {
                bool active, has_del = false;
                uint64 ver;
                int64 created = 0, del = 0;

                rd_uuid(&r, &a);
                s1 = rd_str(&r, &n1);
                s2 = rd_str(&r, &n2);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                if (e->kind == EF_USER)
                {
                    created = rd_i64(&r);
                    has_del = rd_u8(&r);
                    del = rd_i64(&r);
                    f = c->f[0];
                    fprintf(f, "%s\t", utxt(&a));
                    cp_text(f, s1, n1);
                    fputc('\t', f);
                    cp_text(f, s2, n2);
                    fprintf(f, "\t%s\t%llu\t", active ? "ACTIVE" : "DELETED", (unsigned long long) ver);
                    cp_ts(f, created);
                    fputc('\t', f);
                    if (has_del)
                        cp_ts(f, del);
                    else
                        fputs("\\N", f);
                    fputc('\n', f);
                }
                else
                {
                    f = c->f[10];
                    fprintf(f, "%s\t", utxt(&a));
                    cp_text(f, s1, n1);
                    fputc('\t', f);
                    cp_text(f, s2, n2);
                    fprintf(f, "\t%c\t%llu\n", active ? 't' : 'f', (unsigned long long) ver);
                }
            }
            break;
        case EF_HANDLE:
            s1 = rd_str(&r, &n1);
            rd_uuid(&r, &a);
            f = c->f[1];
            cp_text(f, s1, n1);
            fprintf(f, "\t%s\t", utxt(&a));
            cp_ts(f, rd_i64(&r));
            fputc('\n', f);
            break;
        case EF_FOLLOW:
            {
                bool active;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                f = c->f[2];
                fprintf(f, "%s\t%s\t%c\t%llu\t", utxt(&a), utxt(&b), active ? 't' : 'f', (unsigned long long) ver);
                cp_ts(f, rd_i64(&r));
                fputc('\n', f);
            }
            break;
        case EF_POST:
            {
                int64 ts, del;
                bool has_media, live, has_del;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                ts = rd_i64(&r);
                s1 = rd_str(&r, &n1);
                has_media = rd_u8(&r);
                s2 = rd_str(&r, &n2);
                live = rd_u8(&r);
                ver = rd_u64(&r);
                has_del = rd_u8(&r);
                del = rd_i64(&r);
                f = c->f[3];
                fprintf(f, "%s\t%s\t", utxt(&a), utxt(&b));
                cp_ts(f, ts);
                fputc('\t', f);
                cp_text(f, s1, n1);
                fputc('\t', f);
                if (has_media)
                    cp_text(f, s2, n2);
                else
                    fputs("\\N", f);
                fprintf(f, "\t%s\t%llu\t", live ? "LIVE" : "DELETED", (unsigned long long) ver);
                if (has_del)
                    cp_ts(f, del);
                else
                    fputs("\\N", f);
                fputc('\n', f);
            }
            break;
        case EF_LIKE:
            {
                bool active;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                rd_uuid(&r, &d);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                f = c->f[4];
                fprintf(f, "%s\t%s\t%s\t%c\t%llu\t", utxt(&a), utxt(&b), utxt(&d), active ? 't' : 'f', (unsigned long long) ver);
                cp_ts(f, rd_i64(&r));
                fputc('\n', f);
            }
            break;
        case EF_COUNT:
            {
                uint32 cn;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                cn = rd_u32(&r);
                ver = rd_u64(&r);
                fprintf(c->f[11], "%s\t%s\t%u\t%llu\n", utxt(&b), utxt(&a), cn, (unsigned long long) ver);
            }
            break;
        case EF_LIKE_MARK:
            {
                bool active;
                uint64 ver;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                rd_uuid(&r, &d);
                active = rd_u8(&r);
                ver = rd_u64(&r);
                f = c->f[5];
                fprintf(f, "%s\t%s\t%s\t%c\t%llu\n", utxt(&a), utxt(&b), utxt(&d), active ? 't' : 'f', (unsigned long long) ver);
            }
            break;
        case EF_COMMENT:
            {
                bool has_parent, live;
                pg_uuid_t parent;
                uint8 depth;
                uint64 ver;
                int64 created;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                rd_uuid(&r, &d);
                rd_uuid(&r, &x);
                rd_uuid(&r, &y);
                has_parent = rd_u8(&r);
                rd_uuid(&r, &parent);
                depth = rd_u8(&r);
                s1 = rd_str(&r, &n1);
                live = rd_u8(&r);
                ver = rd_u64(&r);
                created = rd_i64(&r);
                f = c->f[6];
                fprintf(f, "%s\t%s\t%s\t%s\t%s\t", utxt(&a), utxt(&b), utxt(&d), utxt(&x), utxt(&y));
                if (has_parent)
                    fprintf(f, "%s", utxt(&parent));
                else
                    fputs("\\N", f);
                fprintf(f, "\t%u\t", depth);
                cp_text(f, s1, n1);
                fprintf(f, "\t%s\t%llu\t", live ? "LIVE" : "DELETED", (unsigned long long) ver);
                cp_ts(f, created);
                fputc('\n', f);
            }
            break;
        case EF_REQUEST:
            {
                bool has_hash;
                const uint8 *hash;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                s1 = rd_str(&r, &n1);
                has_hash = rd_u8(&r);
                hash = (const uint8 *) r.p;
                r.p += 32;
                s2 = rd_str(&r, &n2);
                s3 = rd_str(&r, &n3);
                f = c->f[7];
                fprintf(f, "%s\t%s\t", utxt(&a), utxt(&b));
                cp_text(f, s1, n1);
                fputc('\t', f);
                if (has_hash)
                {
                    fputs("\\\\x", f);
                    for (int i = 0; i < 32; i++)
                        fprintf(f, "%02x", hash[i]);
                }
                else
                    fputs("\\N", f);
                fputc('\t', f);
                cp_text(f, s2, n2);
                fputc('\t', f);
                cp_text(f, s3, n3);
                fputc('\t', f);
                cp_ts(f, rd_i64(&r));
                fputc('\n', f);
            }
            break;
        case EF_BLOCK:
            {
                bool x1, x2;

                rd_uuid(&r, &a);
                rd_uuid(&r, &b);
                x1 = rd_u8(&r);
                x2 = rd_u8(&r);
                fprintf(c->f[8], "%s\t%s\t%c\t%c\t%llu\n", utxt(&a), utxt(&b), x1 ? 't' : 'f', x2 ? 't' : 'f',
                        (unsigned long long) rd_u64(&r));
            }
            break;
        case EF_TOMBSTONE:
            rd_uuid(&r, &a);
            rd_uuid(&r, &b);
            fprintf(c->f[9], "%s\t%s\n", utxt(&a), utxt(&b));
            break;
        default:
            break;
    }
}

static const char *const copy_files[12] = {"users", "handles", "follows", "posts", "likes", "like_marks", "comments",
                                           "request_results", "s_blocks", "s_tombstones", "s_profiles", "post_counts"};

typedef struct FrameOut {
    FILE *f;
    CopyOut *copy;
    Buf b;
    int n;
    uint64 effects;
} FrameOut;

static void
fo_flush(FrameOut *o)
{
    uint32 len;

    if (o->n == 0)
        return;
    batch_end(&o->b, (uint32) o->n);
    len = o->b.len;
    fwrite(&len, 4, 1, o->f);
    fwrite(o->b.data, 1, o->b.len, o->f);
    o->b.len = 0;
    batch_begin(&o->b);
    o->n = 0;
}

static void
fo_put(FrameOut *o, Eb e)
{
    if (o->copy && e.kind != EF_FOREIGN_POST && !(e.kind == EF_COUNT && e.shard < 0))
        emit_copy(o->copy, &e);
    buf_put(&o->b, e.p, e.n);
    free(e.p);
    o->effects++;
    if (++o->n == 20)
        fo_flush(o);
}

static double
gauss(void)
{
    double u1 = (rnd() % 1000000 + 1) / 1000001.0, u2 = (rnd() % 1000000 + 1) / 1000001.0;

    return sqrt(-2.0 * log(u1)) * cos(6.283185307179586 * u2);
}

static int
cmp_uuid_arr(const void *a, const void *b)
{
    return cell_uuid_cmp((const pg_uuid_t *) a, (const pg_uuid_t *) b);
}

typedef struct GPost {
    pg_uuid_t author, id;
    int64 ts;
    uint32 body_len;
    bool media;
} GPost;

static int
cmp_gpost(const void *a, const void *b)
{
    const GPost *x = a, *y = b;
    int c = cell_uuid_cmp(&x->author, &y->author);

    return c != 0 ? c : cell_uuid_cmp(&x->id, &y->id);
}

/* tiny open-addressing set of 64-bit keys: the table rows need distinct primary keys */
static bool
set_add(uint64 *tab, uint64 mask, uint64 key)
{
    uint64 i = (key * 0x9E3779B97F4A7C15ULL >> 20) & mask;

    key++;
    while (tab[i] != 0)
    {
        if (tab[i] == key)
            return false;
        i = (i + 1) & mask;
    }
    tab[i] = key;
    return true;
}

static int gen_k = 2;

static int
gen_scaled(const char *path, long requests, const char *copydir)
{
    /* the share of one group: C1_SHARE=4x12 is the group of a 12-cell cluster holding 4x data (50,000 users of its own,
     * 250,000 own posts, 2.5 M follows, 500,000 likes and marks, S profiles of 200,000 users, enough foreign posts to
     * fill a 64 MiB P); 2x6 is the group of a 6-cell cluster holding 2x data (the same per-group share, S of 100,000
     * users). Without C1_SHARE: half of 1x on 2 groups (the original footprint test). */
    int NU = 50000, NOWN = 25000, NPOST = 125000, NFOREIGN = 125000, NLIKES = 250000, NMARKS = 250000,
        NCOMM = 12500, NBLOCKS = 5000, NTOMB = 12000;
    const char *share = getenv("C1_SHARE");
    FrameOut o;
    pg_uuid_t *users;
    pg_uuid_t *own;
    GPost *posts;
    char *filler = malloc(4096);
    int *own_ui;
    int no = 0;
    char h[32], dn[64];
    long total_follows = 0;

    if (share && strcmp(share, "4x12") == 0)
    {
        NU = 200000; NOWN = 50000; NPOST = 250000; NFOREIGN = 190000; NLIKES = 500000; NMARKS = 500000;
        NCOMM = 25000; NBLOCKS = 10000; NTOMB = 24000;
    }
    else if (share && strcmp(share, "2x6") == 0)
    {
        NU = 100000; NOWN = 50000; NPOST = 250000; NFOREIGN = 125000; NLIKES = 500000; NMARKS = 500000;
        NCOMM = 25000; NBLOCKS = 10000; NTOMB = 24000;
    }
    users = malloc(sizeof(pg_uuid_t) * NU);
    own = malloc(sizeof(pg_uuid_t) * NOWN);
    own_ui = malloc(sizeof(int) * NOWN);
    posts = malloc(sizeof(GPost) * (NPOST + NFOREIGN));

    cell_k = gen_k;
    cell_group = 1;
    seed_rng(4242);
    memset(filler, 'x', 4096);
    o.f = fopen(path, "wb");
    o.copy = NULL;
    if (copydir)
    {
        static CopyOut co;
        char cp[512];

        for (int i = 0; i < 12; i++)
        {
            snprintf(cp, sizeof(cp), "%s/%s.tsv", copydir, copy_files[i]);
            co.f[i] = fopen(cp, "w");
        }
        o.copy = &co;
    }
    buf_init(&o.b, 64 * 1024);
    batch_begin(&o.b);
    o.n = 0;
    o.effects = 0;
    for (int i = 0; i < NU; i++)
    {
        int want = i < NU / 2 ? 0 : 1;      /* the first half of the (sorted) ids is not important: shard decides */

        (void) want;
        for (;;)
        {
            for (int k = 0; k < 16; k++)
                users[i].data[k] = (uint8) rnd();
            break;
        }
    }
    qsort(users, NU, sizeof(pg_uuid_t), cmp_uuid_arr);
    /* the shard of each user decides ownership; force exactly NOWN own users by re-rolling ids until the counts fit */
    {
        int own_count = 0;

        for (int i = 0; i < NU; i++)
        {
            bool is_own = shard_of_uuid(&users[i]) == 0;

            own_count += is_own;
        }
        (void) own_count;
    }
    for (int i = 0; i < NU; i++)
    {
        snprintf(h, sizeof(h), "usr%d", i);
        snprintf(dn, sizeof(dn), "User number %d", i);
        fo_put(&o, ef_profile(&users[i], h, dn, true, 1));
    }
    for (int i = 0; i < NU; i++)
        if (shard_of_uuid(&users[i]) == 0 && no < NOWN)
        {
            own_ui[no] = i;
            own[no++] = users[i];
        }
    for (int i = 0; i < no; i++)
    {
        int ui = own_ui[i];

        snprintf(h, sizeof(h), "usr%d", ui);
        snprintf(dn, sizeof(dn), "User number %d", ui);
        fo_put(&o, ef_user(&own[i], h, dn, true, 1, NOW - 30 * DAY, false, 0, 0));
        fo_put(&o, ef_handle(h, &own[i], NOW - 30 * DAY, 0));
    }
    /* follows: capped log-normal, median 32, mean 50 */
    for (int i = 0; i < no; i++)
    {
        int n = (int) fmin(5000.0, exp(log(32.0) + 0.945 * gauss()));
        int picks[5000];

        if (n < 1)
            n = 1;
        for (int k = 0; k < n; k++)
            picks[k] = (int) rndn(NU);
        for (int k = 1; k < n; k++)
            for (int j = k; j > 0 && picks[j] < picks[j - 1]; j--)
            {
                int tmp = picks[j];

                picks[j] = picks[j - 1];
                picks[j - 1] = tmp;
            }
        for (int k = 0; k < n; k++)
        {
            if ((k > 0 && picks[k] == picks[k - 1]) || cell_uuid_cmp(&users[picks[k]], &own[i]) == 0)
                continue;
            fo_put(&o, ef_follow(&own[i], &users[picks[k]], true, 1, NOW - 3 * DAY, 0));
            total_follows++;
        }
    }
    /* posts: bodies log-normal (median 120 bytes), 30% with a media key; 125k local, 125k foreign (for P) */
    for (int i = 0; i < NPOST + NFOREIGN; i++)
    {
        int64 ts = NOW - (int64) rndn(7 * 24 * 3600) * 1000 - (int64) rndn(1000);

        posts[i].ts = ts;
        posts[i].id = mkid(ts, rnd());
        posts[i].author = i < NPOST ? own[rndn((uint32) no)] : users[rndn(NU)];
        while (i >= NPOST && shard_of_uuid(&posts[i].author) == 0)
            posts[i].author = users[rndn(NU)];
        posts[i].body_len = (uint32) fmin(2000.0, fmax(5.0, exp(log(120.0) + 0.8 * gauss())));
        posts[i].media = rndn(100) < 30;
    }
    qsort(posts, NPOST, sizeof(GPost), cmp_gpost);
    for (int i = 0; i < NPOST; i++)
    {
        char body[2049], media[40];

        memcpy(body, filler, posts[i].body_len);
        body[posts[i].body_len] = 0;
        snprintf(media, sizeof(media), "media/%016llx.jpg", (unsigned long long) rnd());
        fo_put(&o, ef_post_k(EF_POST, &posts[i].author, &posts[i].id, posts[i].ts, body, posts[i].media, posts[i].media ? media : "",
                             true, 1, false, 0, 0));
    }
    {
        uint64 *seen = calloc((size_t) 1 << 21, sizeof(uint64));

        for (int i = 0; i < NLIKES; i++)
        {
            uint32 pi = rndn(NPOST + NFOREIGN), ui = rndn((uint32) no);
            const GPost *p = &posts[pi];
            const pg_uuid_t *u = &own[ui];

            if (!set_add(seen, ((uint64) 1 << 21) - 1, (uint64) ui * 1000000 + pi))
                continue;
            fo_put(&o, ef_like(u, &p->author, &p->id, true, 1, NOW - DAY, 0));
        }
        memset(seen, 0, sizeof(uint64) * ((size_t) 1 << 21));
        {
            uint32 *pcnt = calloc(NPOST, sizeof(uint32));

            for (int i = 0; i < NMARKS; i++)
            {
                uint32 pi = rndn(NPOST), ui = rndn(NU);
                const GPost *p = &posts[pi];

                if (!set_add(seen, ((uint64) 1 << 21) - 1, (uint64) pi * 1000000 + ui))
                    continue;
                fo_put(&o, ef_mark(&p->author, &p->id, &users[ui], true, 1, 0));
                pcnt[pi]++;
            }
            /* post_counts: one row per own post that has an active like (count, version 1) */
            for (int i = 0; i < NPOST; i++)
                if (pcnt[i] > 0)
                    fo_put(&o, ef_count_sh(&posts[i].author, &posts[i].id, pcnt[i], 1, 0));
            free(pcnt);
        }
        free(seen);
    }
    for (int i = 0; i < NCOMM; i++)
    {
        const GPost *p = &posts[rndn(NPOST)];
        pg_uuid_t id = mkid(NOW - (int64) rndn(86400) * 1000, rnd());
        char body[80];

        snprintf(body, sizeof(body), "comment %d %.30s", i, filler);
        fo_put(&o, ef_comment(&id, &id, &p->author, &p->id, &users[rndn(NU)], false, NULL, 0, body, true, 1, NOW - DAY, 0));
    }
    for (long i = 0; i < requests; i++)
    {
        pg_uuid_t key = mkid(NOW - (int64) rndn(30 * 86400) * 1000, rnd());
        const char *act = (i % 3 == 0) ? "follow" : (i % 3 == 1) ? "like" : "create_post";

        fo_put(&o, ef_request(&own[rndn((uint32) no)], &key, act, false, 0, "ok", i % 3 == 2 ? "{\"post_id\": \"00000000-0690-7000-8000-000000000000\", \"created_at\": \"1973-03-26T05:34:00.123Z\"}" : "{}",
                            NOW - DAY, 0));
    }
    for (int i = 0; i < NBLOCKS; i++)
    {
        uint32 ia = rndn(NU), ib = rndn(NU);
        pg_uuid_t a = users[ia], b = users[ib];
        static uint64 *bseen = NULL;

        if (bseen == NULL)
            bseen = calloc((size_t) 1 << 16, sizeof(uint64));
        if (cell_uuid_cmp(&a, &b) == 0 || !set_add(bseen, 0xffff, (uint64) Min(ia, ib) * 1000000 + Max(ia, ib)))
            continue;
        if (cell_uuid_cmp(&a, &b) > 0)
        {
            pg_uuid_t t = a;

            a = b;
            b = t;
        }
        fo_put(&o, ef_block(&a, &b, rndn(2), rndn(2), 1, -1));
    }
    {
        uint64 *tseen = calloc((size_t) 1 << 16, sizeof(uint64));

        for (int i = 0; i < NTOMB; i++)
        {
            uint32 pi = rndn(NPOST + NFOREIGN);
            const GPost *p = &posts[pi];

            if (!set_add(tseen, 0xffff, pi))
                continue;
            fo_put(&o, ef_tomb(&p->author, &p->id));
        }
        free(tseen);
    }
    /* P: the other group's posts and some counts */
    for (int i = NPOST; i < NPOST + NFOREIGN; i++)
    {
        char body[2049], media[40];

        memcpy(body, filler, posts[i].body_len);
        body[posts[i].body_len] = 0;
        snprintf(media, sizeof(media), "media/%016llx.jpg", (unsigned long long) rnd());
        fo_put(&o, ef_post_k(EF_FOREIGN_POST, &posts[i].author, &posts[i].id, posts[i].ts, body, posts[i].media,
                             posts[i].media ? media : "", true, 1, false, 0, -2));
        if (rndn(100) < 40)
            fo_put(&o, ef_count(&posts[i].author, &posts[i].id, 1 + rndn(5), 1));
    }
    fo_flush(&o);
    fclose(o.f);
    if (o.copy)
        for (int i = 0; i < 12; i++)
            fclose(o.copy->f[i]);
    printf("generated %s: %llu effects, %d own users, %ld follows\n", path, (unsigned long long) o.effects, no, total_follows);
    return 0;
}


/* --load-scaled FILE K: loads a scaled world (effect frames) into a State and exercises hash, P drop and eviction. */
static int
load_scaled(const char *path, int k)
{
    State *s;
    FILE *f = fopen(path, "rb");
    uint32 len;
    char h0[65], h1[65], h2[65];

    cell_k = k;
    cell_group = 1;
    s = state_new();
    if (!f)
    {
        fprintf(stderr, "cannot open %s\n", path);
        return 2;
    }
    while (fread(&len, 4, 1, f) == 1)
    {
        char *b = malloc(len);

        if (fread(b, 1, len, f) != len)
            break;
        state_apply_batch(s, b, len);
        free(b);
    }
    fclose(f);
    st_check_invariants(s);
    state_hash(s, h0);
    state_hash(s, h1);
    printf("loaded: %llu posts, %llu p_posts, hash %s (stable: %d)\n", (unsigned long long) s->c_posts,
           (unsigned long long) s->p_count, h0, strcmp(h0, h1) == 0);
    {
        Buf b;

        buf_init(&b, 64);
        state_counts_json(s, &b);
        state_sample_json(s, 20, 20, &b);
        state_like_counts(s, &b);
        pfree(b.data);
    }
    st_drop_p(s);
    st_check_invariants(s);
    state_hash(s, h2);
    printf("after dropping P: hash %s (same as before: %d)\n", h2, strcmp(h0, h2) == 0);
    state_free(s);
    return strcmp(h0, h2) == 0 ? 0 : 1;
}

int
main(int argc, char **argv)
{
    if (argc >= 4 && strcmp(argv[1], "--load-scaled") == 0)
        return load_scaled(argv[2], atoi(argv[3]));
    if (argc >= 3 && strcmp(argv[1], "--gen-scaled") == 0)
        {
        if (argc >= 6)
            gen_k = atoi(argv[5]);
        return gen_scaled(argv[2], argc >= 4 ? atol(argv[3]) : 500000, argc >= 5 ? argv[4] : NULL);
    }
    if (argc >= 3 && strcmp(argv[1], "--dump") == 0)
        return dump_world(argv[2], argc >= 4 ? strtoull(argv[3], NULL, 10) : 7);
    cell_k = 1;
    cell_group = 1;
    test_util();
    printf("util: %d checks, %d failures so far\n", checks, fails);
    test_apply_order();
    printf("apply: %d checks, %d failures so far\n", checks, fails);
    test_visibility();
    printf("visibility: %d checks, %d failures so far\n", checks, fails);
    test_feed_edges();
    printf("feed edges: %d checks, %d failures so far\n", checks, fails);
    test_cursors();
    printf("cursors: %d checks, %d failures so far\n", checks, fails);
    test_reads();
    printf("reads: %d checks, %d failures so far\n", checks, fails);
    test_p();
    printf("P: %d checks, %d failures so far\n", checks, fails);
    test_tombstone_p();
    test_viewer_liked_marks();
    test_fuzz();
    test_scatter_full_pages();
    test_scatter();
    printf("scatter: %d checks, %d failures so far\n", checks, fails);
    printf("%s: %d checks, %d failures\n", fails ? "FAILED" : "OK", checks, fails);
    return fails ? 1 : 0;
}
