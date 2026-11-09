/*
 * reads.c — every read action over the State, JSON rendering, cursors, credentials (Coder 1).
 *
 * Ported from iteration 1 (src/read.rs, src/cursor.rs, src/cred.rs) with the substitutions of
 * IMPLEMENTATION-SPEC-2.md section 9: visibility and profiles come from S, foreign followees' posts from P.
 * Each read renders the complete body {"outcome":"ok","result":{...}} (or {"outcome":"<code>"}) into `out`
 * and returns the outcome code.
 */
#include "state.h"

#include <string.h>
#include <stdlib.h>

#define DAY_MS INT64CONST(86400000)
#define FEED_PAGE 50
#define AUTHOR_PAGE 50
#define COMMENTS_PAGE 50
#define REPLIES_PAGE 100
#define FOLLOWING_PAGE 100
#define CURSOR_TTL_S 300
#define FEED_GUARD 100000
#define MAC_LEN 16

int64 cell_test_now_ms = 0;

static int64
rnow(void)
{
    return cell_test_now_ms != 0 ? cell_test_now_ms : now_ms();
}

/* ------------------------------------------------------------------------------------------------ */
/* Keys, credentials                                                                                 */
/* ------------------------------------------------------------------------------------------------ */

static uint8 key_buf[256];
static size_t key_len = 0;
static bool key_ready = false;

void
cell_keys_reset(void)
{
    key_ready = false;
}

static int
hex_val(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    return -1;
}

/* The key is the raw bytes of the hex-decoded cluster secret (the string's own bytes if it is not hex). */
static void
load_key(void)
{
    const char *sec = cell_secret ? cell_secret : "";
    size_t n = strlen(sec);
    bool ok = n > 0 && n % 2 == 0 && n / 2 <= sizeof(key_buf);

    if (ok)
    {
        for (size_t i = 0; i < n / 2; i++)
        {
            int hi = hex_val(sec[2 * i]), lo = hex_val(sec[2 * i + 1]);

            if (hi < 0 || lo < 0)
            {
                ok = false;
                break;
            }
            key_buf[i] = (uint8) ((hi << 4) | lo);
        }
    }
    if (ok)
        key_len = n / 2;
    else
    {
        key_len = Min(n, sizeof(key_buf));
        memcpy(key_buf, sec, key_len);
    }
    key_ready = true;
}

static bool
ct_equal(const void *a, const void *b, size_t n)
{
    const uint8 *x = a, *y = b;
    uint8 d = 0;

    for (size_t i = 0; i < n; i++)
        d |= x[i] ^ y[i];
    return d == 0;
}

void
cred_make(const pg_uuid_t *user, char out16[16])
{
    if (!key_ready)
        load_key();
    hmac16((const char *) key_buf, key_len, user->data, UUID_LEN, out16);
}

bool
cred_check(const pg_uuid_t *user, const char *cred16)
{
    char want[16];

    if (cred16 == NULL)
        return false;
    cred_make(user, want);
    return ct_equal(want, cred16, 16);
}

void
outcome_body(uint8 outcome, Buf *out)
{
    buf_puts(out, "{\"outcome\":\"");
    buf_puts(out, cell_outcome_names[outcome < 8 ? outcome : OC_UNAVAILABLE]);
    buf_puts(out, "\"}");
}

/* ------------------------------------------------------------------------------------------------ */
/* Cursors (same bytes and scheme as iteration 1's src/cursor.rs)                                    */
/* ------------------------------------------------------------------------------------------------ */

static void
put_be64(uint8 *p, int64 v)
{
    for (int i = 0; i < 8; i++)
        p[i] = (uint8) ((uint64) v >> (56 - 8 * i));
}

static int64
get_be64(const uint8 *p)
{
    uint64 v = 0;

    for (int i = 0; i < 8; i++)
        v = (v << 8) | p[i];
    return (int64) v;
}

size_t
cursor_sign(const Cursor *c, char *out, size_t cap)
{
    uint8 p[1 + 16 + 8 + 8 + 16 + 16 + MAC_LEN];
    size_t n = 0;
    char mac[16];

    if (!key_ready)
        load_key();
    p[n++] = c->kind;
    memcpy(p + n, c->viewer.data, 16);
    n += 16;
    put_be64(p + n, c->expires_s);
    n += 8;
    switch (c->kind)
    {
        case CK_FEED:
            put_be64(p + n, c->window_start_ms);
            n += 8;
            memcpy(p + n, c->b.data, 16);
            n += 16;
            break;
        case CK_AUTHOR:
        case CK_COMMENTS:
        case CK_REPLIES:
            memcpy(p + n, c->a.data, 16);
            n += 16;
            memcpy(p + n, c->b.data, 16);
            n += 16;
            break;
        default:                /* CK_FOLLOWING */
            memcpy(p + n, c->b.data, 16);
            n += 16;
            break;
    }
    hmac16((const char *) key_buf, key_len, p, n, mac);
    memcpy(p + n, mac, MAC_LEN);
    n += MAC_LEN;
    if (cap < (n * 4) / 3 + 4)
        return 0;
    return b64url_encode(p, n, out);
}

int
cursor_verify(const char *tok, uint32 n, int64 now_s, Cursor *out)
{
    uint8 raw[256];
    size_t rn;
    const uint8 *p, *rest;
    size_t plen, rlen;
    char mac[16];

    if (!key_ready)
        load_key();
    if (n == 0 || n > 340)
        return CS_INVALID;
    rn = b64url_decode(tok, n, raw);
    if (rn == (size_t) -1 || rn < 1 + 16 + 8 + MAC_LEN)
        return CS_INVALID;
    plen = rn - MAC_LEN;
    hmac16((const char *) key_buf, key_len, raw, plen, mac);
    if (!ct_equal(mac, raw + plen, MAC_LEN))
        return CS_INVALID;
    p = raw;
    memset(out, 0, sizeof(*out));
    out->kind = p[0];
    memcpy(out->viewer.data, p + 1, 16);
    out->expires_s = get_be64(p + 17);
    rest = p + 25;
    rlen = plen - 25;
    switch (p[0])
    {
        case CK_FEED:
            if (rlen != 24)
                return CS_INVALID;
            out->window_start_ms = get_be64(rest);
            memcpy(out->b.data, rest + 8, 16);
            break;
        case CK_AUTHOR:
        case CK_COMMENTS:
        case CK_REPLIES:
            if (rlen != 32)
                return CS_INVALID;
            memcpy(out->a.data, rest, 16);
            memcpy(out->b.data, rest + 16, 16);
            break;
        case CK_FOLLOWING:
            if (rlen != 16)
                return CS_INVALID;
            memcpy(out->b.data, rest, 16);
            break;
        default:
            return CS_INVALID;
    }
    if (out->expires_s <= now_s)
        return CS_RESTART;
    return CS_OK;
}

/* The cursor argument of a read: OC_OK with *have = false when absent. */
static int
cursor_arg(const pg_uuid_t *viewer, const char *cur, uint32 n, Cursor *c, bool *have)
{
    int st;

    *have = n > 0;
    if (n == 0)
        return OC_OK;
    st = cursor_verify(cur, n, floor_div(rnow(), 1000), c);
    if (st == CS_INVALID)
        return OC_INVALID;
    if (st == CS_RESTART)
        return OC_RESTART_PAGING;
    if (cell_uuid_cmp(&c->viewer, viewer) != 0)
        return OC_RESTART_PAGING;
    return OC_OK;
}

static void
put_cursor_value(Buf *o, const Cursor *c)
{
    char tok[256];
    size_t n = cursor_sign(c, tok, sizeof(tok));

    buf_puts(o, "\"next_cursor\":");
    if (n == 0)
    {
        buf_puts(o, "null");
        return;
    }
    buf_puts(o, "\"");
    buf_put(o, tok, (uint32) n);
    buf_puts(o, "\"");
}

static void
make_cursor(Cursor *c, uint8 kind, const pg_uuid_t *viewer)
{
    memset(c, 0, sizeof(*c));
    c->kind = kind;
    c->viewer = *viewer;
    c->expires_s = floor_div(rnow(), 1000) + CURSOR_TTL_S;
}

/* ------------------------------------------------------------------------------------------------ */
/* Rendering                                                                                         */
/* ------------------------------------------------------------------------------------------------ */

static void
put_u32(Buf *o, uint32 v)
{
    char t[12];
    int n = 0;

    if (v == 0)
        t[n++] = '0';
    while (v > 0)
    {
        t[n++] = (char) ('0' + v % 10);
        v /= 10;
    }
    buf_ensure(o, (uint32) n);
    while (n > 0)
        o->data[o->len++] = t[--n];
}

static bool
viewer_liked(const Prof *viewer, const pg_uuid_t *post)
{
    uint32 lo = 0, hi = viewer->n_likes;

    while (lo < hi)
    {
        uint32 mid = lo + (hi - lo) / 2;

        if (cell_uuid_cmp(&viewer->likes[mid].post, post) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < viewer->n_likes && cell_uuid_cmp(&viewer->likes[lo].post, post) == 0 && viewer->likes[lo].active;
}

static void
write_view(Buf *o, const Prof *viewer, const Prof *author, const pg_uuid_t *post, int64 ts, uint32 like_count,
           const char *body, uint32 bn, bool has_media, const char *media, uint32 mn, bool liked_mark)
{
    char t[25];

    buf_puts(o, "{\"post_id\":");
    uuid_to_json(o, post);
    buf_puts(o, ",\"author_id\":");
    uuid_to_json(o, &author->id);
    buf_puts(o, ",\"author_handle\":");
    json_escape(o, author->handle ? author->handle : "", author->handle_len);
    buf_puts(o, ",\"author_display_name\":");
    json_escape(o, author->dname ? author->dname : "", author->dname_len);
    buf_puts(o, ",\"text\":");
    json_escape(o, body, bn);
    buf_puts(o, ",\"media\":");
    if (has_media)
        json_escape(o, media, mn);
    else
        buf_puts(o, "null");
    rfc3339_ms(ts, t);
    buf_puts(o, ",\"created_at\":\"");
    buf_put(o, t, 24);
    buf_puts(o, "\",\"like_count\":");
    put_u32(o, like_count);
    buf_puts(o, (liked_mark || viewer_liked(viewer, post)) ? ",\"viewer_liked\":true}" : ",\"viewer_liked\":false}");
}

/* `use_marks`: the viewer's like of a local post may live in another group (reads are served by the author's
 * group), where only the post's like_marks know it; either source being active counts. Feed pages (the viewer is
 * local) use the viewer's own likes only. */
static void
write_post_view(Buf *o, State *s, const Prof *viewer, const Post *p, bool use_marks)
{
    bool marked = use_marks && !(p->flags & PF_FOREIGN) && st_mark_active(s, &p->id, &viewer->id);

    write_view(o, viewer, s->profs[p->author], &p->id, p->ts, p->like_count, POST_BODY(p), p->body_len,
               (p->flags & PF_HAS_MEDIA) != 0, POST_MEDIA(p), p->media_len, marked);
}

/* A comment is shown as a placeholder: deleted, author inactive/unknown, or blocked either way. */
static bool
is_placeholder(State *s, const Prof *viewer, const Comment *c)
{
    const Prof *a = s->profs[c->author];

    return !c->live || !a->known || !a->active || st_blocked(viewer, a->uid);
}

static void
write_comment_view(Buf *o, State *s, const Prof *viewer, const Comment *c)
{
    bool ph = is_placeholder(s, viewer, c);

    buf_puts(o, "{\"comment_id\":");
    uuid_to_json(o, &c->id);
    buf_puts(o, ",\"parent_id\":");
    if (c->has_parent)
        uuid_to_json(o, &s->comments[c->parent]->id);
    else
        buf_puts(o, "null");
    buf_puts(o, ",\"top_comment_id\":");
    uuid_to_json(o, &c->root);
    buf_puts(o, ph ? ",\"placeholder\":true" : ",\"placeholder\":false");
    if (!ph)
    {
        buf_puts(o, ",\"author_id\":");
        uuid_to_json(o, &s->profs[c->author]->id);
        buf_puts(o, ",\"text\":");
        json_escape(o, c->body, c->body_len);
    }
    buf_puts(o, "}");
}

/* ------------------------------------------------------------------------------------------------ */
/* Common checks                                                                                     */
/* ------------------------------------------------------------------------------------------------ */

static int
auth_viewer(State *s, const pg_uuid_t *viewer, const char *cred, Prof **v)
{
    Prof *p;

    if (!cred_check(viewer, cred))
        return OC_NOT_FOUND;
    p = st_prof(s, viewer);
    if (p == NULL || !p->known || !p->active)
        return OC_NOT_FOUND;
    *v = p;
    return OC_OK;
}

/* Post-level visibility for a viewer (viewer already known to be active). */
static bool
post_visible(State *s, const Prof *viewer, const Post *p)
{
    const Prof *a = s->profs[p->author];

    if (!POST_LIVE(p) || !a->known || !a->active)
        return false;
    if (st_tombstoned(s, &p->id))
        return false;
    return a == viewer || !st_blocked(viewer, a->uid);
}

/* A post of the page listing: live, and for P posts not tombstoned. */
static bool
post_listable(State *s, const Post *p)
{
    if (!POST_LIVE(p))
        return false;
    if ((p->flags & PF_FOREIGN) && st_tombstoned(s, &p->id))
        return false;
    return true;
}

static Post *
find_post(State *s, const pg_uuid_t *id)
{
    Post *p = st_local_post(s, id);

    return p ? p : st_foreign_post(s, id);
}

/* The post referenced by (author, post) if the viewer may see it. */
static Post *
visible_post_ref(State *s, const Prof *viewer, const pg_uuid_t *author, const pg_uuid_t *post)
{
    Post *p = find_post(s, post);

    if (p == NULL || cell_uuid_cmp(&s->profs[p->author]->id, author) != 0 || !post_visible(s, viewer, p))
        return NULL;
    return p;
}

static const Prof *
visible_user(State *s, const Prof *viewer, const Prof *u)
{
    if (u == NULL || !u->known || !u->active)
        return NULL;
    if (u != viewer && st_blocked(viewer, u->uid))
        return NULL;
    return u;
}

/* Wrapper: run `body` writing into out; on a non-ok outcome the output is replaced by the outcome body. */
#define FINISH(oc, out, start) \
    do { \
        if ((oc) != OC_OK) { (out)->len = (start); outcome_body((uint8) (oc), (out)); } \
        return (oc); \
    } while (0)

/* ------------------------------------------------------------------------------------------------ */
/* read_post, read_author_posts                                                                      */
/* ------------------------------------------------------------------------------------------------ */

int
read_post(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author, const pg_uuid_t *post,
          Buf *out)
{
    uint32 start = out->len;
    Prof *v;
    Post *p;
    int oc = auth_viewer(s, viewer, cred, &v);

    if (oc == OC_OK)
    {
        p = visible_post_ref(s, v, author, post);
        if (p == NULL)
            oc = OC_NOT_FOUND;
        else
        {
            buf_puts(out, "{\"outcome\":\"ok\",\"result\":{\"post\":");
            write_post_view(out, s, v, p, true);
            buf_puts(out, "}}");
        }
    }
    FINISH(oc, out, start);
}

int
read_author_posts(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author_id,
                  const char *cursor, uint32 cursor_len, Buf *out)
{
    uint32 start = out->len;
    Prof *v;
    Cursor c;
    bool have;
    const Prof *a;
    pg_uuid_t below;
    bool has_below = false;
    int oc = auth_viewer(s, viewer, cred, &v);

    if (oc != OC_OK)
        FINISH(oc, out, start);
    oc = cursor_arg(viewer, cursor, cursor_len, &c, &have);
    if (oc != OC_OK)
        FINISH(oc, out, start);
    if (have)
    {
        if (c.kind != CK_AUTHOR || cell_uuid_cmp(&c.a, author_id) != 0)
            FINISH(OC_RESTART_PAGING, out, start);
        below = c.b;
        has_below = true;
    }
    a = visible_user(s, v, st_prof(s, author_id));
    if (a == NULL)
        FINISH(OC_NOT_FOUND, out, start);
    {
        Prof *ap = s->profs[a->uid];
        uint32 j = has_below ? st_post_lower_bound(ap, &below) : ap->n_posts;
        uint32 n = 0;
        const Post *last = NULL;
        bool more = false;

        buf_puts(out, "{\"outcome\":\"ok\",\"result\":{\"posts\":[");
        while (j > 0 && n < AUTHOR_PAGE)
        {
            const Post *p = ap->posts[--j];

            if (!post_listable(s, p))
                continue;
            if (n > 0)
                buf_puts(out, ",");
            write_post_view(out, s, v, p, true);
            last = p;
            n++;
        }
        if (n == AUTHOR_PAGE)
        {
            for (uint32 k = j; k > 0 && !more; k--)
                more = post_listable(s, ap->posts[k - 1]);
        }
        buf_puts(out, "],");
        if (more && last != NULL)
        {
            Cursor nc;

            make_cursor(&nc, CK_AUTHOR, viewer);
            nc.a = *author_id;
            nc.b = last->id;
            put_cursor_value(out, &nc);
        }
        else
            buf_puts(out, "\"next_cursor\":null");
        buf_puts(out, "}}");
    }
    return OC_OK;
}

/* ------------------------------------------------------------------------------------------------ */
/* Comments and replies                                                                              */
/* ------------------------------------------------------------------------------------------------ */

int
read_comments(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author, const pg_uuid_t *post,
              const char *cursor, uint32 cursor_len, Buf *out)
{
    uint32 start = out->len;
    Prof *v;
    Cursor c;
    bool have;
    pg_uuid_t below;
    bool has_below = false;
    TopList *t;
    uint32 end, from;
    int oc = auth_viewer(s, viewer, cred, &v);

    if (oc != OC_OK)
        FINISH(oc, out, start);
    oc = cursor_arg(viewer, cursor, cursor_len, &c, &have);
    if (oc != OC_OK)
        FINISH(oc, out, start);
    if (have)
    {
        if (c.kind != CK_COMMENTS || cell_uuid_cmp(&c.a, post) != 0)
            FINISH(OC_RESTART_PAGING, out, start);
        below = c.b;
        has_below = true;
    }
    if (visible_post_ref(s, v, author, post) == NULL)
        FINISH(OC_NOT_FOUND, out, start);
    t = st_top_list(s, post);
    end = t ? t->n : 0;
    if (has_below && t)
    {
        uint32 lo = 0, hi = t->n;

        while (lo < hi)
        {
            uint32 mid = lo + (hi - lo) / 2;

            if (cell_uuid_cmp(&s->comments[t->v[mid]]->id, &below) < 0)
                lo = mid + 1;
            else
                hi = mid;
        }
        end = lo;
    }
    from = end > COMMENTS_PAGE ? end - COMMENTS_PAGE : 0;
    buf_puts(out, "{\"outcome\":\"ok\",\"result\":{\"comments\":[");
    for (uint32 i = end; i > from; i--)
    {
        if (i != end)
            buf_puts(out, ",");
        write_comment_view(out, s, v, s->comments[t->v[i - 1]]);
    }
    buf_puts(out, "],");
    if (from > 0)
    {
        Cursor nc;

        make_cursor(&nc, CK_COMMENTS, viewer);
        nc.a = *post;
        nc.b = s->comments[t->v[from]]->id;
        put_cursor_value(out, &nc);
    }
    else
        buf_puts(out, "\"next_cursor\":null");
    buf_puts(out, "}}");
    return OC_OK;
}

int
read_replies(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *author, const pg_uuid_t *post,
             const pg_uuid_t *comment, const pg_uuid_t *top, const char *cursor, uint32 cursor_len, Buf *out)
{
    uint32 start = out->len;
    Prof *v;
    Cursor c;
    bool have;
    pg_uuid_t last;
    bool has_last = false;
    Comment *sc;
    uint32 *order, *stack;
    uint32 n_order = 0, n_stack = 0, cap = 64, from = 0, to;
    int oc = auth_viewer(s, viewer, cred, &v);

    if (oc != OC_OK)
        FINISH(oc, out, start);
    oc = cursor_arg(viewer, cursor, cursor_len, &c, &have);
    if (oc != OC_OK)
        FINISH(oc, out, start);
    if (have)
    {
        if (c.kind != CK_REPLIES || cell_uuid_cmp(&c.a, comment) != 0)
            FINISH(OC_RESTART_PAGING, out, start);
        last = c.b;
        has_last = true;
    }
    if (visible_post_ref(s, v, author, post) == NULL)
        FINISH(OC_NOT_FOUND, out, start);
    sc = st_comment(s, comment);
    if (sc == NULL || cell_uuid_cmp(&sc->post, post) != 0 || cell_uuid_cmp(&sc->root, top) != 0)
        FINISH(OC_NOT_FOUND, out, start);

    /* depth first, children oldest first */
    order = palloc(sizeof(uint32) * cap);
    stack = palloc(sizeof(uint32) * cap);
    stack[n_stack++] = st_comment_index(s, comment);
    while (n_stack > 0)
    {
        uint32 x = stack[--n_stack];
        Comment *cx = s->comments[x];

        if (n_order == cap || n_stack + cx->n_kids + 1 >= cap)
        {
            cap = Max(cap * 2, n_order + n_stack + cx->n_kids + 8);
            order = repalloc(order, sizeof(uint32) * cap);
            stack = repalloc(stack, sizeof(uint32) * cap);
        }
        order[n_order++] = x;
        for (uint32 k = cx->n_kids; k > 0; k--)
            stack[n_stack++] = cx->kids[k - 1];
    }
    if (has_last)
    {
        uint32 i;

        for (i = 0; i < n_order; i++)
            if (cell_uuid_cmp(&s->comments[order[i]]->id, &last) == 0)
                break;
        if (i == n_order)
        {
            pfree(order);
            pfree(stack);
            FINISH(OC_RESTART_PAGING, out, start);
        }
        from = i + 1;
    }
    to = Min(from + REPLIES_PAGE, n_order);
    buf_puts(out, "{\"outcome\":\"ok\",\"result\":{\"comments\":[");
    for (uint32 i = from; i < to; i++)
    {
        if (i != from)
            buf_puts(out, ",");
        write_comment_view(out, s, v, s->comments[order[i]]);
    }
    buf_puts(out, "],");
    if (to < n_order && to > from)
    {
        Cursor nc;

        make_cursor(&nc, CK_REPLIES, viewer);
        nc.a = *comment;
        nc.b = s->comments[order[to - 1]]->id;
        put_cursor_value(out, &nc);
    }
    else
        buf_puts(out, "\"next_cursor\":null");
    buf_puts(out, "}}");
    pfree(order);
    pfree(stack);
    return OC_OK;
}

/* ------------------------------------------------------------------------------------------------ */
/* list_following, lookups, request_outcome                                                          */
/* ------------------------------------------------------------------------------------------------ */

static int
cmp_uuid_pp(const void *a, const void *b)
{
    return cell_uuid_cmp(*(const pg_uuid_t *const *) a, *(const pg_uuid_t *const *) b);
}

int
read_following(State *s, const pg_uuid_t *viewer, const char *cred, const char *cursor, uint32 cursor_len,
               Buf *out)
{
    uint32 start = out->len;
    Prof *v;
    Cursor c;
    bool have;
    const pg_uuid_t **ids;
    uint32 n = 0, from = 0, to;
    int oc = auth_viewer(s, viewer, cred, &v);

    if (oc != OC_OK)
        FINISH(oc, out, start);
    oc = cursor_arg(viewer, cursor, cursor_len, &c, &have);
    if (oc != OC_OK)
        FINISH(oc, out, start);
    if (have && c.kind != CK_FOLLOWING)
        FINISH(OC_RESTART_PAGING, out, start);

    /* Followees are listed in uuid order (replicas must agree on the order), whatever their state. */
    ids = palloc(sizeof(pg_uuid_t *) * (v->n_active + 1));
    for (uint32 i = 0; i < v->n_edges; i++)
        if (EDGE_ACT(&v->edges[i]))
            ids[n++] = &s->profs[EDGE_TO(&v->edges[i])]->id;
    qsort(ids, n, sizeof(pg_uuid_t *), cmp_uuid_pp);
    if (have)
    {
        uint32 lo = 0, hi = n;

        while (lo < hi)
        {
            uint32 mid = lo + (hi - lo) / 2;

            if (cell_uuid_cmp(ids[mid], &c.b) <= 0)
                lo = mid + 1;
            else
                hi = mid;
        }
        from = lo;
    }
    to = Min(from + FOLLOWING_PAGE, n);
    buf_puts(out, "{\"outcome\":\"ok\",\"result\":{\"users\":[");
    for (uint32 i = from; i < to; i++)
    {
        if (i != from)
            buf_puts(out, ",");
        uuid_to_json(out, ids[i]);
    }
    buf_puts(out, "],");
    if (to < n)
    {
        Cursor nc;

        make_cursor(&nc, CK_FOLLOWING, viewer);
        nc.b = *ids[to - 1];
        put_cursor_value(out, &nc);
    }
    else
        buf_puts(out, "\"next_cursor\":null");
    buf_puts(out, "}}");
    pfree(ids);
    return OC_OK;
}

static void
write_profile(Buf *o, const Prof *u)
{
    buf_puts(o, "{\"outcome\":\"ok\",\"result\":{\"user_id\":");
    uuid_to_json(o, &u->id);
    buf_puts(o, ",\"handle\":");
    json_escape(o, u->handle, u->handle_len);
    buf_puts(o, ",\"display_name\":");
    json_escape(o, u->dname, u->dname_len);
    buf_puts(o, "}}");
}

int
read_lookup_user(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *subject, Buf *out)
{
    uint32 start = out->len;
    Prof *v;
    const Prof *u;
    int oc = auth_viewer(s, viewer, cred, &v);

    if (oc == OC_OK)
    {
        u = visible_user(s, v, st_prof(s, subject));
        if (u == NULL)
            oc = OC_NOT_FOUND;
        else
            write_profile(out, u);
    }
    FINISH(oc, out, start);
}

int
read_lookup_handle(State *s, const pg_uuid_t *viewer, const char *cred, const char *handle, uint32 n, Buf *out)
{
    uint32 start = out->len;
    Prof *v;
    const Prof *u;
    int oc = auth_viewer(s, viewer, cred, &v);

    if (oc == OC_OK)
    {
        u = visible_user(s, v, st_prof_by_handle(s, handle, n));
        if (u == NULL)
            oc = OC_NOT_FOUND;
        else
            write_profile(out, u);
    }
    FINISH(oc, out, start);
}

/* request_outcome: credential only (a deleted account may still ask for its delete_account key). */
int
read_request_outcome(State *s, const pg_uuid_t *viewer, const char *cred, const pg_uuid_t *key, Buf *out)
{
    uint32 start = out->len;
    int oc = OC_OK;
    ReqView rv;

    if (!cred_check(viewer, cred))
        oc = OC_NOT_FOUND;
    else
    {
        if (!st_request(s, viewer, key, &rv))
            oc = OC_NOT_FOUND;
        else
        {
            buf_puts(out, "{\"outcome\":\"ok\",\"result\":{\"outcome\":");
            json_escape(out, rv.outcome, (uint32) strlen(rv.outcome));
            buf_puts(out, ",\"result\":");
            if (rv.result_len > 0)
                buf_put(out, rv.result, rv.result_len);
            else
                buf_puts(out, "{}");
            buf_puts(out, "}}");
        }
    }
    FINISH(oc, out, start);
}

/* ------------------------------------------------------------------------------------------------ */
/* The feed                                                                                          */
/* ------------------------------------------------------------------------------------------------ */

typedef struct HItem {
    pg_uuid_t id;
    const Prof *prof;
    uint32 pos;
} HItem;

typedef struct Heap {
    HItem *v;
    uint32 n, cap;
} Heap;

static void
heap_push(Heap *h, const HItem *it)
{
    uint32 i;

    if (h->n == h->cap)
    {
        h->cap = h->cap ? h->cap * 2 : 64;
        h->v = h->v ? repalloc(h->v, sizeof(HItem) * h->cap) : palloc(sizeof(HItem) * h->cap);
    }
    i = h->n++;
    while (i > 0)
    {
        uint32 par = (i - 1) / 2;

        if (cell_uuid_cmp(&h->v[par].id, &it->id) >= 0)
            break;
        h->v[i] = h->v[par];
        i = par;
    }
    h->v[i] = *it;
}

static HItem
heap_pop(Heap *h)
{
    HItem top = h->v[0];
    HItem last = h->v[--h->n];
    uint32 i = 0;

    if (h->n > 0)
    {
        for (;;)
        {
            uint32 c = 2 * i + 1;

            if (c >= h->n)
                break;
            if (c + 1 < h->n && cell_uuid_cmp(&h->v[c + 1].id, &h->v[c].id) > 0)
                c++;
            if (cell_uuid_cmp(&h->v[c].id, &last.id) <= 0)
                break;
            h->v[i] = h->v[c];
            i = c;
        }
        h->v[i] = last;
    }
    return top;
}

/* The newest listable in-window post of `a` strictly before position `end`. */
static bool
feed_cand(State *s, const Prof *a, uint32 end, int64 window, uint32 *guard, uint32 *pos)
{
    uint32 j = end;

    while (j > 0)
    {
        const Post *p;

        j--;
        (*guard)++;
        p = a->posts[j];
        if (uuid_v7_ms(&p->id) < window)
            return false;
        if (post_listable(s, p))
        {
            *pos = j;
            return true;
        }
    }
    return false;
}

/* The viewer and every followee that is known, active and not blocked either way. */
static const Prof **
feed_sources(State *s, const Prof *v, uint32 *n_out, uint32 *n_foreign)
{
    const Prof **src = palloc(sizeof(Prof *) * (v->n_edges + 1));
    uint32 n = 0, nf = 0;

    src[n++] = v;
    for (uint32 i = 0; i < v->n_edges; i++)
    {
        const Prof *t;

        if (!EDGE_ACT(&v->edges[i]))
            continue;
        t = s->profs[EDGE_TO(&v->edges[i])];
        if (!t->known || !t->active || st_blocked(v, t->uid))
            continue;
        if (t != v)
            src[n++] = t;
        if (st_is_foreign_author(&t->id))
            nf++;
    }
    *n_out = n;
    *n_foreign = nf;
    return src;
}

int
read_feed_local(State *s, const pg_uuid_t *viewer, const char *cred, const char *cursor, uint32 cursor_len,
                FeedLocal *fl, Buf *err_body)
{
    Prof *v;
    Cursor c;
    bool have;
    int oc;
    int64 window;
    pg_uuid_t below;
    bool has_below = false;
    const Prof **src;
    uint32 n_src, n_foreign, guard = 0, n = 0;
    Heap heap = {NULL, 0, 0};
    pg_uuid_t last;

    fl->n = 0;
    fl->need_scatter = false;
    fl->n_foreign = 0;
    fl->partial = false;
    fl->has_below = false;
    memset(&fl->bound, 0, sizeof(fl->bound));
    memset(&fl->below, 0, sizeof(fl->below));
    memset(&last, 0, sizeof(last));

    oc = auth_viewer(s, viewer, cred, &v);
    if (oc == OC_OK)
        oc = cursor_arg(viewer, cursor, cursor_len, &c, &have);
    if (oc == OC_OK && have && c.kind != CK_FEED)
        oc = OC_RESTART_PAGING;
    if (oc != OC_OK)
    {
        outcome_body((uint8) oc, err_body);
        return oc;
    }
    if (have)
    {
        window = c.window_start_ms;
        below = c.b;
        has_below = true;
    }
    else
    {
        window = rnow() - 7 * DAY_MS;
        memset(&below, 0, sizeof(below));
    }

    src = feed_sources(s, v, &n_src, &n_foreign);
    for (uint32 i = 0; i < n_src; i++)
    {
        const Prof *a = src[i];
        uint32 end = has_below ? st_post_lower_bound((Prof *) a, &below) : a->n_posts;
        uint32 pos;

        if (feed_cand(s, a, end, window, &guard, &pos))
        {
            HItem it;

            it.id = a->posts[pos]->id;
            it.prof = a;
            it.pos = pos;
            heap_push(&heap, &it);
        }
    }
    while (n < FEED_PAGE)
    {
        HItem it;
        const Post *p;
        uint32 pos;
        FeedCand *fc;

        if (guard > FEED_GUARD)
        {
            fl->partial = true;
            break;
        }
        if (heap.n == 0)
            break;
        it = heap_pop(&heap);
        p = it.prof->posts[it.pos];
        fc = &fl->cands[n++];
        fc->post = p->id;
        fc->author = it.prof->id;
        fc->ts = p->ts;
        fc->like_count = p->like_count;
        fc->body = POST_BODY(p);
        fc->body_len = p->body_len;
        fc->has_media = (p->flags & PF_HAS_MEDIA) != 0;
        fc->media = POST_MEDIA(p);
        fc->media_len = p->media_len;
        last = p->id;
        if (feed_cand(s, it.prof, it.pos, window, &guard, &pos))
        {
            HItem nx;

            nx.id = it.prof->posts[pos]->id;
            nx.prof = it.prof;
            nx.pos = pos;
            heap_push(&heap, &nx);
        }
    }
    fl->n = (int) n;
    fl->window_start = window;
    fl->has_below = has_below;
    fl->below = below;

    /* Scatter: P may be missing older posts of foreign authors when it has evicted (horizon set), the window
     * reaches below the horizon, and the page cannot be completed from ids at or above the horizon. */
    if (n_foreign > 0 && s->has_horizon && window <= uuid_v7_ms(&s->horizon) &&
        !(n == FEED_PAGE && cell_uuid_cmp(&last, &s->horizon) >= 0))
    {
        fl->need_scatter = true;
        fl->bound = (has_below && cell_uuid_cmp(&below, &s->horizon) < 0) ? below : s->horizon;
        for (uint32 i = 0; i < n_src && fl->n_foreign < 5000; i++)
            if (st_is_foreign_author(&src[i]->id))
                fl->foreign_authors[fl->n_foreign++] = src[i]->id;
    }
    if (heap.v)
        pfree(heap.v);
    pfree(src);
    return OC_OK;
}

typedef struct RItem {
    pg_uuid_t id;
    const Post *post;           /* local or P */
    const FeedCand *ex;         /* gathered */
} RItem;

static int
cmp_ritem_desc(const void *a, const void *b)
{
    return cell_uuid_cmp(&((const RItem *) b)->id, &((const RItem *) a)->id);
}

int
read_feed_render(State *s, const pg_uuid_t *viewer, FeedLocal *fl, const FeedCand *extra, int n_extra,
                 bool incomplete, Buf *out)
{
    Prof *v = st_prof(s, viewer);
    RItem *items;
    uint32 n_items = 0, n_out, extras_left = 0;
    bool more;
    uint32 n_src, n_foreign;
    pg_uuid_t lastid;

    if (v == NULL || !v->known || !v->active)
    {
        outcome_body(OC_NOT_FOUND, out);
        return OC_NOT_FOUND;
    }
    items = palloc(sizeof(RItem) * (fl->n + (fl->need_scatter && n_extra > 0 ? n_extra : 0) + 1));
    for (int i = 0; i < fl->n; i++)
    {
        const Post *p = find_post(s, &fl->cands[i].post);

        /* the state may have changed while a scatter was in flight: re-validate every local candidate */
        if (p == NULL || !post_visible(s, v, p))
            continue;
        items[n_items].id = p->id;
        items[n_items].post = p;
        items[n_items].ex = NULL;
        n_items++;
    }
    if (fl->need_scatter)
    {
        for (int i = 0; i < n_extra; i++)
        {
            const FeedCand *ex = &extra[i];
            const Prof *a = st_prof(s, &ex->author);

            if (cell_uuid_cmp(&ex->post, &fl->bound) >= 0)
                continue;
            if (a == NULL || !a->known || !a->active || st_blocked(v, a->uid) || st_tombstoned(s, &ex->post))
                continue;
            items[n_items].id = ex->post;
            items[n_items].post = NULL;
            items[n_items].ex = ex;
            n_items++;
        }
    }
    qsort(items, n_items, sizeof(RItem), cmp_ritem_desc);

    buf_puts(out, "{\"outcome\":\"ok\",\"result\":{\"posts\":[");
    n_out = 0;
    memset(&lastid, 0, sizeof(lastid));
    for (uint32 i = 0; i < n_items; i++)
    {
        if (i > 0 && cell_uuid_cmp(&items[i].id, &items[i - 1].id) == 0)
            continue;               /* duplicate */
        if (n_out == FEED_PAGE)
        {
            extras_left++;
            continue;
        }
        if (n_out > 0)
            buf_puts(out, ",");
        if (items[i].post)
            write_post_view(out, s, v, items[i].post, false);
        else
        {
            const FeedCand *ex = items[i].ex;

            write_view(out, v, st_prof(s, &ex->author), &ex->post, ex->ts, ex->like_count, ex->body, ex->body_len,
                       ex->has_media, ex->media, ex->media_len, false);
        }
        lastid = items[i].id;
        n_out++;
    }
    buf_puts(out, "],");

    more = false;
    if (n_out == FEED_PAGE)
    {
        const Prof **src;

        more = extras_left > 0;
        src = feed_sources(s, v, &n_src, &n_foreign);
        if (!more)
        {
            uint32 end, pos, guard = 0;

            for (uint32 i = 0; i < n_src && !more; i++)
            {
                end = st_post_lower_bound((Prof *) src[i], &lastid);
                more = feed_cand(s, src[i], end, fl->window_start, &guard, &pos);
            }
        }
        if (!more && n_foreign > 0 && s->has_horizon && fl->window_start <= uuid_v7_ms(&s->horizon) &&
            cell_uuid_cmp(&lastid, &s->horizon) >= 0)
            more = true;            /* older foreign posts may exist beyond the horizon */
        /* A group's scatter answer is capped at 50 posts: 50 or more gathered posts on a full page means a group
         * may hold older ones that were not fetched. A trailing empty page (next_cursor null) is acceptable. */
        if (!more && fl->need_scatter && n_extra >= FEED_PAGE)
            more = true;
        pfree(src);
        if (more)
        {
            Cursor nc;

            make_cursor(&nc, CK_FEED, viewer);
            nc.window_start_ms = fl->window_start;
            nc.b = lastid;
            put_cursor_value(out, &nc);
        }
    }
    if (!more)
        buf_puts(out, "\"next_cursor\":null");
    buf_puts(out, fl->partial ? ",\"partial\":true" : ",\"partial\":false");
    buf_puts(out, incomplete ? ",\"incomplete\":true}}" : ",\"incomplete\":false}}");
    pfree(items);
    return OC_OK;
}

/* ------------------------------------------------------------------------------------------------ */
/* Scatter (answer side) and its decoder                                                             */
/* ------------------------------------------------------------------------------------------------ */

int
read_scatter(State *s, const pg_uuid_t *viewer, int64 window_start, const pg_uuid_t *below,
             const pg_uuid_t *authors, int n, Buf *out)
{
    const Prof *vp = st_prof(s, viewer);
    Heap heap = {NULL, 0, 0};
    uint32 guard = 0, count_at, count = 0;
    bool has_below = below != NULL;

    count_at = out->len;
    buf_u16(out, 0);
    for (int i = 0; i < n; i++)
    {
        const Prof *a = st_prof(s, &authors[i]);
        uint32 end, pos;
        HItem it;

        if (a == NULL || !a->known || !a->active || a->n_posts == 0 || (a->posts[0]->flags & PF_FOREIGN))
            continue;
        if (vp != NULL && vp != a && st_blocked(vp, a->uid))
            continue;
        end = has_below ? st_post_lower_bound((Prof *) a, below) : a->n_posts;
        if (feed_cand(s, a, end, window_start, &guard, &pos))
        {
            it.id = a->posts[pos]->id;
            it.prof = a;
            it.pos = pos;
            heap_push(&heap, &it);
        }
    }
    while (count < FEED_PAGE && heap.n > 0 && guard <= FEED_GUARD)
    {
        HItem it = heap_pop(&heap);
        const Post *p = it.prof->posts[it.pos];
        uint32 pos;

        buf_uuid(out, &p->id);
        buf_uuid(out, &it.prof->id);
        buf_i64(out, p->ts);
        buf_u32(out, p->like_count);
        buf_str16(out, POST_BODY(p), p->body_len);
        buf_u8(out, (p->flags & PF_HAS_MEDIA) != 0);
        buf_str16(out, POST_MEDIA(p), p->media_len);
        count++;
        if (feed_cand(s, it.prof, it.pos, window_start, &guard, &pos))
        {
            HItem nx;

            nx.id = it.prof->posts[pos]->id;
            nx.prof = it.prof;
            nx.pos = pos;
            heap_push(&heap, &nx);
        }
    }
    out->data[count_at] = (char) (count & 0xff);
    out->data[count_at + 1] = (char) ((count >> 8) & 0xff);
    if (heap.v)
        pfree(heap.v);
    return OC_OK;
}

int
scatter_decode(const char *p, uint32 n, FeedCand *out, int max)
{
    Rd r;
    uint32 count;

    rd_init(&r, p, n);
    count = rd_u16(&r);
    if (r.err || (int) count > max)
        return -1;
    for (uint32 i = 0; i < count; i++)
    {
        FeedCand *c = &out[i];

        rd_uuid(&r, &c->post);
        rd_uuid(&r, &c->author);
        c->ts = rd_i64(&r);
        c->like_count = rd_u32(&r);
        c->body = rd_str16(&r, &c->body_len);
        c->has_media = rd_u8(&r) != 0;
        c->media = rd_str16(&r, &c->media_len);
        if (r.err)
            return -1;
    }
    return (int) count;
}
