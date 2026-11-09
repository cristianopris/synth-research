/*
 * util.c — byte buffers and readers for the effect encoding, FNV-1a and shards, UUIDv7, clocks, HMAC,
 * JSON string escaping, RFC 3339, base64url, SHA-256 (Coder 1).
 *
 * Pure C apart from palloc: compiled into the standalone test with -DCELL_STANDALONE.
 */
#include "state.h"

#include <stdarg.h>
#include <string.h>
#include <time.h>

#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

const char *const cell_outcome_names[8] = {
    "ok", "invalid", "not_found", "forbidden", "overloaded", "unavailable", "timed_out", "restart_paging"
};

/* ------------------------------------------------------------------------------------------------ */
/* Buf                                                                                               */
/* ------------------------------------------------------------------------------------------------ */

void
buf_init(Buf *b, uint32 cap)
{
    if (cap < 64)
        cap = 64;
    b->data = palloc(cap);
    b->len = 0;
    b->cap = cap;
}

void
buf_ensure(Buf *b, uint32 extra)
{
    uint64 want = (uint64) b->len + extra;

    if (want <= b->cap)
        return;
    if (want > 0x3fffffffULL)
        CELL_ERROR("buffer too large");
    {
        uint64 ncap = b->cap ? b->cap : 64;

        while (ncap < want)
            ncap *= 2;
        if (ncap > 0x3fffffffULL)
            ncap = 0x3fffffffULL;
        b->data = b->data ? repalloc(b->data, (Size) ncap) : palloc((Size) ncap);
        b->cap = (uint32) ncap;
    }
}

void
buf_put(Buf *b, const void *p, uint32 n)
{
    if (n == 0)
        return;
    buf_ensure(b, n);
    memcpy(b->data + b->len, p, n);
    b->len += n;
}

void
buf_puts(Buf *b, const char *s)
{
    buf_put(b, s, (uint32) strlen(s));
}

void
buf_printf(Buf *b, const char *fmt, ...)
{
    char tmp[512];
    va_list ap;
    int n;

    va_start(ap, fmt);
    n = vsnprintf(tmp, sizeof(tmp), fmt, ap);
    va_end(ap);
    if (n < 0)
        return;
    if ((size_t) n < sizeof(tmp))
    {
        buf_put(b, tmp, (uint32) n);
        return;
    }
    {
        char *big = palloc((Size) n + 1);

        va_start(ap, fmt);
        vsnprintf(big, (size_t) n + 1, fmt, ap);
        va_end(ap);
        buf_put(b, big, (uint32) n);
        pfree(big);
    }
}

void
buf_u8(Buf *b, uint8 v)
{
    buf_put(b, &v, 1);
}

void
buf_u16(Buf *b, uint16 v)
{
    uint8 t[2] = {(uint8) v, (uint8) (v >> 8)};

    buf_put(b, t, 2);
}

void
buf_u32(Buf *b, uint32 v)
{
    uint8 t[4] = {(uint8) v, (uint8) (v >> 8), (uint8) (v >> 16), (uint8) (v >> 24)};

    buf_put(b, t, 4);
}

void
buf_u64(Buf *b, uint64 v)
{
    uint8 t[8];

    for (int i = 0; i < 8; i++)
        t[i] = (uint8) (v >> (8 * i));
    buf_put(b, t, 8);
}

void
buf_i64(Buf *b, int64 v)
{
    buf_u64(b, (uint64) v);
}

void
buf_uuid(Buf *b, const pg_uuid_t *u)
{
    buf_put(b, u->data, UUID_LEN);
}

void
buf_str(Buf *b, const char *s, uint32 n)
{
    buf_u32(b, n);
    buf_put(b, s, n);
}

void
buf_str16(Buf *b, const char *s, uint32 n)
{
    if (n > 0xffff)
        n = 0xffff;
    buf_u16(b, (uint16) n);
    buf_put(b, s, n);
}

/* A batch always starts at offset 0 of its Buf: the count is patched there by batch_end. */
void
batch_begin(Buf *b)
{
    buf_u32(b, 0);
}

uint32
effect_begin(Buf *b, uint8 kind)
{
    uint32 mark;

    buf_u8(b, kind);
    mark = b->len;
    buf_u32(b, 0);
    return mark;
}

void
effect_end(Buf *b, uint32 mark)
{
    uint32 len = b->len - (mark + 4);

    b->data[mark] = (char) (len & 0xff);
    b->data[mark + 1] = (char) ((len >> 8) & 0xff);
    b->data[mark + 2] = (char) ((len >> 16) & 0xff);
    b->data[mark + 3] = (char) ((len >> 24) & 0xff);
}

void
batch_end(Buf *b, uint32 count)
{
    b->data[0] = (char) (count & 0xff);
    b->data[1] = (char) ((count >> 8) & 0xff);
    b->data[2] = (char) ((count >> 16) & 0xff);
    b->data[3] = (char) ((count >> 24) & 0xff);
}

/* ------------------------------------------------------------------------------------------------ */
/* Rd                                                                                                */
/* ------------------------------------------------------------------------------------------------ */

void
rd_init(Rd *r, const char *p, uint32 n)
{
    r->p = p;
    r->end = p + n;
    r->err = false;
}

static inline bool
rd_need(Rd *r, size_t n)
{
    if (r->err || (size_t) (r->end - r->p) < n)
    {
        r->err = true;
        return false;
    }
    return true;
}

uint8
rd_u8(Rd *r)
{
    uint8 v;

    if (!rd_need(r, 1))
        return 0;
    v = (uint8) *r->p;
    r->p += 1;
    return v;
}

uint16
rd_u16(Rd *r)
{
    const uint8 *p;
    uint16 v;

    if (!rd_need(r, 2))
        return 0;
    p = (const uint8 *) r->p;
    v = (uint16) (p[0] | (p[1] << 8));
    r->p += 2;
    return v;
}

uint32
rd_u32(Rd *r)
{
    const uint8 *p;
    uint32 v;

    if (!rd_need(r, 4))
        return 0;
    p = (const uint8 *) r->p;
    v = (uint32) p[0] | ((uint32) p[1] << 8) | ((uint32) p[2] << 16) | ((uint32) p[3] << 24);
    r->p += 4;
    return v;
}

uint64
rd_u64(Rd *r)
{
    const uint8 *p;
    uint64 v = 0;

    if (!rd_need(r, 8))
        return 0;
    p = (const uint8 *) r->p;
    for (int i = 7; i >= 0; i--)
        v = (v << 8) | p[i];
    r->p += 8;
    return v;
}

int64
rd_i64(Rd *r)
{
    return (int64) rd_u64(r);
}

void
rd_uuid(Rd *r, pg_uuid_t *u)
{
    if (!rd_need(r, UUID_LEN))
    {
        memset(u->data, 0, UUID_LEN);
        return;
    }
    memcpy(u->data, r->p, UUID_LEN);
    r->p += UUID_LEN;
}

const char *
rd_str(Rd *r, uint32 *n)
{
    uint32 len = rd_u32(r);
    const char *s;

    if (r->err || !rd_need(r, len))
    {
        *n = 0;
        return "";
    }
    s = r->p;
    r->p += len;
    *n = len;
    return s;
}

const char *
rd_str16(Rd *r, uint32 *n)
{
    uint32 len = rd_u16(r);
    const char *s;

    if (r->err || !rd_need(r, len))
    {
        *n = 0;
        return "";
    }
    s = r->p;
    r->p += len;
    *n = len;
    return s;
}

/* ------------------------------------------------------------------------------------------------ */
/* Hashing, shards                                                                                   */
/* ------------------------------------------------------------------------------------------------ */

uint64
fnv1a64(const void *p, size_t n)
{
    const uint8 *b = (const uint8 *) p;
    uint64 h = 0xcbf29ce484222325ULL;

    for (size_t i = 0; i < n; i++)
    {
        h ^= b[i];
        h *= 0x100000001b3ULL;
    }
    return h;
}

int
shard_of_uuid(const pg_uuid_t *u)
{
    uint64 k = cell_k > 0 ? (uint64) cell_k : 1;

    return (int) (fnv1a64(u->data, UUID_LEN) % k);
}

int
shard_of_handle(const char *h, size_t n)
{
    uint64 k = cell_k > 0 ? (uint64) cell_k : 1;

    return (int) (fnv1a64(h, n) % k);
}

/* ------------------------------------------------------------------------------------------------ */
/* Clocks                                                                                            */
/* ------------------------------------------------------------------------------------------------ */

int64
now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int64
mono_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int64
floor_div(int64 a, int64 b)
{
    int64 q = a / b;

    if ((a % b != 0) && ((a < 0) != (b < 0)))
        q--;
    return q;
}

/* ------------------------------------------------------------------------------------------------ */
/* UUIDs                                                                                             */
/* ------------------------------------------------------------------------------------------------ */

static void
random_bytes(uint8 *out, size_t n)
{
    static uint64 fallback = 0;

    if (RAND_bytes(out, (int) n) == 1)
        return;
    /* Never reached in practice; keeps ids distinct if the generator is unavailable. */
    for (size_t i = 0; i < n; i++)
    {
        fallback = fallback * 6364136223846793005ULL + 1442695040888963407ULL + (uint64) mono_ms();
        out[i] = (uint8) (fallback >> 33);
    }
}

void
uuid_v7_new(pg_uuid_t *out)
{
    static int64 last_ms = 0;
    static uint32 ctr = 0;
    int64 ms = now_ms();
    uint8 rnd[8];

    if (ms <= last_ms)
    {
        ms = last_ms;
        ctr++;
        if (ctr >= 4096)
        {
            ms++;
            ctr = 0;
        }
    }
    else
        ctr = 0;
    last_ms = ms;

    out->data[0] = (uint8) (ms >> 40);
    out->data[1] = (uint8) (ms >> 32);
    out->data[2] = (uint8) (ms >> 24);
    out->data[3] = (uint8) (ms >> 16);
    out->data[4] = (uint8) (ms >> 8);
    out->data[5] = (uint8) ms;
    out->data[6] = (uint8) (0x70 | ((ctr >> 8) & 0x0f));
    out->data[7] = (uint8) (ctr & 0xff);
    random_bytes(rnd, 8);
    memcpy(out->data + 8, rnd, 8);
    out->data[8] = (uint8) ((out->data[8] & 0x3f) | 0x80);
}

int64
uuid_v7_ms(const pg_uuid_t *u)
{
    return ((int64) u->data[0] << 40) | ((int64) u->data[1] << 32) | ((int64) u->data[2] << 24) |
        ((int64) u->data[3] << 16) | ((int64) u->data[4] << 8) | (int64) u->data[5];
}

int
cell_uuid_cmp(const pg_uuid_t *a, const pg_uuid_t *b)
{
    return memcmp(a->data, b->data, UUID_LEN);
}

bool
uuid_is_zero(const pg_uuid_t *u)
{
    static const uint8 z[UUID_LEN] = {0};

    return memcmp(u->data, z, UUID_LEN) == 0;
}

void
uuid_succ(pg_uuid_t *u)
{
    for (int i = UUID_LEN - 1; i >= 0; i--)
    {
        if (u->data[i] != 0xff)
        {
            u->data[i]++;
            return;
        }
        u->data[i] = 0;
    }
    memset(u->data, 0xff, UUID_LEN);    /* saturate */
}

static const char hex_digits[] = "0123456789abcdef";

void
uuid_to_text(const pg_uuid_t *u, char out[37])
{
    int o = 0;

    for (int i = 0; i < UUID_LEN; i++)
    {
        if (i == 4 || i == 6 || i == 8 || i == 10)
            out[o++] = '-';
        out[o++] = hex_digits[u->data[i] >> 4];
        out[o++] = hex_digits[u->data[i] & 15];
    }
    out[o] = '\0';
}

static int
hexval(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    return -1;
}

bool
uuid_from_text(const char *s, pg_uuid_t *out)
{
    size_t n = strlen(s);
    pg_uuid_t tmp;
    int i = 0;

    if (n != 36 && n != 32)
        return false;
    for (int k = 0; k < UUID_LEN; k++)
    {
        int hi, lo;

        if (n == 36 && (i == 8 || i == 13 || i == 18 || i == 23))
        {
            if (s[i] != '-')
                return false;
            i++;
        }
        hi = hexval(s[i]);
        lo = hexval(s[i + 1]);
        if (hi < 0 || lo < 0)
            return false;
        tmp.data[k] = (uint8) ((hi << 4) | lo);
        i += 2;
    }
    *out = tmp;
    return true;
}

void
uuid_to_json(Buf *b, const pg_uuid_t *u)
{
    char t[37];

    uuid_to_text(u, t);
    buf_ensure(b, 38);
    b->data[b->len++] = '"';
    memcpy(b->data + b->len, t, 36);
    b->len += 36;
    b->data[b->len++] = '"';
}

/* ------------------------------------------------------------------------------------------------ */
/* HMAC, SHA-256, hex                                                                                */
/* ------------------------------------------------------------------------------------------------ */

void
hmac16(const char *key, size_t klen, const void *msg, size_t n, char out[16])
{
    unsigned char full[EVP_MAX_MD_SIZE];
    unsigned int fl = 0;
    static const unsigned char nokey[1] = {0};

    if (HMAC(EVP_sha256(), key ? key : (const char *) nokey, (int) klen, (const unsigned char *) msg, n, full, &fl) == NULL ||
        fl < 16)
    {
        memset(out, 0, 16);
        return;
    }
    memcpy(out, full, 16);
}

struct Sha256 {
    EVP_MD_CTX *ctx;
};

Sha256 *
sha256_new(void)
{
    Sha256 *h = palloc(sizeof(Sha256));

    h->ctx = EVP_MD_CTX_new();
    if (h->ctx == NULL || EVP_DigestInit_ex(h->ctx, EVP_sha256(), NULL) != 1)
        CELL_ERROR("sha256 init failed");
    return h;
}

void
sha256_update(Sha256 *h, const void *p, size_t n)
{
    if (n > 0 && EVP_DigestUpdate(h->ctx, p, n) != 1)
        CELL_ERROR("sha256 update failed");
}

/* the digest of everything fed so far, without ending the hash */
void
sha256_peek(Sha256 *h, char hex[65])
{
    EVP_MD_CTX *copy = EVP_MD_CTX_new();
    unsigned int l = 32;
    uint8 d[EVP_MAX_MD_SIZE];

    if (copy == NULL || EVP_MD_CTX_copy_ex(copy, h->ctx) != 1 || EVP_DigestFinal_ex(copy, d, &l) != 1)
        CELL_ERROR("sha256 peek failed");
    EVP_MD_CTX_free(copy);
    cell_hex_encode(d, 32, hex);
}

void
sha256_final(Sha256 *h, uint8 out[32])
{
    unsigned int l = 32;

    if (EVP_DigestFinal_ex(h->ctx, out, &l) != 1)
        CELL_ERROR("sha256 final failed");
    EVP_MD_CTX_free(h->ctx);
    pfree(h);
}

void
cell_hex_encode(const uint8 *p, size_t n, char *out)
{
    for (size_t i = 0; i < n; i++)
    {
        out[2 * i] = hex_digits[p[i] >> 4];
        out[2 * i + 1] = hex_digits[p[i] & 15];
    }
    out[2 * n] = '\0';
}

/* ------------------------------------------------------------------------------------------------ */
/* JSON string escaping (RFC 8259)                                                                   */
/* ------------------------------------------------------------------------------------------------ */

void
json_escape(Buf *b, const char *s, uint32 n)
{
    uint32 start = 0;

    buf_ensure(b, n + 2);
    b->data[b->len++] = '"';
    for (uint32 i = 0; i < n; i++)
    {
        unsigned char c = (unsigned char) s[i];
        const char *esc = NULL;
        char u[7];

        switch (c)
        {
            case '"': esc = "\\\""; break;
            case '\\': esc = "\\\\"; break;
            case '\n': esc = "\\n"; break;
            case '\r': esc = "\\r"; break;
            case '\t': esc = "\\t"; break;
            case 0x08: esc = "\\b"; break;
            case 0x0c: esc = "\\f"; break;
            default:
                if (c < 0x20)
                {
                    u[0] = '\\'; u[1] = 'u'; u[2] = '0'; u[3] = '0';
                    u[4] = hex_digits[c >> 4];
                    u[5] = hex_digits[c & 15];
                    u[6] = '\0';
                    esc = u;
                }
                break;
        }
        if (esc == NULL)
            continue;
        buf_put(b, s + start, i - start);
        buf_puts(b, esc);
        start = i + 1;
    }
    buf_put(b, s + start, n - start);
    buf_ensure(b, 1);
    b->data[b->len++] = '"';
}

/* ------------------------------------------------------------------------------------------------ */
/* RFC 3339                                                                                          */
/* ------------------------------------------------------------------------------------------------ */

void
rfc3339_ms(int64 ms, char out[25])
{
    int64 secs = floor_div(ms, 1000);
    int64 msec = ms - secs * 1000;
    int64 days = floor_div(secs, 86400);
    int64 sod = secs - days * 86400;
    int64 z = days + 719468;
    int64 era = floor_div(z, 146097);
    int64 doe = z - era * 146097;
    int64 yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    int64 y = yoe + era * 400;
    int64 doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    int64 mp = (5 * doy + 2) / 153;
    int64 d = doy - (153 * mp + 2) / 5 + 1;
    int64 m = mp < 10 ? mp + 3 : mp - 9;

    if (m <= 2)
        y++;
    if (y < 0)
        y = 0;
    if (y > 9999)
        y = 9999;
    /* 24 characters + NUL */
    out[0] = (char) ('0' + (y / 1000) % 10);
    out[1] = (char) ('0' + (y / 100) % 10);
    out[2] = (char) ('0' + (y / 10) % 10);
    out[3] = (char) ('0' + y % 10);
    out[4] = '-';
    out[5] = (char) ('0' + m / 10);
    out[6] = (char) ('0' + m % 10);
    out[7] = '-';
    out[8] = (char) ('0' + d / 10);
    out[9] = (char) ('0' + d % 10);
    out[10] = 'T';
    out[11] = (char) ('0' + (sod / 3600) / 10);
    out[12] = (char) ('0' + (sod / 3600) % 10);
    out[13] = ':';
    out[14] = (char) ('0' + ((sod % 3600) / 60) / 10);
    out[15] = (char) ('0' + ((sod % 3600) / 60) % 10);
    out[16] = ':';
    out[17] = (char) ('0' + (sod % 60) / 10);
    out[18] = (char) ('0' + (sod % 60) % 10);
    out[19] = '.';
    out[20] = (char) ('0' + msec / 100);
    out[21] = (char) ('0' + (msec / 10) % 10);
    out[22] = (char) ('0' + msec % 10);
    out[23] = 'Z';
    out[24] = '\0';
}

/* ------------------------------------------------------------------------------------------------ */
/* base64url, no padding                                                                             */
/* ------------------------------------------------------------------------------------------------ */

static const char b64_alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

size_t
b64url_encode(const void *p, size_t n, char *out)
{
    const uint8 *in = (const uint8 *) p;
    size_t o = 0, i = 0;

    while (i + 3 <= n)
    {
        uint32 v = ((uint32) in[i] << 16) | ((uint32) in[i + 1] << 8) | in[i + 2];

        out[o++] = b64_alphabet[(v >> 18) & 63];
        out[o++] = b64_alphabet[(v >> 12) & 63];
        out[o++] = b64_alphabet[(v >> 6) & 63];
        out[o++] = b64_alphabet[v & 63];
        i += 3;
    }
    if (n - i == 1)
    {
        uint32 v = (uint32) in[i] << 16;

        out[o++] = b64_alphabet[(v >> 18) & 63];
        out[o++] = b64_alphabet[(v >> 12) & 63];
    }
    else if (n - i == 2)
    {
        uint32 v = ((uint32) in[i] << 16) | ((uint32) in[i + 1] << 8);

        out[o++] = b64_alphabet[(v >> 18) & 63];
        out[o++] = b64_alphabet[(v >> 12) & 63];
        out[o++] = b64_alphabet[(v >> 6) & 63];
    }
    return o;
}

static int
b64val(char c)
{
    if (c >= 'A' && c <= 'Z')
        return c - 'A';
    if (c >= 'a' && c <= 'z')
        return c - 'a' + 26;
    if (c >= '0' && c <= '9')
        return c - '0' + 52;
    if (c == '-')
        return 62;
    if (c == '_')
        return 63;
    return -1;
}

size_t
b64url_decode(const char *s, size_t n, void *out)
{
    uint8 *o = (uint8 *) out;
    size_t w = 0, i = 0;

    if (n % 4 == 1)
        return (size_t) -1;
    while (i + 4 <= n)
    {
        int a = b64val(s[i]), b = b64val(s[i + 1]), c = b64val(s[i + 2]), d = b64val(s[i + 3]);
        uint32 v;

        if (a < 0 || b < 0 || c < 0 || d < 0)
            return (size_t) -1;
        v = ((uint32) a << 18) | ((uint32) b << 12) | ((uint32) c << 6) | (uint32) d;
        o[w++] = (uint8) (v >> 16);
        o[w++] = (uint8) (v >> 8);
        o[w++] = (uint8) v;
        i += 4;
    }
    if (n - i == 2)
    {
        int a = b64val(s[i]), b = b64val(s[i + 1]);

        if (a < 0 || b < 0 || (b & 15) != 0)    /* non-canonical trailing bits */
            return (size_t) -1;
        o[w++] = (uint8) ((a << 2) | (b >> 4));
    }
    else if (n - i == 3)
    {
        int a = b64val(s[i]), b = b64val(s[i + 1]), c = b64val(s[i + 2]);

        if (a < 0 || b < 0 || c < 0 || (c & 3) != 0)
            return (size_t) -1;
        o[w++] = (uint8) ((a << 2) | (b >> 4));
        o[w++] = (uint8) (((b & 15) << 4) | (c >> 2));
    }
    return w;
}
