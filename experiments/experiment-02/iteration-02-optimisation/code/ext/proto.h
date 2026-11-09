/*
 * proto.h — the type-1 request payload (IMPLEMENTATION-SPEC-2.md 5.1) decoded once, shared by server.c and
 * writer.c (Coder 2). Header-only; every function is static inline.
 *
 * Payload: u8 op, u8 flags (bit0 credential present), u32 deadline_ms, uuid user, uuid key, [16 bytes
 * credential], [32 bytes args_hash for change opcodes], op-specific fields (str = u16 length + bytes).
 */
#ifndef CELL_PROTO_H
#define CELL_PROTO_H

#include "cell.h"

#include "mb/pg_wchar.h"

typedef struct ReqFrame {
    uint8 op, flags;
    uint32 deadline_ms;
    pg_uuid_t user, key;
    bool has_cred;
    const char *cred;                 /* 16 bytes inside the payload, or NULL */
    const char *hash;                 /* 32 bytes inside the payload (changes), or NULL */
    /* op-specific, pointers into the payload */
    pg_uuid_t u1, u2, u3, u4;         /* see rq_parse */
    const char *s1, *s2;
    uint32 s1n, s2n;
    bool has_media;
} ReqFrame;

/*
 * Field map (u1..u4, s1, s2):
 *   register              s1 handle, s2 display_name
 *   change_display_name   s1 display_name
 *   lookup_user           u1 user_id
 *   lookup_handle         s1 handle
 *   follow/unfollow/block/unblock   u1 target
 *   list_following        s1 cursor
 *   create_post           s1 text, has_media, s2 media
 *   delete_post, read_post, like, unlike   u1 author, u2 post
 *   comment               u1 author, u2 post, s1 text
 *   reply                 u1 author, u2 post, u3 parent, u4 top, s1 text
 *   delete_comment        u1 author, u2 post, u3 comment, u4 top
 *   read_comments         u1 author, u2 post, s1 cursor
 *   read_replies          u1 author, u2 post, u3 comment, u4 top, s1 cursor
 *   read_feed             s1 cursor
 *   read_author_posts     u1 author, s1 cursor
 *   request_outcome       -
 */
static inline bool
rq_parse(const char *p, uint32 n, ReqFrame *r)
{
    Rd rd;

    memset(r, 0, sizeof(*r));
    rd_init(&rd, p, n);
    r->op = rd_u8(&rd);
    r->flags = rd_u8(&rd);
    r->deadline_ms = rd_u32(&rd);
    rd_uuid(&rd, &r->user);
    rd_uuid(&rd, &r->key);
    if (rd.err)
        return false;
    if (r->flags & 1)
    {
        if (rd.end - rd.p < 16)
            return false;
        r->has_cred = true;
        r->cred = rd.p;
        rd.p += 16;
    }
    if (r->op < OP_REGISTER || r->op > OP_REQUEST_OUTCOME)
        return false;
    if (OP_IS_CHANGE(r->op))
    {
        if (rd.end - rd.p < 32)
            return false;
        r->hash = rd.p;
        rd.p += 32;
    }
    switch (r->op)
    {
        case OP_REGISTER:
            r->s1 = rd_str16(&rd, &r->s1n);
            r->s2 = rd_str16(&rd, &r->s2n);
            break;
        case OP_CHANGE_DISPLAY_NAME:
            r->s1 = rd_str16(&rd, &r->s1n);
            break;
        case OP_DELETE_ACCOUNT:
        case OP_REQUEST_OUTCOME:
            break;
        case OP_LOOKUP_USER:
        case OP_FOLLOW:
        case OP_UNFOLLOW:
        case OP_BLOCK:
        case OP_UNBLOCK:
            rd_uuid(&rd, &r->u1);
            break;
        case OP_LOOKUP_HANDLE:
        case OP_LIST_FOLLOWING:
        case OP_READ_FEED:
            r->s1 = rd_str16(&rd, &r->s1n);
            break;
        case OP_CREATE_POST:
            r->s1 = rd_str16(&rd, &r->s1n);
            r->has_media = rd_u8(&rd) != 0;
            r->s2 = rd_str16(&rd, &r->s2n);
            break;
        case OP_DELETE_POST:
        case OP_READ_POST:
        case OP_LIKE:
        case OP_UNLIKE:
            rd_uuid(&rd, &r->u1);
            rd_uuid(&rd, &r->u2);
            break;
        case OP_COMMENT:
            rd_uuid(&rd, &r->u1);
            rd_uuid(&rd, &r->u2);
            r->s1 = rd_str16(&rd, &r->s1n);
            break;
        case OP_REPLY:
            rd_uuid(&rd, &r->u1);
            rd_uuid(&rd, &r->u2);
            rd_uuid(&rd, &r->u3);
            rd_uuid(&rd, &r->u4);
            r->s1 = rd_str16(&rd, &r->s1n);
            break;
        case OP_DELETE_COMMENT:
            rd_uuid(&rd, &r->u1);
            rd_uuid(&rd, &r->u2);
            rd_uuid(&rd, &r->u3);
            rd_uuid(&rd, &r->u4);
            break;
        case OP_READ_COMMENTS:
            rd_uuid(&rd, &r->u1);
            rd_uuid(&rd, &r->u2);
            r->s1 = rd_str16(&rd, &r->s1n);
            break;
        case OP_READ_REPLIES:
            rd_uuid(&rd, &r->u1);
            rd_uuid(&rd, &r->u2);
            rd_uuid(&rd, &r->u3);
            rd_uuid(&rd, &r->u4);
            r->s1 = rd_str16(&rd, &r->s1n);
            break;
        case OP_READ_AUTHOR_POSTS:
            rd_uuid(&rd, &r->u1);
            r->s1 = rd_str16(&rd, &r->s1n);
            break;
        default:
            return false;
    }
    return !rd.err;
}

/* The recorded action name of a change opcode (request_results.action). */
static inline const char *
rq_action_name(uint8 op)
{
    switch (op)
    {
        case OP_REGISTER: return "register";
        case OP_CHANGE_DISPLAY_NAME: return "change_display_name";
        case OP_DELETE_ACCOUNT: return "delete_account";
        case OP_FOLLOW: return "follow";
        case OP_UNFOLLOW: return "unfollow";
        case OP_BLOCK: return "block";
        case OP_UNBLOCK: return "unblock";
        case OP_CREATE_POST: return "create_post";
        case OP_DELETE_POST: return "delete_post";
        case OP_LIKE: return "like";
        case OP_UNLIKE: return "unlike";
        case OP_COMMENT: return "comment";
        case OP_REPLY: return "reply";
        case OP_DELETE_COMMENT: return "delete_comment";
        default: return "other";
    }
}

/* Changes whose outbox rows must be applied by the other groups before the acknowledgement: the safety facts of
 * spec 6.2 step 5, and the like mark of a like on a post of another group (own actions are visible at once). */
static inline bool
rq_needs_acks(uint8 op)
{
    return op == OP_REGISTER || op == OP_CHANGE_DISPLAY_NAME || op == OP_DELETE_ACCOUNT || op == OP_BLOCK ||
        op == OP_UNBLOCK || op == OP_DELETE_POST || op == OP_LIKE || op == OP_UNLIKE;
}

/* Home group (1..K) of a request, section 1 of the spec. 0 = no group (cannot happen for a parsed request). */
static inline int
rq_home_group(const ReqFrame *r)
{
    switch (r->op)
    {
        case OP_REGISTER:
            return shard_of_handle(r->s1, r->s1n) + 1;
        case OP_COMMENT:
        case OP_REPLY:
        case OP_DELETE_COMMENT:
        case OP_READ_POST:
        case OP_READ_AUTHOR_POSTS:
        case OP_READ_COMMENTS:
        case OP_READ_REPLIES:
            return shard_of_uuid(&r->u1) + 1;
        case OP_LOOKUP_USER:
            return shard_of_uuid(&r->u1) + 1;
        case OP_LOOKUP_HANDLE:
            return shard_of_handle(r->s1, r->s1n) + 1;
        default:
            /* actor-homed changes, read_feed, list_following, request_outcome */
            return shard_of_uuid(&r->user) + 1;
    }
}

/* Wall clock <-> PostgreSQL timestamptz (microseconds since 2000-01-01). */
#define CELL_UNIX_TO_PG_MS INT64CONST(946684800000)
static inline int64 ts_to_ms(int64 pg_us) { return pg_us / 1000 + CELL_UNIX_TO_PG_MS; }
static inline int64 ms_to_ts(int64 ms) { return (ms - CELL_UNIX_TO_PG_MS) * 1000; }

#endif /* CELL_PROTO_H */
