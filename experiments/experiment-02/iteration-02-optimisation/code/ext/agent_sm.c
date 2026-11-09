/*
 * agent_sm.c — the pure state machine of the agent (see agent_sm.h for the protocol summary).
 *
 * Safety argument, in the order the code needs it. Notation: A = old primary, B = voter, C = candidate, L = lease,
 * "early"/"late" = slack. All reasoning is per local monotonic clock; clock *rates* are assumed equal within the
 * slack, offsets are never used (only echoes of one's own timestamps).
 *
 * 1. Primary lease. A serves only while some standby echoed one of A's own heartbeats sent at time t, and now <
 *    t + L - early. That standby X received it after t. X promises (by its own rules) not to vote for anyone before
 *    it has seen no heartbeat of A for 2L, counted from a receipt that is after t, and a voter stops acknowledging
 *    A the moment it votes. A promotion needs a vote, so it happens at least 2L after t; A's lease ended L earlier.
 *    The fence (an empty synchronous set) makes A unable to acknowledge a commit from the moment its lease ends,
 *    including commits already waiting.
 * 2. Standby lease. X serves while now < E + L - early, E = X's own send time of a heartbeat that A answered with
 *    grant = true. A grants only to X in the synchronous set in force whose apply LSN reached the write LSN noted
 *    50 ms after X entered the set. A removes X from the set (so commits stop waiting for X) only when X's lease,
 *    as A sees it (receipt of the answered heartbeat + L + late), has expired. Therefore every write acknowledged
 *    while X holds a valid lease has been applied by X.
 * 3. Election. C needs (a) 2L of silence from A, (b) fresh contact with B, (c) to beat B on (flush LSN, member
 *    order), (d) B's vote for a fresh epoch. B votes only if it is also silent for 2L and C beats B by B's own
 *    current numbers; one vote per epoch; the vote binds B for V ms: no acknowledgements of primaries of lower
 *    epoch, and the WAL receiver is detached (so B's log cannot grow beyond what C compared). C has then at least
 *    the log of B, and every acknowledged write is on a member of the synchronous set in force when it was
 *    acknowledged, which is B or C or both, hence on the winner. At most one candidate wins an epoch.
 * 4. New primary. C starts acknowledging writes only inside the voter's binding window (B is guaranteed not to
 *    acknowledge A) or L after B's first acknowledgement of C (A's last lease through B has ended).
 * 5. Pause or restart: timers reset, quiet for 2L (nothing serves, nothing is decided).
 */
#include "agent_sm.h"

#include <stdarg.h>
#include <stdio.h>
#include <string.h>

#define EARLY(s) ((s)->p.slack)
#define LATE(s) ((s)->p.slack)

static void
slog(Sm *s, const char *fmt, ...)
{
    char buf[256];
    va_list ap;

    if (!s->p.log)
        return;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    s->p.log(s->p.log_ctx, buf);
}

static int64_t
max64(int64_t a, int64_t b)
{
    return a > b ? a : b;
}

static uint32_t
maxu32(uint32_t a, uint32_t b)
{
    return a > b ? a : b;
}

bool
sm_in_quiet(const Sm *s, int64_t now)
{
    return now < s->quiet_until;
}

bool
sm_peer_alive(const Sm *s, int idx, int64_t now)
{
    if (idx < 0 || idx >= SM_N || idx == s->p.self)
        return false;
    return s->peer[idx].seen && now - s->peer[idx].last_rx < s->p.L;
}

void
sm_init(Sm *s, const SmParams *p, int64_t now, uint64_t incarnation)
{
    memset(s, 0, sizeof(*s));
    s->p = *p;
    s->incarnation = incarnation;
    s->started_at = now;
    s->last_tick = now;
    s->quiet_until = now + 2 * p->L;
    s->elect_ok_at = now + p->vote_ms; /* a restart forgets votes: neither vote nor stand before they could have lapsed */
    s->last_primary_rx = now;
    s->primary_idx = -1;
    s->exp_primary = -1;
    s->lease_primary = -1;
    s->vote_for = -1;
    s->follow_target = -1;
    s->out.primary = -1;
    s->out.role = SM_ROLE_UNKNOWN;
    s->rejoin_at = 0;
}

/* Everything that rests on beliefs about liveness is reset; leases measured in the past are kept (they are
 * conservative in the right direction: monotonic time kept running during the pause). */
static void
pause_reset(Sm *s, int64_t now)
{
    slog(s, "pause or stall detected: gap %lld ms, quiet until +%lld ms", (long long)(now - s->last_tick), (long long)(2 * s->p.L));
    s->quiet_until = now + 2 * s->p.L;
    s->last_primary_rx = now;
    s->lease_until = 0;
    s->cand_epoch = 0;
    s->cand_first_ts = 0;
    s->follow_at = now;
    for (int i = 0; i < SM_N; i++)
    {
        SmPeer *q = &s->peer[i];

        if (q->seen)
            q->last_rx = now;
        q->acked_send = 0;
        q->first_ack_rx = 0;
        q->w_add_valid = false;
        q->in_cfg = false;
        q->lag_since = 0;
    }
    s->lease_ok = false;
    s->tick_seen_primary = false;
}

void
sm_on_hb(Sm *s, int from, int64_t now, const SmHb *hb)
{
    SmPeer *q;

    if (from < 0 || from >= SM_N || from == s->p.self)
        return;
    q = &s->peer[from];
    if (q->seen && hb->incarnation == q->hb.incarnation && hb->send_ts <= q->hb.send_ts)
        return; /* stale or duplicate */
    if (q->seen && hb->incarnation != q->hb.incarnation)
    {
        q->acked_send = 0;
        q->first_ack_rx = 0;
        q->lease_view_until = max64(q->lease_view_until, q->last_rx + s->p.L + LATE(s));
    }
    q->seen = true;
    q->last_rx = now;
    q->hb = *hb;

    s->max_epoch_seen = maxu32(s->max_epoch_seen, maxu32(hb->epoch, maxu32(hb->cand_epoch, hb->vote_epoch)));

    if (hb->dying)
    {
        /* The sender's data directory is gone: it is dead for every purpose from this heartbeat on. As the primary it
         * counts as 2L of silence (the election starts at once); as a standby it leaves the synchronous set at once
         * (it stopped serving before it said so, and it has nothing left to be consistent with). */
        q->last_rx = now - s->p.L - 1;
        q->last_primary_rx = now - 2 * s->p.L;
        q->acked_send = 0;
        q->first_ack_rx = 0;
        q->lease_view_until = 0;
        q->in_cfg = false;
        q->w_add_valid = false;
        if (from == s->exp_primary || from == s->primary_idx)
            s->last_primary_rx = s->last_primary_rx < now - 2 * s->p.L ? s->last_primary_rx : now - 2 * s->p.L;
        return;
    }

    if (hb->role == SM_ROLE_PRIMARY)
    {
        q->last_primary_rx = now;
        if (hb->epoch > s->known_epoch)
            s->known_epoch = hb->epoch;
        if (hb->epoch >= s->known_epoch)
        {
            s->last_primary_rx = now;
            s->exp_primary = from;
        }
    }

    if (s->own.in_recovery)
    {
        /* standby: a lease grant from the primary we follow */
        bool bound = s->vote_for >= 0 && hb->epoch < s->voted_epoch;

        if (hb->role == SM_ROLE_PRIMARY && hb->grant && hb->grant_epoch == hb->epoch && hb->grant_echo > 0
            && hb->grant_echo <= s->last_send_ts && !bound && !s->promoting && hb->epoch >= s->known_epoch)
        {
            int64_t until = hb->grant_echo + s->p.L - EARLY(s);

            if (s->lease_primary != from || s->lease_epoch != hb->epoch)
                s->lease_until = until;
            else
                s->lease_until = max64(s->lease_until, until);
            s->lease_primary = from;
            s->lease_epoch = hb->epoch;
        }
    }
    else if (!s->promoting)
    {
        /* primary: an acknowledgement of one of my heartbeats */
        if (hb->role == SM_ROLE_STANDBY && hb->ack_ts > 0 && hb->ack_epoch == s->my_epoch && s->my_epoch != 0
            && hb->ack_ts <= s->last_send_ts && hb->ack_ts > q->acked_send)
        {
            q->acked_send = hb->ack_ts;
            if (q->first_ack_rx == 0)
                q->first_ack_rx = now;
        }
    }
}

void
sm_on_link_lost(Sm *s, int from, int64_t now)
{
    SmPeer *q;

    if (from < 0 || from >= SM_N || from == s->p.self)
        return;
    if (now < s->quiet_until)
        return;                 /* just started or resumed: what a connection did in the meantime means nothing */
    q = &s->peer[from];
    if (!q->seen)
        return;
    /* the process at the other end is gone: not alive from now on (a later heartbeat revives it) */
    if (q->last_rx > now - s->p.L - 1)
        q->last_rx = now - s->p.L - 1;
    if (from == s->exp_primary || from == s->primary_idx)
    {
        /* the primary: the same as 2L of silence, from this moment */
        if (s->last_primary_rx > now - 2 * s->p.L)
            s->last_primary_rx = now - 2 * s->p.L;
        if (q->last_primary_rx > s->last_primary_rx)
            q->last_primary_rx = s->last_primary_rx;
    }
    slog(s, "link to member %d lost", from);
}

/* ------------------------------------------------------------------------------------------------ */

static uint8_t
bit(int i)
{
    return (uint8_t)(1u << i);
}

static void
primary_tick(Sm *s, const SmOwn *o, SmOut *out)
{
    int64_t now = o->now, L = s->p.L;
    bool quiet = now < s->quiet_until;
    bool alive[SM_N], follows[SM_N], join[SM_N], stay[SM_N], stream[SM_N];
    int64_t lease_exp = 0;
    uint8_t cur, want;

    out->role = SM_ROLE_PRIMARY;

    if (s->promoting && now >= s->win_end)
    {
        /* The promotion completed after the voter's binding window: the voter may since have acknowledged the old
         * primary again, so the old primary's lease and acknowledged writes may exist that this log lacks. This
         * node must not take over (it claims no role); it asks to be rewound from whoever is primary now. */
        int src = -1;
        uint32_t be = 0;

        for (int i = 0; i < SM_N; i++)
            if (i != s->p.self && s->peer[i].seen && s->peer[i].hb.role == SM_ROLE_PRIMARY && (src < 0 || s->peer[i].hb.epoch > be))
            {
                src = i;
                be = s->peer[i].hb.epoch;
            }
        if (src < 0)
            src = s->exp_primary;
        slog(s, "promotion to epoch %u completed %lld ms after the vote's window: not taking over, rejoin from %d", s->promote_epoch,
             (long long)(now - s->win_end), src);
        s->promoting = false;
        s->limbo = true;
        s->limbo_src = src;
        s->rejoin_at = 0;
        out->persist_promote = true;
        out->promote_stored = 0;
    }
    if (s->limbo)
    {
        out->role = SM_ROLE_UNKNOWN;
        out->epoch = s->known_epoch;
        out->primary = -1;
        out->serving = out->writes = 0;
        out->want_sync_mask = 0;
        s->want_mask = 0;
        if (s->rejoin_at == 0 || now - s->rejoin_at >= 3000)
        {
            int src = s->limbo_src;

            for (int i = 0; i < SM_N; i++)
                if (i != s->p.self && s->peer[i].seen && s->peer[i].hb.role == SM_ROLE_PRIMARY && s->peer[i].hb.epoch >= s->known_epoch)
                    src = i;
            out->rejoin = true;
            out->rejoin_idx = src;
            s->rejoin_at = now;
        }
        return;
    }
    if (s->promoting)
    {
        /* the PG-level promotion finished */
        s->promoting = false;
        s->my_epoch = s->promote_epoch;
        s->new_primary = true;
        s->gs_pending = true;
        s->gs_at = 0;
        for (int i = 0; i < SM_N; i++)
        {
            s->peer[i].acked_send = 0;
            s->peer[i].first_ack_rx = 0;
        }
        slog(s, "promotion complete: primary at epoch %u", s->my_epoch);
    }
    s->my_epoch = maxu32(s->my_epoch, maxu32(o->group_epoch, o->persisted_promote));
    s->known_epoch = maxu32(s->known_epoch, s->my_epoch);
    out->epoch = s->my_epoch;
    out->primary = s->p.self;
    s->exp_primary = s->p.self;

    /* superseded by a primary of a higher epoch (or of the same epoch and a lower member index)? */
    {
        int best = -1;
        uint32_t be = 0;

        for (int i = 0; i < SM_N; i++)
        {
            const SmPeer *q = &s->peer[i];

            if (i == s->p.self || !q->seen || q->hb.role != SM_ROLE_PRIMARY)
                continue;
            if (q->hb.epoch > s->my_epoch || (q->hb.epoch == s->my_epoch && i < s->p.self))
            {
                if (best < 0 || q->hb.epoch > be)
                {
                    best = i;
                    be = q->hb.epoch;
                }
            }
        }
        if (best >= 0)
        {
            if (!s->superseded)
                slog(s, "superseded by member %d at epoch %u (mine %u)", best, be, s->my_epoch);
            s->superseded = true;
            out->serving = out->writes = 0;
            out->want_sync_mask = 0;
            s->want_mask = 0;
            if (s->rejoin_at == 0 || now - s->rejoin_at >= 3000)
            {
                out->rejoin = true;
                out->rejoin_idx = best;
                s->rejoin_at = now;
            }
            return;
        }
        s->superseded = false;
    }

    if (s->gs_pending)
    {
        if (o->group_epoch >= s->my_epoch && o->group_primary == s->p.self)
            s->gs_pending = false;
        else if (s->gs_at == 0 || now - s->gs_at >= 500)
        {
            out->update_group_state = true;
            out->gs_epoch = s->my_epoch;
            s->gs_at = now;
        }
    }

    cur = o->applied_sync_mask & (uint8_t)~bit(s->p.self) & 7;

    /* bookkeeping of the members of the synchronous set in force */
    for (int i = 0; i < SM_N; i++)
    {
        SmPeer *q = &s->peer[i];

        if (i == s->p.self)
            continue;
        if (cur & bit(i))
        {
            if (!q->in_cfg)
            {
                q->in_cfg = true;
                q->added_at = now;
                q->w_add_valid = false;
            }
            else if (!q->w_add_valid && now >= q->added_at + 50)
            {
                q->w_add = o->write_lsn;
                q->w_add_valid = true;
            }
        }
        else
        {
            q->in_cfg = false;
            q->w_add_valid = false;
        }
    }

    if (quiet)
    {
        out->serving = out->writes = 0;
        s->lease_ok = false;
        s->want_mask = cur;
        out->want_sync_mask = cur;
        return;
    }

    for (int i = 0; i < SM_N; i++)
    {
        const SmPeer *q = &s->peer[i];

        if (i == s->p.self)
            continue;
        if (q->acked_send > 0)
            lease_exp = max64(lease_exp, q->acked_send + L - EARLY(s));
    }
    s->lease_ok = now < lease_exp;

    for (int i = 0; i < SM_N; i++)
    {
        SmPeer *q = &s->peer[i];
        uint64_t lag = 0;

        alive[i] = i != s->p.self && sm_peer_alive(s, i, now);
        stream[i] = (o->streaming_mask & bit(i)) != 0;
        follows[i] = alive[i] && q->acked_send > 0 && now - q->acked_send < L;
        /* How far behind the primary's write position the member's replay is (its latest heartbeat, at most one period
         * old). A commit waits for every member of the set, so a member that is replaying a backlog must stay out
         * (and leave when it falls far behind), or every commit waits for it. */
        if (i != s->p.self && q->hb.apply_lsn < o->write_lsn)
            lag = o->write_lsn - q->hb.apply_lsn;
        if (i != s->p.self && lag > 4 * s->p.sync_lag)
        {
            if (q->lag_since == 0)
                q->lag_since = now;
        }
        else
            q->lag_since = 0;
        /* a standby joins when it is streaming, close to the primary's write position, and has its state in memory (a
         * cell that is still rebuilding competes with its own replay for CPU, and every commit would wait for it) */
        join[i] = follows[i] && stream[i] && lag <= s->p.sync_lag && q->hb.loaded;
        stay[i] = follows[i] && stream[i] && !(q->lag_since != 0 && now - q->lag_since > L);
    }

    want = cur;
    if (!s->lease_ok)
    {
        if (cur != 0)
            slog(s, "primary lease not valid: fencing (empty synchronous set)");
        want = 0;
    }
    else
    {
        for (int i = 0; i < SM_N; i++)
        {
            const SmPeer *q = &s->peer[i];

            if (i == s->p.self)
                continue;
            if (join[i] && !(cur & bit(i)))
                want |= bit(i);
            else if (!stay[i] && (cur & bit(i)))
            {
                bool removable = now >= q->lease_view_until;

                /* a member that was just added and is not streaming yet gets a moment */
                if (alive[i] && !stream[i] && q->in_cfg && now - q->added_at < 1000)
                    removable = false;
                if (removable)
                    want &= (uint8_t)~bit(i);
            }
        }
    }
    if (s->lease_ok)
    {
        /* after a fence the set starts empty: a member whose lease may still be valid has to be waited for */
        for (int i = 0; i < SM_N; i++)
            if (i != s->p.self && now < s->peer[i].lease_view_until)
                want |= bit(i);
    }
    s->want_mask = want;
    out->want_sync_mask = want;

    out->serving = s->lease_ok;

    {
        bool all_ok = cur != 0;
        bool gate = true;

        for (int i = 0; i < SM_N; i++)
            if ((cur & bit(i)) && !stay[i])
                all_ok = false;
        if (s->new_primary)
        {
            int64_t first = 0;

            for (int i = 0; i < SM_N; i++)
                if (i != s->p.self && s->peer[i].first_ack_rx != 0 && (first == 0 || s->peer[i].first_ack_rx < first))
                    first = s->peer[i].first_ack_rx;
            gate = now < s->win_end || (first != 0 && now >= first + L + LATE(s));
            if (first != 0 && now >= first + L + LATE(s) && now >= s->win_end)
                s->new_primary = false;
        }
        out->writes = s->lease_ok && all_ok && gate && !s->gs_pending;
    }
}

/* ------------------------------------------------------------------------------------------------ */

/* does (flush_a, idx_a) beat (flush_b, idx_b)? higher flush wins, ties go to the lower member index */
static bool
beats(uint64_t fa, int ia, uint64_t fb, int ib)
{
    if (fa != fb)
        return fa > fb;
    return ia < ib;
}

static void
standby_tick(Sm *s, const SmOwn *o, SmOut *out)
{
    int64_t now = o->now, L = s->p.L;
    bool quiet = now < s->quiet_until;
    int p = -1;
    uint32_t pe = 0;
    bool silent;
    bool bound;

    out->role = SM_ROLE_STANDBY;
    if (s->promoting && now - s->promote_started > 15000)
    {
        slog(s, "promotion did not complete in 15 s: giving up");
        s->promoting = false;
    }
    if (s->vote_for >= 0 && now >= s->vote_until)
    {
        slog(s, "vote for member %d at epoch %u lapsed", s->vote_for, s->voted_epoch);
        s->vote_for = -1;
    }
    if (!s->vote_loaded)
    {
        s->vote_loaded = true;
        s->voted_epoch = maxu32(s->voted_epoch, o->persisted_vote);
    }
    bound = s->vote_for >= 0;
    s->known_epoch = maxu32(s->known_epoch, maxu32(o->group_epoch, s->voted_epoch));
    s->my_epoch = 0;
    s->new_primary = false;
    s->superseded = false;

    /* the primary: the live claimant of the highest epoch (>= the highest epoch known) */
    for (int i = 0; i < SM_N; i++)
    {
        const SmPeer *q = &s->peer[i];

        if (i == s->p.self || !sm_peer_alive(s, i, now) || q->hb.role != SM_ROLE_PRIMARY)
            continue;
        if (q->hb.epoch < s->known_epoch)
            continue;
        if (p < 0 || q->hb.epoch > pe)
        {
            p = i;
            pe = q->hb.epoch;
        }
    }
    s->primary_idx = p;
    if (p >= 0)
        s->exp_primary = p;
    else if (s->exp_primary < 0 && o->group_primary >= 0 && o->group_primary != s->p.self)
        s->exp_primary = o->group_primary;
    out->primary = p;
    out->epoch = s->known_epoch;

    silent = now - s->last_primary_rx >= 2 * L;

    /* ---- follow the primary ---- */
    if (p >= 0 && !quiet && !s->promoting)
    {
        if (o->upstream != p && !(bound && pe < s->voted_epoch) && (s->follow_at == 0 || now - s->follow_at >= 1000))
        {
            out->follow = true;
            out->follow_idx = p;
            s->follow_target = p;
            s->follow_at = now;
            slog(s, "follow member %d (epoch %u), upstream was %d", p, pe, o->upstream);
        }
    }
    if (p >= 0 && o->upstream == p && !o->receiving && !quiet)
    {
        if (s->not_recv_since == 0)
            s->not_recv_since = now;
        else if (now - s->not_recv_since >= 8000 && (s->rejoin_sent == 0 || now - s->rejoin_sent >= 8000))
        {
            out->rejoin = true;
            out->rejoin_idx = p;
            s->rejoin_sent = now;
            slog(s, "not streaming from member %d for %lld ms: rejoin", p, (long long)(now - s->not_recv_since));
        }
    }
    else
        s->not_recv_since = 0;

    /* A primary of a lower epoch than one we voted for keeps talking: stale for us. If it stays the only live
     * primary for a long time the vote led nowhere (the candidate never took over): restart to forget it. */
    {
        int stale = -1;

        for (int i = 0; i < SM_N; i++)
            if (i != s->p.self && sm_peer_alive(s, i, now) && s->peer[i].hb.role == SM_ROLE_PRIMARY && s->peer[i].hb.epoch < s->known_epoch)
                stale = i;
        if (p < 0 && stale >= 0 && !quiet)
        {
            if (s->stale_since == 0)
                s->stale_since = now;
            else if (now - s->stale_since >= 15000 && (s->rejoin_sent == 0 || now - s->rejoin_sent >= 15000))
            {
                out->rejoin = true;
                out->rejoin_idx = stale;
                out->clear_vote = true;
                s->rejoin_sent = now;
                slog(s, "member %d is the only primary but I know epoch %u: restart to forget the vote", stale, s->known_epoch);
            }
        }
        else
            s->stale_since = 0;
    }

    /* ---- the lease ---- */
    /* a vote only blocks the leases of primaries of a lower epoch than the one voted for */
    out->serving = !quiet && !s->promoting && !(bound && pe < s->voted_epoch) && p >= 0 && now < s->lease_until && s->lease_primary == p
        && s->lease_epoch == pe;
    out->writes = 0;
    out->want_sync_mask = o->applied_sync_mask;

    if (quiet)
    {
        s->cand_epoch = 0;
        s->cand_first_ts = 0;
        return;
    }
    if (s->promoting)
        return;

    /* ---- voting ---- */
    for (int i = 0; i < SM_N; i++)
    {
        const SmPeer *q = &s->peer[i];

        if (now < s->elect_ok_at)
            break;
        if (i == s->p.self || !sm_peer_alive(s, i, now) || q->hb.role == SM_ROLE_PRIMARY || q->hb.cand_epoch == 0)
            continue;
        if (bound && s->vote_for == i && q->hb.cand_epoch == s->voted_epoch)
            continue; /* already voted for it */
        if (!silent)
            continue;
        if (q->hb.cand_epoch <= s->voted_epoch || q->hb.cand_epoch <= s->known_epoch)
            continue;
        if (bound)
            continue; /* bound to another candidate */
        if (!beats(q->hb.flush_lsn, i, o->flush_lsn, s->p.self))
            continue;
        s->voted_epoch = q->hb.cand_epoch;
        s->known_epoch = maxu32(s->known_epoch, s->voted_epoch); /* primaries of a lower epoch are stale for good */
        s->vote_for = i;
        s->vote_req_ts = q->hb.send_ts;
        s->vote_until = now + s->p.vote_ms;
        s->lease_until = 0;
        s->cand_epoch = 0;
        s->cand_first_ts = 0;
        out->detach = true;
        out->persist_vote = true;
        out->vote_epoch = s->voted_epoch;
        out->serving = 0;
        bound = true;
        slog(s, "vote for member %d at epoch %u (its flush %llu, mine %llu)", i, s->voted_epoch, (unsigned long long)q->hb.flush_lsn,
             (unsigned long long)o->flush_lsn);
        break;
    }

    /* ---- candidacy ---- */
    {
        int y = -1;
        bool cand = false;

        /* the partner is the other live standby (the lowest index if both are); the missing member is the old primary */
        for (int i = 0; i < SM_N && y < 0; i++)
            if (i != s->p.self && sm_peer_alive(s, i, now) && s->peer[i].hb.role != SM_ROLE_PRIMARY)
                y = i;
        if (p < 0 && silent && !bound && y >= 0 && now >= s->elect_ok_at && s->peer[y].hb.role != SM_ROLE_PRIMARY
            && beats(o->flush_lsn, s->p.self, s->peer[y].hb.flush_lsn, y) && o->pg_ok)
            cand = true;
        if (cand)
        {
            if (s->cand_epoch == 0)
            {
                s->cand_epoch = maxu32(s->max_epoch_seen, maxu32(s->known_epoch, s->voted_epoch)) + 1;
                s->cand_first_ts = 0;
                slog(s, "candidate for epoch %u (primary silent %lld ms)", s->cand_epoch, (long long)(now - s->last_primary_rx));
            }
            else if (s->peer[y].hb.vote_for == s->p.self && s->peer[y].hb.vote_epoch == s->cand_epoch && s->cand_first_ts != 0
                     && s->peer[y].hb.vote_req_ts >= s->cand_first_ts && now < s->peer[y].hb.vote_req_ts + s->p.vote_ms - 2 * L)
            {
                s->promoting = true;
                s->promote_started = now;
                s->promote_epoch = s->cand_epoch;
                s->win_end = s->peer[y].hb.vote_req_ts + s->p.vote_ms - s->p.slack;
                out->promote = true;
                out->persist_promote = true;
                out->promote_stored = s->promote_epoch;
                out->promote_epoch = s->promote_epoch;
                out->promote_sync_mask = bit(y);
                out->serving = 0;
                slog(s, "promote to epoch %u with the vote of member %d", s->promote_epoch, y);
                s->cand_epoch = 0;
                s->cand_first_ts = 0;
            }
        }
        else if (s->cand_epoch != 0)
        {
            slog(s, "candidacy for epoch %u withdrawn", s->cand_epoch);
            s->cand_epoch = 0;
            s->cand_first_ts = 0;
        }
    }
}

void
sm_tick(Sm *s, const SmOwn *o, SmOut *out)
{
    int64_t now = o->now;

    memset(out, 0, sizeof(*out));
    out->primary = -1;
    out->follow_idx = -1;
    out->rejoin_idx = -1;

    if (s->last_tick != 0 && now - s->last_tick > s->p.L)
        pause_reset(s, now);
    s->last_tick = now;
    s->own = *o;

    if (o->wiped)
    {
        /* The data directory is gone: claim nothing, serve nothing, accept nothing, say so ("dying") in every heartbeat.
         * The supervisor kills PostgreSQL and bootstraps from the group's primary; its group elects without us. */
        out->role = SM_ROLE_UNKNOWN;
        out->epoch = s->known_epoch;
        out->primary = -1;
        out->want_sync_mask = 0;
        s->want_mask = 0;
        s->lease_ok = false;
        s->out = *out;
        return;
    }
    if (!o->pg_ok)
    {
        /* facts unreadable: serve nothing, decide nothing */
        out->role = s->out.role;
        out->epoch = s->out.epoch;
        out->primary = s->out.primary;
        out->want_sync_mask = o->applied_sync_mask;
        s->out = *out;
        return;
    }
    s->own.pg_ok = true;

    if (!o->in_recovery)
        primary_tick(s, o, out);
    else
        standby_tick(s, o, out);

    if (out->serving && now < s->quiet_until)
        out->serving = 0;
    if (out->writes && !out->serving)
        out->writes = 0;
    {
        /* the flags persist across ticks; the actions do not */
        SmOut keep = *out;

        keep.promote = keep.follow = keep.detach = keep.rejoin = keep.update_group_state = keep.persist_vote = keep.clear_vote = keep.persist_promote = false;
        s->out = keep;
    }
}

void
sm_make_hb(Sm *s, int to, int64_t now, SmHb *hb)
{
    const SmOwn *o = &s->own;
    const SmPeer *q;

    memset(hb, 0, sizeof(*hb));
    hb->send_ts = now > s->last_send_ts ? now : s->last_send_ts + 1;
    s->last_send_ts = hb->send_ts;
    hb->incarnation = s->incarnation;
    hb->vote_for = -1;
    hb->role = s->out.role;
    hb->epoch = s->out.epoch;
    hb->serving = s->out.serving;
    hb->writes = s->out.writes;
    hb->loaded = o->loaded;
    hb->flush_lsn = o->flush_lsn;
    hb->apply_lsn = o->apply_lsn;
    hb->sync_mask = o->applied_sync_mask;
    hb->map_version = o->map_version;
    hb->dying = o->wiped ? 1 : 0;
    if (o->wiped)
        return;                 /* a dying cell grants, acknowledges and votes for nobody */
    if (to < 0 || to >= SM_N || to == s->p.self)
        return;
    q = &s->peer[to];

    if (!o->in_recovery)
    {
        /* primary: lease grant to a member of the synchronous set that has caught up */
        SmPeer *w = &s->peer[to];
        uint8_t cur = o->applied_sync_mask & 7;

        if (!s->superseded && !s->promoting && s->lease_ok && now >= s->quiet_until && (cur & bit(to)) && (s->want_mask & bit(to))
            && w->in_cfg && w->w_add_valid && sm_peer_alive(s, to, now) && w->acked_send > 0 && now - w->acked_send < s->p.L
            && (o->streaming_mask & bit(to)) && w->hb.apply_lsn >= w->w_add && w->hb.ack_epoch == s->my_epoch)
        {
            hb->grant = 1;
            hb->grant_epoch = s->my_epoch;
            hb->grant_echo = w->hb.send_ts;
            w->lease_view_until = max64(w->lease_view_until, w->last_rx + s->p.L + LATE(s));
        }
    }
    else
    {
        /* standby: acknowledge the primary's latest heartbeat unless bound by a vote or promoting */
        bool bound = s->vote_for >= 0 && q->hb.epoch < s->voted_epoch;

        if (s->primary_idx == to && !bound && !s->promoting && q->hb.role == SM_ROLE_PRIMARY && now >= s->quiet_until)
        {
            hb->ack_epoch = q->hb.epoch;
            hb->ack_ts = q->hb.send_ts;
        }
    }
    if (s->cand_epoch != 0)
    {
        hb->cand_epoch = s->cand_epoch;
        if (s->cand_first_ts == 0)
            s->cand_first_ts = hb->send_ts;
    }
    if (s->vote_for >= 0)
    {
        hb->vote_for = (int8_t)s->vote_for;
        hb->vote_epoch = s->voted_epoch;
        hb->vote_req_ts = s->vote_req_ts;
    }
}
