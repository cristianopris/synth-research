/*
 * agent_sm.h — the agent's pure state machine (IMPLEMENTATION-SPEC-2.md sections 7.2-7.5 and 7.8).
 *
 * No PostgreSQL calls, no sockets, no clocks: a function of (own facts, received heartbeats, time) that produces
 * flags and actions. Compiles standalone (-DCELL_STANDALONE) for the simulator in agent_sm_test.c; agent.c feeds it
 * from sockets, timers and SPI and executes its actions.
 *
 * Group of three members, indexed 0..2 in the order of cell.members (a, b, c). All times are the local
 * CLOCK_MONOTONIC in milliseconds; no clock synchronisation between cells is assumed anywhere.
 *
 * Protocol in one page (the reasoning is in the comments of agent_sm.c):
 *   - Epoch: a number that identifies a primary; promotion always creates a higher one (never two primaries with
 *     the same epoch because promotion needs the vote of the other standby, one vote per epoch per voter).
 *   - Standby lease: valid until E + L - early on the standby's clock, where E is the standby's own send time of
 *     a heartbeat that the primary echoed in a heartbeat with grant = true. The primary grants only to members
 *     of the synchronous set whose apply LSN is at or beyond the write LSN noted when they were (re)added.
 *   - Primary lease: valid until A + L - early, where A is the primary's own send time of a heartbeat that some
 *     standby echoed (acked). Without a lease the primary serves nothing, and it fences itself by emptying the
 *     synchronous set (so no commit can be acknowledged).
 *   - Synchronous set: only changed while the removed member's lease (as seen by the primary, from receipt)
 *     has expired, except the fence (empty set), which acknowledges nothing and is always safe.
 *   - Promotion: a standby silent from the primary for 2L becomes candidate; the other standby votes if it is
 *     also silent for 2L and the candidate beats it on (flush LSN, member order); a voter stops acknowledging
 *     the old primary and detaches its WAL receiver; the candidate promotes holding the vote; the new primary
 *     opens writes only inside the voter's guaranteed binding window or L after the first acknowledgement.
 *   - Pause or restart: every timer reset, no decisions and serving_allowed = 0 for 2L.
 *   - Dying: a cell whose data directory is gone says so in every heartbeat (dying = 1) and claims nothing; its group
 *     treats it as dead at once (a primary counts as 2L of silence, a standby leaves the synchronous set).
 *   - Link lost: a closed connection to a member (the process died; not a timeout) counts as silence from that moment.
 *   - Synchronous set by lag: a standby joins only within sync_lag of the primary's write position and leaves when it
 *     is more than 4 x sync_lag behind for longer than L (its commits would otherwise wait for its replay).
 */
#ifndef AGENT_SM_H
#define AGENT_SM_H

#include <stdbool.h>
#include <stdint.h>

#define SM_N 3
#define SM_ROLE_UNKNOWN 0
#define SM_ROLE_PRIMARY 1
#define SM_ROLE_STANDBY 2

/* One heartbeat between members of a group (the wire encoding is agent.c's). */
typedef struct SmHb {
    int64_t send_ts;          /* sender's monotonic clock at send; strictly increasing per sender incarnation */
    uint64_t incarnation;     /* random per agent start */
    uint32_t epoch;           /* primary: its epoch; standby: highest primary epoch it knows */
    uint8_t role;             /* SM_ROLE_* */
    uint8_t serving, writes, loaded;
    uint64_t flush_lsn, apply_lsn;
    uint8_t sync_mask;        /* sender's synchronous set in force (bit = member index) */
    uint64_t map_version;
    /* standby -> primary: acknowledgement of the primary's latest heartbeat received */
    uint32_t ack_epoch;
    int64_t ack_ts;           /* the primary's send_ts being acknowledged; 0 = none */
    /* primary -> standby: lease grant */
    uint8_t grant;
    uint32_t grant_epoch;
    int64_t grant_echo;       /* the standby's own send_ts that the grant refers to */
    /* the sender's data directory is gone (see above) */
    uint8_t dying;
    /* election */
    uint32_t cand_epoch;      /* 0 = not a candidate */
    int8_t vote_for;          /* -1 = none */
    uint32_t vote_epoch;
    int64_t vote_req_ts;      /* the candidate's send_ts of the heartbeat that this vote answers */
} SmHb;

typedef struct SmParams {
    int self;                 /* member index */
    int64_t L;                /* lease, ms (300) */
    int64_t slack;            /* safety margin on each side of a lease, ms (50) */
    int64_t vote_ms;          /* V: binding time of a vote (8 L) */
    uint64_t sync_lag;        /* WAL distance (same unit as the LSNs below) within which a standby may join the synchronous set */
    void (*log)(void *ctx, const char *msg);
    void *log_ctx;
} SmParams;

/* Own facts, refreshed by the agent before every sm_tick. */
typedef struct SmOwn {
    int64_t now;
    bool pg_ok;               /* the facts below were read successfully */
    bool in_recovery;
    uint32_t group_epoch;     /* group_state.epoch as read (0 = unreadable) */
    int group_primary;        /* member index named by group_state.primary_name, -1 unknown */
    uint64_t flush_lsn;       /* standby: WAL received and flushed; primary: WAL flushed */
    uint64_t apply_lsn;       /* standby: replayed; primary: current write position */
    uint64_t write_lsn;       /* primary: pg_current_wal_lsn() */
    uint8_t streaming_mask;   /* primary: members streaming from it (pg_stat_replication, state streaming) */
    bool receiving;           /* standby: WAL receiver is streaming */
    int upstream;             /* standby: member index of the primary_conninfo in force, -1 none */
    uint8_t applied_sync_mask;/* members of the synchronous set in force (written and SIGHUP sent) */
    uint8_t loaded;
    uint64_t map_version;
    uint32_t persisted_vote;  /* highest epoch this cell ever voted in, read from stable storage (0 none) */
    uint32_t persisted_promote; /* epoch of the last promotion this cell started (stable storage; cleared if it came too late) */
    bool wiped;               /* the data directory is gone (global/pg_control missing) */
} SmOwn;

/* Result of a tick: levels (flags, desired sync set) and edge-triggered actions. */
typedef struct SmOut {
    uint8_t role;             /* SM_ROLE_* claimed */
    uint32_t epoch;           /* the group's epoch as this cell knows it */
    int primary;              /* believed primary member, -1 none */
    uint8_t serving, writes;
    uint8_t want_sync_mask;   /* desired synchronous set (primary); agent applies when != applied */
    /* actions, each true for one tick only */
    bool promote;             /* promote now: write sync config {promote_sync_mask}, pg_promote */
    uint32_t promote_epoch;
    uint8_t promote_sync_mask;
    bool update_group_state;  /* just promoted: UPDATE group_state SET epoch = gs_epoch, primary_name = self */
    uint32_t gs_epoch;
    bool follow;              /* point primary_conninfo at follow_idx and SIGHUP */
    int follow_idx;
    bool detach;              /* blank primary_conninfo and SIGHUP: stop receiving from the old primary */
    bool persist_vote;        /* a vote was just cast: store vote_epoch durably before the next heartbeat */
    uint32_t vote_epoch;
    bool clear_vote;          /* with a rejoin: forget the stored vote (it led nowhere) */
    bool persist_promote;     /* store promote_stored durably (BEFORE executing the promote action); 0 clears */
    uint32_t promote_stored;
    bool rejoin;              /* ask the supervisor to rewind to follow rejoin_idx */
    int rejoin_idx;
} SmOut;

typedef struct SmPeer {
    bool seen;
    int64_t last_rx;          /* receipt time of the latest heartbeat */
    int64_t last_primary_rx;  /* receipt time of the latest heartbeat claiming primary */
    SmHb hb;                  /* the latest heartbeat */
    /* kept while this cell is primary */
    int64_t acked_send;       /* my send_ts that this peer acknowledged (for my epoch) */
    int64_t first_ack_rx;     /* receipt of its first acknowledgement for my epoch */
    int64_t lease_view_until; /* my conservative view of when this peer's lease ends (my clock) */
    bool in_cfg;
    int64_t added_at;
    bool w_add_valid;
    uint64_t w_add;
    int64_t lag_since;        /* since when this standby has been more than 4 x sync_lag behind (0 = not) */
} SmPeer;

typedef struct Sm {
    SmParams p;
    uint64_t incarnation;
    int64_t started_at, last_tick, quiet_until, last_send_ts;
    SmPeer peer[SM_N];
    SmOwn own;
    SmOut out;
    /* epochs */
    uint32_t my_epoch;        /* as primary */
    uint32_t known_epoch;     /* highest epoch of a primary known (group_state, claims, own votes excluded) */
    uint32_t max_epoch_seen;  /* also counts candidacies and votes */
    /* primary side */
    bool superseded;
    bool limbo;               /* promoted too late: claims nothing, waits to be rewound */
    int limbo_src;
    int64_t rejoin_at;
    bool promoting;
    int64_t promote_started;
    uint32_t promote_epoch;
    int64_t win_end;
    bool new_primary;         /* promoted by us and not yet past the write gate */
    bool gs_pending;
    int64_t gs_at;
    bool lease_ok;
    uint8_t want_mask;
    /* standby side */
    int64_t last_primary_rx;
    int primary_idx;
    int exp_primary;          /* last primary known */
    int64_t lease_until;
    int lease_primary;
    uint32_t lease_epoch;
    uint32_t cand_epoch;
    int64_t cand_first_ts;
    uint32_t voted_epoch;
    int vote_for;
    int64_t vote_req_ts, vote_until;
    int follow_target;
    int64_t follow_at;
    int64_t rejoin_sent;
    int64_t not_recv_since;
    int64_t stale_since;
    int64_t elect_ok_at;
    bool vote_loaded;
    bool tick_seen_primary;
} Sm;

void sm_init(Sm *s, const SmParams *p, int64_t now, uint64_t incarnation);
/* A heartbeat of group member `from` received at local time `now`. */
void sm_on_hb(Sm *s, int from, int64_t now, const SmHb *hb);
/* The connection to group member `from` was closed by the peer (EOF or reset; not a timeout) at local time `now`:
 * the member counts as silent from now on (a primary: as 2L of silence). */
void sm_on_link_lost(Sm *s, int from, int64_t now);
/* Evaluate everything. */
void sm_tick(Sm *s, const SmOwn *o, SmOut *out);
/* Build the heartbeat to send to member `to` (call after sm_tick; at most once per member per send period). */
void sm_make_hb(Sm *s, int to, int64_t now, SmHb *hb);
/* Observers for the map and the tests. */
bool sm_peer_alive(const Sm *s, int idx, int64_t now);
bool sm_in_quiet(const Sm *s, int64_t now);

#endif
