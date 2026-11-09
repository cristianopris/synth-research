# Implementation specification, iteration 2: "PostgreSQL as the cell"

The user approved candidate 1 of the revised proposal (`LOG.md`, "Iteration 2, step 1 (revised)") with these decisions: synchronous standbys serve reads under leases; the driver holds a routing table and pings cells for liveness, but every request that fails, including one answered by a cell with "not the leader", is reported to the harness as that action's outcome and is never resent by the driver (forwarding *inside* the serving system is allowed); default N = 6; both scaling series at 0.4125 CPU / 528 MiB with N = 3, 6, 12 (the coordinator may lower the load series' slice to 0.3; the data series runs at 8× load); safety facts reach every group by a two-phase pattern (commit at home, apply in every group, acknowledge after all); a `reference` PostgreSQL exists only in a test profile; `request_outcome` answers `{outcome, result}`.

`FUNCTIONAL-SPEC.md` and `USER-ACTIONS.md` remain the authority on behaviour. `IMPLEMENTATION-SPEC.md` (iteration 1) remains the authority on everything this document does not change: the read algorithms and visibility rules (its section 5.6), cursors (5.7), credentials (5.8), the fidelity choices (10), the smoke scenario (9.4) and the plain-SQL reference semantics (4.3). This document fixes what is new: the topology, what lives inside the PostgreSQL server, the protocols, the write path with replication, the agent, the supervisor, the driver's routing, the migrator's partitioning, and the evidence.

## 1. Shape

| part | role | count |
|---|---|---|
| `cell<g><m>` | one PostgreSQL 18.3 server with the `cell` extension preloaded, plus a supervisor process (PID 1 of the container); group `g` ∈ 1..K, member `m` ∈ {a, b, c}; `a` is the initial primary of its group | N = 3K, in the serving budget |
| `driver` | `USER-ACTIONS.md` driver, profile `harness`, port 7700 | outside the budget |
| `migrate` | loads an export into the K groups, profile `migrate` | outside the budget |
| `reference` | stock PostgreSQL holding the export in iteration 1's single-database schema, profile `test`, used only by the oracle, never during measurement | outside the budget |

**Shards.** K groups; `shard(uuid) = fnv1a64(16 raw uuid bytes) mod K`, `shard(handle) = fnv1a64(handle UTF-8 bytes) mod K` (FNV-1a 64-bit: offset `0xcbf29ce484222325`, prime `0x100000001b3`); groups are numbered `shard + 1`. A user's group holds what the user owns or does (section 4). The **home** of a change, where its transaction runs and its outcome is recorded, is the group of:
- the actor (`user`) for `change_display_name`, `delete_account`, `follow`, `unfollow`, `block`, `unblock`, `like`, `unlike`, `create_post`, `delete_post`;
- the post's author (`args.post.author_id`) for `comment`, `reply`, `delete_comment`;
- the handle (`args.handle`) for `register`.

`request_outcome` is routed to the home of the request it names (from its `action` and `args`), as is every retry. Reads are routed to the group of their subject: the viewer for `read_feed`, `list_following`; the author for `read_post`, `read_author_posts`, `read_comments`, `read_replies` (post references carry `author_id`); the subject user for `lookup_user`; the handle for `lookup_handle`.

**Replication.** Each group is one primary and two streaming standbys, `wal_level = replica`, `hot_standby = on`, `synchronous_commit = remote_apply`, `synchronous_standby_names` managed by the primary's agent (section 7). The invariant: **a change is acknowledged only after its transaction's commit record has been applied on every standby in the synchronous set and its effects have been applied to the primary's serving memory**; a standby serves reads only while it holds a lease saying it has been in the synchronous set and caught up for every acknowledgement since (section 7.3). Therefore every read that starts after an acknowledgement, at any serving container of the group, sees it.

**Budget.** Default N = 6: per cell `cpus: 0.825`, `cpu_period: 10000` (quota derived), `mem_limit: 1056m`. Series: `cpus: 0.4125`, `mem_limit: 528m`, N = 3, 6, 12. `driver` and `migrate` 1.0 CPU / 1 GiB each.

## 2. Repository layout

```
IMPLEMENTATION-SPEC-2.md      this document
ext/                          the PostgreSQL extension (C, PGXS): Makefile, cell.h, and the files below
  cell.h                      shared definitions: effect records, queue and slot APIs, shared memory, opcodes, cluster status
  shmem.c                     shared memory request/init, queues, writer slots, cluster status struct     (Coder 1)
  rmgr.c                      custom WAL resource manager: record insertion helper, redo → queue         (Coder 1)
  state.c state.h             serving memory: structures, apply, rebuild via SPI, canonical hash        (Coder 1)
  reads.c                     every read action over the state, JSON rendering, cursors, credentials    (Coder 1)
  server.c                    serving background worker: event loop, protocol, dispatch, forward, scatter, admin (Coder 2)
  writer.c                    writer background workers: slots, SPI calls, effects, outbox, commit, waits (Coder 2)
  agent.c agent_sm.c agent_sm.h  agent background worker: peer links, heartbeats, leases, sync set, promotion, rejoin, streams, outbox delivery; the pure state machine and its simulator (Coder 3)
  util.c                      uuid v7, fnv1a, hmac, base64url, json string escaping, rfc3339            (Coder 1)
sql/schema.sql                tables of every group (section 4), idempotent
sql/functions.sql             w_* write functions (iteration 1's, adapted; section 6.2)
sql/reference.sql             iteration 1's reference semantics (unchanged), for the reference database
sql/reference_schema.sql      iteration 1's single-database schema for the reference database
supervisor/supervisor.sh      container PID 1: bootstrap, start, rejoin, restart (Coder 3)
Dockerfile.cell               builds the extension against postgres:18.3 and produces the cell image (Coder 4)
Dockerfile                    the Rust tools image (driver, migrate, check), as in iteration 1
scripts/gen-compose.sh        writes compose.yaml for NODES=N (and CPUS, MEM, PERIOD)                  (Coder 4)
compose.yaml                  the committed default (N = 6)
src/                          Rust: driver, migrate, check (Coder 4); lib modules of iteration 1 reused where useful
tests/smoke.sh tests/faults.sh
Makefile
```

Everything of iteration 1 that is replaced (`src/bin/engine.rs`, `src/state.rs`, `src/read.rs`, `src/write.rs`, `src/rebuild.rs`) is deleted when the new code lands; `src/wire.rs`, `src/cursor.rs`, `src/cred.rs`, `src/json.rs`, `src/copytext.rs` stay as library code for the Rust tools.

## 3. What runs inside each PostgreSQL server (`shared_preload_libraries = 'cell'`)

| process | start | role |
|---|---|---|
| **serving worker** (1) | `BgWorkerStart_ConsistentState` (primary and hot standby) | listens on TCP 7000; single-threaded event loop; owns the serving memory (private memory of this process); drains the apply queue before handling any event; answers reads; dispatches writes to writer slots; forwards misrouted requests; scatters beyond-horizon feed pages; admin operations |
| **writer workers** (W = 8) | `BgWorkerStart_RecoveryFinished` (primary only; they also start after promotion) | each takes requests from its shared-memory slot, runs one transaction per change, emits the effect record into the WAL, commits, pushes effects to the queues, waits for outbox acknowledgements when required, posts the answer to its slot |
| **agent worker** (1) | `BgWorkerStart_ConsistentState` | listens on TCP 7001; peer links to every other cell; heartbeats, leases, synchronous set, promotion, rejoin requests, the P and C streams, outbox delivery and application, the cluster map |
| **startup process** (PostgreSQL's) | recovery | the custom resource manager's redo pushes pending effects into the apply queue |

Shared memory (requested in `shmem_request_hook`): the apply queue (32 MiB ring), the broadcast queue (8 MiB ring), W writer slots (16 KiB each), the cluster status block (section 3.3), the outbox acknowledgement table. All in `cell.h`.

### 3.1 Effect records

One serialization is used everywhere: inside the WAL record, in the queues, and on the P/C streams. Little-endian; `str` = `u32 len` + bytes (UTF-8, no terminator); `uuid` = 16 raw bytes; `ms` = `i64` milliseconds since the Unix epoch; `bool` = `u8`.

```
EffectBatch: u32 count, then count × Effect
Effect: u8 kind, u32 len (of the fields that follow), fields
kind  name          fields
 1    user          uuid id, str handle, str display_name, bool active, u64 version, ms created_at, bool has_deleted_at, ms deleted_at
 2    handle        str handle, uuid user_id, ms created_at
 3    follow        uuid follower, uuid followee, bool active, u64 edge_version, ms updated_at
 4    post          uuid author, uuid post_id, ms post_ts, str body, bool has_media, str media, bool live, u64 entity_version, bool has_deleted_at, ms deleted_at
 5    like          uuid user, uuid post_author, uuid post_id, bool active, u64 edge_version, ms updated_at
 6    block         uuid lo, uuid hi, bool lo_blocks_hi, bool hi_blocks_lo, u64 version, ms updated_at
 7    comment       uuid root, uuid comment_id, uuid post_author, uuid post_id, uuid author, bool has_parent, uuid parent, u8 depth, str body, bool live, u64 entity_version, ms created_at
 8    request       uuid actor, uuid key, str action, bool has_hash, 32 bytes hash, str outcome, str result_json, ms created_at
 9    like_mark     uuid post_author, uuid post_id, uuid liker, bool active, u64 edge_version      (post shard's replica of a like)
10    profile       uuid id, str handle, str display_name, bool active, u64 version                 (S)
11    tombstone     uuid post_author, uuid post_id                                                   (S)
12    count         uuid post_author, uuid post_id, u32 like_count                                   (C, memory only; never in the WAL)
13    foreign_post  same fields as post                                                              (P, memory only; never in the WAL)
```

Rules: kinds 1–11 are written to the WAL by the transaction that changes the corresponding rows (one `EffectBatch` per transaction, inserted with the custom resource manager before commit); they are applied to the serving memory idempotently and version-ordered exactly as iteration 1's apply functions (a row with `version <= stored` is ignored; `handle`, `tombstone`, `request` insert-if-absent; `like_mark` keeps the newest `edge_version` per `(post, liker)` and the count of active marks per post). Kinds 12–13 come from the agent's streams and go only to the apply queue.

### 3.2 Queues, slots, and the apply discipline

**Apply queue** (producers: writer workers on the primary after commit; the startup process in redo on a standby; the agent for kinds 12–13; consumer: the serving worker). Entry: `u32 len, u32 xid (0 = already committed), EffectBatch`. `queue_push` blocks (waiting on a latch, checking for shutdown) when the ring is full; `queue_pop` returns entries in order. The serving worker **drains the queue before handling any socket event**: for an entry with `xid = 0` it applies at once; for an entry with an xid (a standby's pending record) it applies if `!TransactionIdIsInProgress(xid) && TransactionIdDidCommit(xid)`, drops it if the transaction is no longer in progress and did not commit, and otherwise keeps it in a pending list that is re-checked at every drain. Pending records of different transactions may be applied in any order (effects are version-ordered idempotent). The drain is also run every 1 ms by a timer so a standby that serves nothing still keeps up.

**Broadcast queue** (producers: writer workers on the primary; consumer: the agent): the same entry format, carrying only kinds 4 (posts), 9 (like marks, from which the agent derives kind 12 counts) and 10/11 when a group applies them, so the agent can stream them (section 7.5).

**Writer slots** (W of them): `state` (FREE, SUBMITTED, DONE), `request` (the request frame payload, ≤ 8 KiB), `answer` (outcome code, credential flag, body ≤ 4 KiB), `deadline_ms`, latches. The serving worker claims a FREE slot, copies the request, sets SUBMITTED, sets the writer's latch; the writer sets DONE and the serving worker's latch; the serving worker sends the answer and frees the slot. If no slot is free, the request waits in a bounded queue (256) inside the serving worker; if that is full, the answer is `overloaded`.

### 3.3 Cluster status block (shared memory, written by the agent, read by everyone)

```
ClusterStatus {
  u32 epoch;                       // this group's epoch (section 7.2)
  u8  role;                        // 0 unknown, 1 primary, 2 standby
  u8  serving_allowed;             // lease valid (section 7.3): serving worker answers reads only if 1
  u8  writes_allowed;              // primary with a synchronous set that can acknowledge (section 7.4)
  char primary_name[32];           // current primary of this group as known to the agent
  u8  loaded;                      // serving worker has a state (written by the serving worker)
  char map_json[8192]; u32 map_len; u64 map_version;   // the cluster map (section 5.4), re-rendered by the agent when anything changes
  OutboxAck acks[256];             // ring keyed by outbox seq: seq, groups_acked bitmap, done flag (section 6.4)
  u8 rejoin_requested;             // agent → supervisor (section 8)
}
```

## 4. Tables of every group (`sql/schema.sql`)

Iteration 1's eight tables (`users`, `handles`, `follows`, `posts`, `likes`, `blocks`, `comments`, `request_results`, same columns and constraints) hold **this shard's rows only**: `users` by `shard(id)`; `handles` by `shard(handle)`; `follows` by `shard(follower_id)`; `posts` and `comments` by `shard(author_id)` / `shard(post_author_id)`; `likes` by `shard(user_id)`; `request_results` by home; `blocks` by `shard(actor)` for the row that records the actor's own block (used only by the write function's upsert; visibility uses `s_blocks`). New tables:

```sql
CREATE TABLE IF NOT EXISTS s_profiles(id uuid PRIMARY KEY, handle text NOT NULL, display_name text NOT NULL,
  active bool NOT NULL, version bigint NOT NULL);                       -- every user, in every group
CREATE TABLE IF NOT EXISTS s_blocks(lo_id uuid, hi_id uuid, lo_blocks_hi bool NOT NULL, hi_blocks_lo bool NOT NULL,
  version bigint NOT NULL, PRIMARY KEY(lo_id, hi_id));                 -- every block pair, in every group
CREATE TABLE IF NOT EXISTS s_tombstones(post_author_id uuid, post_id uuid, PRIMARY KEY(post_author_id, post_id)); -- every deleted post, in every group
CREATE TABLE IF NOT EXISTS like_marks(post_author_id uuid, post_id uuid, liker_id uuid, active bool NOT NULL,
  edge_version bigint NOT NULL, PRIMARY KEY(post_author_id, post_id, liker_id)); -- by shard(post_author_id)
CREATE TABLE IF NOT EXISTS outbox(seq bigserial PRIMARY KEY, target_group int NOT NULL, kind text NOT NULL,
  payload bytea NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS group_state(id int PRIMARY KEY CHECK(id = 1), epoch bigint NOT NULL, primary_name text NOT NULL);
CREATE INDEX IF NOT EXISTS posts_by_id ON posts(post_id);
CREATE INDEX IF NOT EXISTS like_marks_by_post ON like_marks(post_id);
```

`request_results.result` of a replayed request is returned as stored; `request_outcome` answers `{"outcome": <stored outcome>, "result": <stored result>}` as its `result`.

## 5. Protocols

All frames: `u32 len` (bytes after this field), `u32 req_id`, `u8 type`, payload. `TCP_NODELAY` on every socket. Opcodes and types are constants in `cell.h`.

### 5.1 Driver ↔ cell, port 7000

**Type 1, request.** `u8 op, u8 flags (bit0: credential present), u32 deadline_ms, uuid user (zero for register), uuid key (zero for reads), [16 bytes credential], [32 bytes args_hash for changes], op-specific fields`:

| op | name | fields |
|---|---|---|
| 1 | register | str handle, str display_name |
| 2 | change_display_name | str display_name |
| 3 | delete_account | — |
| 4 | lookup_user | uuid user_id |
| 5 | lookup_handle | str handle |
| 6 / 7 | follow / unfollow | uuid target |
| 8 / 9 | block / unblock | uuid target |
| 10 | list_following | str cursor (empty = none) |
| 11 | create_post | str text, bool has_media, str media |
| 12 | delete_post | uuid author, uuid post |
| 13 | read_post | uuid author, uuid post |
| 14 / 15 | like / unlike | uuid author, uuid post |
| 16 | comment | uuid author, uuid post, str text |
| 17 | reply | uuid author, uuid post, uuid parent, uuid top, str text |
| 18 | delete_comment | uuid author, uuid post, uuid comment, uuid top |
| 19 | read_comments | uuid author, uuid post, str cursor |
| 20 | read_replies | uuid author, uuid post, uuid comment, uuid top, str cursor |
| 21 | read_feed | str cursor |
| 22 | read_author_posts | uuid author, str cursor |
| 23 | request_outcome | (user and key only) |

Here `str` is `u16 len` + bytes. The driver validates shape (required fields, UUID syntax) and answers `invalid` itself for a malformed request; the cell validates every rule of `USER-ACTIONS.md` section 3 (lengths, handle syntax, depth, caps). `args_hash` is SHA-256 of the canonical `{"action":..,"args":..}` as iteration 1 computed it (`src/wire.rs`).

**Type 2, response.** `u8 outcome (0 ok, 1 invalid, 2 not_found, 3 forbidden, 4 overloaded, 5 unavailable, 6 timed_out, 7 restart_paging), u8 flags (bit0: 16-byte credential follows), [credential], body`: the complete JSON answer `{"outcome":"…"[,"result":…]}` exactly as the driver must return it.

**Type 3 / 4, ping / pong.** Empty payloads; pong carries `u8 serving_allowed, u8 loaded, u64 map_version`.

**Type 5 / 6, map request / response.** Response payload = the cluster map JSON (5.4).

**Type 7 / 8, admin request / response.** JSON `{"cmd": …}` → JSON. Commands: `stats` (counters by op and outcome, latency buckets, queue depth, pending count, role, epoch, serving, loaded, state counts, P size and horizon), `rebuild` (rebuild the state from the tables, swap; `{"seconds":…}`), `verify` (rebuild into a fresh state, compare canonical hashes with the live one: `{"equal":bool,"live":hex,"rebuilt":hex}`), `hash`, `sample` (`{"users":n,"posts":n}` → random active user ids of this shard and random live post references of this shard), `like_counts` (lines `author\tpost\tcount` for this shard's live posts), `resync_p` (drop P and refetch).

### 5.2 Cell ↔ cell on port 7000

**Type 9, forwarded request**: type 1's payload preceded by `u8 hops`. A serving worker that receives a type 1 or 9 request whose home group is not its own, or a change while it is not the primary, forwards it (hops + 1, maximum 2) to the right container (the home group's primary for changes and `request_outcome`; any serving member of the subject's group for reads, preferring itself) over a persistent connection it keeps per container, and relays the answer under the original `req_id`. If no such container is known or alive, it answers `unavailable`. The driver never sees a redirect.

**Type 10 / 11, scatter feed request / response.** Request: `uuid viewer, ms window_start, uuid below (max uuid = none), u16 n, n × uuid author` (authors of this group only). Response: `u16 n, n × (uuid post_id, uuid author, ms post_ts, u32 like_count, str text, bool has_media, str media)`: the newest ≤ 50 live posts of those authors with `post_id < below` and `post_ts >= window_start`, authors active, author not blocking the viewer either way (from S), rendered raw; the gatherer merges and renders.

**Type 12 / 13, post exists request / response.** `uuid author, uuid post` → `u8 (0 unknown, 1 live, 2 deleted)`.

### 5.3 Agent ↔ agent, port 7001 (Coder 3 fixes the encoding; the semantics are in section 7)

Heartbeats, lease grants, synchronous-set notices, the P and C streams with watermarks and resync requests, outbox deliveries and acknowledgements, map gossip.

### 5.4 The cluster map

JSON rendered by the agent: `{"version":n,"k":K,"groups":[{"g":1,"epoch":e,"primary":"cell1a","members":[{"name":"cell1a","host":"cell1a","port":7000,"role":"primary","serving":true,"loaded":true,"alive":true}, …]}, …]}`. Every agent knows every cell (static list from the environment) and learns roles, epochs and liveness from heartbeats; a cell not heard from for L is `alive:false`.

## 6. The write path (Coder 2, with Coder 1's apply and Coder 3's outbox delivery)

### 6.1 In the serving worker
1. Decode; authenticate (`credential == HMAC-SHA256(cluster secret, user)[0..16]`, constant-time; register has none) → `not_found` on failure.
2. If this cell is not the home group's primary (status block), forward (5.2). If `writes_allowed == 0`, answer `unavailable`.
3. Fast retry path: `(actor, key)` in the state's request table → stored outcome (hash mismatch → `invalid`).
4. Memory pre-checks as iteration 1's section 5.4 step 4, against the local state and S (section 9 lists where each fact lives). For `like`: the post must be known live: in the local posts (own shard), else in P, else not tombstoned and `post exists` asked from the post's group (type 12, 100 ms timeout; unreachable → `unavailable`).
5. Claim a writer slot (3.2) and submit; on the slot's DONE, answer.

### 6.2 In the writer worker (one transaction)
1. `StartTransactionCommand`; `SPI_connect`; `SET LOCAL statement_timeout = min(deadline − 50, 950) ms`.
2. Call the `w_*` function (iteration 1's, adapted: `w_register` no longer inserts `users`; `w_block` also upserts `s_blocks`; `w_delete_post` also inserts `s_tombstones`; `w_delete_account` and `w_display_name` also update `s_profiles`; every function returns `(stored, outcome, result, …row columns)` as before). Coded errors `INVALID`/`NOT_FOUND`/`FORBIDDEN` → that outcome, nothing recorded.
3. If `stored = true`: answer the stored outcome; done (no WAL record).
4. Build the `EffectBatch` from the returned row columns: the row effects (kinds 1–7, 9–11 as applicable) and the `request` effect (kind 8).
5. Insert outbox rows (SPI) for side effects on other groups, and for safety facts on every other group:

| change | outbox rows (`kind`, payload = the relevant effects) | acknowledged only after |
|---|---|---|
| like / unlike | `like_mark` to the post's group (skipped if local: apply directly in the same transaction) | the post's group acked (decided in step 2: the author's group serves `read_post`/`read_author_posts` and answers `viewer_liked` from its `like_marks`, so the liker's own like must be there before the acknowledgement) |
| block / unblock | `s_block` to every other group | every other group acked |
| delete_post | `s_tombstone` to every other group | every other group acked |
| delete_account, change_display_name | `s_profile` to every other group | every other group acked |
| register | `create_user` to the user's group (users row; skipped if local) and `s_profile` to every other group | every group acked |

6. `XLogInsert` the `EffectBatch` with the custom resource manager (Coder 1's `rmgr_insert(batch)`), inside the transaction, before commit.
7. `CommitTransactionCommand()`. It returns after the WAL flush and the `remote_apply` wait. A cancel or timeout during the synchronous wait means the transaction committed locally with an unknown replication state: answer `timed_out` (the outcome resolves by retry). Any other error → `unavailable`.
8. Push the batch to the apply queue (`xid = 0`) and, if it holds kinds 4, 9, 10 or 11, to the broadcast queue; set the agent's latch when outbox rows were written.
9. If the change requires acknowledgements (table above): wait on the slot's latch until `acks[seq].done` for every outbox row of this transaction, or the deadline → `timed_out`.
10. Post the answer (`ok` + result JSON; register adds the credential) to the slot.

### 6.3 Applying an outbox delivery (writer worker, called by the agent through a slot of its own kind)
One transaction: upsert the rows idempotently (`s_profiles` where `version` is newer; `s_blocks` where `version` is newer; `s_tombstones` insert on conflict do nothing; `like_marks` where `edge_version` is newer; `create_user` insert on conflict do nothing), build the effect batch of what changed, `XLogInsert`, commit (replicated), push to the queues, answer the agent with the seq to acknowledge. For `like_marks` the batch also includes a kind 12 `count` effect with the new active count, pushed to the broadcast queue so every container's P learns the count.

### 6.4 Outbox delivery (agent of the primary)
Every 10 ms or on latch: `SELECT` undelivered rows; send each to the target group's primary agent; on acknowledgement, `DELETE` the row and set `acks[seq]`: when all target groups of a seq have acked, `done = 1` and set the waiting writer's latch. Re-sent until acknowledged (deliveries are idempotent). A target group without a primary is retried every 100 ms.

## 7. The agent (Coder 3)

Environment: `CELL_NAME`, `CELL_GROUP`, `CELL_MEMBER` (a/b/c), `CELL_MEMBERS` (the three names), `CELL_ALL` (every cell name, `name:group` pairs), `CELL_K`, `CLUSTER_SECRET`. L = 300 ms; heartbeat every 50 ms. Time is `CLOCK_MONOTONIC`. The agent is single-threaded (`WaitEventSet` over all sockets, a latch and a timeout).

### 7.1 Links and heartbeats
A persistent TCP connection to every other cell's port 7001 (reconnect every 100 ms while down). Heartbeat every 50 ms on every link: `{name, group, epoch, role, serving_allowed, loaded, flush_lsn, apply_lsn, sync_set, map_version}`; group members add `lease_grant` fields (7.3). A link whose peer has sent nothing for L is dead.

### 7.2 Roles and epochs
`group_state` (table, replicated) holds `epoch` and `primary_name`; the agent reads it at start and after promotion. A cell is a primary iff `pg_is_in_recovery()` is false. A standby that sees, in any heartbeat, a member of its group claiming primary with a higher epoch than its own `group_state` follows that primary (its `primary_conninfo` is corrected by a rejoin, section 8). A primary that sees another member claiming primary with a **higher** epoch requests a rejoin (section 8): it is superseded.

**Pause detection:** if the agent's loop observes a gap of more than L between two iterations, every timer is reset and no decision (promotion, removal from the synchronous set, lease grant) is taken for 2L; `serving_allowed = 0` until leases are fresh again.

### 7.3 Leases
- A standby S's **serving lease**: valid until `t + L`, where `t` is the send time (S's clock) of the latest heartbeat of S that the primary answered with `lease_grant = true`. The primary grants it iff S is in the configured synchronous set **and** S's `apply_lsn` is at or beyond the primary's write LSN at the moment S was last added to the set (so S has applied everything acknowledged while it was out). While the lease is valid, `serving_allowed = 1` on S.
- The primary's **serving lease**: valid until `t' + L`, where `t'` is the receipt time of the latest heartbeat from any standby currently in the synchronous set. A primary without any synchronous standby in contact for L stops serving reads and `writes_allowed = 0`.
- Both expire on their own clocks before the other side can act (the standby measures from send, the primary from receipt; promotion happens only after 2L of silence), with no assumption on clock synchronisation.

### 7.4 The synchronous set (primary only)
The set is the group's standbys that are streaming (`pg_stat_replication`) and have sent a heartbeat within L. On every change of the set the agent writes `synchronous_standby_names = 'FIRST n (names…)'` to `$PGDATA/cell.auto.conf` (included from `postgresql.conf`) and sends SIGHUP to the postmaster; if the set is empty it writes `'FIRST 1 (<name of a member>)'` so that no commit is ever acknowledged without a replica (writes block and the serving worker answers `unavailable` by `writes_allowed = 0`). A standby removed from the set loses its lease (not granted any more) and is re-added when it streams again; its lease is granted again only once its `apply_lsn` has reached the write LSN noted at re-adding.

### 7.5 Promotion
A standby promotes itself when: the primary has been silent for 2L; it can see the other standby (heartbeat within L) or the other standby is known dead for more than 2L **and** its own `apply_lsn` is the highest among the group's live standbys (ties broken by member order); and it has been in the synchronous set at its last contact with the primary. It runs `pg_promote(wait := true)`, then in one transaction `UPDATE group_state SET epoch = epoch + 1, primary_name = me`, sets its synchronous set (7.4) and `writes_allowed`, starts the writer workers' work (they are started by PostgreSQL at `BgWorkerStart_RecoveryFinished`), re-renders the map, and begins streaming (7.6). The other standby, seeing the higher epoch, follows it through a rejoin (section 8).

### 7.6 The P and C streams (every primary's agent → every other cell's agent)
On each link, the receiver sends `{p_watermark: last foreign post id it holds from this group, c_watermark: last count sequence}`; the sender replays posts with `post_id > p_watermark` from its `posts` table in batches of 500 (SPI, ordered by `post_id`), then live from the broadcast queue; counts likewise (`like_marks` aggregated by post for posts newer than the receiver's P horizon on first contact, then live). The receiver pushes `foreign_post` (kind 13) and `count` (kind 12) effects into its apply queue. The receiving serving worker keeps P within its byte budget (section 9); the agent also re-syncs when its link to a group's primary changes (a new primary after promotion).

### 7.7 Outbox (6.4) and the map (5.4), re-rendered into the status block on every change.

### 7.8 The pure state machine and its simulator
`agent_sm.c` holds the decisions of 7.2–7.5 as a pure function of (own state, received heartbeats, time) producing actions (grant lease, set sync set, promote, request rejoin, set serving/writes flags). `agent.c` feeds it from sockets and timers and executes its actions. `agent_sm_test` (a standalone program built by `make -C ext sim`) runs seeded random scenarios over three cells with crashes, pauses, disk loss, message delays and drops, checking: never two primaries with the same epoch; a cell with `serving_allowed` has applied every acknowledged write; a resumed paused cell does not serve before 2L; promotion only with a majority.

## 8. The supervisor (`supervisor/supervisor.sh`, PID 1 of the cell container, runs as `postgres`)

```
loop:
  if PGDATA is empty or lacks PG_VERSION:
    if CELL_MEMBER = a and no member of the group answers on 5432: initdb (trust auth), write postgresql.conf (section 8.1), start postgres, apply sql/schema.sql and sql/functions.sql, INSERT group_state(1, 1, CELL_NAME); continue serving
    else: find the group's current primary (the member answering pg_is_in_recovery() = false with the highest epoch in group_state; retry every second), pg_basebackup -R -X stream from it with application_name = CELL_NAME, write standby.signal, start postgres as a standby
  else: start postgres (as it is: primary or standby per the signal file)
  wait for postgres to exit or for a rejoin request (the agent sets rejoin_requested in shared memory and writes $PGDATA/REJOIN; the supervisor polls the file every 200 ms)
  on rejoin: pg_ctl stop -m fast; pg_rewind --target-pgdata=$PGDATA --source-server=<current primary>; on failure wipe PGDATA and pg_basebackup; write standby.signal and primary_conninfo (host = current primary, application_name = CELL_NAME); start postgres
  on exit with PGDATA damaged (PANIC, missing files): wipe PGDATA and go to the empty case
  on any other exit: restart postgres after 1 s
```

### 8.1 postgresql.conf written by the supervisor
`listen_addresses='*'`, `port=5432`, `shared_preload_libraries='cell'`, `wal_level=replica`, `hot_standby=on`, `hot_standby_feedback=on`, `wal_log_hints=on`, `max_wal_senders=10`, `wal_keep_size=1GB`, `synchronous_commit=remote_apply`, `fsync=on`, `shared_buffers=128MB`, `work_mem=8MB`, `max_connections=50`, `checkpoint_timeout=15min`, `max_wal_size=2GB`, `autovacuum_naptime=10s`, `log_min_messages=warning`, `include_if_exists='cell.auto.conf'`, `cell.name/group/member/members/all/k/secret` from the environment (custom GUCs defined by the extension). `pg_hba.conf`: `host all all all trust`, `host replication all all trust`, `local all all trust`.

## 9. The serving memory (Coder 1): contents, apply, rebuild, reads

Private memory of the serving worker; `simplehash` tables keyed by uuid for ids, sorted arrays for adjacency. Contents, with where each fact is used:

| part | contents | source |
|---|---|---|
| users (own shard) | id, handle, display_name, active, version, created_at, deleted_at | `users` |
| handles (own shard) | handle → user_id | `handles` |
| following (own shard users) | per user, sorted active followees; plus every edge's version and updated_at | `follows` |
| posts (own shard authors) | per post: id, author, ts, body, media, live, version, deleted_at, like_count (from like_marks); per author, posts sorted by id | `posts`, `like_marks` |
| liked (own shard users) | per user, sorted active liked post ids; every like's version | `likes` |
| like_marks (own shard posts) | per post, (liker → version, active) | `like_marks` |
| comments (own shard posts) | threads as iteration 1 | `comments` |
| requests (home = this shard) | (actor, key) → action, hash, outcome, result | `request_results` |
| S: profiles (every user) | id → handle, display_name, active, version; handle → id | `s_profiles` |
| S: blocks (every pair) | (lo, hi) → flags, version; per user, sorted blocked peers | `s_blocks` |
| S: tombstones | set of deleted post ids | `s_tombstones` |
| P: foreign posts | per post: id, author, ts, body, media, like_count; per author, sorted by id; total bytes; horizon = smallest retained id (or none while nothing was evicted) | the agent's stream (kind 13), counts (kind 12) |

**P budget:** `cell.p_budget_mb` (GUC, default 128). Bytes = 96 + body + media per post. When over budget, evict the oldest foreign posts (smallest ids) and set `horizon` to the smallest retained id. A tombstone or a profile deactivation removes nothing from P (visibility is evaluated at read time from S).

**Rebuild** (`state_rebuild`): in one transaction (`StartTransactionCommand`, snapshot), `SPI_cursor_open` over each table in the order users, handles, follows, posts, likes, like_marks, blocks(not needed), comments (ordered by depth then id), request_results, s_profiles, s_blocks, s_tombstones, fetching 10,000 rows at a time, applying every row; then P is empty and the agent is asked to resync (`resync_p` flag in the status block). Rebuild also runs on every start of the serving worker. The canonical hash covers everything except P and counts.

**Reads:** iteration 1's algorithms (`IMPLEMENTATION-SPEC.md` 5.6) with these substitutions: the viewer's followees are filtered by S (active, not blocked either way); the sources of the feed merge are the viewer's own posts (local), own-shard followees' posts (local), and foreign followees' posts from P; author handle and display name from S; `like_count` from the local post (own shard) or P (foreign); a post is visible iff not tombstoned, author active (S), no block (S), and (own shard) live. `feed_local(viewer, window_start, below, out)` produces up to 50 candidates and reports `need_scatter` when the merge ran out of P candidates for some foreign authors with `horizon` set and `window_start <= ts(horizon)`; it returns the foreign authors that still have potential older posts and `bound = min(below, horizon)`; the serving worker scatters (5.2) and calls `feed_merge` to merge the gathered candidates with the local ones below `bound`, then `feed_render`. A page that needed a scatter and lacked an answer from some group is rendered with `incomplete = true`. `read_post`, `read_author_posts`, `read_comments`, `read_replies` use only local data (the driver routes them to the author's group); `lookup_user` and `lookup_handle` use S.

Cursors and credentials exactly as iteration 1 (HMAC-SHA256 with the cluster secret; `common/hmac.h`), with the window start and `below` in the feed cursor.

## 10. The driver (Coder 4, Rust; `src/bin/driver.rs`)

- Tokio runtime with **2 worker threads**; hyper HTTP/1.1 server on 7700 for the harness.
- Reads `/secrets/credentials.tsv` (written by the migrator) into a map; learns credentials from `register` answers.
- Keeps one persistent connection to port 7000 of every cell (from the `CELLS` environment: `name:group` list), multiplexed by `req_id`; pings every cell every 100 ms (type 3); a cell is **down** after two missed pongs or a connection error, **up** after one pong with `serving_allowed = 1 && loaded = 1`.
- Pulls the map (type 5) from any up cell every 100 ms (and when a pong reports a newer `map_version`).
- Routing: computes the home group (section 1) from the request; changes and `request_outcome` go to the group's primary (from the map) if up, else to any up member of the group (which forwards); reads go round-robin over the group's up serving members. If no member is up: `{"outcome":"unavailable"}` at once.
- Each request is sent **exactly once**. The cell's answer, whatever it is, is the action's outcome; a connection error or no answer by `deadline_ms` is `unavailable` / `timed_out`. No retries, no caching, no per-user state beyond the credential.
- Encodes the harness request into type 1 (5.1), with `args_hash` for changes, answering `invalid` for a malformed request; passes the response body through; on a `register` answer with a credential, records it.
- `GET /ready`: 200 iff the credentials file is loaded and the map shows every group with a primary that is up and loaded.
- `GET /admin/map`, `GET /admin/sample?users=&posts=` (asks one up cell per group, merges), `POST /admin/verify` (asks every up cell; returns the list), `POST /admin/rebuild`, `GET /admin/stats` (per cell): for the migrator and the tools.

## 11. The migrator (Coder 4, Rust; `src/bin/migrate.rs`)

1. Wait until every group's primary accepts connections and reports two streaming standbys (`pg_stat_replication`), up to 180 s. Apply `sql/schema.sql` and `sql/functions.sql` on every primary.
2. Refuse unless every table of every group is empty (exit 2).
3. Verify the manifest's hashes and counts while streaming (exit 3 on mismatch), as iteration 1.
4. `COPY … FROM STDIN` into each group's primary, routing every row by section 4: `users` by `shard(id)` (also every user into every group's `s_profiles`: `(id, handle, display_name, state = 'ACTIVE', version)`); `handles` by `shard(handle)`, with the registration outcome rows into that group's `request_results` as iteration 1; `follows` by `shard(follower_id)`; `posts` by `shard(author_id)`, and every `DELETED` post into every group's `s_tombstones`; `likes` by `shard(user_id)` and, as `like_marks(post_author_id, post_id, user_id, active, edge_version)`, by `shard(post_author_id)`; `blocks` into every group's `s_blocks` and into `blocks` of the group of the lower id; `comments` by `shard(post_author_id)`; `request_results` translated as iteration 1, routed to the home: by actor for `follow, like, block, profile, account, post, create-post`; by the post's author for `comment-create` (the body's `post_id` → author from a map built while loading posts) and `comment` (the key's comment id → `post_author_id` from a map built while loading comments); registration rows by `shard(handle)`. One connection per group, tables loaded in parallel across groups.
5. `INSERT group_state` is done by the supervisor; the migrator does not touch it. `ANALYZE` on every primary.
6. Credentials: `/secrets/credentials.tsv` from `CLUSTER_SECRET` (HMAC as iteration 1).
7. `POST /admin/rebuild` on every cell through the driver's admin endpoint if the driver is up, else directly by the admin protocol to every cell (port 7000); wait until every cell reports `loaded` and the state counts of each primary equal the rows it was given (exit 4 on mismatch); wait until every cell's P reports caught up (`stats.p_caught_up`).
8. With `--reference <conninfo>`: also load the whole export into the reference database with `sql/reference_schema.sql` exactly as iteration 1's migrator did (single database), for the oracle.

## 12. Tools, tests and evidence (Coder 4, with everyone's unit tests)

- `check smoke` (iteration 1's scenario through the driver, unchanged in substance; `request_outcome` now checked for the `{outcome, result}` shape).
- `check probe` (iteration 1's open-loop probe; targets from `/admin/sample`).
- `check oracle`: reference SQL on the `reference` database against the cluster's answers through the driver, on a freshly migrated, quiescent cluster.
- `check faultwrite` (keyed writes; unchanged).
- `POST /admin/verify` after the smoke and after a probe: every cell `equal`. Decided in step 2: `verify` must not need a second full State at the series' memory (drop P first and free the rebuilt state at once, or hash the tables in canonical order without a second State).
- `make -C ext sim`: the agent simulator.
- `tests/faults.sh`: (1) SIGKILL the primary of group 1 during a 1× probe plus keyed writes: promotion, keyed writes resolved after return (`docker compose start`), `verify` equal on every cell; (2) `docker pause` a standby for 10 s, then `unpause`: writes continue after ≤ L, the standby stops serving by itself (pong `serving_allowed = 0`), rejoins; (3) `docker pause` the primary for 10 s, then `unpause`: promotion, the old primary rejoins as a standby; (4) stop a standby, remove its volume, start it: bootstrap by `pg_basebackup`, rejoins and serves.
- `scripts/gen-compose.sh 3` and `12` produce stacks that pass `check smoke`.

## 13. Build

`Dockerfile.cell`: stage 1 `FROM postgres:18.3@<digest>` + `apt-get install postgresql-server-dev-18 gcc make libc6-dev` + `make -C ext`; stage 2 `FROM postgres:18.3@<digest>` + the `.so` into `$(pg_config --pkglibdir)` + `supervisor/`, `sql/` into `/app` + `USER postgres` + `ENTRYPOINT ["/app/supervisor/supervisor.sh"]`. Image `synth-public-e2-i02-cell`. The Rust image as iteration 1 (`synth-public-e2-i02-app`). `make build` builds both; `make up` = `docker compose up -d` (cells); `make migrate`, `make driver`, `make smoke`, `make probe`, `make oracle` (brings up `reference` under profile `test`), `make verify`, `make faults`, `make down`, `make clean`. `scripts/dev.sh` as before for the Rust tools; the extension is rebuilt only by the image build (no host toolchain).

## 14. Who builds what, and the order

| Coder | files | first deliverable (so others can integrate) |
|---|---|---|
| 1 | `ext/cell.h` (completing the skeleton), `shmem.c`, `rmgr.c`, `state.c/h`, `reads.c`, `util.c`, unit tests as a standalone `ext/state_test` program (random graphs vs naive, apply idempotence, cursors, hmac, json) | `cell.h` APIs and `state_apply`/`state_rebuild`/read functions compiling, within the first hour |
| 2 | `server.c`, `writer.c`, `sql/schema.sql`, `sql/functions.sql` (adapting iteration 1's), the forward/scatter/exists paths, admin ops | a serving worker that answers `read_post` and `create_post` end to end on one cell |
| 3 | `agent.c`, `agent_sm.c/h`, the simulator, `supervisor/supervisor.sh` | three cells forming a group with the primary's synchronous set managed and the map served |
| 4 | `Dockerfile.cell`, `scripts/gen-compose.sh`, `compose.yaml`, `Makefile`, `src/bin/driver.rs`, `src/bin/migrate.rs`, `src/bin/check.rs` + subcommands, `tests/*.sh`, `sql/reference_schema.sql` | the cell image building and N = 3 starting; the driver routing to cells |

Designer owns `cell.h`'s first version (the fixed interfaces), integration, and every commit to `main`-line history on `iteration-2`. Coders commit their own files with clear messages (no history rewriting, no remotes); Designer merges conflicts.

Acceptance for step 3: `make build && make up && make migrate && make driver` with `/ready` 200 within five minutes of `migrate` starting on the sample export at N = 6; `check smoke` passes; `check oracle` 0 differences; `/admin/verify` equal on every cell after the smoke and after a 30 s 1× probe; `tests/faults.sh` scenarios 1–4 recover by themselves; N = 3 and N = 12 stacks pass the smoke; `request_outcome` has the corrected shape.
