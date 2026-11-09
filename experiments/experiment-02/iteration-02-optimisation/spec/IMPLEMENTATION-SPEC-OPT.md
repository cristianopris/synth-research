# Implementation specification, optimisation round: iteration 2 made to meet every goal

For the coding subagent. Read `README.md` ("Optimisation round"), `FUNCTIONAL-SPEC.md`, `USER-ACTIONS.md`, `BENCHMARKS.md`, `RESULTS-ITERATION-2.md`, `IMPLEMENTATION-SPEC-2.md` (the system as built) and `LOG.md` ("Optimisation round": the plan this spec details). Everything the coordinator measures is listed in section 1; everything that failed is explained in section 2; what you must build is in sections 3 (binding) and 4 (recommended details); section 5 is the work by file, section 6 the evidence you must produce, section 7 the order of work.

**Architecture versus details.** Section 3 is binding: build it as written. Section 4 is how I would build it: you may change any of it when you have a reason, and you record every deviation (what, why) in `LOG.md` under your build report. If something in section 3 cannot be built as specified, stop and report instead of building something else.

**Already done** (commits `e2-checkpoint-096`, `e2-checkpoint-098`): the plan in `LOG.md`; an **uncompiled, untested draft** of the load tool `check bench` (`src/bin/check/bench.rs`, wired into `src/bin/check.rs`) and of the CPU sampler `scripts/cpu.sh`. Finish them first (section 7, step 0): they are how you measure.

## 1. The goals (what the coordinator measures)

From `FUNCTIONAL-SPEC.md` section 6 and `BENCHMARKS.md`. Latency is end to end at the coordinator's load generator through our driver, from each action's *scheduled* time (queueing anywhere counts), with a harness floor of p95 ≈ 0.2 ms included in the 1 ms. Load runs: 30 s warm-up, 120 s measurement, 30 s drain, Poisson arrivals at the spec's mix (1× = 276.6 actions/s: feed first page 160/s, next page 40/s, post 2/s, like/unlike 50/s (20% of targets among the 100 most-liked posts), follow/unfollow 2/s, block/unblock 0.5/s, comment 2/s, delete post 0.1/s, read post 10/s, author's posts 10/s). Every run starts from freshly migrated data.

| Measure | Goal |
|---|---|
| Every read kind (first feed page, next feed page, a post, an author's posts), p95 latency, each kind separately | ≤ 1 ms |
| Post, p95 latency until acknowledged | ≤ 100 ms |
| New post visible in every follower's feed, p99 | ≤ 5 s |
| Like count visible to others, p99 | ≤ 2 s |
| Errors of any kind (`overloaded`, `unavailable`, `timed_out`) | < 0.5% of actions |
| Partial or incomplete feed pages | < 0.5% of pages (nothing failing) |
| Visibility and correctness (sections 2-4 of the functional spec), checked by the coordinator's model of every recorded answer | no violation |
| Migration (migrator start to driver `/ready` 200) | ≤ 5 min per 1× of data |

**A. Main runs, default deployment (committed `compose.yaml`: 6 cells × 0.825 CPU / 1,056 MiB), 1× data, at 4× and at 8× load.** Each: migrate; nothing lost (1,000 sampled users compared with the export); the load run; the correctness check; **rolling faults**; the correctness check of the fault run; the acceptance scenarios (register, lookup, display_name, follow_list, follow_paging, post_read, delete_post, not_found_equals_not_visible, likes, comments, depth_limit, delete_comment, comments_on_hidden_posts, blocks, feed_paging, paging_after_follow_change, request_outcomes, account_deletion, own_actions_in_feed, others_changes_arrive).

**Rolling faults** (a load run at the same multiplier: 10 s warm-up, 7 × 25 + 35 s of measurement, 15 s drain): every serving container is hit once, in random order, the first fault 20 s into the measurement, then one every 25 s; the kinds rotate: kill (`docker kill -s KILL`), pause (`docker pause`), wipe (the container's data volume emptied while the container keeps running); 8 s after a kill or pause the coordinator starts or unpauses the container; a wiped container is never touched again; a last fault kills one random container, which stays down to the end. Judged per fault, in windows:
- **first second** after the fault: anything may fail;
- **down** (from 1 s after the fault until the restore): errors < 0.5% of the actions in the window, no violations;
- **after rejoin** (the 12 s after the restore): errors < 0.5%, no violations, **read p95 ≤ 1 ms**;
- after the part left down: errors < 0.5%;
- at the end the last part is restored and `/ready` must answer 200 again.

**B. Load series: 3, 6 and 12 cells × 0.4125 CPU / 528 MiB, 1× data, no faults.** Per size, load runs at 4×, 8×, 12×, 16×, 24× (each freshly migrated), stopping at the first multiplier where a goal is missed; the highest multiplier at which every goal holds should grow roughly in proportion to the number of cells.

**C. Data series: 0.4125 CPU / 528 MiB per cell, 8× load, no faults: 2× data on 6 cells, 4× data on 12 cells.** Every count of the Data table multiplied (2×: 100,040 users, 500,120 posts, 5.0 M follows, 1.0 M likes, 50 k comments, 10 k blocks), same distributions. Migrate (≤ 5 min per 1× of data), nothing lost, load, correctness. All goals apply.

**Budget check:** the sum over the serving containers of `cpu_quota / cpu_period` and `mem_limit` must be within 4.95 CPU / 6,336 MiB; the driver 1.0 CPU / 1 GiB. `scripts/gen-compose.sh` under `NODES=n CPUS=c MEM=m` generates the series' deployments; without that environment the committed `compose.yaml` is used.

## 2. What failed and why (the facts behind every item of section 3)

Numbers from `RESULTS-ITERATION-2.md`; causes from the code.

1. **`post_missing_from_feed` after every state load.** Every burst starts within 0.1 s of a cell logging `cell serving: state loaded` followed by `agent: the serving worker asked for a new P sync`. `server.c::do_rebuild` sets `loaded = 1` (the pong byte, `cell_status->loaded`, the map) as soon as the cell's own tables are in memory; P (the other groups' posts, kind 13) is empty until the agent's sync finishes, yet the driver and the forwarding cells already route feed reads there. 4× load: five bursts (0.5-1.6 s each, up to 18 of 50 posts missing); 8×: 2,256 violations.
2. **A like count went back to an earlier value** (post `[entity]`: 1 → 0 by an acknowledged unlike → 1 again a minute later). Kind-12 count effects carry no version; `st_apply_count` sets `like_count = count` unconditionally for foreign posts; a stale count from any path (a full P sync's `like_marks` aggregate computed from an older snapshot, a batch behind another path, a cell rebuilt from tables) overwrites a newer one. Like-count lag to others reached 153 s / 82 s with 13 / 650 samples over 2 s.
3. **A wiped primary keeps acknowledging.** `cell1a` wiped at 4×: PostgreSQL aborted 5.9 s later, promotion at +6.3 s, 319 errors in seconds 5-6 (4.03% of the down window). `cell2a` wiped at 8×: it stayed primary for 41 s (every change `unavailable`: `could not access status of transaction 0`), until the postmaster's once-a-minute `postmaster.pid` check (`performing immediate shutdown because data directory lock file is invalid`); 11.9% errors in that window and the following faults polluted. Nothing checks for the data directory's disappearance.
4. **Primary kill: failover ≈ 1 s.** `cell2a` killed at 4×: `candidate (primary silent 609 ms)` at +684 ms, `promotion complete` at +945 ms: 71 errors (0.89%) in the second second. L = 300 ms, promotion after 2L of silence, the driver pings every 100 ms with 250 ms staleness.
5. **Rejoin after a pause: 260 `timed_out` changes in 3 s.** `cell1b` (standby) unpaused at elapsed:0.000000s was restarted and rewound (`pg_rewind done` elapsed:4.550000s, i.e. a rejoin was requested although a paused standby only has to keep streaming); on `starting postgres (standby)` it was put back into `synchronous_standby_names` while still replaying its backlog, so every commit waited for it (`FIRST 2`) and timed out until it caught up. After-rejoin window: 1.95% errors.
6. **Read p95 2.2 ms in the after-rejoin windows at 8×** (kill of `cell1c`, pause of `cell1b`, both standbys). On every rejoin each primary's agent streams its whole `posts` table (`stream to cell1b is live (54256316 bytes of posts sent)`) through SPI chunks and the rejoined cell applies them; the driver routes a third of the group's reads to the primary meanwhile. `on_p_batch` drops a batch when the apply queue holds > 32 entries (`rsrc[g].lost = true`) and restarts the whole sync later.
7. **Load series: the primaries saturate.** 3 cells at 8×: each primary at 0.355 of 0.4125 cores, 93% of CFS periods throttled, reads p95 6.7-7.4 ms, post p95 721 ms, 0.96% errors. 6 cells at 8×: primaries 0.32-0.33 (43-48% throttled), reads p95 2 ms (p99 ≈ 10 ms). 12 cells at 8×: 0.28 (25-27%), reads p95 1.7-2.2 ms. Per change the writer runs a PL/pgSQL function through SPI (5-8 statements each, plus `RETURN QUERY` tuplestores); `w_like` and `w_apply_like_mark` count the post's active marks with `count(*)` over the primary key (thousands of heap fetches for the 100 most-liked posts, which receive 20% of the likes); the agent runs three SPI queries every 20 ms (`collect_facts`) and `count(*)` for marks whose batch carried no count; every outbox row is applied in its own transaction with its own `remote_apply` commit; reads routed to a throttled primary queue behind its writers.
8. **Data series: OOM at 2× data on 528 MiB.** The serving worker's state (300-345 MB anonymous) plus 150-170 MB of shared memory (`shared_buffers = 128MB`, a 32 MiB apply ring, an 8 MiB broadcast ring) plus twelve writer backends, the agent and the rest exceed the cgroup; the kernel killed `postgres` within a second of `state loaded`, repeatedly. `State` keeps a separate `cntmap` hash (a like count per post) beside `Post.like_count`.
9. **At 8× in the default deployment the reads are already close to the limit** (first feed page p95 0.84 ms, p99 1.94 ms; 0.48 ms at 4×): the primaries carry a third of the reads on top of all writes.

## 3. Architecture (binding)

The architecture of iteration 2 stays exactly as `README.md` fixes it. Within it, the following are binding for this round.

### A1. Like counts are versioned and maintained in O(1)

- Each group holds a table `post_counts(post_id uuid PRIMARY KEY, post_author_id uuid NOT NULL, like_count int NOT NULL, count_version bigint NOT NULL)` for the posts of its own authors. A row exists once a like mark of the post first changed (migration: for every post with at least one active like, `(count, 1)`); a missing row means count 0, version 0.
- The transaction that changes a like mark of a local post (the like of a local post in the actor's group, or the application of a delivered `like_mark`) updates the row in the same transaction: `like_count += +1 / -1` according to the flip of the mark's `active` flag (absent mark = inactive; a mark is only changed when the delivered `edge_version` is newer), `count_version += 1`. No `count(*)` anywhere on the write path.
- The effect kinds carry the version. New field layouts (little-endian, as section 3.1 of `IMPLEMENTATION-SPEC-2.md`):
  - kind 12 `count`: `uuid post_author, uuid post_id, u32 like_count, u64 count_version`;
  - kind 4 `post` and kind 13 `foreign_post`: the existing fields, then `u32 like_count, u64 count_version` (a `post` effect written by `create_post` carries `0, 0`).
- The serving memory applies a count to a post (own or foreign) only if `count_version` is newer than the post's; the count of an own post comes from `post_counts` (rebuild) and from kind-12 effects (live), never from counting marks; marks are kept only for `viewer_liked` on author-served reads and for the canonical hash. The `cntmap` hash is removed. A count for a post that is not in memory is dropped (the post's own effect or sync carries its count).
- The P streams send `(like_count, count_version)` with every foreign post (full and incremental syncs read `posts LEFT JOIN post_counts`) and versioned kind-12 effects live; the count ring keeps versions. No aggregation of `like_marks` anywhere.
- The canonical hash (`state_hash`) and the streamed table hash (`state_rebuild_hash`) gain a `post_counts` section: rows `(post_id, like_count, count_version)` of own posts with `count_version > 0`, sorted by `post_id`.
- The migrator loads `post_counts` (computed from `likes.tsv`, active rows, routed by the post author's shard).

### A2. A cell serves reads only with P in place

- `serving`, wherever it is reported (the pong byte, the heartbeat, the cluster map, `cell_status->serving_allowed` as read by `server.c`), means: the lease is valid **and** `p_ready`. `p_ready` is a sticky flag in `ClusterStatus`: set when every other group's P sync has completed at least once since the last rebuild or `resync_p`; cleared by a rebuild or `resync_p`; **not** cleared when a source group loses its primary (the posts already held stay valid; only freshness pauses). The live flag `p_caught_up` (every stream currently caught up) stays for the migrator and `stats`. K = 1: `p_ready` is always set.
- `loaded` keeps meaning "the cell's own state is in memory".
- Consequently a cell that has just rebuilt never answers a feed, a scatter or an `exists` request before P is complete; changes do not need P and are accepted by a primary as soon as `loaded` (likes on unknown foreign posts take the `exists` RPC, as today).
- A P or count batch is **never dropped** by the receiving agent: when the apply queue is deep, the agent stops reading from that link (TCP back-pressure) until the queue drains; a sync restarts only when the link is lost.

### A3. The loss of a data directory is detected within a tick

- The agent checks `$PGDATA/global/pg_control` (existence) every tick. When it is gone: `serving_allowed = 0`, `writes_allowed = 0` at once; its heartbeats carry `dying = 1` from then on; a primary's standbys treat a `dying` heartbeat as 2L of silence (election at once, no wait); a standby's primary drops it from the synchronous set at once.
- The supervisor checks `pgdata_ok` in its poll loop while PostgreSQL runs; when the directory is gone it kills PostgreSQL (`SIGKILL`, then waits for the children), wipes what is left and bootstraps from the group's current primary (`pg_basebackup`), as today's bootstrap does. The whole reaction (detection to the group serving without the cell) must complete within 1 s of the wipe.

### A4. Failover within one second, no restart for a paused standby

- Lease L = 150 ms, heartbeats every 25 ms; a standby becomes a candidate after 2L of silence from the primary; the vote's binding window V = 8L. A closed agent link from the group's primary (EOF or reset, not a timeout) counts as silence from that moment.
- Writes of a group resume within 1 s of its primary's death (kill, pause or wipe) and reads of the group within 1 s; errors are confined to the first second.
- The synchronous set of a primary contains a standby only while it is streaming **and** its apply position is within `CELL_SYNC_LAG_BYTES` (detail: 1 MiB) of the primary's write position, or it has been in the set and has not fallen behind by more than that bound; a standby that falls behind is removed (it loses its lease, reads move to the others) and re-added when it has caught up. A standby is never added to the set while it is replaying a backlog.
- A standby that resumes from `docker pause` keeps its PostgreSQL running and catches up by streaming from the primary it was following; it is restarted and rewound only if it cannot stream (its upstream is no longer the primary and the timeline cannot be followed by streaming). Only a superseded primary (one that was primary at a lower epoch than the group's current primary) is rewound.
- A crashed primary is rewound **before** PostgreSQL starts when a peer already answers as primary with a higher epoch than the one this cell last knew (the supervisor: single-user crash recovery, `pg_rewind`, `standby.signal`, `primary_conninfo`, start as a standby). One PostgreSQL start per rejoin, not two.
- The WAL a rejoin must scan is bounded: checkpoints every minute (detail D7) and `full_page_writes = off` with `wal_log_hints = on` (section 4, D7, with the argument why this is safe here).
- The driver pings every 25 ms and marks a cell down after three missed pongs (75 ms); it sends **reads to standbys** (round robin over the up standbys of the group) and to the primary only while fewer than two standbys are up; changes and `request_outcome` to the primary as today.

### A5. The hot write path runs in C without SPI, the planner or PL/pgSQL

- These operations are implemented in the writer as direct heap and index operations (section 4, D5): `like`, `unlike`, `follow`, `unfollow`, `create_post`, `comment`, `reply`, the lookup and insert of `request_results`, and the application of outbox deliveries (`s_profile`, `s_block`, `s_tombstone`, `like_mark`, `create_user`). The rare changes (`register`, `change_display_name`, `delete_account`, `block`, `unblock`, `delete_post`, `delete_comment`) may stay PL/pgSQL through SPI, adapted to A1 where they touch counts (they do not).
- The rows written, their timestamps (milliseconds), versions, result JSON and recorded outcomes are **identical** to what the PL/pgSQL functions in `sql/functions.sql` produce (they remain the reference semantics for the oracle and for `request_results`); the effect batches are identical except for A1's new fields. The functions stay in `sql/functions.sql` (the reference database and the rare operations use them).
- Concurrency: the same per-key serialisation as today (an advisory lock on `(actor, key)` for the request, taken before the snapshot) and a per-post advisory lock around the `post_counts` update, so that two concurrent likes of one post never fail on a concurrent update.
- An outbox delivery batch is applied in **one** transaction: the sending agent batches pending rows per target group (up to 32 rows / 256 KB per frame), the receiving agent hands the whole batch to one application slot, the writer applies every item (idempotently, version-ordered, as today), emits one effect record and commits once, and the agent acknowledges every seq of the batch.

### A6. Memory fits the data series

- Per cell: `shared_buffers = 32MB`, `max_connections = 20`, the apply ring 8 MiB, the broadcast ring 2 MiB, `CELL_WRITERS = 8` (slots 0-5 for client changes, 6-7 for outbox applications).
- The P budget is derived from the cell's memory limit by `scripts/gen-compose.sh` (`CELL_P_BUDGET_MB`, already read by the supervisor): 64 MiB at `MEM ≤ 700`, 160 MiB otherwise (the committed `compose.yaml` is regenerated with it).
- The serving worker holds no second copy of any count or post (`cntmap` gone, A1); its rebuild runs in bounded transient memory (no whole-table materialisation).
- The target, to be demonstrated (section 6): a cell of 528 MiB holding the share of **4× data on 12 cells** (≈ 50,000 users, 250,000 own posts, 2.5 M follows, 500,000 likes and marks, S profiles of 200,000 users, P at 64 MiB) stays below its limit after migration and under 8× load, with no OOM kill, and the same for 2× data on 6 cells (the same per-group share with S of 100,000 users).

### A7. The agent's steady state costs almost nothing

- The agent's tick reads its facts from shared memory, not from SPI: role, LSNs, the WAL receiver's state, the WAL senders' states and positions, the settings in force (D6). SPI remains only for the rare actions (`group_state`, `pg_promote`, the outbox table, the stream chunks).

### A8. Nothing else changes in the contracts

- The driver ↔ cell protocol (frame types, request and response payloads, the pong) is unchanged; only the semantics of the pong's `serving` byte change (A2). The agent ↔ agent protocol may change freely (all cells run one image).
- The migrator's input, the driver's HTTP interface, the shard function, the home of every change, the cursors and credentials, the tables the oracle compares (`sql/reference*.sql`) are unchanged. `post_counts` is a new table of every group (A1).

## 4. Details (recommended; change with a recorded reason)

### D0. Tools

- **`check bench`** (`src/bin/check/bench.rs`, draft): finish it so that it compiles and runs: `check bench --driver http://driver:7700 --seconds 60 --warmup 10 --multiplier 4 [--conns 128] [--per-second] [--seed N]`. It samples targets from `/admin/sample`, weights 20% of first-page feed reads by follow count (`list_following` paging of 400 sampled users), takes the 100 most-liked of 1,500 sampled posts as the hot set, builds a Poisson schedule per kind, dispatches from one busy-polling thread to a pool of blocking keep-alive HTTP/1.1 connections (one OS thread each), and reports per kind: n, ok, overloaded/unavailable/timed_out/other, partial+incomplete pages, p50/p95/p99/max from the scheduled time; the dispatch lateness (p95, max, seconds with > 5% late by > 2 ms, the coordinator's validity rule); with `--per-second` one line per second (n, errors by kind, read p95/p99, change p95) for fault runs. Run it from a container on the compose network with 2 CPUs: add a Makefile target `bench` like `probe` (`scripts/run-check.sh bench …`; `run-check.sh` uses `docker compose run --rm --no-deps driver check …`, which inherits the driver service's `cpus: 1.0`: pass `--cpus 2` for the bench, e.g. with `docker compose run --rm --no-deps --cpus 2`, or a `bench` service in the harness profile with `cpus: 2.0`). Its latencies include the HTTP hop to the driver, as the coordinator's do.
- **`scripts/cpu.sh SECONDS [cells…]`** (draft): per-process CPU in cores by PostgreSQL process title and the CFS throttling share, from `/proc` and `/sys/fs/cgroup/cpu.stat` inside each cell. Make it work (the postgres image has `sh`, `awk`, `tr`, `cut`; no `ps`).
- **`tests/faultbench.sh`** (new): on a migrated stack: start `check bench` at a multiplier for 60 s with `--per-second` in the background; at +20 s apply one fault to a named cell (`kill` / `pause` / `wipe`, the wipe as the coordinator does it: empty the data directory while the container runs, e.g. `docker exec CELL sh -c 'rm -rf /var/lib/postgresql/18/docker/* /var/lib/postgresql/18/docker/.[!.]*'`); at +28 s restore (`docker start` / `docker unpause`; nothing for a wipe); print the bench's per-second table and the cell logs around the fault. This is your fault evidence (section 6).
- The existing tools stay: `check smoke`, `check probe`, `check oracle` (`make oracle`), `check faultwrite`, `tests/faults.sh`, `tests/smoke.sh`, `/admin/verify` (`make verify`), `ext/state_test` (`scripts/pgxs.sh state_test`), `ext/agent_sm_test` (`scripts/pgxs.sh sim`), `ext/c1test/run.sh` and `ext/c1test/mem.sh`, `ext/tools/*` (Coder 2's e2e scenarios with a stand-in agent). Update whatever your changes break (effect fields, `post_counts`, the SM's new inputs).

### D1. Counts (A1)

- `sql/schema.sql`: the table above, `WITH (fillfactor = 50)` (HOT updates), `ALTER TABLE post_counts SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 500)`. Keep `like_marks` and its indexes.
- `state.h`: `Post` gains `uint32 count_version` (saturating, like the other 32-bit versions; a version that reached the saturation value is treated as always newer than itself — in practice unreachable). `st_apply_count(s, author, post, count, version)`: find the post (own or foreign); if none, return; if `version > p->count_version` (or `p->count_version == 0`), set both. `st_apply_post` / `st_apply_foreign_post` take the two new fields and apply them by the same rule after creating or updating the post. `st_apply_mark` no longer touches `like_count`. Remove `cntmap`, `cnt_get`, the `FOREIGN_CNT` flag and the count section of `st_drop_p`. `state_like_counts` (admin) renders `Post.like_count`.
- Rebuild: after `posts`, `SELECT post_id, like_count, count_version FROM post_counts` → `st_apply_count`; count check includes `post_counts`. `state_rebuild_hash`: the same rows via `ORDER BY post_id`. `state_hash`: the section after `likes` (see the order in `state_hash`; put `post_counts` right after `posts` in both functions, with `hw_coll(h, "post_counts", n)`).
- `writer.c`: `e_count(b, cnt, author, post, n, version)`; `e_post`/`e_foreign` with the two fields; `copy_kinds` is unchanged (it copies raw bodies). The kind-12 effects go into the **WAL batch** as well (standbys' memory gets the own posts' counts through redo) and into the broadcast batch.
- `agent.c`: `stream_chunk` queries `posts p LEFT JOIN post_counts c ON c.post_id = p.post_id` and writes `COALESCE(c.like_count, 0)`, `COALESCE(c.count_version, 0)` into each kind-13 effect; the second query (the `like_marks` aggregate) and `count_marks()` are deleted; `CRingEnt` gains `version`; `bcast_one` forwards kind-12 effects as they are (they carry the version) and copies kind-4 bodies into kind-13 unchanged (the layouts are identical).
- `state_test.c`: the model computes counts from likes and emits a kind-12 effect with an incrementing per-post version after every mark change, exactly as the writer does; the invariant "like_count of a local post equals its active marks" becomes "equals the latest count effect applied".
- Migrator: while streaming `likes.tsv`, `HashMap<post_id, (author, n_active)>`; after it, COPY `post_counts(post_id, post_author_id, like_count, count_version)` rows `(post, author, n, 1)` for `n > 0` into the post author's group; `GROUP_TABLES` and the count checks gain `post_counts` (expected rows per group = posts of that group with at least one active like).

### D2. Serving only with P (A2)

- `ClusterStatus`: add `uint8 p_ready`. The agent sets it in `streams_receiver_tick` when every other group's `caught_up` has been true at least once since the flag was cleared; `resync_p` (set by `state_rebuild`/`do_rebuild`/the admin command) clears it before the agent re-requests the syncs. `publish_status` writes `serving_allowed = o->serving && (cell_k == 1 || p_ready)` and the heartbeat's `serving` uses the same. `server.c::serving_ok()` is then unchanged; the pong's `serving` byte is `serving_ok()`.
- `render_map` (self): `serving = last_out.serving && p_ready`; peers: from their heartbeats.
- Back-pressure: in the agent, when `queue_depth(Q_APPLY) > 64`, do not call `recv` on links whose peer is a source primary (leave their events out of the wait set, or `ModifyWaitEvent` to 0 readable), re-enable when the depth is < 16. Delete the `lost` paths of `on_p_batch`/`on_c_batch` (keep `lost` only for a link loss).
- The migrator's step 7 waits for `loaded`, the counts and `p_caught_up` as today; `/ready` is unchanged (it needs the primaries `up` = serving and loaded).

### D3. Wipe detection (A3)

- Agent: `access(DataDir "/global/pg_control", F_OK) != 0` on any tick → `own.wiped = true` (new `SmOwn` field); `sm_tick`: a wiped cell claims role unknown, serving 0, writes 0, wants an empty synchronous set (it cannot write `cell.auto.conf` any more: do not try) and sets `hb->dying = 1` in every heartbeat (heartbeat version 2: append `u8 dying` to the wire format; bump the version byte and refuse version 1). `sm_on_hb` with `dying`: for a primary → `last_primary_rx = now - 2L` and the peer's `last_rx = now - L - 1` (dead for every purpose, `lease_until = 0`); for a standby (seen by the primary) → `acked_send = 0`, `lease_view_until = 0`, `in_cfg = false` (removable at once). Election then proceeds as for a silent primary (the other standby also sees `dying`, so it votes without delay).
- Supervisor: in the `while kill -0 "$PG_PID"` loop, `pgdata_ok || { kill -KILL "$PG_PID"; wait; sleep 0.3; wipe; continue 2; }` (then the outer loop bootstraps). `damaged` stays for the exit path.
- Note the wiped primary's writers may still be inside commits: those commits either replicate (fine: the data is on the standbys) or fail; no new change is accepted after `writes_allowed = 0`.

### D4. Failover timing and the synchronous set (A4)

- `cell.h`: `CELL_LEASE_MS 150`, `CELL_HEARTBEAT_MS 25`; `agent.c`: `sp.slack = 30`, `sp.vote_ms = 8 * CELL_LEASE_MS`, `TICK_MS 10`, `FACTS_MS 20` (facts from shared memory, D6). Re-run `scripts/pgxs.sh sim` after every SM change; the invariants must hold.
- Link loss: `agent.c::conn_close` of the incoming connection from, or the outgoing connection to, a group member → `sm_on_link_lost(&sm, midx, now)`: if that member is the believed primary, `last_primary_rx = min(last_primary_rx, now - 2L)` and the peer's `last_rx = now - L - 1`; the simulator gets a "link lost" event for crashes (a crash closes the links; a pause does not).
- Promotion: `pg_promote(false)` as today; the agent's facts tick right after (`force_facts_at`), every 5 ms until `in_recovery` is false.
- Synchronous set (in `agent_sm.c::primary_tick`): `want_in[i] = follows[i] && stream[i] && lag_ok[i]` where `lag_ok[i] = (o->write_lsn - q->hb.apply_lsn) <= CELL_SYNC_LAG_BYTES` (1 MiB); a member in the set whose lag exceeds `4 * CELL_SYNC_LAG_BYTES` for longer than L is removed (it is not granted a lease while lagging anyway: the grant already requires `apply_lsn >= w_add`). Keep the existing rule that a removed member's lease must have expired (`lease_view_until`) before removal.
- Standby pause: find why a resumed standby requested a rejoin in the 4× run (`standby_tick`: the `not_recv_since` path requests a rejoin after 8 s without `receiving`; the `stale` path; `follow` when `o->upstream != p`), test it with `tests/faultbench.sh pause <standby>` and remove the cause; the expected behaviour after unpause: the WAL receiver keeps its connection (or reconnects by itself: `wal_retrieve_retry_interval = 100ms`), the backlog is replayed, the agent re-adds the member to the set when the lag is small, grants the lease, and the cell serves again within a few seconds; `rejoin` must not be requested. A standby that has lost its upstream for good (the primary changed while it was paused) follows the new primary by `primary_conninfo` + SIGHUP (`follow`) without a restart; PostgreSQL follows a timeline switch while streaming (`recovery_target_timeline = latest`, the default) as long as the standby's WAL is not ahead of the new primary's, which the election guarantees (the candidate had the highest flush LSN).
- Superseded primary: as today (`rejoin` → the supervisor's `pg_rewind`).
- Supervisor, start of a cell that was primary (no `standby.signal`): `find_primary` (a peer that is not in recovery, highest `group_state.epoch`); if found and its epoch is greater than this cell's last known epoch (`cell-promoted` in the state directory, else 1 … the agent should persist the epoch it serves under on every change: write `cell-epoch` in `state_dir` from `publish_status` when it changes), then: `postgres --single` crash recovery, `pg_rewind --source-server=…`, `standby.signal`, `write_cell_auto "FIRST 1 (cell_none)" "$(conninfo_for "$src")"`, start. Otherwise start as it was.
- Driver (`src/bin/driver.rs`): `PING_EVERY = 25 ms`, `PONG_STALE_MS = 75`; `pick(shard, Kind::Read)`: the up members whose name is not the map's primary of the group, round robin; if fewer than two, the up members including the primary. `MapState` keeps the primary per group (it does); nothing else changes. The driver's unit tests (`token-c132c1d24b4ee5710014`) are adapted: reads rotate over the two standbys only.

### D5. The C write path (A5)

Model each operation on its PL/pgSQL function (`sql/functions.sql`) step by step; the effects and outbox rows are built exactly as `writer.c` builds them today from the function's columns. One transaction per change; `SET LOCAL`-free (the statement timeout is already armed with `enable_timeout_after`). Reference on the server APIs (PostgreSQL 18 headers in the pgdev image, `/usr/include/postgresql/18/server`):

- **Relations and indexes.** Resolve OIDs once per writer process inside a transaction (`RangeVarGetRelid(makeRangeVar(NULL, "likes", -1), AccessShareLock, false)` and the index names: `likes_pkey`, `like_marks_pkey`, `post_counts_pkey`, `request_results_pkey`, `follows_pkey`, `posts_pkey`, `posts_by_id`, `comments_pkey`, `comments_by_post`, `users_pkey`, `s_profiles_pkey`, `s_tombstones_pkey`, `s_blocks_pkey`); per transaction `table_open(oid, RowExclusiveLock)` / `table_close(rel, NoLock)` (the lock is released at commit). Attribute numbers are fixed by `schema.sql`; use `TupleDescAttr`/`heap_getattr` by number.
- **Point lookups by primary key**: `index_open(idxoid, AccessShareLock)`, `ScanKeyInit(&key, attno_in_index, BTEqualStrategyNumber, F_UUID_EQ (fmgroids.h) or F_TEXTEQ, datum)`, `IndexScanDesc sc = index_beginscan(rel, idx, snapshot, NULL, nkeys, 0)`, `index_rescan(sc, keys, nkeys, NULL, 0)`, `TupleTableSlot *slot = table_slot_create(rel, NULL)`, `index_getnext_slot(sc, ForwardScanDirection, slot)`, read columns with `slot_getattr(slot, attno, &isnull)`, the row's TID is `slot->tts_tid`; `index_endscan`, `index_close(idx, NoLock)`. The snapshot: `GetTransactionSnapshot()` pushed active after the advisory locks are taken (so a transaction that waited on a lock sees what the lock holder committed).
- **Inserts**: `heap_form_tuple(RelationGetDescr(rel), values, nulls)`, `simple_heap_insert(rel, tup)`, then the indexes: a `ResultRelInfo` per table (`InitResultRelInfo(rri, rel, 1, NULL, 0)`, `ExecOpenIndices(rri, false)` once per transaction, `ExecCloseIndices` at the end), an `EState` (`CreateExecutorState()`; set `estate->es_snapshot`), a slot with the tuple (`ExecStoreHeapTuple(tup, slot, false)`), `ExecInsertIndexTuples(rri, slot, estate, false, false, NULL, NIL, false)` — this enforces the unique indexes (a duplicate raises the usual unique-violation error, which the writer turns into `unavailable`; by A5's locks it cannot happen on the hot path).
- **Updates**: build the new tuple from the old one (`heap_modify_tuple(oldtup, tupdesc, values, nulls, replace)`), `simple_heap_update(rel, &slot->tts_tid, newtup, &update_indexes)`, and if `update_indexes != TU_None` → `ExecInsertIndexTuples(rri, newslot, estate, true, false, NULL, NIL, update_indexes == TU_Summarizing)`. With `fillfactor = 50` on `post_counts` and unchanged key columns these updates are HOT and insert no index entries.
- **Advisory locks**: `LOCKTAG tag; SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, hi32, lo32, 1); LockAcquire(&tag, ExclusiveLock, false, false)` (released at commit); the request lock keyed by `fnv1a64(actor ‖ key)` split in two halves (the PL/pgSQL functions use `hashtextextended(actor::text || ':' || key::text, 0)`: the C key need not match them, only itself: every C and SQL path that serialises a request key must use one scheme, so switch the remaining SQL functions to `pg_advisory_xact_lock(<same 64-bit key as the C side>)` by passing the key as an argument), the per-post lock by `fnv1a64(post_id)`.
- **Timestamps**: `now_ms()` truncated to milliseconds and converted with `ms_to_ts`; the functions use `date_trunc('milliseconds', now())` — use `GetCurrentTransactionStartTimestamp()` truncated to ms for the same value within a transaction.
- **UUID v7, result JSON** (`{"post_id":…,"created_at":…}`, `{"comment_id":…}`, `{}`): as the functions render them (`w_rfc3339`), via `util.c`.
- **like / unlike** (home: the actor's group): request lock; snapshot; `request_results` by `(actor, key)` → stored path (hash compare); `users` by id must be `ACTIVE` (else `NOT_FOUND`); `like`: local post (`shard(author) == group`) → `posts` by `(author, post)` must be `LIVE`; foreign post → `s_tombstones` must lack it; `likes` by `(user, author, post)`: absent → insert `(true, 1, now)`; present and inactive → update `(true, v+1, now)`; present and active → unchanged (`version 0` in the effect sense: no like effect); `unlike`: present and active → update `(false, v+1, now)`; else unchanged. If changed and the post is local: per-post lock, `like_marks` by `(author, post, user)` upsert by `edge_version` (changed iff newer), `post_counts` by post: insert `(post, author, active ? 1 : 0, 1)` or update `(count ± flip, version + 1)` (clamp at 0), effects `like`, `like_mark`, `count`; if changed and foreign: effect `like` and an outbox row `like_mark` to the post's group with `ack`. Always: insert `request_results(actor, key, 'like'|'unlike', hash, 'ok', '{}', now)` and the `request` effect.
- **follow / unfollow**: as `w_follow`; the 5,000 cap: when the serving worker's memory count (`state_following_count`, passed to the writer in the slot? not available: the slot carries the request only) — count active follows by an index scan on `follows_pkey` with the first key only (`follower_id`) **only when** needed: keep a cheap bound by scanning at most 5,000 entries; this is rare (users with thousands of followees).
- **create_post**: `users` ACTIVE; `uuid_v7_new` → `posts` insert `(author, id, ts_of_uuid, body, media, 'LIVE', 1, NULL)`; effects `post` (with `0, 0` count fields) and `request`.
- **comment / reply** (home: the post author's group): `s_profiles` by actor must be active; `posts` by `(author, post)` LIVE; reply: `comments` by `(root = top, comment = parent)` exists, `post_author/post` match, LIVE, `depth < 63`; insert the comment; effects `comment`, `request`.
- **Outbox application**: for each item of the batch, as `apply_one` does today but through C upserts: `s_profiles` by id (newer version), `s_blocks` by `(lo, hi)` (newer version), `s_tombstones` insert if absent, `like_marks` + `post_counts` as above (per-post lock), `create_user`: `users` insert if absent + `s_profiles` upsert. One effect batch, one `rmgr_insert`, one commit; the slot answers OK for the whole batch.
- **Stored requests**: the lookup by `(actor, key)` reads `args_hash`, `outcome`, `result` (jsonb → text via `JsonbToCString`/`DirectFunctionCall1(jsonb_out, …)`), exactly as `open_stored_columns` consumes them.
- Keep `process_change`'s structure (deadline, `PG_TRY`, the replay/settle logic, the acknowledgement waits, `push_effects`) and replace the `run(S_…)` calls by the C operations; the rare operations keep their `Stmt` entries.
- **Verification of this part** (section 6): the oracle (`make oracle`, 0 differences), `verify` equal on every cell after a 1× probe, `ext/tools/e2e_single.py` and `e2e_cluster.py`, `check smoke`, and a comparison of `request_results`/`likes`/`like_marks`/`post_counts` rows between a cell driven by the C path and the PL/pgSQL functions on the reference database for the same actions (the oracle covers answers; add a quick row-level check of the tables of one group against `sql/reference.sql`'s semantics if you have time).

### D6. The agent's facts from shared memory (A7)

- `RecoveryInProgress()` (xlog.h) → `in_recovery`. Standby: `GetXLogReplayRecPtr(NULL)` → `apply_lsn`; `GetWalRcvFlushRecPtr(NULL, NULL)` → `flush_lsn`; `WalRcvStreaming()` → `receiving`; the receiver pid under `WalRcv->mutex`. Primary: `GetFlushRecPtr(NULL)` → `flush_lsn`, `GetXLogWriteRecPtr()` → `write_lsn`; streaming members: `WalSndCtl->walsnds[i]` for `i < max_wal_senders` with `pid != 0 && state == WALSNDSTATE_STREAMING` (read under `walsnd->mutex`), mapped to member names through the backend status array (`pgstat_fetch_stat_numbackends()` / `pgstat_get_local_beentry_by_index(i)`: match `st_procpid == walsnd->pid`, read `st_appname`; call `pgstat_clear_backend_activity_snapshot()` every tick so the snapshot is fresh) — or, if that proves awkward, keep `pg_stat_replication` through SPI but only every 200 ms and immediately after a walsender slot changes state. Settings in force: `SyncRepStandbyNames` (syncrep.h) and `PrimaryConnInfo` (walreceiver.h) are this process's GUC values after `ProcessConfigFile(PGC_SIGHUP)`, which the agent already runs on `ConfigReloadPending`. `group_state`: read by SPI at start, after promotion and when a heartbeat shows a higher epoch; cached otherwise.

### D7. PostgreSQL settings (`supervisor.sh::write_conf`)

`shared_buffers = 32MB`, `max_connections = 20`, `work_mem = 4MB`, `maintenance_work_mem = 64MB`, `checkpoint_timeout = 1min`, `checkpoint_completion_target = 0.9`, `max_wal_size = 1GB`, `min_wal_size = 128MB`, `wal_keep_size = 1GB`, `full_page_writes = off`, `wal_log_hints = on`, `synchronous_commit = remote_apply`, `hot_standby = on`, `hot_standby_feedback = on`, `wal_receiver_status_interval = 1s`, `wal_retrieve_retry_interval = 100ms`, `wal_sender_timeout = 5s`, `wal_receiver_timeout = 5s`, `autovacuum_naptime = 10s`, `autovacuum_vacuum_cost_delay = 0`, `log_min_messages = warning`, `max_worker_processes = 24`, `jit = off`. Argument for `full_page_writes = off`: a full-page image protects against a torn page write when the operating system crashes mid-write; the coordinator's faults (a container killed, paused or its volume emptied) never interrupt the kernel's page cache, every cell shares one kernel, and the loss of a cell's storage is survived by the two other copies, so no torn page can ever be read back. `wal_log_hints` stays on because `pg_rewind` needs the hint-bit changes in the WAL. Optional, recommended: `fsync = off` on standbys (the agent writes `fsync = off|on` into `cell.auto.conf` according to `in_recovery` and reloads): a standby's copy is protected by the primary's fsync and the other standby, and a container crash does not lose the page cache; `fsync = on` on primaries. Measure the WAL rate at 8× (`pg_current_wal_lsn()` deltas) and check that a crashed cell's recovery plus `pg_rewind` stays under 2 s at the default slice; adjust `checkpoint_timeout` if not.

### D8. Memory (A6) and the rebuild

- `cell.h`: `CELL_APPLY_QUEUE_BYTES (8 MiB)`, `CELL_BCAST_QUEUE_BYTES (2 MiB)`, `CELL_WRITERS 8`; `server.c`/`agent.c`: the application slots are `CELL_WRITERS - 2 ..`; the registration deadlock fix (client changes on the lower slots only) stays.
- `gen-compose.sh`: `CELL_P_BUDGET_MB` in every cell's environment (64 for `MEM ≤ 700`, 160 above); regenerate `compose.yaml` (`make gen`) — it must stay the N = 6, 0.825 / 1056m default.
- Rebuild (`state.c::state_rebuild`): replace the SPI cursors by heap scans (`table_beginscan(rel, snapshot, 0, NULL)` + `heap_getnext(scan, ForwardScanDirection)`, `heap_getattr` by attribute number) in one `REPEATABLE READ` snapshot; the three `GROUP BY` reserve queries may stay SPI or become a first counting pass over the heap. Target: ≤ 2 s for the 1×-on-3-cells share at 0.4125 CPU (today 4.5 s). `state_rebuild_hash` likewise (or keep SPI: it runs in a dynamic worker).
- Prof: for users of other groups only the S fields are needed; if the measurement of A6 shows the `Prof` array dominating, split the own-shard arrays out of `Prof` into a separate struct allocated only for own-shard users.
- Measure with `ext/c1test/mem.sh` extended: `--gen-scaled` producing a **full** 1× share (50,000 users of this group, 250,000 own posts, 2.5 M follows, 500,000 likes/marks) with S profiles of 200,000 users and P filled to the budget (64 MiB), the server run with `-m 528m --cpus 0.4125` and the settings of D7; report `memory.current`/`memory.stat` (anon, file, shmem) and the RSS of each process after the rebuild and after applying a stream of changes.

### D9. Outbox batching (A5, last bullet)

- Agent sender: `outbox_poll` groups the pending rows by target and sends one `AF_OUTBOX_BATCH` frame per target: `u16 n, n × (u64 seq, str16 kind, u32 len, payload)` (≤ 32 rows, ≤ 256 KB); the flights are per row as today (resend after 500 ms; a row already in flight is not re-sent before that).
- Receiver: `submit_delivery` hands one batch to one application slot: `u16 n, n × (str16 kind, u32 len, payload)`; `rjobs[i]` keeps the list of seqs; the writer's `process_outbox` loops over the items in one transaction; the agent answers `AF_OUTBOX_ACK_BATCH`: `u8 group, u16 n, n × u64 seq`; the sender's `ack_flush` deletes all and calls `ack_group` for each. Keep the old single-row frames out (one image).
- A batch that fails (`unavailable`, `timed_out`) is not acknowledged and is re-sent by the sender; items are idempotent.

### D10. Streams (A1, A2)

- `stream_chunk`: one query per chunk (the join of D1); the full sync paces itself by `conn_backlog < 1 MiB` as today, one chunk per loop iteration.
- `on_stream_req` / incremental sync: unchanged apart from versions; the count ring entries carry `(author, post, count, version)`.
- The receiver's `p_wm` / `wm_valid` logic stays; `caught_up` → `p_ready` (D2).

### D11. Things to leave alone

The shard function and `fnv1a64`; the request/response protocol; cursors; credentials; `request_outcome` and the suspect/settle logic; the scatter protocol and `read_feed_render`; the migrator's routing and checks (apart from `post_counts`); `tests/smoke.sh` and `check smoke`; the oracle.

## 5. Work by file (summary)

| file | changes |
|---|---|
| `src/bin/check/bench.rs`, `src/bin/check.rs`, `Makefile`, `compose.yaml` (bench service or `--cpus 2`) | D0: finish the bench |
| `scripts/cpu.sh`, `tests/faultbench.sh` | D0 |
| `sql/schema.sql` | `post_counts` (D1) |
| `sql/functions.sql` | advisory-lock key passed in (D5); nothing else |
| `ext/cell.h` | constants (L, heartbeat, rings, writers), `ClusterStatus.p_ready`, effect layouts in the comments |
| `ext/state.h`, `ext/state.c`, `ext/reads.c` | A1/D1 (counts, `cntmap` removal, hash sections), D8 (rebuild by heap scans, memory) |
| `ext/writer.c` (+ a new `ext/heap.c` for the table access layer if you like) | A5/D5, D9 |
| `ext/server.c` | pong/serving semantics (A2/D2), slot ranges (D8) |
| `ext/agent.c`, `ext/agent_sm.c/h`, `ext/agent_sm_test.c` | A2-A4, A7: `p_ready`, back-pressure, `dying`, link loss, timings, sync-set lag, facts from shared memory, batches, streams with counts; the simulator's new events |
| `ext/rmgr.c`, `ext/shmem.c` | unchanged unless the ring sizes need it |
| `ext/state_test.c`, `ext/c1test/*`, `ext/tools/*` | adapted to the new effect fields and `post_counts`; `mem.sh` extended (D8) |
| `supervisor/supervisor.sh` | D3 (wipe), D4 (rewind before start, `cell-epoch`), D7 (settings) |
| `scripts/gen-compose.sh`, `compose.yaml` | `CELL_P_BUDGET_MB` (A6) |
| `src/bin/driver.rs` | D4 (ping cadence, reads to standbys), tests |
| `src/bin/migrate.rs` | `post_counts` (D1) |
| `LOG.md` | your build report (section 6) |

## 6. Evidence you must produce (and write into `LOG.md` under "Optimisation round: build report")

Never run the full benchmarks of `BENCHMARKS.md` (120 s measurement runs, the whole fault rotation, the series' ladders); short runs (30-60 s of measurement) of the same shape are what you run. One stack at a time; every long command with an explicit time limit, in the background.

1. **Baseline before any change** (after step 0 of section 7): `check bench` 30 s at 4× and 8× on the default stack with the sample export, and `scripts/cpu.sh` during the 8× run: the per-process CPU of a primary and a standby. Record them.
2. **Unit and server-side tests**: `scripts/pgxs.sh state_test` (0 failures), `scripts/pgxs.sh sim` (0 failures, both modes), `ext/c1test/run.sh` (all ok), the driver's unit tests (`make test`), `ext/tools/e2e_single.py` and `e2e_cluster.py`.
3. **Correctness on the stack** (N = 6, sample export): `make migrate` time (migrator start to `/ready`), `check smoke` (112/112), `make oracle` (0 differences), `make verify` after the smoke and after a 30 s 1× probe (every cell equal).
4. **Load, default stack**: `check bench --seconds 60 --warmup 10` at 4× and at 8×: every read kind p95 ≤ 1 ms, post p95 ≤ 100 ms, errors < 0.5%, partial/incomplete < 0.5%; `scripts/cpu.sh` during the 8× run.
5. **Faults under load (default stack, 8×)**, each with `tests/faultbench.sh` and the per-second table: kill of a standby, kill of the primary of a group, pause of a standby (8 s), pause of a primary (8 s), wipe of a standby, wipe of a primary. For each: errors in the first second (reported), errors in the down window (< 0.5%), errors and read p95 in the 12 s after the restore (< 0.5%, ≤ 1 ms), the cell logs' timeline (fault → detection → promotion / removal → restore → rejoin → serving). Then `make verify` equal on every cell, and `check faultwrite` (keyed writes: nothing lost, nothing duplicated) in at least the primary-kill and primary-wipe cases.
6. **Load series, short**: `NODES=3`, `6`, `12` with `CPUS=0.4125 MEM=528`: `check bench` 30 s at 4× and 8× (and 12×/16× at 12 cells if 8× holds): read p95, post p95, errors; `scripts/cpu.sh` of a primary at the highest multiplier that holds. The goal: 3 cells hold 4×, 6 cells 8×, 12 cells 16× (or the knee grows roughly in proportion).
7. **Memory**: `docker stats` / `memory.current` per cell after migration and after the 8× run at N = 12 (sample data); D8's `mem.sh` measurement of the 4×-on-12 share in a 528 MiB container; the rebuild time at the series' slice.
8. **Migration**: time at N = 6 and N = 12 (sample export).
9. The exact list of deviations from this spec with the reason for each, and the known gaps.

## 7. Order of work

0. Finish the tools (D0): compile `check bench` (`make check`, `make build`), run it at 1× for 20 s on a migrated default stack; make `scripts/cpu.sh` work; take the baseline (section 6, item 1). Commit.
1. A1/D1 counts (tables, effects, memory, streams, writer with the SQL path still in place for the count update: `UPDATE post_counts …` through SPI is acceptable as an intermediate step), migrator, tests; smoke + oracle + verify. Commit.
2. A2/D2 serving-with-P, D3 wipe detection, D4 failover/sync-set/pause/supervisor/driver; simulator; `tests/faultbench.sh` for each fault kind at 4× on the default stack. Commit.
3. A5/D5 the C write path and D9 batching; oracle, verify, e2e, smoke; bench at 8× and the CPU breakdown. Commit.
4. A6/D8 memory, D7 settings, A7/D6 facts; `mem.sh`; N = 12 stack; the series' short runs. Commit.
5. The full evidence of section 6; the build report in `LOG.md`; commit; stop every stack and container (`make down`, and `docker ps -a` must show nothing of this project running; remove the throwaway containers of the test scripts).

If you are stuck on something you cannot decide (an architectural item that cannot be built as written, a measurement that contradicts this spec's reasoning and changes the plan), stop and report the question; do not guess at architecture.
