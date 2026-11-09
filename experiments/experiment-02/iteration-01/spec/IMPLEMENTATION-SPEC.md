# Implementation specification: candidate 1, "one engine"

This document is complete enough to implement the prototype from alone. It fixes the deployment, the PostgreSQL schema and write functions, the engine (process model, in-memory state, every action's algorithm, failure behaviour), the user driver, the migrator, and the tests and evidence the prototype relies on. `FUNCTIONAL-SPEC.md` and `USER-ACTIONS.md` remain the authority on behaviour; where this document restates a rule it does so to pin the implementation, and where the existing system's behaviour settles an ambiguity (section 10) it says so.

Decisions the user has made are written as decided: feed pages are served complete and unmarked while the database is down (section 6.3); the driver passes the engine's answer through because it is the more efficient option (section 7).

## 1. Shape

Two serving parts inside the budget, two tools outside it.

| part | role |
|---|---|
| `db` | one stock PostgreSQL 18.3: the only durable state, authoritative tables only |
| `engine` | one Rust process: HTTP API, complete in-memory state, all reads from memory, all writes as one PostgreSQL transaction applied to memory after commit |
| `driver` | the `USER-ACTIONS.md` driver, profile `harness`, port 7700 |
| `migrate` | loads an export into `db`, derives credentials, makes the engine rebuild |

Invariants the whole design rests on:

- **PostgreSQL is the authority; memory is a pure function of it.** Every byte the engine serves is derived from the tables by the rebuild procedure (section 5.3). Any divergence is a bug that the rebuild-equivalence check (section 8.2) detects, and that a restart repairs.
- **Acknowledge after commit and after apply.** A change is acknowledged only after its transaction committed and its effect was applied to memory under the write lock. A read that starts after an acknowledgement therefore sees it.
- **One transaction per change, with the request outcome inside it.** Durability of the change and of its recorded outcome is one event.
- **Reads never touch the database.**

## 2. Repository layout

The existing code is replaced. Keep `FUNCTIONAL-SPEC.md`, `README.md`, `USER-ACTIONS.md`, `LOG.md`, `.gitignore`, `.dockerignore` and `config/images.lock.json` (for the pinned digests). Delete `src/`, `migrations/`, `scripts/`, `tests/`, `api/`, `config/postgresql.conf`, `config/pooler-metrics.cgi`, `Dockerfile.pg16k`, `Dockerfile.pooler`, `Cargo.lock` (regenerated).

```
Cargo.toml              one crate `synth`, edition 2024, bins: engine, driver, migrate, check
src/lib.rs              modules below
src/state.rs            in-memory state, apply functions, canonical hash
src/rebuild.rs          binary COPY out of PostgreSQL -> State
src/read.rs             every read action over State, JSON rendering
src/write.rs            write validation, PostgreSQL calls, apply, unknown-outcome handling
src/wire.rs             request/response types shared by engine, driver, check
src/cursor.rs           signed cursors
src/cred.rs             credentials (HMAC of the user id)
src/copytext.rs         COPY TEXT escaping/unescaping (migrator, tests)
src/json.rs             byte-level JSON writer with escaping
src/bin/engine.rs       HTTP server, admission, admin endpoints, db health, rebuild control
src/bin/driver.rs       USER-ACTIONS driver
src/bin/migrate.rs      migrator
src/bin/check.rs        tools: oracle, probe, faults helpers
sql/schema.sql          tables, indexes (idempotent)
sql/functions.sql       write functions w_* (idempotent CREATE OR REPLACE)
sql/reference.sql       plain-SQL reference semantics for the oracle
tests/smoke.sh          end-to-end scenario through the driver
tests/faults.sh         db kill / engine kill scenarios
compose.yaml, Dockerfile, Makefile
```

Dependencies: `tokio` (rt-multi-thread, net, time, sync, macros), `hyper` 1 + `hyper-util` + `http-body-util` (server and client, HTTP/1.1 keep-alive), `tokio-postgres` (with `with-uuid-1`), `postgres-protocol` (binary COPY parsing), `serde`, `serde_json`, `uuid` (v7), `sha2`, `hmac`, `base64`, `parking_lot`, `arc-swap`, `bytes`, `rand`. Base images: `rust:1.94-bookworm` and `postgres:18.3` by the digests in `config/images.lock.json`.

## 3. Deployment

### 3.1 compose.yaml

```yaml
name: synth-public-e2-i01
services:
  db:
    image: postgres:18.3@sha256:digest-d8c95cb69422f1ee7181
    cpus: 1.45
    mem_limit: 2560m
    shm_size: 512m
    restart: unless-stopped
    environment: {POSTGRES_USER: synth, POSTGRES_PASSWORD: synth, POSTGRES_DB: synth}
    command: [postgres, -c, shared_buffers=1024MB, -c, work_mem=16MB, -c, maintenance_work_mem=256MB,
              -c, max_connections=40, -c, wal_level=replica, -c, fsync=on, -c, synchronous_commit=on,
              -c, full_page_writes=on, -c, checkpoint_timeout=15min, -c, max_wal_size=2GB,
              -c, jit=off, -c, max_parallel_workers_per_gather=0, -c, log_min_duration_statement=250ms,
              -c, idle_in_transaction_session_timeout=10s, -c, statement_timeout=0]
    volumes: [db_data:/var/lib/postgresql]
    healthcheck: {test: [CMD-SHELL, "pg_isready -U synth -d synth"], interval: 2s, timeout: 3s, retries: 60}
    networks: [social]
  engine:
    build: .
    image: synth-public-e2-i01-app:latest
    command: [engine]
    cpus: 3.5
    mem_limit: 3776m
    restart: unless-stopped
    environment:
      DATABASE_URL: "host=db user=synth password=synth dbname=synth"
      ENGINE_THREADS: "3"
      ENGINE_ADMISSION: "512"
      ENGINE_WRITE_CONNECTIONS: "8"
    volumes: [secrets:/secrets]
    depends_on: {db: {condition: service_started}}
    healthcheck: {test: [CMD, curl, -fsS, "http://localhost:8080/health"], interval: 2s, timeout: 2s, retries: 90}
    networks: [social]
  driver:
    profiles: [harness]
    image: synth-public-e2-i01-app:latest
    build: .
    command: [driver]
    cpus: 1.0
    mem_limit: 1g
    environment: {ENGINE_URL: "http://engine:8080"}
    volumes: [secrets:/secrets:ro]
    networks: [social]
  migrate:
    profiles: [migrate]
    image: synth-public-e2-i01-app:latest
    build: .
    command: [migrate]
    cpus: 1.0
    mem_limit: 1g
    environment:
      DATABASE_URL: "host=db user=synth password=synth dbname=synth"
      ENGINE_URL: "http://engine:8080"
    volumes: ["${EXPORT_VOLUME:-synth-export}:/export:ro", secrets:/secrets]
    networks: [social]
networks: {social: {}}
volumes:
  db_data: {}
  secrets: {}
```

Serving total: 4.95 CPU, 6,336 MiB. The export volume is external: `EXPORT_VOLUME=synth-export-sample` for local probes (the Makefile sets it), the default `synth-export` for the coordinator's runs. Both are declared with `external: true` in a `volumes:` entry keyed by the same variable; compose accepts `name:`-style external volumes (`synth-export: {external: true, name: "${EXPORT_VOLUME:-synth-export}"}` and the service mounts `synth-export:/export:ro`).

`restart: unless-stopped` restarts a killed `db` or `engine` by itself and leaves a deliberately stopped one stopped.

### 3.2 Dockerfile

Multi-stage: `rust:1.94-bookworm` (pinned digest) builds `--release --locked` all four bins with cargo registry/target cache mounts; runtime `debian:bookworm-slim` with `ca-certificates`, `curl` (healthcheck) and the four bins in `/app/bin`, `sql/` in `/app/sql`, entrypoint `/app/bin/<arg>`. No PostgreSQL client tools are needed (the migrator uses `tokio-postgres` COPY FROM STDIN).

### 3.3 Makefile

`build` (bounded 20 min), `up` (db + engine, wait for engine `/health`), `migrate` (`EXPORT_VOLUME` default `synth-export-sample`; `docker compose --profile migrate run --rm migrate`), `driver` (`--profile harness up -d driver`, wait `/ready`), `smoke`, `probe` (`check probe --seconds 30 --multiplier 1`), `oracle` (`check oracle`), `verify` (rebuild-equivalence), `faults`, `down` (`compose down`), `clean` (`down --volumes`), `logs`. Every long step is wrapped in a time limit (`perl -e 'alarm shift; exec @ARGV'`).

### 3.4 Secrets volume

- `/secrets/engine-key`: 32 random bytes, hex. Created by whoever needs it first (engine at start, migrator) with create-if-absent: write `engine-key.tmp.<pid>` then `link(2)` to `engine-key` (fails if present) then unlink the temp; losers read the winner's file. Persists in the volume across restarts.
- `/secrets/credentials.tsv`: written by the migrator (section 7.3), read by the driver at start.

## 4. PostgreSQL

### 4.1 Schema (`sql/schema.sql`, idempotent, applied by the engine at every start and by the migrator)

```sql
CREATE TABLE IF NOT EXISTS users(
  id uuid PRIMARY KEY,
  handle text NOT NULL,
  display_name text NOT NULL CHECK(char_length(display_name)<=80),
  state text NOT NULL CHECK(state IN ('ACTIVE','DELETED')),
  version bigint NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL,
  deleted_at timestamptz);
CREATE TABLE IF NOT EXISTS handles(
  handle text PRIMARY KEY CHECK(handle ~ '^[a-z0-9_]{3,32}$'),
  user_id uuid NOT NULL,
  created_at timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS follows(
  follower_id uuid NOT NULL, followee_id uuid NOT NULL,
  active bool NOT NULL, edge_version bigint NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY(follower_id, followee_id), CHECK(follower_id<>followee_id));
CREATE TABLE IF NOT EXISTS posts(
  author_id uuid NOT NULL, post_id uuid NOT NULL,
  post_ts timestamptz NOT NULL,
  body text NOT NULL CHECK(octet_length(body)<=2048),
  media_key text CHECK(octet_length(media_key)<=512),
  state text NOT NULL CHECK(state IN ('LIVE','DELETED')),
  entity_version bigint NOT NULL, deleted_at timestamptz,
  PRIMARY KEY(author_id, post_id));
CREATE TABLE IF NOT EXISTS likes(
  user_id uuid NOT NULL, post_author_id uuid NOT NULL, post_id uuid NOT NULL,
  active bool NOT NULL, edge_version bigint NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY(user_id, post_author_id, post_id));
CREATE TABLE IF NOT EXISTS blocks(
  lo_id uuid NOT NULL, hi_id uuid NOT NULL,
  lo_blocks_hi bool NOT NULL, hi_blocks_lo bool NOT NULL,
  version bigint NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY(lo_id, hi_id), CHECK(lo_id<hi_id));
CREATE TABLE IF NOT EXISTS comments(
  root_id uuid NOT NULL, comment_id uuid NOT NULL,
  post_author_id uuid NOT NULL, post_id uuid NOT NULL, author_id uuid NOT NULL,
  parent_id uuid, depth smallint NOT NULL CHECK(depth BETWEEN 0 AND 63),
  body text NOT NULL CHECK(octet_length(body)<=2048),
  state text NOT NULL CHECK(state IN ('LIVE','DELETED')),
  entity_version bigint NOT NULL, created_at timestamptz NOT NULL,
  PRIMARY KEY(root_id, comment_id),
  CHECK((parent_id IS NULL AND root_id=comment_id AND depth=0) OR (parent_id IS NOT NULL AND depth>0)));
CREATE INDEX IF NOT EXISTS comments_by_post ON comments(post_author_id, post_id);
CREATE TABLE IF NOT EXISTS request_results(
  actor_id uuid NOT NULL,            -- all-zero uuid for register
  request_key uuid NOT NULL,
  action text NOT NULL,
  args_hash bytea,                   -- NULL for migrated rows: not checked
  outcome text NOT NULL,             -- always 'ok' (only effective changes are recorded)
  result jsonb NOT NULL,
  created_at timestamptz NOT NULL,
  PRIMARY KEY(actor_id, request_key));
ALTER TABLE follows SET(autovacuum_vacuum_scale_factor=0.02, autovacuum_vacuum_threshold=1000);
ALTER TABLE likes   SET(autovacuum_vacuum_scale_factor=0.02, autovacuum_vacuum_threshold=1000);
```

No derived data, no triggers, no replication. `posts.post_ts` equals the UUIDv7 timestamp of `post_id` (the migrator verifies this for the export; the engine sets both from the id).

### 4.2 Write functions (`sql/functions.sql`)

One PL/pgSQL function per change, called as a single autocommit statement `SELECT * FROM w_<name>($1,...)`. Common preamble and postamble:

```
PERFORM pg_advisory_xact_lock(hashtextextended(actor::text || ':' || key::text, 0));
SELECT outcome, result, args_hash INTO r FROM request_results WHERE actor_id=actor AND request_key=key;
IF FOUND THEN
  IF r.args_hash IS NOT NULL AND r.args_hash <> hash THEN RAISE EXCEPTION 'INVALID'; END IF;
  RETURN QUERY SELECT true, r.outcome, r.result, <NULLs for the row columns>; RETURN;   -- stored=true
END IF;
-- (register excepted) the actor must be ACTIVE:
SELECT state INTO s FROM users WHERE id=actor FOR SHARE;
IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
... action body, which RAISEs 'INVALID' | 'NOT_FOUND' | 'FORBIDDEN' or changes rows ...
INSERT INTO request_results VALUES(actor, key, action, hash, 'ok', result, now());
RETURN QUERY SELECT false, 'ok', result, <row columns>;
```

A raised exception aborts the transaction: nothing is recorded for a non-`ok` outcome, as `USER-ACTIONS.md` section 5 requires. Every function returns `(stored bool, outcome text, result jsonb, ...row columns)`; the engine applies the row columns to memory when `stored=false`.

| function | arguments | body (after the preamble) | row columns returned |
|---|---|---|---|
| `w_register` | key, hash, handle, display_name, new_id (uuid chosen by the engine), now | no actor check. `INSERT INTO handles` (unique violation → `INVALID`); `INSERT INTO users(new_id, handle, display_name,'ACTIVE',1,now,NULL)`; result `{"user_id":new_id}`; actor_id = zero uuid | id, version |
| `w_display_name` | actor, key, hash, name | `UPDATE users SET display_name=name, version=version+1 WHERE id=actor` (no-op change still bumps; harmless); result `{}` | version, display_name |
| `w_delete_account` | actor, key, hash | `UPDATE users SET state='DELETED', deleted_at=now(), version=version+1`; result `{}` | version |
| `w_follow` | actor, key, hash, target, want | `actor=target` → `INVALID`. If `want`: target must exist and be ACTIVE (→ `NOT_FOUND`) and the active-followee count of actor must be < 5000 (→ `INVALID`); `INSERT ... ON CONFLICT DO UPDATE SET active=want, edge_version=follows.edge_version+1, updated_at=now() WHERE follows.active<>want RETURNING`; if no row was inserted or updated, read the current row; if none exists and `want=false`, return `(false, 0)`. result `{}` | active, edge_version |
| `w_block` | actor, key, hash, target, want | `actor=target` → `INVALID`; target must exist and be ACTIVE (→ `NOT_FOUND`); upsert the `(least, greatest)` row setting the actor's flag, `version+1` when the flag changes; result `{}` | lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version |
| `w_post` | actor, key, hash, post_id (UUIDv7 chosen by the engine), body, media | `INSERT INTO posts(actor, post_id, ts_of(post_id), body, media, 'LIVE', 1, NULL)`; result `{"post_id":..,"created_at":rfc3339ms}` | post_id, post_ts, entity_version |
| `w_delete_post` | actor, key, hash, author, post_id | `author<>actor` → `FORBIDDEN` (checked before existence, as today); row missing → `NOT_FOUND`; if LIVE: `SET state='DELETED', body='', media_key=NULL, deleted_at=now(), entity_version+1`; result `{}` | entity_version |
| `w_like` | actor, key, hash, author, post_id, want | if `want`: post must exist and be LIVE (→ `NOT_FOUND`); upsert like row as for follows (no row and `want=false` → `(false,0)`); result `{}` | active, edge_version |
| `w_comment` | actor, key, hash, author, post_id, parent_id (nullable), parent_root (nullable), comment_id (UUIDv7 chosen by the engine), body | post must exist and be LIVE (→ `NOT_FOUND`). Top-level: root=comment_id, depth 0. Reply: parent row `(parent_root, parent_id)` must exist, belong to `(author, post_id)` (→ `NOT_FOUND`), be LIVE and have depth < 63 (→ `INVALID`); root=parent_root, depth=parent.depth+1. Insert; result `{"comment_id":..}` | root_id, comment_id, parent_id, depth, created_at, entity_version |
| `w_delete_comment` | actor, key, hash, root_id, comment_id | missing → `NOT_FOUND`; `author_id<>actor` → `FORBIDDEN`; if LIVE: `SET state='DELETED', body='', entity_version+1`; result `{}` | entity_version |

`hash` is the SHA-256 of the canonical JSON `{"action":..,"args":..}` (keys sorted, no whitespace) of the request, computed by the engine. `action` recorded is the harness name (`follow`/`unfollow`, `like`/`unlike`, `block`/`unblock`, etc.).

Visibility rules that involve blocks or the other user's state (section 6.2) are checked by the engine from memory *before* calling the function; the function enforces existence, liveness, ownership, limits and uniqueness, which need the rows. The one race this leaves (a block or deletion committing in the microseconds between the engine's check and the transaction) can only produce a like or comment on a post that is hidden from its author anyway; it is harmless and the rebuild-equivalence check is unaffected.

### 4.3 Reference semantics (`sql/reference.sql`)

Plain SQL views of every read action's answer, written directly from `FUNCTIONAL-SPEC.md` section 2 with no regard for speed, used only by the oracle (section 8.3):

- `visible_post(viewer, author, post)`: both users ACTIVE, post LIVE, no block row with either flag between them.
- `feed(viewer, window_start, below)`: posts of viewer and of ACTIVE followees with an active follow row, LIVE, `post_ts >= window_start`, `post_id < below` (or all), not blocked, `ORDER BY post_id DESC LIMIT 50`.
- `author_posts(viewer, author, below)`, `comments(viewer, author, post, below)`, `replies(viewer, root, comment)` (recursive CTE in DFS order), `following(viewer)`, `like_count(author, post)` = count of active like rows, `viewer_liked`.

## 5. Engine

### 5.1 Process model

- tokio multi-thread runtime, `ENGINE_THREADS` workers (3).
- One HTTP/1.1 listener on `:8080` (hyper, keep-alive, no TLS: the network is the compose bridge).
- Admission: a semaphore of `ENGINE_ADMISSION` permits acquired per request; when none is free the request answers at once with outcome `overloaded` (no effect, HTTP 200). Write admission: a bounded wait queue (128) for the write connection pool; overflow → `overloaded`.
- Database: a pool of `ENGINE_WRITE_CONNECTIONS` (8) tokio-postgres connections for write statements, one connection for health pings, one for rebuilds. Each write connection runs `SET statement_timeout='950ms'` at connect.
- State: `ArcSwap<Arc<RwLock<State>>>` (`arc-swap` + `parking_lot`). Reads: load, read-lock, compute, render, unlock. Applies: load, write-lock, apply, unlock, then respond. A rebuild builds a fresh `State` off to the side and swaps the pointer (section 5.3).
- Clock: `now_ms()` = Unix milliseconds; UUIDv7 generation uses it with a per-process monotonic counter so ids created in the same millisecond are increasing.

### 5.2 In-memory state (`src/state.rs`)

Dense indices: `Uid = u32` (users), `Pid = u32` (posts), `Cid = u32` (comments), assigned in load order and never reused. UUIDs are compared as 128-bit big-endian integers (same order as PostgreSQL and as the hex string).

```
State {
  users: Vec<User{ id: Uuid, handle: Box<str>, display_name: Box<str>, active: bool,
                   version: u64, created_at: i64ms, deleted_at: Option<i64ms> }>,
  user_by_id: HashMap<Uuid, Uid>,
  user_by_handle: HashMap<Box<str>, Uid>,         // every handle row, including deleted users'
  edges: HashMap<(Uid, Uid), Edge{ active: bool, version: u64, updated_at: i64ms }>,  // every follow row
  following: Vec<Vec<Uid>>,                        // per user, active followees, sorted by the followee's Uuid order
  posts: Vec<Post{ id: Uuid, author: Uid, ts_ms: i64, body: Box<str>, media: Option<Box<str>>,
                   live: bool, version: u64, deleted_at: Option<i64ms>, like_count: u32 }>,
  post_by_id: HashMap<Uuid, Pid>,
  posts_by_author: Vec<Vec<Pid>>,                  // per user, sorted ascending by post Uuid
  likes: HashMap<(Uid, Pid), Like{ active: bool, version: u64, updated_at: i64ms }>,   // every like row
  liked: Vec<Vec<Pid>>,                            // per user, active likes, sorted by post Uuid
  blocks: HashMap<(Uid, Uid), Block{ lo_blocks_hi, hi_blocks_lo, version, updated_at }>, // key (lo,hi) by Uuid order
  blocked_peers: Vec<Vec<Uid>>,                    // per user, users blocked in either direction, sorted by Uuid
  comments: Vec<Comment{ id: Uuid, root: Cid, post: Pid, author: Uid, parent: Option<Cid>, depth: u8,
                         body: Box<str>, live: bool, version: u64, created_at: i64ms, children: Vec<Cid> }>,
  comment_by_id: HashMap<Uuid, Cid>,
  top_comments: HashMap<Pid, Vec<Cid>>,            // per post, top-level comments sorted ascending by Uuid
  requests: HashMap<(Uuid actor, Uuid key), Stored{ action: Box<str>, hash: Option<[u8;32]>,
                                                    outcome: Box<str>, result: Box<str> /*JSON*/ }>,
  counts: Counts { users, follows, posts, likes, blocks, comments, requests },  // row counts as loaded + applied
}
```

`children` and `top_comments` are kept sorted by comment Uuid ascending (UUIDv7: oldest first). `posts_by_author` is append-mostly: a new post's id is newer than every existing one, so it is pushed; the general case (insertion by binary search) is implemented for safety.

Apply functions (all take `&mut State`, are idempotent and version-ordered: a row with `version <= stored version` is ignored):

- `apply_user(id, handle, display_name, active, version, …)`: insert if unknown (also `user_by_handle`), else overwrite fields if newer.
- `apply_edge(follower, followee, active, version, updated_at)`: if newer, store, and insert into / remove from `following[follower]` to match `active`.
- `apply_post(row)`: insert if unknown; else if newer overwrite `live/body/media/version/deleted_at`.
- `apply_like(user, author, post, active, version, updated_at)`: if the post is unknown, ignore (cannot happen: the like function requires the post for `want=true`; a migrated like on an unknown post is dropped and counted in migration warnings). If newer: if `active` changed, `like_count ± 1` and insert/remove in `liked[user]`.
- `apply_block(lo, hi, flags, version)`: if newer, store and recompute membership of each in the other's `blocked_peers`.
- `apply_comment(row)`: insert if unknown (attach to `children` of the parent or `top_comments` of the post, sorted); else if newer overwrite `live/body/version`.
- `apply_request(actor, key, stored)`: insert if absent.

Canonical hash (`State::canonical_hash() -> [u8;32]`): SHA-256 over, in this order, each collection sorted by its key's Uuid order, every field of every row (ids, strings as length-prefixed UTF-8, booleans, versions, timestamps in ms, like counts, request action/outcome/result bytes and hash presence), with the collection name and row count before each collection. Everything loaded is covered, including `like_count` (so the derivation is checked), excluding only transient fields.

Memory: at the spec's sizes about 400 MB including hash-map overhead; the limit is 3,776 MiB.

### 5.3 Rebuild from PostgreSQL (`src/rebuild.rs`)

`rebuild(client) -> State`:

1. `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` so the eight `COPY` statements see one snapshot.
2. For each table, `COPY <table> (<columns>) TO STDOUT (FORMAT binary)`; parse the binary stream with `postgres-protocol` into typed fields (uuid 16 bytes, text, bool, int8, timestamptz as µs since  → ms since 1970) and feed the apply functions. Order: users, handles, follows, posts, likes, blocks, comments (parents before children: rows are sorted by `(root_id, comment_id)` so a parent, whose id is smaller, always precedes its child within a root), request_results.
3. Build the derived vectors (`following`, `liked`, `blocked_peers`, `posts_by_author`, `children`, `top_comments`) while applying; sort each vector once at the end.
4. `COMMIT`; return the state and the elapsed time per table.

Expected on the sample export: well under 10 s on 1 CPU (probe 3 showed PostgreSQL streams 2.5M rows out in about a second; parsing and hashing dominate).

Rebuild triggers: engine start (no state is served until the first rebuild succeeds; HTTP answers 503 before); `POST /admin/rebuild` (migrator, tests); reconnect with unresolved keys (section 5.5). While a rebuild runs, writes are paused (new writes answer `unavailable`) from before the snapshot is taken until after the swap, and reads continue from the previous state. Pausing: a `writes_paused` flag checked under the write lock plus a counter of in-flight writes that must reach zero before `BEGIN`.

### 5.4 Write path (`src/write.rs`)

For every change (all actions except reads and `request_outcome`):

1. **Decode and validate shape.** Malformed body, missing key, bad UUIDs, text over the limits (2,048 UTF-8 bytes for post and comment text, 512 for media, 80 characters for display names, handle regex) → `invalid`.
2. **Authenticate**: `Authorization: Bearer <credential>` must equal `credential(user)` (section 5.8); register has no user. Failure → `not_found` (the user does not exist for this device).
3. **Fast path for retries**: `requests.get((actor, key))` → if present and the stored hash is present and differs → `invalid`; else answer the stored outcome and result without touching the database.
4. **Memory pre-checks** (read lock), in this order, answering without a transaction when they fail:
   - actor must exist and be active → else `not_found` (register excepted);
   - `follow(want=true)`: target ≠ actor (`invalid`), target exists and active and not blocked either way (`not_found`), active followee count < 5000 (`invalid`); `unfollow`: target ≠ actor (`invalid`);
   - `block`/`unblock`: target ≠ actor (`invalid`), target exists and active (`not_found`);
   - `like`: post visible to actor (section 6.2) → else `not_found`; `unlike`: no post check;
   - `comment`/`reply`: post visible (`not_found`); reply: parent known, in this post's thread with the given `top_comment_id` (`not_found`), live and depth < 63 (`invalid`);
   - `delete_post`: reference author ≠ actor → `forbidden`; post unknown → `not_found`;
   - `delete_comment`: comment unknown or `top_comment_id` mismatch → `not_found`; author ≠ actor → `forbidden`.
   These mirror the function's checks so the database is not asked questions memory can answer; the function remains authoritative.
5. **Database availability**: if `db_up == false` → `unavailable` at once.
6. **Transaction**: take a write connection (bounded wait, else `overloaded`); call the function with a tokio timeout of `min(deadline_ms − 50, 950) ms`. Outcomes:
   - rows returned, `stored=true` → answer the stored outcome/result; also `apply_request` to memory if absent;
   - rows returned, `stored=false` → go to 7;
   - PostgreSQL error with message `INVALID` / `NOT_FOUND` / `FORBIDDEN` → that outcome (nothing was recorded);
   - any other PostgreSQL error (constraint, serialization, statement timeout reported by the server) → `unavailable`; the transaction rolled back;
   - tokio timeout or connection error after the statement was sent → **unknown**: answer `timed_out`, add `(actor, key)` to `unresolved`, close that connection (it is replaced lazily).
7. **Apply** under the write lock: the row columns via the apply function, then `apply_request`. For `create_post`/`comment`/`reply`/`register` the engine chose the id before the call, so the applied row is complete.
8. **Answer** `{"outcome":"ok","result":<result>}`; register adds the header `X-Credential`.

Concurrency notes: the same key sent twice concurrently is serialised by the advisory lock in the function; the second call sees `stored=true`. Two different keys on the same row are serialised by row locks; their applies are version-ordered so arrival order in memory does not matter.

### 5.5 Database health, outages and recovery

- A health task pings every 500 ms (`SELECT 1`, 300 ms timeout) on its own connection and sets `db_up`. Three consecutive failures → `db_up=false`; one success → `db_up=true`. Writes check the flag first (section 5.4 step 5), so after a database crash writes fail fast with `unavailable`; the first few in flight at the moment of the crash answer `timed_out` and join `unresolved`.
- Reads are unaffected by `db_up`: they are served from memory, complete and unmarked (user decision). Memory holds exactly the acknowledged state: nothing is acknowledged without a commit and an apply, and nothing applied was unacknowledged except via a rebuild.
- `request_outcome` with the key in `requests` → stored; else if the key is in `unresolved` → `unavailable`; else `not_found`.
- On `db_up` false→true: if `unresolved` is non-empty, run a rebuild (section 5.3: writes paused, reads continue, swap, then clear `unresolved`). If `unresolved` is empty nothing needs doing: memory already equals the database.
- Engine restart: rebuild, then serve. The driver's `/ready` reports the engine's `/health`.

### 5.6 Read path (`src/read.rs`)

Every read first authenticates, then requires the viewer to be active (else `not_found`). All reads hold the read lock for the whole computation and rendering.

**Visibility of a post to a viewer** (`visible(viewer, post)`): viewer active, author active, post live, author == viewer or `blocked_peers[viewer]` does not contain author. Used by `read_post`, `like`, `comment`, `read_comments`, `read_replies`, and the feed/author pages (author-level checks hoisted).

**`read_feed`** (cursor absent or present):
- Cursor absent: `window_start_ms = now_ms − 7·86,400,000`, `below = none`. Cursor present: verify (section 5.7); take `window_start_ms` and `below` (the previous page's last post id) from it.
- Sources: viewer plus every `following[viewer]` entry that is active and not in `blocked_peers[viewer]`.
- For each source, `v = posts_by_author[a]`; `pos = partition_point(v, id < below)` (or `len`) ; while `pos > 0` and the post at `pos−1` is not live, step down; if `pos > 0` and `ts_ms(v[pos−1]) >= window_start_ms`, push `(post Uuid, a, pos−1)` on a max-heap.
- Pop up to 50 live posts: after popping `(id, a, i)`, advance `i−1` past deleted posts and re-push if still inside the window. Total examined candidates is bounded by 50 + the number of deleted posts skipped; a guard of 100,000 iterations sets `partial=true` (never reached with this data).
- Render items in pop order. `next_cursor`: if 50 items were produced and the heap is non-empty, sign `{viewer, window_start_ms, below = last item id, expires = now + 5 min}`; else `null`. `partial` as above, `incomplete` always `false`.
- `restart_paging` is never produced by the feed: a follow change simply changes the next merge.

**`read_author_posts`** (`author_id`, cursor): author must exist, be active and not blocked either way (else `not_found`; the viewer may read their own). Walk `posts_by_author[author]` downward from `below` (cursor) or the end, skipping deleted posts, 50 per page, no time window; `next_cursor` when 50 were produced and more live posts remain below.

**`read_post`**: `visible` else `not_found`; render the view.

**`read_comments`** (`post`, cursor): post visible else `not_found`. `top_comments[post]` walked downward (newest first) from `below`, 50 per page. Each comment view: `placeholder = !live || !users[author].active || blocked_peers[viewer] contains author`; when placeholder, only `comment_id`, `parent_id`, `top_comment_id`, `placeholder`.

**`read_replies`** (`post`, `comment` reference, cursor): post visible else `not_found`; the comment must exist, belong to this post and have `root == top_comment_id` else `not_found` (a deleted comment is a valid subject: it is shown as a placeholder with its subtree). Produce the DFS list: the comment, then recursively each child in `children` order (ascending Uuid). Page of 100; cursor = the last emitted comment id; on resume, regenerate the DFS list and skip through the cursor's id (threads are small; the generation is linear in the subtree).

**`list_following`** (cursor): `following[viewer]` is sorted by Uuid; page of 100 after the cursor's last id; `next_cursor` when more remain. Followees are listed regardless of their state (as today).

**`lookup_user`** (`user_id`): subject must exist, be active and not blocked either way with the viewer (else `not_found`). **`lookup_handle`**: `user_by_handle` → same checks.

**`request_outcome`** (`action`, `args`, `key`): section 5.5. The stored row is returned regardless of the `action`/`args` named (reuse of a key for a different request is undefined by `USER-ACTIONS.md`).

**Rendering**: a byte-level JSON writer (`src/json.rs`): string escaping per RFC 8259 (`"`, `\`, control characters as `\uXXXX`, everything else raw UTF-8), timestamps as `YYYY-MM-DDTHH:MM:SS.mmmZ`. The post view is exactly `USER-ACTIONS.md`'s: `post_id, author_id, author_handle, author_display_name, text, media, created_at, like_count, viewer_liked` (`viewer_liked` by binary search in `liked[viewer]`). Comment views, profiles and page envelopes (`posts|comments|users`, `next_cursor`, and for the feed `partial`, `incomplete`) likewise. The whole body is `{"outcome":"ok","result":{...}}` so the driver can pass it through (section 7).

### 5.7 Cursors (`src/cursor.rs`)

Payload bytes: `kind u8` (1 feed, 2 author, 3 comments, 4 replies, 5 following) `| viewer uuid 16 | expires_s i64 | kind-specific`: feed `window_start_ms i64 | below uuid 16`; author `author uuid 16 | below uuid 16`; comments `post uuid 16 | below uuid 16`; replies `comment uuid 16 | last uuid 16`; following `last uuid 16`. Token = base64url(payload ‖ HMAC-SHA256(engine-key, payload)[0..16]). Verification: decode, check the MAC, kind, the viewer equals the acting user, the subject (author/post/comment) equals the request's, and `expires_s > now`. Expired or belonging to another user or subject → `restart_paging`; malformed or bad MAC → `invalid`.

### 5.8 Credentials (`src/cred.rs`)

`credential(user_id) = base64url(HMAC-SHA256(engine-key, user_id bytes)[0..16])` (22 characters). Verified by recomputation; nothing is stored. Issued by `register` (header `X-Credential`) and by the migrator for exported users. A deleted user's credential still authenticates; the actor check then answers `not_found`.

### 5.9 HTTP interface

| method, path | body | answer |
|---|---|---|
| `POST /v1/act` | the `USER-ACTIONS.md` request object verbatim: `user, action, args, key, client_state?, deadline_ms` (the `Authorization` header carries the credential, absent for `register`) | HTTP 200 with `{"outcome": ..., "result"?: ...}` exactly as the driver must answer; `X-Credential` header on a successful `register`. HTTP 503 (empty) only while no state is loaded. |
| `GET /health` | | 200 once a state is loaded, 503 before |
| `GET /admin/stats` | | JSON: per-action counts by outcome, latency buckets, `db_up`, `unresolved`, state counts, last rebuild duration |
| `POST /admin/rebuild?verify=0|1` | | rebuild and swap; with `verify=1` compute both hashes first and report `{"equal":bool,"live":hex,"rebuilt":hex,"seconds":..}`; writes are paused meanwhile |
| `GET /admin/hash` | | the live state's canonical hash |
| `GET /admin/sample?users=N&posts=N` | | random active user ids and visible-by-author post references (probe tool input) |
| `GET /admin/like_counts` | | `post_id\tlike_count` lines for every live post (oracle input) |

The engine never returns `client_state`. Deadlines: the request's `deadline_ms` bounds the write transaction (section 5.4 step 6); reads finish in microseconds.

Outcome mapping summary: validation → `invalid`; auth/visibility/missing → `not_found`; ownership → `forbidden`; admission → `overloaded`; `db_up=false` or non-coded database error → `unavailable`; unknown commit → `timed_out`; cursor expiry/foreign → `restart_paging`.

## 6. Behaviour pinned for sections 3–5 of the functional spec

### 6.1 Currency
Safety facts and own actions: visible to every read starting after the acknowledgement (apply before ack under one lock). Others' content and like counts: visible at once. A newly followed user's older posts: visible at once (allowed by the spec). Feed sessions: newest first, no duplicates (each page is strictly below the previous page's last id), never partial in practice, never incomplete. Cursors expire after five minutes and are viewer-bound.

### 6.2 Visibility
Exactly `visible()` of section 5.6 and the placeholder rule for comments. Blocks are symmetric for visibility (either flag hides).

### 6.3 Failure
- Overload → `overloaded` before any effect (section 5.1).
- Database down → changes `unavailable` (or `timed_out` for the ones in flight at the crash), every read served complete from memory, `request_outcome` of an unresolved key `unavailable`. **Decided:** complete, unmarked feed pages in this state are acceptable.
- Engine down → every action fails at the driver (`unavailable`) until Docker restarts it and the rebuild completes.
- Deadlines: reads answer in microseconds; a change answers within its deadline or `timed_out`.
- Recovery: automatic (section 5.5); after it, every acknowledged change is present (it was committed before acknowledgement) and every unknown one is resolved by the rebuild.

### 6.4 Durability
Every acknowledged change is in a committed transaction with `synchronous_commit=on`, `fsync=on`, including its request outcome. Derived state is rebuilt from the tables at every start and never read from anywhere else.

## 7. Driver (`src/bin/driver.rs`)

**Decided: pass-through.** The engine's `/v1/act` accepts the harness's request object and answers the harness's answer object, so the driver encodes by attaching the user's credential and decodes by reading the outcome from the bytes it returns. This is the more efficient option: no re-serialisation of 64k post views per second.

- HTTP/1.1 server on `0.0.0.0:7700` (hyper, keep-alive). A hyper client to `ENGINE_URL` with a pool of persistent connections (no cap below the harness's concurrency; idle timeout 60 s).
- Start: load `/secrets/credentials.tsv` into `HashMap<Uuid, [u8;22]>`; if the file is missing, start with an empty map (the harness may be registering users only) and retry loading every second until it appears.
- `GET /ready`: `200` iff the engine's `GET /health` answers 200 (cached for 500 ms) and the credentials file was loaded; else `503`.
- `POST /act`:
  1. Read the body; parse only `user` (nullable uuid) and `deadline_ms` with a `serde` struct that ignores other fields (no copy of `args`).
  2. If `user` is non-null and has no credential in the map → answer `{"outcome":"not_found"}` (this device cannot act as a user it does not know; the engine would answer the same).
  3. Send `POST {ENGINE_URL}/v1/act` with the original body bytes and `Authorization: Bearer <credential>`; timeout `deadline_ms` (falls back to 5,000 if absent).
  4. Engine HTTP 200 → answer 200 with the engine's body bytes unchanged; if `X-Credential` is present and the request was a `register`, insert `(result.user_id → credential)` into the map, parsing just `result.user_id` from the body. Engine 503 or connection error → `{"outcome":"unavailable"}`; timeout → `{"outcome":"timed_out"}`.
  5. The driver never retries, never caches answers, keeps no per-user state beyond the credential, and never inspects `result` except for the register case above.
- CPU expectation at 8×: ≈ 2,000 requests/s of header handling and byte copying: well under 0.3 CPU.

What would change under decode/re-encode: step 4 would deserialise the body into `wire::Answer` (tagged by action) and serialise the harness answer; the engine's wire format could then differ from the harness's. Everything else is identical.

## 8. Migrator (`src/bin/migrate.rs`)

Input: `/export` as `USER-ACTIONS.md` section 7 describes. Steps, each timed and logged:

1. Wait for the database (up to 120 s) and apply `sql/schema.sql` and `sql/functions.sql`.
2. Refuse unless every table is empty (exit 2) unless `--replace` (truncate first).
3. Read `manifest.json`; for each table verify the file's SHA-256 while streaming it (exit 3 on mismatch or row-count mismatch).
4. Load each table with `COPY <table>(<cols>) FROM STDIN` (text format) on one connection, streaming line by line with field selection and rewriting (`src/copytext.rs` passes escaped fields through untouched; only fields the migrator interprets are unescaped and re-escaped):
   - `users.tsv` (9 cols) → `users(id, handle, display_name, state, version, created_at, deleted_at)` with `version = 1`; `feed_mode`, `graph_version`, `active_followees` dropped.
   - `handles.tsv` → `handles(handle, user_id, created_at)` for every row regardless of `state` (a reserved handle is taken). Additionally, for rows with `state='ACTIVE'` whose user exists, a `request_results` row `(zero uuid, registration_key, 'register', NULL, 'ok', {"user_id": user_id}, created_at)`. A `RESERVED` handle whose user row is absent is loaded as taken and its key is not recorded (logged as a warning; the current system would complete it on retry, this one answers `invalid` handle taken — a known, benign difference that exports of a quiet system do not contain).
   - `follows.tsv` → as is (5 cols).
   - `posts.tsv` (9 cols) → `posts(author_id, post_id, post_ts, body, media_key, state, entity_version, deleted_at)`; `post_week` dropped; assert `post_ts == uuid timestamp` (exit 3 if not).
   - `likes.tsv`, `blocks.tsv` → as is.
   - `comments.tsv` (12 cols) → drop `path`.
   - `request_results.tsv` → `(actor_id, request_key, action, NULL, outcome, result, created_at)` translated per the table below; rows whose stored status is not 200/201 are skipped (the current system never stores them); duplicate `(actor, key)` keep the earliest `created_at` (logged). `registration` rows are keyed by the zero actor like the handles-derived ones; `ON CONFLICT DO NOTHING` (same content).
5. `ANALYZE`.
6. Credentials: read or create `/secrets/engine-key` (section 3.4); write `/secrets/credentials.tsv.tmp` with one `user_id\tcredential` line per `users` row, rename to `credentials.tsv`.
7. `POST {ENGINE_URL}/admin/rebuild` and wait (timeout 240 s); then `GET /admin/stats` and compare state counts to the manifest's row counts (users, follows, posts, likes, blocks, comments; requests ≥ request_results rows) → exit 4 on mismatch.
8. Exit 0 with a summary (rows per table, seconds per step, total).

Translation of stored responses (`operation`, old `body` → `action`, `result`):

| old `operation` | `action` | `result` |
|---|---|---|
| `create-post` | `create_post` | `{"post_id": body.post_id, "created_at": body.post_ts as RFC 3339 ms}` |
| `post` | `delete_post` | `{}` |
| `follow` | `follow` if `body.active` else `unfollow` | `{}` |
| `like` | `like` / `unlike` | `{}` |
| `block` | `block` / `unblock` | `{}` |
| `profile` | `change_display_name` | `{}` |
| `account` | `delete_account` | `{}` |
| `comment-create` | `comment` if `body.comment_id == body.root_id` else `reply` | `{"comment_id": body.comment_id}` |
| `comment` | `delete_comment` | `{}` |
| `registration` | `register` (actor = zero uuid) | `{"user_id": body.user_id}` |

Expected duration on the sample: COPY ≈ 10 s (with the primary keys in place), credentials < 1 s, rebuild < 10 s: well inside the 5-minute limit even on a slow disk.

## 9. Tests and evidence

### 9.1 Unit and property tests (`cargo test`)
- Feed merge, author page, comments, replies order: random small graphs and post sets vs a naive implementation (filter + sort), including deleted posts/authors, blocks, the window bound and continuation pages (no duplicates, strictly descending across pages).
- Visibility table: every combination of viewer/author state, post state and block flags.
- Apply idempotence and version ordering: applying rows in shuffled order yields the same canonical hash.
- Cursor sign/verify/expiry/foreign-viewer; credential derivation; COPY TEXT escape round trip; JSON string escaping; UUIDv7 generation monotonic; RFC 3339 formatting.

### 9.2 Rebuild-equivalence (standing check)
`make verify` → `POST /admin/rebuild?verify=1` must report `equal: true`. Run after the smoke test, after a probe, and after the fault scenarios. This is the executable statement "the served state is a pure function of the tables".

### 9.3 Differential oracle (`check oracle`)
On a quiescent stack: sample 300 viewers (uniform) and 100 viewers weighted by followee count, 200 post references, 100 posts with comments. For each, evaluate `sql/reference.sql` against the database and the engine's answer through the driver (`read_feed` first and second page, `read_author_posts`, `read_post`, `read_comments`, `read_replies`, `list_following`, `lookup_user`), comparing ids, order and every rendered field; compare `/admin/like_counts` with the SQL count for every live post; compare every `request_results` row with `request_outcome`. Any difference fails the run and prints the first ten.

### 9.4 Smoke scenario (`tests/smoke.sh`, through the driver)
Register two users and a third; follow; post; feed shows it at once; like, count 1, `viewer_liked`; unlike; retry a `like` with the same key twice (count stays 1), `request_outcome` of that key; block hides posts both ways and turns comments into placeholders; delete post hides it and its comments page answers `not_found`; comment, reply to depth 63 then `invalid`; reply to a deleted comment `invalid`; delete comment → placeholder keeps its place; `change_display_name` visible in post views; `delete_account` hides the author and keeps the handle taken (`register` with it → `invalid`); feed paging over a user following an author with 120 posts: three pages, no duplicates, descending, `next_cursor` null at the end, expired/foreign cursor → `restart_paging`; `list_following` paging; 5,000-follow cap; oversized text `invalid`; deleting another's post `forbidden`.

### 9.5 Probe (`check probe`)
Open-loop scheduler at `--multiplier` × the section-6 rates for `--seconds` (default 30) through the driver, using `/admin/sample` for targets, reporting per action: count, outcomes, p50/p95/p99 from scheduled time, plus driver and engine CPU (from `docker stats`). Used at 1× for 30 s only in step 2; the coordinator runs the real measurements.

### 9.6 Fault scenarios (`tests/faults.sh`)
1. `docker compose kill -s SIGKILL db` during a 1× probe: reads keep answering `ok`; changes answer `timed_out` (a handful) then `unavailable`; after Docker restarts `db`, writes resume within seconds, `unresolved` drains (rebuild if non-empty), a same-key retry of a `timed_out` change returns `ok`; `make verify` equal.
2. `docker compose kill -s SIGKILL engine` during a burst of writes: `/ready` 503 until restart; after restart every acknowledged change is present (oracle on the written keys) and same-key retries return the original outcomes; `make verify` equal.
3. `docker compose stop db` for 60 s under a 1× read-heavy probe: zero read errors, 100% write `unavailable`, recovery after `start`.

### 9.7 Evidence recorded in `LOG.md` for step 3
Build and migration timings on the sample export, rebuild time, probe latencies at 1×, the smoke and oracle results, the fault scenarios' observations, `cargo test` summary, and the list of known gaps.

## 10. Fidelity to the current system (choices settled by its behaviour)

- Profile lookups require the viewer to be active and answer `not_found` for deleted or blocked-either-way subjects; `lookup_handle` of a deleted user's handle is `not_found` (the handle stays taken).
- `follow` of a deleted or blocked user is `not_found`; `unfollow` only checks self-follow; `block`/`unblock` require an existing active target.
- `delete_post` checks ownership before existence (`forbidden` for another author's reference even if the post does not exist).
- `unlike`/`unfollow`/`unblock` of a non-existent edge are `ok` with no change.
- `list_following` is sorted by user id, 100 per page, and includes deleted followees.
- `read_comments` 50 per page newest first by comment id; `read_replies` 100 per page in DFS order with replies oldest first by comment id (the current `ltree` path order).
- Only `ok` outcomes are recorded; a retry with the same key and different content is `invalid` (the current system's 409).
- Registration keys live under the zero actor; `register` is idempotent by key with content check.

## 11. Build order for step 2 and the acceptance checklist

1. Schema, functions, `copytext`, `json`, `cursor`, `cred` with their unit tests.
2. `state`, `rebuild`, `read` with the property tests; the engine binary serving reads from a rebuilt state; `/admin/*`.
3. `write` and the engine's database pool, health task, unresolved handling and rebuild pausing.
4. Migrator; `make migrate` on the sample export; `make verify`.
5. Driver; `tests/smoke.sh`; `check oracle`.
6. `check probe` at 1× for 30 s; `tests/faults.sh`.
7. `LOG.md` step-3 report; commit.

The prototype is viable for the coordinator's step 4 when: `make build && make up && make migrate && make driver` completes with `/ready` 200 in under five minutes from the start of `migrate`; the smoke scenario, the oracle and `make verify` pass; the 1× probe shows no errors; both fault scenarios recover by themselves.
