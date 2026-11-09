> Experiment brief. References to the agent workflow describe the experiment; the accompanying code directories contain source snapshots.

# Experiment 1

A sharded social-network service on PostgreSQL, with a load benchmark and an independent correctness oracle. The service does not meet the benchmark's goals. Your task is to propose **one substantial architectural change** that moves it towards them, implement it, measure it with the benchmark, and record what happened in `LOG.md`.

## Scope of what you may use

Everything you need is in this directory and in the prompt you were given. **Do not look outside this directory**: do not read other projects, repositories, notes, memory, documentation or history elsewhere on this machine. Do not search for or rely on any context beyond this directory and your prompt. Work, build, run and record only here.

This directory is a git repository; its first commit is the state you were given. **Commit as you go** — after each meaningful step (a design decision, a working build, a probe, the benchmark run, the log) — with messages that say what changed and why. Do not add remotes, do not look at any other repository, and do not rewrite history.

## Goals, in priority order

The benchmark is `make run`: profile `laptop-v4-quick` at 1.0× of the reference workload (30 s warm-up, 120 s measurement, 30 s drain, then oracle and history checks; about six minutes).

1. **Correctness.** The oracle, history and live-history checks pass, and in the measured window request errors are below 0.5% of requests and partial feed pages below 0.5% of feed pages.
2. **Latency.** Full home-feed page p95 ≤ 250 ms; durable post-create p95 ≤ 100 ms; post delivered to the last PUSH recipient p99 ≤ 5 s; like-counter propagation p99 ≤ 2 s; queues bounded (no positive backlog growth).
3. **Headroom.** Once 1 and 2 hold at 1.0×, the error rate at 2× (`make run MULTIPLIER=2`) is below 0.5%.

A change that regresses a higher goal is not an improvement even if it helps a lower one.

### Where it stands (baseline, `baseline/`)

| Metric | Baseline at 1.0× | Goal |
|---|---:|---:|
| Request errors | 50.6% (16,791 of 33,193; 429 admission, 503 authority unavailable, 504 deadline) | < 0.5% |
| Partial feed pages | 0.05% | < 0.5% |
| Home feed, successful full page p95 | 503 ms | ≤ 250 ms |
| Post create, successful p95 | 167 ms | ≤ 100 ms |
| Post → last PUSH recipient p99 | 21.2 s | ≤ 5 s |
| Like counter propagation p99 | 21.9 s | ≤ 2 s |
| Oracle / history / live-history | pass / pass / pass | pass |

Under load the `api` (0.60 CPU) and `control` (0.20 CPU) containers are pinned at their caps and throttled 100% of the time; the shards use about 0.35 CPU each of their 0.75; the workers are nearly idle. Per-service CPU is in `baseline/probe-summary.json`; the full run is in `baseline/benchmark-laptop-v4-quick-0.json` and `baseline/gates-laptop-v4-quick-0.json`.

## Research direction

This experiment studies what changes when software is written by agents rather than people.
- Systems written by people are built from general, layered components with stable interfaces, because people have to understand, reuse and maintain them. Each layer hides detail from the next. That keeps the system comprehensible, but it costs performance: indirection, copying, generic code paths, and optimisations that are impossible because no layer sees the whole picture.
- An agent is not bound by that constraint. It can write many specialised implementations instead of one general one, and merge layers so that each piece of code is shaped by everything known about its context: the data's types and distributions, the access patterns, the workload, the hardware. It resembles what a compiler does with inlining and specialisation, applied to the architecture of a whole system. Writing and maintaining many tailored variants is prohibitive for people; for an agent it is mostly compute.
- In this model, design intent lives in specifications (invariants, contracts, cost models, workload descriptions), and code is a generated artifact, regenerated when requirements or the workload change.
- Correctness rests on executable evidence, not on readable structure. Every variant must pass the contracts: the API contract, the oracle and history checks, the acceptance suites, and the fault-tolerance model with its tests. You may add your own property tests, fault injection, deterministic simulation or workload replay to cover what you change.
- Keep a boundary where it contains the damage of a bug or keeps test evidence valid after a change. Remove it where it only served human readability.
- This applies most safely to parts whose state can be rebuilt or whose behaviour is fully specified. Parts that hold irreplaceable state, or behaviour that others depend on but that isn't written down, stay general and stable and change cautiously.

Use this direction to choose the solution space you search. The rules below still bound it.

## Rules

**Must hold**
- The API contract in `api/openapi.json`: endpoints, status codes, idempotent mutations by request key, cursor behaviour, and exact visibility (a viewer sees exactly the posts that current follows, blocks, deletions and user states allow), with the one exception the fault-tolerance model below defines for feed pages when an owner is unavailable. The oracle and history checks are the operational definition for a healthy system; a change that makes them fail is wrong, not "a tradeoff".
- The fault-tolerance model below. It is the rule; the existing fault tests are one way of checking it.
- Durability: `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, all state WAL-logged. No unlogged tables, no tmpfs-backed data, no acknowledging a write before it is durable.
- PostgreSQL remains the datastore. You may add extensions or patch its source (`Dockerfile.pg16k`), and change schema, indexes, placement, materialisation, batching, query shapes, caches, service boundaries, processes and container resource allocation.
- The resource envelope in `compose.yaml`: the serving containers' `cpus` and `mem_limit` may be moved between services but their totals may not grow (4.95 CPU, 6.19 GiB). The Docker VM is 6 CPUs / 10 GiB.
- **The benchmark is fixed.** Do not change `src/bench/` (workload, profiles, preflight, oracle, history checks, evaluation), the fixture generator (`src/bench/fixture.rs`), the `bench` service, or the `preflight`/`probe`/`run` targets. The trace hash printed in `benchmark-*.json` must remain `digest-50f26ebb83c23135a8f8`. If you believe the benchmark itself is wrong, write down why in `LOG.md` and stop; do not work around it.
- **No overfitting to this dataset.** Policies may use broad statistics of the data (degree distributions, activity skew, the ratio of hub authors), but must not encode constants read off this particular fixture (its number of hubs, thresholds that happen to split this graph, specific users or posts). Specialising to the workload and the data as they are described (distributions, skew, the read/write mix, the rates) is what the research direction asks for; hard-coding incidental facts of this particular sample (specific users or posts, the exact number of hubs, thresholds that only happen to split this dataset) remains overfitting.

**Fault-tolerance model**

The design must keep these guarantees under the failures listed. How it does so is up to you; the reference fault tests check today's design and change with it.

Failures to tolerate, in any combination:
- Any process — the API, the workers, the pooler, any component you add, any database — crashes at any point, including being killed outright, and later restarts.
- Any component is unavailable or too slow for a while.
- A response is lost after its work was committed; messages are lost or delivered twice; clients retry with the same request key.
- Ownership of data moves between shards, so routes and caches can be stale.
Out of scope: loss of the machine or its disk, and malicious components.

Guarantees:
1. **Durability.** A write acknowledged with 2xx survives any crash and restart (see the durability rule above).
2. **Every effect happens once.** A request key's effect is applied at most once, and a retry with the same key returns the original result and IDs, also after a lost response. Every acknowledged write appears exactly once in everything derived from it, such as feeds and counters.
3. **Never wrong; degrade rather than fail.**
   - No read ever returns content the visibility rules forbid as of the request's start (follows, blocks, deletions, user states), whatever has failed.
   - Reads that gather items from several owners — the home feed and its continuations — degrade instead of failing when some owner is unavailable. They return the items they can fully verify, leave out every item they cannot (an item whose post owner, or whose viewer–author block-pair owner, is unreachable), and mark the page as degraded so the client knows posts may be missing. Within one pagination, order and no-duplicates still hold. Omitted posts are not lost: once the owner is back, a fresh read shows them. Continuing a degraded pagination does not have to go back for them. The degraded marker is part of the API contract; adding it to `api/openapi.json` is part of implementing this.
   - Reads whose own subject is unavailable fail with 503 (504 at the deadline): the viewer's own state and follows, a requested post, a requested author's timeline. Writes need their owner and fail with 503 when it is unavailable.
   - Apart from degraded pages and the existing budget-limited `partial=true`, a successful read is complete.
4. **Convergence.** When failed parts return, all derived state converges to what the authoritative data implies, automatically, and queues drain. The freshness goals apply in healthy operation.
5. **Limited blast radius.** A failure affects only the requests that need the failed part. With one shard down, feed reads for viewers on the other shards still succeed, degraded where they must be.
6. **Safe ownership changes.** No request reads or writes at a component that is no longer the owner of its data.
7. **Gaps are declared, never skipped.** If the design detects that derived state may have been lost, it stops, says so, and rebuilds.

How compliance is shown:
- Each proposal explains how the design meets these guarantees under these failures.
- Tests exercise every failure class against the design's own components: a crash at each step that changes durable state, killing each database (including one while feeds are being read: degraded pages with no forbidden content, other requests unaffected, then recovery), a lost response followed by a same-key retry, and a stale route.
- `tests/acceptance/fault-matrix.sh` with `admin fault-probe` (`src/admin/faults.rs`) is the reference test set for today's design. Adapt and extend it as the design changes, but don't drop a failure class. Changes to these tests are part of the proposal the user approves.
- Today's implementation answers a feed read with 503 when an owner is down; making it degrade as described above is part of meeting this model.

**How to think about changes**
- **Engineering cost is effectively zero.** All of this code is written, rewritten and maintained by AI coding agents, so the amount of work a change takes, its size, and the complexity it adds are not reasons to prefer or avoid it. Judge options only by what they can achieve for the goals, within the rules above. Any part of the implementation can be redesigned or replaced, up to and including the whole system, if that is where your analysis leads.
- **Search widely, then choose.** Don't settle on the most obvious targeted fix just because it is cheap or safe. Before proposing, explore a broad range of options, including ones that restructure the system and ones nobody has tried here yet, and pick the one with the largest expected gain towards the goals. A bold change that is well reasoned and fails is a useful result. Small fixes and defect repairs are welcome alongside a larger change, but they should not be the whole stage.
- Every proposal includes the alternatives you considered and why you chose this one over them.

**How to work**
- **Each stage is approved by the user twice.** First write the stage's proposal into `LOG.md`, commit it and stop; implement nothing until the proposal is approved. After the measured runs, complete the log, commit it and stop again; the user decides whether the result is accepted and whether another stage starts.
- One substantial architectural change per stage: something that changes where data lives, when it is materialised, how reads are assembled, or how services divide the work — not a collection of parameter tweaks. If your change needs preparatory refactoring, that is part of the same experiment.
- Measure before you decide. `make probe` (under a minute) shows whether a bottleneck moved; `make run` (six minutes) is the number that counts. Run the full benchmark once for your final state; run it a second time only if the result is within run-to-run noise (about 1–2 percentage points of error rate, about 1% of p95) and the verdict depends on it.
- Every benchmark step is supervised (`scripts/supervise.py`, used by the `make` targets). It refuses to start when the environment is broken, streams the step's output with elapsed times, prints the live error rate and latency every 10 s during a run's trace, and **stops the step early** when it is going to fail or time out: a phase over its limit, no progress, a statement stuck on a shard, a service that exits or restarts, or at 1× a live error rate that already rules out the 0.5% goal. It then cleans up, saves the service logs and tells you how to recover. Time limits: probe 2 min, `make run` 9 min at 1× and 12 min at 2× (plus 3 min for the automatic resume), `make reseed` 5 min, `make resume` 3 min, `make acceptance` 4 min, build + `make restart` 8 min, fault matrix 15 min.
- Run long steps (`make run`, `make reseed`, the fault matrix) in the background and tail their log, `results/runs/latest/supervisor.log`, instead of blocking on them. A stopped step is recorded in `LOG.md` with the supervisor's reason and retried at most once.
- Record the outcome in `LOG.md` whether or not it improved anything. A clearly explained failure is a useful result.

## Current architecture

- **Five PostgreSQL 18.3 instances** (custom build with 16 KiB pages): a `control` database and four `shard` databases. Users, block pairs and comment threads are assigned to 256 buckets per namespace by SHA-256 of their IDs; `control.ownership` maps each bucket to a shard. Every shard transaction first calls `check_fence(namespace, bucket, epoch)`, so a stale route fails rather than reads or writes the wrong shard.
- **One Rust binary** (`src/`) run as several services: `api` (TLS HTTP on 8443, axum, blocking `postgres` clients on a thread pool, routes each request to the owning shard through PgBouncer), `worker0..3` (one per shard), `admin` (migrations, seeding, readiness, metrics, media stub) and `bench`.
- **Writes** are SQL functions in `migrations/002_mutations.sql`: single-owner transactions keyed by request key (`request_results`), writing the row and an `outbox` event in the same commit. Each shard's worker captures committed outbox events via logical decoding into an ordered `journal`, and relays each shard's journal to every other shard's `inbox_events` with per-source offsets and acknowledgements.
- **Feeds** are hybrid. Authors with fewer followers than a threshold (`users.feed_mode = 'PUSH'`) are fanned out by the destination shard's worker into that shard's `feed_g_<generation>` table (partitioned by week) using the local reverse-follow index; a follow of a PUSH author triggers a backfill. Authors above the threshold are `PULL` and are read from their own `posts` at request time. Likes are counted as per-shard `like_parts` that are relayed and summed.
- **A home-feed read** (`src/api/service.rs`, `feed`): read the viewer's state and active follows in one snapshot transaction; classify followees PUSH/PULL; merge the local materialised feed stream, the viewer's own timeline and one timeline stream per PULL author with a max-heap on `post_id` (UUIDv7, time-ordered), refilling 32 candidates per stream from the owning shards; then, per batch of 64 candidates, re-check follow version, author and viewer state, block pairs (on the pair-owning shard), post liveness and like sums against current authority, and hydrate bodies. The request deadline is 500 ms; discovery stops at 400 ms or 2,000 examined candidates and returns `partial=true`. The API admits 64 concurrent requests and answers 429 beyond that.
- **Pooling:** PgBouncer in transaction mode, 12 server connections per database, 512 client connections. Routes are cached in the API for 30 s; refreshing a route opens a new connection to `control`.
- **Workers** run loops per shard: capture, heartbeat, FANOUT, BACKFILL, relay-0..3, maintenance (retention, feed-generation rebuilds, queue pruning). Their health is in `consumer_health`; the API's `/ready` and the benchmark preflight check it.

## The workload

Open-loop trace at 1.0×: home feed first page 160/s (80% uniform viewers, 20% degree-weighted), feed continuation 40/s, post create 2/s (activity-weighted authors), set like 50/s (20% on the hottest 100 posts), follow change 2/s, block change 0.5/s, comment create 2/s, post delete 0.1/s, direct post read 10/s, author timeline 10/s. The dataset (`laptop-v4`) has 50,000 users, 2.5M follow edges with a heavy-tailed follower distribution (a few dozen authors are above the PULL threshold; the largest has 20,000 followers), 250,000 posts, 500,000 likes, 25,000 comments and 5,000 blocks; it seeds to about 3.5 GiB. Each `make run` restores it before measuring.

## Running

The stack is built, seeded and running. Docker Desktop must have the VM at 6 CPUs / 10 GiB. Nothing else heavy may run on the machine during a measurement.

| Command | Time | What it does |
|---|---|---|
| `make checks` | ~5 s | Environment health only: WAL archiving working, `pg_wal` not ballooning, Docker disk free, all services running, no leftover bench containers, host load. |
| `make preflight` | ~10 s | `make checks` plus the bench's own preflight: VM size, running binaries match the image, API ready, dataset and all 36 worker loops healthy. Names the fix if not. |
| `make probe` | ~50 s | 30 s of load at 1.0× on the current data; prints per-endpoint error %, p50/p95, status codes and per-service CPU/throttling. No reseed, no oracle. `PROBE_SECONDS=60`, `MULTIPLIER=2` are accepted. |
| `make run` | ~7 min | The benchmark: reseed, trace, oracle, history; then a one-screen summary of every goal, the run's files and logs kept in `results/runs/<id>/`, a row added to `results/runs/index.tsv`, and the admission fence lifted (no separate `make resume`). Before reseeding it restarts `pooler`, `api`, the workers, `metrics` and `media`, so every run starts from the same process state as well as the same data. `MULTIPLIER=2` for the headroom run. |
| `make reseed` | ~2 min | Restores the fixture from any state — after the acceptance suites, a stopped run, an incomplete seed or a fenced stack — and leaves the stack open. The way back to clean data for probes. |
| `make resume` | ~1 min | Lifts the admission fence after a completed run (`make run` already does) or after the fault matrix. It re-checks the current data first, so after anything else use `make reseed`. |
| `make restart` | 1–5 min | After changing Rust code: rebuild the application image and recreate `api`, workers, `metrics`, `media`. |
| `make build` then `docker compose up -d control shard0 shard1 shard2 shard3` | long | After changing `Dockerfile.pg16k` (PostgreSQL itself); data volumes persist. |
| `docker compose run --rm --no-deps admin migrate` | seconds | Applies new files in `migrations/` (applied files are hashed; editing an applied file is refused — add a new migration, or reset and reseed with `make start` after `scripts/reset.sh --destroy-volumes`). |
| `make results` | seconds | Copies the whole results volume into `./results/` (rarely needed: each run keeps its own files in `results/runs/<id>/`). |
| `make acceptance` | ~1 min | API, paging and contract acceptance suites (31 cases: durable retries, exact paging, cursor resets, deadlines, blocks, deletions) against the running stack. They mutate the dataset and cannot be repeated on the same data: follow them with `make run` (which reseeds) or `make reseed`. Run them if your change touches API or feed semantics. |
| `tests/acceptance/fault-matrix.sh` | ~10 min | The reference fault tests for the fault-tolerance model (worker crashes at each pipeline step, a killed shard, recovery); run them, adapted to your design, whenever a change touches how components fail, recover or talk to each other. It leaves admission fenced: `make resume` afterwards. |
| `make status`, `make logs SERVICE=api`, `make stop` | | |

Each `make run`, probe, reseed and acceptance step writes `results/runs/<id>/` (`results/runs/latest` points to the newest): `supervisor.log` (everything the step printed, with elapsed times and live samples), `outcome.json` (completed or stopped, the reason, phase times, live samples), `summary.json` (every goal with observed value, limit and pass), `logs/*.log.gz` (service logs for the step, with error-pattern counts in `outcome.json`), and the bench's own files:
- `benchmark-laptop-v4-quick-0.json` — per-endpoint `offered`, `errors`, `partials`, `status_counts`, `p50_ms`/`p95_ms`/`p99_ms` (all requests), `successful_p95_ms`, `full_page_p95_ms`; `trace_hash`.
- `gates-laptop-v4-quick-0.json` → `gates.*` — each goal with `observed`, `limit`, `pass`.
- `oracle-laptop-v4-quick-0.json`, `history-oracle-…`, `live-history-…` — `pass` booleans and scope.
- `phases-laptop-v4-quick-0.json` — seconds per phase; `services-…jsonl` — per-second per-service CPU, memory, SQL and cgroup counters; `probe-summary.json` — the last probe.

Notes: a `make run` replaces the dataset, so anything you inserted by hand is gone. Database ports are not published; use `docker compose exec shard0 psql -U postgres social`. Secrets (CA, API tokens, DB passwords) are generated into the `secrets` volume; the bench trusts the CA. Compose project name is `synth-public-e1-s05`.

## Recording

Write `LOG.md` as you go. It must end with:
1. **Proposal** — the change, why you expect it to help given the baseline evidence, what you expect to move.
2. **What was built** — files touched, schema and resource changes, anything you tried and abandoned.
3. **Result** — a table like the one above with baseline, your run and the goal for every metric; the oracle/history verdicts; the trace hash; per-service CPU from the probe; and the highest clean multiplier if goals 1 and 2 are met.
4. **Verdict and learning** — what moved, what did not, what you would try next and why.

Commit the finished `LOG.md` together with the `results/runs/<id>/` folders of the runs it reports (the large `history-*.jsonl` and `trace-*.json` files are never copied there).
