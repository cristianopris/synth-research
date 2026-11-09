# Distributed Architecture Synthesis research



This is a brief experiment in autonomous distributed architecture synthesis, where I just set
the research direction and the constraints, and an LLM proposes architectures to fit a particular
workload and its design trade-offs.

It makes it clear that it has become feasible to synthesise implementations that fit (even
overfit) a particular workload, even for complex distributed systems. This is POC level, but the
POC goes far enough to show that exploring previously inaccessible corners of the design
trade-off space, such as C-optimised Postgres extensions, has become very cheap. This took only a
few hours of Claude time, but it resulted in 3 very different implemented designs that can inform
a future full-blown re-implementation of an existing complex system.

*Inspired by [Bespoke OLAP: Synthesizing Workload-Specific One-size-fits-one Database Engines](https://arxiv.org/abs/2603.02001)*

```
  Baseline
     |  "Improve performance; keep PostgreSQL and the budget"
     v
+-------------------------------+
| Conventional Distributed      |   API tier -> 4 PostgreSQL shards
| (experiment 1, stages 1-5)    |   feeds built with SQL on the shards
+-------------------------------+
     |  "Redesign from the requirements; target 4x and 8x load"
     v
+-------------------------------+
| Monolithic In-Memory          |   1 PostgreSQL + 1 in-memory engine
| (experiment 2, iteration 1)   |   every read served from memory
+-------------------------------+
     |  "Reads under 1 ms; survive a failure; scale out;
     |   treat PostgreSQL as data structures"
     v
+-------------------------------+
| Specialised Distributed       |   6 PostgreSQL cells with an embedded
| PostgreSQL                    |   C engine, in replicated shard groups
| (experiment 2, iteration 2)   |
+-------------------------------+
     |  "Keep the architecture; optimise it to meet the benchmarks"
     v
   C-Optimised
```

- `baseline/`: one reference specification, implementation and tests.
- [`baseline-architecture.pdf`](baseline-architecture.pdf): the architecture of the baseline system.
- [`ai-architecture-evolution.pdf`](ai-architecture-evolution.pdf): the three architectures, the prompts that led to each, and their measured results.
- `experiments/experiment-01/`: implemented stages 1–5 and their experimental records.
- `experiments/experiment-02/`: iterations 1 and 2, plus the separate optimisation work.
- `verification/`: the independent contract and executable setup (see [`verification/README.md`](verification/README.md)).

See [methodology](#research-methodology) below.

## Use case: a social network

The system under study is the backend of a small social network. Users "register" with a handle and display name, "follow" and "block" other users, write short "posts" (optionally with a media item), "like" posts, and "comment" in threads up to 63 replies deep. The main read is the "home feed": posts from the user and the people they follow over the last seven days, newest first, 50 per page, with "next page" paging into older posts. Users can also read a single post (with its like count and whether they liked it) and read an author's posts. Every change carries a request key, so a retried action is applied once and returns its original outcome.

The rules that matter for correctness are about who sees what, and how soon:

- **Safety facts:** a deleted post, comment or account, and a block, take effect for every read that starts after the action is acknowledged.
- **A user's own actions:** their own posts, likes, follows and comments show in their own reads at once ("read-your-writes").
- **Other users' content:** new posts by followed authors and changed display names may arrive after a short delay ("bounded-stale"), but must always arrive.

The test data, the "fixture", is a seeded social graph. At 1× data (the "laptop-v4" fixture) it has about 50,000 users, 250,000 posts, 2.5 million follows and 500,000 likes. Load is stated as a multiple of the baseline request rate: at 1× the workload generator issues about 280 user actions per second, mostly home-feed reads, so 4× is about 1,100 and 8× about 2,200 per second. The full user-level contract is in [`experiments/experiment-02/iteration-02/spec/FUNCTIONAL-SPEC.md`](experiments/experiment-02/iteration-02/spec/FUNCTIONAL-SPEC.md).

## Experiment index

| Experiment | Directory | What it does |
|---|---|---|
| Baseline | [`baseline/`](baseline) | The starting system: one reference specification, implementation and tests, sized for a quick run within a fixed resource budget. Its architecture is described in [`baseline-architecture.pdf`](baseline-architecture.pdf). |
| Experiment 1, stage 1 | [`experiments/experiment-01/iteration-01/`](experiments/experiment-01/iteration-01) | Shard-side assembly of home-feed pages. Errors fell from 50.6% to zero at 1×; the bounded-backlog gate still failed. |
| Experiment 1, stage 2 | [`experiments/experiment-01/iteration-02/`](experiments/experiment-01/iteration-02) | A control-free, notification-driven event path. The p99 time for a like to show in the like count ("counter") and for a new post to reach followers' feeds ("push") fell from about 1.5 to 1.8 s to 0.2 s. |
| Experiment 1, stage 3 | [`experiments/experiment-01/iteration-03/`](experiments/experiment-01/iteration-03) | A per-source relay and hydrate-index fix. 1× goals improved, but 2× failed at 26.7% errors. |
| Experiment 1, stage 4 | [`experiments/experiment-01/iteration-04/`](experiments/experiment-01/iteration-04) | Redivided the resource envelope and bounded API heap and route refresh. No improvement; 90% errors at 2×. |
| Experiment 1, stage 5 | [`experiments/experiment-01/iteration-05/`](experiments/experiment-01/iteration-05) | **Conventional Distributed.** A fault-tolerance model with tiered consistency (safety facts exact, own actions read-your-writes, others' content bounded-stale) and round-based shard RPC. Zero errors at 1× and 2×; accepted as experiment 1's outcome and the reference for experiment 2. |
| Experiment 2, iteration 1 | [`experiments/experiment-02/iteration-01/`](experiments/experiment-02/iteration-01) | **Monolithic In-Memory.** Redesign from the functional specification: one PostgreSQL datastore plus one Rust engine holding serving state in memory. Viable at 4× and 8×. |
| Experiment 2, iteration 2 | [`experiments/experiment-02/iteration-02/`](experiments/experiment-02/iteration-02) | **Specialised Distributed PostgreSQL.** Horizontal scaling with specialised PostgreSQL serving cells in replication groups. Results are reported for the C-Optimised version. |
| Experiment 2, iteration 2 C-Optimised | [`experiments/experiment-02/iteration-02-optimisation/`](experiments/experiment-02/iteration-02-optimisation) | **Specialised Distributed PostgreSQL, optimised.** A separate optimisation round on iteration 2's architecture and original goals. Same architecture, with fault tolerance fixed in the C serving engine; results [below](#results). |

Experiment 1's results are in each stage's `evidence/results.json`.

## Verification and documents

The independent verification harness, what it is for, what a run does and how to run it are
described in [`verification/README.md`](verification/README.md). The results are below, and
[`ai-architecture-evolution.pdf`](ai-architecture-evolution.pdf) shows each architecture with its
measured performance. Every document in this package is listed in [`DOCUMENTS.md`](DOCUMENTS.md).

## Results

Consolidated results from the independent verifier for stage 5 (the reference system from
experiment 1) and the two experiment 2 versions. The runs in the main table used the same
verifier build on the same machine. The scaling series used an earlier build of the verifier
and are listed separately.

The systems compared:

- **Stage 5, Conventional Distributed:** four PostgreSQL shards with an API tier and relay
  workers; feeds are assembled with SQL on the shards.
- **Iteration 1, Monolithic In-Memory:** one PostgreSQL database plus one engine that serves
  every read from in-memory indexes.
- **C-Optimised, Specialised Distributed PostgreSQL:** PostgreSQL cells with an
  embedded C serving engine, replicated in shard groups.

### How to read the tables

- **Load** is the request rate as a multiple of the 1× rate: 276.6 user actions per second
  (56.6 of them writes), so 4× is about 1,106 and 8× about 2,213 actions per second.
- **Data** is the dataset size as a multiple of the 1× fixture: 50,000 users, 2.5 million
  follows, 250,000 posts and 500,000 likes.
- **Goals:** read p95 ≤ 1 ms, post p95 ≤ 100 ms, errors < 0.5%, under load and in every fault
  window (excluding the first second after each fault). Stage 5 was judged against the earlier
  goal of a full home-feed page within 250 ms.
- **Read p95** is the slowest of the four read kinds: first home-feed page, next home-feed page,
  a single post, and an author's posts. It includes the harness floor of about 0.2 ms.
- **Post p95** is for acknowledged posts.
- **Errors** are "unavailable", "timed out" and "overloaded" answers. **Wrong reads** are reads
  the model-based checker found the specification does not allow.
- **Acked writes lost** are changes the system acknowledged that later disappeared.
- The fault test injects rolling faults (kill, pause or wipe one serving part at a time),
  one per part plus a final kill left down: 7 for the 6-cell version, 3 for iteration 1
  (database and engine). The order is drawn at random for each run.
- Every system ran within the same serving budget of 4.95 CPU and 6,336 MiB. C-Optimised ran
  as 6 cells.

### Runs

| System | Load | Data | Read p95 | Read p99 | Post p95 | Errors (load) | Wrong reads (load) | Serving CPU used | Fault test | Errors under faults | Wrong reads (faults) | Acked writes lost |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Stage 5, Conventional Distributed | 4× | 1× | 105 ms | 145 ms | 86 ms | 15.6% ❌ | 0 | 3.83 cores | crash test only: recovered in 6 s | – | – | – |
| Iteration 1, Monolithic In-Memory | 4× | 1× | 0.19 ms | 0.65 ms | 0.58 ms | 0% | 0 | 0.12 cores | ❌ fail: each fault stops the service | 39.4%; engine kill 100%, database pause 20.3% | 0 | none seen ¹ |
| Iteration 1, Monolithic In-Memory | 8× | 1× | 0.18 ms | 0.41 ms | 0.51 ms | 0% | 0 | 0.20 cores | ❌ fail: each fault stops the service | 38.4%; engine pause 96.9%, database kill 20.0% | 0 | none seen ¹ |
| C-Optimised, Specialised Distributed PostgreSQL | 4× | 1× | 0.35 ms | 0.63 ms | 3.2 ms | 0% | 0 | 0.50 cores | ⚠️ verifier says "meets", but reads after a cell rejoined reached 5.2 ms | 0% (1 error in 219,224 actions) | 0 | 0 |
| C-Optimised, Specialised Distributed PostgreSQL | 8× | 1× | 0.50 ms | 1.01 ms | 15.9 ms | 0% | 0 | 1.04 cores | ❌ narrow fail | 0.24%, 2 pause windows at 2.1% and 3.9% | 1 | 0 |

¹ Iteration 1 does not answer lookups of a request's recorded outcome, so the verifier's lost-write
check could not run; no read showed a missing change. The database was killed and paused but
not wiped in these runs.

### What the results show

1. **Specialised read paths are 200 to 500 times faster than stage 5, on a fraction of the CPU.**
   Stage 5 saturates at 4× load (read p95 105 ms, 15.6% errors, 3.8 cores). The experiment 2
   systems read in 0.2 to 0.5 ms at 4× and 8× on 0.1 to 1 core.
2. **Iteration 1 is the fastest and cheapest, but has no fault tolerance.** One in-memory engine
   over one PostgreSQL reads in 0.18 ms at 8× on 0.2 core. Each fault stops the service, giving
   38 to 39% errors under faults.
3. **Specialised Distributed PostgreSQL survives faults.** At 8× under faults it gave 1 wrong read,
   lost no acknowledged writes and had 0.24% errors. Two short pause windows still miss the error
   goal.
4. **Surviving faults costs CPU and write latency, within the goals.** C-Optimised uses about
   5 times the CPU of iteration 1, and its post p95 at 8× is 15.9 ms against a
   100 ms goal.
5. **Cells add availability, not capacity.** 3, 6 and 12 cells reach the same highest load,
   because every cell applies every remote update, and 2× data stalls writes.

In short, specialisation buys speed and replication buys availability, but no design yet scales
out with more cells.

### Scaling series

These series used an earlier build of the verifier. No faults. Each cell has a fixed 0.4125 CPU and 528 MiB, so the total
serving budget grows with the number of cells (3 cells: 1.24 CPU / 1,584 MiB; 6 cells:
2.48 CPU / 3,168 MiB; 12 cells: 4.95 CPU / 6,336 MiB).

#### Load scaling (1× data)

| Cells | Load 4× | Load 8× | Load 12× |
|---|---|---|---|
| 3 | ✅ read 0.22 ms | ✅ read 0.29 ms, post 13.5 ms | ❌ post 252 ms |
| 6 | ✅ read 0.27 ms | ✅ read 0.37 ms, post 9.0 ms | ❌ post 149 ms |
| 12 | ✅ read 0.39 ms | ✅ read 0.49 ms, post 6.6 ms | ❌ read 1.4 to 1.6 ms |

Adding cells did not raise the highest passing load: every cell applies every remote post and
like-count update.

#### Data scaling (load 8×)

| Data | Cells | Result |
|---|---|---|
| 2× | 6 | ❌ read 0.45 ms, but post p95 615 ms (244 ms counting acknowledged posts only) and errors 0.57% |
| 4× | 12 | not run: each cell's data would be at least as large as at the failed 2× point |

### Notes

1. **One fault run per point.** The cells to fault are drawn at random for each run, so a
   single run does not settle a fault verdict.
2. **The verifier's fault verdict checks only error rates.** It does not apply the 1 ms read
   rule after a cell rejoins, which is why the C-Optimised 4× run is reported as "meets" even
   though reads after a rejoin reached 5.2 ms.
3. **The stage 5 run had generator stalls.** The load generator started an action more than
   2 ms late in 117 of 120 seconds, so the stage 5 figures may also reflect contention on the
   test machine. The iteration 1 run at 4× had stalls in 7 of 120 seconds, just over the 5%
   validity limit.
4. **None of the verifier run records are included in this package.** The tables above are
   taken from those records.

## Research methodology

The experiment asks what changes when LLM agents do the technical research and engineering,
while a human supplies only a broad research direction and the experimental constraints.

```
+------------------------------------------------------------------------+
| Human prompt                                                           |
|   Research direction, workload, resource limits and acceptance goals.  |
|   Changes to the experimental constraints require human approval.      |
+------------------------------------------------------------------------+
         |
         |      AGENTS SELECT, IMPLEMENT AND EVALUATE EACH CANDIDATE
         v
+----------------------+    +----------------------+    +----------------------+
| EXPERIMENT AGENT     |    | EXPERIMENT AGENT     |    | SUPERVISOR AGENT     |
| Choose architecture  |--->| Implement + test     |--->| Measure + assess     |
|                      |    |                      |    |                      |
| Interpret the        |    | Build the candidate; |    | Independent          |
| evidence; select the |    | test behaviour       |    | benchmarks,          |
| next candidate and   |    | locally; record      |    | correctness and      |
| its trade-offs.      |    | implementation       |    | fault tests; assess  |
|                      |    | choices.             |    | against the goals.   |
+----------------------+    +----------------------+    +----------------------+
         ^                                                         |
         |                                                         |
         +------- Measured evidence drives the next decision ------+
```

**Roles**

- **Human:** sets the research direction and constraints, and approves proposals, results
  and the next starting state. The human does not design, implement, benchmark or evaluate.
- **Experiment Agent:** analyses the system and the measurements, considers and ranks
  alternatives, chooses the next architecture, implements it and records the outcome.
  - It is encouraged to look beyond local tuning and may replace the whole implementation.
  - Engineering effort, code size and complexity are not selection criteria; only the
    goals and constraints are.
- **Supervisor Agent:** turns the direction and constraints into the workload, functional
  contract, evaluation rules and resource budget; checks proposals against the rules; runs
  the full measurements and independent verification.
  - It tells the Experiment Agent only facts, constraints, measured numbers and verdicts.
    It never offers diagnoses, hypotheses or design suggestions.

**Research direction:** specialisation, merging the database and application layers,
specifications as design intent, and executable contracts as correctness evidence.

**Experiments**

- **Experiment 1:** changes the baseline in five stages. The agent gets the source code, a
  short architecture brief, the API contract and the benchmark, but not the full
  specification. It measures its own candidates with the supplied benchmark.
- **Experiment 2:** redesigns the system from the functional specification, with stage 5 as
  the reference. The agent builds viability prototypes and runs quick probes; the
  Supervisor Agent runs the full load tests and verification.
  - Iteration 1: one PostgreSQL database plus an in-memory serving engine.
  - Iteration 2: horizontally scalable PostgreSQL cells.
  - C-Optimised: a separate optimisation round on the iteration 2 architecture and goals.
- The verification harness, hidden scenarios and verification reports stay with the
  Supervisor Agent.

**The loop**

1. The Experiment Agent analyses the evidence, ranks alternatives and proposes a candidate.
2. The Supervisor Agent checks the proposal against the rules; the human approves it.
3. The Experiment Agent implements the candidate and runs the checks its protocol allows.
4. Agent-run measurements and correctness checks establish the outcome. Failures and
   limitations are recorded alongside improvements.
5. The Supervisor Agent reports the outcome; the human approves the next starting state.

**Evaluation rules**

- Correctness is checked before latency and capacity.
- Consistency and failure rules changed between stages, so compare each result against the
  contract version that applied to it.
- A valid comparison uses the same specification, fixture (the seeded social graph),
  serving budget, load generator, arrival distribution and measurement window.
- Harness and specification changes are disclosed, since either can change a result on
  its own.
- Failed, interrupted, invalidated and unrun points stay labelled as such.
- The resource ceiling is fixed within a comparison; allocations inside it may change.
- New runs generate a fresh fixture, so dataset identities, shard placement and hashes can
  differ between runs.

**Evidence kept:** specifications, source, notes, aggregate measurements and verdicts. Raw
request histories, service logs and metric samples are not included.
