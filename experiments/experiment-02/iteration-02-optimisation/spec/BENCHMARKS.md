# The coordinator's benchmarks

How the coordinator measures this system. The goals are in `FUNCTIONAL-SPEC.md` section 6; the results of the last measurement are in `RESULTS-ITERATION-2.md`. The coordinator runs these benchmarks itself, on a clean stack built from your commit.

## Common to every run

- **Build and start:**
  1. `docker compose build`;
  2. `docker compose up -d`, which starts the serving services only;
  3. `docker compose run --rm migrate`;
  4. `docker compose --profile harness up -d driver`;
  5. wait for the driver's `GET /ready` to answer 200.

  Migrator start to ready must take ≤ 5 min per 1× of data.
- **Deployment size:** for the scaling series, the coordinator generates the compose file with your `scripts/gen-compose.sh` under the environment `NODES=n CPUS=c MEM=m` (for example `NODES=12 CPUS=0.4125 MEM=528`). Without that environment it uses the committed `compose.yaml`, the default deployment.
- **Budget check:** the sum over the serving containers of their CPU limit (`cpus`, or `cpu_quota / cpu_period`) and of `mem_limit` must be within 4.95 CPU / 6,336 MiB. A serving container without limits invalidates the run. The driver: 1.0 CPU / 1 GiB.
- **Load generator:**
  - open loop, with each action type a Poisson process at its rate (FUNCTIONAL-SPEC "Workload, at 1×"), multiplied by the load multiplier (4× load ≈ 1,106 actions/s, 8× ≈ 2,213, 24× ≈ 6,640);
  - a fixed seeded schedule;
  - busy-polling threads (2 CPUs above 8× load);
  - latency counted from each action's **scheduled** time to the end of its answer, so queueing anywhere counts;
  - a harness floor of p95 ≈ 0.2 ms, included in the 1 ms;
  - a run is valid only if the generator started actions on time (late by more than 2 ms in at most 5% of seconds).
- **Phases of a load run:** 30 s warm-up, 120 s measurement, 30 s drain. Latency and errors are taken over the measurement window. Each read kind's p95 is judged separately: first feed page, next feed page, a post, an author's posts.
- **Correctness checker:** every answer is recorded with its request interval. The checker builds a model from the export plus every recorded change, with its outcome and interval, and checks every read against it. Violation kinds include `post_missing_from_feed`, `like_count_out_of_range` and visibility errors. After each load phase, a quiet phase:
  - reads the outcome of acknowledged changes by key (`request_outcome`), weighted towards changes acknowledged near a fault: nothing acknowledged may be lost, nothing that failed may be applied;
  - re-reads feeds to check convergence.
- **Freshness probes during load:** a new post must reach followers' feeds (p99 ≤ 5 s), and a like count must reach other viewers (p99 ≤ 2 s).
- **Nothing lost (after migration):** 1,000 sampled users; every fact compared with the export (profiles, follows, posts, likes, like counts, blocks, comments, recorded request outcomes, retries).
- **Acceptance scenarios** after load: register, lookup, display_name, follow_list, follow_paging, post_read, delete_post, not_found_equals_not_visible, likes, comments, depth_limit, delete_comment, comments_on_hidden_posts, blocks, feed_paging, paging_after_follow_change, request_outcomes, account_deletion, own_actions_in_feed, others_changes_arrive.

## A. Main runs: the default deployment (committed `compose.yaml`), 1× data, at 4× load and at 8× load

Each run, in order:
1. migrate;
2. nothing lost;
3. the load run;
4. the correctness check;
5. **rolling faults**;
6. the correctness check of the fault run;
7. the scenarios.

**Rolling faults:** a load run at the same multiplier (10 s warm-up, then a measurement of 7 × 25 + 35 s, then 15 s drain), during which:
- every serving container is hit once, in random order. The first fault comes 20 s into the measurement, then one every 25 s. The fault kinds rotate: kill (`docker kill -s KILL`), pause (`docker pause`), and wipe (the container's data volume emptied while the container keeps running);
- 8 s after a kill or pause, the coordinator starts or unpauses the container. A wiped container is not touched again by the coordinator;
- a last fault kills one random container, which stays down to the end of the run;
- the run is judged per fault, in windows:
  - **first second** after the fault: anything may fail;
  - **down** (from 1 s after the fault until the restore): errors < 0.5% of the actions in the window, and no violations;
  - **after rejoin** (the 12 s after the restore): errors < 0.5%, no violations, and read p95 ≤ 1 ms;
  - after the part left down: errors < 0.5%;
- at the end, the coordinator restores the last part and checks that `/ready` answers 200 again.

## B. Load series: 3, 6 and 12 cells × 0.4125 CPU / 528 MiB, 1× data, no faults

- For each size, load runs at rising multipliers, starting at 4× load (8×, 12×, 16×, 24× follow), each on a freshly migrated stack, stopping at the first multiplier where a goal is missed.
- Each run: migrate, load, correctness check.
- The result per size is the highest multiplier at which every goal held. It should grow roughly in proportion to the number of cells.

## C. Data series: 0.4125 CPU / 528 MiB per cell, 8× load, no faults

- **2× data on 6 cells** and **4× data on 12 cells**. Each count in the Data table is multiplied, with the same distributions, and exported afresh in the current system's export format.
- Each point: migrate (≤ 5 min per 1× of data), nothing lost, load, correctness check. All goals apply.
