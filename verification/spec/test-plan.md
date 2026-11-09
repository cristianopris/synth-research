# Verification test plan

## Terms

- **Load 1×** = the spec's reference workload (FUNCTIONAL-SPEC "Workload, at 1×"): 276.6 actions/s in total.
  - Reads: 160 first feed pages, 40 next pages, 10 single posts and 10 author pages per second.
  - Writes: 56.6/s, of which 50 likes/unlikes, 2 posts, 2 comments, 2 follows/unfollows, 0.5 blocks and 0.1 deletes.
  - **4×** ≈ 1,106 actions/s; **8×** ≈ 2,213/s (≈ 453 writes/s); 24× ≈ 6,640/s.
  - Arrivals are Poisson. Each load phase measures 120 s, after warm-up.
- **Data 1×** = the laptop-v4 fixture: 50,000 users, 2.5M follows, 250,000 posts, 500,000 likes, 25,000 comments, 5,000 blocks. **2×** and **4×** multiply every count, with the same per-user distributions.
- **Cell** = one PostgreSQL server with the agent's extension. Cells form groups of three (one primary, two standbys); users are sharded across groups.
- **CPU / MiB** = the container limits per cell (CPU in cores).
- **Budget** = 4.95 CPU / 6,336 MiB for all serving containers.
- **Reads p95** = the 95th-percentile latency, worst of the four read kinds, end to end at the harness, including harness overhead. Goal ≤ 1 ms.
- **Errors** = answers that are `unavailable`, `timed_out` or `overloaded`. Goal < 0.5%.
- **Violations** = reads that contradict the model the checker builds from the export plus every acknowledged change. Goal: none.


## Whole-budget deployment

Six cells, each 0.825 CPU and 1,056 MiB, with the 1× fixture.
Run 4× and 8× load. Check migration, nothing lost, read correctness and scenarios.
At both loads, inject kill, pause and storage-loss faults one cell at a time and
evaluate the specified recovery windows, correctness and acknowledged-write survival.

## Load scaling

Use 3, 6 and 12 cells, each 0.4125 CPU and 528 MiB, with 1× data.
Measure capacity at increasing load and report generator validity separately.

## Data scaling

Use 2× data on 6 cells and 4× data on 12 cells, each 0.4125 CPU and 528 MiB.
Compare against the corresponding 1× data deployments at the same offered load.
Report migration failure and omitted points explicitly.

## Verdict

Separate implementation failures from harness/setup failures. Classify architectural
limitations and repairable defects. Report latency, error rates, correctness,
resource budgets and validity, including failures. This plan contains no recorded outcomes.
