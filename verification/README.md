# Independent verification

`verification/spec/` contains the contract and test plan. `verification/setup/` contains executable runners,
the Rust checker/generator, dependency locks, Docker build files and offline tests.

The default agent target is experiment 2 iteration 2. Set `SYNTH_AGENT_DIR` and
`SYNTH_AGENT_PROJECT` to select another source snapshot and its Docker namespace.

Stage 5, the reference system and the source of every export, is built from its source
snapshot, `experiments/experiment-01/iteration-05/code`, under the Docker project
`synth-public-e1-s05` (the `name:` in that snapshot's `compose.yaml`). If its services are
not running, `run.py`'s preflight step builds and starts it with `make start` (images,
secrets, migration, the "laptop-v4" social graph seed). Set `SYNTH_STAGE5_DIR` and `SYNTH_STAGE5_PROJECT`
to use another stage 5 tree; the project must match that tree's compose `name:`.
The stage 5 snapshot supports the 1× data fixture only: the scaled fixtures with two and four
times as many users, posts and follows (`laptop-v4-x2`, `laptop-v4-x4`) and the configurable admin memory that the data series
(`run.py --data 2|4`, `series.py data`) relies on are not part of it.

From `verification/setup/`, build the harness with:

    docker build -t synth-public-verify:latest tools

Run offline tests with:

    python3 -I -m unittest discover -s tests

Full runs require Docker/Compose, the declared VM budget, fresh images and generated
fixtures. See `run.py --help`, `series.py --help` and `floor.py --help`.

## What the harness is for

The harness is the Supervisor Agent's independent verifier for experiment 2. It decides whether a
system built by the Experiment Agent behaves correctly and meets the goals; the agent never
sees it. Experiment 1's agent measured itself with the supplied benchmark. In experiment 2 the
agent only built prototypes and ran quick probes, and this harness performed the full
measurement and verification.

It tests through the social network's user actions (post, like, follow, block, comment, read the home feed, and so on), not internals.
Each candidate system supplies a small driver that translates those actions into its own API,
so stage 5, iteration 1 and iteration 2 all receive the same test.

## What a run does

`run.py` runs these steps, each with a time limit, live output and a log:

1. **Export and migrate:** reseed stage 5, add a burst of recent activity (sign-ups, posts,
   likes, follows, blocks, comment threads, account deletions), write a data export of the
   social graph, then let the system under test load it. The time from migration start to ready is recorded.
2. **"Nothing lost":** read back 1,000 sampled users' profiles, follows, posts, likes, blocks
   and comments, and compare them with the export.
3. **Load:** replay the same open-loop schedule of user actions (mostly home-feed reads, plus
   post reads, author-post reads, posts, likes, comments and follows) at 4× or 8×, with
   "canaries" (scripted deletions, blocks and unfollows, each read back at once by the users
   affected) and "freshness" probes (how soon a new post or like is seen by others). Latency, errors and CPU are recorded within the fixed 4.95 CPU / 6,336 MiB serving
   budget.
4. **Check:** the model-based checker replays every recorded change and flags any read the
   specification does not allow, such as missing posts, wrong like counts or blocked content
   shown. The checker is first validated on a copy of the history with planted faults.
5. **Crash and rolling faults:** kill, pause or wipe parts of the system one at a time under
   load, then measure errors per window, read speed after the part rejoins, and acknowledged
   posts, likes and other changes that were lost.
6. **Scenarios:** 20 hidden user-story tests on a quiet system, such as registering, paging
   through a feed after following someone, or replying deep in a comment thread.
7. **Report:** `facts.json`, the per-step JSON files and `report.md`, written to
   `verification/setup/reports/<run id>/`.

`series.py` repeats runs across node counts and data sizes to test scaling. `floor.py` runs
the harness against a null driver to measure the latency the harness itself adds.

## The `verify` tool

`verification/setup/tools/` is the Rust crate behind the `synth-public-verify` image. `run.py` calls it for
each step:

- **Load:** `trace.rs` (the workload schedule, fixed-interval or Poisson), `load.rs` (runs it
  and records every action), `canary.rs` ("canaries" and "freshness" probes in the
  measurement window).
- **Correctness:** `check.rs` (the model-based checker), `lost.rs` (the "nothing lost"
  comparison), `scenarios.rs` (hidden acceptance scenarios), `mutate.rs` (planted faults for
  validating the checker).
- **Data and drivers:** `export.rs` (writes the per-run export from stage 5), `data.rs`
  (loads it), `stage5.rs` (the reference driver for stage 5's API), `null.rs` (the null
  driver for floor runs).
- **Plumbing:** `client.rs`, `wire.rs`, `util.rs` and `main.rs` (the driver protocol, the
  history format, shared helpers and the command-line entry point).
