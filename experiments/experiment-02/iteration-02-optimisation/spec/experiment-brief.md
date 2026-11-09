> Experiment brief. References to the agent workflow describe the experiment; the accompanying code directories contain source snapshots.

# Experiment 2

You are re-engineering an existing system: a social network on PostgreSQL, whose code is in this directory. **What users can do and see must stay as `FUNCTIONAL-SPEC.md` describes. Everything else is yours to redesign.**

## Scope of what you may use

Use only what is in this directory and in your prompt. Do not look at other directories, projects, repositories, notes, memory or documentation on this machine. This directory is its own git repository: commit as you go with clear messages, and don't add remotes or rewrite history.

## Research direction

This experiment studies what changes when software is written by agents rather than people.
- Systems written by people are built from general, layered components with stable interfaces, because people have to understand, reuse and maintain them. Each layer hides detail from the next. That keeps the system comprehensible, but it costs performance: indirection, copying, generic code paths, and optimisations that are impossible because no layer sees the whole picture.
- An agent is not bound by that constraint. It can write many specialised implementations instead of one general one, and merge layers so that each piece of code is shaped by everything known about its context: the data's types and distributions, the access patterns, the workload, the hardware. It resembles what a compiler does with inlining and specialisation, applied to the architecture of a whole system. Writing and maintaining many tailored variants is prohibitive for people; for an agent it is mostly compute.
- In this model, design intent lives in specifications, and code is a generated artifact, regenerated when requirements or the workload change.
- Correctness rests on executable evidence, not on readable structure.
- Keep a boundary where it contains the damage of a bug or keeps evidence valid after a change. Remove it where it only served human readability.
- This applies most safely to parts whose state can be rebuilt or whose behaviour is fully specified. Parts that hold irreplaceable state change cautiously.

## What is fixed and what is yours

**Fixed:**
- **The functional specification** (`FUNCTIONAL-SPEC.md`): what users can do, what they see and when, what must never be lost, behaviour under failure, the performance goals at 4× and 8× of the reference workload, and the scaling goals.
- **PostgreSQL stays the datastore.** Treat it as what it is: a collection of algorithms and data structures. Any of it may be changed, down to its source; rewrite parts in assembly if that is what it takes.
- **The machine budget:** an 8-CPU / 10 GiB Docker VM. Your serving components together get at most **4.95 CPU and 6,336 MiB** (sum of the containers' `cpus` and `mem_limit`), divided however you like. The load generator (up to 2 CPUs) and your user driver (1.0 CPU) run outside that total.

**Yours:**
- the architecture, the data model and storage, processes and deployment;
- the API, protocol and wire format;
- the two contracts below;
- whatever tests and tools help you.

The existing code, including its tests and benchmark tooling, may be reused, reworked or replaced.

## The two contracts you must provide

1. **User driver.** The load generator and the acceptance tests act as users through an interface of abstract user actions, described in `USER-ACTIONS.md`. Your driver implements those actions against your API. It plays the role of a user's device:
   - one simulated user is one client, with no state shared between users and no answers cached across requests;
   - it only translates: it encodes requests and decodes responses, binary formats included. It never filters, joins, ranks or decides visibility;
   - no hidden retries: every failure is reported as that action's outcome.

   Its CPU is measured and reported, and its code is reviewed.
2. **Migrator.** It loads the current system's data into your design. The input is an **export of authoritative data in the current system's own format** (its user, handle, follow, post, like, block, comment and request-result tables, as defined by the existing schema), generated afresh for every run. Its layout, how the migrator is invoked, and a sample export are described in `USER-ACTIONS.md` section 7. The migrator must:
   - lose or change nothing;
   - leave your system answering exactly as the current one would on the same data;
   - rebuild everything derived the way normal operation would, without precomputing or warming anything that normal operation wouldn't;
   - finish within the spec's time limit.

## How an iteration works

Each iteration asks one question: **is your proposed architecture viable?** You build a working prototype, not a finished, fully tested system. Implementation bugs are acceptable unless they are foundational to the architecture.

1. **Propose.** Write into `LOG.md` a **ranked list** of candidate architectures or changes. Be ambitious: aim for a step change, not an increment. For each candidate give the evidence, how it fits the research direction, how it meets the functional spec (including sections 3–5), what you expect it to achieve, its risks, and what a prototype would need to show. Explain your ranking and list the alternatives you rejected. Commit, then **stop**: nothing is built until the user chooses.
2. **Build the chosen prototype,** including the user driver and the migrator. Check your work with quick probes and smoke tests only. **Do not run full load measurements or full fault matrices**; the coordinator runs all of those, on a clean stack built from your commit.
3. **Report** in `LOG.md`: what you built, what you know is unfinished or buggy, and the probe evidence. Commit, then **stop**.
4. The coordinator measures the prototype at 4× and 8× and through the scaling series, checks correctness by sampling, makes one part fail at random (crash, hang or loss of its storage) without restarting it, and runs acceptance scenarios. The coordinator reports a viability verdict, with every defect classified as *incidental* (fixable without changing the design) or *foundational* (the architecture cannot meet a requirement). The user decides whether the result is accepted and whether another iteration starts.

**How to think about changes:**
- Engineering cost is negligible. The size of a change, the work it takes and the complexity it adds are not reasons to prefer or avoid it.
- Nothing about the implementation is off limits. No software-engineering trade-off (code size, complexity, maintainability, conventional structure, reuse of existing components) is a reason to hold back.
- Judge options by what they can achieve, within the fixed points above.
- Specialise to the workload and data as the spec describes them (distributions, mix, rates), never to incidental facts of the particular dataset sample.

## Optimisation round (after iteration 2's verification)

This round keeps iteration 2's architecture and optimises it. Two agents take part. The **Super Coder** plans the round and writes a detailed implementation spec, `IMPLEMENTATION-SPEC-OPT.md`. A single coding subagent builds from it, and may change details but not the architecture.

- **The architecture is fixed:**
  - groups of three PostgreSQL cells (a primary and two synchronous standbys that serve reads), with users sharded across the groups;
  - the serving engine inside PostgreSQL;
  - in every cell, copies of the other groups' data that reads need (recent posts, like counts, profiles, blocks and tombstones).
- **Everything inside the architecture is open:** code paths, data structures, protocols, batching, memory layout, lease and failover timing, PostgreSQL's internals, the driver, the deployment's tuning. Specialise and optimise- **Steps:**
  1. The Super Coder writes the plan into `LOG.md`, then `IMPLEMENTATION-SPEC-OPT.md`. The spec includes the goals and separates the binding architecture from details. Commit.
  2. The coding subagent builds from the spec. It records every deviation from the spec and its reason in `LOG.md`. If the architecture cannot be built as specified, it stops and reports. It checks its work with probes and short load tests only; the coordinator runs the full benchmarks.
  3. The Super Coder reviews the build against the spec and reports in `LOG.md`: what was built, the deviations, the evidence, what is unfinished or buggy. Commit, then stop.
load tests only; the coordinator runs the full benchmarks.
  3. Report in `LOG.md`: what you changed, the evidence, what you know is unfinished or buggy. Commit, then stop.
- If a goal cannot be met without changing the architecture, say so in the report with the evidence. Do not change the architecture.

## Running things

- Your Docker project is `synth-public-e2-opt`. Only one stack runs on the VM at a time.
- Commands that build images need `dangerouslyDisableSandbox: true`, because buildx writes outside this directory. Everything else runs inside the sandbox.
- Give every long command an explicit time limit, and run it in the background rather than blocking on it.
- If a command is denied, don't work around it. Note it in `LOG.md` and report the exact command.
