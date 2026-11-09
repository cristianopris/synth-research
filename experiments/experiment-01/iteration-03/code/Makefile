DOCKER ?= docker
COMPOSE = $(DOCKER) compose
FIXTURE ?= laptop-v4
PROFILE ?= laptop-v4-quick
MULTIPLIER ?= 1
# The post-run oracle pages a deterministic sample of viewers over TLS (plus an exhaustive
# offline check of every viewer). 300 keeps a quick run near six minutes.
ORACLE_SAMPLE_VIEWERS ?= 300
# Every bench step runs under the supervisor: environment checks first, live output with
# elapsed times (also in results/runs/<id>/supervisor.log), time limits, early stop when the
# step is going to fail, cleanup, saved service logs. See scripts/supervise.py.
SUPERVISE = python3 -I scripts/supervise.py
SUP_ARGS = --profile $(PROFILE) --fixture $(FIXTURE) --multiplier $(MULTIPLIER) --oracle-viewers $(ORACLE_SAMPLE_VIEWERS)
# Hard limit for commands that are not bench steps (builds, readiness waits).
BOUNDED = perl -e 'alarm shift; exec @ARGV or die "$$!"'
.PHONY: start build up restart checks preflight probe run reseed acceptance results resume stop status logs check
# Fresh bootstrap: build images, init secrets, start databases, migrate, seed, start services.
start:
	./scripts/start-local.sh $(FIXTURE)
build:
	$(BOUNDED) 480 $(COMPOSE) build
up:
	$(COMPOSE) up -d control shard0 shard1 shard2 shard3
	$(COMPOSE) up -d pooler api worker0 worker1 worker2 worker3 metrics media
	$(BOUNDED) 120 env DOCKER="$(DOCKER)" sh ./scripts/wait-ready.sh
# After a code change: rebuild and swap the application containers.
restart: build
	$(COMPOSE) up -d --no-deps api worker0 worker1 worker2 worker3 metrics media
	$(BOUNDED) 120 env DOCKER="$(DOCKER)" sh ./scripts/wait-ready.sh
# ~5 s: environment health only (WAL archiving, pg_wal size, disk, services, host load).
checks:
	$(SUPERVISE) checks
# ~10 s: environment checks plus the bench's own preflight; names the fix if anything is wrong.
preflight:
	$(SUPERVISE) preflight $(SUP_ARGS)
# ~50 s (limit 2 min): load at the profile's rates on the current data; no reseed, no oracle.
probe:
	$(SUPERVISE) probe $(SUP_ARGS) --seconds $(or $(PROBE_SECONDS),30)
# ~6-7 min (limit 9 min at 1x, 12 at 2x, plus 3 for resume): reseed, 30 s warm, 120 s
# measured, 30 s drain, oracle and history checks; then the result summary, saved logs and
# the admission fence lifted. Stops early when it is going to fail.
run:
	$(SUPERVISE) run $(SUP_ARGS)
# ~2 min (limit 5): restore the fixture, from any state (incomplete seed, fenced, after
# acceptance suites or a stopped run). Leaves the stack open for probes.
reseed:
	$(SUPERVISE) reseed $(SUP_ARGS)
# API, paging and contract acceptance suites (31 cases); ~1 min (limit 4). They change the
# dataset: run them before `make run` (which reseeds) or follow them with `make reseed`.
acceptance:
	$(SUPERVISE) acceptance
# Copy the results volume into ./results without the multi-GB request histories, traces and
# the metrics service's continuous logs. Each
# `make run` already keeps its own files in results/runs/<id>/.
results:
	mkdir -p results
	$(COMPOSE) exec -T api sh -c 'cd /results && tar cf - --exclude="history-*.jsonl" --exclude="trace-*.json" --exclude="resources-*.jsonl" --exclude="freshness-*.jsonl" --exclude=metrics.jsonl --exclude=storage-observations.jsonl .' | tar xf - -C results
# Lift the admission fence after a completed run (`make run` does this itself) or after the
# fault matrix. It re-checks the data first; after anything else use `make reseed`.
resume:
	$(SUPERVISE) resume
stop:
	$(COMPOSE) stop
status:
	$(COMPOSE) ps
logs:
	$(COMPOSE) logs --tail=100 $(SERVICE)
check:
	$(COMPOSE) config --quiet
