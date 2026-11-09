DOCKER ?= docker
COMPOSE = $(DOCKER) compose
FIXTURE ?= laptop-v4
PROFILE ?= laptop-v4-quick
MULTIPLIER ?= 1
# The post-run oracle pages a deterministic sample of viewers over TLS (plus an exhaustive
# offline check of every viewer). 300 keeps a quick run near six minutes.
ORACLE_SAMPLE_VIEWERS ?= 300
BENCH_ENV = -e ORACLE_SAMPLE_VIEWERS=$(ORACLE_SAMPLE_VIEWERS) -e ORACLE_SAMPLE_SEED=42 -e ALLOW_NONSTANDARD_VM
.PHONY: start build up restart preflight probe run acceptance results resume stop status logs check
# Fresh bootstrap: build images, init secrets, start databases, migrate, seed, start services.
start:
	./scripts/start-local.sh $(FIXTURE)
build:
	$(COMPOSE) build
up:
	$(COMPOSE) up -d control shard0 shard1 shard2 shard3
	$(COMPOSE) up -d pooler api worker0 worker1 worker2 worker3 metrics media
	DOCKER="$(DOCKER)" sh ./scripts/wait-ready.sh
# After a code change: rebuild and swap the application containers.
restart: build
	$(COMPOSE) up -d --no-deps api worker0 worker1 worker2 worker3 metrics media
	DOCKER="$(DOCKER)" sh ./scripts/wait-ready.sh
# ~1 s: refuses to run if the stack is misconfigured and names the fix.
preflight:
	$(COMPOSE) run --rm --no-deps $(BENCH_ENV) bench preflight --profile $(PROFILE)
# ~45 s: load at the profile's rates on the current data; no reseed, no correctness checks.
probe:
	$(COMPOSE) run --rm --no-deps $(BENCH_ENV) bench probe --profile $(PROFILE) --multiplier $(MULTIPLIER) --seconds $(or $(PROBE_SECONDS),30)
# ~6 min: reseed, 30 s warm, 120 s measured, 30 s drain, then oracle and history checks.
run:
	$(COMPOSE) run --rm --no-deps $(BENCH_ENV) bench run --profile $(PROFILE) --multiplier $(MULTIPLIER)
# API, paging and contract acceptance suites (31 cases) against the running stack; ~1 min.
acceptance:
	$(COMPOSE) run --rm --no-deps bench api-acceptance
	$(COMPOSE) run --rm --no-deps bench paging-acceptance
	$(COMPOSE) run --rm --no-deps bench api-contract-acceptance
# Copy the results volume (benchmark, gates, oracle, phases, probe files) into ./results.
results:
	mkdir -p results
	$(DOCKER) cp "$$($(COMPOSE) ps -q api):/results/." results/
# A benchmark run leaves write admission fenced after its checks; lift it before probing.
resume:
	$(COMPOSE) run --rm --no-deps admin resume
	DOCKER="$(DOCKER)" sh ./scripts/wait-ready.sh
stop:
	$(COMPOSE) stop
status:
	$(COMPOSE) ps
logs:
	$(COMPOSE) logs --tail=100 $(SERVICE)
check:
	$(COMPOSE) config --quiet
