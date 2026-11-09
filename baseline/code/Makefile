DOCKER ?= docker
COMPOSE = $(DOCKER) compose
FIXTURE ?= smoke
PROFILE ?= smoke
# SPEC 27: full laptop-scale runs sample >=10000 TLS viewers; smoke keeps the approved 128;
# laptop-v4-quick (hill-climbing iterations) samples 300 to fit a ten-minute run.
ORACLE_SAMPLE_VIEWERS ?= $(if $(filter smoke,$(PROFILE)),128,$(if $(filter laptop-v4-quick,$(PROFILE)),300,10000))
BENCH_ENV = -e ORACLE_SAMPLE_VIEWERS=$(ORACLE_SAMPLE_VIEWERS) -e ORACLE_SAMPLE_SEED=42 -e ALLOW_NONSTANDARD_VM
.PHONY: start host-monitor build init migrate seed up preflight probe run verify export stop status check legacy-db-up legacy-db-down legacy-connection-check
build:
	$(COMPOSE) build
start:
	./scripts/start-local.sh $(FIXTURE)
host-monitor:
	./scripts/start-host-monitor.sh
init: host-monitor build
	$(COMPOSE) run --rm --no-deps admin init-local
	$(COMPOSE) up -d control shard0 shard1 shard2 shard3
migrate:
	$(COMPOSE) run --rm --no-deps admin migrate
seed:
	$(COMPOSE) run --rm --no-deps admin seed --fixture $(FIXTURE)
up:
	$(COMPOSE) up -d pooler api worker0 worker1 worker2 worker3 metrics media
	DOCKER="$(DOCKER)" sh ./scripts/wait-ready.sh
preflight:
	$(COMPOSE) run --rm --no-deps $(BENCH_ENV) bench preflight --profile $(PROFILE)
# Under a minute: load at the profile's rates on the current dataset, no reseed or oracle.
probe:
	$(COMPOSE) run --rm --no-deps $(BENCH_ENV) bench probe --profile $(PROFILE) --seconds $(or $(PROBE_SECONDS),30)
run:
	$(COMPOSE) run --rm --no-deps $(BENCH_ENV) bench run --profile $(PROFILE)
verify:
	$(COMPOSE) run --rm --no-deps admin verify --drain
export:
	$(COMPOSE) run --rm --no-deps admin export --output /exports
stop:
	$(COMPOSE) stop
status:
	$(COMPOSE) ps
check:
	$(COMPOSE) config --quiet
legacy-db-up:
	./scripts/db.sh up
legacy-db-down:
	./scripts/db.sh down
legacy-connection-check:
	./scripts/run.sh run --bin synth-social
