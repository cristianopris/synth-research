DOCKER ?= docker
COMPOSE = $(DOCKER) compose -p synth-public-e2-opt
PROFILES = --profile harness --profile migrate --profile test
EXPORT_VOLUME ?= synth-public-export-sample
export EXPORT_VOLUME
# Run the check tools from the built image (SYNTH_IMAGE=0: the dev build in the cargo target volume).
SYNTH_IMAGE ?= 1
export SYNTH_IMAGE
BOUNDED = perl -e 'alarm shift; exec @ARGV or die "$$!"'
CARGO = ./scripts/cargo.sh
REFERENCE_CONN = host=reference user=synth password=synth dbname=synth
.PHONY: check test build up migrate driver smoke probe bench oracle verify faults down clean logs status gen

# Compile and unit-test inside the pinned rust image (no host toolchain).
check:
	$(BOUNDED) 1200 $(CARGO) check --all-targets
test:
	$(BOUNDED) 1800 $(CARGO) test --release

# Both images.
# The cell image is built once with docker build (the compose cell services share it).
build:
	$(BOUNDED) 1800 $(DOCKER) build -f Dockerfile.cell -t synth-public-e2-opt-cell:latest $(if $(CELL_BUILD_TARGET),--build-arg CELL_BUILD_TARGET=$(CELL_BUILD_TARGET)) .
	$(BOUNDED) 1800 $(COMPOSE) --profile harness build driver

# Bring up every cell and wait until all of them are healthy.
up:
	$(COMPOSE) up -d --remove-orphans
	$(BOUNDED) 300 sh -c 'n=$$($(COMPOSE) config --services | grep -c "^cell"); \
	  until [ "$$($(COMPOSE) ps -q | xargs $(DOCKER) inspect -f "{{.State.Health.Status}}" 2>/dev/null | grep -c "^healthy$$")" -ge "$$n" ]; do sleep 1; done; echo "$$n cells healthy"'

migrate:
	$(BOUNDED) 900 $(COMPOSE) --profile migrate run --rm migrate migrate $(MIGRATE_ARGS)

driver:
	$(COMPOSE) --profile harness up -d driver
	$(BOUNDED) 300 sh -c 'until $(COMPOSE) exec -T driver curl -fsS http://localhost:7700/ready >/dev/null 2>&1; do sleep 1; done; echo driver ready'

smoke:
	$(BOUNDED) 900 sh tests/smoke.sh $(SMOKE_ARGS)
probe:
	$(BOUNDED) 600 ./scripts/run-check.sh probe --seconds $(or $(PROBE_SECONDS),30) --multiplier $(or $(MULTIPLIER),1)

# Open-loop load test at the spec's mix (stand-in for the coordinator's generator, 2 CPUs, outside the serving budget):
#   make bench MULTIPLIER=4 BENCH_SECONDS=60 BENCH_ARGS="--per-second"
bench:
	$(BOUNDED) $(shell expr $(or $(BENCH_SECONDS),60) + $(or $(BENCH_WARMUP),10) + 300) ./scripts/run-bench.sh --seconds $(or $(BENCH_SECONDS),60) --warmup $(or $(BENCH_WARMUP),10) --multiplier $(or $(MULTIPLIER),4) $(BENCH_ARGS)

# Oracle: load the export into the stock `reference` database (test profile), then compare answers.
oracle:
	$(COMPOSE) --profile test up -d reference
	$(BOUNDED) 300 sh -c 'until [ "$$($(COMPOSE) ps -q reference | xargs $(DOCKER) inspect -f "{{.State.Health.Status}}" 2>/dev/null)" = healthy ]; do sleep 1; done'
	$(BOUNDED) 1800 $(COMPOSE) --profile migrate run --rm migrate migrate --only-reference --replace --reference "$(REFERENCE_CONN)"
	$(BOUNDED) 1800 ./scripts/run-check.sh oracle --database "$(REFERENCE_CONN)" --viewers $(or $(VIEWERS),40)

# Rebuild-equivalence on every cell: POST /admin/verify on the driver; fails unless every cell is equal.
verify:
	$(BOUNDED) 300 sh -c 'out=$$($(COMPOSE) exec -T driver curl -fsS -m 240 -X POST http://localhost:7700/admin/verify) || exit 1; echo "$$out"; echo "$$out" | grep -q "\"all_equal\":true"'

faults:
	$(BOUNDED) 1800 sh tests/faults.sh $(FAULTS)

down:
	$(COMPOSE) $(PROFILES) down --remove-orphans
clean:
	$(COMPOSE) $(PROFILES) down --volumes --remove-orphans
logs:
	$(COMPOSE) $(PROFILES) logs --tail=100 $(SERVICE)
status:
	$(COMPOSE) ps

# Regenerate compose.yaml: make gen NODES=12 [CPUS=0.4125 MEM=528 PERIOD=10000]
gen:
	NODES=$(or $(NODES),6) $(if $(CPUS),CPUS=$(CPUS)) $(if $(MEM),MEM=$(MEM)) $(if $(PERIOD),PERIOD=$(PERIOD)) ./scripts/gen-compose.sh > compose.yaml.new && mv compose.yaml.new compose.yaml
