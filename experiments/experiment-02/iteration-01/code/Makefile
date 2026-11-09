DOCKER ?= docker
COMPOSE = $(DOCKER) compose
EXPORT_VOLUME ?= synth-public-export-sample
BOUNDED = perl -e 'alarm shift; exec @ARGV or die "$$!"'
CARGO = ./scripts/cargo.sh
.PHONY: check test build up migrate driver smoke probe oracle verify faults down clean logs status

# Compile and unit-test inside the pinned rust image (no host toolchain).
check:
	$(BOUNDED) 1200 $(CARGO) check --all-targets
test:
	$(BOUNDED) 1800 $(CARGO) test --release
build:
	$(BOUNDED) 1800 $(COMPOSE) build
up:
	$(COMPOSE) up -d db engine
	$(BOUNDED) 180 sh -c 'until $(COMPOSE) exec -T engine curl -fsS http://localhost:8080/health >/dev/null; do sleep 1; done'
migrate:
	EXPORT_VOLUME=$(EXPORT_VOLUME) $(BOUNDED) 600 $(COMPOSE) --profile migrate run --rm migrate
driver:
	$(COMPOSE) --profile harness up -d driver
	$(BOUNDED) 120 sh -c 'until $(COMPOSE) exec -T driver curl -fsS http://localhost:7700/ready >/dev/null; do sleep 1; done'
smoke:
	$(BOUNDED) 600 sh tests/smoke.sh
probe:
	$(BOUNDED) 300 $(COMPOSE) --profile harness run --rm --no-deps driver check probe --driver http://driver:7700 --engine http://engine:8080 --seconds $(or $(PROBE_SECONDS),30) --multiplier $(or $(MULTIPLIER),1)
oracle:
	$(BOUNDED) 900 $(COMPOSE) --profile harness run --rm --no-deps driver check oracle --driver http://driver:7700 --engine http://engine:8080 --database "host=db user=synth password=synth dbname=synth"
verify:
	$(BOUNDED) 300 $(COMPOSE) exec -T engine curl -fsS -X POST "http://localhost:8080/admin/rebuild?verify=1"
faults:
	$(BOUNDED) 900 sh tests/faults.sh
down:
	$(COMPOSE) --profile harness --profile migrate down
clean:
	$(COMPOSE) --profile harness --profile migrate down --volumes
logs:
	$(COMPOSE) logs --tail=100 $(SERVICE)
status:
	$(COMPOSE) ps
