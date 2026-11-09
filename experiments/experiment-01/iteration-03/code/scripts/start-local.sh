#!/bin/sh
# Runnable fresh bootstrap; the host helper measures only physical-host storage.
set -eu
cd "$(dirname "$0")/.."
DOCKER=${DOCKER:-docker}
fixture=${1:-laptop-v4}
case "$fixture" in smoke|laptop|laptop-v4);; *) echo 'usage: scripts/start-local.sh [smoke|laptop|laptop-v4]' >&2; exit 1;; esac
./scripts/start-host-monitor.sh
"$DOCKER" compose build
"$DOCKER" compose run --rm --no-deps admin init-local
"$DOCKER" compose up -d control shard0 shard1 shard2 shard3
"$DOCKER" compose run --rm --no-deps admin migrate
"$DOCKER" compose run --rm --no-deps admin seed-if-empty --fixture "$fixture"
"$DOCKER" compose up -d pooler api worker0 worker1 worker2 worker3 metrics media
DOCKER="$DOCKER" sh ./scripts/wait-ready.sh
