#!/bin/sh
# End-to-end smoke scenario through the driver (IMPLEMENTATION-SPEC 9.4).
#   sh tests/smoke.sh [--cap]                dev build (target volume synth-public-e2-i01-target, scripts/dev.sh)
#   SYNTH_IMAGE=1 sh tests/smoke.sh [--cap]  the built image's `check` via the compose `driver` service
# CARGO_TARGET_VOLUME selects the dev target volume; PROFILE=release uses the release build.
# The stack must be up and migrated, and the driver ready (`make up migrate driver`).
set -eu
cd "$(dirname "$0")/.."
if [ "${SYNTH_IMAGE:-0}" = 1 ]; then
  exec docker compose -p synth-public-e2-i01 --profile harness run --rm --no-deps driver \
    check smoke --driver http://driver:7700 --engine http://engine:8080 "$@"
else
  exec ./scripts/dev.sh -- "/t/${PROFILE:-debug}/check" smoke \
    --driver http://driver:7700 --engine http://engine:8080 "$@"
fi
