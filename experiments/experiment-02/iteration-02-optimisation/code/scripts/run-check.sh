#!/bin/sh
# Run `check <subcommand> ...` against the running stack, with --driver http://driver:7700 appended.
#   SYNTH_IMAGE=1 (default): the built image's `check`, through the compose `driver` service definition
#   SYNTH_IMAGE=0:           the dev build in the cargo target volume (scripts/dev.sh; CARGO_TARGET_VOLUME, PROFILE)
set -eu
cd "$(dirname "$0")/.."
if [ "${SYNTH_IMAGE:-1}" = 1 ]; then
  exec docker compose -p synth-public-e2-opt --profile harness run --rm --no-deps driver check "$@" --driver http://driver:7700
else
  exec ./scripts/dev.sh -- "/t/${PROFILE:-debug}/check" "$@" --driver http://driver:7700
fi
