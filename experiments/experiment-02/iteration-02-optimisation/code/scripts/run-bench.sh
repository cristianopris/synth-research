#!/bin/sh
# Run `check bench ...` against the running stack from a throwaway container on the compose network, limited to
# 2 CPUs like the coordinator's load generator (outside the serving budget; the driver service keeps its 1.0).
#   scripts/run-bench.sh --seconds 60 --warmup 10 --multiplier 4 [--conns 128] [--per-second] [--seed N]
#   SYNTH_IMAGE=1 (default): the built image's `check`; SYNTH_IMAGE=0: the release build in the cargo target volume
#   (./scripts/cargo.sh build --release --bin check first)
set -eu
cd "$(dirname "$0")/.."
NET=synth-public-e2-opt_social
if [ "${SYNTH_IMAGE:-1}" = 1 ]; then
  exec docker run --rm --network $NET --cpus 2 -m 1g synth-public-e2-opt-app:latest check bench "$@" --driver "${DRIVER_URL:-http://driver:7700}"
else
  exec docker run --rm --network $NET --cpus 2 -m 1g -v "${CARGO_TARGET_VOLUME:-synth-public-e2-opt-target}:/t" \
    rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55 /t/release/check bench "$@" --driver "${DRIVER_URL:-http://driver:7700}"
fi
