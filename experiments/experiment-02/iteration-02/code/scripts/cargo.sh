#!/bin/sh
# Run cargo inside the pinned rust image with this workspace mounted (no host toolchain).
# CARGO_TARGET_VOLUME names a per-person target volume so parallel builds do not block
# each other; the registry cache volume is shared.
set -eu
cd "$(dirname "$0")/.."
IMG=rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55
exec docker run --rm -v "$PWD:/build" -w /build \
  -v synth-public-e2-i02-cargo-registry:/usr/local/cargo/registry \
  -v "${CARGO_TARGET_VOLUME:-synth-public-e2-i02-target}:/build/target" \
  -e CARGO_TERM_COLOR=never "$IMG" cargo "$@"
