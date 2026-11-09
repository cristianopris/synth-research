#!/bin/sh
# Compile the extension (ext/) inside the pgdev image. Usage: scripts/pgxs.sh [make args], e.g.
#   scripts/pgxs.sh objs        compile every .c to .o (no link; use while parts are missing)
#   scripts/pgxs.sh             build cell.so
#   scripts/pgxs.sh sim         build and run the agent simulator
#   scripts/pgxs.sh state_test  build and run the state unit tests
# Build the image once with: docker build -f Dockerfile.pgdev -t synth-public-e2-i02-pgdev .
set -eu
cd "$(dirname "$0")/.."
exec docker run --rm -v "$PWD:/build" -w /build/ext -e CARGO_TERM_COLOR=never synth-public-e2-i02-pgdev make "$@"
