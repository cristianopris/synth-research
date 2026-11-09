#!/bin/sh
# Run a script of ext/tools/ inside a throwaway container on the test network (the
# client reaches the cells over the container network). Usage: ext/tools/run_py.sh e2e_single.py synth-exp2-c2-cell 7000
set -eu
cd "$(dirname "$0")/../.."
S=$1; shift
exec docker run --rm --name synth-exp2-c2-client --network synth-exp2-c2 --cpus 1 -m 512m \
  -v "$PWD/ext/tools:/tools:ro" -v "$PWD/ext/tools/.build:/state" -w /tools --entrypoint python3 synth-public-e2-opt-pgdev -B "$S" "$@"
