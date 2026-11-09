#!/bin/sh
# (EXT_REL=path/to/another/ext/copy builds that copy, e.g. a `git archive HEAD ext` export; OUT picks the output dir.)
# Build a single-cell test library: every object of ext/ (after `scripts/pgxs.sh objs`) except the agent's, plus
# ext/tools/agent_stub.c. Output: $OUT/cell_test.so (default ext/tools/.build). Usage: ext/tools/build_so.sh
set -eu
cd "$(dirname "$0")/../.."
OUT=${OUT:-$PWD/ext/tools/.build}
mkdir -p "$OUT"
docker run --rm -v "$PWD:/build" -v "$OUT:/out" -w "/build/${EXT_REL:-ext}" synth-public-e2-opt-pgdev sh -c '
  set -e
  SRCS=$(ls *.c | grep -v -e "^agent" -e "_test\.c$")
  OBJS=$(echo "$SRCS" | sed "s/\.c$/.o/")
  make -s $OBJS >/dev/null
  INC=$(pg_config --includedir-server)
  gcc -Wall -fPIC -fvisibility=hidden -I. -I"$INC" -D_GNU_SOURCE -c -o /out/agent_stub.o tools/agent_stub.c
  gcc -shared -o /out/cell_test.so $OBJS /out/agent_stub.o -lssl -lcrypto
'
echo "built $OUT/cell_test.so"
