#!/bin/sh
# End-to-end smoke scenario through the driver (IMPLEMENTATION-SPEC.md 9.4, adapted: IMPLEMENTATION-SPEC-2.md 12),
# followed by rebuild-equivalence on every cell (POST /admin/verify).
#   sh tests/smoke.sh [--cap]                 the built image's `check` (SYNTH_IMAGE=1, default)
#   SYNTH_IMAGE=0 sh tests/smoke.sh [--cap]   the dev build in the cargo target volume (CARGO_TARGET_VOLUME, PROFILE)
# The stack must be up and migrated, and the driver ready (`make up migrate driver`).
set -u
cd "$(dirname "$0")/.."
./scripts/run-check.sh smoke "$@"
rc=$?
echo "-- POST /admin/verify (every cell rebuilds a fresh state from its tables and compares hashes)"
out=$(docker compose -p synth-public-e2-opt exec -T driver curl -fsS -m 240 -X POST http://localhost:7700/admin/verify)
echo "$out"
case "$out" in
  *'"all_equal":true'*) echo "verify: every cell equal";;
  *) echo "verify: FAILED"; rc=1;;
esac
exit $rc
