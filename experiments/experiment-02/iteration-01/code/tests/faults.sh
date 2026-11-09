#!/bin/sh
# Fault scenarios 1-3 of IMPLEMENTATION-SPEC 9.6. Run by the integrator on a migrated, ready stack
# (`make up migrate driver`); it kills and stops services. Prints observations; the verdicts are the
# `faultwrite` PASS/FAIL lines and the final rebuild-equivalence lines.
#   sh tests/faults.sh [1|2|3 ...]       default: all three
#   SYNTH_IMAGE=1 uses the image's `check` (compose driver service); otherwise the dev build.
set -u
cd "$(dirname "$0")/.."
P=synth-public-e2-i01
C="docker compose -p $P"
OUT=$(mktemp -d "${TMPDIR:-/tmp}/faults.XXXXXX")
echo "logs in $OUT"

run_check() {
  if [ "${SYNTH_IMAGE:-0}" = 1 ]; then
    $C --profile harness run --rm --no-deps driver check "$@" --driver http://driver:7700 --engine http://engine:8080
  else
    ./scripts/dev.sh -- "/t/${PROFILE:-debug}/check" "$@" --driver http://driver:7700 --engine http://engine:8080
  fi
}
engine_curl() { $C exec -T engine curl -fsS -m 5 "$@"; }
driver_ready_code() { $C exec -T driver curl -s -m 3 -o /dev/null -w '%{http_code}' http://localhost:7700/ready 2>/dev/null || echo down; }
stats_line() {
  s=$(engine_curl http://localhost:8080/admin/stats 2>/dev/null) || { echo "engine unreachable"; return; }
  db=$(echo "$s" | grep -o '"db_up":[a-z]*' | head -1)
  un=$(echo "$s" | grep -o '"unresolved":[0-9]*' | head -1)
  echo "$db $un"
}
wait_stack() { # wait until engine health, db_up and driver ready, up to $1 seconds
  n=0
  while [ $n -lt "$1" ]; do
    if engine_curl http://localhost:8080/health >/dev/null 2>&1 && [ "$(driver_ready_code)" = 200 ] \
       && stats_line | grep -q '"db_up":true'; then return 0; fi
    n=$((n + 1)); sleep 1
  done
  echo "stack not ready after $1s"; return 1
}
verify() {
  echo "-- rebuild equivalence:"
  engine_curl -X POST "http://localhost:8080/admin/rebuild?verify=1"; echo
}
observe() { # observe SECONDS: print db_up/unresolved and driver /ready once per second
  i=0
  while [ $i -lt "$1" ]; do
    echo "   +${i}s $(date +%T) $(stats_line) driver_ready=$(driver_ready_code)"
    i=$((i + 1)); sleep 1
  done
}

wait_stack 120 || exit 1
SCEN=${*:-1 2 3}
for S in $SCEN; do
  case $S in
  1)
    echo "== scenario 1: SIGKILL db during a 1x probe and a stream of keyed writes"
    run_check probe --seconds 45 --multiplier 1 >"$OUT/s1-probe.log" 2>&1 &
    PP=$!
    run_check faultwrite --seconds 45 --rate 20 --wait 180 >"$OUT/s1-writes.log" 2>&1 &
    PW=$!
    sleep 15
    echo "-- $(date +%T) SIGKILL db"
    $C kill -s SIGKILL db
    observe 20
    # A killed container is flagged as manually stopped and `unless-stopped` does not
    # restart it; the part "returns" when the operator starts it, as the harness does.
    echo "-- $(date +%T) start db"
    $C up -d db >/dev/null 2>&1
    observe 20
    wait $PP; echo "-- probe exit $?"; cat "$OUT/s1-probe.log"
    wait $PW; echo "-- faultwrite exit $?"; cat "$OUT/s1-writes.log"
    wait_stack 120; verify
    ;;
  2)
    echo "== scenario 2: SIGKILL engine during a burst of keyed writes"
    run_check faultwrite --seconds 30 --rate 50 --wait 240 >"$OUT/s2-writes.log" 2>&1 &
    PW=$!
    sleep 10
    echo "-- $(date +%T) SIGKILL engine"
    $C kill -s SIGKILL engine
    observe 10
    echo "-- $(date +%T) start engine"
    $C up -d engine >/dev/null 2>&1
    observe 35
    wait $PW; echo "-- faultwrite exit $?"; cat "$OUT/s2-writes.log"
    wait_stack 240; verify
    ;;
  3)
    echo "== scenario 3: stop db for 60 s under a 1x (read-heavy) probe"
    run_check probe --seconds 85 --multiplier 1 >"$OUT/s3-probe.log" 2>&1 &
    PP=$!
    sleep 10
    echo "-- $(date +%T) stop db"
    $C stop db
    observe 60
    echo "-- $(date +%T) start db"
    $C start db
    observe 15
    wait $PP; echo "-- probe exit $?"; cat "$OUT/s3-probe.log"
    wait_stack 180; verify
    ;;
  *) echo "unknown scenario $S";;
  esac
done
echo "done; logs in $OUT"
