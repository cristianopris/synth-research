#!/bin/sh
# Fault scenarios 1-4 of IMPLEMENTATION-SPEC-2.md section 12. Run on a migrated, ready stack
# (`make up migrate driver`); it kills, pauses, stops and wipes cells of group 1 and starts them again, as the
# harness does ("the part returns when the operator starts it": a killed container is flagged as manually stopped).
# Every scenario prints what it observed (one driver summary line per second: cell states, `*` = primary of the
# map, `nosrv` = answers pings but refuses to serve) and ends with POST /admin/verify.
#   sh tests/faults.sh [1|2|3|4 ...]        default: all four
#   SYNTH_IMAGE=0 uses the dev build of `check` (scripts/run-check.sh)
# Scenarios:
#   1 SIGKILL the primary of group 1 during a 1x probe plus keyed writes; start it again later
#   2 pause a standby of group 1 for 10 s, unpause
#   3 pause the primary of group 1 for 10 s, unpause (promotion; the old primary rejoins as a standby)
#   4 stop a standby of group 1, remove its volume, start it (bootstrap by pg_basebackup)
set -u
cd "$(dirname "$0")/.."
P=synth-public-e2-opt
C="docker compose -p $P"
OUT=$(mktemp -d "${TMPDIR:-/tmp}/faults.XXXXXX")
echo "logs in $OUT"
FAILS=0

run_check() { ./scripts/run-check.sh "$@"; }
dcurl() { $C exec -T driver curl -fsS -m "${CURL_T:-10}" "$@"; }
summary() { dcurl http://localhost:7700/admin/summary 2>/dev/null || echo "driver unreachable"; }
ready_code() { $C exec -T driver curl -s -m 3 -o /dev/null -w '%{http_code}' http://localhost:7700/ready 2>/dev/null || echo down; }
now() { date +%T; }

observe() { # observe SECONDS: one summary line per second
  i=0
  while [ "$i" -lt "$1" ]; do
    echo "   +${i}s $(now) $(summary)"
    i=$((i + 1)); sleep 1
  done
}
wait_ready() { # wait_ready SECONDS
  n=0
  while [ "$n" -lt "$1" ]; do
    [ "$(ready_code)" = 200 ] && return 0
    n=$((n + 1)); sleep 1
  done
  echo "driver not ready after $1s: $(summary)"; return 1
}
wait_all_up() { # every cell `up` in the summary, SECONDS
  n=0
  while [ "$n" -lt "$1" ]; do
    s=$(summary)
    case "$s" in *down*|*nosrv*|*unreachable*) ;; *) echo "   all cells up after ${n}s: $s"; return 0;; esac
    n=$((n + 1)); sleep 1
  done
  echo "   not every cell is up after $1s: $(summary)"; return 1
}
primary_of() { # primary_of GROUP -> cell name
  summary | tr '|' '\n' | grep " g$1(" | tr ' ' '\n' | grep '\*=' | head -1 | sed 's/\*=.*//'
}
standby_of() { # standby_of GROUP -> a cell of the group that is not the primary and is up
  summary | tr '|' '\n' | grep " g$1(" | tr ' ' '\n' | grep '^cell' | grep -v '\*=' | grep '=up' | head -1 | sed 's/=.*//'
}
verify() {
  # Retried only while a cell is still `down` (catching up after the fault); any other failure is final, because a
  # failed verify can itself kill a cell (it rebuilds a second copy of the state) and retrying would repeat that.
  echo "-- $(now) POST /admin/verify (retried for up to 90 s only while a cell is down)"
  n=0
  while [ "$n" -lt 45 ]; do
    CURL_T=240; out=$(dcurl -X POST http://localhost:7700/admin/verify 2>&1); CURL_T=10
    case "$out" in *'"all_equal":true'*) echo "$out"; echo "verify: every cell equal"; return 0;; esac
    case "$out" in *'"error":"down"'*) ;; *) break;; esac
    n=$((n + 1)); sleep 2
  done
  echo "$out"; echo "verify: FAILED"; FAILS=$((FAILS + 1)); return 1
}
finish_bg() { # finish_bg PID LABEL LOGFILE
  wait "$1"; rc=$?
  echo "-- $2 exit $rc"; cat "$3"
  [ "$rc" -eq 0 ] || FAILS=$((FAILS + 1))
}

wait_ready 180 || exit 1
wait_all_up 120 || true
SCEN=${*:-1 2 3 4}
for S in $SCEN; do
  case $S in
  1)
    echo "== scenario 1: SIGKILL the primary of group 1 during a 1x probe and a stream of keyed writes"
    run_check probe --seconds 60 --multiplier 1 >"$OUT/s1-probe.log" 2>&1 &
    PP=$!
    run_check faultwrite --seconds 60 --rate 20 --wait 240 >"$OUT/s1-writes.log" 2>&1 &
    PW=$!
    sleep 15
    VICTIM=$(primary_of 1)
    echo "-- $(now) group 1 primary is ${VICTIM:-unknown}: SIGKILL"
    [ -n "$VICTIM" ] || { echo "cannot find the primary of group 1"; FAILS=$((FAILS + 1)); kill $PP $PW 2>/dev/null; continue; }
    $C kill -s SIGKILL "$VICTIM"
    observe 20
    echo "-- $(now) start $VICTIM again (a killed container stays stopped until started)"
    $C start "$VICTIM" >/dev/null 2>&1
    observe 25
    finish_bg $PP "probe" "$OUT/s1-probe.log"
    finish_bg $PW "faultwrite" "$OUT/s1-writes.log"
    wait_ready 120; wait_all_up 120 || true
    echo "-- group 1 primary now: $(primary_of 1) (was $VICTIM)"
    verify
    ;;
  2)
    echo "== scenario 2: pause a standby of group 1 for 10 s"
    STANDBY=$(standby_of 1)
    [ -n "$STANDBY" ] || { echo "no standby of group 1 is up"; FAILS=$((FAILS + 1)); continue; }
    run_check faultwrite --seconds 40 --rate 20 --wait 240 >"$OUT/s2-writes.log" 2>&1 &
    PW=$!
    sleep 10
    echo "-- $(now) pause $STANDBY"
    $C pause "$STANDBY"
    observe 10
    echo "-- $(now) unpause $STANDBY"
    $C unpause "$STANDBY"
    observe 20
    finish_bg $PW "faultwrite" "$OUT/s2-writes.log"
    wait_all_up 120 || FAILS=$((FAILS + 1))
    verify
    ;;
  3)
    echo "== scenario 3: pause the primary of group 1 for 10 s"
    VICTIM=$(primary_of 1)
    [ -n "$VICTIM" ] || { echo "cannot find the primary of group 1"; FAILS=$((FAILS + 1)); continue; }
    run_check probe --seconds 50 --multiplier 1 >"$OUT/s3-probe.log" 2>&1 &
    PP=$!
    run_check faultwrite --seconds 50 --rate 20 --wait 240 >"$OUT/s3-writes.log" 2>&1 &
    PW=$!
    sleep 10
    echo "-- $(now) pause the primary $VICTIM"
    $C pause "$VICTIM"
    observe 10
    echo "-- $(now) unpause $VICTIM"
    $C unpause "$VICTIM"
    observe 30
    finish_bg $PP "probe" "$OUT/s3-probe.log"
    finish_bg $PW "faultwrite" "$OUT/s3-writes.log"
    wait_all_up 120 || FAILS=$((FAILS + 1))
    NEWP=$(primary_of 1)
    echo "-- group 1 primary now: $NEWP (was $VICTIM)"
    [ "$NEWP" != "$VICTIM" ] && echo "   promotion happened; $VICTIM rejoined as a standby" || echo "   NOTE: the primary did not change"
    verify
    ;;
  4)
    echo "== scenario 4: stop a standby of group 1, remove its volume, start it"
    STANDBY=$(standby_of 1)
    [ -n "$STANDBY" ] || { echo "no standby of group 1 is up"; FAILS=$((FAILS + 1)); continue; }
    run_check probe --seconds 100 --multiplier 1 >"$OUT/s4-probe.log" 2>&1 &
    PP=$!
    sleep 10
    echo "-- $(now) stop $STANDBY, remove its container and volume ${P}_${STANDBY}_data"
    $C stop "$STANDBY" >/dev/null 2>&1
    $C rm -f "$STANDBY" >/dev/null 2>&1
    docker volume rm "${P}_${STANDBY}_data"
    echo "-- $(now) start $STANDBY with empty storage"
    $C up -d "$STANDBY" >/dev/null 2>&1
    observe 60
    wait_all_up 180 || FAILS=$((FAILS + 1))
    finish_bg $PP "probe" "$OUT/s4-probe.log"
    verify
    ;;
  *) echo "unknown scenario $S";;
  esac
done
echo "done; logs in $OUT; $FAILS failed step(s)"
[ "$FAILS" -eq 0 ]
