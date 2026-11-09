#!/bin/sh
# One fault under load, with the per-second table of `check bench` and the cells' log timeline around the fault.
#
#   sh tests/faultbench.sh KIND CELL [MULT] [SECONDS]
#     KIND     kill | pause | wipe       (kill: docker kill -s KILL, restored by docker start 8 s later;
#                                         pause: docker pause, docker unpause 8 s later;
#                                         wipe: the data directory emptied while the container runs, never restored)
#     CELL     e.g. cell1a
#     MULT     load multiplier (default 8)
#     SECONDS  measurement seconds of the bench (default 60); warm-up 10 s; the fault is applied 20 s into the
#              measurement window, the restore 8 s later (the coordinator's rolling-fault timing)
#   env: FAULTWRITE=1 also runs `check faultwrite` (keyed writes: nothing lost, nothing duplicated) next to the bench;
#        VERIFY=0 skips the final POST /admin/verify; SETTLE=40 seconds to wait for every cell to be up again.
#
# The stack must be up, migrated, and the driver ready (`make up migrate driver`). Prints: the bench report, the
# per-second table with the fault and restore seconds marked, and the filtered logs of every cell from 3 s before the
# fault to the end (supervisor, agent decisions, state loads). Windows as the coordinator judges them: first second,
# down (1 s after the fault until the restore), after rejoin (12 s after the restore).
set -u
cd "$(dirname "$0")/.."
KIND=${1:?kind: kill|pause|wipe}
CELL=${2:?cell name}
MULT=${3:-8}
SECS=${4:-60}
WARM=10
FAULT_AT=20
HOLD=8
P=synth-public-e2-opt
C="docker compose -p $P"
OUT=$(mktemp -d "${TMPDIR:-/tmp}/faultbench.XXXXXX")
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
sleep_until() { # sleep_until EPOCH_SECONDS
  perl -MTime::HiRes=time,sleep -e '$t = shift; $d = $t - time; sleep($d) if $d > 0' "$1"
}
summary() { $C exec -T driver curl -fsS -m 5 http://localhost:7700/admin/summary 2>/dev/null || echo "driver unreachable"; }

echo "faultbench: $KIND $CELL at ${MULT}x, ${SECS} s measurement (fault at +${FAULT_AT} s), logs in $OUT"
echo "before: $(summary)"
# the coordinator's windows (nominal: the restore command runs a few tenths of a second after FAULT_AT + HOLD)
R_AT=$((FAULT_AT + HOLD)); A_END=$((R_AT + 12))
if [ "$KIND" = wipe ]; then
  WINS="--window first_second:$FAULT_AT:$((FAULT_AT + 1)) --window down:$((FAULT_AT + 1)):$SECS"
else
  WINS="--window first_second:$FAULT_AT:$((FAULT_AT + 1)) --window down:$((FAULT_AT + 1)):$R_AT --window after_rejoin:$R_AT:$A_END --window rest:$A_END:$SECS"
fi
./scripts/run-bench.sh --seconds "$SECS" --warmup "$WARM" --multiplier "$MULT" --per-second $WINS >"$OUT/bench.log" 2>&1 &
BP=$!
if [ "${FAULTWRITE:-0}" = 1 ]; then
  ./scripts/run-check.sh faultwrite --seconds $((SECS - 5)) --rate 20 --wait 240 >"$OUT/faultwrite.log" 2>&1 &
  FP=$!
fi
n=0
until grep -q '^bench: go' "$OUT/bench.log" 2>/dev/null; do
  n=$((n + 1)); [ $n -gt 600 ] && { echo "the bench did not start"; cat "$OUT/bench.log"; exit 1; }
  kill -0 $BP 2>/dev/null || { echo "the bench exited early"; cat "$OUT/bench.log"; exit 1; }
  sleep 0.2
done
T0=$(now)                                   # the schedule starts about 0.3 s after this line
W=$(perl -e "printf '%.3f', $T0 + 0.3 + $WARM")      # the measurement window opens
sleep_until "$(perl -e "printf '%.3f', $W + $FAULT_AT")"
FT=$(now)
case "$KIND" in
  kill)  $C kill -s SIGKILL "$CELL" >/dev/null 2>&1; FRC=$? ;;
  pause) $C pause "$CELL" >/dev/null 2>&1; FRC=$? ;;
  wipe)  $C exec -T "$CELL" sh -c 'rm -rf /var/lib/postgresql/18/docker/* /var/lib/postgresql/18/docker/.[!.]*' >/dev/null 2>&1; FRC=$? ;;
  *) echo "unknown kind $KIND"; kill $BP 2>/dev/null; exit 2 ;;
esac
FT2=$(now)
[ "$FRC" = 0 ] || echo "WARNING: the fault command failed (exit $FRC): no fault was applied"

RT=""
if [ "$KIND" != wipe ]; then
  sleep_until "$(perl -e "printf '%.3f', $FT + $HOLD")"
  case "$KIND" in
    kill)  $C start "$CELL" >/dev/null 2>&1 ;;
    pause) $C unpause "$CELL" >/dev/null 2>&1 ;;
  esac
  RT=$(now)
fi
FS=$(perl -e "printf '%.2f', $FT - $W")
RS=""
[ -n "$RT" ] && RS=$(perl -e "printf '%.2f', $RT - $W")
echo "fault: $KIND $CELL at measurement second $FS (command took $(perl -e "printf '%.2f', $FT2 - $FT") s)${RS:+, restore at second $RS}"
wait $BP
[ "${FAULTWRITE:-0}" = 1 ] && { wait $FP; echo "---- faultwrite"; cat "$OUT/faultwrite.log"; }

echo "---- bench report"
grep -v '^ *[0-9]* ' "$OUT/bench.log" | grep -v '^ *sec ' 
echo "---- per second (read p95/p99 in ms; the fault second is $(perl -e "printf '%d', $FT - $W")${RS:+, the restore second $(perl -e "printf '%d', $RT - $W")})"
awk -v f="$(perl -e "printf '%d', $FT - $W")" -v r="${RS:+$(perl -e "printf '%d', $RT - $W")}" '
  /^ *sec / { print; next }
  /^ *[0-9]+ / { m = ""; if ($1 == f) m = "   <-- fault"; else if (r != "" && $1 == r) m = "   <-- restore"; print $0 m }' "$OUT/bench.log"

echo "---- cells after the run (settling up to ${SETTLE:-40} s)"
i=0
while [ $i -lt "${SETTLE:-40}" ]; do
  s=$(summary)
  case "$s" in *down*|*nosrv*|*unreachable*) ;; *) break ;; esac
  i=$((i + 1)); sleep 1
done
echo "after: $(summary)"
echo "---- logs from 3 s before the fault (supervisor, agent decisions, state loads)"
SINCE=$(perl -e "printf '%.0f', $FT - 3")
$C logs --no-color --timestamps --since "$SINCE" >"$OUT/cells.log" 2>&1
# "cell1a  | 1973-03-31T07:34:00.123456789Z message" -> sortable "timestamp cell message"
sed -E 's/^([A-Za-z0-9_-]+)[ ]+\| ([0-9T:.Z-]+) (.*)$/\2 \1 \3/' "$OUT/cells.log" | sort -s -k1,1 \
  | grep -E 'supervisor\[|agent: (candidate|promot|vote|superseded|follow|synchronous set|rejoin|not streaming|pause|primary lease|stream to|group_state|the serving worker|cluster map|cell dying|data directory|wiped)|cell serving: (state loaded|waiting)|terminated by signal|could not|FATAL|PANIC|immediate shutdown|starting up|database system is ready|started streaming|consistent recovery|restartpoint complete' \
  | grep -v 'cluster map version' | cut -c1-260 | head -400
if [ "${VERIFY:-1}" = 1 ]; then
  echo "---- POST /admin/verify"
  out=$($C exec -T driver curl -fsS -m 240 -X POST http://localhost:7700/admin/verify 2>&1)
  echo "$out" | cut -c1-600
  case "$out" in *'"all_equal":true'*) echo "verify: every cell equal" ;; *) echo "verify: NOT EQUAL" ;; esac
fi
echo "logs kept in $OUT"
