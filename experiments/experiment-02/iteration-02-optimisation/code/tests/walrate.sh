#!/bin/sh
# WAL volume of the group primaries during a bench run (pg_current_wal_lsn deltas) and their CPU.
#   sh tests/walrate.sh MULT SECONDS [cell ...]     cells default: cell1a cell2a (the initial primaries)
# Needs a migrated stack with the driver ready. Prints bytes per second of WAL written by each listed cell.
set -u
cd "$(dirname "$0")/.."
MULT=${1:-8}; SECS=${2:-30}; shift 2 2>/dev/null
CELLS=${*:-cell1a cell2a}
P=synth-public-e2-opt
lsn() { docker exec "$P-$1-1" psql -X -At -U postgres -c "select pg_current_wal_lsn()" 2>/dev/null; }
diff_lsn() { docker exec "$P-$1-1" psql -X -At -U postgres -c "select pg_wal_lsn_diff('$3', '$2')" 2>/dev/null; }
WARM=10
./scripts/run-bench.sh --seconds "$SECS" --warmup "$WARM" --multiplier "$MULT" > "${TMPDIR:-/tmp}/walrate-bench.txt" 2>&1 &
BP=$!
n=0; until grep -q '^bench: go' "${TMPDIR:-/tmp}/walrate-bench.txt" 2>/dev/null; do n=$((n+1)); [ $n -gt 600 ] && exit 1; sleep 0.2; done
sleep $((WARM + 2))
for c in $CELLS; do eval "L0_$c=$(lsn $c)"; done
T0=$(date +%s)
./scripts/cpu.sh $((SECS - 6)) $CELLS
T1=$(date +%s)
for c in $CELLS; do
  eval "a=\$L0_$c"
  b=$(lsn $c)
  bytes=$(diff_lsn $c "$a" "$b")
  echo "WAL $c: $bytes bytes in $((T1 - T0)) s = $(( bytes / (T1 - T0) )) bytes/s"
done
wait $BP
tail -14 "${TMPDIR:-/tmp}/walrate-bench.txt" | head -13
