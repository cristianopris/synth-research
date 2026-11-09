#!/bin/sh
# Real process/WAL recovery experiments. No Docker socket enters a container.
#
# Stage 5: the reference tests for the fault-tolerance model (README). Every failure class
# of the stage 4 matrix is kept (a stopped worker, the six worker crash points, a killed
# shard with the single-subject outage probes, the final drained oracle); added are every
# database killed while feeds are read (degraded pages, no forbidden content, unaffected
# requests, recovery to authority), a paused (too slow) shard, a killed control database,
# a killed pooler, a killed API during a burst of writes followed by same-key retries, and
# ownership moves with a warm (stale) route cache. Evidence: /results/fault-*.json.
set -eu
cd "$(dirname "$0")/../.."
DOCKER=${DOCKER:-docker}
logs_dir=${FAULT_LOG_DIR:-results/fault-matrix-$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$logs_dir"
"$DOCKER" compose config > "$logs_dir/compose.yaml"
cleanup() {
 "$DOCKER" compose unpause shard1 >/dev/null 2>&1 || true
 "$DOCKER" compose up -d control shard0 shard1 shard2 shard3 pooler api worker0 worker1 worker2 worker3 || true
}
trap cleanup EXIT HUP INT TERM
probe() { "$DOCKER" compose run --rm --no-deps admin fault-probe "$@"; }
step() { printf '\n=== %s %s\n' "$(date -u +%H:%M:%S)" "$*"; }
step "worker stopped: publish, pending, drain"
probe prepare
"$DOCKER" compose stop worker0
probe publish
probe pending
"$DOCKER" compose start worker0
probe drain
# Capture/job crash points terminate a real worker with exit88. Each phase gets a fresh event.
for point in before-journal-commit after-journal-commit before-feedback after-receipt-before-ack before-job-apply after-job-apply; do
 step "worker crash point $point"
 "$DOCKER" compose stop worker0
 WORKER_FAULT_POINT_0="$point" "$DOCKER" compose up -d --force-recreate worker0
 probe publish
 cid=$("$DOCKER" compose ps -aq worker0)
 ticks=0
 while [ "$("$DOCKER" inspect --format '{{.State.Running}}' "$cid")" = true ]; do
  ticks=$((ticks+1))
  if [ "$ticks" -gt 60 ]; then echo "Fault $point did not trigger" >&2; exit 1; fi
  sleep 1
 done
 code=$("$DOCKER" inspect --format '{{.State.ExitCode}}' "$cid")
 "$DOCKER" logs "$cid" > "$logs_dir/$point-worker0.log" 2>&1
 "$DOCKER" inspect --format '{{json .State}}' "$cid" > "$logs_dir/$point-state.json"
 [ "$code" = 88 ] || { echo "Unexpected fault exit $code for $point" >&2; exit 1; }
 "$DOCKER" compose up -d --force-recreate worker0
 probe drain
done
probe plan
# Every shard killed while feeds are read. shard2 also keeps the stage 4 single-subject
# probes: a direct read whose post owner, or only whose block-pair owner, is down is 503.
for s in 0 1 2 3; do
 step "shard$s killed during feed reads"
 "$DOCKER" compose kill -s SIGKILL "shard$s"
 if [ "$s" = 2 ]; then
  "$DOCKER" compose logs --no-color shard2 > "$logs_dir/shard2-kill.log" 2>&1
  probe outage
  probe outage-block
 fi
 probe under-failure "shard$s-killed" "killed:$s" 12
 # Verify only once the restarted shard accepts connections again.
 "$DOCKER" compose up -d --wait --wait-timeout 120 "shard$s"
 probe recover "shard$s-recovered"
done
step "shard1 paused (unresponsive, not refusing)"
"$DOCKER" compose pause shard1
probe under-failure shard1-paused paused:1 10
"$DOCKER" compose unpause shard1
probe recover shard1-unpaused
step "control killed"
"$DOCKER" compose kill -s SIGKILL control
probe registration-down
probe under-failure control-killed none 10
"$DOCKER" compose up -d --wait --wait-timeout 120 control
probe registration-up
probe recover control-recovered
step "pooler killed"
"$DOCKER" compose kill -s SIGKILL pooler
probe under-failure pooler-killed none 8
"$DOCKER" compose up -d --wait --wait-timeout 60 pooler
step "API killed during a burst of writes; same-key retries"
probe api-burst 8 &
burst=$!
sleep 3
"$DOCKER" compose kill -s SIGKILL api
wait "$burst" || true
"$DOCKER" compose up -d --wait --wait-timeout 120 api
probe api-retry
step "ownership moves with a warm route cache"
probe route-prepare
probe route-check before
probe route-move USER
probe route-check after-user-move
probe route-move PAIR
probe route-check after-pair-move
probe route-move USER back
probe route-move PAIR back
probe route-check after-return
step "final drained oracle (offline and over TLS)"
"$DOCKER" compose run --rm --no-deps admin verify --drain
"$DOCKER" compose run --rm --no-deps admin export --output /exports
printf 'Fault logs: %s\n' "$logs_dir"
