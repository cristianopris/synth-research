#!/bin/sh
# Real process/WAL recovery experiments. No Docker socket enters a container.
set -eu
cd "$(dirname "$0")/../.."
DOCKER=${DOCKER:-docker}
logs_dir=${FAULT_LOG_DIR:-results/fault-matrix-$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$logs_dir"
"$DOCKER" compose config > "$logs_dir/compose.yaml"
cleanup() { "$DOCKER" compose up -d shard2 worker0 worker2 || true; }
trap cleanup EXIT HUP INT TERM
probe() { "$DOCKER" compose run --rm --no-deps admin fault-probe "$1"; }
probe prepare
"$DOCKER" compose stop worker0
probe publish
probe pending
"$DOCKER" compose start worker0
probe drain
# Capture/job crash points terminate a real worker with exit88. Each phase gets a fresh event.
for point in before-journal-commit after-journal-commit before-feedback after-receipt-before-ack before-job-apply after-job-apply; do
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
"$DOCKER" compose kill -s SIGKILL shard2
"$DOCKER" compose logs --no-color shard2 > "$logs_dir/shard2-kill.log" 2>&1
probe outage
probe outage-block
# Verify only once the restarted shard accepts connections again.
"$DOCKER" compose up -d --wait --wait-timeout 120 shard2
"$DOCKER" compose run --rm --no-deps admin verify --drain --candidates-only
"$DOCKER" compose run --rm --no-deps admin export --output /exports
printf 'Fault logs: %s\n' "$logs_dir"
