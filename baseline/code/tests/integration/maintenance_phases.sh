#!/usr/bin/env bash
# Real containerized admin phases, process failure, durable resume and SQL fences.
# Run on an isolated seeded stack; it creates retained generations and moves
# distinct buckets. It never deletes retained old authority copies.
set -euo pipefail
: "${TEST_PROJECT:?Provide the explicit synthetic acceptance Compose project}"
docker_cli() { "${DOCKER:-docker}" "$@"; }
dc() { docker_cli compose -p "$TEST_PROJECT" "$@"; }
# COMPOSE_FILE selects reviewed overlays; reject external/shared data volumes.
for shard in control shard0 shard1 shard2 shard3; do
  container=$(dc ps -q "$shard")
  [[ -n "$container" ]]
  [[ $(docker_cli inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$container") == "$TEST_PROJECT" ]]
  volumes=$(docker_cli inspect --format '{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name}}{{end}}{{end}}' "$container")
  while IFS= read -r volume; do
    [[ -z "$volume" ]] || [[ $(docker_cli volume inspect --format '{{index .Labels "com.docker.compose.project"}}' "$volume") == "$TEST_PROJECT" ]] || { echo "Refusing external volume $volume" >&2; exit 1; }
  done <<< "$volumes"
done
remaining_after=${START_AFTER:-}
should_run() {
  if [[ -z "$remaining_after" ]]; then return 0; fi
  if [[ "$1" == "$remaining_after" ]]; then remaining_after=; fi
  return 1
}
result_dir=${RESULT_DIR:-results/maintenance-phases}
mkdir -p "$result_dir"
query() { dc exec -T "$1" psql -U postgres -d social -Atc "$2"; }
new_id() { query control 'SELECT uuidv7()'; }
assert_fenced() {
  for shard in shard0 shard1 shard2 shard3; do
    [[ $(query "$shard" 'SELECT admission_fenced FROM feed_state') == t ]]
  done
}
assert_done() {
  [[ $(query control "SELECT state FROM maintenance_runs WHERE run_id='$1'") == DONE ]]
  for shard in shard0 shard1 shard2 shard3; do
    [[ $(query "$shard" 'SELECT admission_fenced FROM feed_state') == f ]]
  done
}
for phase in FENCING DRAINING PAUSING BUILDING VERIFYING_BUILD PUBLISHING VERIFYING RESUMING; do
  should_run "rebuild-$phase" || continue
  id=$(new_id)
  if dc run --rm --no-deps -e "MAINTENANCE_FAULT_AFTER_PHASE=$phase" admin maintenance rebuild --run-id "$id" >"$result_dir/rebuild-$phase-crash.log" 2>&1; then
    echo "Expected injected rebuild failure at $phase" >&2; exit 1
  fi
  rg -q "injected maintenance crash .* $phase" "$result_dir/rebuild-$phase-crash.log"
  assert_fenced
  dc run --rm --no-deps admin maintenance rebuild --run-id "$id" >"$result_dir/rebuild-$phase-resume.log" 2>&1
  assert_done "$id"
done
bucket=64
for namespace in USER PAIR THREAD; do
  for phase in FENCING DRAINING PAUSING FREEZING COPYING TRANSFERRING SNAPSHOTS VERIFYING RESUMING; do
    if ! should_run "move-$namespace-$phase"; then bucket=$((bucket+1)); continue; fi
    id=$(new_id)
    source=$(query control "SELECT shard_id FROM ownership WHERE namespace='$namespace' AND bucket=$bucket")
    old_epoch=$(query control "SELECT epoch FROM ownership WHERE namespace='$namespace' AND bucket=$bucket")
    destination=$(( (source+1)%4 ))
    if dc run --rm --no-deps -e "MAINTENANCE_FAULT_AFTER_PHASE=$phase" admin maintenance move --namespace "$namespace" --bucket "$bucket" --source "$source" --destination "$destination" --run-id "$id" >"$result_dir/move-$namespace-$phase-crash.log" 2>&1; then
      echo "Expected injected move boundary failure at $phase" >&2; exit 1
    fi
    rg -q "injected maintenance crash .* $phase" "$result_dir/move-$namespace-$phase-crash.log"
    assert_fenced
    dc run --rm --no-deps admin maintenance move --run-id "$id" >"$result_dir/move-$namespace-$phase-resume.log" 2>&1
    assert_done "$id"
    [[ $(query control "SELECT epoch FROM ownership WHERE namespace='$namespace' AND bucket=$bucket") -eq $((old_epoch+1)) ]]
    [[ $(query control "SELECT shard_id FROM ownership WHERE namespace='$namespace' AND bucket=$bucket") -eq $destination ]]
    [[ $(query "shard$source" "SELECT state FROM bucket_fences WHERE namespace='$namespace' AND bucket=$bucket") == RETIRED ]]
    [[ $(query control "SELECT bool_and((value->>'verified')::bool) FROM maintenance_runs,jsonb_each(checkpoints) WHERE run_id='$id' AND key LIKE 'copy-%'") == t ]]
    rg -q '"pass":true' "$result_dir/move-$namespace-$phase-crash.log" "$result_dir/move-$namespace-$phase-resume.log"
    bucket=$((bucket+1))
  done
  for point in destination-installed source-retired control-published; do
    if ! should_run "move-$namespace-$point"; then bucket=$((bucket+1)); continue; fi
    id=$(new_id)
    source=$(query control "SELECT shard_id FROM ownership WHERE namespace='$namespace' AND bucket=$bucket")
    destination=$(( (source+1)%4 ))
    if dc run --rm --no-deps -e "MAINTENANCE_FAULT_POINT=$point" admin maintenance move --namespace "$namespace" --bucket "$bucket" --source "$source" --destination "$destination" --run-id "$id" >"$result_dir/move-$namespace-$point-crash.log" 2>&1; then
      echo "Expected injected transfer failure at $point" >&2; exit 1
    fi
    rg -q "injected maintenance failure at $point" "$result_dir/move-$namespace-$point-crash.log"
    assert_fenced
    active=0
    for shard in shard0 shard1 shard2 shard3; do
      n=$(query "$shard" "SELECT count(*) FROM bucket_fences WHERE namespace='$namespace' AND bucket=$bucket AND state='ACTIVE'")
      active=$((active+n))
    done
    [[ $active -le 1 ]]
    dc run --rm --no-deps admin maintenance move --run-id "$id" >"$result_dir/move-$namespace-$point-resume.log" 2>&1
    assert_done "$id"
    [[ $(query "shard$source" "SELECT state FROM bucket_fences WHERE namespace='$namespace' AND bucket=$bucket") == RETIRED ]]
    [[ $(query "shard$destination" "SELECT state FROM bucket_fences WHERE namespace='$namespace' AND bucket=$bucket") == ACTIVE ]]
    bucket=$((bucket+1))
  done
done
[[ -z "$remaining_after" ]] || { echo 'START_AFTER did not match a matrix step' >&2; exit 1; }
# A resumed run may reuse earlier evidence, but never claim the whole matrix
# from only the suffix. Every case must retain its injected failure and DONE.
verify_pair() {
  local name=$1
  rg -q 'injected maintenance' "$result_dir/$name-crash.log"
  rg -q 'maintenance .* DONE$' "$result_dir/$name-resume.log"
  rg -q '"pass":true' "$result_dir/$name-crash.log" "$result_dir/$name-resume.log"
}
for phase in FENCING DRAINING PAUSING BUILDING VERIFYING_BUILD PUBLISHING VERIFYING RESUMING; do
  verify_pair "rebuild-$phase"
done
for namespace in USER PAIR THREAD; do
  for phase in FENCING DRAINING PAUSING FREEZING COPYING TRANSFERRING SNAPSHOTS VERIFYING RESUMING destination-installed source-retired control-published; do
    verify_pair "move-$namespace-$phase"
  done
done
printf '{"pass":true,"scope":"real rebuild checkpoints and all namespace transfer cutover failures","limitations":["backup restore and 24-hour cleanup are separate"]}\n' >"$result_dir/result.json"
