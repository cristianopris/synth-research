#!/usr/bin/env bash
# Real containerized admin phases, process failure, durable resume and SQL fences.
# Targeted crash windows after shard/control admission release, before durable DONE.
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
result_dir=${RESULT_DIR:-results/resume-release-windows}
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
for point in admission-opened-0 admission-opened-1 admission-opened-2 admission-opened-3 control-admission-opened; do
  id=$(new_id)
  if dc run --rm --no-deps -e "MAINTENANCE_FAULT_POINT=$point" admin maintenance rebuild --run-id "$id" >"$result_dir/$point-crash.log" 2>&1; then
    echo "Expected admission-release failure at $point" >&2; exit 1
  fi
  rg -q "injected maintenance failure at $point" "$result_dir/$point-crash.log"
  [[ $(query control "SELECT state FROM maintenance_runs WHERE run_id='$id'") == RESUMING ]]
  generation=$(query control "SELECT parameters->>'generation' FROM maintenance_runs WHERE run_id='$id'")
  # Already-open shards are allowed to serve writes: all generations, epochs and
  # streams were validated before release. The control bit is diagnostic, not a
  # per-request gate; local flags remain authoritative during control outages.
  for source in 0 1 2 3; do
    [[ $(query "shard$source" 'SELECT active_generation FROM feed_state') == "$generation" ]]
    [[ $(query "shard$source" "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='social_capture' AND active_pid IS NOT NULL AND invalidation_reason IS NULL)") == t ]]
    if [[ "$point" == control-admission-opened || "$source" -le "${point##*-}" ]]; then
      [[ $(query "shard$source" 'SELECT admission_fenced FROM feed_state') == f ]]
    else
      [[ $(query "shard$source" 'SELECT admission_fenced FROM feed_state') == t ]]
    fi
  done
  # Commit one normal mutation through the SQL application contract on opened
  # shard0 before retrying maintenance. Re-fencing must wait for admitted writes;
  # recovery must preserve both authority and the cached idempotency result.
  IFS='|' read -r actor actor_epoch < <(query shard0 "SELECT u.id,f.epoch FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE' WHERE u.state='ACTIVE' ORDER BY u.id LIMIT 1")
  [[ -n "$actor" && -n "$actor_epoch" ]]
  request_id=$(new_id)
  display="release-$id"
  [[ $(query shard0 "SELECT api_mutate('$actor',$actor_epoch,'profile','$request_id',jsonb_build_object('display_name','$display'))->>'status'") == 200 ]]
  query shard0 "SELECT to_jsonb(u) FROM users u WHERE id='$actor'" >"$result_dir/$point-profile-before-resume.json"
  query shard0 "SELECT response FROM request_results WHERE actor_id='$actor' AND operation='profile' AND request_key='$request_id'" >"$result_dir/$point-result-before-resume.json"
  dc run --rm --no-deps admin maintenance rebuild --run-id "$id" >"$result_dir/$point-resume.log" 2>&1
  assert_done "$id"
  query shard0 "SELECT to_jsonb(u) FROM users u WHERE id='$actor'" >"$result_dir/$point-profile-after-resume.json"
  query shard0 "SELECT api_retry('$actor',$actor_epoch,'profile','$request_id',jsonb_build_object('display_name','$display'))" >"$result_dir/$point-result-after-resume.json"
  cmp "$result_dir/$point-profile-before-resume.json" "$result_dir/$point-profile-after-resume.json"
  cmp "$result_dir/$point-result-before-resume.json" "$result_dir/$point-result-after-resume.json"
  # Verification ran before the injected release fault; a RESUMING retry only
  # drains and checks durable identities, so its log has no new oracle report.
  rg -q '"pass":true' "$result_dir/$point-crash.log"
done
printf '{"pass":true,"scope":"five partial-admission release windows resumed to durable DONE"}\n' >"$result_dir/result.json"
