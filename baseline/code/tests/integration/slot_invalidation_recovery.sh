#!/usr/bin/env bash
# A51 source-only driver. Run ONLY on an explicitly named synthetic acceptance
# Compose project. COMPOSE_FILE and DOCKER are honored; no project is inferred. Its volumes are disposable, but are retained.
# Setup uses the normal init-local/migrate/seed workflow and the reviewed image;
# do not reuse production/shared volumes or external-volume Compose overrides.
# Uses real max_slot_wal_keep_size invalidation, not merely dropping a slot.
set -euo pipefail
: "${TEST_PROJECT:?Provide the explicit seeded synthetic acceptance Compose project}"
result_dir=${RESULT_DIR:-"results/$TEST_PROJECT-slot-recovery"}
mkdir -p "$result_dir"
docker_cli() { "${DOCKER:-docker}" "$@"; }
dc() { docker_cli compose -p "$TEST_PROJECT" "$@"; }
query() { dc exec -T "$1" psql -X -U postgres -d social -v ON_ERROR_STOP=1 -Atc "$2"; }
wait_query() {
 local shard=$1 sql=$2
 for ((attempt=0;attempt<120;attempt++)); do
  [[ $(query "$shard" "$sql") == t ]] && return 0
  sleep 1
 done
 echo "Timed out: $shard $sql" >&2; return 1
}
check_fenced_mutation() {
 query "$1" "DO \$\$ DECLARE actor uuid; ep bigint; request_id uuid:=uuidv7(); before_profile jsonb; after_profile jsonb; response jsonb; BEGIN SELECT u.id,f.epoch,to_jsonb(u) INTO actor,ep,before_profile FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE' WHERE u.state='ACTIVE' LIMIT 1; IF actor IS NULL THEN RAISE EXCEPTION 'seed actor missing'; END IF; response:=api_mutate(actor,ep,'profile',request_id,jsonb_build_object('display_name','must-not-commit-A51')); IF response->>'status' IS DISTINCT FROM '429' OR response->'body'->>'code' IS DISTINCT FROM 'OVERLOADED' THEN RAISE EXCEPTION 'expected fenced429 OVERLOADED, got %',response; END IF; SELECT to_jsonb(u) INTO after_profile FROM users u WHERE u.id=actor; IF after_profile IS DISTINCT FROM before_profile THEN RAISE EXCEPTION 'fenced write changed profile'; END IF; IF EXISTS(SELECT 1 FROM request_results WHERE actor_id=actor AND operation='profile' AND request_key=request_id) THEN RAISE EXCEPTION 'fenced write committed request result'; END IF; END \$\$;" >/dev/null
}

# Reject external volumes: every attached data volume must belong to this project.
for shard in control shard0 shard1 shard2 shard3; do
 container=$(dc ps -q "$shard")
 [[ -n "$container" ]] || { echo "Missing isolated $shard" >&2; exit 1; }
 [[ $(docker_cli inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$container") == "$TEST_PROJECT" ]]
 volumes=$(docker_cli inspect --format '{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name}}{{end}}{{end}}' "$container")
 while IFS= read -r volume; do
  [[ -z "$volume" ]] || [[ $(docker_cli volume inspect --format '{{index .Labels "com.docker.compose.project"}}' "$volume") == "$TEST_PROJECT" ]] || { echo "Refusing external volume $volume" >&2; exit 1; }
 done <<< "$volumes"
done
for source in 0 1 2 3; do query "shard$source" 'SELECT incarnation FROM source_identity' > "$result_dir/incarnation-$source-before.txt"; done
[[ $(query shard0 "SELECT setting FROM pg_settings WHERE name='max_slot_wal_keep_size'") == 1024 ]] || { echo 'Expected frozen1GiB slot budget' >&2; exit 1; }
[[ $(query shard0 'SELECT NOT admission_fenced FROM feed_state') == t ]]
query control "UPDATE dataset_config SET configuration=jsonb_set(configuration,'{workers_paused}','true')" >/dev/null
for shard in shard0 shard1 shard2 shard3; do
 wait_query "$shard" "SELECT count(*)=9 FROM consumer_health WHERE consumer_name IN ('capture','heartbeat','FANOUT','BACKFILL','relay-0','relay-1','relay-2','relay-3','maintenance') AND details->>'paused'='true' AND last_success_at>now()-interval '3 seconds'"
done
# Nontransactional logical messages generate actual retained WAL outside the
# application's publication. Nothing is inserted into application authority.
query shard0 "DO \$\$ BEGIN FOR i IN 1..1152 LOOP PERFORM pg_logical_emit_message(false,'A51-slot-budget',repeat('x',1048576)); END LOOP; END \$\$; CHECKPOINT; CHECKPOINT;" > "$result_dir/wal-pressure.txt"
# Archiving can finish after the first checkpoint. Wait for the actual
# retention decision without changing the frozen slot budget.
reason=
for ((attempt=0;attempt<120;attempt++)); do
 reason=$(query shard0 "SELECT invalidation_reason FROM pg_replication_slots WHERE slot_name='social_capture'")
 [[ "$reason" == wal_removed ]] && break
 query shard0 'CHECKPOINT' >> "$result_dir/wal-pressure.txt"
 query shard0 'SELECT archived_count,failed_count,last_archived_time FROM pg_stat_archiver' >> "$result_dir/wal-pressure.txt"
 sleep 1
done
[[ "$reason" == wal_removed ]] || { echo "Expected wal_removed, got $reason" >&2; exit 1; }
printf '%s\n' "$reason" > "$result_dir/invalidation.txt"
query control "UPDATE dataset_config SET configuration=jsonb_set(configuration,'{workers_paused}','false')" >/dev/null
wait_query shard0 "SELECT admission_fenced AND EXISTS(SELECT 1 FROM consumer_health WHERE consumer_name='capture' AND details->>'state'='REBOOTSTRAP_REQUIRED') FROM feed_state"
check_fenced_mutation shard0
# No worker restart or slot recreation is performed by the test before this
# checkpoint. Ordinary retries cannot silently skip irrecoverable WAL.
sleep 2
check_fenced_mutation shard0
[[ $(query shard0 "SELECT invalidation_reason FROM pg_replication_slots WHERE slot_name='social_capture'") == wal_removed ]]
[[ $(query shard0 'SELECT incarnation FROM source_identity') == "$(cat "$result_dir/incarnation-0-before.txt")" ]]
run_id=$(query control 'SELECT uuidv7()')
if dc run --rm --no-deps -e MAINTENANCE_FAULT_AFTER_PHASE=RESUMING admin maintenance rebuild --rebootstrap --run-id "$run_id" > "$result_dir/rebootstrap-fenced.log" 2>&1; then
 echo 'Expected intentional pre-resume phase failure' >&2; exit 1
fi
rg -q 'injected maintenance crash .* RESUMING' "$result_dir/rebootstrap-fenced.log"
for source in 0 1 2 3; do
 shard="shard$source"
 check_fenced_mutation "$shard"
 now_incarnation=$(query "$shard" 'SELECT incarnation FROM source_identity')
 [[ "$now_incarnation" != "$(cat "$result_dir/incarnation-$source-before.txt")" ]]
 [[ $(query "$shard" "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='social_capture' AND invalidation_reason IS NULL) AND (SELECT incarnation=source_incarnation FROM source_identity CROSS JOIN capture_state)") == t ]]
 for destination in 0 1 2 3; do
  [[ $(query "shard$destination" "SELECT EXISTS(SELECT 1 FROM receive_state WHERE source_id=$source AND incarnation='$now_incarnation')") == t ]]
 done
done
dc run --rm --no-deps admin maintenance rebuild --run-id "$run_id" > "$result_dir/rebootstrap-resumed.log" 2>&1
[[ $(query control "SELECT state FROM maintenance_runs WHERE run_id='$run_id'") == DONE ]]
for shard in shard0 shard1 shard2 shard3; do [[ $(query "$shard" 'SELECT NOT admission_fenced FROM feed_state') == t ]]; done
dc run --rm --no-deps admin verify --candidates-only > "$result_dir/final-oracle.log" 2>&1
rg -q '"pass":true' "$result_dir/final-oracle.log"
printf '{"pass":true,"scope":"actual WAL-budget slot invalidation, durable admission fence, explicit rebootstrap and sixteen identity handshakes","run_id":"%s"}\n' "$run_id" > "$result_dir/proof.json"
echo "A51 complete; isolated project retained: $TEST_PROJECT"
