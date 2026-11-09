#!/usr/bin/env bash
# Source-only cleanup acceptance driver for an explicitly chosen synthetic stack.
# Advances only synthetic maintenance finished_at records, not the system clock.
# This exercises the24h eligibility predicate; it is not an elapsed24h soak test.
# All volumes, redirect fences, manifests and authority at the active owner survive.
set -euo pipefail
: "${TEST_PROJECT:?Provide explicit synthetic acceptance Compose project}"
docker_cli() { "${DOCKER:-docker}" "$@"; }
dc() { docker_cli compose -p "$TEST_PROJECT" "$@"; }
query() { dc exec -T "$1" psql -X -U postgres -d social -v ON_ERROR_STOP=1 -Atc "$2"; }
for shard in control shard0 shard1 shard2 shard3; do
 container=$(dc ps -q "$shard"); [[ -n "$container" ]]
 [[ $(docker_cli inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$container") == "$TEST_PROJECT" ]]
 volumes=$(docker_cli inspect --format '{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name}}{{end}}{{end}}' "$container")
 while IFS= read -r volume; do
  [[ -z "$volume" ]] || [[ $(docker_cli volume inspect --format '{{index .Labels "com.docker.compose.project"}}' "$volume") == "$TEST_PROJECT" ]] || { echo "Refusing external volume $volume" >&2; exit 1; }
 done <<< "$volumes"
done
result_dir=${RESULT_DIR:-results/cleanup-move-cycle}; mkdir -p "$result_dir"
bucket=${TEST_BUCKET:-200}; [[ "$bucket" =~ ^[0-9]+$ && "$bucket" -lt 256 ]]
[[ $(query control "SELECT count(*) FROM maintenance_runs WHERE finished_at IS NULL OR (finished_at<now()-interval '24 hours' AND NOT coalesce((checkpoints->>'cleanup_done')::bool,false))") == 0 ]] || { echo 'Existing unfinished/aged cleanup work; choose another synthetic fixture' >&2; exit 1; }
a=$(query control "SELECT shard_id FROM ownership WHERE namespace='USER' AND bucket=$bucket")
b=$(( (a+1)%4 )); c=$(( (a+2)%4 ))
for destination in "$b" "$c"; do
 [[ $(query "shard$destination" "SELECT count(*) FROM bucket_fences WHERE namespace='USER' AND bucket=$bucket") == 0 ]] || { echo 'Choose a previously unmoved USER bucket' >&2; exit 1; }
done
snapshot() {
 query "shard$1" "SELECT jsonb_build_object('users',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.id) FROM users t WHERE user_bucket(t.id)=$bucket),'[]'::jsonb),'posts',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.author_id,t.post_id) FROM posts t WHERE user_bucket(t.author_id)=$bucket),'[]'::jsonb),'follows',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.follower_id,t.followee_id) FROM follows t WHERE user_bucket(t.follower_id)=$bucket),'[]'::jsonb),'likes',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.user_id,t.post_author_id,t.post_id) FROM likes t WHERE user_bucket(t.user_id)=$bucket),'[]'::jsonb),'local_like_parts',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.post_author_id,t.post_id) FROM local_like_parts t WHERE t.source_bucket=$bucket),'[]'::jsonb),'request_results',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.actor_id,t.operation,t.scope_key,t.request_key) FROM request_results t WHERE t.owner_namespace='USER' AND t.owner_bucket=$bucket),'[]'::jsonb))" > "$2"
}
move() {
 local from=$1 to=$2 id=$3
 dc run --rm --no-deps admin maintenance move --namespace USER --bucket "$bucket" --source "$from" --destination "$to" --run-id "$id" >"$result_dir/move-$id.log" 2>&1
 [[ $(query control "SELECT state FROM maintenance_runs WHERE run_id='$id'") == DONE ]]
}
fence() {
 query control "UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":true}'::jsonb" >/dev/null
 for shard in shard0 shard1 shard2 shard3; do query "$shard" 'UPDATE feed_state SET admission_fenced=true' >/dev/null; done
}
first=$(query control 'SELECT uuidv7()'); second=$(query control 'SELECT uuidv7()'); third=$(query control 'SELECT uuidv7()')
move "$a" "$b" "$first"
# Make the active authority differ from its retained old copy before returning.
IFS='|' read -r actor actor_epoch < <(query "shard$b" "SELECT u.id,f.epoch FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) WHERE user_bucket(u.id)=$bucket AND u.state='ACTIVE' AND f.state='ACTIVE' ORDER BY u.id LIMIT 1")
request_id=$(query control 'SELECT uuidv7()')
[[ $(query "shard$b" "SELECT api_mutate('$actor',$actor_epoch,'profile','$request_id',jsonb_build_object('display_name','returned-bucket-$first'))->>'status'") == 200 ]]
snapshot "$a" "$result_dir/original-retired-before24h.json"
[[ $(query "shard$a" "SELECT count(*)>0 FROM users WHERE user_bucket(id)=$bucket") == t ]]
fence
dc run --rm --no-deps admin maintenance cleanup >"$result_dir/pre-horizon-cleanup.log" 2>&1
snapshot "$a" "$result_dir/original-retired-after24h-check.json"
cmp "$result_dir/original-retired-before24h.json" "$result_dir/original-retired-after24h-check.json"
move "$b" "$a" "$second"
move "$a" "$c" "$third"
snapshot "$a" "$result_dir/newer-retired-before-old-cleanup.json"
snapshot "$c" "$result_dir/active-before-cleanup.json"
query control "UPDATE maintenance_runs SET finished_at=now()-interval '25 hours' WHERE run_id='$first'" >/dev/null
fence
dc run --rm --no-deps admin maintenance cleanup >"$result_dir/old-epoch-cleanup.log" 2>&1
snapshot "$a" "$result_dir/newer-retired-after-old-cleanup.json"
cmp "$result_dir/newer-retired-before-old-cleanup.json" "$result_dir/newer-retired-after-old-cleanup.json"
[[ $(query control "SELECT coalesce((checkpoints->>'cleanup_done')::bool,false) FROM maintenance_runs WHERE run_id='$third'") == f ]]
query control "UPDATE maintenance_runs SET finished_at=now()-interval '25 hours' WHERE run_id='$third'" >/dev/null
dc run --rm --no-deps admin maintenance cleanup >"$result_dir/matching-epoch-cleanup.log" 2>&1
[[ $(query "shard$a" "SELECT count(*) FROM users WHERE user_bucket(id)=$bucket") == 0 ]]
[[ $(query "shard$a" "SELECT state FROM bucket_fences WHERE namespace='USER' AND bucket=$bucket") == RETIRED ]]
[[ $(query control "SELECT (checkpoints->>'cleanup_done')::bool FROM maintenance_runs WHERE run_id='$third'") == t ]]
snapshot "$c" "$result_dir/active-after-cleanup.json"
cmp "$result_dir/active-before-cleanup.json" "$result_dir/active-after-cleanup.json"
dc run --rm --no-deps admin maintenance cleanup >"$result_dir/repeated-cleanup.log" 2>&1
snapshot "$c" "$result_dir/active-after-repeat.json"
cmp "$result_dir/active-after-cleanup.json" "$result_dir/active-after-repeat.json"
dc run --rm --no-deps admin verify --candidates-only >"$result_dir/final-oracle.log" 2>&1
rg -q '"pass":true' "$result_dir/final-oracle.log"
printf '{"pass":true,"scope":"retained-copy epoch matching and idempotent cleanup","time_scope":"synthetic finished_at advancement; no24h soak","admission":"left fenced","bucket":%s}\n' "$bucket" >"$result_dir/proof.json"
echo "Cleanup epoch-cycle complete; project retained and admission fenced: $TEST_PROJECT"
