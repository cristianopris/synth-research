#!/bin/sh
# Start K throwaway primaries (cell<g>a, group g) with the test library (agent stub: static map, outbox delivery,
# P/count streams) on the Docker network synth-exp2-c2, network aliases cell<g>a. Containers are named
# synth-exp2-c2-cell<g>a. Usage: ext/tools/start_cluster.sh K [p_budget_mb]
# Stop with: ext/tools/stop_cluster.sh
set -eu
cd "$(dirname "$0")/../.."
K=${1:-2}
PB=${2:-128}
SO=${SO:-$PWD/ext/tools/.build/cell_test.so}
SECRET=${SECRET:-$(python3 -c "print('ab'*32)")}
ALL=""
for g in $(seq 1 "$K"); do ALL="$ALL${ALL:+,}cell${g}a:$g"; done
docker network create synth-exp2-c2 >/dev/null 2>&1 || true
for g in $(seq 1 "$K"); do
  docker rm -f "synth-exp2-c2-cell${g}a" >/dev/null 2>&1 || true
  docker run -d --name "synth-exp2-c2-cell${g}a" --network synth-exp2-c2 --network-alias "cell${g}a" --cpus 1 -m 1g \
    -e POSTGRES_HOST_AUTH_METHOD=trust -e CELL_FORCE_ALLOWED=1 \
    -v "$SO:/usr/lib/postgresql/18/lib/cell.so:ro" synth-public-e2-opt-pgdev postgres \
    -c shared_preload_libraries=cell -c "cell.name=cell${g}a" -c "cell.group=$g" -c cell.member=a \
    -c "cell.members=cell${g}a,cell${g}b,cell${g}c" -c "cell.all=$ALL" -c "cell.k=$K" -c "cell.secret=$SECRET" \
    -c "cell.p_budget_mb=$PB" -c synchronous_commit=on -c hot_standby=on -c wal_level=replica -c max_wal_senders=10 \
    -c fsync=off -c max_worker_processes=24 -c log_min_messages=info >/dev/null
done
for g in $(seq 1 "$K"); do
  for i in $(seq 1 60); do
    docker exec "synth-exp2-c2-cell${g}a" pg_isready -U postgres >/dev/null 2>&1 && break
    sleep 1
  done
  docker exec -i "synth-exp2-c2-cell${g}a" psql -U postgres -v ON_ERROR_STOP=1 -q -f - < sql/schema.sql
  docker exec -i "synth-exp2-c2-cell${g}a" psql -U postgres -v ON_ERROR_STOP=1 -q -f - < sql/functions.sql >/dev/null 2>&1
done
echo "cluster of $K up; secret=$SECRET"
