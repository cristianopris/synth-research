#!/bin/sh
# Start a throwaway single-cell PostgreSQL (image synth-public-e2-i02-pgdev) with the test library built by
# ext/tools/build_so.sh, on the Docker network synth-exp2-c2, port 7000 published on 127.0.0.1. Applies the schema
# and the functions. Usage: ext/tools/start_cell.sh   (stop with: docker rm -f synth-exp2-c2-cell)
set -eu
cd "$(dirname "$0")/../.."
SO=${SO:-$PWD/ext/tools/.build/cell_test.so}
SECRET=${SECRET:-$(python3 -c "print('ab'*32)")}
docker network create synth-exp2-c2 >/dev/null 2>&1 || true
docker rm -f synth-exp2-c2-cell >/dev/null 2>&1 || true
docker run -d --name synth-exp2-c2-cell --network synth-exp2-c2 --cpus 1 -m 1g -p 127.0.0.1:7000:7000 \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e CELL_FORCE_ALLOWED=1 \
  -v "$SO:/usr/lib/postgresql/18/lib/cell.so:ro" synth-public-e2-i02-pgdev postgres \
  -c shared_preload_libraries=cell -c cell.name=cell1a -c cell.group=1 -c cell.member=a \
  -c cell.members=cell1a,cell1b,cell1c -c cell.all=cell1a:1,cell1b:1,cell1c:1 -c cell.k=1 -c cell.secret="$SECRET" \
  -c synchronous_commit=on -c hot_standby=on -c wal_level=replica -c max_wal_senders=10 -c fsync=off \
  -c max_worker_processes=24 -c log_min_messages=info >/dev/null
for i in $(seq 1 60); do
  docker exec synth-exp2-c2-cell pg_isready -U postgres >/dev/null 2>&1 && break
  sleep 1
done
docker exec -i synth-exp2-c2-cell psql -U postgres -v ON_ERROR_STOP=1 -q -f - < sql/schema.sql
docker exec -i synth-exp2-c2-cell psql -U postgres -v ON_ERROR_STOP=1 -q -f - < sql/functions.sql >/dev/null 2>&1
echo "cell up; secret=$SECRET"
