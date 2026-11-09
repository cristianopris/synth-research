#!/bin/sh
# One group of two cells: primary cell1a (synchronous_commit = remote_apply, synchronous_standby_names = cell1b) and a
# hot standby cell1b built by pg_basebackup. The primary acts as primary (CELL_FORCE_ALLOWED=1), the standby as a
# serving standby (CELL_FORCE_ALLOWED=2). Network aliases cell1a, cell1b. Stop with ext/tools/stop_cluster.sh.
set -eu
cd "$(dirname "$0")/../.."
SO=${SO:-$PWD/ext/tools/.build/cell_test.so}
SECRET=${SECRET:-$(python3 -c "print('ab'*32)")}
ALL="cell1a:1,cell1b:1"
COMMON="-c shared_preload_libraries=cell -c cell.group=1 -c cell.members=cell1a,cell1b,cell1c -c cell.all=$ALL -c cell.k=1 -c cell.secret=$SECRET -c hot_standby=on -c wal_level=replica -c max_wal_senders=10 -c fsync=off -c max_worker_processes=24 -c log_min_messages=info"
docker network create synth-exp2-c2 >/dev/null 2>&1 || true
docker rm -f synth-exp2-c2-cell1a synth-exp2-c2-cell1b >/dev/null 2>&1 || true
docker run -d --name synth-exp2-c2-cell1a --network synth-exp2-c2 --network-alias cell1a --cpus 1 -m 1g \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e CELL_FORCE_ALLOWED=1 \
  -v "$SO:/usr/lib/postgresql/18/lib/cell.so:ro" synth-public-e2-i02-pgdev postgres $COMMON \
  -c cell.name=cell1a -c cell.member=a -c synchronous_commit=remote_apply >/dev/null
for i in $(seq 1 60); do docker exec synth-exp2-c2-cell1a pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
docker exec synth-exp2-c2-cell1a sh -c 'echo "host replication all all trust" >> "$PGDATA/pg_hba.conf"'
docker exec synth-exp2-c2-cell1a psql -U postgres -qc "select pg_reload_conf()" >/dev/null
docker exec -i synth-exp2-c2-cell1a psql -U postgres -v ON_ERROR_STOP=1 -q -f - < sql/schema.sql
docker exec -i synth-exp2-c2-cell1a psql -U postgres -v ON_ERROR_STOP=1 -q -f - < sql/functions.sql >/dev/null 2>&1
docker run -d --name synth-exp2-c2-cell1b --network synth-exp2-c2 --network-alias cell1b --cpus 1 -m 1g --user postgres \
  -e CELL_FORCE_ALLOWED=2 -v "$SO:/usr/lib/postgresql/18/lib/cell.so:ro" --entrypoint sh synth-public-e2-i02-pgdev -c \
  "[ -f /var/lib/postgresql/standby/PG_VERSION ] || pg_basebackup -h cell1a -U postgres -D /var/lib/postgresql/standby -R -X stream -d 'host=cell1a user=postgres application_name=cell1b' && exec postgres -D /var/lib/postgresql/standby $COMMON -c cell.name=cell1b -c cell.member=b -c synchronous_commit=on" >/dev/null
for i in $(seq 1 60); do docker exec synth-exp2-c2-cell1b pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
for i in $(seq 1 60); do
  [ "$(docker exec synth-exp2-c2-cell1a psql -U postgres -Atc "select count(*) from pg_stat_replication where application_name='cell1b' and state='streaming'")" = 1 ] && break
  sleep 1
done
docker exec synth-exp2-c2-cell1a psql -U postgres -qc "alter system set synchronous_standby_names = 'cell1b'" -c "select pg_reload_conf()" >/dev/null
echo "primary cell1a + standby cell1b up (synchronous)"
