#!/bin/sh
# PostgreSQL replication probe on this VM: primary + 2 streaming standbys, synchronous_commit=remote_apply,
# FIRST 2 (s1,s2). Measures: standby bootstrap (pg_basebackup) time; insert commit latency/throughput
# local vs ANY 1 vs FIRST 2 remote_apply; write stall when a sync standby is killed until the sync set is
# changed by ALTER SYSTEM + reload; promotion time of a standby; rejoin of the old primary by pg_rewind.
set -u
IMG=postgres:18.3@sha256:7e32e9833a6fb1c92c32552794cb6ed569d51b445a54907d35fc112ef39684db
NET=synth-exp2-probe-pg
P=synth-exp2-pg
cleanup() { for n in p s1 s2 s3 s1b; do docker rm -f $P-$n >/dev/null 2>&1; done; for v in p s1 s2 s3 s1b; do docker volume rm $P-$v >/dev/null 2>&1; done; docker network rm $NET >/dev/null 2>&1; }
cleanup
docker network create $NET >/dev/null 2>&1 || true
PGCONF="-c wal_level=replica -c max_wal_senders=10 -c wal_keep_size=512MB -c hot_standby=on -c fsync=on -c synchronous_commit=on -c shared_buffers=256MB -c max_connections=60 -c checkpoint_timeout=15min -c max_wal_size=2GB -c log_min_messages=warning -c wal_log_hints=on"
docker run -d --name $P-p --network $NET --cpus 1.0 -m 1g -e POSTGRES_PASSWORD=x -e POSTGRES_HOST_AUTH_METHOD=trust -v $P-p:/var/lib/postgresql $IMG postgres $PGCONF >/dev/null
for i in $(seq 1 60); do docker exec $P-p pg_isready -U postgres -q && break; sleep 1; done
docker exec $P-p sh -c 'echo "host replication all all trust" >> "$PGDATA/pg_hba.conf"; echo "host all all all trust" >> "$PGDATA/pg_hba.conf"'
docker exec $P-p psql -U postgres -qc "SELECT pg_reload_conf()" >/dev/null
echo "== load pgbench scale 30 (~450 MB) on the primary"
S=$(date +%s%N); docker exec $P-p pgbench -i -s 30 -q -U postgres postgres 2>&1 | grep -iE 'error|fatal|done in'; E=$(date +%s%N); echo "pgbench init: $(( (E-S)/1000000 )) ms"
docker exec $P-p psql -U postgres -qc "CREATE TABLE t(id bigint, v int); CREATE INDEX ON t(id);"
docker exec $P-p sh -c 'printf "\\\\set id random(1,1000000000)\nINSERT INTO t(id,v) VALUES (:id,1);\n" > /tmp/ins.sql; cat /tmp/ins.sql'
docker exec $P-p psql -U postgres -qAtc "SELECT pg_size_pretty(pg_database_size('postgres'))"

start_standby() { # name app_name
  docker run -d --name $P-$1 --network $NET --cpus 0.5 -m 1g --user postgres -v $P-$1:/var/lib/postgresql -e PGDATA=/var/lib/postgresql/18/docker $IMG sh -c "mkdir -p \$PGDATA && chmod 700 \$PGDATA && S=\$(date +%s%N) && pg_basebackup -h $P-p -U postgres -D \$PGDATA -R -X stream --checkpoint=fast -d 'host=$P-p user=postgres application_name=$2' && E=\$(date +%s%N) && echo basebackup_ms \$(( (E-S)/1000000 )) && exec postgres $PGCONF" >/dev/null
}
echo "== bootstrap s1 and s2 by pg_basebackup (in parallel)"
start_standby s1 s1; start_standby s2 s2
for n in s1 s2; do for i in $(seq 1 180); do docker exec $P-$n pg_isready -U postgres -q 2>/dev/null && break; sleep 1; done; docker logs $P-$n 2>&1 | grep -E 'basebackup_ms|error|fatal' | sed "s/^/$n /"; done
docker exec $P-p psql -U postgres -qc "SELECT application_name, state, sync_state FROM pg_stat_replication"

bench() { # label
  echo "== inserts, 16 clients, 10 s: $1"; docker exec $P-p pgbench -n -c 16 -j 4 -T 10 -f /tmp/ins.sql -U postgres postgres 2>&1 | grep -iE 'tps|latency average|error|fatal'
  echo "== inserts, 1 client, 10 s: $1"; docker exec $P-p pgbench -n -c 1 -T 10 -f /tmp/ins.sql -U postgres postgres 2>&1 | grep -iE 'tps|latency average|error|fatal'
}
setsync() { docker exec $P-p psql -U postgres -qc "ALTER SYSTEM SET synchronous_standby_names = '$1'" -c "ALTER SYSTEM SET synchronous_commit = '$2'" -c "SELECT pg_reload_conf()" >/dev/null; sleep 1; docker exec $P-p psql -U postgres -qAtc "SELECT application_name || ':' || sync_state FROM pg_stat_replication" | tr '\n' ' '; echo; }
bench "synchronous_commit=on, no sync standbys (local fsync only)"
setsync "ANY 1 (s1,s2)" remote_apply
bench "remote_apply, ANY 1 (s1,s2)"
setsync "FIRST 2 (s1,s2)" remote_apply
bench "remote_apply, FIRST 2 (s1,s2) (apply on both before ack)"

echo "== kill s1 while inserting under FIRST 2; change the sync set ~0.3 s later by ALTER SYSTEM + reload; per-insert latency around the event"
docker exec -d $P-p sh -c 'for i in $(seq 1 600); do S=$(date +%s%N); psql -U postgres -qAtc "INSERT INTO t VALUES (1,1)" >/dev/null 2>&1; E=$(date +%s%N); echo "$(( (E-S)/1000000 )) ms at $(date +%T.%N | cut -c1-12)"; done > /tmp/loop.out 2>&1'
sleep 3
echo "kill s1 at $(date +%T.%N | cut -c1-12)"; docker kill $P-s1 >/dev/null
sleep 0.3
echo "reload at $(date +%T.%N | cut -c1-12)"; docker exec $P-p psql -U postgres -qc "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (s2)'" -c "SELECT pg_reload_conf()" >/dev/null
echo "reload done at $(date +%T.%N | cut -c1-12)"
sleep 6
docker exec $P-p sh -c 'sort -n /tmp/loop.out | tail -3; echo "--- inserts observed: $(wc -l < /tmp/loop.out)"'

echo "== hung standby: docker pause s2 while inserting under FIRST 1 (s2); unpause after 2 s; max insert latency"
docker exec -d $P-p sh -c 'for i in $(seq 1 600); do S=$(date +%s%N); psql -U postgres -qAtc "INSERT INTO t VALUES (1,1)" >/dev/null 2>&1; E=$(date +%s%N); echo "$(( (E-S)/1000000 )) ms"; done > /tmp/loop2.out 2>&1'
sleep 2; docker pause $P-s2 >/dev/null; sleep 2; docker unpause $P-s2 >/dev/null; sleep 5
docker exec $P-p sh -c 'sort -n /tmp/loop2.out | tail -2; echo "--- inserts observed: $(wc -l < /tmp/loop2.out)"'

echo "== promotion: kill the primary; promote s2; time until it accepts a committed insert"
S=$(date +%s%N); docker kill $P-p >/dev/null
docker exec $P-s2 psql -U postgres -qc "SELECT pg_promote(wait := true, wait_seconds := 30)" >/dev/null
docker exec $P-s2 psql -U postgres -qc "ALTER SYSTEM SET synchronous_standby_names = ''" -c "SELECT pg_reload_conf()" >/dev/null
docker exec $P-s2 psql -U postgres -qAtc "INSERT INTO t VALUES (2,2) RETURNING 'insert-after-promote-ok'"
E=$(date +%s%N); echo "promote + reload + first committed insert: $(( (E-S)/1000000 )) ms (includes docker exec overheads)"
echo "-- docker exec + psql overhead alone:"; S=$(date +%s%N); docker exec $P-s2 psql -U postgres -qAtc "SELECT 1" >/dev/null; E=$(date +%s%N); echo "$(( (E-S)/1000000 )) ms"

echo "== rejoin the killed primary as a standby of s2 by pg_rewind"
docker run -d --name $P-s1b --network $NET --cpus 0.5 -m 1g --user postgres -v $P-p:/var/lib/postgresql -e PGDATA=/var/lib/postgresql/18/docker $IMG sh -c "S=\$(date +%s%N); pg_ctl -D \$PGDATA -w start -o '$PGCONF' >/dev/null 2>&1; pg_ctl -D \$PGDATA -m fast -w stop >/dev/null 2>&1; pg_rewind --target-pgdata=\$PGDATA --source-server='host=$P-s2 user=postgres' 2>&1 | tail -1; touch \$PGDATA/standby.signal; echo \"primary_conninfo = 'host=$P-s2 user=postgres application_name=p'\" >> \$PGDATA/postgresql.auto.conf; E=\$(date +%s%N); echo rewind_ms \$(( (E-S)/1000000 )); exec postgres $PGCONF" >/dev/null
for i in $(seq 1 60); do docker exec $P-s1b pg_isready -U postgres -q 2>/dev/null && break; sleep 1; done
docker logs $P-s1b 2>&1 | grep -E 'rewind|Done|failed|error' | head -5
docker exec $P-s2 psql -U postgres -qAtc "SELECT application_name || ':' || state FROM pg_stat_replication"
docker exec $P-s1b psql -U postgres -qAtc "SELECT pg_is_in_recovery(), count(*) FROM t"
echo "== memory of an idle standby (RSS sum of postgres processes, MB; shared buffers counted per process)"; docker exec $P-s2 sh -c 'ps -o rss= -C postgres | awk "{s+=\$1} END {print s/1024}"'
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.CPUPerc}}' $P-s2 $P-s1b
cleanup
echo "== pg probe done"
