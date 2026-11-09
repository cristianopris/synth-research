#!/bin/sh
# Does pg_rewind work from a source with full_page_writes = off? (throwaway clusters in the pgdev image)
#   sh tests/rewind_fpw.sh [on|off]
set -u
if [ "${1:-}" != "--inside" ]; then
  cd "$(dirname "$0")/.."
  exec docker run --rm -v "$PWD:/build" synth-public-e2-opt-pgdev sh /build/tests/rewind_fpw.sh --inside "${1:-off}"
fi
FPW=${2:-off}
BIN=/usr/lib/postgresql/18/bin
rm -rf /tmp/rw1 /tmp/rw2
gosu postgres $BIN/initdb -D /tmp/rw1 -A trust >/dev/null || exit 2
cat >> /tmp/rw1/postgresql.conf <<EOC
port = 5471
listen_addresses = ''
unix_socket_directories = '/tmp'
wal_log_hints = on
full_page_writes = $FPW
fsync = off
max_wal_senders = 5
EOC
echo "host replication all all trust" >> /tmp/rw1/pg_hba.conf
gosu postgres $BIN/pg_ctl -D /tmp/rw1 -w -l /tmp/rw1.log start >/dev/null || { cat /tmp/rw1.log; exit 2; }
gosu postgres $BIN/pg_basebackup -h /tmp -p 5471 -U postgres -D /tmp/rw2 -R -X stream -c fast >/dev/null || exit 2
echo "port = 5472" >> /tmp/rw2/postgresql.conf
gosu postgres $BIN/pg_ctl -D /tmp/rw2 -w -l /tmp/rw2.log start >/dev/null || { cat /tmp/rw2.log; exit 2; }
P1="gosu postgres psql -X -q -h /tmp -p 5471 -U postgres"
P2="gosu postgres psql -X -q -h /tmp -p 5472 -U postgres"
$P1 -c "create table t(i int); insert into t select generate_series(1,1000);" || exit 2
sleep 1
gosu postgres $BIN/pg_ctl -D /tmp/rw2 promote -w >/dev/null || exit 2
$P1 -c "insert into t select generate_series(1001,2000);"   # the old primary diverges
$P2 -c "insert into t select generate_series(3001,4000);"
gosu postgres $BIN/pg_ctl -D /tmp/rw1 -m fast -w stop >/dev/null
echo "== pg_rewind from a source with full_page_writes = $FPW"
gosu postgres $BIN/pg_rewind --target-pgdata=/tmp/rw1 --source-server="host=/tmp port=5472 user=postgres dbname=postgres" 2>&1 | tail -4
echo "rc=$?"
gosu postgres $BIN/pg_ctl -D /tmp/rw2 -m fast -w stop >/dev/null
