#!/bin/sh
# Server-side tests of Coder 1's code (shmem.c, rmgr.c, queues, state_rebuild on a primary and a hot standby,
# redo on a standby and in crash recovery). Runs INSIDE a throwaway container of the pgdev image:
#   docker run --rm --name synth-exp2-c1-pg --cpus 1 -m 1g -v "$PWD:/build" synth-public-e2-i02-pgdev sh /build/ext/c1test/run.sh
set -u
BIN=/usr/lib/postgresql/18/bin
FAIL=0
fail() { echo "FAIL: $*"; FAIL=$((FAIL+1)); }
ok() { echo "ok: $*"; }

cd /build/ext
INC="-I. -I$(pg_config --includedir-server)"
gcc -shared -fPIC -fvisibility=hidden -O1 -g -Wall -DCELL_QUEUE_DEBUG $INC -o /tmp/c1test.so c1test/c1test.c util.c shmem.c rmgr.c state.c reads.c -lssl -lcrypto || exit 2
gcc -O1 -g -Wall $INC -DCELL_STANDALONE -o /tmp/st_gen state_test.c util.c state.c reads.c -lssl -lcrypto -lm || exit 2
rm -rf /tmp/c1d /tmp/c1_* /tmp/c1pg1 /tmp/c1pg2
mkdir -p /tmp/c1d && /tmp/st_gen --dump /tmp/c1d "${C1_SEED:-7}" || exit 2
chmod -R a+rX /tmp/c1d /tmp/c1test.so

gosu postgres $BIN/initdb -D /tmp/c1pg1 -A trust >/dev/null || exit 2
cat >> /tmp/c1pg1/postgresql.conf <<EOC
port = 5441
listen_addresses = ''
unix_socket_directories = '/tmp'
shared_preload_libraries = '/tmp/c1test'
wal_level = replica
max_wal_senders = 5
hot_standby = on
fsync = off
checkpoint_timeout = 30min
shared_buffers = 32MB
cell.k = 3
cell.group = 1
cell.secret = '00112233445566778899aabbccddeeff'
EOC
gosu postgres $BIN/pg_ctl -D /tmp/c1pg1 -w -l /tmp/c1pg1.log start >/dev/null || { cat /tmp/c1pg1.log; exit 2; }

psql1() { gosu postgres psql -X -q -h /tmp -p 5441 -U postgres -v ON_ERROR_STOP=1 "$@"; }
psql2() { gosu postgres psql -X -q -h /tmp -p 5442 -U postgres -v ON_ERROR_STOP=1 "$@"; }

psql1 -f /build/sql/schema.sql >/dev/null || exit 2
psql1 <<'EOS' || exit 2
CREATE FUNCTION c1_produce(int, int) RETURNS bigint AS '/tmp/c1test.so', 'c1_produce' LANGUAGE C;
CREATE FUNCTION c1_consume(int, int, int) RETURNS text AS '/tmp/c1test.so', 'c1_consume' LANGUAGE C;
CREATE FUNCTION c1_queue_selftest() RETURNS text AS '/tmp/c1test.so', 'c1_queue_selftest' LANGUAGE C;
CREATE FUNCTION c1_queue_detached_test() RETURNS text AS '/tmp/c1test.so', 'c1_queue_detached_test' LANGUAGE C;
CREATE FUNCTION c1_insert_record(bytea) RETURNS text AS '/tmp/c1test.so', 'c1_insert_record' LANGUAGE C;
CREATE FUNCTION c1_slow_drain(int) RETURNS bigint AS '/tmp/c1test.so', 'c1_slow_drain' LANGUAGE C;
CREATE FUNCTION c1_ack_selftest() RETURNS text AS '/tmp/c1test.so', 'c1_ack_selftest' LANGUAGE C;
CREATE FUNCTION c1_dump_apply_queue() RETURNS text AS '/tmp/c1test.so', 'c1_dump_apply_queue' LANGUAGE C;
EOS

echo "== outbox acknowledgement table"
R=$(psql1 -At -c "SELECT c1_ack_selftest()"); echo "$R"
echo "$R" | grep -q "^PASS" && ok "ack table" || fail "ack table"

echo "== queues: blocking push against a slow consumer"
psql1 -At -c "SELECT c1_consume(3000, 2500, 16384)" > /tmp/c1_consume.out 2>&1 &
CPID=$!
sleep 0.7
PMS=$(psql1 -At -c "SELECT c1_produce(3000, 16384)")
wait $CPID
cat /tmp/c1_consume.out
grep -q "^OK 3000 entries" /tmp/c1_consume.out && ok "consumer received 3000 entries in order, payloads intact" || fail "consumer"
[ "$PMS" -gt 1500 ] && ok "producer blocked while the ring was full ($PMS ms)" || fail "producer did not block ($PMS ms)"

echo "== queues: single-process behaviour"
R=$(psql1 -At -c "SELECT c1_queue_selftest()"); echo "$R"
echo "$R" | grep -q "^PASS" && ok "queue selftest" || fail "queue selftest"
R=$(psql1 -At -c "SELECT c1_queue_detached_test()"); echo "$R"
echo "$R" | grep -q "^PASS" && ok "detached overflow drops the oldest, never blocks" || fail "detached overflow"

wait_file() { # file, seconds
    i=0; while [ ! -s "$1" ] && [ $i -lt $(( $2 * 10 )) ]; do sleep 0.1; i=$((i+1)); done; [ -s "$1" ]
}
rebuild_and_report() { # port, include_delta(0/1)
    rm -f /tmp/c1_rebuild_$1 /tmp/c1_report_$1
    if [ "$2" = 1 ]; then gosu postgres touch /tmp/c1_include_delta_$1; else rm -f /tmp/c1_include_delta_$1; fi
    gosu postgres touch /tmp/c1_trigger_rebuild_$1
    wait_file /tmp/c1_rebuild_$1 30 || { fail "rebuild on $1 did not finish"; echo "--- logs"; cat /tmp/c1pg1.log /tmp/c1pg1b.log /tmp/c1pg2.log 2>/dev/null | tail -40; echo "--- processes"; ps aux | grep -i "postgres\|c1" | head -20; ls -la /tmp/c1_* ; return; }
    grep -q "^ok=1" /tmp/c1_rebuild_$1 || { fail "rebuild on $1 failed: $(cat /tmp/c1_rebuild_$1)"; tail -20 /tmp/c1pg1.log; return; }
    h1=$(sed -n 's/^hash=//p' /tmp/c1_rebuild_$1); h2=$(sed -n 's/^stream_hash=//p' /tmp/c1_rebuild_$1)
    [ -n "$h1" ] && [ "$h1" = "$h2" ] && ok "streaming rebuild hash on $1 equals the hash of the rebuilt State" || fail "streaming rebuild hash on $1 ($h2) differs from the rebuilt State's ($h1)"
    report $1
}
report() {
    rm -f /tmp/c1_report_$1
    gosu postgres touch /tmp/c1_trigger_report_$1
    i=0; while ! grep -q "^done=1" /tmp/c1_report_$1 2>/dev/null && [ $i -lt 300 ]; do sleep 0.1; i=$((i+1)); done
    cat /tmp/c1_report_$1
}
check_equal() { # port, label
    grep -q "^equal=1" /tmp/c1_report_$1 && ok "$2: state equals the effects-built state" || fail "$2: hashes differ"
    FE=$(sed -n 's/^feeds_equal=//p' /tmp/c1_report_$1)
    case "$FE" in 0/*|"") fail "$2: no feeds compared";; *) [ "${FE%/*}" = "${FE#*/}" ] && ok "$2: feeds equal ($FE)" || fail "$2: feeds differ ($FE)";; esac
}

echo "== rebuild on the primary"
psql1 -f /tmp/c1d/base.sql || exit 2
rebuild_and_report 5441 0
check_equal 5441 "primary rebuild vs base effects"

echo "== hot standby: rebuild, then redo -> queue -> state"
gosu postgres $BIN/pg_basebackup -h /tmp -p 5441 -U postgres -D /tmp/c1pg2 -R -X stream -c fast >/dev/null || exit 2
echo "port = 5442" >> /tmp/c1pg2/postgresql.conf
gosu postgres $BIN/pg_ctl -D /tmp/c1pg2 -w -l /tmp/c1pg2.log start >/dev/null || { cat /tmp/c1pg2.log; exit 2; }
i=0; while [ "$(psql2 -At -c 'select pg_is_in_recovery()' 2>/dev/null)" != "t" ] && [ $i -lt 100 ]; do sleep 0.2; i=$((i+1)); done
rebuild_and_report 5442 0
check_equal 5442 "standby rebuild (read-only, hot standby) vs base effects"
psql1 -f /tmp/c1d/delta_abort.sql || fail "delta_abort.sql"
psql1 -f /tmp/c1d/delta_commit.sql || fail "delta_commit.sql"
sleep 2
gosu postgres touch /tmp/c1_include_delta_5442
report 5442
check_equal 5442 "standby live state after redo of the committed and the aborted record"
grep -q "dropped=[1-9]" /tmp/c1_report_5442 && ok "standby dropped the aborted transaction's record" || fail "no dropped record on the standby"
grep -q "applied=[1-9]" /tmp/c1_report_5442 && ok "standby applied the committed record" || fail "no applied record on the standby"
rebuild_and_report 5442 1
check_equal 5442 "standby fresh rebuild after the delta"
rebuild_and_report 5441 1
check_equal 5441 "primary fresh rebuild after the delta"

echo "== crash recovery: redo into the queue, rebuild attaches and replays"
gosu postgres $BIN/pg_ctl -D /tmp/c1pg2 -m fast -w stop >/dev/null
gosu postgres $BIN/pg_ctl -D /tmp/c1pg1 -m immediate -w stop >/dev/null
gosu postgres $BIN/pg_ctl -D /tmp/c1pg1 -w -l /tmp/c1pg1b.log start >/dev/null || { cat /tmp/c1pg1b.log; exit 2; }
grep -i "redo\|recovery" /tmp/c1pg1b.log | head -3
echo "-- queue after redo (xid len committed in_progress checksum):"
psql1 -At -c "SELECT c1_dump_apply_queue()" | tee /tmp/c1_dump.txt
[ "$(grep -c . /tmp/c1_dump.txt)" = 2 ] && ok "redo pushed exactly the two records" || fail "redo pushed $(grep -c . /tmp/c1_dump.txt) records, expected 2"
[ "$(awk '$3==1' /tmp/c1_dump.txt | wc -l)" = 1 ] && ok "one of them committed, one not" || fail "commit status of the redo records"
rebuild_and_report 5441 1
check_equal 5441 "after crash recovery"
grep -q "dropped=[1-9]" /tmp/c1_report_5441 && ok "crash recovery: aborted record dropped by the xid check" || fail "crash recovery: no dropped record"
grep -q "applied=[1-9]" /tmp/c1_report_5441 && ok "crash recovery: committed record replayed from the queue" || fail "crash recovery: nothing replayed"

echo "== redo blocks on a full queue with a live consumer, and shuts down while blocked"
gosu postgres $BIN/pg_ctl -D /tmp/c1pg2 -w -l /tmp/c1pg2b.log start >/dev/null || { cat /tmp/c1pg2b.log; exit 2; }
i=0; while [ "$(psql2 -At -c 'select pg_is_in_recovery()' 2>/dev/null)" != "t" ] && [ $i -lt 100 ]; do sleep 0.2; i=$((i+1)); done
catch_up() { # seconds
    i=0; while [ $i -lt $(( $1 * 5 )) ]; do
        P=$(psql1 -At -c "select pg_current_wal_lsn()"); S=$(psql2 -At -c "select pg_last_wal_replay_lsn()" 2>/dev/null)
        [ "$P" = "$S" ] && return 0; sleep 0.2; i=$((i+1)); done; return 1
}
catch_up 30 || fail "standby did not catch up before the blocking test"
psql2 -At -c "SELECT c1_slow_drain(7000)" > /tmp/c1_slow.out 2>&1 &
SPID=$!
sleep 0.5
for k in $(seq 1 40); do psql1 -At -c "SELECT length(c1_insert_record(decode(repeat('ab', 1048576), 'hex')))" >/dev/null; done
sleep 2
P=$(psql1 -At -c "select pg_current_wal_lsn()"); S=$(psql2 -At -c "select pg_last_wal_replay_lsn()")
[ "$P" != "$S" ] && ok "standby replay stalled while the queue was full and a consumer was attached ($S behind $P)" || fail "replay was not blocked by the full queue"
wait $SPID
catch_up 60 && ok "standby caught up once the consumer drained the queue" || fail "standby never caught up"
cat /tmp/c1_slow.out
psql2 -At -c "SELECT c1_slow_drain(30000)" > /tmp/c1_slow2.out 2>&1 &
sleep 0.5
for k in $(seq 1 40); do psql1 -At -c "SELECT length(c1_insert_record(decode(repeat('cd', 1048576), 'hex')))" >/dev/null; done
sleep 2
P=$(psql1 -At -c "select pg_current_wal_lsn()"); S=$(psql2 -At -c "select pg_last_wal_replay_lsn()")
[ "$P" != "$S" ] && ok "redo is blocked on the queue at the time of the shutdown ($S behind $P)" || fail "redo was not blocked before the shutdown test"
T0=$(date +%s)
gosu postgres $BIN/pg_ctl -D /tmp/c1pg2 -m fast -t 25 -w stop >/dev/null 2>&1 && ok "fast shutdown of the standby while redo was blocked on the queue ($(( $(date +%s) - T0 )) s)" || { fail "standby did not shut down while redo was blocked"; pkill -9 postgres; }
wait

echo "-- drain log (primary after crash, standby):"
grep "c1 drain\|cell queue" /tmp/c1pg1b.log /tmp/c1pg2.log | cut -d' ' -f1,2,4- | head -12
gosu postgres $BIN/pg_ctl -D /tmp/c1pg1 -m fast -w stop >/dev/null
if [ $FAIL -eq 0 ]; then echo "C1TEST: ALL PASSED"; else echo "C1TEST: $FAIL FAILED"; fi
exit $FAIL
