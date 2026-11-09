#!/bin/sh
# Footprint of the serving State for a half-1x share. Inside a throwaway pgdev container:
#   docker run --rm --name synth-exp2-c1-mem --cpus 1 -m 1g -v "$PWD:/build" synth-public-e2-i02-pgdev sh /build/ext/c1test/mem.sh [requests]
set -u
BIN=/usr/lib/postgresql/18/bin
cd /build/ext
INC="-I. -I$(pg_config --includedir-server)"
gcc -shared -fPIC -fvisibility=hidden -O2 -g -Wall $INC -o /tmp/c1test.so c1test/c1test.c util.c shmem.c rmgr.c state.c reads.c -lssl -lcrypto || exit 2
gcc -O2 -Wall $INC -DCELL_STANDALONE -o /tmp/st_gen state_test.c util.c state.c reads.c -lssl -lcrypto -lm || exit 2
rm -rf /tmp/c1pgm /tmp/c1_* /tmp/scaled.bin
mkdir -p /tmp/scaled && chmod 777 /tmp/scaled && /tmp/st_gen --gen-scaled /tmp/scaled.bin "${1:-500000}" /tmp/scaled "${C1_K:-2}" || exit 2
chmod -R a+rX /tmp/scaled
chmod a+r /tmp/scaled.bin /tmp/c1test.so
gosu postgres $BIN/initdb -D /tmp/c1pgm -A trust >/dev/null || exit 2
cat >> /tmp/c1pgm/postgresql.conf <<EOC
port = 5451
listen_addresses = ''
unix_socket_directories = '/tmp'
shared_preload_libraries = '/tmp/c1test'
shared_buffers = 128MB
log_min_messages = debug1
cell.k = ${C1_K:-2}
cell.group = 1
cell.p_budget_mb = ${C1_P_BUDGET:-128}
cell.secret = '00112233445566778899aabbccddeeff'
EOC
gosu postgres $BIN/pg_ctl -D /tmp/c1pgm -w -l /tmp/c1pgm.log start >/dev/null || { cat /tmp/c1pgm.log; exit 2; }
sleep 1
echo "== rebuild from tables"
P="gosu postgres psql -X -q -h /tmp -p 5451 -U postgres -v ON_ERROR_STOP=1"
$P -f /build/sql/schema.sql >/dev/null || exit 2
T0=$(date +%s)
for t in s_profiles users handles follows posts likes like_marks comments request_results s_blocks s_tombstones; do
    $P -c "COPY $t FROM '/tmp/scaled/$t.tsv'" || exit 2
done
$P -c "ANALYZE" 
echo "tables loaded in $(( $(date +%s) - T0 )) s"
gosu postgres touch /tmp/c1_trigger_rebuild_5451
i=0; while [ ! -s /tmp/c1_rebuild_5451 ] && [ $i -lt 1200 ]; do sleep 0.5; i=$((i+1)); done
cat /tmp/c1_rebuild_5451
grep -q "^stream_ok=1" /tmp/c1_rebuild_5451 && [ "$(sed -n 's/^hash=//p' /tmp/c1_rebuild_5451)" = "$(sed -n 's/^stream_hash=//p' /tmp/c1_rebuild_5451)" ] && echo "STREAM HASH OK" || echo "STREAM HASH MISMATCH"
grep "cell rebuild:" /tmp/c1pgm.log | sed "s/^.*cell rebuild: //"
gosu postgres touch /tmp/c1_trigger_mem_5451
i=0; while ! grep -q "^done=1" /tmp/c1_mem_5451 2>/dev/null && [ $i -lt 600 ]; do sleep 0.5; i=$((i+1)); done
echo '== effects applied to a fresh state (no presizing)'
cat /tmp/c1_mem_5451
gosu postgres $BIN/pg_ctl -D /tmp/c1pgm -m fast -w stop >/dev/null
