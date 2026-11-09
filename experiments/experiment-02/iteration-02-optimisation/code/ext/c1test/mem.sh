#!/bin/sh
# Footprint of the serving State for one group's share of the data. Inside a throwaway pgdev container:
#   docker run --rm --name synth-exp2-c1-mem --cpus 1 -m 1g -v "$PWD:/build" synth-public-e2-opt-pgdev sh /build/ext/c1test/mem.sh [requests]
# The shares of the optimisation round (IMPLEMENTATION-SPEC-OPT.md A6/D8): a cell of the series' size, the settings of
# supervisor.sh (D7), the share of 4x data on 12 cells (50,000 users of the group, 250,000 own posts, 2.5 M follows,
# 500,000 likes and marks, S profiles of 200,000 users, P at its 64 MiB budget):
#   docker run --rm --name synth-exp2-c1-mem --cpus 0.4125 -m 528m -e C1_SHARE=4x12 -e C1_K=4 -e C1_P_BUDGET=64 \
#       -v "$PWD:/build" synth-public-e2-opt-pgdev sh /build/ext/c1test/mem.sh 500000
# (C1_SHARE=2x6 C1_K=2 is the share of 2x data on 6 cells.) After the rebuild and after the stream of changes the script
# prints the cgroup's memory.current and memory.stat (anon, file, shmem, kernel) and the RSS of every process.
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
shared_buffers = ${C1_SHARED_BUFFERS:-32MB}
max_connections = 20
max_worker_processes = 24
io_method = sync
log_min_messages = debug1
cell.k = ${C1_K:-2}
cell.group = 1
cell.p_budget_mb = ${C1_P_BUDGET:-64}
cell.secret = '00112233445566778899aabbccddeeff'
EOC
gosu postgres $BIN/pg_ctl -D /tmp/c1pgm -w -l /tmp/c1pgm.log start >/dev/null || { cat /tmp/c1pgm.log; exit 2; }
sleep 1
echo "== rebuild from tables"
memreport() {
    echo "-- memory ($1)"
    if [ -r /sys/fs/cgroup/memory.current ]; then
        echo "cgroup memory.current $(( $(cat /sys/fs/cgroup/memory.current) / 1048576 )) MiB, limit $(cat /sys/fs/cgroup/memory.max)"
        awk '/^(anon|file|shmem|kernel|slab|sock|file_mapped) / { printf "  %-12s %8.1f MiB\n", $1, $2 / 1048576 }' /sys/fs/cgroup/memory.stat
        [ -r /sys/fs/cgroup/memory.peak ] && echo "  peak         $(( $(cat /sys/fs/cgroup/memory.peak) / 1048576 )) MiB"
    fi
    for d in /proc/[0-9]*; do
        [ -r $d/status ] || continue
        awk -v pid="${d#/proc/}" '/^Name:/ { n = $2 } /^VmRSS:/ { rss = $2 } /^RssAnon:/ { an = $2 } /^RssShmem:/ { sh = $2 } /^RssFile:/ { fl = $2 }
            END { if (rss > 4096) printf "  pid %-6s %-22s rss %7.1f MiB (anon %7.1f, shmem %6.1f, file %6.1f)\n", pid, n, rss / 1024, an / 1024, sh / 1024, fl / 1024 }' $d/status
    done
}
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
memreport "after the rebuild from the tables (own data and S; P is empty after a rebuild)"
# the full state (own data, S and P filled to its budget) built from the effect stream, alone in the process: the live
# rebuilt state is freed first, and held while the memory is read
gosu postgres touch /tmp/c1_trigger_free_live_5451
sleep 1
gosu postgres touch /tmp/c1_mem_hold_5451
gosu postgres touch /tmp/c1_trigger_mem_5451
i=0; while ! grep -q "^done=1" /tmp/c1_mem_5451 2>/dev/null && [ $i -lt 1200 ]; do sleep 0.5; i=$((i+1)); done
echo '== effects applied to a fresh state (no presizing)'
cat /tmp/c1_mem_5451
memreport "the full state (own data, S and P at its budget), the only one in the process"
rm -f /tmp/c1_mem_hold_5451
sleep 2
gosu postgres $BIN/pg_ctl -D /tmp/c1pgm -m fast -w stop >/dev/null
