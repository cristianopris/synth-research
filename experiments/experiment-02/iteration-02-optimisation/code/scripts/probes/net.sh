#!/bin/sh
# Network / CFS probe: bridge RTT, K-way scatter, Poisson open-loop tails at small CPU slices, fsync.
set -u
IMG=rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55
W=${PROBE_DIR:-$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)/target/probe}
NET=synth-exp2-probe
P=synth-exp2-probe
cleanup() { for i in 1 2 3 4 5 6 7; do docker rm -f $P-s$i >/dev/null 2>&1; done; docker volume rm $P-fsync >/dev/null 2>&1; docker network rm $NET >/dev/null 2>&1; }
cleanup
docker network create $NET >/dev/null 2>&1 || true
# 4 plain echo servers at 0.4 CPU (scatter targets, RTT target)
for i in 1 2 3 4; do docker run -d --name $P-s$i --network $NET --cpus 0.4 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 >/dev/null; done
# echo servers burning 50 us per request: 0.1 CPU with 100 ms period (s5), 0.1 CPU with 10 ms period (s6), 0.4 CPU (s7)
docker run -d --name $P-s5 --network $NET --cpus 0.1 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null
docker run -d --name $P-s6 --network $NET --cpu-period 10000 --cpu-quota 1000 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null
docker run -d --name $P-s7 --network $NET --cpus 0.4 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null
sleep 2
C="docker run --rm --network $NET --cpus 1.0 -m 256m -v $W:/w:ro $IMG /w/probe"
echo "== rtt, 1 connection, 64 B, sequential"; $C rtt $P-s1:9000 20000 1
echo "== rtt, 8 connections"; $C rtt $P-s1:9000 10000 8
echo "== scatter k=2"; $C scatter $P-s1:9000,$P-s2:9000 20000
echo "== scatter k=4"; $C scatter $P-s1:9000,$P-s2:9000,$P-s3:9000,$P-s4:9000 20000
echo "== poisson 2000/s to a 0.4-CPU server burning 50 us/request (s7), 8 conns, 20 s"; $C poisson $P-s7:9000 2000 20 8
for r in 500 1000 1500; do
  echo "== poisson $r/s to a 0.1-CPU server (100 ms period) burning 50 us/request (s5), 8 conns, 20 s"; $C poisson $P-s5:9000 $r 20 8
  echo "== poisson $r/s to a 0.1-CPU server (10 ms period) burning 50 us/request (s6), 8 conns, 20 s"; $C poisson $P-s6:9000 $r 20 8
done
echo "== fsync 4 KiB appends on a named volume"; docker run --rm -v $P-fsync:/d -v $W:/w:ro $IMG /w/probe fsync /d/log 2000 4096
echo "== fsync 64 KiB appends on a named volume"; docker run --rm -v $P-fsync:/d -v $W:/w:ro $IMG /w/probe fsync /d/log2 1000 65536
cleanup
echo "== net probe done"
