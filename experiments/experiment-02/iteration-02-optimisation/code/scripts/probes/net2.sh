#!/bin/sh
# CFS follow-up: client overshoot baseline, single-threaded servers at small quotas, quota vs cpuset pinning.
set -u
IMG=rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55
W=${PROBE_DIR:-$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)/target/probe}
NET=synth-exp2-probe2
P=synth-exp2-probe2
cleanup() { for i in 1 2 3 4 5 6; do docker rm -f $P-s$i >/dev/null 2>&1; done; docker network rm $NET >/dev/null 2>&1; }
cleanup
docker network create $NET >/dev/null 2>&1 || true
docker run -d --name $P-s1 --network $NET --cpus 0.4 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 >/dev/null      # plain echo, 0.4 CPU
docker run -d --name $P-s2 --network $NET --cpus 0.1 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null   # 50 us burn, 0.1 CPU, 100 ms period
docker run -d --name $P-s3 --network $NET --cpu-period 10000 --cpu-quota 1000 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null  # 0.1 CPU, 10 ms period
docker run -d --name $P-s4 --network $NET --cpuset-cpus 7 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null   # pinned to one core, no quota
docker run -d --name $P-s5 --network $NET --cpus 0.25 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null  # 0.25 CPU, 100 ms period
docker run -d --name $P-s6 --network $NET --cpu-period 10000 --cpu-quota 2500 -m 64m -v $W:/w:ro $IMG /w/probe server 9000 50 >/dev/null  # 0.25 CPU, 10 ms period
sleep 2
C="docker run --rm --network $NET --cpuset-cpus 5,6 -m 256m -v $W:/w:ro $IMG /w/probe"
echo "== baseline: poisson 500/s, 1 conn, plain echo at 0.4 CPU (client overshoot + RTT)"; $C poisson $P-s1:9000 500 15 1
echo "== baseline: poisson 2000/s, 8 conns, plain echo at 0.4 CPU"; $C poisson $P-s1:9000 2000 15 8
echo "== 0.1 CPU/100ms, 50 us burn, poisson 500/s, 1 conn (single server thread)"; $C poisson $P-s2:9000 500 15 1
echo "== 0.1 CPU/10ms, 50 us burn, poisson 500/s, 1 conn"; $C poisson $P-s3:9000 500 15 1
echo "== 0.1 CPU/10ms, 50 us burn, poisson 1000/s, 2 conns"; $C poisson $P-s3:9000 1000 15 2
echo "== 0.25 CPU/100ms, 50 us burn, poisson 1000/s, 2 conns"; $C poisson $P-s5:9000 1000 15 2
echo "== 0.25 CPU/10ms, 50 us burn, poisson 1000/s, 2 conns"; $C poisson $P-s6:9000 1000 15 2
echo "== 0.25 CPU/10ms, 50 us burn, poisson 2000/s, 8 conns"; $C poisson $P-s6:9000 2000 15 8
echo "== cpuset 1 core, no quota, 50 us burn, poisson 2000/s, 8 conns"; $C poisson $P-s4:9000 2000 15 8
echo "== cpuset 1 core, no quota, 50 us burn, poisson 6000/s, 8 conns"; $C poisson $P-s4:9000 6000 15 8
echo "== rtt closed loop, 1 conn, 0.1 CPU/10ms burning server"; $C rtt $P-s3:9000 5000 1
cleanup
echo "== net2 probe done"
