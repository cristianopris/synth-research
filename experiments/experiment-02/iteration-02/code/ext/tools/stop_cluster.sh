#!/bin/sh
# Remove every synth-exp2-c2-* container and the test network.
docker ps -a --format '{{.Names}}' | grep '^synth-exp2-c2-' | xargs -r docker rm -f >/dev/null 2>&1
docker network rm synth-exp2-c2 >/dev/null 2>&1 || true
