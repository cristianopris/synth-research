#!/bin/sh
# Outbox fault scenario between two groups: stop the second cell, change things, start it, retry. Needs the
# cluster of ext/tools/start_cluster.sh 2 and Docker.
set -eu
cd "$(dirname "$0")/../.."
ext/tools/run_py.sh e2e_faults.py setup
docker stop synth-exp2-c2-cell2a >/dev/null
ext/tools/run_py.sh e2e_faults.py down || RC=$?
docker start synth-exp2-c2-cell2a >/dev/null
ext/tools/run_py.sh e2e_faults.py up || RC=$?
exit ${RC:-0}
