#!/bin/sh
# Primary + synchronous standby scenario (needs ext/tools/start_standby.sh first): read-your-writes at the standby,
# then stop the standby (commits cannot complete their remote_apply wait -> timed_out), start it, retry.
set -eu
cd "$(dirname "$0")/../.."
RC=0
ext/tools/run_py.sh e2e_standby.py all || RC=1
docker stop synth-exp2-c2-cell1b >/dev/null
ext/tools/run_py.sh e2e_standby.py stop || RC=1
docker start synth-exp2-c2-cell1b >/dev/null
ext/tools/run_py.sh e2e_standby.py back || RC=1
exit $RC
