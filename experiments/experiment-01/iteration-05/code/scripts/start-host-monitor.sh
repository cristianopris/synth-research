#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
folder="${HOST_STORAGE_DIR:-/tmp/synth-public-e1-s05-host-input}"
mkdir -p "$folder"
if [ -f "$folder/monitor.pid" ]; then
 old_pid=$(cat "$folder/monitor.pid")
 case "$old_pid" in ''|*[!0-9]*) old_pid=0;; esac
 if [ "$old_pid" -gt 0 ] && kill -0 "$old_pid" 2>/dev/null; then
  case "$(ps -p "$old_pid" -o command=)" in *watch-host-storage.sh*)
   ./scripts/watch-host-storage.sh --once
   printf 'Physical host storage monitor already running (PID %s).\n' "$old_pid"
   exit 0;; esac
 fi
fi
./scripts/watch-host-storage.sh --once
nohup "$PWD/scripts/watch-host-storage.sh" > "$folder/monitor.log" 2>&1 &
printf '%s\n' "$!" > "$folder/monitor.pid"
printf 'Physical host storage monitor started (PID %s); metadata: %s\n' "$!" "$folder/storage.json"
