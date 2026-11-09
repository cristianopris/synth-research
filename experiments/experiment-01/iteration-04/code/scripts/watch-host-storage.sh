#!/bin/sh
# Physical-host metadata only. All application/database work stays in containers.
set -eu
cd "$(dirname "$0")/.."
folder="${HOST_STORAGE_DIR:-/tmp/synth-public-e1-s04-host-input}"
mkdir -p "$folder"
write_sample() {
 free_bytes=$(df -kP . | awk 'NR==2 { printf "%.0f", $4 * 1024 }')
 case "$free_bytes" in ''|*[!0-9]*) echo 'Cannot measure physical host free space' >&2; return 1;; esac
 file=$(mktemp "$folder/.storage.XXXXXX")
 printf '{"recorded_at":"%s","free_bytes":%s,"source":"physical-host df -kP workspace","format_version":1}\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$free_bytes" > "$file"
 chmod 644 "$file"
 mv "$file" "$folder/storage.json"
}
write_sample
[ "${1:-}" != --once ] || exit 0
trap 'exit 0' INT TERM
while :; do sleep 1; write_sample; done
