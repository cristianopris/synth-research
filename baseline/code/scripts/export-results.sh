#!/bin/sh
# Copy the complete results volume, including nested load-sweep bundles.
set -eu
cd "$(dirname "$0")/.."
DOCKER=${DOCKER:-docker}
if [ "$#" -gt 1 ]; then
  echo 'usage: scripts/export-results.sh [new-output-directory]' >&2
  exit 2
fi
output=${1:-exports/results-$(date -u +%Y%m%dT%H%M%SZ)}
if [ -e "$output" ]; then
  echo "Output already exists; choose a new directory: $output" >&2
  exit 2
fi
container=$("$DOCKER" compose ps -q api)
if [ -z "$container" ]; then
  echo 'Start the API container first; it mounts the project results volume.' >&2
  exit 1
fi
mkdir -p "$output"
"$DOCKER" cp "$container:/results/." "$output/"
printf 'Complete results copied to %s\n' "$output"
