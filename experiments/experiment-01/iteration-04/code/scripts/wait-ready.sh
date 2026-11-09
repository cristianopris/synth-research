#!/bin/sh
# Workers publish their full handshake asynchronously after container startup.
set -eu
cd "$(dirname "$0")/.."
DOCKER=${DOCKER:-docker}
attempt=0
while [ "$attempt" -lt 60 ]; do
 if "$DOCKER" compose run --rm --no-deps admin verify-ready; then
  exit 0
 fi
 attempt=$((attempt+1))
 sleep 1
done
echo 'Readiness did not complete; services and data are retained for diagnosis.' >&2
exit 1
