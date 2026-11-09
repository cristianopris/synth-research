#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
if [ "${1:-}" != --destroy-synth-public-baseline-volumes ]; then
 echo 'Reset is destructive. Pass --destroy-synth-public-baseline-volumes explicitly.' >&2
 exit 1
fi
DOCKER=${DOCKER:-docker}
project=$("$DOCKER" compose config | sed -n 's/^name: //p')
[ -n "$project" ] || { echo 'Cannot determine Compose project; refusing reset.' >&2; exit 1; }
printf 'Destroying project %s volumes:\n' "$project"
"$DOCKER" volume ls --filter "label=com.docker.compose.project=$project" --format '{{.Name}}'
"$DOCKER" compose down --volumes
