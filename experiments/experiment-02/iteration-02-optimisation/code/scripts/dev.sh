#!/bin/sh
# Run a command inside the pinned rust image, attached to the compose network, with this workspace, your cargo
# target volume, the compose `secrets` volume and the export volume mounted. Lets a dev build act as a service
# or a tool without an image build:
#   scripts/dev.sh --alias driver -- /t/debug/driver               (stands in for the driver; stop the compose driver first)
#   scripts/dev.sh -- /t/debug/migrate                             (migrate against the cells)
#   scripts/dev.sh -- /t/debug/check smoke --driver http://driver:7700
#   scripts/dev.sh -- curl -s http://driver:7700/ready
# Environment inside: CELLS, CLUSTER_SECRET (both taken from compose.yaml unless already set), DRIVER_URL,
# plus whatever -e you pass. The compose network must exist (`make up` creates it). Give long-running uses a
# time limit and run them in the background.
set -eu
cd "$(dirname "$0")/.."
IMG=rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55
ARGS=""
NAME=""
while [ $# -gt 0 ]; do
  case "$1" in
    --alias) ARGS="$ARGS --network-alias $2"; NAME="--name synth-public-e2-opt-dev-$2"; shift 2;;
    -e) ARGS="$ARGS -e $2"; shift 2;;
    --) shift; break;;
    *) break;;
  esac
done
CELLS_DEFAULT=$(sed -n 's/^      CELLS: //p' compose.yaml | head -1)
SECRET_DEFAULT=$(sed -n 's/.*CLUSTER_SECRET: "${CLUSTER_SECRET:-\([0-9a-f]*\)}".*/\1/p' compose.yaml | head -1)
# Defaults first, so a caller's -e (or an exported CELLS/CLUSTER_SECRET) overrides them.
exec docker run --rm $NAME --network synth-public-e2-opt_social \
  -v "$PWD:/build" -w /build \
  -v "${CARGO_TARGET_VOLUME:-synth-public-e2-opt-target}:/t" \
  -v synth-public-e2-opt_secrets:/secrets \
  -v "${EXPORT_VOLUME:-synth-public-export-sample}:/export:ro" \
  -e CELLS="${CELLS:-$CELLS_DEFAULT}" -e CLUSTER_SECRET="${CLUSTER_SECRET:-$SECRET_DEFAULT}" \
  -e DRIVER_URL="${DRIVER_URL:-http://driver:7700}" \
  $ARGS "$IMG" "$@"
