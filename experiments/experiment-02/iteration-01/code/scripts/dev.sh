#!/bin/sh
# Run a command inside the pinned rust image, attached to the compose network, with this
# workspace, your cargo target volume, the compose `secrets` volume and the export volume
# mounted. Lets a dev build act as a service without an image build:
#   scripts/dev.sh --alias engine -- /t/debug/engine            (stands in for the engine)
#   scripts/dev.sh -- /t/debug/migrate                           (migrate against db + engine)
#   scripts/dev.sh --alias driver -- /t/debug/driver
#   scripts/dev.sh -- curl -s http://engine:8080/health
# Environment inside: DATABASE_URL, ENGINE_URL, PGPASSWORD, plus whatever -e you pass.
# The compose network must exist (`docker compose up -d db` creates it). Give long-running
# uses a time limit and run them in the background.
set -eu
cd "$(dirname "$0")/.."
IMG=rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55
ARGS=""
NAME=""
while [ $# -gt 0 ]; do
  case "$1" in
    --alias) ARGS="$ARGS --network-alias $2"; NAME="--name synth-public-e2-i01-dev-$2"; shift 2;;
    -e) ARGS="$ARGS -e $2"; shift 2;;
    --) shift; break;;
    *) break;;
  esac
done
# Defaults first, so a caller's -e (or an exported DATABASE_URL/ENGINE_URL) overrides them.
exec docker run --rm $NAME --network synth-public-e2-i01_social \
  -v "$PWD:/build" -w /build \
  -v "${CARGO_TARGET_VOLUME:-synth-public-e2-i01-target}:/t" \
  -v synth-public-e2-i01_secrets:/secrets \
  -v "${EXPORT_VOLUME:-synth-public-export-sample}:/export:ro" \
  -e DATABASE_URL="${DATABASE_URL:-host=db user=synth password=synth dbname=synth}" \
  -e ENGINE_URL="${ENGINE_URL:-http://engine:8080}" -e PGPASSWORD=synth \
  $ARGS "$IMG" "$@"
