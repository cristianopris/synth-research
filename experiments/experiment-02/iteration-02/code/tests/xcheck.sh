#!/bin/sh
# Cross-language check of the type-1 request byte layout: Rust (src/proto.rs) encodes one request per opcode
# (and a few variants), the C parser of the extension (rq_parse in ext/proto.h, with ext/util.c's readers) decodes
# them, and both print the same canonical line per request. Needs the pgdev image (see scripts/pgxs.sh).
#   sh tests/xcheck.sh
set -eu
cd "$(dirname "$0")/.."
D=.xcheck.$$
mkdir -p "$D"
trap 'rm -rf "$D"' EXIT
CARGO_IMG=rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55
docker run --rm -v "$PWD:/build" -w /build \
  -v synth-public-e2-i02-cargo-registry:/usr/local/cargo/registry \
  -v "${CARGO_TARGET_VOLUME:-synth-public-e2-i02-target}:/build/target" \
  -e XCHECK_DIR="/build/$D" "$CARGO_IMG" cargo test --lib xcheck_dump >/dev/null
docker run --rm -v "$PWD:/build" -w /build synth-public-e2-i02-pgdev sh -c "
  cc -O1 -DCELL_STANDALONE -I\$(pg_config --includedir-server) -Iext tests/xcheck.c ext/util.c -o $D/xcheck \
     -L\$(pg_config --pkglibdir) -L\$(pg_config --libdir) -lpgcommon -lpgport -lssl -lcrypto &&
  $D/xcheck < $D/reqs.hex > $D/got.txt"
if diff "$D/expected.txt" "$D/got.txt" >/dev/null; then
  echo "xcheck: $(wc -l < "$D/got.txt" | tr -d ' ') requests decode identically in C (ext/proto.h) and Rust (src/proto.rs)"
else
  diff "$D/expected.txt" "$D/got.txt" | head -20
  echo "xcheck: FAILED"; exit 1
fi
