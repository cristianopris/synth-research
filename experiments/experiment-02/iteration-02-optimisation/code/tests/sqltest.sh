#!/bin/sh
# The SQL write functions (sql/functions.sql) against sql/schema.sql in a throwaway PostgreSQL 18 of the pgdev image:
# runs sql/functions_test.sql and prints every error and failed ASSERT, then the post_counts and like_marks rows.
#   sh tests/sqltest.sh           (build the image once: docker build -f Dockerfile.pgdev -t synth-public-e2-opt-pgdev .)
set -u
if [ "${1:-}" != "--inside" ]; then
  cd "$(dirname "$0")/.."
  exec docker run --rm -v "$PWD:/build" synth-public-e2-opt-pgdev sh /build/tests/sqltest.sh --inside
fi
BIN=/usr/lib/postgresql/18/bin
gosu postgres $BIN/initdb -D /tmp/sqlt -A trust >/dev/null || exit 2
cat >> /tmp/sqlt/postgresql.conf <<EOC
port = 5461
listen_addresses = ''
unix_socket_directories = '/tmp'
fsync = off
EOC
gosu postgres $BIN/pg_ctl -D /tmp/sqlt -w -l /tmp/sqlt.log start >/dev/null || { cat /tmp/sqlt.log; exit 2; }
P="gosu postgres psql -X -q -h /tmp -p 5461 -U postgres"
$P -v ON_ERROR_STOP=1 -f /build/sql/schema.sql || exit 2
$P -v ON_ERROR_STOP=1 -f /build/sql/functions.sql || exit 2
$P -f /build/sql/functions_test.sql > /tmp/sqlt.out 2>&1
echo "--- errors and failed assertions in the test output (expected: only the deliberate coded failures)"
grep -n 'ERROR\|ASSERT\|assert' /tmp/sqlt.out | head -60
echo "--- post_counts"
$P -c "select post_id, post_author_id, like_count, count_version from post_counts order by post_id"
echo "--- like_marks"
$P -c "select liker_id, post_id, active, edge_version from like_marks order by post_id, liker_id"
gosu postgres $BIN/pg_ctl -D /tmp/sqlt -m fast -w stop >/dev/null
