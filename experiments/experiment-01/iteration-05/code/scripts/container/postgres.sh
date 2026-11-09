#!/bin/sh
set -eu
mkdir -p /archive
chown postgres:postgres /archive
exec docker-entrypoint.sh postgres -c wal_level=logical -c max_replication_slots=2 -c max_wal_senders=4 -c archive_mode=on -c 'archive_command=test ! -f /archive/%f && cp %p /archive/%f' -c shared_buffers=128MB -c max_connections=80 -c track_io_timing=on
