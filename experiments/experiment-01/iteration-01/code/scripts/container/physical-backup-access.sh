#!/bin/sh
# Physical replication uses a separate HBA database selector from ordinary SQL.
# The administrative backup utility connects only over the private Compose LAN.
set -eu
printf '\nhost replication postgres samenet scram-sha-256\n' >> "$PGDATA/pg_hba.conf"
