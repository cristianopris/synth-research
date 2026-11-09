#!/bin/sh
set -eu
if [ -f /secrets/db-password ]; then
 PGPASSWORD=$(cat /secrets/db-password); export PGPASSWORD
 export DB_PASSWORD_FILE=${DB_PASSWORD_FILE:-/secrets/db-password}
 if [ "${DB_ROLE:-postgres}" = social_api ]; then
  API_PASSWORD=$(cat "$DB_PASSWORD_FILE")
  for name in CONTROL SHARD0 SHARD1 SHARD2 SHARD3; do
   eval "URL=\${${name}_DATABASE_URL:-}"
   export "${name}_DATABASE_URL=$URL password=$API_PASSWORD"
  done
 fi
 if [ -n "${SHARD_ID:-}" ]; then
  REPLICATION_PASSWORD=$(cat /secrets/replication-db-password)
  export REPLICATION_DATABASE_URL="host=shard$SHARD_ID user=social_replication password=$REPLICATION_PASSWORD dbname=social"
 fi
fi
exec "/app/bin/$@"
