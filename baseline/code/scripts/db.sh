#!/bin/sh
set -eu

project_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$project_root"
if [ -f .env ]; then
    set -a
    . ./.env
    set +a
fi
PGPORT=${PGPORT:-55432}
case "$PGPORT" in
    ''|*[!0-9]*) echo "PGPORT must be a numeric port." >&2; exit 1 ;;
esac

if command -v pg_ctl >/dev/null 2>&1; then
    pg_bin=$(dirname -- "$(command -v pg_ctl)")
elif command -v brew >/dev/null 2>&1; then
    pg_bin="$(brew --prefix postgresql@18)/bin"
else
    echo "Postgres is required. On macOS: brew install postgresql@18" >&2
    exit 1
fi
if [ ! -x "$pg_bin/pg_ctl" ]; then
    echo "Postgres is required. On macOS: brew install postgresql@18" >&2
    exit 1
fi

data_dir="$project_root/.local/postgres"
case "${1:-up}" in
    up)
        mkdir -p "$project_root/.local"
        if [ ! -f "$data_dir/PG_VERSION" ]; then
            password_file=$(mktemp "$project_root/.local/init-password.XXXXXX")
            trap 'rm -f "$password_file"' EXIT HUP INT TERM
            printf '%s\n' synth > "$password_file"
            "$pg_bin/initdb" -D "$data_dir" --username=synth --auth=scram-sha-256 \
                --pwfile="$password_file" --encoding=UTF8 --locale=C
            rm -f "$password_file"
            trap - EXIT HUP INT TERM
        fi
        if ! "$pg_bin/pg_ctl" -D "$data_dir" status >/dev/null 2>&1; then
            "$pg_bin/pg_ctl" -D "$data_dir" -l "$project_root/.local/postgres.log" \
                -o "-h 127.0.0.1 -p $PGPORT" -w -t 30 start
        fi
        database_exists=$(PGPASSWORD=synth "$pg_bin/psql" -h 127.0.0.1 -p "$PGPORT" -U synth \
            -d postgres -Atqc "SELECT 1 FROM pg_database WHERE datname = 'synth_social'")
        if [ "$database_exists" != 1 ]; then
            PGPASSWORD=synth "$pg_bin/createdb" -h 127.0.0.1 -p "$PGPORT" -U synth synth_social
        fi
        echo "Postgres ready on 127.0.0.1:$PGPORT (database: synth_social)"
        ;;
    down)
        if [ -f "$data_dir/PG_VERSION" ] && "$pg_bin/pg_ctl" -D "$data_dir" status >/dev/null 2>&1; then
            "$pg_bin/pg_ctl" -D "$data_dir" -m fast -w -t 30 stop
        else
            echo "Project Postgres is already stopped."
        fi
        ;;
    status)
        "$pg_bin/pg_ctl" -D "$data_dir" status
        ;;
    *)
        echo "Usage: $0 [up|down|status]" >&2
        exit 1
        ;;
esac
