#!/bin/bash
# supervisor.sh — PID 1 of a cell container (IMPLEMENTATION-SPEC-2.md section 8). Runs as the `postgres` user.
#
# Environment (section 7): CELL_NAME CELL_GROUP CELL_MEMBER CELL_MEMBERS CELL_ALL CELL_K CLUSTER_SECRET PGDATA.
# Optional (experiments): SUP_SHARED_BUFFERS, SUP_IO_METHOD, SUP_CHECKPOINT_TIMEOUT, SUP_FPW, SUP_WAL_COMPRESSION
# (PostgreSQL settings, defaults in write_conf), CELL_P_BUDGET_MB, SUP_PRELOAD (shared_preload_libraries, default "cell"; empty for tests without the
# extension), SUP_SQL_DIR (default /app/sql), SUP_BOOT_GRACE_S (default 6: how long cell "a" waits for a live
# group member before it creates a new cluster), SUP_REWIND_RETRY_S (default 30).
#
# Loop: bootstrap if PGDATA is empty (initdb on the first start of member "a", otherwise pg_basebackup from the
# group's current primary), start postgres, wait for it to exit or for $PGDATA/REJOIN (written by the agent), on a
# rejoin stop, pg_rewind (or wipe and pg_basebackup) from the current primary and start as a standby, on damage
# wipe and bootstrap again, on any other exit restart after one second.
#
# While postgres runs the loop also watches the data directory (pgdata_ok, every 0.1 s): when it is gone (its volume
# emptied) every postgres process is killed at once, what is left is wiped and the cell bootstraps again from the
# group's primary (the agent has already told the group, so the election does not wait for us).
#
# A cell that starts as a former primary (no standby.signal) while a peer already answers as primary at a higher
# epoch than the one this cell last knew ($STATE_DIR/cell-epoch, written by its agent) is rewound BEFORE postgres
# starts (crash recovery in single-user mode, pg_rewind, standby.signal): one start per rejoin, not two.
#
# Files managed here and by the agent: postgresql.conf and pg_hba.conf are rewritten at EVERY start (pg_rewind and
# pg_basebackup copy the source's copies, which belong to another cell); cell.auto.conf (included from
# postgresql.conf) holds the two settings the agent changes at run time:
#     synchronous_standby_names = 'FIRST 2 (cell1b, cell1c)'      -- 'FIRST 1 (cell_none)' = acknowledge nothing
#     primary_conninfo = 'host=cell1a port=5432 user=postgres application_name=cell1b connect_timeout=2'
# postgresql.auto.conf is never used (removed at every start).
set -u

export PATH="/usr/lib/postgresql/18/bin:$PATH"
PGDATA="${PGDATA:-/var/lib/postgresql/18/docker}"
export PGDATA
CELL_NAME="${CELL_NAME:?CELL_NAME is required}"
CELL_GROUP="${CELL_GROUP:-1}"
CELL_MEMBER="${CELL_MEMBER:?CELL_MEMBER is required}"
CELL_MEMBERS="${CELL_MEMBERS:?CELL_MEMBERS is required}"
CELL_ALL="${CELL_ALL:-}"
CELL_K="${CELL_K:-1}"
CLUSTER_SECRET="${CLUSTER_SECRET:-00}"
SUP_PRELOAD="${SUP_PRELOAD-cell}"
SUP_SQL_DIR="${SUP_SQL_DIR:-/app/sql}"
SUP_BOOT_GRACE_S="${SUP_BOOT_GRACE_S:-6}"
SUP_REWIND_RETRY_S="${SUP_REWIND_RETRY_S:-30}"
PGPORT_CELL=5432
STATE_DIR="$(dirname "$PGDATA")"       # holds cell-vote, cell-promoted and cell-epoch (written by the agent)
PGLOG=/tmp/cell-postgres.log
PG_PID=""
TAIL_PID=""
STOP=0
LAST_REWIND=0

log() { printf '%s supervisor[%s] %s\n' "$(date -u +%H:%M:%S.%3N)" "$CELL_NAME" "$*"; }

IFS=',' read -r -a MEMBERS <<< "$CELL_MEMBERS"
PEERS=()
for m in "${MEMBERS[@]}"; do
    [ "$m" != "$CELL_NAME" ] && PEERS+=("$m")
done

# ------------------------------------------------------------------------------------------------ helpers

on_term() {
    STOP=1
    log "termination requested"
    if [ -n "$PG_PID" ] && kill -0 "$PG_PID" 2>/dev/null; then
        kill -INT "$PG_PID" 2>/dev/null   # fast shutdown
    fi
}
trap on_term TERM INT

# q HOST SQL : one scalar query on HOST (fast timeout), prints the result; non-zero on failure
q() {
    local host=$1; shift
    PGCONNECT_TIMEOUT=2 psql -X -A -t -q -h "$host" -p "$PGPORT_CELL" -U postgres -d postgres -v ON_ERROR_STOP=1 -c "$*" 2>/dev/null
}

peer_answers() { pg_isready -q -h "$1" -p "$PGPORT_CELL" -t 1; local rc=$?; [ $rc -eq 0 ] || [ $rc -eq 1 ]; }

# the member that answers as a primary with the highest group_state epoch (prints its name)
find_primary() {
    local best="" bestep=-1 m r ep
    for m in "${PEERS[@]}"; do
        r=$(q "$m" "SELECT NOT pg_is_in_recovery()") || continue
        [ "$r" = "t" ] || continue
        ep=$(q "$m" "SELECT epoch FROM group_state WHERE id = 1") || ep=0
        [ -n "$ep" ] || ep=0
        if [ "$ep" -gt "$bestep" ]; then best=$m; bestep=$ep; fi
    done
    [ -n "$best" ] && { echo "$best"; return 0; }
    return 1
}

wipe() {
    log "wiping $PGDATA"
    mkdir -p "$PGDATA"
    find "$PGDATA" -mindepth 1 -maxdepth 1 -exec rm -rf {} + 2>/dev/null
    chmod 700 "$PGDATA"
}

pgdata_ok() { [ -f "$PGDATA/PG_VERSION" ] && [ -f "$PGDATA/global/pg_control" ]; }

# SIGKILL every postgres process of this container (the postmaster and its children), then wait until they are gone
kill_postgres() {
    local d pid n=0 found
    [ -n "$PG_PID" ] && kill -KILL "$PG_PID" 2>/dev/null
    for d in /proc/[0-9]*; do
        pid=${d#/proc/}
        [ "$pid" = "$$" ] && continue
        [ "$(cat "$d/comm" 2>/dev/null)" = postgres ] && kill -KILL "$pid" 2>/dev/null
    done
    [ -n "$PG_PID" ] && wait "$PG_PID" 2>/dev/null
    PG_PID=""
    while [ $n -lt 50 ]; do
        found=0
        for d in /proc/[0-9]*; do
            [ "$(cat "$d/comm" 2>/dev/null)" = postgres ] && { found=1; break; }
        done
        [ $found -eq 0 ] && break
        sleep 0.1
        n=$((n + 1))
    done
}

# ------------------------------------------------------------------------------------------------ configuration

conninfo_for() { echo "host=$1 port=$PGPORT_CELL user=postgres application_name=$CELL_NAME connect_timeout=2"; }

# write_cell_auto SYNC_NAMES CONNINFO_OR_EMPTY (atomic)
write_cell_auto() {
    local f="$PGDATA/cell.auto.conf"
    {
        echo "# managed by the cell agent and supervisor"
        echo "synchronous_standby_names = '$1'"
        echo "primary_conninfo = '$2'"
    } > "$f.tmp" && mv "$f.tmp" "$f"
}

write_conf() {
    local f="$PGDATA/postgresql.conf"
    {
        echo "# written by supervisor.sh at every start"
        echo "listen_addresses = '*'"
        echo "port = $PGPORT_CELL"
        [ -n "$SUP_PRELOAD" ] && echo "shared_preload_libraries = '$SUP_PRELOAD'"
        echo "wal_level = replica"
        echo "hot_standby = on"
        echo "hot_standby_feedback = on"
        echo "wal_log_hints = on"           # pg_rewind needs it
        echo "max_wal_senders = 10"
        # pg_rewind copies the source's pg_wal in full: keep little WAL (a standby that falls farther behind than this is
        # rebuilt from a base backup; the faults of the benchmarks last seconds, a WAL rate of ~1 MB/s at 8x).
        echo "wal_keep_size = ${SUP_WAL_KEEP:-128MB}"
        echo "synchronous_commit = remote_apply"
        echo "fsync = on"
        # Memory: the serving worker holds the data; the buffer cache is small (the write path touches few pages).
        echo "shared_buffers = ${SUP_SHARED_BUFFERS:-32MB}"
        echo "work_mem = 4MB"
        echo "maintenance_work_mem = 64MB"
        echo "max_connections = 20"
        echo "max_worker_processes = 24"
        echo "io_method = ${SUP_IO_METHOD:-sync}"               # sync: no io worker processes
        echo "jit = off"
        # A rejoin (crash recovery + pg_rewind) must scan little WAL: a checkpoint every minute. full_page_writes stays ON:
        # pg_rewind refuses a source that has it off ("full_page_writes must be enabled in the source server"), so the
        # volume of full-page images is cut by compression instead.
        echo "checkpoint_timeout = ${SUP_CHECKPOINT_TIMEOUT:-1min}"
        echo "checkpoint_completion_target = 0.9"
        echo "max_wal_size = ${SUP_MAX_WAL:-512MB}"
        echo "min_wal_size = ${SUP_MIN_WAL:-32MB}"
        echo "full_page_writes = ${SUP_FPW:-on}"
        echo "wal_compression = ${SUP_WAL_COMPRESSION:-lz4}"
        echo "autovacuum_naptime = 10s"
        echo "autovacuum_vacuum_cost_delay = 0"
        echo "log_min_messages = warning"
        echo "wal_retrieve_retry_interval = 100ms"
        echo "wal_receiver_status_interval = 1s"
        echo "wal_sender_timeout = 5s"
        echo "wal_receiver_timeout = 5s"
        echo "include_if_exists = 'cell.auto.conf'"
        if [ -n "$SUP_PRELOAD" ]; then
            echo "cell.name = '$CELL_NAME'"
            echo "cell.group = $CELL_GROUP"
            echo "cell.member = '$CELL_MEMBER'"
            echo "cell.members = '$CELL_MEMBERS'"
            echo "cell.all = '$CELL_ALL'"
            echo "cell.k = $CELL_K"
            echo "cell.secret = '$CLUSTER_SECRET'"
            if [ -n "${CELL_P_BUDGET_MB:-}" ]; then echo "cell.p_budget_mb = $CELL_P_BUDGET_MB"; fi
        fi
    } > "$f.tmp" && mv "$f.tmp" "$f"
    {
        echo "local all all trust"
        echo "host all all all trust"
        echo "host replication all all trust"
    } > "$PGDATA/pg_hba.conf"
    rm -f "$PGDATA/postgresql.auto.conf" "$PGDATA/REJOIN"
    chmod 600 "$f" "$PGDATA/pg_hba.conf"
}

# ------------------------------------------------------------------------------------------------ bootstrap

# a postgres without the extension on a private socket, to load the schema before the real server (and its workers) starts
run_temp_server() {
    pg_ctl -D "$PGDATA" -w -t 120 -l /tmp/cell-temp-postgres.log \
        -o "-c shared_preload_libraries= -c listen_addresses= -c port=5499 -c unix_socket_directories=/tmp -c synchronous_standby_names= -c synchronous_commit=local" start >/dev/null
}

first_primary() {
    log "creating a new cluster (initdb), this is the initial primary"
    initdb -D "$PGDATA" -U postgres --auth=trust >/dev/null || { log "initdb failed"; return 1; }
    write_conf
    write_cell_auto "FIRST 1 (cell_none)" ""
    run_temp_server || { log "temporary server did not start"; cat /tmp/cell-temp-postgres.log; return 1; }
    local ok=0
    if psql -X -q -h /tmp -p 5499 -U postgres -d postgres -v ON_ERROR_STOP=1 -f "$SUP_SQL_DIR/schema.sql" >/dev/null \
        && psql -X -q -h /tmp -p 5499 -U postgres -d postgres -v ON_ERROR_STOP=1 -f "$SUP_SQL_DIR/functions.sql" >/dev/null \
        && psql -X -q -h /tmp -p 5499 -U postgres -d postgres -v ON_ERROR_STOP=1 \
               -c "INSERT INTO group_state(id, epoch, primary_name) VALUES (1, 1, '$CELL_NAME') ON CONFLICT (id) DO NOTHING"; then
        ok=1
        log "schema, functions and group_state(1, 1, $CELL_NAME) applied"
    else
        log "applying the schema failed"
    fi
    pg_ctl -D "$PGDATA" -m fast -w -t 120 stop >/dev/null
    [ $ok -eq 1 ]
}

# basebackup_from SRC : fill an empty PGDATA from SRC and prepare it as a standby of SRC
basebackup_from() {
    local src=$1
    log "pg_basebackup from $src"
    if ! pg_basebackup -h "$src" -p "$PGPORT_CELL" -U postgres -D "$PGDATA" -X stream --checkpoint=fast -w >/dev/null 2>/tmp/cell-basebackup.err; then
        log "pg_basebackup failed: $(tail -n 2 /tmp/cell-basebackup.err | tr '\n' ' ')"
        return 1
    fi
    touch "$PGDATA/standby.signal"
    rm -f "$PGDATA/recovery.signal"
    write_conf
    write_cell_auto "FIRST 1 (cell_none)" "$(conninfo_for "$src")"
    chmod 700 "$PGDATA"
    log "base backup done; standby of $src"
}

# bootstrap : PGDATA is empty or unusable
bootstrap() {
    wipe
    if [ "$CELL_MEMBER" = "a" ]; then
        local i=0 any=0 m
        while [ $i -lt "$SUP_BOOT_GRACE_S" ] && [ $STOP -eq 0 ]; do
            any=0
            for m in "${PEERS[@]}"; do peer_answers "$m" && any=1; done
            [ $any -eq 1 ] && break
            i=$((i + 1))
            sleep 1
        done
        if [ $any -eq 0 ]; then
            first_primary && return 0
            wipe
            return 1
        fi
    fi
    local src
    while [ $STOP -eq 0 ]; do
        src=$(find_primary) && break
        log "waiting for the group's primary"
        sleep 1
    done
    [ $STOP -eq 0 ] || return 1
    basebackup_from "$src" || { wipe; return 1; }
}

# ------------------------------------------------------------------------------------------------ rejoin

# do_rewind SRC : postgres is stopped; bring PGDATA (a former primary, or a diverged standby) to the timeline of the
# primary SRC and leave it as a standby of SRC: pg_rewind (which runs crash recovery in single-user mode itself when the
# target was not shut down cleanly), or, if that fails or the previous rejoin was less than 90 s ago, wipe and base backup.
do_rewind() {
    local src=$1 force_base=${2:-0}
    if [ "$force_base" -eq 0 ]; then
        local out rc t0 st
        # Crash recovery first, here, so that its time shows in the log (pg_rewind would run it itself). No fsync: a cell's
        # crash never loses the kernel's page cache and the cell's data are protected by its group (D7).
        st=$(pg_controldata "$PGDATA" 2>/dev/null | sed -n 's/^Database cluster state: *//p')
        case "$st" in
            "shut down"|"shut down in recovery") ;;
            *)
                t0=$(date +%s%N)
                postgres --single -F -D "$PGDATA" postgres </dev/null >/dev/null 2>&1
                log "crash recovery in single-user mode took $(( ($(date +%s%N) - t0) / 1000000 )) ms (state was: $st)"
                ;;
        esac
        t0=$(date +%s%N)
        out=$(pg_rewind --no-sync --progress --debug --target-pgdata="$PGDATA" --source-server="host=$src port=$PGPORT_CELL user=postgres dbname=postgres" 2>&1); rc=$?
        out=$(printf '%s' "$out" | tr '\r' '\n')
        printf '%s\n' "$out" > "$STATE_DIR/last-rewind.log" 2>/dev/null
        if [ $rc -eq 0 ]; then
            log "pg_rewind took $(( ($(date +%s%N) - t0) / 1000000 )) ms: $(echo "$out" | grep -a 'diverged\|need to copy' | tr '\n' ';')"
            touch "$PGDATA/standby.signal"
            rm -f "$PGDATA/recovery.signal"
            write_conf
            write_cell_auto "FIRST 1 (cell_none)" "$(conninfo_for "$src")"
            return 0
        fi
        log "pg_rewind failed (rc=$rc): $(echo "$out" | tail -n 2 | tr '\n' ' ')"
    fi
    wipe
    basebackup_from "$src" || { wipe; return 1; }
}

# rejoin SOURCE_HINT : stop postgres, bring PGDATA to the current primary's timeline, leave it as a standby of it
rejoin() {
    local hint=$1 src="" waited=0 force_base=0 now
    log "rejoin requested (agent hint: ${hint:-none})"
    if [ -n "$PG_PID" ] && kill -0 "$PG_PID" 2>/dev/null; then
        pg_ctl -D "$PGDATA" -m fast -w -t 60 stop >/dev/null 2>&1 || kill -KILL "$PG_PID" 2>/dev/null
        wait "$PG_PID" 2>/dev/null
        PG_PID=""
    fi
    now=$(date +%s)
    # a second rejoin within 90 s means rewinding did not help (for instance the WAL it needs is gone): start over
    if [ $((now - LAST_REWIND)) -lt 90 ]; then force_base=1; fi
    LAST_REWIND=$now
    while [ $STOP -eq 0 ]; do
        src=$(find_primary) && break
        if [ $waited -ge "$SUP_REWIND_RETRY_S" ]; then
            log "no primary found for ${waited}s: starting again as I was"
            rm -f "$PGDATA/REJOIN"
            return 0
        fi
        waited=$((waited + 1))
        sleep 1
    done
    [ $STOP -eq 0 ] || return 0
    log "current primary: $src"
    do_rewind "$src" "$force_base"
}

# pre_start_rewind : a cell that starts as a former primary (no standby.signal) while a peer already answers as primary
# at a higher epoch than the one this cell last knew was superseded: rewind it before its first start.
pre_start_rewind() {
    [ -f "$PGDATA/standby.signal" ] && return 0
    local known=0 src ep
    [ -f "$STATE_DIR/cell-epoch" ] && known=$(tr -dc '0-9' < "$STATE_DIR/cell-epoch"); : "${known:=0}"
    src=$(find_primary) || return 0
    ep=$(q "$src" "SELECT epoch FROM group_state WHERE id = 1" | tr -dc '0-9'); : "${ep:=0}"
    if [ "$ep" -gt "$known" ]; then
        log "former primary: $src is primary at epoch $ep, mine was $known: crash recovery and pg_rewind before the first start"
        LAST_REWIND=$(date +%s)
        do_rewind "$src" 0 || log "the rewind before the start failed; starting as I am"
    fi
}

# ------------------------------------------------------------------------------------------------ run

damaged() {
    pgdata_ok || return 0
    tail -n 60 "$PGLOG" 2>/dev/null | grep -qE "PANIC|could not locate a valid checkpoint|invalid checkpoint|could not open file \"pg_wal|database files are incompatible|could not read block|data directory .* has invalid permissions|invalid page in block" && return 0
    return 1
}

start_postgres() {
    write_conf
    [ -f "$PGDATA/cell.auto.conf" ] || write_cell_auto "FIRST 1 (cell_none)" ""
    : > "$PGLOG"
    tail -n +1 -F "$PGLOG" 2>/dev/null &
    TAIL_PID=$!
    log "starting postgres ($( [ -f "$PGDATA/standby.signal" ] && echo standby || echo primary ))"
    postgres -D "$PGDATA" >> "$PGLOG" 2>&1 &
    PG_PID=$!
}

stop_tail() {
    if [ -n "$TAIL_PID" ]; then kill "$TAIL_PID" 2>/dev/null; wait "$TAIL_PID" 2>/dev/null; TAIL_PID=""; fi
}

main() {
    log "supervisor started: group $CELL_GROUP member $CELL_MEMBER, members $CELL_MEMBERS, PGDATA $PGDATA"
    mkdir -p "$PGDATA"
    chmod 700 "$PGDATA" 2>/dev/null
    local fast_fail=0 started rc rj

    while [ $STOP -eq 0 ]; do
        if ! pgdata_ok; then
            [ -e "$PGDATA/PG_VERSION" ] && log "data directory incomplete"
            bootstrap || { sleep 1; continue; }
        fi
        [ $STOP -eq 0 ] || break
        pre_start_rewind
        started=$(date +%s)
        start_postgres
        # wait for exit or a rejoin request; watch the data directory
        while kill -0 "$PG_PID" 2>/dev/null && [ $STOP -eq 0 ]; do
            if [ -s "$PGDATA/REJOIN" ]; then
                rj=$(head -n 1 "$PGDATA/REJOIN" | tr -d '[:space:]')
                rejoin "$rj"
                fast_fail=0
                stop_tail
                continue 2
            fi
            if ! pgdata_ok; then
                log "the data directory is gone: killing postgres, wiping what is left, bootstrapping again"
                kill_postgres
                stop_tail
                wipe
                fast_fail=0
                continue 2
            fi
            sleep 0.25      # (each poll forks a sleep: 0.1 s cost 0.007 cores on an idle cell; the agent reacts to a wipe at once)
        done
        wait "$PG_PID" 2>/dev/null; rc=$?
        PG_PID=""
        sleep 0.3   # let the log tail flush
        stop_tail
        [ $STOP -eq 1 ] && break
        log "postgres exited with status $rc"
        if [ -s "$PGDATA/REJOIN" ]; then
            rj=$(head -n 1 "$PGDATA/REJOIN" | tr -d '[:space:]')
            rejoin "$rj"
            continue
        fi
        if [ $(( $(date +%s) - started )) -lt 10 ]; then fast_fail=$((fast_fail + 1)); else fast_fail=0; fi
        if damaged || [ $fast_fail -ge 5 ]; then
            log "data directory damaged or postgres cannot start (fast failures: $fast_fail): starting over"
            wipe
            fast_fail=0
            continue
        fi
        sleep 1
    done
    log "supervisor exiting"
    stop_tail
    if [ -n "$PG_PID" ]; then
        local n=0
        while kill -0 "$PG_PID" 2>/dev/null && [ $n -lt 50 ]; do sleep 0.2; n=$((n + 1)); done
    fi
    exit 0
}

main
