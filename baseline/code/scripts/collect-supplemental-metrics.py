#!/usr/bin/env python3
"""Read-only supplemental resource evidence; independent of timed benchmark runs.
Run: python3 scripts/collect-supplemental-metrics.py --duration 60 --interval 1 --output exports/supplemental
Docker CLI access is on the host; no socket is mounted in a container. No passwords are read or printed.
"""
import argparse
import datetime as dt
import json
import pathlib
import subprocess
import time

SERVICES = ('control', 'shard0', 'shard1', 'shard2', 'shard3', 'pooler')
PROC = r'''for d in /proc/[0-9]*; do
 [ -r "$d/comm" ] || continue
 name=$(cat "$d/comm" 2>/dev/null)
 case "$name" in postgres|pgbouncer)
 printf 'PID %s\n' "${d##*/}"
 cat "$d/stat" 2>/dev/null
 cat "$d/status" 2>/dev/null
 printf 'END\n';;
 esac
done'''
SQL = """SELECT jsonb_build_object(
 'observed_at',clock_timestamp(),'postmaster_started_at',pg_postmaster_start_time(),
 'checkpointer',(SELECT to_jsonb(s) FROM pg_stat_checkpointer s),
 'bgwriter',(SELECT to_jsonb(s) FROM pg_stat_bgwriter s),
 'database',(SELECT jsonb_build_object('oid',datid,'name',datname,'stats_reset',stats_reset) FROM pg_stat_database WHERE datname=current_database()),
 'vacuum',(SELECT coalesce(jsonb_agg(jsonb_build_object('oid',relid,'schema',schemaname,'table',relname,'vacuum_count',vacuum_count,'autovacuum_count',autovacuum_count,'total_vacuum_time',total_vacuum_time,'total_autovacuum_time',total_autovacuum_time,'last_vacuum',last_vacuum,'last_autovacuum',last_autovacuum)),'[]'::jsonb) FROM pg_stat_user_tables));"""

def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def command(args, timeout):
    try:
        result = subprocess.run(args, input=SQL if args[-1] == 'psql' else None,
                                text=True, capture_output=True, timeout=timeout)
        # Do not emit stderr: it can contain configuration or authentication details.
        if result.returncode:
            return {'available': False, 'reason': 'command_failed', 'exit_code': result.returncode}
        return {'available': True, 'text': result.stdout}
    except subprocess.TimeoutExpired:
        return {'available': False, 'reason': 'command_timeout'}
    except OSError:
        return {'available': False, 'reason': 'command_unavailable'}


def parse_proc(text):
    rows, failures = [], 0
    for block in text.split('PID ')[1:]:
        lines = block.splitlines()
        try:
            pid = int(lines[0]); stat = lines[1]
            fields = stat[stat.rindex(')') + 2:].split()
            status = dict(line.split(':', 1) for line in lines[2:] if ':' in line)
            def kb(key):
                value, unit = status[key].split()
                if unit != 'kB':
                    raise ValueError('unit')
                return int(value) * 1024
            rows.append({'pid': pid, 'ppid': int(fields[1]), 'start_ticks': int(fields[19]),
                         'name': status['Name'].strip(), 'rss_bytes': kb('VmRSS'),
                         'hwm_bytes': kb('VmHWM')})
        except (ValueError, IndexError, KeyError):
            failures += 1
    return {'available': bool(rows) and failures == 0, 'processes': rows,
            'race_or_parse_failures': failures,
            'sampled_sum_rss_bytes': sum(row['rss_bytes'] for row in rows) if rows and not failures else None}


def stats_delta(before, after):
    if not before.get('available') or not after.get('available'):
        return {'available': False, 'reason': 'missing_snapshot'}
    a, b = before['snapshot'], after['snapshot']
    if any(a.get(k) != b.get(k) for k in ('postmaster_started_at', 'database')):
        return {'available': False, 'reason': 'database_or_server_identity_changed'}
    result = {}
    for group in ('checkpointer', 'bgwriter'):
        x, y = a[group], b[group]
        if x.get('stats_reset') != y.get('stats_reset'):
            return {'available': False, 'reason': group + '_reset'}
        result[group] = {k: y[k] - v for k, v in x.items()
                         if isinstance(v, (int, float)) and not isinstance(v, bool)
                         and isinstance(y.get(k), (int, float))}
    x = {str(v['oid']): v for v in a['vacuum']}
    if set(x) != {str(v['oid']) for v in b['vacuum']}:
        return {'available': False, 'reason': 'table_inventory_changed'}
    result['vacuum'] = []
    for row in b['vacuum']:
        old = x[str(row['oid'])]
        delta = {k: row[k]-old[k] for k in ('vacuum_count','autovacuum_count','total_vacuum_time','total_autovacuum_time')}
        if any(v < 0 for v in delta.values()):
            return {'available': False, 'reason': 'vacuum_counter_decreased'}
        result['vacuum'].append({'oid': row['oid'], 'schema': row['schema'], 'table': row['table'], **delta})
    if any(v < 0 for group in ('checkpointer','bgwriter') for v in result[group].values()):
        return {'available': False, 'reason': 'counter_decreased'}
    return {'available': True, 'deltas': result}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--docker', default='docker'); p.add_argument('--project', default='synth-public-baseline')
    p.add_argument('--duration', type=float, default=60); p.add_argument('--interval', type=float, default=1)
    p.add_argument('--output', type=pathlib.Path, required=True)
    args = p.parse_args()
    if not (1 <= args.duration <= 600 and .25 <= args.interval <= 30):
        p.error('duration must be 1..600 seconds; interval .25..30 seconds')
    args.output.mkdir(parents=True, exist_ok=False)
    containers = {}
    identities = {}
    for service in SERVICES:
        r = command([args.docker, 'compose', '-p', args.project, 'ps', '-q', service], 10)
        containers[service] = r.get('text', '').strip()
        if '\n' in containers[service]:
            raise SystemExit('multiple containers for one service unsupported')
        cid = containers[service]
        identity = command([args.docker,'inspect','--format','{{json .Id}} {{json .Image}} {{json .Config.Image}}',cid],10) if cid else {'available':False,'reason':'container_missing'}
        identities[service] = {'container_id':cid,'available':identity['available'],'image_identity_raw':identity.get('text','').strip() or None,'reason':identity.get('reason')}
    def snapshot(service):
        cid = containers[service]
        if not cid: return {'available': False, 'reason': 'container_missing'}
        r = command([args.docker,'exec',cid,'psql','-X','-A','-t','-v','ON_ERROR_STOP=1','-U','postgres','-d','social','-c',SQL], 10)
        if not r['available']: return r
        try: return {'available': True, 'snapshot': json.loads(r['text'])}
        except ValueError: return {'available': False, 'reason': 'invalid_sql_json'}
    before = {s: snapshot(s) for s in SERVICES[:-1]}
    peaks = {s: None for s in SERVICES}; errors = {s: 0 for s in SERVICES}; observations = []
    started = time.monotonic(); began = utc()
    with (args.output/'raw.jsonl').open('w') as raw:
        index = 0
        while time.monotonic()-started <= args.duration:
            target = started + index*args.interval
            if target > started+args.duration: break
            time.sleep(max(0,target-time.monotonic()))
            row = {'at':utc(),'elapsed_seconds':time.monotonic()-started,'services':{}}
            for s in SERVICES:
                r = command([args.docker,'exec',containers[s],'sh','-c',PROC], min(5,args.interval+1)) if containers[s] else {'available':False,'reason':'container_missing'}
                v = parse_proc(r['text']) if r['available'] else r
                v['observed_at'] = utc(); row['services'][s] = v
                if v['available']:
                    peaks[s] = max(peaks[s] or 0,v['sampled_sum_rss_bytes'])
                else: errors[s] += 1
            observations.append(row['elapsed_seconds']);raw.write(json.dumps(row)+'\n');raw.flush();index += 1
    after = {s: snapshot(s) for s in SERVICES[:-1]}
    summary = {'profile':'supplemental read-only observation; not retrospective nine-run benchmark evidence',
               'container_identities':identities,'started_at':began,'ended_at':utc(),'requested_duration_seconds':args.duration,'interval_seconds':args.interval,
               'actual_observation_elapsed_seconds':observations,'sampled_peak_sum_rss_bytes':peaks,'unavailable_samples':errors,
               'before':before,'after':after,'statistics':{s:stats_delta(before[s],after[s]) for s in before},
               'limits':['RSS sums double-count shared resident pages; not private/PSS memory.',
                         'Processes may exit or appear between /proc reads. Malformed/exited reads are unavailable, not zero.',
                         'VmHWM is per-process lifetime high-water, not concurrent aggregate peak; summary uses peak sampled RSS sum.',
                         'Process names select all postgres/pgbouncer processes in each isolated container; raw PID/PPID/start ticks identify membership and PID reuse.',
                         'Sequential Docker exec overhead affects actual cadence; raw times disclose gaps. Peaks between samples can be missed.',
                         'Vacuum/checkpoint counters cover snapshot interval, including ordinary background work; no counter contention attribution.']}
    (args.output/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')

if __name__ == '__main__': main()
