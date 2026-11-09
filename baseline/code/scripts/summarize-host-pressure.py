#!/usr/bin/env python3
"""Correlate recorded macOS host swap counters with exported benchmark windows."""
import argparse
import datetime as dt
import json
from pathlib import Path
import re


def timestamp(value):
    # Python 3.9 accepts microseconds; Rust emits nanoseconds.
    return dt.datetime.fromisoformat(
        re.sub(r'(\.\d{6})\d+', r'\1', value).replace('Z', '+00:00')
    )


def counter(row, name):
    result = row.get('vm_stat', {})
    if result.get('exit_code') != 0:
        return None
    match = re.search(r'^' + name + r':\s+(\d+)\.', result.get('stdout', ''), re.M)
    return int(match[1]) if match else None


def summarize(rows, benchmark):
    begin = timestamp(benchmark['measurement_started_at'])
    end = timestamp(benchmark['measurement_ended_at'])
    before = [r for r in rows if timestamp(r['at']) <= begin]
    after = [r for r in rows if timestamp(r['at']) >= end]
    if not before or not after or end <= begin:
        return {'available': False, 'reason': 'measurement window lacks bracketing samples'}
    left, right = before[-1], after[0]
    selected = [r for r in rows if timestamp(left['at']) <= timestamp(r['at']) <= timestamp(right['at'])]
    gaps = [(timestamp(b['at']) - timestamp(a['at'])).total_seconds()
            for a, b in zip(selected, selected[1:])]
    valid_commands = all(r.get(k, {}).get('exit_code') == 0 for r in selected
                         for k in ('swap_usage', 'vm_stat', 'memory_pressure'))
    deltas = {}
    for name in ('Swapins', 'Swapouts'):
        values = [counter(r, name) for r in selected]
        valid = all(v is not None for v in values)
        valid = valid and all(b >= a for a, b in zip(values, values[1:]))
        deltas[name] = values[-1] - values[0] if valid else None
    complete = (valid_commands and bool(gaps) and max(gaps) <= 10
                and all(v is not None for v in deltas.values()))
    return {
        'available': complete,
        'measurement_started_at': benchmark['measurement_started_at'],
        'measurement_ended_at': benchmark['measurement_ended_at'],
        'first_host_sample': left['at'], 'last_host_sample': right['at'],
        'sample_count': len(selected), 'all_commands_succeeded': valid_commands,
        'maximum_sample_gap_seconds': max(gaps) if gaps else None,
        'declared_maximum_gap_seconds': 10,
        'host_swap_page_deltas': deltas,
        'host_swapping_observed': any(v > 0 for v in deltas.values()) if complete else None,
        'scope': 'Host-wide cumulative counters conservatively bracket the timed window; activity cannot be attributed to this workload alone.',
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pressure', type=Path, required=True)
    parser.add_argument('--results', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    rows = [json.loads(line) for line in args.pressure.read_text().splitlines() if line]
    rows.sort(key=lambda row: timestamp(row['at']))
    runs = []
    for path in sorted(args.results.rglob('benchmark-*.json')):
        benchmark = json.loads(path.read_text())
        if 'measurement_started_at' not in benchmark:
            continue
        runs.append({'benchmark': str(path), **summarize(rows, benchmark)})
    if not runs:
        raise SystemExit('No benchmark measurement windows found')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({'raw_pressure': str(args.pressure), 'runs': runs}, indent=2) + '\n')
    print(f'Correlated {len(runs)} measurement windows; {sum(r["available"] for r in runs)} have complete host evidence.')


if __name__ == '__main__':
    main()
