#!/usr/bin/env python3
"""Probe only an already marked, fenced incomplete synthetic fixture."""
import json
import os
import pathlib
import subprocess
from datetime import datetime, timezone

DOCKER = os.environ.get('DOCKER', 'docker')
IMAGE = os.environ.get('APP_IMAGE', 'synth-public-baseline-app:functional-final')
ENV = dict(os.environ, APP_IMAGE=IMAGE)
OUT = pathlib.Path('exports/incomplete-seed-guards')
OUT.mkdir(parents=True, exist_ok=True)

def sql(service, statement):
    value = subprocess.check_output([DOCKER, 'compose', 'exec', '-T', service,
        'psql', '-U', 'postgres', '-d', 'social', '-XAt', '-v', 'ON_ERROR_STOP=1', '-c', statement], text=True)
    return json.loads(value)

def snapshot():
    control = sql('control', "SELECT jsonb_build_object('epoch',dataset_epoch,'incomplete',configuration->'seed_incomplete','paused',configuration->'workers_paused','fenced',configuration->'admission_fenced','fixture',configuration->'fixture','handles',(SELECT count(*) FROM handles),'maintenance_runs',(SELECT count(*) FROM maintenance_runs)) FROM dataset_config")
    shards = [sql(f'shard{i}', "SELECT jsonb_build_object('epoch',dataset_epoch,'generation',active_generation,'fenced',admission_fenced,'users',(SELECT count(*) FROM users),'posts',(SELECT count(*) FROM posts),'outbox',(SELECT count(*) FROM outbox),'source',(SELECT incarnation FROM source_identity)) FROM feed_state") for i in range(4)]
    return {'control': control, 'shards': shards}

before = snapshot()
assert before['control']['incomplete'] is True
assert before['control']['paused'] is True and before['control']['fenced'] is True
assert all(s['fenced'] is True for s in before['shards'])
commands = [('readiness', ['verify-ready']), ('resume', ['resume']),
            ('maintenance', ['maintenance', 'rebuild']), ('backup', ['backup-prepare']),
            ('laptop-budget', ['reset-seed', '--fixture', 'laptop'])]
records = []
for name, args in commands:
    proc = subprocess.run([DOCKER, 'compose', 'run', '--rm', '--no-deps', 'admin', *args],
                          env=ENV, text=True, capture_output=True, timeout=90)
    (OUT / f'{name}.log').write_text(proc.stdout + proc.stderr)
    expected = 'seed exceeds 10GiB before loading' if name == 'laptop-budget' else 'incomplete fixture'
    assert proc.returncode != 0 and expected in proc.stdout + proc.stderr, (name, proc.returncode, proc.stdout, proc.stderr)
    records.append({'command': args, 'exit_code': proc.returncode, 'expected_rejection': expected})
    assert snapshot() == before, f'{name} changed incomplete fixture state'
proof = {'pass': True, 'at': datetime.now(timezone.utc).isoformat(), 'image_tag': IMAGE,
         'scope': 'Actual container commands reject known incomplete fixture or impossible laptop budget before reopening or changing its authority/epoch/source state',
         'commands': records, 'before_after_equal': True, 'snapshot': before}
(OUT / 'proof.json').write_text(json.dumps(proof, indent=2) + '\n')
print(json.dumps(proof))
