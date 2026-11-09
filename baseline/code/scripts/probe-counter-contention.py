#!/usr/bin/env python3
"""Isolated SQL contention probe; NOT contention evidence for a timed benchmark.
python3 scripts/probe-counter-contention.py --docker docker --output exports/counter-probe
Creates only its own UUID-named database on shard0. Eight clients, ten increments each.
Own database is removed on success, retained on failure. Never targets live task tables.
"""
import argparse
import concurrent.futures
import hashlib
import json
import pathlib
import re
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone

KEY = "0,'00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000002'"
UPSERT = "INSERT INTO local_like_parts VALUES("+KEY+",1,1) ON CONFLICT(source_bucket,post_author_id,post_id) DO UPDATE SET n=local_like_parts.n+1,version=local_like_parts.version+1 RETURNING n,version"

def definition(root):
    schema=(root/'migrations/001_schema.sql').read_text()
    table=re.search(r'CREATE TABLE local_like_parts\(.*?\n\);',schema,re.S)
    mutation=(root/'migrations/002_mutations.sql').read_text()
    expected='ON CONFLICT(source_bucket,post_author_id,post_id) DO UPDATE SET n=local_like_parts.n+CASE WHEN desired THEN 1 ELSE -1 END,version=local_like_parts.version+1 RETURNING * INTO cnt;'
    if not table or expected not in ' '.join(mutation.split()):
        raise ValueError('production definition/UPSERT changed; review probe before use')
    return table.group(0)

def phase_summary(records, phase, timing):
    clients=[r for r in records if r.get('phase')==phase and r.get('committed') is True]
    samples=[r for r in records if r.get('phase')==phase and 'available' in r]
    available=[r for r in samples if r['available']]
    times=[r['sample_elapsed_seconds'] for r in samples if 'sample_elapsed_seconds' in r]
    latencies=sorted(r['client_round_trip_ms'] for r in clients)
    def quantile(fraction):
        if not latencies:return None
        import math
        return latencies[max(0,math.ceil(fraction*len(latencies))-1)]
    def writers(r):
        return [v for v in r.get('sessions',[]) if ('_writer' in v.get('application_name','') or '_blocked_writer' in v.get('application_name','')) and v.get('state')=='active']
    concurrency=[len(writers(r)) for r in available]
    return {'timing':timing,'committed_client_observations':len(clients),
            'latency_ms':{'p50':quantile(.5),'p95':quantile(.95),'max':max(latencies) if latencies else None},
            'available_samples':len(available),'unavailable_samples':len(samples)-len(available),
            'actual_sample_intervals_seconds':[b-a for a,b in zip(times,times[1:])],
            'peak_observed_active_writer_concurrency':max(concurrency) if concurrency else None,
            'lock_wait_sample_count':sum(any(v.get('wait_event_type')=='Lock' for v in writers(r)) for r in available) if available else None,
            'blocked_writer_sample_count':sum(any(v.get('blockers') for v in writers(r)) for r in available) if available else None,
            'scope':'Counts are available observer snapshots containing at least one active writer matching the run prefix; unavailable snapshots are separate. Latencies include Docker exec/connect/SQL/commit.'}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--docker',default='docker');p.add_argument('--project',default='synth-public-baseline');p.add_argument('--output',type=pathlib.Path,required=True)
    args=p.parse_args();args.output.mkdir(parents=True,exist_ok=False)
    root=pathlib.Path(__file__).resolve().parents[1]; ddl=definition(root)
    db='acceptance_counter_'+uuid.uuid4().hex
    cid=subprocess.check_output([args.docker,'compose','-p',args.project,'ps','-q','shard0'],text=True).strip()
    if not cid or '\n' in cid: raise SystemExit('exactly one shard0 container required')
    identity_result=subprocess.run([args.docker,'inspect','--format','{{json .Id}} {{json .Image}} {{json .Config.Image}}',cid],text=True,capture_output=True,timeout=10)
    container_identity={'container_id':cid,'available':identity_result.returncode==0,'image_identity_raw':identity_result.stdout.strip() if identity_result.returncode==0 else None}
    prefix='counter_'+uuid.uuid4().hex[:12]
    records=[];guard=threading.Lock();stop=threading.Event();created=False;success=False;holder=None;failure=None;states={};phases={};probe_started=time.monotonic()
    def sql(query,app='observer',database=None,timeout=12):
        cmd=[args.docker,'exec','-i','-e','PGCONNECT_TIMEOUT=3','-e',f'PGAPPNAME={prefix}_{app}',cid,'psql','-X','-A','-t','-v','ON_ERROR_STOP=1','-U','postgres','-d',database or db]
        text="SET statement_timeout='5s'; SET lock_timeout='4s';\n"+query+';\n'
        r=subprocess.run(cmd,input=text,text=True,capture_output=True,timeout=timeout)
        if r.returncode:raise RuntimeError('SQL command failed (stderr withheld), code '+str(r.returncode))
        return [json.loads(line) for line in r.stdout.splitlines() if line.startswith('{')]
    def sample(phase):
        query="SELECT jsonb_build_object('at',clock_timestamp(),'phase','"+phase+"','sessions',coalesce(jsonb_agg(jsonb_build_object('pid',pid,'application_name',application_name,'state',state,'wait_event_type',wait_event_type,'wait_event',wait_event,'query_started_at',query_start,'blockers',pg_blocking_pids(pid))),'[]'::jsonb)) FROM pg_stat_activity WHERE datname=current_database() AND application_name LIKE '"+prefix+"_%' AND application_name NOT LIKE '%observer'"
        try: row=sql(query)[-1];row['available']=True
        except Exception as e:row={'phase':phase,'available':False,'reason':type(e).__name__}
        row['sample_elapsed_seconds']=time.monotonic()-probe_started
        with guard:records.append(row)
    def observer(phase):
        while not stop.is_set():
            sample(phase);stop.wait(.1)
    def increment(actor,operation,phase):
        started=time.monotonic()
        rows=sql("BEGIN; "+UPSERT+"; COMMIT; SELECT jsonb_build_object('committed',true)",actor)
        row={'phase':phase,'client':actor,'operation':operation,'committed':bool(rows and rows[-1].get('committed')),'client_round_trip_ms':1000*(time.monotonic()-started),'at':datetime.now(timezone.utc).isoformat()}
        with guard:records.append(row)
    try:
        sql('CREATE DATABASE '+db,database='postgres');created=True
        sql(ddl+" INSERT INTO local_like_parts VALUES("+KEY+",0,1)")
        # Existing-row baseline represents accumulated zero state; all increments
        # are the exact production desired=true UPSERT arithmetic/version update.
        start=time.monotonic();phases['eight_clients']={'started_at':datetime.now(timezone.utc).isoformat()};obs=threading.Thread(target=observer,args=('eight_clients',));obs.start()
        def client(i):
            for n in range(10):
                if time.monotonic()-start>120:raise TimeoutError('phase bound exceeded')
                increment('writer'+str(i),n,'eight_clients')
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                futures=[pool.submit(client,i) for i in range(8)]
                for f in futures:f.result()
        finally:
            stop.set();obs.join();stop.clear()
            phases['eight_clients'].update({'ended_at':datetime.now(timezone.utc).isoformat(),'duration_seconds':time.monotonic()-start})
        state=sql('SELECT jsonb_build_object(\'n\',n,\'version\',version) FROM local_like_parts')[-1]
        states['eight_clients']=state
        if state!={'n':80,'version':81}:raise RuntimeError('incorrect concurrent final count/version')
        # Holder is bounded by server statement_timeout; ROLLBACK changes no count.
        cmd=[args.docker,'exec','-i','-e','PGCONNECT_TIMEOUT=3','-e',f'PGAPPNAME={prefix}_holder',cid,'psql','-X','-A','-t','-v','ON_ERROR_STOP=1','-U','postgres','-d',db]
        holder=subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,text=True)
        holder.stdin.write("SET statement_timeout='5s'; BEGIN; SELECT * FROM local_like_parts FOR UPDATE; SELECT pg_sleep(3); ROLLBACK;\n");holder.stdin.close()
        deadline=time.monotonic()+4;ready=False
        while time.monotonic()<deadline:
            rows=sql("SELECT jsonb_build_object('ready',EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='"+prefix+"_holder' AND wait_event='PgSleep'))")
            if rows[-1]['ready']:ready=True;break
            time.sleep(.05)
        if not ready:raise RuntimeError('holder lock readiness unavailable')
        controlled_started=time.monotonic();phases['known_blocking']={'started_at':datetime.now(timezone.utc).isoformat()}
        obs=threading.Thread(target=observer,args=('known_blocking',));obs.start()
        try:increment('blocked_writer',0,'known_blocking')
        finally:
            stop.set();obs.join()
            phases['known_blocking'].update({'ended_at':datetime.now(timezone.utc).isoformat(),'duration_seconds':time.monotonic()-controlled_started})
        holder.wait(timeout=8)
        if holder.returncode:raise RuntimeError('holder failed')
        blocked=any(r.get('phase')=='known_blocking' and any(s.get('wait_event_type')=='Lock' and s.get('blockers') for s in r.get('sessions',[])) for r in records)
        if not blocked:raise RuntimeError('known blocking not observed; sampler proof failed')
        state=sql('SELECT jsonb_build_object(\'n\',n,\'version\',version) FROM local_like_parts')[-1]
        states['known_blocking']=state
        if state!={'n':81,'version':82}:raise RuntimeError('incorrect controlled final count/version')
        success=True
    except Exception as e:failure={'type':type(e).__name__,'reason':str(e) if isinstance(e,RuntimeError) else 'probe failed; diagnostics retained'}
    finally:
        stop.set()
        if holder is not None and holder.poll() is None:
            try:holder.wait(timeout=8)
            except subprocess.TimeoutExpired:holder.kill();holder.wait()
        # Cancel only application-prefixed clients in the database just created.
        if created:
            try:sql("SELECT jsonb_build_object('terminated',pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname=current_database() AND application_name LIKE '"+prefix+"_%' AND pid<>pg_backend_pid()")
            except Exception:pass
        cleanup=False
        if success:
            try:sql('DROP DATABASE '+db,database='postgres');cleanup=True
            except Exception:failure={'reason':'own database cleanup failed'};success=False
        (args.output/'raw.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
        summary={'pass':success,'container_identity':container_identity,'observed_final_states':states,'phases':{phase:phase_summary(records,phase,phases.get(phase)) for phase in ('eight_clients','known_blocking')},'scope':'isolated actual production local_like_parts schema and desired=true UPSERT; NOT live benchmark contention','database':db,'application_prefix':prefix,'clients':8,'operations_per_client':10,'known_blocking_required':True,'final_expected_count':81,'final_expected_version':82,'database_removed':cleanup,'failure':failure,'definition_sha256':hashlib.sha256(ddl.encode()).hexdigest(),'upsert':UPSERT,'limits':['Client latency includes Docker exec, connection, SQL and commit; not isolated SQL service latency.','Lock waits/blockers sampled with actual SQL timestamps; short waits may be missed. Absence of sampled waits does not establish absence of contention.','Intentional zero/version1 baseline; independent unique likes membership is not exercised.','Normal phase bounded at 120 seconds plus in-flight 12-second client deadlines; holder server sleep3/timeout5 seconds.']}
        (args.output/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    if not success:raise SystemExit(1)
if __name__=='__main__':main()
