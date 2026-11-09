#!/usr/bin/env python3
"""Write a reporting-only override for frozen88 history; never modify originals."""
import argparse
import hashlib
import json
import math
import pathlib

def metric(rows, warm, measure, expected_endpoints=None, expected_requests=None):
    successful=excluded=malformed=examined=returned=0
    attempts_by_op={'home':0,'continuation':0};successes_by_op={'home':0,'continuation':0}
    measured_keys=set()
    for row in rows:
        request=row.get('request',{})
        if request.get('op') not in ('home','continuation'):continue
        at=request.get('at')
        if not isinstance(at,(int,float)) or isinstance(at,bool) or not math.isfinite(at):
            raise ValueError('feed offered-arrival timestamp unavailable')
        if not warm<=at<warm+measure:continue
        key=request.get('key')
        if not isinstance(key,str) or not key:raise ValueError('measured feed request key unavailable')
        if key in measured_keys:raise ValueError('duplicate measured feed request key')
        measured_keys.add(key)
        if expected_requests is not None and expected_requests.get(key)!=request:
            raise ValueError('history feed request differs from verified trace')
        op=request['op'];attempts_by_op[op]+=1
        if row.get('status')!=200 or row.get('error') is not None:
            excluded+=1;continue
        successful+=1;successes_by_op[op]+=1
        response=row.get('response',{})
        c=response.get('candidates_examined');items=response.get('items')
        if not isinstance(c,int) or isinstance(c,bool) or not 0<=c<=2**64-1 or not isinstance(items,list):
            malformed+=1;continue
        examined+=c;returned+=len(items)
        if examined>2**64-1 or returned>2**64-1:malformed+=1
    if expected_endpoints is not None:
        for op in attempts_by_op:
            endpoint=expected_endpoints.get(op)
            if not isinstance(endpoint,dict):raise ValueError('benchmark feed endpoint unavailable')
            offered,errors=endpoint.get('offered'),endpoint.get('errors')
            if any(not isinstance(n,int) or isinstance(n,bool) or n<0 for n in (offered,errors)) or errors>offered:
                raise ValueError('benchmark feed counts malformed')
            if attempts_by_op[op]!=offered or successes_by_op[op]!=offered-errors:
                raise ValueError('history feed attempt/success coverage differs from benchmark')
    if expected_requests is not None and measured_keys!=set(expected_requests):
        raise ValueError('measured feed trace coverage incomplete')
    available=successful>0 and malformed==0
    return dict(attempts_by_op=attempts_by_op,successes_by_op=successes_by_op,unique_measured_feed_request_keys=len(measured_keys),benchmark_coverage_verified=expected_endpoints is not None,trace_coverage_verified=expected_requests is not None,available=available,successful_home_feed_pages=successful,excluded_failed_home_feed_attempts=excluded,malformed_successful_pages=malformed,examined=examined if available else None,returned=returned if available else None,candidates_per_returned_item=examined/returned if available and returned else None,scope='Measured offered-arrival cohort; successful HTTP200 home and continuation pages including partials. Logical consumed candidates, not physical SQL rows fetched. Same numerator/denominator pages; malformed metadata invalidates aggregate.')

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--history',type=pathlib.Path,required=True);p.add_argument('--benchmark',type=pathlib.Path,required=True);p.add_argument('--output',type=pathlib.Path,required=True)
    p.add_argument('--trace',type=pathlib.Path,help='Optional matching trace JSON; hash and exact measured feed requests must match')
    args=p.parse_args();benchmark_bytes=args.benchmark.read_bytes();benchmark=json.loads(benchmark_bytes)
    warm,measure=benchmark['warm_seconds'],benchmark['measure_seconds']
    if not isinstance(warm,(int,float)) or not isinstance(measure,(int,float)) or isinstance(warm,bool) or isinstance(measure,bool) or not math.isfinite(warm) or not math.isfinite(measure) or warm<0 or measure<=0:raise ValueError('invalid measurement bounds')
    trace_provenance=None;expected_requests=None
    if args.trace is not None:
        trace_bytes=args.trace.read_bytes();trace_hash=hashlib.sha256(trace_bytes).hexdigest()
        if trace_hash!=benchmark.get('trace_hash'):raise ValueError('trace hash differs from benchmark')
        trace=json.loads(trace_bytes)
        if not isinstance(trace,list):raise ValueError('trace must be request list')
        expected_requests={}
        for request in trace:
            if not isinstance(request,dict):raise ValueError('malformed trace request')
            if request.get('op') not in ('home','continuation'):continue
            at=request.get('at')
            if not isinstance(at,(int,float)) or isinstance(at,bool) or not math.isfinite(at):raise ValueError('invalid trace arrival')
            if warm<=at<warm+measure:
                key=request.get('key')
                if not isinstance(key,str) or not key or key in expected_requests:raise ValueError('missing/duplicate trace feed key')
                expected_requests[key]=request
        trace_provenance={'path':str(args.trace),'sha256':trace_hash,'measured_feed_requests':len(expected_requests)}
    digest=hashlib.sha256();count=0
    def rows():
        nonlocal count
        with args.history.open('rb') as f:
            for line in f:
                digest.update(line);count+=1
                yield json.loads(line)
    if not isinstance(benchmark.get('endpoints'),dict):raise ValueError('benchmark endpoint coverage unavailable')
    corrected=metric(rows(),warm,measure,benchmark['endpoints'],expected_requests)
    report={'trace_provenance':trace_provenance,'coverage_method':'Exact measured home/continuation attempt counts and HTTP200/no-transport-error successes checked against endpoint offered and offered-minus-errors; unique request keys required. Optional trace exact key/request set and hash verification.','reporting_override_only':True,'frozen_image':'88b8631dae8275b7a8ac95ae6821e5668df94d5ed6d6b073b638f1353376a2fb','reason':'Frozen report denominator included timeline items; corrected identical successful home-feed cohort. Gates and originals unchanged.','history':str(args.history),'history_sha256':digest.hexdigest(),'benchmark':str(args.benchmark),'benchmark_sha256':hashlib.sha256(benchmark_bytes).hexdigest(),'history_records':count,'original_candidate_amplification':benchmark.get('candidate_amplification'),'corrected_candidate_amplification':corrected,'warm_seconds':warm,'measure_seconds':measure}
    with args.output.open('x') as f:json.dump(report,f,indent=2);f.write('\n')
if __name__=='__main__':main()
