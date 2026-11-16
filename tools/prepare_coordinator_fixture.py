#!/usr/bin/env python3
"""Create-only 100-node coordinator proposal; no native execution or approval."""
import argparse
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


def canonical(value):return json.dumps(value,sort_keys=True,separators=(',',':')).encode()


def definition():
    units=[]
    for ordinal in range(100):
        key=f'n{ordinal:03d}';payload=key.encode()*1024
        units.append({'key':key,'payload_bytes':len(payload),'payload_sha256':hashlib.sha256(payload).hexdigest()})
    edges=[[source,target] for source in range(100) for target in range(100)
        if target//10==source//10+1]
    return {'node_count':100,'edge_count':900,'units':units,'edges':edges,'fresh_worker_concurrency':2,
        'payload_encoding':'ASCII_KEY_REPEATED_1024','required_outputs':100,'required_checks':100,
        'expected_executed_units':100,'expected_completed_units':100,'browser_started':False,
        'browser_capability_required':True,'essential_evidence':'ALWAYS_ON','native_lifecycle':'NOT_RUN'}


def manifest():
    paths=['benchmarks/fixtures/coordinator-v1.md','benchmarks/memory/linux_memory.py','tools/prepare_coordinator_fixture.py']
    source=[]
    for name in paths:
        raw=(ROOT/name).read_bytes();source.append({'path':name,'sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)})
    value={'schema_version':1,'fixture_kind':'COORDINATOR_100_REFERENCE_NOT_NATIVE_EXECUTION','definition':definition(),
        'source_files':source,'native_execution_qualified':False,'performance_qualified':False}
    value['fixture_identity']='fixture:sha256:'+hashlib.sha256(canonical(value)).hexdigest()
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True);args=parser.parse_args()
    out=(ROOT/args.out).resolve()
    if not out.is_relative_to(ROOT/'benchmarks/fixtures'):raise SystemExit('Keep definition under benchmarks/fixtures')
    value=manifest()
    with out.open('x') as stream:json.dump(value,stream,indent=2);stream.write('\n')
    print(json.dumps({'definition':str(out.relative_to(ROOT)),'fixture_identity':value['fixture_identity'],
        'performance_qualified':False,'protocol_binding':'NOT_BOUND'}))


if __name__=='__main__':main()
