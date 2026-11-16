#!/usr/bin/env python3
"""Deterministic PB-02 graph/version/history reference bytes, never native plans."""
import argparse
import hashlib
import json
from pathlib import Path
import struct
import subprocess

ROOT=Path(__file__).resolve().parents[1]


def sha(raw):return hashlib.sha256(raw).hexdigest()
def canonical(value):return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()


def graph():
    # Independent parent/target construction rather than the native outgoing loop.
    rows=[(target-1,target) for target in range(1,10000)]
    rows.extend((target-2,target) for target in range(2,10000));rows.extend((0,target) for target in (3,4,5))
    return sorted(rows)


def full_closure(seeds):
    parents=[[] for _ in range(10000)]
    for source,target in graph():parents[target].append(source)
    changed=set(seeds)
    for target in range(10000):
        if any(source in changed for source in parents[target]):changed.add(target)
    return sorted(changed)


def source_manifest(binary):
    result=subprocess.run([str(binary),'performance-fixture','planning-identity'],capture_output=True,text=True,timeout=30)
    if result.returncode:raise ValueError(result.stderr)
    manifest=json.loads(result.stdout)
    for reference in manifest['source_files']:
        raw=(ROOT/reference['path']).read_bytes()
        if sha(raw)!=reference['sha256'] or len(raw)!=reference['size_bytes']:raise ValueError('Planning source changed since native compilation')
    return manifest


def create_case(root,manifest,variant='TAIL_ONE_PERCENT',history_records=1000,seeds=None):
    if history_records not in (1000,10000,100000,1000000):raise ValueError('PB02_HISTORY_STRATUM')
    if variant=='UNCHANGED':selected=[]
    elif variant=='TAIL_ONE_PERCENT':selected=[9900]
    elif variant=='DENSE_ROOT_CHANGE':selected=[0]
    elif variant=='EXPLICIT_CONTROL':selected=list(seeds or [])
    else:raise ValueError('PB02_VARIANT')
    if len(selected)!=len(set(selected)) or any(type(value) is not int or not 0<=value<10000 for value in selected):raise ValueError('PB02_SEED_SET')
    root=Path(root)
    if root.exists():raise ValueError('Use a new fixture-owned directory')
    raw_graph=b''.join(struct.pack('<HH',source,target) for source,target in graph())
    if len(raw_graph)!=80000 or sha(raw_graph)!=manifest['definition']['graph_sha256']:raise ValueError('Independent graph disagrees with native definition')
    root.mkdir(mode=0o700)
    def reference(name,raw):
        (root/name).write_bytes(raw);return {'path':name,'sha256':sha(raw),'size_bytes':len(raw)}
    baseline=struct.pack('<10000I',*([1]*10000));versions=[1]*10000
    for ordinal in selected:versions[ordinal]=2
    current=struct.pack('<10000I',*versions)
    def cut(versions_sha):return sha(canonical({'graph_sha256':sha(raw_graph),'versions_sha256':versions_sha,'projector':'PB02_REFERENCE_FRONTIER_V1'}))
    index={'schema_version':1,'projector':'PB02_REFERENCE_FRONTIER_V1','graph_sha256':sha(raw_graph),
        'baseline_sha256':sha(baseline),'current_sha256':sha(current),'baseline_cut':cut(sha(baseline)),
        'fact_cut':cut(sha(current)),'dirty_seeds':sorted(selected)}
    history_path=root/'history.bin';digest=hashlib.sha256()
    with history_path.open('xb') as stream:
        for start in range(0,history_records,4096):
            chunk=b''.join(struct.pack('<II',ordinal,0x554e524c) for ordinal in range(start,min(start+4096,history_records)))
            stream.write(chunk);digest.update(chunk)
    case={'schema_version':1,'purpose':'REFERENCE_FIXTURE','synthetic':True,'fixture_identity':manifest['fixture_identity'],
        'variant':variant,'selected_cut':index['fact_cut'],'graph':reference('graph.bin',raw_graph),
        'baseline_versions':reference('baseline.bin',baseline),'current_versions':reference('current.bin',current),
        'delta_index':reference('index.json',canonical(index)),'history_records':history_records,
        'unrelated_history':{'path':'history.bin','sha256':digest.hexdigest(),'size_bytes':history_records*8}}
    (root/'case.json').write_text(json.dumps(case,indent=2)+'\n')
    return case


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--binary',required=True)
    modes=parser.add_mutually_exclusive_group(required=True);modes.add_argument('--definition-out');modes.add_argument('--case-root')
    parser.add_argument('--variant',choices=['UNCHANGED','TAIL_ONE_PERCENT','DENSE_ROOT_CHANGE'],default='TAIL_ONE_PERCENT')
    parser.add_argument('--history-records',type=int,default=1000);args=parser.parse_args()
    manifest=source_manifest((ROOT/args.binary).resolve())
    if args.definition_out:
        out=(ROOT/args.definition_out).resolve()
        if not out.is_relative_to(ROOT/'benchmarks/fixtures'):raise SystemExit('Definitions stay under benchmarks/fixtures')
        with out.open('x') as stream:json.dump(manifest,stream,indent=2);stream.write('\n')
        print(json.dumps({'definition':str(out.relative_to(ROOT)),'native_planning_qualified':False}))
    else:
        out=(ROOT/args.case_root).resolve()
        if not out.is_relative_to(ROOT/'target'):raise SystemExit('Scratch stays under target')
        create_case(out,manifest,args.variant,args.history_records)
        print(json.dumps({'case':str(out/'case.json'),'native_planning_qualified':False,'performance_qualified':False}))


if __name__=='__main__':raise SystemExit(main())
