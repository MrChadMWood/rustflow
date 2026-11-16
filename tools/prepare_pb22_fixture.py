#!/usr/bin/env python3
"""Materialize PB-22 reference bytes/declarations; never run native reuse."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess

ROOT=Path(__file__).resolve().parents[1]


def sha(raw):return hashlib.sha256(raw).hexdigest()


def source_manifest(binary):
    result=subprocess.run([str(binary),'performance-fixture','identity'],capture_output=True,text=True,timeout=30)
    if result.returncode:raise ValueError(result.stderr)
    value=json.loads(result.stdout)
    for reference in value['source_files']:
        path=ROOT/reference['path']; data=path.read_bytes()
        if sha(data)!=reference['sha256'] or len(data)!=reference['size_bytes']:raise ValueError('Fixture source changed since native compilation')
    return value


def payload(ordinal,generation):
    label=f'rustflow-pb22-v1/unit_{ordinal:03}/generation_{generation}|'.encode('ascii')
    return (label*((4096+len(label)-1)//len(label)))[:4096]


def create_case(root,manifest):
    root=Path(root)
    if root.exists():raise ValueError('Use a new fixture-owned case directory')
    worker_path=ROOT/'tests/fixtures/performance/pb22_worker.py'
    if sha(worker_path.read_bytes())!=manifest['definition']['kernel_source_sha256']:raise ValueError('Worker source binding changed')
    spec=importlib.util.spec_from_file_location('pb22_reference_business_kernel',worker_path)
    worker=importlib.util.module_from_spec(spec); spec.loader.exec_module(worker)
    root.mkdir(mode=0o700);(root/'inputs').mkdir(mode=0o700);(root/'outputs').mkdir(mode=0o700)
    current={'implementation':manifest['definition']['kernel_source_sha256'],'environment':sha(b'PB22 E0 ENVIRONMENT'),
        'context':sha(b'PB22 EXPLICIT LITERAL CONTEXT'),'policy':sha(b'PB22 SAME FRESH WORKER DURABILITY OUTPUT CONTRACT'),
        'validator':sha(b'PB22 E0 VALIDATOR V1'),'check_configuration':sha(b'PB22 EXPECT EXACT ASCII SHA256'),'dependency_mode':'DECLARED'}
    selected=sha(b'PB22 E0 SELECTED BASELINE ACCEPTANCE; NOT A PRODUCT EVENT')
    case={'schema_version':1,'purpose':'REFERENCE_FIXTURE','synthetic':True,'fixture_identity':manifest['fixture_identity'],
        'selected_baseline':selected,'current':current,'units':[]}
    def reference(name,raw):
        (root/name).write_bytes(raw)
        return {'path':name,'sha256':sha(raw),'size_bytes':len(raw)}
    for unit in manifest['definition']['units']:
        ordinal=unit['ordinal']; rounds=unit['hash_rounds']; baseline_payload=payload(ordinal,1)
        current_payload=payload(ordinal,1 if ordinal<80 else 2)
        baseline_output=worker.cpu_digest(baseline_payload,rounds)
        expected_current=worker.cpu_digest(current_payload,rounds)
        if (sha(baseline_payload)!=unit['baseline_input_sha256'] or sha(current_payload)!=unit['current_input_sha256']
            or baseline_output!=unit['baseline_output_hex'] or expected_current!=unit['current_output_hex']):
            raise ValueError('Independent Python kernel disagrees with native fixture definition')
        output=reference(f'outputs/unit_{ordinal:03}.txt',baseline_output.encode('ascii'))
        cached={'baseline':selected,'implementation':current['implementation'],'input_digest':sha(baseline_payload),
            'environment':current['environment'],'context':current['context'],'policy':current['policy'],
            'codec':'ASCII_SHA256_HEX_V1','execution_status':'SUCCEEDED','acceptance_status':'ACCEPTED','effect_state':'PURE_LOCAL',
            'output':output,'check':{'validator':current['validator'],'configuration':current['check_configuration'],
                'subject':output['sha256'],'status':'PASS'}}
        case['units'].append({'ordinal':ordinal,'current_input':reference(f'inputs/unit_{ordinal:03}.bin',current_payload),'cache':cached})
    (root/'case.json').write_text(json.dumps(case,indent=2)+'\n')
    return case


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',required=True)
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--definition-out');modes.add_argument('--case-root')
    args=parser.parse_args(); binary=(ROOT/args.binary).resolve()
    manifest=source_manifest(binary)
    if args.definition_out:
        destination=(ROOT/args.definition_out).resolve()
        if not destination.is_relative_to(ROOT/'benchmarks/fixtures'):raise SystemExit('Definition must stay under benchmarks/fixtures')
        with destination.open('x') as stream:json.dump(manifest,stream,indent=2);stream.write('\n')
        print(json.dumps({'definition':str(destination.relative_to(ROOT)),'fixture_identity':manifest['fixture_identity'],'native_reuse_qualified':False}))
    else:
        destination=(ROOT/args.case_root).resolve()
        if not destination.is_relative_to(ROOT/'target'):raise SystemExit('Reference scratch must stay under target')
        create_case(destination,manifest)
        print(json.dumps({'case':str(destination/'case.json'),'synthetic':True,'native_reuse_qualified':False,'performance_qualified':False}))


if __name__=='__main__':raise SystemExit(main())
