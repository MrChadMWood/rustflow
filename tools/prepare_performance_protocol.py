#!/usr/bin/env python3
"""Create a new B01 draft from recorded directions; never create an approval."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
import re
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
BUDGETS=[
    ('startup','startup',50,25,'ms','PB-01'),
    ('planning','planning',250,100,'ms','PB-02'),
    ('coordinator','coordinator',50,32,'MiB','PB-05'),
    ('handoff','handoff',16,8,'MiB','PB-14'),
    ('mapping','mapping',512,256,'MiB','PB-05'),
    ('distribution_native','distribution',40,25,'MiB','PB-01'),
    ('distribution_web','distribution',80,50,'MiB','PB-01')]


def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def reference(path):
    return {'path':str(path.relative_to(ROOT)),'sha256':digest(path),'size_bytes':path.stat().st_size}


def documents(revision=10,analysis_path=None,pb22_fixture=None,startup_fixture=None,planning_fixture=None,coordinator_fixture=None,handoff_fixture=None,mapping_fixture=None,distribution_native=None,distribution_web=None):
    budgets=[dict(metric=metric,family=family,release=release,stretch=stretch,unit=unit) for metric,family,release,stretch,unit,_ in BUDGETS]
    workloads=[]
    for metric,_,release,_,unit,case in BUDGETS:
        packaging=metric.startswith('distribution_')
        workloads.append({'metric':metric,'benchmark_id':case,'fixture_identity':None,
            'practical_margin':{'relation':'AT_MOST','value':release,'unit':unit},
            'warmup_trials':0 if packaging else 20,'measured_trials':1 if packaging else 200,
            'estimator':'EXACT_COMPRESSED_BYTES' if packaging else ('EMPIRICAL_P95_WITH_PREREGISTERED_UNCERTAINTY' if unit=='ms' else 'MAXIMUM_OBSERVED_PEAK')})
    workloads.append({'metric':'reuse_100_80','benchmark_id':'PB-22','fixture_identity':None,
        'practical_margin':{'relation':'AT_LEAST','value':3,'unit':'ratio'},'warmup_trials':20,'measured_trials':200,
        'estimator':'PAIRED_LOG_SPEEDUP_WITH_PREREGISTERED_UNCERTAINTY'})
    if pb22_fixture is not None:workloads[-1]['fixture_identity']=pb22_fixture['fixture_identity']
    if startup_fixture is not None:workloads[0]['fixture_identity']=startup_fixture['fixture_identity']
    if planning_fixture is not None:workloads[1]['fixture_identity']=planning_fixture['fixture_identity']
    if coordinator_fixture is not None:workloads[2]['fixture_identity']=coordinator_fixture['fixture_identity']
    if handoff_fixture is not None:workloads[3]['fixture_identity']=handoff_fixture['fixture_identity']
    if mapping_fixture is not None:workloads[4]['fixture_identity']=mapping_fixture['fixture_identity']
    if distribution_native is not None:workloads[5]['fixture_identity']=distribution_native['fixture_identity']
    if distribution_web is not None:workloads[6]['fixture_identity']=distribution_web['fixture_identity']
    rules={'costs':['PREPARATION','QUALIFICATION','INSTALLATION','EXECUTION','PROCESS_TREE','HELPERS','LOGS',
        'ESSENTIAL_EVIDENCE','MAINTENANCE','SHUTDOWN','CLEANUP','OPERATOR_STEPS','NETWORK_PROVIDER_IF_SELECTED'],
        'product_failures':'RETAIN','slow_tails':'RETAIN','essential_evidence':'ALWAYS_ON',
        'optional_observer':'PAIRED_OFF_ON_RAW_OVERHEAD_NEVER_SUBTRACTED',
        'ordering':'PAIRED_RANDOMIZED_BLOCKS','stopping':'FIXED_COUNTS_NO_DATA_DEPENDENT_STOP',
        'confidence':'PINNED_ANALYSIS_ONE_SIDED_FAMILYWISE_INTERVAL_OR_INCONCLUSIVE',
        'multiplicity':'BONFERRONI_EIGHT_PRIMARY_WORKLOADS_ALPHA_1_OVER_20',
        'worker_policy':'FRESH_WORKERS','durability_policy':'MATCHED_FULL_DURABILITY',
        'output_check_policy':'REQUIRED_VALIDATION_IN_BOTH_ARMS',
        'invalidity_causes':['OBSERVER_FAULT','MACHINE_BINDING_LOST','BROKEN_CLOCK_PROBE'],
        'pilot_policy':'DISJOINT_NEVER_RELABEL'}
    pilots=sorted((ROOT/'qualification/progress/LF-T053').glob('*/native-startup-pilot.json'))
    if len(pilots)>32:raise ValueError('PILOT_REFERENCE_LIMIT')
    protocol={'schema_version':2,'protocol_id':f'B01-performance-direction-v{revision}','synthetic':False,
        'author':'OpenCode implementation agent; proposal only',
        'registered_at':datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'budget_scope':'DIRECTION_WORKLOADS_NOT_FULL_PB_CATALOG',
        'catalog_sha256':digest(ROOT/'docs/baseline/authority/performance/benchmark_catalog.csv'),
        'reference_machine':None,'target_profile':None,'analysis':reference(analysis_path) if analysis_path else None,
        'baseline':None,'random_seed':None,
        'selected_store':'SQLITE_WAL','features':['fresh_workers','browser_capability_required','prepared_offline_python_required'],
        'workloads':workloads,'rules':rules,'excluded_pilots':[reference(path) for path in pilots]}
    decision={'schema_version':1,'gate':'B01','status':'DRAFT_NOT_APPROVED','synthetic':False,
        'direction_source':reference(ROOT/'Decisions.md'),
        'baseline_operator_sha256':digest(ROOT/'docs/baseline/authority/performance/01_OPERATOR_DECISIONS.md'),
        'amendment_register_sha256':digest(ROOT/'docs/baseline/supporting/amendments/AMENDMENTS_FINAL.md'),
        'budgets':budgets,'reuse_comparison':{'tasks':100,'legitimately_reusable_percent':80,'minimum_speedup':3,
            'baseline':'SAME_ENGINE_FORCED_FULL_RECOMPUTATION','contracts':'MATCHED_ISOLATION_DURABILITY_OUTPUTS_CHECKS'},
        'protocol':None,'approval':None}
    return decision,protocol


def main():
    parser=argparse.ArgumentParser(description=__doc__); parser.add_argument('--write',action='store_true',required=True)
    parser.add_argument('--revision',type=int,default=10)
    parser.add_argument('--binary', default='target/debug/xtask')
    parser.add_argument('--analysis-manifest');parser.add_argument('--bind-pb22-fixture',action='store_true')
    parser.add_argument('--bind-startup-fixture',action='store_true');parser.add_argument('--bind-planning-fixture',action='store_true')
    parser.add_argument('--bind-coordinator-fixture',action='store_true');parser.add_argument('--bind-handoff-fixture',action='store_true')
    parser.add_argument('--bind-mapping-fixture',action='store_true');parser.add_argument('--bind-distribution-fixtures',action='store_true');args=parser.parse_args()
    if not 1<=args.revision<=99:raise SystemExit('Invalid proposal revision')
    decision_path=ROOT/'docs/decisions/B01.json'; protocol_path=ROOT/f'benchmarks/protocols/performance-v{args.revision}.json'
    if protocol_path.exists():raise SystemExit('A protocol revision is immutable; select a new revision')
    if not decision_path.parent.is_dir() or not protocol_path.parent.is_dir():raise SystemExit('Registration parent directories must already exist')
    previous=decision_path.read_bytes() if decision_path.exists() else None
    if previous:
        old=json.loads(previous)
        match=re.fullmatch(r'benchmarks/protocols/performance-v([0-9]+)\.json',old['protocol']['path'])
        if old['status']!='DRAFT_NOT_APPROVED' or old['approval'] is not None or not match or args.revision<=int(match[1]):
            raise SystemExit('An approved/unknown registration cannot be replaced by the draft preparer')
        old_protocol=ROOT/old['protocol']['path']
        if digest(old_protocol)!=old['protocol']['sha256']:raise SystemExit('Previous protocol binding is changed; inspect before revision')
        history=ROOT/'docs/decisions/history'/('B01-'+hashlib.sha256(previous).hexdigest()+'.json')
        if history.exists():
            if history.read_bytes()!=previous:raise SystemExit('History collision')
        else:
            with history.open('xb') as stream:stream.write(previous)
    analysis_path=(ROOT/args.analysis_manifest).resolve() if args.analysis_manifest else None
    if analysis_path is not None and (not analysis_path.is_relative_to(ROOT/'benchmarks/protocols') or not analysis_path.is_file()):
        raise SystemExit('Select an existing analysis manifest under benchmarks/protocols')
    fixture=json.loads((ROOT/'benchmarks/fixtures/pb22-v7.json').read_text()) if args.bind_pb22_fixture else None
    startup = None
    if args.bind_startup_fixture:
        import subprocess
        result = subprocess.run([str((ROOT / args.binary).resolve()), 'performance-fixture', 'startup-identity'],
                                capture_output=True, text=True, timeout=30, check=True)
        manifest = json.loads(result.stdout)
        path = (ROOT / manifest['artifact_path']).resolve()
        if not path.is_relative_to(ROOT / 'benchmarks/fixtures'):
            raise SystemExit('Native startup fixture path escapes fixture directory')
        startup = json.loads(path.read_bytes())
        if startup != manifest:
            raise SystemExit('Startup fixture differs from the compiled native manifest')
    planning=json.loads((ROOT/'benchmarks/fixtures/planning-v5.json').read_text()) if args.bind_planning_fixture else None
    coordinator=json.loads((ROOT/'benchmarks/fixtures/coordinator-v5.json').read_text()) if args.bind_coordinator_fixture else None
    handoff=json.loads((ROOT/'benchmarks/fixtures/handoff-v4.json').read_text()) if args.bind_handoff_fixture else None
    mapping=json.loads((ROOT/'benchmarks/fixtures/mapping-v3.json').read_text()) if args.bind_mapping_fixture else None
    native=json.loads((ROOT/'benchmarks/fixtures/distribution-native-v2.json').read_text()) if args.bind_distribution_fixtures else None
    web=json.loads((ROOT/'benchmarks/fixtures/distribution-web-v2.json').read_text()) if args.bind_distribution_fixtures else None
    decision,protocol=documents(args.revision,analysis_path,fixture,startup,planning,coordinator,handoff,mapping,native,web)
    with protocol_path.open('x') as stream:json.dump(protocol,stream,indent=2); stream.write('\n')
    decision['protocol']=reference(protocol_path)
    pending=decision_path.with_name(f'.B01-v{args.revision}.pending')
    with pending.open('x') as stream:json.dump(decision,stream,indent=2); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
    if decision_path.exists() and decision_path.read_bytes()!=previous:raise SystemExit('Decision changed during preparation; retain pending file for inspection')
    os.replace(pending,decision_path)
    print(json.dumps({'decision':str(decision_path.relative_to(ROOT)),'protocol':str(protocol_path.relative_to(ROOT)),
        'status':'DRAFT_NOT_APPROVED','b01_closed':False,'b02_closed':False}))


if __name__=='__main__':raise SystemExit(main())
