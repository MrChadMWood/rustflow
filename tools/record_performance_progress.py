#!/usr/bin/env python3
"""Source-bound LF-T044 checker evidence; no operator approval or confirmation."""
import argparse
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from dependencies import sha
from project import local_path
from record_gate_progress import snapshot, git
from record_slice import archive_binary
from record_support import forward_fixed_test_input

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__); parser.add_argument('--out',required=True)
    out=local_path(ROOT,parser.parse_args().out)
    if out.exists() or not out.is_relative_to(ROOT/'qualification/progress/LF-T044'):
        raise SystemExit('Use a new LF-T044 progress directory')
    source=snapshot(); revision=git('rev-parse','HEAD').strip()
    source_digest=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest()
    dirty=git('status','--porcelain','--untracked-files=all')
    commands=[
        [sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/native-startup/workspace-inventory.json',
            '--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],
        ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_performance_protocol.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_performance_analysis.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_pb22_fixture.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_startup_cache.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_pb02_fixture.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_memory_observer.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_handoff_fixture.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_mapping_fixture.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_distribution_fixture.py','-v'],
        [sys.executable,'-B','tools/project.py','test-tools'],
        [sys.executable,'-B','tools/project.py','test-baseline'],
        [sys.executable,'-B','tools/project.py','verify']]
    rows=[]; errors=[]
    with tempfile.TemporaryDirectory(prefix='performance-governance-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary)
        env={'PATH':os.environ['PATH'],'HOME':os.environ['HOME'],'CARGO_HOME':str(ROOT/'.cargo-home'),
            'CARGO_TARGET_DIR':str(temporary/'clean-build'),'CARGO_INCREMENTAL':'0','TMPDIR':str(temporary)}
        forward_fixed_test_input(env)
        for index,command in enumerate(commands):
            packet=temporary/f'{index}-governance.json'
            analysis_packet=temporary/f'{index}-analysis.json'
            fixture_packet=temporary/f'{index}-pb22.json'
            cache_packet=temporary/f'{index}-cache.json'
            planning_packet=temporary/f'{index}-planning.json'
            memory_packet=temporary/f'{index}-memory.json'
            handoff_packet=temporary/f'{index}-handoff.json'
            mapping_packet=temporary/f'{index}-mapping.json'
            distribution_packet=temporary/f'{index}-distribution.json'
            result=subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_PERFORMANCE_GOVERNANCE_OBSERVATIONS=str(packet),
                RUSTFLOW_PERFORMANCE_ANALYSIS_OBSERVATIONS=str(analysis_packet),RUSTFLOW_PB22_FIXTURE_OBSERVATIONS=str(fixture_packet),
                RUSTFLOW_STARTUP_CACHE_OBSERVATIONS=str(cache_packet),RUSTFLOW_PB02_FIXTURE_OBSERVATIONS=str(planning_packet),
                RUSTFLOW_MEMORY_OBSERVATIONS=str(memory_packet),RUSTFLOW_HANDOFF_FIXTURE_OBSERVATIONS=str(handoff_packet),
                RUSTFLOW_MAPPING_FIXTURE_OBSERVATIONS=str(mapping_packet),RUSTFLOW_DISTRIBUTION_FIXTURE_OBSERVATIONS=str(distribution_packet)),
                capture_output=True,text=True,timeout=300 if command[-1]=='test-tools' else 180)
            row={'argv':command,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
            if packet.exists():row['governance_controls']=json.loads(packet.read_text())
            elif index==4:errors.append('NATIVE_GOVERNANCE_CONTROLS_MISSING')
            if analysis_packet.exists():row['analysis_controls']=json.loads(analysis_packet.read_text())
            elif index==5:errors.append('NATIVE_ANALYSIS_CONTROLS_MISSING')
            if fixture_packet.exists():row['fixture_controls']=json.loads(fixture_packet.read_text())
            elif index==6:errors.append('NATIVE_FIXTURE_CONTROLS_MISSING')
            if cache_packet.exists():row['cache_controls']=json.loads(cache_packet.read_text())
            elif index==7:errors.append('CACHE_CONTROLS_MISSING')
            if planning_packet.exists():row['planning_controls']=json.loads(planning_packet.read_text())
            elif index==8:errors.append('PLANNING_CONTROLS_MISSING')
            if memory_packet.exists():row['memory_controls']=json.loads(memory_packet.read_text())
            elif index==9:errors.append('MEMORY_CONTROLS_MISSING')
            if handoff_packet.exists():row['handoff_controls']=json.loads(handoff_packet.read_text())
            elif index==10:errors.append('HANDOFF_CONTROLS_MISSING')
            if mapping_packet.exists():row['mapping_controls']=json.loads(mapping_packet.read_text())
            elif index==11:errors.append('MAPPING_CONTROLS_MISSING')
            if distribution_packet.exists():row['distribution_controls']=json.loads(distribution_packet.read_text())
            elif index==12:errors.append('DISTRIBUTION_CONTROLS_MISSING')
            rows.append(row)
        binary=Path(env['CARGO_TARGET_DIR'])/'debug/xtask'
        artifact=archive_binary(binary,'xtask') if binary.is_file() else None
        actual=[]
        pilot_analysis_input=None; pilot_analysis_result=None; pilot_analysis_bytes=None
        pb22_state_bytes=None; pb22_result=None
        cache_probe=None
        planning_cases=[]
        coordinator_definition=None
        handoff_pair=None
        handoff_definition=None
        mapping_cases=None
        mapping_definition=None
        distribution_cases=None
        distribution_definitions={}
        if artifact:
            for options,expected in [(['--draft'],0),([],4)]:
                args=[str(binary),'performance','check','--decision',str(ROOT/'docs/decisions/B01.json'),'--evidence-root',str(ROOT),*options]
                result=subprocess.run(args,cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
                row={'argv':args,'expected_exit_code':expected,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
                data=json.loads(result.stdout) if result.stdout else {}
                if result.returncode!=expected or data.get('b01_closed') is not False or data.get('b02_closed') is not False or data.get('performance_qualified') is not False:
                    errors.append('ACTUAL_GOVERNANCE_GATE_MISMATCH')
                if not options and data.get('error')!='PROTOCOL_APPROVAL_REQUIRED':errors.append('REAL_APPROVAL_BLOCK_NOT_PRESERVED')
                actual.append(row)
            origin=ROOT/'qualification/progress/LF-T053/startup-slice-review/native-startup-pilot.json'
            if origin.is_file():
                source_pilot=json.loads(origin.read_text())
                cohort=[row for row in source_pilot['samples'] if row['operation']=='version' and row['mode']=='json']
                pilot_analysis_input={'schema_version':1,'purpose':'PILOT','synthetic':False,'metric':'startup',
                    'warmup_trials':0,'measured_trials':len(cohort),'quantity_scope':'PARENT_LAUNCH_TO_REAP_WALL_NS',
                    'assumptions':{'iid_stationary':False,'paired_randomized':False,'contracts_matched':False,'process_tree_accounted':False},
                    'raw_sources':[{'path':str(origin.relative_to(ROOT)),'sha256':sha(origin),'size_bytes':origin.stat().st_size}],
                    'samples':[{'phase':'MEASUREMENT','ordinal':index,'outcome':'SUCCEEDED' if row['status']=='OBSERVED' else 'FAILED',
                        'invalidity_reason':None,'measurement':{'value':str(row['launch_through_reap_ns'])} if row['status']=='OBSERVED' else None}
                        for index,row in enumerate(cohort)]}
                input_path=temporary/'actual-pilot-analysis.json'; input_path.write_text(json.dumps(pilot_analysis_input))
                pilot_analysis_bytes=input_path.read_bytes()
                args=[str(binary),'performance','analyze','--input',str(input_path),'--evidence-root',str(ROOT),'--exploratory']
                result=subprocess.run(args,cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
                pilot_analysis_result={'argv':args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
                data=json.loads(result.stdout) if result.stdout else {}
                if result.returncode or data.get('analysis_verdict')!='INCONCLUSIVE' or data.get('performance_qualified') is not False:
                    errors.append('ACTUAL_PILOT_ANALYSIS_NOT_PRESERVED_AS_INCONCLUSIVE')
                if data.get('input_sha256')!=hashlib.sha256(pilot_analysis_bytes).hexdigest():
                    errors.append('ACTUAL_ANALYSIS_INPUT_DIGEST_MISMATCH')
            else:errors.append('EXCLUDED_PILOT_SOURCE_MISSING')
            spec=importlib.util.spec_from_file_location('record_pb22_reference_preparation',ROOT/'tools/prepare_pb22_fixture.py')
            preparation=importlib.util.module_from_spec(spec);spec.loader.exec_module(preparation)
            fixture_manifest=preparation.source_manifest(binary)
            case_root=temporary/'actual-pb22-reference';preparation.create_case(case_root,fixture_manifest)
            case_path=case_root/'case.json';pb22_state_bytes=case_path.read_bytes()
            args=[str(binary),'performance-fixture','check','--input',str(case_path),'--evidence-root',str(case_root),'--document-fixture']
            result=subprocess.run(args,cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
            pb22_result={'argv':args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr,
                'reconstruction':'tools/prepare_pb22_fixture.py deterministically reconstructs the digest-bound reference files; no native reuse run'}
            data=json.loads(result.stdout) if result.stdout else {}
            if result.returncode or data.get('actions')!={'WOULD_EXECUTE':20,'WOULD_REUSE':80} or data.get('eligible_reuse_hash_rounds')!=200 or data.get('native_reuse_qualified') is not False:
                errors.append('PB22_REFERENCE_ORACLE_MISMATCH')
            if data.get('input_sha256')!=hashlib.sha256(pb22_state_bytes).hexdigest():errors.append('PB22_REFERENCE_INPUT_DIGEST_MISMATCH')
            def load(name,path):
                spec=importlib.util.spec_from_file_location(name,path);module=importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module);return module
            coordinator=load('record_native_coordinator_preparation',ROOT/'tools/prepare_native_coordinator_fixture.py')
            coordinator_definition=coordinator.source_manifest(binary)
            if coordinator_definition!=json.loads((ROOT/coordinator_definition['artifact_path']).read_text()):
                errors.append('ACTUAL_COORDINATOR_DEFINITION_MISMATCH')
            handoff=load('record_handoff_reference',ROOT/'benchmarks/artifacts/reference.py')
            handoff_preparation=load('record_native_handoff_preparation',ROOT/'tools/prepare_native_handoff_fixture.py')
            handoff_definition=handoff_preparation.source_manifest(binary)
            if handoff_definition!=json.loads((ROOT/handoff_definition['artifact_path']).read_text()):
                errors.append('ACTUAL_NATIVE_HANDOFF_DEFINITION_MISMATCH')
            handoff_pair=handoff.run_reference_pair(temporary/'actual-handoff-reference')
            if not handoff_pair['checks_passed'] or not handoff_pair['scratch_directory_removed']:
                errors.append('ACTUAL_HANDOFF_REFERENCE_OR_CLEANUP_FAILED')
            if len(handoff_definition['reference_payloads'])!=len(handoff_pair['cases']):
                errors.append('ACTUAL_HANDOFF_REFERENCE_CASE_MISSING')
            for expected,case in zip(handoff_definition['reference_payloads'],handoff_pair['cases']):
                if expected['size_bytes']!=case['size_bytes'] or any(case[role] is None or case[role].get('sha256')!=expected['sha256']
                    for role in ('generation','verification','independent_digest')):
                    errors.append('ACTUAL_HANDOFF_BYTES_DIFFER_FROM_NATIVE_BINDING')
            mapping=load('record_mapping_reference',ROOT/'benchmarks/mapping/reference.py')
            mapping_preparation=load('record_native_mapping_preparation',ROOT/'tools/prepare_native_mapping_fixture.py')
            mapping_definition=mapping_preparation.source_manifest(binary)
            if mapping_definition!=json.loads((ROOT/mapping_definition['artifact_path']).read_text()):
                errors.append('ACTUAL_NATIVE_MAPPING_DEFINITION_MISMATCH')
            mapping_cases=mapping.run_reference_cases(temporary/'actual-mapping-reference')
            if not mapping_cases['checks_passed'] or not mapping_cases['scratch_directory_removed']:
                errors.append('ACTUAL_MAPPING_REFERENCE_OR_CLEANUP_FAILED')
            for case in mapping_cases['cases']:
                if case.get('verification',{}).get('case_sha256')!=case.get('input_sha256') or not case.get('verification',{}).get('full_file_digest_verified'):
                    errors.append('ACTUAL_MAPPING_INPUT_OR_SPOOL_DIGEST_UNVERIFIED')
            if len(mapping_definition['reference_spools'])!=len(mapping_cases['cases']):errors.append('ACTUAL_MAPPING_REFERENCE_CASE_MISSING')
            for expected,case in zip(mapping_definition['reference_spools'],mapping_cases['cases']):
                checked=case.get('verification',{})
                if (case.get('label')!=expected['label'] or checked.get('status')!=expected['expected_status']
                    or checked.get('sha256')!=expected['sha256'] or str(checked.get('key_rows_checked'))!=expected['row_count']
                    or str(checked.get('spool_bytes_read'))!=expected['size_bytes']):
                    errors.append('ACTUAL_MAPPING_SPOOL_DIFFERS_FROM_NATIVE_BINDING')
                if expected['expected_status']=='REJECTED' and (checked.get('error')!=expected['expected_error']
                    or str(checked.get('first_row_ordinal'))!=expected['first_row_ordinal']
                    or str(checked.get('duplicate_row_ordinal'))!=expected['duplicate_row_ordinal']):
                    errors.append('ACTUAL_MAPPING_DUPLICATE_ORACLE_DIFFERS_FROM_NATIVE_BINDING')
            distribution=load('record_distribution_reference',ROOT/'benchmarks/distribution/reference.py')
            distribution_preparation=load('record_native_distribution_preparation',ROOT/'tools/prepare_native_distribution_fixture.py')
            for variant in ('NATIVE_SDK','NATIVE_SDK_WEB'):
                definition=distribution_preparation.source_manifest(binary,variant);distribution_definitions[variant]=definition
                if definition!=json.loads((ROOT/definition['artifact_path']).read_text()):errors.append('ACTUAL_NATIVE_DISTRIBUTION_DEFINITION_MISMATCH')
            distribution_cases=distribution.run_reference_cases(temporary/'actual-distribution-reference')
            if not distribution_cases['checks_passed'] or not distribution_cases['scratch_directory_removed']:
                errors.append('ACTUAL_DISTRIBUTION_REFERENCE_OR_CLEANUP_FAILED')
            if len(distribution_cases['cases'])!=2:errors.append('ACTUAL_DISTRIBUTION_REFERENCE_CASE_MISSING')
            for case in distribution_cases['cases']:
                definition=distribution_definitions[case['variant']];checked=case.get('verification',{})
                if any(checked.get(field)!=expected for field,expected in definition['reference_archive'].items()) or checked.get('members')!=definition['member_inventory']:
                    errors.append('ACTUAL_DISTRIBUTION_BYTES_OR_INVENTORY_DIFFER_FROM_NATIVE_BINDING')
                if any(case.get('generation',{}).get(field)!=expected for field,expected in definition['reference_codec_runtime'].items()):
                    errors.append('ACTUAL_DISTRIBUTION_CODEC_PROFILE_DIFFERS_FROM_NATIVE_BINDING')
            planning=load('record_planning_preparation',ROOT/'tools/prepare_pb02_fixture.py')
            planning_manifest=planning.source_manifest(binary)
            for variant,seeds in [('UNCHANGED',[]),('TAIL_ONE_PERCENT',[9900]),('DENSE_ROOT_CHANGE',[0])]:
                case_root=temporary/f'actual-pb02-{variant.lower()}'
                planning.create_case(case_root,planning_manifest,variant,1000000)
                case_path=case_root/'case.json';case_bytes=case_path.read_bytes()
                args=[str(binary),'performance-fixture','planning-check','--input',str(case_path),'--evidence-root',str(case_root),'--document-fixture']
                result=subprocess.run(args,cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
                data=json.loads(result.stdout) if result.stdout else {}
                if (result.returncode or data.get('affected_ordinals')!=planning.full_closure(seeds)
                    or data.get('fixture_admission',{}).get('history_rows_checked')!=1000000
                    or data.get('native_planning_qualified') is not False or data.get('performance_qualified') is not False):
                    errors.append('PB02_REFERENCE_ORACLE_MISMATCH')
                if data.get('input_sha256')!=hashlib.sha256(case_bytes).hexdigest():errors.append('PB02_REFERENCE_INPUT_DIGEST_MISMATCH')
                planning_cases.append({'variant':variant,'input_bytes':case_bytes,'result':{'argv':args,'exit_code':result.returncode,
                    'stdout':result.stdout,'stderr':result.stderr,'reconstruction':'tools/prepare_pb02_fixture.py creates the exact digest-bound graph/version/index and 1,000,000 physical history rows; no native planner run'}})
            trace_module=load('record_cache_trace',ROOT/'benchmarks/startup/linux_trace.py')
            cache_module=load('record_warm_cache',ROOT/'benchmarks/startup/warm_cache.py')
            cache_root=temporary/'actual-cache-probe';cache_root.mkdir(mode=0o700)
            (cache_root/'.localflow').symlink_to('.localflow');os.mkfifo(cache_root/'cloud.fifo',0o600)
            native=Path(env['CARGO_TARGET_DIR'])/'debug/rflow'
            trace=trace_module.observe([str(native),'--version'],cwd=cache_root,protected_root=cache_root,
                env={'PATH':'/nonexistent','HOME':str(cache_root),'AWS_CONFIG_FILE':str(cache_root/'cloud.fifo')})
            if trace['status']=='OBSERVED' and trace['exit_code']==0:
                closure=cache_module.closure(native,trace);prepared=cache_module.prepare(closure['entries'])
                cache_probe={'role':'ACTUAL_SELECTED_CLOSURE_CACHE_PROBE_NOT_WARM_CONFIRMATION','trace':trace,'closure':closure,'preparation':prepared}
                if prepared['warm_regime_qualified'] is not False or prepared['cold_regime_qualified'] is not False or not all(prepared['cleanup'].values()) or prepared['status']=='FAILED':
                    errors.append('CACHE_PROBE_SCOPE_OR_CLEANUP_MISMATCH')
            else:
                cache_probe={'role':'FAILED_ACTUAL_CACHE_TRACE','trace':trace};errors.append('ACTUAL_CACHE_TRACE_FAILED')
        else:errors.append('NATIVE_CHECKER_BINARY_MISSING')
        if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
        passed=not errors and all(row['exit_code']==0 for row in rows)
        out.mkdir(parents=True)

        def write(name,value):
            path=out/name; path.write_text(json.dumps(value,indent=2)+'\n')
            return {'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size}

        raw=[]; logs={}
        for index,row in enumerate(rows):
            if 'governance_controls' in row:
                reference=write(f'{index}-governance-controls.json',row['governance_controls'])
                raw.append(dict(reference,role='supplement')); row['governance_controls']=reference
            if 'analysis_controls' in row:
                reference=write(f'{index}-analysis-controls.json',row['analysis_controls'])
                raw.append(dict(reference,role='supplement')); row['analysis_controls']=reference
            if 'fixture_controls' in row:
                reference=write(f'{index}-fixture-controls.json',row['fixture_controls'])
                raw.append(dict(reference,role='supplement'));row['fixture_controls']=reference
            if 'cache_controls' in row:
                reference=write(f'{index}-cache-controls.json',row['cache_controls'])
                raw.append(dict(reference,role='supplement'));row['cache_controls']=reference
            if 'planning_controls' in row:
                reference=write(f'{index}-planning-controls.json',row['planning_controls'])
                raw.append(dict(reference,role='supplement'));row['planning_controls']=reference
            if 'memory_controls' in row:
                reference=write(f'{index}-memory-controls.json',row['memory_controls'])
                raw.append(dict(reference,role='supplement'));row['memory_controls']=reference
            if 'handoff_controls' in row:
                reference=write(f'{index}-handoff-controls.json',row['handoff_controls'])
                raw.append(dict(reference,role='supplement'));row['handoff_controls']=reference
            if 'mapping_controls' in row:
                reference=write(f'{index}-mapping-controls.json',row['mapping_controls'])
                raw.append(dict(reference,role='supplement'));row['mapping_controls']=reference
            if 'distribution_controls' in row:
                reference=write(f'{index}-distribution-controls.json',row['distribution_controls'])
                raw.append(dict(reference,role='supplement'));row['distribution_controls']=reference
            for stream in ('stdout','stderr'):
                data=row[stream].encode()
                if data:
                    digest=hashlib.sha256(data).hexdigest(); name=digest+'.log'; path=out/name
                    if not path.exists():path.write_bytes(data)
                    logs[name]={'path':name,'sha256':digest,'size_bytes':len(data),'role':'supplement'}
                    row[stream]={'path':name,'sha256':digest,'size_bytes':len(data)}
                else:row[stream]={'path':None,'sha256':hashlib.sha256(b'').hexdigest(),'size_bytes':0}
        actual_ref=write('actual-gate-results.json',actual); raw.append(dict(actual_ref,role='supplement'))
        if pilot_analysis_input is not None:
            if pilot_analysis_bytes is None:raise RuntimeError('Missing exact native analysis input bytes')
            retained_input=out/'actual-pilot-analysis-input.json'; retained_input.write_bytes(pilot_analysis_bytes)
            retained_digest=sha(retained_input)
            native_report=json.loads(pilot_analysis_result['stdout']) if pilot_analysis_result and pilot_analysis_result['stdout'] else {}
            if retained_digest!=native_report.get('input_sha256'):
                errors.append('RETAINED_ANALYSIS_INPUT_DIGEST_MISMATCH'); passed=False
            raw.append({'path':'actual-pilot-analysis-input.json','sha256':retained_digest,
                'size_bytes':retained_input.stat().st_size,'role':'supplement'})
            raw.append(dict(write('actual-pilot-analysis-result.json',pilot_analysis_result),role='supplement'))
        if pb22_state_bytes is not None:
            retained_state=out/'pb22-reference-state.json';retained_state.write_bytes(pb22_state_bytes)
            retained_digest=sha(retained_state)
            native_report=json.loads(pb22_result['stdout']) if pb22_result and pb22_result['stdout'] else {}
            if retained_digest!=native_report.get('input_sha256'):errors.append('RETAINED_PB22_STATE_DIGEST_MISMATCH');passed=False
            raw.append({'path':retained_state.name,'sha256':retained_digest,'size_bytes':retained_state.stat().st_size,'role':'supplement'})
            raw.append(dict(write('pb22-reference-result.json',pb22_result),role='supplement'))
        if cache_probe is not None:raw.append(dict(write('actual-startup-cache-probe.json',cache_probe),role='supplement'))
        if coordinator_definition is not None:
            raw.append(dict(write('actual-native-coordinator-definition.json',coordinator_definition),role='supplement'))
        if handoff_pair is not None:raw.append(dict(write('actual-handoff-reference-pair.json',handoff_pair),role='supplement'))
        if handoff_definition is not None:raw.append(dict(write('actual-native-handoff-definition.json',handoff_definition),role='supplement'))
        if mapping_cases is not None:raw.append(dict(write('actual-mapping-reference-cases.json',mapping_cases),role='supplement'))
        if mapping_definition is not None:raw.append(dict(write('actual-native-mapping-definition.json',mapping_definition),role='supplement'))
        if distribution_cases is not None:raw.append(dict(write('actual-distribution-reference-cases.json',distribution_cases),role='supplement'))
        for variant,definition in distribution_definitions.items():
            raw.append(dict(write(f'actual-native-distribution-{variant.lower()}-definition.json',definition),role='supplement'))
        for case in planning_cases:
            path=out/f'pb02-{case["variant"].lower()}-input.json';path.write_bytes(case['input_bytes'])
            digest=sha(path)
            report=json.loads(case['result']['stdout']) if case['result']['stdout'] else {}
            if digest!=report.get('input_sha256'):errors.append('RETAINED_PB02_INPUT_DIGEST_MISMATCH');passed=False
            raw.append({'path':path.name,'sha256':digest,'size_bytes':path.stat().st_size,'role':'supplement'})
            raw.append(dict(write(f'pb02-{case["variant"].lower()}-result.json',case['result']),role='supplement'))
        decision=json.loads((ROOT/'docs/decisions/B01.json').read_text())
        for name,path in [('decision.json',ROOT/'docs/decisions/B01.json'),('protocol.json',ROOT/decision['protocol']['path'])]:
            data=path.read_bytes(); digest=hashlib.sha256(data).hexdigest()
            if source.get(str(path.relative_to(ROOT)))!=digest:errors.append('REGISTRATION_SOURCE_CHANGED'); passed=False
            (out/name).write_bytes(data); raw.append({'path':name,'sha256':digest,'size_bytes':len(data),'role':'supplement'})
        review=ROOT/'qualification/reviews/LF-T044/protocol-registration-review.md'
        review_ref=None
        if review.exists():
            data=review.read_bytes(); digest=hashlib.sha256(data).hexdigest()
            if source.get(str(review.relative_to(ROOT)))!=digest:errors.append('REVIEW_SOURCE_CHANGED'); passed=False
            (out/'protocol-registration-review.md').write_bytes(data)
            review_ref={'path':'protocol-registration-review.md','sha256':digest,'size_bytes':len(data)}
            raw.append(dict(review_ref,role='supplement'))
        analysis_review=ROOT/'qualification/reviews/LF-T044/exact-analysis-review.md'
        analysis_review_ref=None
        if analysis_review.exists():
            data=analysis_review.read_bytes(); digest=hashlib.sha256(data).hexdigest()
            if source.get(str(analysis_review.relative_to(ROOT)))!=digest:errors.append('ANALYSIS_REVIEW_SOURCE_CHANGED'); passed=False
            (out/'exact-analysis-review.md').write_bytes(data)
            analysis_review_ref={'path':'exact-analysis-review.md','sha256':digest,'size_bytes':len(data)}
            raw.append(dict(analysis_review_ref,role='supplement'))
        fixture_review=ROOT/'qualification/reviews/LF-T044/pb22-fixture-review.md';fixture_review_ref=None
        if fixture_review.exists():
            data=fixture_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(fixture_review.relative_to(ROOT)))!=digest:errors.append('FIXTURE_REVIEW_SOURCE_CHANGED');passed=False
            (out/'pb22-fixture-review.md').write_bytes(data)
            fixture_review_ref={'path':'pb22-fixture-review.md','sha256':digest,'size_bytes':len(data)}
            raw.append(dict(fixture_review_ref,role='supplement'))
        cache_review=ROOT/'qualification/reviews/LF-T044/startup-cache-review.md';cache_review_ref=None
        if cache_review.exists():
            data=cache_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(cache_review.relative_to(ROOT)))!=digest:errors.append('CACHE_REVIEW_SOURCE_CHANGED');passed=False
            (out/'startup-cache-review.md').write_bytes(data)
            cache_review_ref={'path':'startup-cache-review.md','sha256':digest,'size_bytes':len(data)}
            raw.append(dict(cache_review_ref,role='supplement'))
        planning_review=ROOT/'qualification/reviews/LF-T044/planning-fixture-review.md';planning_review_ref=None
        if planning_review.exists():
            data=planning_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(planning_review.relative_to(ROOT)))!=digest:errors.append('PLANNING_REVIEW_SOURCE_CHANGED');passed=False
            (out/planning_review.name).write_bytes(data)
            planning_review_ref={'path':planning_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(planning_review_ref,role='supplement'))
        memory_review=ROOT/'qualification/reviews/LF-T044/coordinator-memory-review.md';memory_review_ref=None
        if memory_review.exists():
            data=memory_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(memory_review.relative_to(ROOT)))!=digest:errors.append('MEMORY_REVIEW_SOURCE_CHANGED');passed=False
            (out/memory_review.name).write_bytes(data)
            memory_review_ref={'path':memory_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(memory_review_ref,role='supplement'))
        coordinator_review=ROOT/'qualification/reviews/LF-T044/coordinator-binding-review.md';coordinator_review_ref=None
        if coordinator_review.exists():
            data=coordinator_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(coordinator_review.relative_to(ROOT)))!=digest:errors.append('COORDINATOR_REVIEW_SOURCE_CHANGED');passed=False
            (out/coordinator_review.name).write_bytes(data)
            coordinator_review_ref={'path':coordinator_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(coordinator_review_ref,role='supplement'))
        handoff_review=ROOT/'qualification/reviews/LF-T044/handoff-reference-review.md';handoff_review_ref=None
        if handoff_review.exists():
            data=handoff_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(handoff_review.relative_to(ROOT)))!=digest:errors.append('HANDOFF_REVIEW_SOURCE_CHANGED');passed=False
            (out/handoff_review.name).write_bytes(data)
            handoff_review_ref={'path':handoff_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(handoff_review_ref,role='supplement'))
        handoff_binding_review=ROOT/'qualification/reviews/LF-T044/handoff-binding-review.md';handoff_binding_review_ref=None
        if handoff_binding_review.exists():
            data=handoff_binding_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(handoff_binding_review.relative_to(ROOT)))!=digest:errors.append('HANDOFF_BINDING_REVIEW_SOURCE_CHANGED');passed=False
            (out/handoff_binding_review.name).write_bytes(data)
            handoff_binding_review_ref={'path':handoff_binding_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(handoff_binding_review_ref,role='supplement'))
        mapping_review=ROOT/'qualification/reviews/LF-T044/mapping-reference-review.md';mapping_review_ref=None
        if mapping_review.exists():
            data=mapping_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(mapping_review.relative_to(ROOT)))!=digest:errors.append('MAPPING_REVIEW_SOURCE_CHANGED');passed=False
            (out/mapping_review.name).write_bytes(data)
            mapping_review_ref={'path':mapping_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(mapping_review_ref,role='supplement'))
        mapping_binding_review=ROOT/'qualification/reviews/LF-T044/mapping-binding-review.md';mapping_binding_review_ref=None
        if mapping_binding_review.exists():
            data=mapping_binding_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(mapping_binding_review.relative_to(ROOT)))!=digest:errors.append('MAPPING_BINDING_REVIEW_SOURCE_CHANGED');passed=False
            (out/mapping_binding_review.name).write_bytes(data)
            mapping_binding_review_ref={'path':mapping_binding_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(mapping_binding_review_ref,role='supplement'))
        distribution_review=ROOT/'qualification/reviews/LF-T044/distribution-reference-review.md';distribution_review_ref=None
        if distribution_review.exists():
            data=distribution_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(distribution_review.relative_to(ROOT)))!=digest:errors.append('DISTRIBUTION_REVIEW_SOURCE_CHANGED');passed=False
            (out/distribution_review.name).write_bytes(data)
            distribution_review_ref={'path':distribution_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(distribution_review_ref,role='supplement'))
        distribution_binding_review=ROOT/'qualification/reviews/LF-T044/distribution-binding-review.md';distribution_binding_review_ref=None
        if distribution_binding_review.exists():
            data=distribution_binding_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
            if source.get(str(distribution_binding_review.relative_to(ROOT)))!=digest:errors.append('DISTRIBUTION_BINDING_REVIEW_SOURCE_CHANGED');passed=False
            (out/distribution_binding_review.name).write_bytes(data)
            distribution_binding_review_ref={'path':distribution_binding_review.name,'sha256':digest,'size_bytes':len(data)}
            raw.append(dict(distribution_binding_review_ref,role='supplement'))
        manifests={
            'observations':{'commands':rows,'actual_gate_results':actual_ref,'errors':errors,
                'scope':'NATIVE_GOVERNANCE_AND_EXACT_ANALYSIS_CONTROLS_PLUS_EXPLORATORY_PILOT'},
            'build_manifest':{'base_revision':revision,'source_sha256':source_digest,'source_files':source,'dirty_tree':dirty,
                'cargo_lock_sha256':sha(ROOT/'Cargo.lock'),'binary_artifact':artifact,'clean_build_directory':True},
            'fixture_manifest':{'source':'tools/tests/test_performance_protocol.py','sha256':sha(ROOT/'tools/tests/test_performance_protocol.py'),
                'analysis_tests':'tools/tests/test_performance_analysis.py','analysis_tests_sha256':sha(ROOT/'tools/tests/test_performance_analysis.py'),
                'pb22_tests':'tools/tests/test_pb22_fixture.py','pb22_tests_sha256':sha(ROOT/'tools/tests/test_pb22_fixture.py'),
                'cache_tests':'tools/tests/test_startup_cache.py','cache_tests_sha256':sha(ROOT/'tools/tests/test_startup_cache.py'),
                'planning_tests':'tools/tests/test_pb02_fixture.py','planning_tests_sha256':sha(ROOT/'tools/tests/test_pb02_fixture.py'),
                'memory_tests':'tools/tests/test_memory_observer.py','memory_tests_sha256':sha(ROOT/'tools/tests/test_memory_observer.py'),
                'coordinator_reference':'benchmarks/fixtures/coordinator-v1.json','coordinator_reference_sha256':sha(ROOT/'benchmarks/fixtures/coordinator-v1.json'),
                'native_coordinator_reference':'benchmarks/fixtures/coordinator-v5.json','native_coordinator_reference_sha256':sha(ROOT/'benchmarks/fixtures/coordinator-v5.json'),
                'handoff_tests':'tools/tests/test_handoff_fixture.py','handoff_tests_sha256':sha(ROOT/'tools/tests/test_handoff_fixture.py'),
                'handoff_reference':'benchmarks/fixtures/handoff-v1.json','handoff_reference_sha256':sha(ROOT/'benchmarks/fixtures/handoff-v1.json'),
                'native_handoff_reference':'benchmarks/fixtures/handoff-v4.json','native_handoff_reference_sha256':sha(ROOT/'benchmarks/fixtures/handoff-v4.json'),
                'mapping_tests':'tools/tests/test_mapping_fixture.py','mapping_tests_sha256':sha(ROOT/'tools/tests/test_mapping_fixture.py'),
                'mapping_reference':'benchmarks/fixtures/mapping-v1.json','mapping_reference_sha256':sha(ROOT/'benchmarks/fixtures/mapping-v1.json'),
                'native_mapping_reference':'benchmarks/fixtures/mapping-v3.json','native_mapping_reference_sha256':sha(ROOT/'benchmarks/fixtures/mapping-v3.json'),
                'distribution_tests':'tools/tests/test_distribution_fixture.py','distribution_tests_sha256':sha(ROOT/'tools/tests/test_distribution_fixture.py'),
                'distribution_native_reference':'benchmarks/fixtures/distribution-native-v1.json','distribution_native_reference_sha256':sha(ROOT/'benchmarks/fixtures/distribution-native-v1.json'),
                'distribution_web_reference':'benchmarks/fixtures/distribution-web-v1.json','distribution_web_reference_sha256':sha(ROOT/'benchmarks/fixtures/distribution-web-v1.json'),
                'native_distribution_reference':'benchmarks/fixtures/distribution-native-v2.json','native_distribution_reference_sha256':sha(ROOT/'benchmarks/fixtures/distribution-native-v2.json'),
                'web_distribution_reference':'benchmarks/fixtures/distribution-web-v2.json','web_distribution_reference_sha256':sha(ROOT/'benchmarks/fixtures/distribution-web-v2.json'),
                'input_class':'SYNTHETIC_E0_CONTROLS_AND_EXCLUDED_PILOT_DECLARATIONS','actual_registration':'docs/decisions/B01.json'},
            'profile_manifest':{'profile':'NATIVE_PROSPECTIVE_GOVERNANCE_DEVELOPMENT_ONLY','protocol_schema_version':2,
                'direction_families':6,'budget_rows':7,'required_workloads':8,'operator_protocol_approved':False,
                'support_profile_approved':False,'confirmation_samples_executed':False,'analysis_family_size':8,'analysis_local_risk_divisor':160}}
        for role,body in manifests.items():raw.append(dict(write(role+'.json',body),role=role))
        raw.extend(logs.values())
        write('receipt.json',{'task_id':'LF-T044','source_revision':revision,'source_sha256':source_digest,
            'executed_at':datetime.now(timezone.utc).isoformat(),'development_snapshot':True,'checks_passed':passed,
            'slice_complete':False,'raw_manifests':raw,'review':review_ref,'protocol_status':'DRAFT_NOT_APPROVED',
            'analysis_review':analysis_review_ref,
            'fixture_review':fixture_review_ref,
            'startup_cache_review':cache_review_ref,
            'planning_fixture_review':planning_review_ref,
            'coordinator_memory_review':memory_review_ref,
            'coordinator_binding_review':coordinator_review_ref,
            'handoff_reference_review':handoff_review_ref,
            'handoff_binding_review':handoff_binding_review_ref,
            'mapping_reference_review':mapping_review_ref,
            'mapping_binding_review':mapping_binding_review_ref,
            'distribution_reference_review':distribution_review_ref,
            'distribution_binding_review':distribution_binding_review_ref,
            'b01_closed':False,'b02_closed':False,'product_performance_qualified':False,'qualification_verdict':'BLOCKED',
            'limitations':['Exact machine, target, baseline and randomization bindings remain unresolved; all eight workload reference identities and analysis are pinned, not product-qualified or approved',
                'PB02 synthetic cuts, version deltas and reference closure counters do not implement native planning, native indexed queries or inclusive-query performance',
                'The 100-node coordinator definition is protocol-bound but not natively executed; explicit-inventory Linux RSS censuses are skewed samples, not complete simultaneous tree peaks or physical limits',
                'Actual 1 MiB/5 GiB reference IO and digest equality do not implement native durable handoff, supervisor quiescence, payload-sized IPC exclusion or coordinator RSS delta; V10 binds the reference definition only',
                'Million-row finite ASCII key spools and complete uniqueness are reference work only, not native mapping lifecycle, arbitrary typed keys, complete PB-05 or RSS qualification; V10 binds the reference definition only',
                'Synthetic real ZIP reference inventories/bytes are not actual native/SDK/wheel/browser artifacts, clean installs, license clearance or product-size qualification; V10 binds reference definitions only',
                'Selected-file residency is instantaneous and permission masking can make it unverifiable; no warm/cold performance confirmation',
                'PB22 reference files and synthetic baseline metadata do not implement/qualify LF-T016 native reuse or measure speedup',
                'No actual operator protocol approval, authenticated approval record, confirmation samples or numeric acceptance',
                'Governance declarations/digests are necessary joins, not proof of measured observations or statistical validity',
                'No task-exit checkpoint or independent critical review']})
    print(json.dumps({'receipt':str(out.relative_to(ROOT)/'receipt.json'),'checks_passed':passed,
        'slice_complete':False,'protocol_status':'DRAFT_NOT_APPROVED','b01_closed':False,'b02_closed':False}))
    return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
