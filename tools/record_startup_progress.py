#!/usr/bin/env python3
"""Fresh LF-T053 component checks. This is not PB-01 performance acceptance."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time

from dependencies import sha
from project import local_path
from record_gate_progress import snapshot, git
from record_slice import archive_binary

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__); parser.add_argument('--out',required=True)
    out=local_path(ROOT,parser.parse_args().out)
    if out.exists() or not out.is_relative_to(ROOT/'qualification/progress/LF-T053'):
        raise SystemExit('Use a new LF-T053 progress directory')
    source=snapshot(); revision=git('rev-parse','HEAD').strip()
    source_digest=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest()
    dirty=git('status','--porcelain','--untracked-files=all')
    commands=[
        [sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/native-startup/workspace-inventory.json',
            '--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],
        ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_startup.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_startup_trace.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_startup_measure.py','-v'],
        [sys.executable,'-B','tools/project.py','test-tools'],
        [sys.executable,'-B','tools/project.py','test-baseline'],
        [sys.executable,'-B','tools/project.py','verify']]
    rows=[]; errors=[]
    with tempfile.TemporaryDirectory(prefix='startup-checks-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary)
        env={'PATH':os.environ['PATH'],'HOME':os.environ['HOME'],'CARGO_HOME':str(ROOT/'.cargo-home'),
            'CARGO_TARGET_DIR':str(temporary/'clean-build'),'CARGO_INCREMENTAL':'0','TMPDIR':str(temporary)}
        pilot_path=temporary/'startup-pilot.json'
        commands.insert(7,[sys.executable,'-B','benchmarks/startup/measure.py','--binary',str(temporary/'clean-build/debug/flow'),
            '--scratch-parent',str(temporary),'--iterations','2','--out',str(pilot_path)])
        for index,command in enumerate(commands):
            packet=temporary/f'{index}-startup.json'
            trace_packet=temporary/f'{index}-syscalls.json'
            measure_packet=temporary/f'{index}-measurements.json'
            command_start=time.perf_counter_ns()
            result=subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_STARTUP_OBSERVATIONS=str(packet),
                RUSTFLOW_STARTUP_TRACE_OBSERVATIONS=str(trace_packet),RUSTFLOW_STARTUP_MEASUREMENT_OBSERVATIONS=str(measure_packet)),
                capture_output=True,text=True,timeout=300 if command[-1]=='test-tools' else 180)
            row={'argv':command,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr,
                'inclusive_command_wall_ns':time.perf_counter_ns()-command_start}
            if packet.exists():row['startup_controls']=json.loads(packet.read_text())
            elif index==4:errors.append('STARTUP_OBSERVATIONS_MISSING')
            if trace_packet.exists():row['syscall_controls']=json.loads(trace_packet.read_text())
            elif index==5:errors.append('SYSCALL_OBSERVATIONS_MISSING')
            if measure_packet.exists():row['measurement_controls']=json.loads(measure_packet.read_text())
            elif index==6:errors.append('MEASUREMENT_OBSERVATIONS_MISSING')
            rows.append(row)
        pilot=json.loads(pilot_path.read_text()) if pilot_path.exists() else None
        if pilot is None or pilot.get('behavior_checks_passed') is not True or len(pilot.get('samples',[]))!=16:
            errors.append('NATIVE_EXPLORATORY_PILOT_INCOMPLETE_OR_FAILED')
        if pilot and (pilot.get('performance_qualified') is not False or pilot.get('acceptance_verdict')!='INCONCLUSIVE'):
            errors.append('EXPLORATORY_PILOT_MISLABELED')
        traces=rows[5].get('syscall_controls',{}).get('traces',[])
        required={'NETWORK_ENTRY','TASK_CREATION_ENTRY','SECONDARY_EXEC_ENTRY','PROTECTED_PATH_ENTRY',
            'TRACE_STOP_LIMIT','OUTPUT_LIMIT','TRACE_DEADLINE','TRACER_SIGCHLD_NOT_DEFAULT'}
        if not required<={row.get('error') for row in traces}:errors.append('SYSCALL_NEGATIVE_CONTROL_MISSING')
        native_traces=[row for row in traces if row.get('status')=='OBSERVED' and Path(row['argv'][0]).name=='flow']
        if len(native_traces)!=17:errors.append('NATIVE_SYSCALL_MODE_MATRIX_INCOMPLETE')
        api_manifests={json.dumps(row['host_api'],sort_keys=True) for row in traces if 'host_api' in row}
        if len(api_manifests)!=1:errors.append('HOST_API_BINDING_MISSING_OR_CHANGED')
        trace_status='OBSERVED_LOCAL_CANDIDATE' if rows[5]['exit_code']==0 and not errors else 'FAILED_OR_INCONCLUSIVE'
        target=Path(env['CARGO_TARGET_DIR'])/'debug'; artifacts={}
        if (target/'flow').is_file():artifacts['flow']=archive_binary(target/'flow','flow')
        else:errors.append('NATIVE_BINARY_MISSING')
        tests=[path for path in (target/'deps').glob('metrics-*') if path.is_file() and os.access(path,os.X_OK)]
        if len(tests)==1:artifacts['metrics_tests']=archive_binary(tests[0],'metrics-tests')
        else:errors.append('METRICS_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        if pilot and pilot['binary']['sha256']!=artifacts.get('flow',{}).get('sha256'):errors.append('PILOT_BINARY_BINDING_MISMATCH')
        rustc=subprocess.check_output(['rustc','--version','--verbose'],cwd=ROOT,env=env,text=True)
        if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
        passed=not errors and all(row['exit_code']==0 for row in rows)
        out.mkdir(parents=True)

        def write(name,value):
            path=out/name; path.write_text(json.dumps(value,indent=2)+'\n')
            return {'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size}

        logs={}
        for row in rows:
            for stream in ('stdout','stderr'):
                data=row[stream].encode()
                if data:
                    digest=hashlib.sha256(data).hexdigest(); name=digest+'.log'; path=out/name
                    if not path.exists():path.write_bytes(data)
                    logs[name]={'path':name,'sha256':digest,'size_bytes':len(data),'role':'supplement'}
                    row[stream]={'path':name,'sha256':digest,'size_bytes':len(data)}
                else:row[stream]={'path':None,'sha256':hashlib.sha256(b'').hexdigest(),'size_bytes':0}
        raw=[]
        review=ROOT/'qualification/reviews/LF-T053/trace-observer-review.md'
        review_reference=None
        if review.exists():
            data=review.read_bytes(); digest=hashlib.sha256(data).hexdigest()
            if digest!=source.get(str(review.relative_to(ROOT))):errors.append('REVIEW_SOURCE_CHANGED'); passed=False
            (out/'trace-observer-review.md').write_bytes(data)
            review_reference={'path':'trace-observer-review.md','sha256':digest,'size_bytes':len(data)}
            raw.append(dict(review_reference,role='supplement'))
        measurement_review=ROOT/'qualification/reviews/LF-T053/measurement-runner-review.md'
        measurement_review_reference=None
        if measurement_review.exists():
            data=measurement_review.read_bytes(); digest=hashlib.sha256(data).hexdigest()
            if digest!=source.get(str(measurement_review.relative_to(ROOT))):errors.append('MEASUREMENT_REVIEW_SOURCE_CHANGED'); passed=False
            (out/'measurement-runner-review.md').write_bytes(data)
            measurement_review_reference={'path':'measurement-runner-review.md','sha256':digest,'size_bytes':len(data)}
            raw.append(dict(measurement_review_reference,role='supplement'))
        slice_review=ROOT/'qualification/reviews/LF-T053/candidate-slice-review.md'
        slice_review_reference=None
        if slice_review.exists():
            data=slice_review.read_bytes(); digest=hashlib.sha256(data).hexdigest()
            if digest!=source.get(str(slice_review.relative_to(ROOT))):errors.append('SLICE_REVIEW_SOURCE_CHANGED'); passed=False
            (out/'candidate-slice-review.md').write_bytes(data)
            slice_review_reference={'path':'candidate-slice-review.md','sha256':digest,'size_bytes':len(data)}
            raw.append(dict(slice_review_reference,role='supplement'))
        pilot_reference=None
        if pilot is not None:
            pilot_reference=write('native-startup-pilot.json',pilot); raw.append(dict(pilot_reference,role='supplement'))
        for index,row in enumerate(rows):
            # Keep full ordered packets once as shared raw bytes, not duplicated
            # inside the aggregate observations JSON manifest.
            for kind in ('startup_controls','syscall_controls','measurement_controls'):
                if kind in row:
                    reference=write(f'{index}-{kind}.json',row[kind]); raw.append(dict(reference,role='supplement'))
                    row[kind]=reference
        manifests={
            'observations':{'commands':rows,'errors':errors,'scope':'REAL_NATIVE_STARTUP_COMPONENT_CONTROLS',
                'syscall_observation':trace_status,'native_syscall_mode_count':len(native_traces),
                'untraced_native_pilot':pilot_reference,
                'performance_acceptance':'INCONCLUSIVE'},
            'build_manifest':{'base_revision':revision,'source_sha256':source_digest,'source_files':source,
                'dirty_tree':dirty,'cargo_lock_sha256':sha(ROOT/'Cargo.lock'),'rustc':rustc,
                'artifacts':artifacts,'fresh_build_directory':True},
            'fixture_manifest':{'path':'tools/tests/test_startup.py','sha256':sha(ROOT/'tools/tests/test_startup.py'),
                'counter_tests':'crates/flow-runtime/tests/metrics.rs','counter_tests_sha256':sha(ROOT/'crates/flow-runtime/tests/metrics.rs'),
                'syscall_tests':'tools/tests/test_startup_trace.py','syscall_tests_sha256':sha(ROOT/'tools/tests/test_startup_trace.py'),
                'syscall_observer':'benchmarks/startup/linux_trace.py','syscall_observer_sha256':sha(ROOT/'benchmarks/startup/linux_trace.py'),
                'measurement_runner':'benchmarks/startup/measure.py','measurement_runner_sha256':sha(ROOT/'benchmarks/startup/measure.py'),
                'negative_controls':['BLOCKING_CLOUD_FIFO','SELF_REFERENTIAL_WORKSPACE_SYMLINK','CLOSED_STDOUT_PIPE','COUNTER_OVERFLOW'],
                'configuration_note':'Declared tripwire locations; current CLI does not implement cloud/config resolution'},
            'profile_manifest':{'profile':'LINUX_NATIVE_STARTUP_DEVELOPMENT_ONLY','platform':platform.platform(),
                'machine':platform.machine(),'cache_regime':'UNCONTROLLED_FILESYSTEM_CACHE_FRESH_PROCESS',
                'observer':'UNTRACED_PARENT_TIMING_PLUS_SEPARATE_PTRACE_DIAGNOSTICS',
                'syscall_observer_api':json.loads(next(iter(api_manifests))) if len(api_manifests)==1 else None,
                'traced_timings_are_latency_samples':False,
                'optional_syscall_tools':{name:shutil.which(name) for name in ('strace','perf')},
                'native_counter_scope':'HELP_VERSION_DISPATCH_ONLY','candidate_terminal_cap_bytes':16384,
                'hardware_qualification':'NOT_RUN',
                'cpu_governor_thermal_state':'PARTIAL_SAMPLES_IN_UNTRACED_PILOT' if pilot else 'NOT_RECORDED',
                'process_tree_memory':'NOT_RUN',
                'supported_profile_approval':False,'prospective_performance_protocol':'NOT_REGISTERED'}}
        for role,body in manifests.items():raw.append(dict(write(role+'.json',body),role=role))
        raw.extend(logs.values())
        write('receipt.json',{'task_id':'LF-T053','source_revision':revision,'source_sha256':source_digest,
            'development_snapshot':True,'executed_at':datetime.now(timezone.utc).isoformat(),
            'checks_passed':passed,'slice_complete':False,'raw_manifests':raw,'product_qualification':'NOT_PROVEN',
            'syscall_observation':trace_status,'slice_self_review':review_reference,
            'measurement_self_review':measurement_review_reference,'untraced_native_pilot':pilot_reference,
            'startup_slice_self_review':slice_review_reference,
            'acceptance_case':'PB-01','acceptance_verdict':'INCONCLUSIVE',
            'limitations':['Syscall-entry observation covers this Linux x86-64 local own-child lane only; pure user-space constructors still require source/instrumentation inspection',
                'Trace rejection kills offending processes before selected syscall execution; not a hostile-code sandbox or universal process-tree qualification',
                'No controlled cold/warm regimes, approved B01 protocol, B02 target/profile or numeric acceptance',
                'Full PB-01 offline workflow/install prerequisites LF-T008/LF-T042 are unfinished',
                'No task-exit checkpoint or independent critical review']})
    print(json.dumps({'receipt':str(out.relative_to(ROOT)/'receipt.json'),'checks_passed':passed,
        'slice_complete':False,'acceptance_verdict':'INCONCLUSIVE'}))
    return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
