#!/usr/bin/env python3
"""Record a dirty-tree native-gate development snapshot, never task completion.

This deliberately leaves the clean-checkpoint requirement of record_slice.py
intact. Every tracked and untracked nonignored product file is hashed before and
after execution; only unrelated .opencode/opencode-loop state is excluded.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile

from dependencies import sha
from project import local_path
from record_slice import archive_binary, gate_packet_errors, GATE_PACKETS

ROOT = Path(__file__).resolve().parents[1]


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT, text=True)


def snapshot():
    files = git('ls-files', '--cached', '--others', '--exclude-standard', '-z').split('\0')
    return {name: sha(local_path(ROOT, name)) for name in sorted(set(files))
            if name and not name.startswith('.opencode/opencode-loop/')}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', required=True)
    args = parser.parse_args()
    out = local_path(ROOT, args.out)
    if not out.is_relative_to(ROOT/'qualification/progress/LF-T006') or out.exists():
        raise SystemExit('Use a new LF-T006 progress directory, never a task receipt path')
    revision = git('rev-parse', 'HEAD').strip()
    dirty = git('status', '--porcelain', '--untracked-files=all')
    source = snapshot()
    source_digest = hashlib.sha256(json.dumps(source, sort_keys=True).encode()).hexdigest()
    observations, artifacts, errors = [], [], []
    with tempfile.TemporaryDirectory(prefix='gate-progress-', dir=ROOT/'target') as temporary:
        temporary = Path(temporary)
        env = {'PATH':os.environ['PATH'], 'HOME':os.environ['HOME'],
               'CARGO_HOME':str(ROOT/'.cargo-home'), 'CARGO_TARGET_DIR':str(temporary/'clean-build'),
               'CARGO_INCREMENTAL':'0', 'TMPDIR':str(temporary)}
        commands = [
            [sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/native-startup/workspace-inventory.json','--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
            ['cargo','fmt','--all','--','--check'],
            ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
            ['cargo','test','--workspace','--locked','--offline'],
            [sys.executable,'-B','tools/project.py','test-tools'],
            [sys.executable,'-B','tools/project.py','test-baseline'],
            ['python3','-B','tools/project.py','doctor'],
            [sys.executable,'-B','tools/project.py','verify'],
        ]
        for index, command in enumerate(commands):
            gate_packet = temporary/f'{index}-gate.json'
            store_packet = temporary/f'{index}-store.json'
            environment_packet = temporary/f'{index}-environment.json'
            plan_packet = temporary/f'{index}-plan.json'
            source_packet = temporary/f'{index}-source.json'
            builder_packet = temporary/f'{index}-builder.json'
            policy_packet = temporary/f'{index}-policy.json'
            result = subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_GATE_EVIDENCE=str(gate_packet),
                RUSTFLOW_TEST_EVIDENCE=str(store_packet),RUSTFLOW_ENVIRONMENT_EVIDENCE=str(environment_packet),
                RUSTFLOW_PLAN_EVIDENCE=str(plan_packet),RUSTFLOW_SOURCE_EVIDENCE=str(source_packet),
                RUSTFLOW_BUILDER_EVIDENCE=str(builder_packet),RUSTFLOW_POLICY_EVIDENCE=str(policy_packet)),capture_output=True,text=True,
                timeout=300 if command[-1]=='test-tools' else 180)
            observed = {'argv':command,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
            if gate_packet.exists(): observed['gate_boundaries'] = json.loads(gate_packet.read_text())
            if store_packet.exists(): observed['store_boundaries'] = json.loads(store_packet.read_text())
            if environment_packet.exists(): observed['environment_metadata_boundaries'] = json.loads(environment_packet.read_text())
            if plan_packet.exists(): observed['plan_context_boundaries'] = json.loads(plan_packet.read_text())
            if source_packet.exists(): observed['source_capture_boundaries'] = json.loads(source_packet.read_text())
            if builder_packet.exists(): observed['trusted_builder_boundaries'] = json.loads(builder_packet.read_text())
            if policy_packet.exists(): observed['execution_policy_boundaries'] = json.loads(policy_packet.read_text())
            if command[-1] == 'test-tools' and not (gate_packet.exists() and store_packet.exists() and environment_packet.exists() and plan_packet.exists() and source_packet.exists() and builder_packet.exists() and policy_packet.exists()):
                errors.append('NATIVE_BOUNDARY_OBSERVATIONS_MISSING')
            if command[-1]=='test-tools':
                try:suite=json.loads(result.stdout)
                except ValueError:suite=None
                admission=gate_packet_errors({name:observed[name] for name in GATE_PACKETS if name in observed},suite)
                errors.extend('TASK_EXIT_EVIDENCE:'+error for error in admission)
                observed['task_exit_evidence_preflight']={'scope':'NATIVE_PACKET_AND_ORACLE_ADMISSION_ONLY',
                    'errors':admission,'task_exit_recorded':False,'source_checkpoint_approved':False}
            observations.append(observed)
        build = Path(env['CARGO_TARGET_DIR'])/'debug'
        for relative, name in [('flow','flow'),('examples/gated_command','gated_command'),
                               ('examples/python_bootstrap','python_bootstrap'),('examples/environment_registry','environment_registry'),
                               ('examples/plan_context','plan_context'),('examples/source_capture','source_capture'),
                               ('examples/compile_approval','compile_approval'),('examples/trusted_builder','trusted_builder'),
                               ('examples/task_context','task_context'),('examples/execution_policy','execution_policy'),
                               ('examples/sibling_workers','sibling_workers')]:
            binary = build/relative
            if binary.is_file(): artifacts.append(archive_binary(binary,name))
            else: errors.append('BINARY_MISSING: '+relative)
        plan_tests = [p for p in (build/'deps').glob('plan-*') if p.is_file() and not p.suffix and os.access(p,os.X_OK)]
        if len(plan_tests)==1: artifacts.append(archive_binary(plan_tests[0],'plan-tests'))
        else: errors.append('PLAN_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        source_tests = [p for p in (build/'deps').glob('source-*') if p.is_file() and not p.suffix and os.access(p,os.X_OK)]
        if len(source_tests)==1: artifacts.append(archive_binary(source_tests[0],'source-tests'))
        else: errors.append('SOURCE_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        request_tests = [p for p in (build/'deps').glob('plan_request-*') if p.is_file() and not p.suffix and os.access(p,os.X_OK)]
        if len(request_tests)==1: artifacts.append(archive_binary(request_tests[0],'plan-request-tests'))
        else: errors.append('PLAN_REQUEST_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        approval_tests = [p for p in (build/'deps').glob('approval-*') if p.is_file() and not p.suffix and os.access(p,os.X_OK)]
        if len(approval_tests)==1: artifacts.append(archive_binary(approval_tests[0],'approval-tests'))
        else: errors.append('APPROVAL_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        task_tests = [p for p in (build/'deps').glob('task_context-*') if p.is_file() and not p.suffix and os.access(p,os.X_OK)]
        if len(task_tests)==1: artifacts.append(archive_binary(task_tests[0],'task-context-tests'))
        else: errors.append('TASK_CONTEXT_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        policy_tests = [p for p in (build/'deps').glob('execution_policy-*') if p.is_file() and not p.suffix and os.access(p,os.X_OK)]
        if len(policy_tests)==1: artifacts.append(archive_binary(policy_tests[0],'execution-policy-tests'))
        else: errors.append('EXECUTION_POLICY_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        admission_tests = [p for p in (build/'deps').glob('runtime_admission-*') if p.is_file() and not p.suffix and os.access(p,os.X_OK)]
        if len(admission_tests)==1: artifacts.append(archive_binary(admission_tests[0],'runtime-admission-tests'))
        else: errors.append('RUNTIME_ADMISSION_TEST_BINARY_MISSING_OR_AMBIGUOUS')
        toolchain = subprocess.check_output(['rustc','--version','--verbose'],cwd=ROOT,env=env,text=True)
        readiness_command=[sys.executable,'-B','tools/record_slice.py','LF-T006','--task-exit','--plan']
        readiness_result=subprocess.run(readiness_command,cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
        readiness={'argv':readiness_command,'exit_code':readiness_result.returncode,'stdout':readiness_result.stdout,'stderr':readiness_result.stderr}
        try:
            readiness_data=json.loads(readiness_result.stdout)
            if (readiness_result.returncode not in (0,4) or readiness_data.get('scope')!='TASK_EXIT_READINESS_ONLY'
                or readiness_data.get('task_exit_recorded') is not False or readiness_data.get('input_errors')!=[]):
                errors.append('TASK_EXIT_READINESS_UNEXPECTED')
        except ValueError:errors.append('TASK_EXIT_READINESS_UNREADABLE')
    if snapshot() != source or git('rev-parse','HEAD').strip() != revision:
        errors.append('SOURCE_CHANGED_DURING_CHECKS')
    passed = not errors and all(row['exit_code'] == 0 for row in observations)
    out.mkdir(parents=True)
    def write(name, value):
        path = out/name
        path.write_text(json.dumps(value,indent=2)+'\n')
        return {'path':path.relative_to(ROOT).as_posix(),'sha256':sha(path)}
    evidence = [
        write('observations.json',{'commands':observations,'errors':errors}),
        write('build-manifest.json',{'base_revision':revision,'dirty_tree':dirty,'development_snapshot':True,
            'source_sha256':source_digest,'source_files':source,'binary_artifacts':artifacts,
            'clean_build_directory':True,'cargo_incremental':False,'rustc':toolchain,'python':sys.version,
            'host':platform.platform(),'lock_sha256':sha(ROOT/'Cargo.lock'),
            'gate_profile_sha256':sha(ROOT/'profiles/candidates/gate-linux.json'),
            'helper_contract_sha256':sha(ROOT/'contracts/namespace-helper.json'),
            'python_bootstrap_source_sha256':sha(ROOT/'python/rustflow_worker/bootstrap.py'),
            'interpreter_contract_sha256':sha(ROOT/'contracts/python-bootstrap-interpreter.json'),
            'interpreter_location_sha256':sha(ROOT/'contracts/python-bootstrap-location.json'),
            'builder_interpreter_contract_sha256':sha(ROOT/'contracts/python-builder-interpreter.json'),
            'builder_profile_sha256':sha(ROOT/'profiles/candidates/builder-linux.json'),
            'excluded_unrelated_state':'.opencode/opencode-loop/'}),
    ]
    evidence.append(write('task-exit-readiness.json',readiness))
    review_path=ROOT/'qualification/reviews/LF-T006/candidate-slice-review.md'
    if review_path.is_file():
        evidence.append({'path':review_path.relative_to(ROOT).as_posix(),'sha256':sha(review_path),'role':'implementation_self_review'})
    for relative in ('qualification/reviews/LF-T006/frame-budget-review.md',
        'qualification/reviews/LF-T006/literal-task-frame-review.md','qualification/reviews/LF-T006/task-exit-audit.md',
        'qualification/reviews/LF-T044/remaining-bindings-audit.md'):
        review=ROOT/relative
        if review.is_file():
            raw=review.read_bytes();digest=hashlib.sha256(raw).hexdigest()
            if source.get(relative)!=digest:errors.append('REVIEW_SOURCE_CHANGED');passed=False
            retained=out/review.name;retained.write_bytes(raw)
            evidence.append({'path':retained.relative_to(ROOT).as_posix(),'sha256':digest,'role':'implementation_self_review'})
    write('receipt.json',{'task_id':'LF-T006','slice_complete':False,'checks_passed':passed,
        'scope':'NATIVE_GATE_DEVELOPMENT_SNAPSHOT','evidence_level':'E2',
        'source_revision':revision,'source_sha256':source_digest,'development_snapshot':True,
        'executed_at':datetime.now(timezone.utc).isoformat(),'raw_evidence':evidence,
        'reviewer':'OpenCode implementation agent; self-review only',
        'product_qualification':'PARTIAL_COMPONENT_ONLY',
        'limitations':['Admitted literal tasks now commit validated execution/completion and local reservation release; required outputs remain NOT_RUN and output_commit NOT_COMMITTED',
            'Trusted authoring and task workers support one retained Python source and a restricted independent-task model; full SDK/YAML parity is not implemented',
            'Grouped local construction outcomes replay safely; unresolved builds are not retried and generic external-effect reconciliation or durable log retention is not claimed',
            'Local quiescence alone cannot release reservations; a separate terminal transaction is required and unresolved gaps are not automatically resumed',
            'Fresh-task and declared-nonsecret-source policies verify role/profile/provenance but are not publication authority, secret detection/redaction or hard kernel resource enforcement',
            'No completed workflow execution integration or full interpreter-library/stdlib qualification',
            'Environment registration/selection matching is passive metadata, not closure certification or execution authority; environment test fixtures are declared synthetic identities',
            'Plan inspection joins only known immutable context at a read cut; unresolved source/request/policy/approval/scope/input/resource premises never authorize execution',
            'Registered planning scope alone never authorizes execution; task worker requires durable admission, process registration and separate native plus typed permission',
            'Compile approval fixtures cover only their explicit source sets; no profile/performance/distribution/publication approvals or human review are inferred',
            'Source capture retains explicitly declared-nonsecret UTF-8 buffers; filesystem snapshot exclusion, secret detection/redaction, compiler correspondence, line/column and expansion-trace truth are not qualified',
            'No claim of complete Q01/Q02/Q20/Q21 or AT-F02 qualification',
            'Task completion replay/deduplication is implemented for the literal-task pilot; durable log/artifact retention and full workflow outcomes remain pending',
            'Timeout/owner-loss launches retain conservative invocation-wide barriers; no takeover reconciliation',
            'Sibling-forgery evidence uses two independent one-task workspace lanes, not general same-workspace multi-worker scheduling or credential sandboxing',
            'Explicit cleanup observes pidfd death, launcher reap and log EOF; unavailable observations are SHUTDOWN_UNRESOLVED, not successful cleanup',
            'No hard memory/process-count enforcement or approved target profile',
            'No external-effect reconciliation or release/distribution clearance',
             'No independent critical review; source is an explicitly dirty development snapshot']})
    print(json.dumps({'receipt':str(out.relative_to(ROOT)/'receipt.json'),'checks_passed':passed,'slice_complete':False}))
    return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
