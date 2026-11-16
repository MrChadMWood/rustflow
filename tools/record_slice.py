#!/usr/bin/env python3
"""Capture implemented slice checks with exact source binding, not whole-case PASS."""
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

from dependencies import sha
from project import local_path

ROOT = Path(__file__).resolve().parents[1]
SLICE_TESTS = {'LF-T003': 'test_identity_cli.py', 'LF-T004': 'test_history_cli.py', 'LF-T005': 'test_store_cli.py',
               'LF-T006': 'crates/flow-runtime/tests/ipc.rs','LF-T007':'test_managed_output.py','LF-T008':'test_source_cli.py','LF-T009':'test_config_cli.py','LF-T010':'test_frontend_cli.py'}
GATE_BINARIES=('gated_command','python_bootstrap','trusted_builder','task_context','sibling_workers',
    'environment_registry','plan_context','source_capture','compile_approval','execution_policy')
GATE_PACKETS={'gate_boundaries':'RUSTFLOW_GATE_EVIDENCE','store_boundaries':'RUSTFLOW_TEST_EVIDENCE',
    'environment_metadata_boundaries':'RUSTFLOW_ENVIRONMENT_EVIDENCE','plan_context_boundaries':'RUSTFLOW_PLAN_EVIDENCE',
    'source_capture_boundaries':'RUSTFLOW_SOURCE_EVIDENCE','trusted_builder_boundaries':'RUSTFLOW_BUILDER_EVIDENCE',
    'execution_policy_boundaries':'RUSTFLOW_POLICY_EVIDENCE'}
GATE_INPUTS=('qualification/candidates/native-startup/workspace-inventory.json','docs/dependencies/native-policy.json',
    'profiles/candidates/builder-linux.json','profiles/candidates/gate-linux.json','contracts/namespace-helper.json',
    'contracts/python-bootstrap-interpreter.json','contracts/python-bootstrap-location.json','contracts/python-builder-interpreter.json',
    'tools/tests/test_gate.py','tools/tests/test_trusted_builder.py','crates/flow-runtime/tests/ipc.rs',
    'qualification/reviews/LF-T006/candidate-slice-review.md','qualification/reviews/LF-T006/frame-budget-review.md',
    'qualification/reviews/LF-T006/literal-task-frame-review.md','qualification/reviews/LF-T006/task-exit-audit.md')
GATE_REQUIRED_CASES={
    'test_no_body_before_committed_permission_then_literal_argv',
    'test_owner_death_in_spawn_registration_gap_never_runs_body',
    'test_owner_death_before_permission_never_runs_body',
    'test_owner_death_after_release_stops_entire_live_tree',
    'test_isolated_interpreter_skips_real_startup_hooks',
    'test_native_python_accept_is_not_task_permission_and_owner_loss_stops_worker',
    'test_real_sibling_forgery_cannot_complete_the_other_workers_task',
    'test_unobserved_log_quiescence_reports_unresolved_and_retains_reservation',
    'test_native_builder_partial_frame_budget_prevents_source_import',
    'test_literal_task_oversized_partial_header_rejects_without_waiting_for_body'}


def gate_packet_errors(packets,suite):
    errors=['MISSING_NATIVE_PACKET:'+name for name in GATE_PACKETS if name not in packets]
    if (not isinstance(suite,dict) or suite.get('status')!='PASS'
        or type(suite.get('tests_run')) is not int or suite['tests_run']<=0
        or any(type(suite.get(name)) is not int or suite[name]!=0 for name in ('failures','errors','skips'))):
        errors.append('NATIVE_SUITE_NOT_COMPLETE')
    cases=set()
    def collect(value):
        if isinstance(value,dict):
            if isinstance(value.get('case'),str):cases.add(value['case'].rsplit('.',1)[-1])
            for item in value.values():collect(item)
        elif isinstance(value,list):
            for item in value:collect(item)
    for packet in packets.values():collect(packet)
    errors.extend('MISSING_SLICE_ORACLE:'+name for name in sorted(GATE_REQUIRED_CASES-cases))
    return errors


def unexpected_entries(entries,allow_untracked_loop_state):
    # Deliberately retain the existing strict clean-source rule. In particular,
    # staged/tracked loop files are not exempted by the untracked-only option.
    return [entry for entry in entries if not (allow_untracked_loop_state and entry.startswith('?? .opencode/opencode-loop/'))]


def prepare_target(root):
    target=local_path(root,'target')
    target.mkdir(mode=0o700,exist_ok=True)
    return target


def gate_exit_recipe(revision):
    commands=[
        [sys.executable,'-B','tools/dependencies.py','check',GATE_INPUTS[0],'--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],
        ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','tools/project.py','test-tools'],
        [sys.executable,'-B','tools/project.py','test-baseline'],
        [sys.executable,'-B','tools/project.py','verify']]
    return {'profile_path':'profiles/candidates/builder-linux.json','inventory_path':GATE_INPUTS[0],
        'profile_name':'literal-task-linux-candidate','commands':commands,
        'out_path':f'qualification/tasks/LF-T006/{revision[:12]}/literal-task-linux-candidate',
        'required_binaries':list(GATE_BINARIES),'required_native_packets':list(GATE_PACKETS),
        'required_slice_oracles':sorted(GATE_REQUIRED_CASES)}


def gate_exit_readiness(revision,entries,allow_untracked_loop_state):
    plan=gate_exit_recipe(revision);references=[];errors=[]
    for name in GATE_INPUTS:
        path=local_path(ROOT,name)
        if not path.is_file():errors.append('MISSING_INPUT:'+name);continue
        references.append({'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size})
    if (ROOT/plan['out_path']).exists():errors.append('EXIT_EVIDENCE_ALREADY_EXISTS')
    unexpected=unexpected_entries(entries,allow_untracked_loop_state)
    return dict(plan,scope='TASK_EXIT_READINESS_ONLY',task_id='LF-T006',source_revision=revision,
        status='BLOCKED' if unexpected or errors else 'READY_TO_EXECUTE_CHECKS',
        task_exit_recorded=False,product_qualification=False,input_errors=errors,inputs=references,
        unexpected_tree_entries=unexpected[:32],unexpected_tree_entry_count=len(unexpected),
        tree_entries_truncated=len(unexpected)>32,
        unexpected_tree_entries_sha256=hashlib.sha256(json.dumps(unexpected,separators=(',',':')).encode()).hexdigest())


def archive_binary(binary, name='flow'):
    binary = local_path(ROOT, binary.relative_to(ROOT).as_posix())
    digest = sha(binary)
    destination = local_path(ROOT, f'qualification/raw/builds/{digest}/{name}')
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists():
        shutil.copyfile(binary, destination)
    if sha(destination) != digest:
        raise ValueError('Retained binary differs from its content identity')
    return {'path': destination.relative_to(ROOT).as_posix(), 'sha256': digest,
            'size_bytes': destination.stat().st_size}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('task', choices=SLICE_TESTS)
    parser.add_argument('--allow-untracked-loop-state', action='store_true',
                         help='record and exclude only untracked .opencode/opencode-loop/ state, never product changes')
    parser.add_argument('--task-exit',action='store_true',help='LF-T006 through LF-T010 complete candidate slice recipe; requires a clean source checkpoint')
    parser.add_argument('--plan',action='store_true',help='read-only --task-exit readiness, never execute tests or write a receipt')
    args = parser.parse_args()
    if args.task_exit and args.task not in ('LF-T006','LF-T007','LF-T008','LF-T009','LF-T010') or args.plan and not args.task_exit:
        parser.error('--task-exit applies only to LF-T006 through LF-T010; --plan requires --task-exit')
    if args.task=='LF-T007' and not args.task_exit:parser.error('LF-T007 requires --task-exit')
    if args.task=='LF-T008' and not args.task_exit:parser.error('LF-T008 requires --task-exit')
    if args.task=='LF-T009' and not args.task_exit:parser.error('LF-T009 requires --task-exit')
    if args.task=='LF-T009' and args.allow_untracked_loop_state:parser.error('LF-T009 requires a fully clean source including untracked harness state')
    if args.task=='LF-T010' and (not args.task_exit or args.allow_untracked_loop_state):parser.error('LF-T010 requires --task-exit and fully clean source, including harness state')
    revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    entries = subprocess.check_output(['git', 'status', '--porcelain', '-z', '--untracked-files=all'], cwd=ROOT).decode().split('\0')
    entries = [entry for entry in entries if entry]
    if args.task=='LF-T010':
        from frontend_exit import readiness
        plan=readiness(revision,entries)
        if args.plan or plan['status']=='BLOCKED':
            print(json.dumps(plan,indent=2));return 4 if plan['status']=='BLOCKED' else 0
        return subprocess.run([str(ROOT/'.venv-dev/bin/python'),'-B','tools/record_frontend_progress.py','--task-exit','--out',plan['out_path']],cwd=ROOT).returncode
    if args.task=='LF-T009':
        from config_exit import readiness
        plan=readiness(revision,entries)
        if args.plan or plan['status']=='BLOCKED':
            print(json.dumps(plan,indent=2));return 4 if plan['status']=='BLOCKED' else 0
        return subprocess.run([sys.executable,'-B','tools/record_config_progress.py','--bindings','--runtime-context','--secrets','--layered-config','--schema-defaults','--task-exit','--out',plan['out_path']],cwd=ROOT).returncode
    if args.task=='LF-T008':
        from authoring_exit import readiness
        plan=readiness(revision,entries,args.allow_untracked_loop_state)
        if args.plan or plan['status']=='BLOCKED':
            print(json.dumps(plan,indent=2));return 4 if plan['status']=='BLOCKED' else 0
        command=[sys.executable,'-B','tools/record_authoring_progress.py','--scope','source','--task-exit','--out',plan['out_path']]
        if args.allow_untracked_loop_state:command.append('--allow-untracked-loop-state')
        return subprocess.run(command,cwd=ROOT).returncode
    if args.task=='LF-T007':
        from artifact_exit import readiness,execute
        if args.plan:
            plan=readiness(revision,entries,args.allow_untracked_loop_state)
            print(json.dumps(plan,indent=2));return 4 if plan['status']=='BLOCKED' else 0
        return execute(revision,entries,args.allow_untracked_loop_state)
    if args.plan:
        plan=gate_exit_readiness(revision,entries,args.allow_untracked_loop_state)
        print(json.dumps(plan,indent=2));return 4 if plan['status']=='BLOCKED' else 0
    excluded = [entry for entry in entries if args.allow_untracked_loop_state and entry.startswith('?? .opencode/opencode-loop/')]
    if len(excluded) != len(entries):
        raise SystemExit('Commit product source first; unexpected tracked/untracked changes remain.')
    dirty = '\n'.join(entries)
    storage = args.task == 'LF-T005'
    gate_exit = args.task_exit
    partial = args.task == 'LF-T006' and not gate_exit
    profile_path = 'profiles/candidates/storage-linux.json' if storage else 'profiles/candidates/native-read.json'
    profile_name = 'linux-x86_64-btrfs-store' if storage else 'native-read-candidate'
    if partial:
        profile_path, profile_name = 'profiles/candidates/ipc-boundary.json', 'ipc-and-namespace-candidate'
    if gate_exit:
        recipe=gate_exit_recipe(revision);profile_path=recipe['profile_path'];profile_name=recipe['profile_name']
        readiness=gate_exit_readiness(revision,entries,args.allow_untracked_loop_state)
        if readiness['input_errors']:raise SystemExit('Task-exit inputs are not ready: '+', '.join(readiness['input_errors']))
    out = ROOT / ('qualification/progress' if partial else 'qualification/tasks') / args.task / revision[:12] / profile_name
    if out.exists():
        raise SystemExit('Refusing to overwrite prior evidence.')
    prepare_target(ROOT)
    # Preserve the previous observed local build before future compilation can
    # replace it; older receipts can locate these bytes by their recorded digest.
    if (ROOT / 'target/debug/flow').is_file():
        archive_binary(ROOT / 'target/debug/flow')
    env = {'PATH': os.environ['PATH'], 'HOME': os.environ['HOME'], 'CARGO_HOME': str(ROOT / '.cargo-home'),
           'CARGO_TARGET_DIR': str(ROOT / 'target'), 'TMPDIR': str(ROOT / 'target')}
    commands = [
        ['cargo', 'fmt', '--all', '--', '--check'],
        ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
        ['cargo', 'test', '--workspace', '--locked', '--offline'],
        (['cargo','test','--locked','--offline','-p','flow-runtime','--test','ipc'] if partial else
         [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', SLICE_TESTS[args.task], '-v']),
        [sys.executable, '-B', 'tools/project.py', 'test-tools'],
        [sys.executable, '-B', 'tools/project.py', 'test-baseline'],
        [sys.executable, '-B', 'tools/project.py', 'verify'],
    ]
    if storage:
        commands.insert(0, [sys.executable, '-B', 'tools/dependencies.py', 'check',
            'qualification/candidates/storage-inputs/workspace-inventory.json', '--manifest', 'Cargo.toml',
            '--policy', 'docs/dependencies/native-policy.json'])
    if partial:
        commands.insert(0,[sys.executable,'-B','tools/dependencies.py','check',
            'qualification/candidates/supervisor/workspace-inventory.json','--manifest','Cargo.toml',
             '--policy','docs/dependencies/native-policy.json'])
    if gate_exit:commands=recipe['commands']
    results = []
    test_artifacts = []
    with tempfile.TemporaryDirectory(prefix='slice-observations-', dir=ROOT / 'target') as temporary:
        env['CARGO_TARGET_DIR'] = str(Path(temporary) / 'clean-build')
        env['CARGO_INCREMENTAL'] = '0'
        if partial:
            commands.append([sys.executable,'-B','tools/probe_containment.py','--out',str(Path(temporary)/'containment.json')])
        for index, command in enumerate(commands):
            packet = Path(temporary) / f'{index}.json'
            command_env = dict(env, RUSTFLOW_TEST_EVIDENCE=str(packet))
            gate_packets={field:Path(temporary)/f'{index}-{field}.json' for field in GATE_PACKETS} if gate_exit else {}
            command_env.update({GATE_PACKETS[field]:str(path) for field,path in gate_packets.items()})
            result = subprocess.run(command, cwd=ROOT, env=command_env, capture_output=True, text=True,
                timeout=450 if command[-1]=='test-tools' else 180)
            observation = {'argv': command, 'exit_code': result.returncode, 'stdout': result.stdout, 'stderr': result.stderr}
            if packet.exists():
                observation['native_boundaries'] = json.loads(packet.read_text())
            elif storage and ('test_store_cli.py' in command or command[-1] == 'test-tools'):
                observation['exit_code'] = 2
                observation['evidence_error'] = 'Required native boundary observations missing'
            for field,path in gate_packets.items():
                if path.is_file():observation[field]=json.loads(path.read_text())
                elif command[-1]=='test-tools':
                    observation['exit_code']=2;observation.setdefault('evidence_errors',[]).append('Missing native packet: '+field)
            if gate_exit and command[-1]=='test-tools':
                try:suite=json.loads(result.stdout)
                except ValueError:suite=None
                failures=gate_packet_errors({key:observation[key] for key in GATE_PACKETS if key in observation},suite)
                if failures:observation['exit_code']=2;observation.setdefault('evidence_errors',[]).extend(failures)
            results.append(observation)
        if partial and (Path(temporary)/'containment.json').is_file():
            results[-1]['containment_candidate'] = json.loads((Path(temporary)/'containment.json').read_text())
        binary = Path(env['CARGO_TARGET_DIR']) / 'debug/flow'
        artifact = archive_binary(binary) if binary.is_file() else None
        if partial or gate_exit:
            for stem in ('ipc', 'worker'):
                matches = [path for path in (Path(env['CARGO_TARGET_DIR'])/'debug/deps').glob(stem+'-*')
                           if path.is_file() and not path.suffix and os.access(path,os.X_OK)]
                if len(matches) != 1:
                    raise ValueError('Expected one executed native test binary: ' + stem)
                test_artifacts.append(archive_binary(matches[0],stem+'-tests'))
        if gate_exit:
            for name in GATE_BINARIES:
                candidate=Path(env['CARGO_TARGET_DIR'])/'debug/examples'/name
                if not candidate.is_file():raise ValueError('Required executed native example missing: '+name)
                test_artifacts.append(archive_binary(candidate,name))
    final_entries = [entry for entry in subprocess.check_output(
        ['git', 'status', '--porcelain', '-z', '--untracked-files=all'], cwd=ROOT).decode().split('\0') if entry]
    source_errors = [entry for entry in final_entries if not (
        args.allow_untracked_loop_state and entry.startswith('?? .opencode/opencode-loop/'))]
    if subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip() != revision:
        source_errors.append('SOURCE_REVISION_CHANGED_DURING_QUALIFICATION')
    if artifact is None:
        source_errors.append('NATIVE_BINARY_MISSING')
    ok = not source_errors and all(result['exit_code'] == 0 for result in results)
    files = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')
    source = {name: sha(ROOT / name) for name in sorted(files) if name and not name.startswith('qualification/tasks/')}
    source_sha = hashlib.sha256(json.dumps(source, sort_keys=True).encode()).hexdigest()
    out.mkdir(parents=True)

    def write(name, body, role):
        path = out / name
        path.write_text(json.dumps(body, indent=2) + '\n')
        return {'path': path.relative_to(ROOT).as_posix(), 'sha256': sha(path), 'size_bytes': path.stat().st_size, 'role': role}

    raw = [
        write('observations.json', {'commands': results, 'source_errors': source_errors}, 'observations'),
        write('build-manifest.json', {'revision': revision, 'dirty_tree': dirty, 'source_sha256': source_sha,
            'excluded_untracked_loop_state': excluded, 'final_tree_state': final_entries,
            'tracked_product_source_clean': not source_errors,
            'build_environment': 'PATH, HOME, repository CARGO_HOME/TMPDIR; fresh CARGO_TARGET_DIR with CARGO_INCREMENTAL=0; no inherited overrides',
            'source_files': source, 'cargo_lock_sha256': sha(ROOT / 'Cargo.lock'),
            'binary_sha256': artifact['sha256'] if artifact else None, 'binary_artifact': artifact,
            'native_test_artifacts': test_artifacts,
            'cargo_home': '.cargo-home', 'clean_build': True,
            'rustc': subprocess.check_output(['rustc', '--version', '--verbose'], cwd=ROOT, env=env, text=True),
            'python': sys.version, 'host': platform.platform()}, 'build_manifest'),
        write('fixture-manifest.json', {'tests': SLICE_TESTS[args.task],
            'native_gate_test_surfaces':['tools/tests/test_gate.py','tools/tests/test_trusted_builder.py','tools/tests/test_python_bootstrap.py'] if gate_exit else None,
            'required_native_packets':list(GATE_PACKETS) if gate_exit else None,
             'worker_vectors_sha256': sha(ROOT / 'contracts/worker-vectors.json') if partial or gate_exit else None,
            'ipc_negative_fixture_overrides': {'deadline_ms':[30,35],'total_bytes':'one encoded frame'} if partial else None,
            'golden_sha256': sha(ROOT / 'contracts/identity-vectors.json'),
            'schema_provenance_sha256': sha(ROOT / 'contracts/provenance.json'),
             'initial_red': ('See LF-T006 candidate/frame/peer self-reviews: native gate and resolved frame-budget negative controls.' if gate_exit else
                            'cargo test -p flow-runtime --test ipc rejected the absent flow-runtime package before implementation.' if partial else
                            'See qualification/candidates/storage-inputs/development-failures.json' if storage else
                            'Before the implementation, Cargo rejected package flow-cli as nonexistent.' if args.task == 'LF-T003'
                            else 'Before implementation, history/capabilities returned UNSUPPORTED_COMMAND; five named boundary tests failed.'),
            'cleanup': 'Native process tests compare source bytes and exact directory contents; temporary directories cleaned.'}, 'fixture_manifest'),
        write('profile-manifest.json', {'path': profile_path,
            'sha256': sha(ROOT / profile_path), 'scope': 'CANDIDATE_UNQUALIFIED',
            'fault_model': 'Observed process termination and local filesystem operations only; no power-loss qualification',
            'runtime_platform_qualification': 'NOT_RUN'}, 'profile_manifest'),
    ]
    if gate_exit:
        for name in GATE_INPUTS:
            if name.startswith('qualification/reviews/'):
                data=(ROOT/name).read_bytes();retained=out/Path(name).name;retained.write_bytes(data)
                raw.append({'path':retained.relative_to(ROOT).as_posix(),'sha256':sha(retained),'size_bytes':len(data),'role':'supplement'})
    tasks = json.loads((ROOT / 'docs/baseline/supporting/work_item_contracts.json').read_text())['tasks']
    task = next(t for t in tasks if t['task_id'] == args.task)
    write('receipt.json', {'task_id': args.task, 'slice_complete': ok and not partial, 'checks_passed':ok,
        'scope': 'IPC_FOUNDATION_AND_CONTAINMENT_PROBE_ONLY' if partial else 'TASK_SLICE',
        'evidence_level': 'E2' if storage or gate_exit else 'E1',
        'source_revision': revision, 'source_sha256': source_sha, 'executed_at': datetime.now(timezone.utc).isoformat(),
        'reviewer': 'OpenCode implementation agent; self-review only',
        'review_decision': ('Partial progress; LF-T006 launch/lifecycle exit remains unmet' if partial else
                            'Slice accepted' if ok else 'Slice failed'), 'raw_evidence': raw,
        'product_qualification': 'PARTIAL_COMPONENT_ONLY',
        'acceptance_dispositions': {case: {'verdict': 'NOT_RUN',
            'reason': 'Slice boundary exercised; full frontend/runtime/target procedure and public freeze remain outstanding.'}
            for case in task['acceptance_ids']},
        'limitations': ['No complete workflow CLI/SDK or managed artifact lifecycle' if gate_exit else 'No workflow runtime', 'Candidate profile only; no approved platform or physical resource-enforcement claim',
                        'Worker takeover, complete hostile-store/VFS path-race qualification and sudden power-loss durability remain outstanding',
                        'No independent release review', 'Public format freeze remains LF-T013']}, 'supplement')
    print(out.relative_to(ROOT).as_posix() + '/receipt.json')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
