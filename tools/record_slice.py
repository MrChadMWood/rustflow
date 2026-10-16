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
               'LF-T006': 'crates/flow-runtime/tests/ipc.rs'}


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
    args = parser.parse_args()
    revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    entries = subprocess.check_output(['git', 'status', '--porcelain', '-z', '--untracked-files=all'], cwd=ROOT).decode().split('\0')
    entries = [entry for entry in entries if entry]
    excluded = [entry for entry in entries if args.allow_untracked_loop_state and entry.startswith('?? .opencode/opencode-loop/')]
    if len(excluded) != len(entries):
        raise SystemExit('Commit product source first; unexpected tracked/untracked changes remain.')
    dirty = '\n'.join(entries)
    storage = args.task == 'LF-T005'
    partial = args.task == 'LF-T006'
    profile_path = 'profiles/candidates/storage-linux.json' if storage else 'profiles/candidates/native-read.json'
    profile_name = 'linux-x86_64-btrfs-store' if storage else 'native-read-candidate'
    if partial:
        profile_path, profile_name = 'profiles/candidates/ipc-boundary.json', 'ipc-and-namespace-candidate'
    out = ROOT / ('qualification/progress' if partial else 'qualification/tasks') / args.task / revision[:12] / profile_name
    if out.exists():
        raise SystemExit('Refusing to overwrite prior evidence.')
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
            result = subprocess.run(command, cwd=ROOT, env=command_env, capture_output=True, text=True, timeout=180)
            observation = {'argv': command, 'exit_code': result.returncode, 'stdout': result.stdout, 'stderr': result.stderr}
            if packet.exists():
                observation['native_boundaries'] = json.loads(packet.read_text())
            elif storage and ('test_store_cli.py' in command or command[-1] == 'test-tools'):
                observation['exit_code'] = 2
                observation['evidence_error'] = 'Required native boundary observations missing'
            results.append(observation)
        if partial and (Path(temporary)/'containment.json').is_file():
            results[-1]['containment_candidate'] = json.loads((Path(temporary)/'containment.json').read_text())
        binary = Path(env['CARGO_TARGET_DIR']) / 'debug/flow'
        artifact = archive_binary(binary) if binary.is_file() else None
        if partial:
            for stem in ('ipc', 'worker'):
                matches = [path for path in (Path(env['CARGO_TARGET_DIR'])/'debug/deps').glob(stem+'-*')
                           if path.is_file() and not path.suffix and os.access(path,os.X_OK)]
                if len(matches) != 1:
                    raise ValueError('Expected one executed native test binary: ' + stem)
                test_artifacts.append(archive_binary(matches[0],stem+'-tests'))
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
            'worker_vectors_sha256': sha(ROOT / 'contracts/worker-vectors.json') if partial else None,
            'ipc_negative_fixture_overrides': {'deadline_ms':[30,35],'total_bytes':'one encoded frame'} if partial else None,
            'golden_sha256': sha(ROOT / 'contracts/identity-vectors.json'),
            'schema_provenance_sha256': sha(ROOT / 'contracts/provenance.json'),
            'initial_red': ('cargo test -p flow-runtime --test ipc rejected the absent flow-runtime package before implementation.' if partial else
                            'See qualification/candidates/storage-inputs/development-failures.json' if storage else
                            'Before the implementation, Cargo rejected package flow-cli as nonexistent.' if args.task == 'LF-T003'
                            else 'Before implementation, history/capabilities returned UNSUPPORTED_COMMAND; five named boundary tests failed.'),
            'cleanup': 'Native process tests compare source bytes and exact directory contents; temporary directories cleaned.'}, 'fixture_manifest'),
        write('profile-manifest.json', {'path': profile_path,
            'sha256': sha(ROOT / profile_path), 'scope': 'CANDIDATE_UNQUALIFIED',
            'fault_model': 'Observed process termination and local filesystem operations only; no power-loss qualification',
            'runtime_platform_qualification': 'NOT_RUN'}, 'profile_manifest'),
    ]
    tasks = json.loads((ROOT / 'docs/baseline/supporting/work_item_contracts.json').read_text())['tasks']
    task = next(t for t in tasks if t['task_id'] == args.task)
    write('receipt.json', {'task_id': args.task, 'slice_complete': ok and not partial, 'checks_passed':ok,
        'scope': 'IPC_FOUNDATION_AND_CONTAINMENT_PROBE_ONLY' if partial else 'TASK_SLICE',
        'evidence_level': 'E2' if storage else 'E1',
        'source_revision': revision, 'source_sha256': source_sha, 'executed_at': datetime.now(timezone.utc).isoformat(),
        'reviewer': 'OpenCode implementation agent; self-review only',
        'review_decision': ('Partial progress; LF-T006 launch/lifecycle exit remains unmet' if partial else
                            'Slice accepted' if ok else 'Slice failed'), 'raw_evidence': raw,
        'product_qualification': 'PARTIAL_COMPONENT_ONLY',
        'acceptance_dispositions': {case: {'verdict': 'NOT_RUN',
            'reason': 'Slice boundary exercised; full frontend/runtime/target procedure and public freeze remain outstanding.'}
            for case in task['acceptance_ids']},
        'limitations': ['No workflow runtime', 'Candidate profile only; no approved platform or physical resource-enforcement claim',
                        'Worker takeover, complete hostile-store/VFS path-race qualification and sudden power-loss durability remain outstanding',
                        'No independent release review', 'Public format freeze remains LF-T013']}, 'supplement')
    print(out.relative_to(ROOT).as_posix() + '/receipt.json')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
