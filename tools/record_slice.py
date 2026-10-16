#!/usr/bin/env python3
"""Capture implemented slice checks with exact source binding, not whole-case PASS."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

from dependencies import sha

ROOT = Path(__file__).resolve().parents[1]
SLICE_TESTS = {'LF-T003': 'test_identity_cli.py', 'LF-T004': 'test_history_cli.py'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('task', choices=SLICE_TESTS)
    args = parser.parse_args()
    revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    dirty = subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT, text=True)
    if dirty:
        raise SystemExit('Commit source first; this recorder requires a clean tree.')
    out = ROOT / 'qualification/tasks' / args.task / revision[:12] / 'native-read-candidate'
    if out.exists():
        raise SystemExit('Refusing to overwrite prior evidence.')
    env = dict(os.environ, CARGO_HOME=str(ROOT / '.cargo-home'))
    commands = [
        ['cargo', 'fmt', '--all', '--', '--check'],
        ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
        ['cargo', 'test', '--workspace', '--locked', '--offline'],
        [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', SLICE_TESTS[args.task], '-v'],
        [sys.executable, '-B', 'tools/project.py', 'test-tools'],
        [sys.executable, '-B', 'tools/project.py', 'test-baseline'],
        [sys.executable, '-B', 'tools/project.py', 'verify'],
    ]
    results = []
    for command in commands:
        result = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True, timeout=180)
        results.append({'argv': command, 'exit_code': result.returncode, 'stdout': result.stdout, 'stderr': result.stderr})
    ok = all(result['exit_code'] == 0 for result in results)
    files = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')
    source = {name: sha(ROOT / name) for name in sorted(files) if name and not name.startswith('qualification/tasks/')}
    source_sha = hashlib.sha256(json.dumps(source, sort_keys=True).encode()).hexdigest()
    out.mkdir(parents=True)

    def write(name, body, role):
        path = out / name
        path.write_text(json.dumps(body, indent=2) + '\n')
        return {'path': path.relative_to(ROOT).as_posix(), 'sha256': sha(path), 'size_bytes': path.stat().st_size, 'role': role}

    raw = [
        write('observations.json', {'commands': results}, 'observations'),
        write('build-manifest.json', {'revision': revision, 'dirty_tree': dirty, 'source_sha256': source_sha,
            'source_files': source, 'cargo_lock_sha256': sha(ROOT / 'Cargo.lock'),
            'binary_sha256': sha(ROOT / 'target/debug/flow'), 'cargo_home': '.cargo-home',
            'rustc': subprocess.check_output(['rustc', '--version', '--verbose'], text=True),
            'python': sys.version, 'host': platform.platform()}, 'build_manifest'),
        write('fixture-manifest.json', {'tests': SLICE_TESTS[args.task],
            'golden_sha256': sha(ROOT / 'contracts/identity-vectors.json'),
            'schema_provenance_sha256': sha(ROOT / 'contracts/provenance.json'),
            'initial_red': ('Before the implementation, Cargo rejected package flow-cli as nonexistent.' if args.task == 'LF-T003'
                            else 'Before implementation, history/capabilities returned UNSUPPORTED_COMMAND; five named boundary tests failed.'),
            'cleanup': 'Native process tests compare source bytes and exact directory contents; temporary directories cleaned.'}, 'fixture_manifest'),
        write('profile-manifest.json', {'path': 'profiles/candidates/native-read.json',
            'sha256': sha(ROOT / 'profiles/candidates/native-read.json'), 'scope': 'CANDIDATE_UNQUALIFIED',
            'runtime_platform_qualification': 'NOT_RUN'}, 'profile_manifest'),
    ]
    tasks = json.loads((ROOT / 'docs/baseline/supporting/work_item_contracts.json').read_text())['tasks']
    task = next(t for t in tasks if t['task_id'] == args.task)
    write('receipt.json', {'task_id': args.task, 'slice_complete': ok, 'evidence_level': 'E1',
        'source_revision': revision, 'source_sha256': source_sha, 'executed_at': datetime.now(timezone.utc).isoformat(),
        'reviewer': 'OpenCode implementation agent; self-review only',
        'review_decision': 'Slice accepted' if ok else 'Slice failed', 'raw_evidence': raw,
        'product_qualification': 'PARTIAL_COMPONENT_ONLY',
        'acceptance_dispositions': {case: {'verdict': 'NOT_RUN',
            'reason': 'Slice boundary exercised; full frontend/runtime/target procedure and public freeze remain outstanding.'}
            for case in task['acceptance_ids']},
        'limitations': ['No workflow runtime', 'Candidate profile only; no approved platform or physical resource-enforcement claim',
                        'No independent release review', 'Public format freeze remains LF-T013']}, 'supplement')
    print(out.relative_to(ROOT).as_posix() + '/receipt.json')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
