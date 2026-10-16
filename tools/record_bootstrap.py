#!/usr/bin/env python3
"""Capture the LF-T001 development slice; never issue product PASS receipts."""
from __future__ import annotations

import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def execute(argv):
    result = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, timeout=180)
    return {'argv': argv, 'exit_code': result.returncode,
            'stdout': result.stdout, 'stderr': result.stderr}


def main():
    revision = execute(['git', 'rev-parse', 'HEAD'])['stdout'].strip()
    status = execute(['git', 'status', '--porcelain'])['stdout']
    if status:
        raise SystemExit('Commit the source first; this recorder requires a clean source tree.')
    out = ROOT / 'qualification/tasks/LF-T001' / revision[:12] / 'local-bootstrap'
    if out.exists():
        raise SystemExit('Evidence already exists; do not overwrite a prior receipt.')
    stamp = datetime.now(timezone.utc).isoformat()
    commands = [
        ['cargo', 'fmt', '--all', '--', '--check'],
        ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
        ['cargo', 'test', '--workspace', '--locked', '--offline'],
        [sys.executable, '-B', 'tools/project.py', 'test-tools'],
        [sys.executable, '-B', 'tools/project.py', 'test-baseline'],
        ['cargo', 'run', '--locked', '--offline', '-p', 'xtask', '--', 'baseline', '--python', sys.executable],
        [sys.executable, '-B', 'tools/project.py', 'verify'],
    ]
    results = [execute(command) for command in commands]
    ok = all(result['exit_code'] == 0 for result in results)
    files = execute(['git', 'ls-files', '-z'])['stdout'].split('\0')
    sources = {name: digest(ROOT / name) for name in sorted(files) if name}
    source_hash = hashlib.sha256(json.dumps(sources, sort_keys=True).encode()).hexdigest()
    out.mkdir(parents=True)

    def write(name, value):
        path = out / name
        path.write_text(json.dumps(value, indent=2) + '\n', encoding='utf-8')
        return {'path': path.relative_to(ROOT).as_posix(), 'sha256': digest(path),
                'size_bytes': path.stat().st_size}

    artifacts = [
        dict(write('observations.json', {'executed_at': stamp, 'commands': results}), role='observations'),
        dict(write('build-manifest.json', {
            'revision': revision, 'dirty_tree': status, 'source_sha256': source_hash,
            'files': sources, 'toolchains': [execute(['rustc', '--version', '--verbose']),
                                           execute(['cargo', '--version', '--verbose'])],
            'cargo_lock_sha256': digest(ROOT / 'Cargo.lock'),
            'binary_sha256': digest(ROOT / 'target/debug/xtask'),
            'third_party_cargo_dependencies': [],
        }), role='build_manifest'),
        dict(write('fixture-manifest.json', {
            'baseline_manifest_sha256': digest(ROOT / 'docs/baseline/MANIFEST.sha256'),
            'tests': 'tools/tests/test_bootstrap.py',
            'controls': ['corrupt authority bytes', 'duplicate requirement ID', 'unknown command'],
            'cleanup': 'TemporaryDirectory cleanup after each test; clean gate compares all input bytes before/after.',
            'initial_red': 'Before Cargo.toml existed, test_bootstrap.setUpClass failed: could not find Cargo.toml.',
            'initial_reference_result': {'tests': 83, 'passed': 80, 'skipped': 3, 'exit_code': 2,
                                         'reason': 'system Python lacks jsonschema'},
        }), role='fixture_manifest'),
        dict(write('profile-manifest.json', {
            'id': 'local-bootstrap', 'scope': 'E0_DEVELOPMENT_ONLY',
            'python': sys.version, 'executable': sys.executable, 'platform': platform.platform(),
            'dependencies': {name: importlib.metadata.version(name) for name in
                             ['attrs', 'jsonschema', 'jsonschema-specifications', 'referencing', 'rpds-py']},
            'dependency_lock_sha256': digest(ROOT / 'tools/requirements-dev.lock'),
            'approved_product_profile': False,
        }), role='profile_manifest'),
    ]
    cases = ['AT-F01', 'VT-ENG-001', 'VT-ENG-007', 'VT-ENG-009', 'VT-ENG-010',
             'VT-GOV-003', 'VT-GOV-005', 'VT-GOV-007']
    write('receipt.json', {
        'task_id': 'LF-T001', 'evidence_level': 'E0', 'slice_complete': ok,
        'product_qualification': 'NOT_RUN', 'source_revision': revision,
        'source_sha256': source_hash, 'profile': 'local-bootstrap', 'executed_at': stamp,
        'reviewer': 'OpenCode implementation agent; self-review only',
        'review_decision': 'Bootstrap slice accepted' if ok else 'Bootstrap slice failed',
        'implementation': 'Native development gate, preserved validators, single Git root and verified source import.',
        'raw_evidence': artifacts,
        'acceptance_dispositions': {case: {'verdict': 'NOT_RUN',
            'reason': 'LF-T001 provenance/baseline oracle passed only; full product procedure remains outstanding.'}
            for case in cases},
        'limitations': ['No workflow runtime', 'No supported-target, physical durability or release claim',
                        'Independent release review remains LF-T041',
                        'B04 repository absence resolved; unseen-history/target claims remain unqualified'],
    })
    print(out.relative_to(ROOT).as_posix() + '/receipt.json')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
