#!/usr/bin/env python3
"""Run the reviewed LF-T002 candidate from a clean temporary target, offline."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile

from dependencies import incorporation_errors, linked_sqlite_errors, sha

ROOT = Path(__file__).resolve().parents[1]
CANDIDATE = ROOT / 'qualification/candidates/native-inputs'


def main():
    revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    dirty = subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT, text=True)
    if dirty:
        raise SystemExit('Commit source first; qualification requires a clean tree.')
    inventory_path = CANDIDATE / 'inventory-reviewed.json'
    report = json.loads(inventory_path.read_text())
    errors = incorporation_errors(report['packages'])
    if report['lock_sha256'] != sha(CANDIDATE / 'Cargo.lock'):
        errors.append('LOCK_CHANGED')
    policy_path = ROOT / 'docs/dependencies/native-policy.json'
    policy = json.loads(policy_path.read_text())
    source = None
    source_hashes = {}
    for package in report['packages']:
        name, version = package['name'], package['version']
        matches = list((ROOT / '.cargo-home/registry/src').glob(f'*/{name}-{version}'))
        if len(matches) != 1:
            errors.append('SOURCE_MISSING: ' + name)
            continue
        base = matches[0]
        archive = ROOT / '.cargo-home/registry/cache' / base.parent.name / f'{name}-{version}.crate'
        if sha(archive) != package['sha256']:
            errors.append('SOURCE_ARCHIVE_CHANGED: ' + name)
        # Registry extraction is not guaranteed to contain the vendoring-only
        # .cargo-checksum.json file. Compare to the actual locked crate archive.
        with tarfile.open(archive, 'r:gz') as bundle:
            for member in bundle:
                if member.isdir():
                    continue
                relative = Path(member.name)
                if (not member.isfile() or relative.is_absolute() or '..' in relative.parts
                        or relative.parts[0] != f'{name}-{version}'):
                    errors.append('UNSUPPORTED_SOURCE_MEMBER: ' + member.name)
                    continue
                file = base.joinpath(*relative.parts[1:])
                with bundle.extractfile(member) as stream:
                    expected = hashlib.file_digest(stream, 'sha256').hexdigest()
                if file.is_symlink() or sha(file) != expected:
                    errors.append('SOURCE_FILE_CHANGED: ' + member.name)
        if package['license'] not in policy['licenses']:
            errors.append('LICENSE_POLICY_CHANGED: ' + name)
        for filename, digest in package['build_scripts'].items():
            if (sha(base / filename) != digest or
                    policy['build_scripts'].get(f'{name}@{version}', {}).get(filename) != digest):
                errors.append('BUILD_SCRIPT_CHANGED: ' + name)
        if name == 'libsqlite3-sys':
            header = base / 'sqlite3/sqlite3.h'
            source = re.search(r'#define SQLITE_SOURCE_ID\s+"([^"]+)"', header.read_text())[1]
            source_hashes = {p: sha(base / 'sqlite3' / p) for p in ['sqlite3.c', 'sqlite3.h']}
    if errors:
        raise SystemExit('\n'.join(errors))

    out = ROOT / 'qualification/tasks/LF-T002' / revision[:12] / 'linux-x86_64-inputs'
    if out.exists():
        raise SystemExit('Refusing to overwrite previous qualification')
    results = []
    # Restrict build variables so bundled SQLite cannot silently become a system
    # library and ambient RUSTFLAGS cannot turn a host build into a release claim.
    env = {'PATH': os.environ['PATH'], 'HOME': os.environ['HOME'],
           'CARGO_HOME': str(ROOT / '.cargo-home')}
    with tempfile.TemporaryDirectory(prefix='inputs-', dir=ROOT / 'target') as temp:
        env['CARGO_TARGET_DIR'] = temp

        def run(argv):
            result = subprocess.run(argv, cwd=ROOT, env=env, capture_output=True, text=True, timeout=180)
            results.append({'argv': argv, 'exit_code': result.returncode,
                            'stdout': result.stdout, 'stderr': result.stderr})
            return result

        manifest_args = ['--manifest-path', str(CANDIDATE / 'Cargo.toml')]
        run(['cargo', 'fmt', *manifest_args, '--', '--check'])
        run(['cargo', 'clippy', '--locked', '--offline', *manifest_args, '--', '-D', 'warnings'])
        probe = run(['cargo', 'run', '--locked', '--offline', *manifest_args])
        observation = json.loads(probe.stdout) if probe.returncode == 0 else {}
        observation['expected_source_id'] = source
        errors.extend(linked_sqlite_errors(observation))
        run([sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_dependencies.py', '-v'])
        run(['rustc', '--version', '--verbose'])
        run(['cargo', '--version', '--verbose'])
        run(['cc', '--version'])
        run(['ld', '--version'])
        binary = Path(temp) / 'debug/rustflow-native-input-probe'
        binary_hash = sha(binary) if binary.is_file() else None
    ok = not errors and all(r['exit_code'] == 0 for r in results)
    out.mkdir(parents=True)

    def write(name, data, role):
        path = out / name
        path.write_text(json.dumps(data, indent=2) + '\n')
        return {'path': path.relative_to(ROOT).as_posix(), 'sha256': sha(path),
                'size_bytes': path.stat().st_size, 'role': role}

    raw = [
        write('observations.json', {'commands': results, 'linked_sqlite': observation,
                                    'errors': errors, 'temporary_target_removed': not Path(temp).exists()}, 'observations'),
        write('build-manifest.json', {'source_revision': revision, 'dirty_tree': dirty,
            'lock_sha256': sha(CANDIDATE / 'Cargo.lock'), 'inventory_sha256': sha(inventory_path),
            'policy_sha256': sha(policy_path), 'sqlite_source_hashes': source_hashes,
            'binary_sha256': binary_hash, 'network': 'Cargo --offline; reviewed build scripts; no OS network-denial claim',
            'build_environment': {'PATH': 'inherited tool search path', 'HOME': 'existing user home',
                                  'CARGO_HOME': '.cargo-home', 'CARGO_TARGET_DIR': 'fresh temporary target'},
            'rustflags': [], 'native_flags': 'Selected libsqlite3-sys bundled build defaults; see compile options'}, 'build_manifest'),
        write('fixture-manifest.json', {'probe': 'qualification/candidates/native-inputs/src/main.rs',
            'probe_sha256': sha(CANDIDATE / 'src/main.rs'), 'negative_controls': 'tools/tests/test_dependencies.py',
            'failed_candidate': 'qualification/candidates/native-inputs/failed-build.json',
            'initial_gate_failure': 'qualification/candidates/native-inputs/inventory-initial.json'}, 'fixture_manifest'),
        write('profile-manifest.json', {'profile': 'linux-x86_64-inputs',
            'target': 'x86_64-unknown-linux-gnu', 'scope': 'INTERNAL_CANDIDATE_BUILD_ONLY',
            'review': 'docs/dependencies/native-review.md', 'approved_product_profile': False,
            'wal_qualification': 'NOT_RUN', 'distribution_clearance': 'NOT_RUN'}, 'profile_manifest'),
    ]
    receipt = {'task_id': 'LF-T002', 'slice_complete': ok, 'evidence_level': 'E1',
        'product_qualification': 'NOT_RUN', 'source_revision': revision,
        'executed_at': datetime.now(timezone.utc).isoformat(), 'raw_evidence': raw,
        'reviewer': 'OpenCode implementation agent; self-review only',
        'review_decision': 'Candidate input slice accepted' if ok else 'Candidate input slice failed',
        'incorporation_scope': 'Only the exact reviewed source/feature set for internal implementation; changed inputs require requalification.',
        'acceptance_dispositions': {case: {'verdict': 'NOT_RUN', 'reason': 'Candidate input slice only; full release/integration criterion not executed.'}
                                   for case in ['Q31', 'VT-ENG-003', 'VT-ENG-004', 'VT-ENG-006', 'VT-INT-007', 'VT-SEC-014', 'VT-VER-009']},
        'limitations': ['No public ownership/distribution/name clearance', 'No WAL or platform support qualification',
                        'No full transitive unsafe-code audit; inventory is lexical',
                        'Advisory results are the dated OSV response, not a guarantee of vulnerability absence']}
    write('receipt.json', receipt, 'supplement')
    print(out.relative_to(ROOT).as_posix() + '/receipt.json')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
