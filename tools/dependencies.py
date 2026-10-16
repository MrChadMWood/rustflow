#!/usr/bin/env python3
"""Explicit online inventory and offline fail-closed incorporation checks (LF-T002).

Inventory resolves no packages and executes no dependency build scripts. It uses
the fetched, locked candidate graph and records OSV's version-specific response.
The policy is a separate reviewed input; absence is never authorization.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def incorporation_errors(packages):
    errors, seen = [], set()
    if not packages:
        return ['EMPTY_INVENTORY']
    for package in packages:
        key = (package.get('name'), package.get('version'))
        if not all(isinstance(value, str) and value.strip() for value in key) or key in seen:
            errors.append('PACKAGE_IDENTITY: ' + repr(key))
        seen.add(key)
        if not re.fullmatch('[0-9a-f]{64}', package.get('sha256', '')) or not package.get('source_url', '').startswith('https://'):
            errors.append('SOURCE_UNVERIFIED: ' + repr(key))
        if not package.get('license') or package.get('license_decision') != 'ALLOW_INTERNAL_BUILD':
            errors.append('LICENSE_UNREVIEWED: ' + repr(key))
        if package.get('advisory_status') != 'REVIEWED_NO_KNOWN_FINDINGS' or not package.get('advisory_source'):
            errors.append('ADVISORY_UNRESOLVED: ' + repr(key))
        if package.get('build_scripts_reviewed') is not True:
            errors.append('BUILD_SCRIPT_UNREVIEWED: ' + repr(key))
    return errors


def linked_sqlite_errors(record):
    errors = []
    if not re.fullmatch(r'3\.\d+\.\d+', record.get('sqlite_version', '')):
        errors.append('LINKED_VERSION_MISSING')
    source = record.get('sqlite_source_id', '')
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} [0-9a-f]{64}', source):
        errors.append('LINKED_SOURCE_MISSING')
    if not record.get('expected_source_id') or source != record['expected_source_id']:
        errors.append('LINKED_SOURCE_MISMATCH')
    if not record.get('sqlite_compile_options'):
        errors.append('LINKED_OPTIONS_MISSING')
    return errors


def inventory(manifest, policy):
    env = dict(os.environ, CARGO_HOME=str(ROOT / '.cargo-home'))
    command = ['cargo', 'metadata', '--locked', '--offline', '--format-version', '1',
               '--manifest-path', str(manifest)]
    metadata_raw = subprocess.check_output(command, cwd=ROOT, env=env)
    metadata = json.loads(metadata_raw)
    lock = tomllib.loads(manifest.with_name('Cargo.lock').read_text())
    checksums = {(p['name'], p['version']): p['checksum'] for p in lock['package'] if 'checksum' in p}
    features = {n['id']: n['features'] for n in metadata['resolve']['nodes']}
    packages = []
    for package in metadata['packages']:
        if not package['source']:
            continue
        name, version = package['name'], package['version']
        base = Path(package['manifest_path']).parent
        archive = ROOT / '.cargo-home/registry/cache' / base.parent.name / f'{name}-{version}.crate'
        digest = sha(archive)
        if digest != checksums[(name, version)]:
            raise ValueError('Downloaded crate differs from lock: ' + name)
        scripts = {Path(t['src_path']).relative_to(base).as_posix(): sha(Path(t['src_path']))
                   for t in package['targets'] if 'custom-build' in t['kind']}
        script_review = policy.get('build_scripts', {}).get(f'{name}@{version}')
        licenses = {p.relative_to(base).as_posix(): sha(p) for p in base.rglob('*')
                    if p.is_file() and any(word in p.name.lower() for word in ('license', 'copying', 'notice'))}
        # A lexical inventory is a review aid, not a proof of reachable unsafe code.
        unsafe_files = {p.relative_to(base).as_posix(): len(re.findall(rb'\bunsafe\b', p.read_bytes()))
                        for p in base.rglob('*.rs') if b'unsafe' in p.read_bytes()}
        packages.append({
            'name': name, 'version': version, 'source_url': f'https://static.crates.io/crates/{name}/{name}-{version}.crate',
            'sha256': digest, 'repository': package['repository'], 'license': package['license'],
            'license_files': licenses,
            'license_decision': 'ALLOW_INTERNAL_BUILD' if licenses and package['license'] in policy.get('licenses', []) else 'REVIEW_REQUIRED',
            'enabled_features': features.get(package['id'], []), 'build_scripts': scripts,
            'build_scripts_reviewed': not scripts or script_review == scripts,
            'unsafe_token_counts_by_file': unsafe_files,
            'advisory_source': 'https://api.osv.dev/v1/querybatch', 'advisory_status': 'UNKNOWN',
        })
    query = {'queries': [{'package': {'ecosystem': 'crates.io', 'name': p['name']},
                          'version': p['version']} for p in packages]}
    request = urllib.request.Request('https://api.osv.dev/v1/querybatch',
                                     data=json.dumps(query).encode(),
                                     headers={'Content-Type': 'application/json'}, method='POST')
    advisory_error = None
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            raw = response.read(4 * 1024 * 1024 + 1)
        if len(raw) > 4 * 1024 * 1024:
            raise ValueError('OSV response exceeds development bound')
        advisory = json.loads(raw)
        if len(advisory['results']) != len(packages):
            raise ValueError('OSV result count mismatch')
        for package, result in zip(packages, advisory['results']):
            package['advisories'] = result.get('vulns', [])
            package['advisory_status'] = 'FINDINGS_REQUIRE_REVIEW' if package['advisories'] else 'REVIEWED_NO_KNOWN_FINDINGS'
    except (OSError, ValueError, KeyError) as exc:
        advisory = None
        advisory_error = str(exc)
    return {'scope': 'CANDIDATE_INPUTS_ONLY', 'executed_at': datetime.now(timezone.utc).isoformat(),
            'metadata_command': command, 'metadata_sha256': hashlib.sha256(metadata_raw).hexdigest(),
            'lock_sha256': sha(manifest.with_name('Cargo.lock')), 'packages': packages,
            'advisory_response': advisory, 'advisory_error': advisory_error,
            'errors': incorporation_errors(packages), 'product_qualification': 'NOT_RUN'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    collect = sub.add_parser('inventory')
    collect.add_argument('--manifest', type=Path, required=True)
    collect.add_argument('--policy', type=Path, required=True)
    collect.add_argument('--out', type=Path, required=True)
    check = sub.add_parser('check')
    check.add_argument('inventory', type=Path)
    args = parser.parse_args()
    if args.command == 'inventory':
        if args.out.exists():
            raise SystemExit('Refusing to overwrite prior candidate evidence')
        report = inventory(args.manifest.resolve(), json.loads(args.policy.read_text()))
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps({'packages': len(report['packages']), 'errors': report['errors'],
                          'advisory_error': report['advisory_error'], 'out': str(args.out)}, indent=2))
        return 1 if report['errors'] else 0
    report = json.loads(args.inventory.read_text())
    errors = incorporation_errors(report['packages'])
    print(json.dumps({'errors': errors, 'status': 'BLOCKED' if errors else 'ELIGIBLE_FOR_REVIEWED_INTERNAL_BUILD'}, indent=2))
    return 1 if errors else 0


if __name__ == '__main__':
    raise SystemExit(main())
