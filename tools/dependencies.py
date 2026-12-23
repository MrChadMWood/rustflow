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
import tarfile
import tomllib
import urllib.request
import external_sources

ROOT = Path(__file__).resolve().parents[1]


def cargo_home():
    """The Cargo home whose registry cache holds the locked crates (offline)."""
    return Path(os.environ.get('CARGO_HOME') or Path.home() / '.cargo')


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


def verify_local_sources(report, policy, manifest):
    """Bind offline eligibility to current locks/features and actual extracted bytes."""
    errors = incorporation_errors(report['packages'])
    if report['lock_sha256'] != sha(manifest.with_name('Cargo.lock')):
        errors.append('LOCK_CHANGED')
    metadata = json.loads(subprocess.check_output(['cargo', 'metadata', '--locked', '--offline',
        '--format-version', '1', '--manifest-path', str(manifest)], cwd=ROOT))
    nodes = {node['id']: node['features'] for node in metadata['resolve']['nodes']}
    packages = {}
    for item in metadata['packages']:
        entry=external_sources.external_entry(item,policy,ROOT)
        if item['source'] or entry:packages[(item['name'],item['version'])]=item
        elif not external_sources.owned(item,metadata,manifest,ROOT):errors.append('UNREVIEWED_PATH_PACKAGE:'+item['name'])
    if set(packages) != {(p['name'], p['version']) for p in report['packages']}:
        errors.append('DEPENDENCY_GRAPH_CHANGED')
    for package in report['packages']:
        name, version = package['name'], package['version']
        actual = packages.get((name, version))
        if not actual:
            continue
        if sorted(nodes[actual['id']]) != sorted(package['enabled_features']):
            errors.append('FEATURES_CHANGED: ' + name)
        base = Path(actual['manifest_path']).parent
        local=external_sources.external_entry(actual,policy,ROOT)
        if local:
            proof,archive=external_sources.inspect(local,ROOT)
            if package['sha256']!=sha(archive):errors.append('EXTERNAL_ARCHIVE_BINDING_CHANGED:'+name)
            if package['license']!=actual['license']:errors.append('EXTERNAL_LICENSE_IDENTITY_CHANGED:'+name)
            scripts={Path(t['src_path']).relative_to(base).as_posix():sha(Path(t['src_path'])) for t in actual['targets'] if 'custom-build' in t['kind']}
            if scripts!=package['build_scripts']:errors.append('EXTERNAL_BUILD_SCRIPT_SET_CHANGED:'+name)
            if package.get('local_modification',{}).get('provenance_sha256')!=local['provenance_sha256']:errors.append('EXTERNAL_INVENTORY_BINDING_CHANGED:'+name)
            errors.extend(external_sources.verify(actual,local,ROOT))
            if package['license'] not in policy['licenses']:errors.append('LICENSE_POLICY_CHANGED:'+name)
            for path,digest in package['build_scripts'].items():
                if policy['build_scripts'].get(f'{name}@{version}',{}).get(path)!=digest:errors.append('BUILD_SCRIPT_POLICY_CHANGED:'+name)
            continue
        # Never traverse a substituted cache directory or source symlink.
        current = ROOT
        for part in base.relative_to(ROOT).parts:
            current /= part
            if current.is_symlink():
                raise ValueError('SOURCE_SYMLINK: ' + name)
        archive = cargo_home() / 'registry/cache' / base.parent.name / f'{name}-{version}.crate'
        if sha(archive) != package['sha256']:
            errors.append('SOURCE_ARCHIVE_CHANGED: ' + name)
            continue
        members = set()
        with tarfile.open(archive, 'r:gz') as bundle:
            for member in bundle:
                if member.isdir():
                    continue
                path = Path(member.name)
                if not member.isfile() or path.is_absolute() or '..' in path.parts or path.parts[0] != f'{name}-{version}':
                    errors.append('SOURCE_MEMBER_UNSAFE: ' + name)
                    continue
                relative = Path(*path.parts[1:])
                members.add(relative.as_posix())
                current = base
                for part in relative.parts:
                    current /= part
                    if current.is_symlink():
                        raise ValueError('SOURCE_SYMLINK: ' + member.name)
                with bundle.extractfile(member) as stream:
                    expected = hashlib.file_digest(stream, 'sha256').hexdigest()
                if not current.is_file() or sha(current) != expected:
                    errors.append('SOURCE_FILE_CHANGED: ' + member.name)
        actual_files = {p.relative_to(base).as_posix() for p in base.rglob('*') if p.is_file()}
        if actual_files - members - {'.cargo-ok', '.cargo-checksum.json'}:
            errors.append('SOURCE_EXTRA_FILES: ' + name)
        if package['license'] not in policy['licenses']:
            errors.append('LICENSE_POLICY_CHANGED: ' + name)
        for path, digest in package['build_scripts'].items():
            if policy['build_scripts'].get(f'{name}@{version}', {}).get(path) != digest:
                errors.append('BUILD_SCRIPT_POLICY_CHANGED: ' + name)
    return errors


def inventory(manifest, policy):
    command = ['cargo', 'metadata', '--locked', '--offline', '--format-version', '1',
               '--manifest-path', str(manifest)]
    metadata_raw = subprocess.check_output(command, cwd=ROOT)
    metadata = json.loads(metadata_raw)
    lock = tomllib.loads(manifest.with_name('Cargo.lock').read_text())
    checksums = {(p['name'], p['version']): p['checksum'] for p in lock['package'] if 'checksum' in p}
    features = {n['id']: n['features'] for n in metadata['resolve']['nodes']}
    packages = []
    for package in metadata['packages']:
        local=external_sources.external_entry(package,policy,ROOT)
        if not package['source'] and not local:
            if not external_sources.owned(package,metadata,manifest,ROOT):raise ValueError('UNREVIEWED_PATH_PACKAGE:'+package['name'])
            continue
        name, version = package['name'], package['version']
        base = Path(package['manifest_path']).parent
        if local:
            proof,archive=external_sources.inspect(local,ROOT)
            errors=external_sources.verify(package,local,ROOT)
            if errors:raise ValueError(repr(errors))
        else:archive = cargo_home() / 'registry/cache' / base.parent.name / f'{name}-{version}.crate'
        digest = sha(archive)
        if digest != (proof['upstream_archive_sha256'] if local else checksums[(name, version)]):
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
        if local:packages[-1]['local_modification']=dict(variant=proof['variant'],classification='MODIFIED_EXTERNAL_SOURCE_NOT_OWNED',provenance=local['provenance'],provenance_sha256=local['provenance_sha256'],patch=local['patch'],patch_sha256=local['patch_sha256'],advisory_scope='Exact upstream version observation plus separately reviewed local delta; not absence-of-bugs or release clearance')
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
    check.add_argument('--manifest', type=Path)
    check.add_argument('--policy', type=Path)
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
    if args.manifest or args.policy:
        if not (args.manifest and args.policy):
            raise SystemExit('--manifest and --policy are required together for source verification')
        errors = verify_local_sources(report, json.loads(args.policy.read_text()), args.manifest.resolve())
    print(json.dumps({'errors': errors, 'status': 'BLOCKED' if errors else 'ELIGIBLE_FOR_REVIEWED_INTERNAL_BUILD'}, indent=2))
    return 1 if errors else 0


if __name__ == '__main__':
    raise SystemExit(main())
