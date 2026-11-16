#!/usr/bin/env python3
"""Verify this handoff's bytes and coverage; never certify or modify RustFlow.
Run from anywhere. No network, subprocesses, imports of project code, or writes.
"""
from __future__ import annotations
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys

sys.dont_write_bytecode = True


def verify(root: Path) -> dict:
    root = root.resolve(strict=True)
    manifest = root / 'MANIFEST.sha256'
    if not manifest.is_file() or manifest.is_symlink():
        raise ValueError('Missing regular MANIFEST.sha256')
    expected: dict[str, str] = {}
    for line in manifest.read_text(encoding='utf-8').splitlines():
        if not line:
            continue
        match = re.fullmatch(r'([0-9a-f]{64})  (.+)', line)
        if match is None:
            raise ValueError('Malformed manifest line')
        digest, name = match.groups()
        rel = PurePosixPath(name)
        if rel.is_absolute() or '..' in rel.parts or '\\' in name or str(rel) != name:
            raise ValueError(f'Unsafe manifest path: {name}')
        if name in expected or name == 'MANIFEST.sha256':
            raise ValueError(f'Duplicate/self manifest entry: {name}')
        path = root / name
        if any(p.is_symlink() for p in (path, *path.parents) if p != root and p.is_relative_to(root)):
            raise ValueError(f'Symlink not allowed in package: {name}')
        if not path.is_file():
            raise ValueError(f'Missing file: {name}')
        with path.open('rb') as stream:
            actual = hashlib.file_digest(stream, 'sha256').hexdigest()
        if actual != digest:
            raise ValueError(f'Hash mismatch: {name}')
        expected[name] = digest
    if not expected:
        raise ValueError('Empty manifest')
    actual_paths = set()
    for path in root.rglob('*'):
        if path.is_symlink():
            raise ValueError(f'Unexpected symlink: {path.relative_to(root)}')
        if path.is_file() and path.name != 'MANIFEST.sha256':
            actual_paths.add(path.relative_to(root).as_posix())
    if actual_paths != set(expected):
        raise ValueError('Manifest coverage mismatch: ' + repr(sorted(actual_paths ^ set(expected))))
    findings = json.loads((root / '02_finding_disposition.json').read_text())
    ids = [f['id'] for f in findings]
    if len(ids) != 32 or set(ids) != {f'RF-A{i:02d}' for i in range(1, 33)}:
        raise ValueError('Original 32 finding IDs are not covered exactly once')
    if not all(f.get('proposed_existing_owners') and f.get('closure_test') for f in findings):
        raise ValueError('A finding lacks an owner or closure obligation')
    new = json.loads((root / 'new_readiness_findings.json').read_text())
    if [f['id'] for f in new] != ['R2-N01', 'R2-N02', 'R2-N03']:
        raise ValueError('New readiness findings are not covered')
    req = json.loads((root / 'requirements_disposition.json').read_text())
    if len(req) != 76 or len({r['id'] for r in req}) != 76:
        raise ValueError('Requirement disposition count/uniqueness mismatch')
    if Counter(r['kind'] for r in req) != Counter(requirement=24, workload=24, task=28):
        raise ValueError('Requirement/workload/task coverage mismatch')
    needed = ['README.md','START_HERE.html','03_OWNER_HANDOFF_PROCEDURE.md','04_RECOVERY_GATE.md',
              'templates/DECISION.md','templates/AGENTS.md','INSTALL_MAP.csv',
              'prompts/00_PAUSE_OLD_SESSION.md','prompts/01_NEW_SESSION_RECOVERY.md',
              'prompts/02_RESUME_DEVELOPMENT.md','prompts/03_LOOP_CONTINUATION.md']
    needed += [f'templates/scopes/{s}.md' for s in ('model','core','store','runtime','python','verification')]
    if any(name not in expected for name in needed):
        raise ValueError('Missing handoff component')
    inputs = json.loads((root / 'evidence/inputs.json').read_text())
    old_hash = inputs['RustFlow_Audit_2026-10-19(1).zip']['sha256']
    if expected['reference/PRIOR_AUDIT_REFERENCE_ONLY.zip'] != old_hash:
        raise ValueError('Historical audit was altered')
    return {'status':'PASS','scope':'PACKAGE_INTEGRITY_AND_HANDOFF_COVERAGE_ONLY',
            'manifest_files':len(expected),'original_findings':32,'new_readiness_findings':3,
            'requirement_workload_task_rows':76,'product_qualification':'NOT_RUN',
            'live_project_changes':'NONE_BY_THIS_TOOL'}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,default=Path(__file__).resolve().parents[1])
    args = parser.parse_args()
    try:
        print(json.dumps(verify(args.root),indent=2))
    except (ValueError, OSError, KeyError, TypeError) as error:
        print(json.dumps({'status':'FAIL','scope':'PACKAGE_ONLY','error':str(error)},indent=2),file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
