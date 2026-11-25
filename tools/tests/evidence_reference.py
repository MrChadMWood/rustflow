#!/usr/bin/env python3
"""Validate local evidence structure and joins, not the truth of observations.

Requires jsonschema from requirements.txt. The directory being checked is a
trusted local snapshot, not an adversarial concurrently writable filesystem.
No project code, serialized Python object or external URI is evaluated.
"""
from __future__ import annotations
import hashlib, json
from pathlib import Path, PurePosixPath
from typing import Any
from jsonschema import Draft202012Validator, FormatChecker

HERE = Path(__file__).resolve().parent
SCHEMA = json.loads((HERE.parents[1] / 'schemas/qualification-record.schema.json').read_text())
VALIDATOR = Draft202012Validator(SCHEMA, format_checker=FormatChecker())


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def safe_path(root: Path, value: str) -> Path:
    p = PurePosixPath(value)
    if p.is_absolute() or '\\' in value or ':' in value or '..' in p.parts or value in ('', '.'):
        raise ValueError('unsafe evidence path')
    root = root.resolve()
    path = root.joinpath(*p.parts)
    if not path.resolve().is_relative_to(root):
        raise ValueError('evidence path escapes root')
    cursor = root
    for part in p.parts:
        cursor = cursor / part
        if cursor.is_symlink():
            raise ValueError('symlink evidence path is not accepted')
    if not path.is_file():
        raise ValueError('missing regular evidence file')
    return path


def validate_record(record: Any, rows: list[dict[str, str]], root: Path,
                    *, qualification: bool = True) -> list[str]:
    errors = [f'schema:{list(e.path)}:{e.message}' for e in VALIDATOR.iter_errors(record)]
    if errors:
        return errors
    by_id = {r['requirement_id']: r for r in rows}
    req = by_id.get(record['requirement_id'])
    if req is None or req['priority'] != 'MANDATORY':
        return ['requirement is unknown, proposed or retired, not active']
    for field, expected in [('verification_case', req['verification_case']),
                            ('method', req['verification_method']),
                            ('expected', req['pass_criterion'])]:
        if record[field] != expected:
            errors.append(f'{field} does not match the active registry')
    if qualification and (record['evidence_level'] == 'E0' or record['synthetic']):
        errors.append('E0/synthetic evidence cannot qualify the product')
    if record['verdict'] == 'NOT_APPLICABLE' and req['scope'] == 'R1':
        errors.append('unconditional R1 requirement cannot be waived as NOT_APPLICABLE')
    paths: set[str] = set()
    roles: dict[str, list[dict[str, Any]]] = {}
    for entry in record['raw_evidence']:
        if entry['path'] in paths:
            errors.append('duplicate raw evidence path')
        paths.add(entry['path'])
        roles.setdefault(entry['role'], []).append(entry)
        try:
            path = safe_path(root, entry['path'])
            if path.stat().st_size != entry['size_bytes']:
                errors.append(f'size mismatch:{entry["path"]}')
            if digest(path) != entry['sha256']:
                errors.append(f'digest mismatch:{entry["path"]}')
            if entry['role'] in ('build_manifest', 'profile_manifest', 'fixture_manifest'):
                if path.stat().st_size > 1024 * 1024:
                    raise ValueError('manifest exceeds checker limit')
                data = json.loads(path.read_text())
                if not isinstance(data, dict):
                    raise ValueError('identity manifest must be an object')
                if qualification and data.get('synthetic') is True:
                    errors.append('synthetic raw manifest cannot qualify product')
                expected = {
                    'build_manifest': {'build_identity': record['build_identity'], 'source_sha256': record['source_sha256']},
                    'profile_manifest': {'profile': record['profile']},
                    'fixture_manifest': {'fixture_identity': record['fixture_identity']}
                }[entry['role']]
                for key, value in expected.items():
                    if data.get(key) != value:
                        errors.append(f'{entry["role"]}:{key} identity mismatch')
        except (OSError, ValueError, TypeError, UnicodeError) as exc:
            errors.append(f'raw:{entry["path"]}:{exc}')
    if record['verdict'] == 'PASS':
        for role in ('observations', 'build_manifest', 'profile_manifest', 'fixture_manifest'):
            if role not in roles:
                errors.append(f'PASS lacks raw evidence role:{role}')
        for role in ('build_manifest', 'profile_manifest', 'fixture_manifest'):
            if len(roles.get(role, [])) != 1:
                errors.append(f'PASS requires one unambiguous {role}')
    return errors
