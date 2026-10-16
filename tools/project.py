#!/usr/bin/env python3
"""Read-only developer helper for this handoff; never a Rustflow runtime or release gate.

No command installs dependencies, uses the network, changes progress, or writes receipts.
The strict delivery seal is for a fresh extraction; ordinary progress may change todo.md.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import unittest

sys.dont_write_bytecode = True
BASELINE = Path('docs/baseline')
STATES = {'NOT_STARTED', 'IN_PROGRESS', 'BLOCKED', 'DONE', 'NOT_SELECTED'}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def local_path(root: Path, relative: str) -> Path:
    """Require a non-symlink, relative, portable path inside the selected project."""
    path = PurePosixPath(relative)
    if (not relative or path.is_absolute() or '..' in path.parts or
            '\\' in relative or ':' in relative or relative != path.as_posix()):
        raise ValueError('Unsafe or noncanonical project path: ' + relative)
    target = root
    for part in path.parts:
        target = target / part
        if target.is_symlink():
            raise ValueError('Symlink is not allowed in a sealed/evidence path: ' + relative)
    if not target.resolve().is_relative_to(root.resolve()):
        raise ValueError('Path escapes the project: ' + relative)
    return target


def check_manifest(root: Path, name: str = 'PROJECT_MANIFEST.sha256') -> list[str]:
    """Check both member hashes and the complete file set, excluding only the seal itself."""
    errors: list[str] = []
    try:
        manifest = local_path(root, name)
        lines = manifest.read_text(encoding='utf-8').splitlines()
    except (OSError, UnicodeError, ValueError) as exc:
        return ['MANIFEST_UNREADABLE: ' + str(exc)]
    if not lines:
        errors.append('MANIFEST_EMPTY: ' + name)
    seen: set[str] = set()
    for line in lines:
        try:
            expected, relative = line.split('  ', 1)
            if not re.fullmatch(r'[0-9a-f]{64}', expected):
                raise ValueError('Invalid SHA-256 digest')
            if relative == name or relative in seen:
                raise ValueError('Self-reference or duplicate member: ' + relative)
            seen.add(relative)
            path = local_path(root, relative)
            if not path.is_file() or sha256(path) != expected:
                errors.append('MANIFEST_HASH: ' + relative)
        except (OSError, ValueError) as exc:
            errors.append('MANIFEST_ENTRY: ' + str(exc))
    actual: set[str] = set()
    for path in root.rglob('*'):
        if path.is_symlink():
            errors.append('MANIFEST_SYMLINK: ' + path.relative_to(root).as_posix())
        if path.is_file():
            actual.add(path.relative_to(root).as_posix())
    actual.discard(name)
    if seen != actual:
        errors.append('MANIFEST_SET: missing_from_seal=' + repr(sorted(actual - seen)) +
                      '; absent_from_tree=' + repr(sorted(seen - actual)))
    return errors


def read_tasks(root: Path) -> list[dict]:
    path = root / BASELINE / 'supporting/work_item_contracts.json'
    return json.loads(path.read_text(encoding='utf-8'))['tasks']


def id_list(text: str) -> list[str]:
    return [] if text in {'none', '—', ''} else [part.strip() for part in text.split(';')]


def evidence_file(root: Path, relative: str) -> bool:
    if relative in {'—', 'none', ''} or '<' in relative or '>' in relative:
        return False
    try:
        path = local_path(root, relative)
        return path.is_file() and path.stat().st_size > 0
    except (OSError, ValueError):
        return False


def check_progress(root: Path, tasks: list[dict]) -> list[str]:
    """Structural ledger checks only; evidence existence does not certify its claims."""
    errors: list[str] = []
    try:
        text = (root / 'todo.md').read_text(encoding='utf-8')
    except (OSError, UnicodeError) as exc:
        return ['PROGRESS_UNREADABLE: ' + str(exc)]
    expected = {task['task_id']: task for task in tasks}
    rows: dict[str, list[str]] = {}
    gates: dict[str, list[str]] = {}
    for line in text.splitlines():
        if not line.startswith('|'):
            continue
        fields = [value.strip() for value in line.strip().strip('|').split('|')]
        if fields and re.fullmatch(r'LF-T\d{3}', fields[0]):
            task_id = fields[0]
            if len(fields) != 8 or task_id in rows:
                errors.append('PROGRESS_ROW: malformed or duplicate ' + task_id)
            else:
                rows[task_id] = fields
        elif fields and re.fullmatch(r'(?:B\d{2}|PSC-\d{3})', fields[0]):
            if len(fields) != 3 or fields[0] in gates:
                errors.append('PROGRESS_GATE: malformed or duplicate ' + fields[0])
            else:
                gates[fields[0]] = fields
    if set(rows) != set(expected):
        errors.append('PROGRESS_TASK_SET: missing=' + repr(sorted(set(expected) - set(rows))) +
                      '; unknown=' + repr(sorted(set(rows) - set(expected))))
    headers: dict[str, str] = {}
    for key in ['Active milestone', 'Active task', 'Next action']:
        matches = re.findall(r'^\*\*' + re.escape(key) + r':\*\*[^\S\n]*([^\n]*)$', text, re.M)
        if len(matches) != 1 or not matches[0].strip():
            errors.append('PROGRESS_HEADER: one nonempty ' + key + ' is required')
        else:
            headers[key] = matches[0].strip()
    for gate_id, (_, state, receipt) in gates.items():
        if state not in {'OPEN', 'CLOSED'}:
            errors.append('GATE_STATE: ' + gate_id)
        if state == 'CLOSED' and not evidence_file(root, receipt):
            errors.append('GATE_EVIDENCE: ' + gate_id)
    for task_id, fields in rows.items():
        if task_id not in expected:
            continue
        _, title, milestone, state, scope, dependencies, blockers, receipt = fields
        task = expected[task_id]
        if (title != task['title'] or milestone != task['milestone'] or
                scope != ('conditional' if task.get('optional') else 'core') or
                id_list(dependencies) != task['depends_on'] or
                id_list(blockers) != task.get('blocked_by', [])):
            errors.append('PROGRESS_CONTRACT_CHANGED: ' + task_id)
        if state not in STATES:
            errors.append('PROGRESS_STATE: ' + task_id)
        for gate_id in task.get('blocked_by', []):
            if gate_id not in gates:
                errors.append('PROGRESS_GATE_MISSING: ' + gate_id)
        if state in {'IN_PROGRESS', 'DONE'}:
            for dependency in task['depends_on']:
                if dependency not in rows or rows[dependency][3] != 'DONE':
                    errors.append('PROGRESS_PREREQUISITE: ' + task_id + '/' + dependency)
        if state == 'NOT_SELECTED':
            if not task.get('optional') or not evidence_file(root, receipt):
                errors.append('PROGRESS_SCOPE_EVIDENCE: ' + task_id)
        if state == 'DONE':
            prefix = 'qualification/tasks/' + task_id + '/'
            if not (receipt.startswith(prefix) and receipt.endswith('/receipt.json') and
                    evidence_file(root, receipt)):
                errors.append('PROGRESS_EXIT_EVIDENCE: ' + task_id)
            else:
                try:
                    data = json.loads(local_path(root, receipt).read_text(encoding='utf-8'))
                    if not isinstance(data, dict) or not data:
                        errors.append('PROGRESS_RECEIPT_SHAPE: ' + task_id)
                except (OSError, UnicodeError, ValueError):
                    errors.append('PROGRESS_RECEIPT_JSON: ' + task_id)
    active = headers.get('Active task')
    milestone = headers.get('Active milestone')
    in_progress = [task_id for task_id, row in rows.items() if row[3] == 'IN_PROGRESS']
    if in_progress and active not in in_progress:
        errors.append('PROGRESS_COORDINATION: active task must coordinate current in-progress work')
    if active == 'NONE':
        if milestone != 'NONE' or any(row[3] in {'NOT_STARTED', 'IN_PROGRESS'} for row in rows.values()):
            errors.append('PROGRESS_NONE: pending work still needs an active selection')
    elif active not in expected or active not in rows:
        errors.append('PROGRESS_ACTIVE: unknown or absent active task')
    elif milestone != expected[active]['milestone'] or rows[active][3] in {'DONE', 'NOT_SELECTED'}:
        errors.append('PROGRESS_ACTIVE: mismatched milestone or completed/excluded task')
    return errors


def baseline_errors(root: Path) -> list[str]:
    errors = check_manifest(root / BASELINE, 'MANIFEST.sha256')
    try:
        binding = json.loads((root / 'PROJECT_SOURCE.json').read_text(encoding='utf-8'))
        if sha256(root / BASELINE / 'MANIFEST.sha256') != binding['baseline_manifest_sha256']:
            errors.append('BASELINE_BINDING: baseline seal differs from supplied source')
    except (OSError, ValueError, KeyError) as exc:
        errors.append('BASELINE_BINDING: ' + str(exc))
    return errors


def run_baseline_validator(root: Path, script: str) -> dict:
    base = root / BASELINE
    validator = Path(__file__).resolve().parents[1] / BASELINE / 'validation' / script
    result = subprocess.run(
        [sys.executable, '-B', str(validator), '--root', str(base)],
        cwd=root, capture_output=True, text=True, timeout=180, check=False,
    )
    try:
        report = json.loads(result.stdout)
    except ValueError:
        report = {'status': 'FAIL', 'stdout': result.stdout, 'stderr': result.stderr}
    if result.returncode != 0 or report.get('status') != 'PASS':
        report['status'] = 'FAIL'
    report['exit_code'] = result.returncode
    return report


def run_tests(directory: Path) -> int:
    """Do not let unittest's otherwise-successful skipped suite masquerade as complete."""
    suite = unittest.defaultTestLoader.discover(str(directory), pattern='test_*.py')
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    complete = (result.wasSuccessful() and result.testsRun > 0 and not result.skipped and
                not result.expectedFailures and not result.unexpectedSuccesses)
    print(json.dumps({
        'scope': ('DEVELOPER_AND_NATIVE_BOUNDARY_TESTS' if directory.name == 'tests' and directory.parent.name == 'tools'
                  else 'DEVELOPER_DOCUMENT_REFERENCE_TESTS_ONLY'),
        'status': 'PASS' if complete else 'INCOMPLETE_OR_FAILED',
        'tests_run': result.testsRun, 'failures': len(result.failures),
        'errors': len(result.errors), 'skips': len(result.skipped),
        'product_qualification': 'NOT_RUN',
    }, indent=2))
    return 0 if complete else 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1],
                        help='project root; defaults to the directory containing this tools folder')
    commands = parser.add_subparsers(dest='command', required=True)
    verify = commands.add_parser('verify', help='check frozen baseline, retained sources and live ledger')
    verify.add_argument('--delivery', action='store_true', help='also enforce the unchanged full delivery file set')
    commands.add_parser('check-progress', help='read-only structural checks on the writable todo.md')
    commands.add_parser('baseline', help='verify frozen baseline and sources independently of live task state')
    task = commands.add_parser('task', help='show the exact baseline contract for one task')
    task.add_argument('task_id')
    task.add_argument('--tests', action='store_true', help='include all joined acceptance-register rows')
    commands.add_parser('test-baseline', help='run all inherited reference tests; skips exit nonzero')
    commands.add_parser('test-tools', help='run the developer helper tests; skips exit nonzero')
    commands.add_parser('doctor', help='report local paths and tool availability; no installs or qualification claims')
    args = parser.parse_args(argv)
    root = args.root.resolve()
    try:
        if args.command == 'doctor':
            print(json.dumps({
                'project_root': str(root), 'python': sys.version,
                'tools_on_path': {name: shutil.which(name) for name in ['git', 'cargo', 'rustc', 'uv', 'node']},
                'git_metadata_present': (root / '.git').exists(),
                'product_cargo_manifest_present': (root / 'Cargo.toml').is_file(),
                'note': 'Availability is not a supported target, version pin, or product qualification.',
            }, indent=2))
            return 0
        if args.command == 'test-tools':
            return run_tests(root / 'tools/tests')
        if args.command == 'test-baseline':
            errors = baseline_errors(root)
            if errors:
                print(json.dumps({'status': 'FAIL', 'errors': errors}, indent=2))
                return 1
            return run_tests(root / BASELINE / 'validation')
        tasks = read_tasks(root)
        if args.command == 'task':
            matches = [task for task in tasks if task['task_id'] == args.task_id]
            if len(matches) != 1:
                raise ValueError('Unknown or duplicate baseline task: ' + args.task_id)
            report = {'contract_source': (BASELINE / 'supporting/work_item_contracts.json').as_posix(),
                      'live_status_source': 'todo.md', 'contract': matches[0]}
            if args.tests:
                with (root / BASELINE / 'acceptance_tests_FINAL.csv').open(newline='', encoding='utf-8') as stream:
                    all_cases = list(csv.DictReader(stream))
                id_field = 'acceptance_id'
                if all_cases and id_field not in all_cases[0]:
                    raise ValueError('The baseline acceptance register no longer uses the expected acceptance_id field')
                selected = set(matches[0]['acceptance_ids'])
                report['acceptance_rows'] = [case for case in all_cases if case[id_field] in selected]
                if {case[id_field] for case in report['acceptance_rows']} != selected:
                    raise ValueError('A task has missing acceptance-register joins')
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0
        errors = [] if args.command == 'baseline' else check_progress(root, tasks)
        report = {'scope': 'DEVELOPER_WORKSPACE_STRUCTURE_ONLY', 'errors': errors,
                  'product_qualification': 'NOT_RUN'}
        if args.command in {'verify', 'baseline'}:
            errors.extend(baseline_errors(root))
            if args.command == 'verify' and args.delivery:
                errors.extend(check_manifest(root))
            if not errors:
                report['baseline'] = run_baseline_validator(root, 'validate_package.py')
                report['source_preservation'] = run_baseline_validator(root, 'verify_sources.py')
                if any(report[key].get('status') != 'PASS' for key in ['baseline', 'source_preservation']):
                    errors.append('BASELINE_VALIDATOR_FAILED: see nested results')
        report['status'] = 'PASS' if not errors else 'FAIL'
        print(json.dumps(report, indent=2))
        return 0 if not errors else 1
    except (OSError, UnicodeError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as exc:
        print(json.dumps({'status': 'FAIL', 'error': str(exc)}, indent=2), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
