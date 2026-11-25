#!/usr/bin/env python3
"""Read-only developer helper for this handoff; never a Rustflow runtime or release gate.

No command installs dependencies, uses the network, changes progress, or writes receipts.
The strict delivery seal is for a fresh extraction; ordinary progress may change todo.md.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from collections.abc import Collection
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
from types import SimpleNamespace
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


CHANGE = Path('docs/decisions/RF-DATAOPS-001')


def read_change(root: Path) -> dict | None:
    """Load an explicitly installed additive contract; never invent approval/evidence."""
    directory = root / CHANGE
    if not directory.exists() and not directory.is_symlink():
        return None
    local_path(root, CHANGE.as_posix())
    adoption = json.loads(local_path(root, (CHANGE / 'CHANGE_ADOPTION.json').as_posix()).read_text(encoding='utf-8'))
    if (adoption.get('schema_version') != 1 or adoption.get('change_id') != 'RF-DATAOPS-001'
            or adoption.get('status') != 'ADOPTED_FOR_IMPLEMENTATION'):
        raise ValueError('Invalid or inactive DataOps adoption record')
    change = json.loads(local_path(root, (CHANGE / 'registry.json').as_posix()).read_text(encoding='utf-8'))
    if (change.get('schema_version') != 1 or change.get('change_id') != 'RF-DATAOPS-001'
            or change.get('status_authority') != 'todo.md'):
        raise ValueError('Invalid DataOps change register')
    for key in ('tasks', 'acceptance_cases', 'required_selected_baseline_tasks', 'required_change_tasks'):
        if not isinstance(change.get(key), list):
            raise ValueError('Invalid DataOps register field: ' + key)
    if not isinstance(change.get('baseline_additions'), dict):
        raise ValueError('Invalid baseline additions')
    case_ids = [row.get('acceptance_id') for row in change['acceptance_cases'] if isinstance(row, dict)]
    if (len(case_ids) != len(change['acceptance_cases']) or len(set(case_ids)) != len(case_ids)
            or any(not isinstance(x, str) or not re.fullmatch(r'DX-(?:AT-\d{3}|W\d{2})', x) for x in case_ids)):
        raise ValueError('Invalid or duplicate DataOps acceptance identity')
    if change.get('full_release_gate') != 'LF-T048':
        raise ValueError('The inherited full-release gate must be retained')
    return change


def read_tasks(root: Path) -> list[dict]:
    path = root / BASELINE / 'supporting/work_item_contracts.json'
    original = json.loads(path.read_text(encoding='utf-8'))['tasks']
    change = read_change(root)
    if change is None:
        return original
    original_ids = {task['task_id'] for task in original}
    additional = change['tasks']
    required_fields = {'task_id', 'title', 'milestone', 'depends_on', 'blocked_by', 'optional',
                       'acceptance_ids', 'deliverable', 'oracle', 'implementation_surface', 'exit_evidence'}
    ids = []
    for task in additional:
        if (not isinstance(task, dict) or not required_fields.issubset(task)
                or not isinstance(task['task_id'], str) or not re.fullmatch(r'LF-DX\d{3}', task['task_id'])
                or task['optional'] is not False):
            raise ValueError('Invalid full-release DataOps task')
        ids.append(task['task_id'])
    if len(set(ids)) != len(ids) or original_ids.intersection(ids):
        raise ValueError('Duplicate or conflicting DataOps task')
    if set(change['required_change_tasks']) != set(ids) or len(change['required_change_tasks']) != len(ids):
        raise ValueError('DataOps full-release task scope is incomplete')
    if (not set(change['baseline_additions']).issubset(original_ids)
            or not set(change['required_selected_baseline_tasks']).issubset(original_ids)):
        raise ValueError('DataOps register references unknown baseline tasks')
    case_ids = {row['acceptance_id'] for row in change['acceptance_cases']}
    for task in additional:
        if (not isinstance(task['depends_on'], list) or not isinstance(task['acceptance_ids'], list)
                or not task['acceptance_ids'] or not set(task['acceptance_ids']).issubset(case_ids)):
            raise ValueError('Invalid DataOps dependency or acceptance join: ' + task['task_id'])
    merged = [dict(task, **({'effective_change_additions': change['baseline_additions'][task['task_id']]}
                          if task['task_id'] in change['baseline_additions'] else {})) for task in original] + additional
    by_id = {task['task_id']: task for task in merged}
    if len(by_id) != len(merged):
        raise ValueError('Duplicate effective task')
    pending = {}
    for task in merged:
        contribution = task.get('bounded_contribution')
        if contribution is not None and (
                not isinstance(contribution, dict)
                or set(contribution) != {'coordinator', 'scope'}
                or not isinstance(contribution['coordinator'], str)
                or contribution['coordinator'] not in by_id
                or contribution['coordinator'] == task['task_id']
                or not isinstance(contribution['scope'], str) or not contribution['scope'].strip()):
            raise ValueError('Invalid bounded contribution contract: ' + task['task_id'])
        deps = task['depends_on']
        if len(set(deps)) != len(deps) or not set(deps).issubset(by_id):
            raise ValueError('Unknown or duplicate effective task prerequisite: ' + task['task_id'])
        pending[task['task_id']] = set(deps)
    done = set()
    while pending:
        ready = {key for key, deps in pending.items() if deps.issubset(done)}
        if not ready:
            raise ValueError('Effective task dependency cycle')
        done.update(ready)
        for key in ready:
            del pending[key]
    return merged


def change_progress_errors(root: Path, rows: dict[str, list[str]]) -> list[str]:
    """Structural full-scope checks; no test truth or independent approval claims."""
    change = read_change(root)
    if change is None:
        return []
    errors = []
    required = change['required_selected_baseline_tasks'] + change['required_change_tasks']
    for task_id in required:
        if task_id in rows and rows[task_id][3] == 'NOT_SELECTED':
            errors.append('DATAOPS_REQUIRED_SCOPE: ' + task_id)
    gate = rows.get(change['full_release_gate'])
    if gate and gate[3] == 'DONE':
        for task_id in required:
            if task_id not in rows or rows[task_id][3] != 'DONE':
                errors.append('DATAOPS_RELEASE_INCOMPLETE: ' + task_id)
    return errors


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
    contributions: dict[str, list[str]] = {}
    for line in text.splitlines():
        if not line.startswith('|'):
            continue
        fields = [value.strip() for value in line.strip().strip('|').split('|')]
        if fields and re.fullmatch(r'LF-(?:T|DX)\d{3}', fields[0]):
            task_id = fields[0]
            if len(fields) != 8 or task_id in rows:
                errors.append('PROGRESS_ROW: malformed or duplicate ' + task_id)
            else:
                rows[task_id] = fields
        elif fields and fields[0].startswith('LOCAL:'):
            task_id = fields[0].removeprefix('LOCAL:')
            if len(fields) != 6 or task_id in contributions:
                errors.append('PROGRESS_CONTRIBUTION_ROW: ' + task_id)
            else:
                contributions[task_id] = fields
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
    # Local contributions are explicitly bounded work, separate from task start
    # readiness and full-task exits. They never bypass prerequisite checks above.
    for task_id, fields in contributions.items():
        _, coordinator, scope, inputs, evidence, state = fields
        permission = expected.get(task_id, {}).get('bounded_contribution', {})
        if (not permission or coordinator != permission.get('coordinator')
                or scope != permission.get('scope') or coordinator != active
                or coordinator not in rows or rows[coordinator][3] != 'IN_PROGRESS'
                or state != 'IN_PROGRESS' or not evidence_file(root, inputs)
                or not evidence_file(root, evidence)):
            errors.append('PROGRESS_CONTRIBUTION: ' + task_id)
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
    errors.extend(change_progress_errors(root, rows))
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


def run_suite(suite: unittest.TestSuite, scope: str) -> int:
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    complete = (result.wasSuccessful() and result.testsRun > 0 and not result.skipped and
                not result.expectedFailures and not result.unexpectedSuccesses)
    print(json.dumps({
        'scope': scope,
        'status': 'PASS' if complete else 'INCOMPLETE_OR_FAILED',
        'tests_run': result.testsRun, 'failures': len(result.failures),
        'errors': len(result.errors), 'skips': len(result.skipped),
        'product_qualification': 'NOT_RUN',
    }, indent=2))
    return 0 if complete else 2


def run_tests(directory: Path) -> int:
    """Do not let unittest's otherwise-successful skipped suite masquerade as complete."""
    suite = unittest.TestLoader().discover(str(directory), pattern='test_*.py')
    scope = ('DEVELOPER_AND_NATIVE_BOUNDARY_TESTS' if directory.name == 'tests' and directory.parent.name == 'tools'
             else 'DEVELOPER_DOCUMENT_REFERENCE_TESTS_ONLY')
    return run_suite(suite, scope)


@contextmanager
def tool_import_paths(root: Path):
    paths = sys.path.copy()
    sys.path[:0] = [str(root / subdir) for subdir in ('.', 'tools/tests', 'tests/fake_service', 'python')]
    try:
        yield
    finally:
        sys.path[:] = paths


class OwnedTestLoader(unittest.TestLoader):
    def loadTestsFromModule(self, module, *, pattern=None):
        # Test modules sometimes import another test class to borrow a fixture.
        # That import is not an instruction to execute its complete suite twice.
        local = {'__name__': module.__name__}
        for name, value in vars(module).items():
            if name == 'load_tests' or (isinstance(value, type) and value.__module__ == module.__name__):
                local[name] = value
        return super().loadTestsFromModule(SimpleNamespace(**local), pattern=pattern)


def iter_tests(suite):
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            yield from iter_tests(test)
        else:
            yield test


def run_discovered_tools(root: Path, list_only: bool) -> int:
    with tool_import_paths(root):
        discovered = []
        for directory in ('tools/tests', 'tests/fake_service'):
            loader = OwnedTestLoader()
            suite = loader.discover(str(root / directory))
            if loader.errors:
                raise ValueError('Developer suite discovery failed:\n' + '\n'.join(loader.errors))
            discovered.extend(iter_tests(suite))
        ids = [test.id() for test in discovered]
        if len(ids) != len(set(ids)):
            raise ValueError('Developer suite discovery returned duplicate test IDs')
        compatibility = set(compatibility_cases(root))
        if not compatibility <= set(ids):
            raise ValueError('Compatibility selection no longer joins the discovered test methods')
        selected = [test for test in discovered if test.id() not in compatibility]
        scope = 'CURRENT_DEVELOPER_AND_NATIVE_BOUNDARY_TESTS'
        if list_only:
            print(json.dumps({'scope': scope, 'cases': [test.id() for test in selected],
                              'separate_compatibility_cases': sorted(compatibility),
                              'product_qualification': 'NOT_RUN'}, indent=2))
            return 0
        print(json.dumps({'scope': scope, 'selected_count': len(selected),
                          'separate_compatibility_cases': sorted(compatibility)}, indent=2), flush=True)
        return run_suite(unittest.TestSuite(selected), scope)


def compatibility_cases(root: Path) -> list[str]:
    return (root / 'tests/fixtures/compatibility/cases.txt').read_text(encoding='utf-8').splitlines()


def run_selected_tools(root: Path, names: list[str] | None, compatibility: bool, list_only: bool) -> int:
    """Accept exact method names; never expand into implicit historical or duplicate cases."""
    compatibility_names = compatibility_cases(root)
    names = compatibility_names if compatibility else (names or [])
    if (not names or len(names) != len(set(names)) or
            any(not re.fullmatch(r'test_\w+\.\w+\.test_\w+', name) for name in names)):
        raise ValueError('Select exact unique tests as module.Class.test_method')
    if not compatibility and set(names).intersection(compatibility_names):
        raise ValueError('Historical reader cases require --compatibility')
    scope = 'EXPLICIT_COMPATIBILITY_CASES' if compatibility else 'EXPLICIT_CURRENT_CASES'
    if list_only:
        print(json.dumps({'scope': scope, 'cases': names, 'product_qualification': 'NOT_RUN'}, indent=2))
        return 0
    with tool_import_paths(root):
        loader = unittest.TestLoader()
        selected = [loader.loadTestsFromName(name) for name in names]
        if loader.errors or any(s.countTestCases() != 1 for s in selected):
            raise ValueError('Selected test lookup failed: ' + '\n'.join(loader.errors))
        print(json.dumps({'scope': scope, 'cases': names}, indent=2), flush=True)
        return run_suite(unittest.TestSuite(selected), scope)


WORK_ITEMS = 'contracts/work-items.json'
ACCEPTANCE = 'contracts/acceptance.json'


def static_contract(root: Path, source: str, record_type: str) -> dict:
    record = json.loads(local_path(root, source).read_text(encoding='utf-8'))
    if (not isinstance(record, dict) or record.get('schema_version') != 1
            or record.get('record_type') != record_type):
        raise ValueError('Invalid maintained contract: ' + source)
    return record


def contract_index(rows: list[dict], field: str) -> dict[str, dict]:
    if not isinstance(rows, list) or not rows:
        raise ValueError('Missing maintained contract rows: ' + field)
    index: dict[str, dict] = {}
    for row in rows:
        key = row.get(field) if isinstance(row, dict) else None
        if not isinstance(key, str) or not key.strip() or key in index:
            raise ValueError('Invalid or duplicate maintained ' + field + ': ' + repr(key))
        index[key] = row
    return index


def contract_refs(values: list[str], keys: Collection[str], context: str) -> None:
    if (not isinstance(values, list) or any(not isinstance(value, str) for value in values)
            or len(set(values)) != len(values) or not set(values).issubset(keys)):
        raise ValueError('Unknown or duplicate maintained contract reference: ' + context)


def task_contract_report(root: Path, task_id: str, include_tests: bool) -> dict:
    """Look up static contracts only. Historical strings are never opened or executed."""
    items = static_contract(root, WORK_ITEMS, 'STATIC_WORK_ITEM_CONTRACTS')
    tasks = contract_index(items['tasks'], 'task_id')
    if task_id not in tasks:
        raise ValueError('Unknown maintained task: ' + task_id)
    authority = items['authority']
    gates = contract_index(items['scoped_gates'], 'blocker_id')
    for key in ('required_selected_baseline_tasks', 'required_change_tasks'):
        contract_refs(items[key], tasks, key)
    release_selection = {key for key, task in tasks.items()
                         if task['full_release_selection'] == 'REQUIRED_SELECTED'}
    if (release_selection != set(items['required_selected_baseline_tasks']) or
            {key for key in tasks if key.startswith('LF-DX')} != set(items['required_change_tasks'])):
        raise ValueError('Maintained full-release scope is inconsistent')
    if items['full_release_gate'] != 'LF-T048' or 'LF-T048' not in tasks:
        raise ValueError('The inherited full-release gate must be retained')

    pending = {}
    for key, task in tasks.items():
        contract_refs(task['depends_on'], tasks, key + ' prerequisites')
        contract_refs(task['blocked_by'], gates, key + ' scoped gates')
        contract_refs(task['applicable_authority'], authority, key + ' authority')
        if 'bounded_contribution' in task:
            coordinator = task['bounded_contribution']['coordinator']
            contract_refs([coordinator], tasks.keys() - {key}, key + ' bounded contribution coordinator')
        contract_refs(task.get('contributes_to_baseline_tasks', []), tasks, key + ' baseline contribution')
        additions = task.get('effective_change_additions')
        if additions is not None:
            contract_refs(additions['change_task_ids'], items['required_change_tasks'], key + ' additive joins')
        pending[key] = set(task['depends_on'])
    while pending:
        ready = [key for key, deps in pending.items() if not deps]
        if not ready:
            raise ValueError('Maintained task dependency cycle')
        for key in ready:
            del pending[key]
        for deps in pending.values():
            deps.difference_update(ready)

    task = tasks[task_id]
    report = {
        'scope': 'STATIC_CONTRACT_LOOKUP_ONLY',
        'contract_source': WORK_ITEMS,
        'contract': task,
        'applicable_authority': {key: authority[key] for key in task['applicable_authority']},
        'scoped_gates': [gates[key] for key in task['blocked_by']],
    }
    if include_tests:
        acceptance = static_contract(root, ACCEPTANCE, 'STATIC_ACCEPTANCE_CONTRACTS')
        cases = contract_index(acceptance['acceptance_cases'], 'acceptance_id')
        for key, joined_task in tasks.items():
            contract_refs(joined_task['acceptance_ids'], cases, key + ' acceptance joins')
            if not joined_task['acceptance_ids']:
                raise ValueError('Missing maintained acceptance joins: ' + key)
        selected = set(task['acceptance_ids'])
        evidence_contracts = acceptance['evidence_contracts']
        joined_rows = [case for key, case in cases.items() if key in selected]
        joined_authority = report['applicable_authority']
        joined_evidence = {}
        for case in joined_rows:
            key = case['acceptance_id']
            contract_refs(case['applicable_authority'], authority, key + ' authority')
            joined_authority.update((ref, authority[ref]) for ref in case['applicable_authority'])
            refs = case.get('evidence_contract_ids', [])
            contract_refs(refs, evidence_contracts, key + ' evidence contracts')
            joined_evidence.update((ref, evidence_contracts[ref]) for ref in refs)
        report['acceptance_source'] = ACCEPTANCE
        report['acceptance_rows'] = joined_rows
        if joined_evidence:
            report['evidence_contracts'] = joined_evidence
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1],
                        help='project root; defaults to the directory containing this tools folder')
    commands = parser.add_subparsers(dest='command', required=True)
    verify = commands.add_parser('verify', help='check the historical baseline and retained sources')
    verify.add_argument('--delivery', action='store_true', help='also enforce the unchanged full delivery file set')
    progress = commands.add_parser('check-progress', help='validate an explicitly selected workspace state')
    progress.add_argument('--state', type=Path, required=True)
    commands.add_parser('baseline', help='verify frozen baseline and sources independently of live task state')
    task = commands.add_parser('task', help='show the effective baseline or adopted-change contract for one task')
    task.add_argument('task_id')
    task.add_argument('--tests', action='store_true', help='include all joined acceptance-register rows')
    commands.add_parser('test-baseline', help='run all inherited reference tests; skips exit nonzero')
    tools = commands.add_parser('test-tools', help='run developer tests; skips exit nonzero')
    selection = tools.add_mutually_exclusive_group()
    selection.add_argument('--case', action='append', help='exact current test method; repeat to select more')
    selection.add_argument('--compatibility', action='store_true', help='select the separate compatibility manifest')
    tools.add_argument('--list', action='store_true', help='list test IDs without executing tests')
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
            if args.case or args.compatibility:
                return run_selected_tools(root, args.case, args.compatibility, args.list)
            return run_discovered_tools(root, args.list)
        if args.command == 'test-baseline':
            errors = baseline_errors(root)
            if errors:
                print(json.dumps({'status': 'FAIL', 'errors': errors}, indent=2))
                return 1
            return run_tests(root / BASELINE / 'validation')
        if args.command == 'task':
            report = task_contract_report(root, args.task_id, args.tests)
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0
        if args.command == 'check-progress':
            from workspace_state import main as check_state
            return check_state(['--state', str(args.state), 'check'])
        errors = []
        report = {'scope': 'HISTORICAL_BASELINE_STRUCTURE_ONLY', 'errors': errors,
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
