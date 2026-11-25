#!/usr/bin/env python3
"""Read effective contracts and run explicitly selected RustFlow developer checks."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from collections.abc import Collection
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import sys
from types import SimpleNamespace
import unittest

sys.dont_write_bytecode = True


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
    def getTestCaseNames(self, testCaseClass):
        # Reusing fixture methods does not opt a subclass into its parent's tests.
        return [name for name in super().getTestCaseNames(testCaseClass)
                if name in vars(testCaseClass)]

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
    if compatibility and list_only:
        print(json.dumps({'scope': scope, 'cases': names, 'product_qualification': 'NOT_RUN'}, indent=2))
        return 0
    with tool_import_paths(root):
        loader = unittest.TestLoader()
        selected = [loader.loadTestsFromName(name) for name in names]
        if loader.errors or any([test.id() for test in iter_tests(suite)] != [name]
                                for name, suite in zip(names, selected)):
            raise ValueError('Selected test lookup failed: ' + '\n'.join(loader.errors))
        if not compatibility:
            # Legacy explicit inherited selectors still work, except when they
            # would bypass the separate compatibility selection.
            for test in iter_tests(unittest.TestSuite(selected)):
                method = test.id().rsplit('.', 1)[1]
                owner = next(cls for cls in type(test).__mro__ if method in vars(cls))
                if f'{owner.__module__}.{owner.__qualname__}.{method}' in compatibility_names:
                    raise ValueError('Historical reader cases require --compatibility')
        if list_only:
            print(json.dumps({'scope': scope, 'cases': names, 'product_qualification': 'NOT_RUN'}, indent=2))
            return 0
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
    commands.add_parser('check-contracts', help='validate the current task and acceptance catalogs')
    progress = commands.add_parser('check-progress', help='validate an explicitly selected workspace state')
    progress.add_argument('--state', type=Path, required=True)
    task = commands.add_parser('task', help='show the effective baseline or adopted-change contract for one task')
    task.add_argument('task_id')
    task.add_argument('--tests', action='store_true', help='include all joined acceptance-register rows')
    tools = commands.add_parser('test-tools', help='run developer tests; skips exit nonzero')
    selection = tools.add_mutually_exclusive_group()
    selection.add_argument('--case', action='append', help='exact current test method; repeat to select more')
    selection.add_argument('--compatibility', action='store_true', help='select the separate compatibility manifest')
    tools.add_argument('--list', action='store_true', help='list test IDs without executing tests')
    native = commands.add_parser('test-native', help='run exact fixture-dependent flow-store controls')
    native.add_argument('--case', action='append', help='exact Rust test selector; repeat for shared inputs')
    native.add_argument('--list', action='store_true', help='list selectors and required inputs without building')
    native.add_argument('--input', action='append', default=[], metavar='NAME=PATH',
                        help='explicit fixture artifact or Python interpreter; repeat as needed')
    native.add_argument('--release', action='store_true', help='use optimized Cargo builds')
    native.add_argument('--offline', action='store_true', help='use only prepared Cargo dependencies')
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
        if args.command == 'test-native':
            from native_test_cases import run_native_cases
            return run_native_cases(root, args)
        if args.command == 'task':
            report = task_contract_report(root, args.task_id, args.tests)
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0
        if args.command == 'check-progress':
            from workspace_state import main as check_state
            return check_state(['--state', str(args.state), 'check'])
        if args.command == 'check-contracts':
            items = static_contract(root, WORK_ITEMS, 'STATIC_WORK_ITEM_CONTRACTS')
            acceptance = static_contract(root, ACCEPTANCE, 'STATIC_ACCEPTANCE_CONTRACTS')
            task_contract_report(root, items['full_release_gate'], True)
            for case in acceptance['acceptance_cases']:
                key = case['acceptance_id']
                contract_refs(case['applicable_authority'], items['authority'], key + ' authority')
                contract_refs(case.get('evidence_contract_ids', []), acceptance['evidence_contracts'], key + ' evidence contracts')
            print(json.dumps({'status': 'PASS', 'scope': 'STATIC_CONTRACT_STRUCTURE_ONLY',
                              'tasks': len(items['tasks']), 'cases': len(acceptance['acceptance_cases']),
                              'product_qualification': 'NOT_RUN'}, indent=2))
            return 0
    except (OSError, UnicodeError, ValueError, KeyError, TypeError) as exc:
        print(json.dumps({'status': 'FAIL', 'error': str(exc)}, indent=2), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
