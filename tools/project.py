#!/usr/bin/env python3
"""Read effective contracts and run explicitly selected RustFlow developer checks."""
from __future__ import annotations

import argparse
from contextlib import contextmanager, redirect_stdout
from collections.abc import Collection
from fnmatch import fnmatchcase
import importlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import time
from types import SimpleNamespace
import unittest
from unittest.case import _SubTest

sys.dont_write_bytecode = True

WORK_ITEMS = 'contracts/work-items.json'
ACCEPTANCE = 'contracts/acceptance.json'
# The frozen acceptance case set: one sorted id per line. Adding or removing a
# case changes this file in the same commit.
ACCEPTANCE_IDS = 'contracts/acceptance-ids.txt'
# Which execution path a binding's commands exercise.
BINDING_ROUTES = ('engine', 'old', 'mixed')
# Old-route journeys a binding can depend on beside the plan facets that
# `engine::legacy_facets` names (read from LEGACY_FACETS_SOURCE).
OLD_ROUTE_JOURNEYS = frozenset({
    'approved-runs', 'backfill', 'capture', 'catalog', 'check', 'destination', 'history',
    'mapped', 'materialize', 'observation', 'old-store', 'recovery', 'schedule', 'sensor',
})
LEGACY_FACETS_SOURCE = 'crates/flow-cli/src/bin/local_preview/engine.rs'
EXACT_METHOD = r'test_\w+\.\w+\.test_\w+'
COMPATIBILITY_SELECTION = 'tests/fixtures/compatibility/cases.txt'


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


class CaseResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cases = {}
        self.fixtures = []
        self.issues = {}
        # Wall seconds per test module, class and module fixtures included:
        # the time since the previous test stopped goes to the next to stop.
        self.module_seconds = {}
        self._mark = time.monotonic()
        self._module = None

    def _charge(self, module):
        now = time.monotonic()
        if module is not None:
            self.module_seconds[module] = self.module_seconds.get(module, 0.0) + now - self._mark
        self._mark = now

    def stopTest(self, test):
        super().stopTest(test)
        self._module = type(test).__module__
        self._charge(self._module)

    def stopTestRun(self):
        super().stopTestRun()
        # The last module's tearDownClass and tearDownModule.
        self._charge(self._module)

    def startTest(self, test):
        super().startTest(test)
        self.cases[test.id()] = 'STARTED_INCOMPLETE'

    def outcome(self, test, status, reason=None):
        case = (test.test_case if isinstance(test, _SubTest) else test).id()
        detail = {'subject': test.id(), 'status': status}
        if reason is not None:
            detail['reason'] = reason
        if case not in self.cases:
            self.fixtures.append(detail)
        else:
            previous = self.cases[case]
            if previous == 'STARTED_INCOMPLETE' or status == 'ERROR' or (
                    status == 'FAIL' and previous != 'ERROR'):
                self.cases[case] = status
            if status != 'PASS':
                self.issues.setdefault(case, []).append(detail)

    def addSuccess(self, test):
        super().addSuccess(test)
        self.outcome(test, 'PASS')

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.outcome(test, 'FAIL')

    def addError(self, test, err):
        super().addError(test, err)
        self.outcome(test, 'ERROR')

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self.outcome(test, 'SKIP', reason)

    def addExpectedFailure(self, test, err):
        super().addExpectedFailure(test, err)
        self.outcome(test, 'EXPECTED_FAILURE')

    def addUnexpectedSuccess(self, test):
        super().addUnexpectedSuccess(test)
        self.outcome(test, 'UNEXPECTED_SUCCESS')

    def addSubTest(self, test, subtest, err):
        super().addSubTest(test, subtest, err)
        if err is not None:
            self.outcome(subtest, 'FAIL' if issubclass(err[0], test.failureException) else 'ERROR')

    def case_outcomes(self, names):
        for name in names:
            status = self.cases.get(name, 'NOT_RUN')
            details = self.issues.get(name, [])
            if status == 'NOT_RUN':
                module, cls, _ = name.split('.', 2)
                setup_ids = {f'setUpModule ({module})', f'setUpClass ({module}.{cls})'}
                details = [item for item in self.fixtures if item['subject'] in setup_ids]
            yield dict(case=name, status=status, details=details)


def run_suite(suite: unittest.TestSuite, scope: str, *, selection=None, source_binding=None,
              durations=None) -> int:
    selected = [test.id() for test in iter_tests(suite)]
    # Only the report goes to standard output: route descriptor 1 (child
    # processes such as pip or a native CLI write there) to standard error.
    sys.stdout.flush()
    saved = os.dup(1)
    os.dup2(2, 1)
    try:
        with redirect_stdout(sys.stderr):
            result = unittest.TextTestRunner(verbosity=2, resultclass=CaseResult).run(suite)
    finally:
        sys.stderr.flush()
        os.dup2(saved, 1)
        os.close(saved)
    outcomes = list(result.case_outcomes(selected))
    if durations is not None:
        durations.write_text('module\telapsed_s\n' + ''.join(
            f'{module}.py\t{seconds:.3f}\n' for module, seconds in sorted(
                result.module_seconds.items(), key=lambda item: -item[1])))
    complete = (result.wasSuccessful() and result.testsRun > 0 and not result.skipped and
                all(item['status'] == 'PASS' for item in outcomes))
    binding = source_binding() if source_binding else {}
    complete = complete and binding.get('source_stable', True)
    print(json.dumps({
        **(selection or {}),
        **binding,
        'scope': scope,
        'status': 'PASS' if complete else 'INCOMPLETE_OR_FAILED',
        'tests_run': result.testsRun, 'failures': len(result.failures),
        'errors': len(result.errors), 'skips': len(result.skipped),
        'cases_not_run': sum(item['status'] == 'NOT_RUN' for item in outcomes),
        'case_outcomes': outcomes, 'fixture_outcomes': result.fixtures,
        'expected_failures': len(result.expectedFailures),
        'unexpected_successes': len(result.unexpectedSuccesses),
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
    # Developer tests keep their scratch and evidence under the gitignored
    # target/ directory, which does not exist when CARGO_TARGET_DIR is elsewhere.
    (root / 'target').mkdir(exist_ok=True)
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


DEVELOPER_TEST_DIRECTORIES = ('tools/tests', 'tests/fake_service')


def case_selection(root: Path):
    discovered = []
    for directory in DEVELOPER_TEST_DIRECTORIES:
        loader = OwnedTestLoader()
        suite = loader.discover(str(root / directory))
        if loader.errors:
            raise ValueError('Developer suite discovery failed:\n' + '\n'.join(loader.errors))
        discovered.extend(iter_tests(suite))
    ids = {test.id() for test in discovered}
    if len(ids) != len(discovered):
        raise ValueError('Developer suite discovery returned duplicate test IDs')
    compatibility = set(compatibility_cases(root))
    recorded = set(recorded_cut_only_cases(root))
    if not compatibility <= ids or compatibility & recorded:
        raise ValueError('Compatibility selection no longer joins the discovered test methods')
    historical = set()
    for selector in historical_selectors(root):
        matched = {name for name in ids if historical_case(name, (selector,))}
        if not matched or matched & (compatibility | historical):
            raise ValueError('Historical replay selection is stale or overlaps: ' + selector)
        historical.update(matched)
    return discovered, compatibility, historical | (recorded & ids)


def historical_selectors(root: Path):
    path = root / 'tools/historical-test-cases.txt'
    selectors = [line for line in path.read_text(encoding='utf-8').splitlines()
                 if line and not line.startswith('#')]
    if (len(selectors) != len(set(selectors)) or
            any(not re.fullmatch(r'test_\w+\.\w+(?:\.test_\w+)?', name) for name in selectors)):
        raise ValueError('Invalid historical replay selector manifest')
    return selectors


def recorded_cut_only_cases(root: Path):
    prefix = '# recorded-cut-only: '
    names = [line[len(prefix):] for line in (root / 'tools/historical-test-cases.txt').read_text(
        encoding='utf-8').splitlines() if line.startswith(prefix)]
    if len(names) != len(set(names)) or any(not re.fullmatch(EXACT_METHOD, name) for name in names):
        raise ValueError('Invalid recorded source cut selector manifest')
    return names


def historical_case(name, selectors):
    return any(name == selector or name.rsplit('.', 1)[0] == selector for selector in selectors)


def report_selection(suite, scope, list_only, *, source_binding=None, durations=None, **omitted):
    selection = {'cases': [test.id() for test in iter_tests(suite)], **omitted}
    if list_only:
        print(json.dumps(dict(selection, scope=scope, product_qualification='NOT_RUN'), indent=2))
        return 0
    print(json.dumps(dict(selection, scope=scope)), file=sys.stderr, flush=True)
    return run_suite(suite, scope, selection=selection, source_binding=source_binding,
                     durations=durations)


def run_discovered_tools(root: Path, list_only: bool, historical: bool = False) -> int:
    with tool_import_paths(root):
        discovered, compatibility, replay = case_selection(root)
        recorded = recorded_cut_only_cases(root)
        if historical:
            runnable = replay - set(recorded)
            return report_selection(unittest.TestSuite(test for test in discovered if test.id() in runnable),
                                    'HISTORICAL_REPLAY_CASES', list_only,
                                    recorded_cut_only_cases=recorded)
        return report_selection(unittest.TestSuite(test for test in discovered if test.id() not in compatibility | replay),
                                'CURRENT_DEVELOPER_AND_NATIVE_BOUNDARY_TESTS', list_only,
                                separate_compatibility_cases=sorted(compatibility),
                                separate_historical_cases=sorted(replay - set(recorded)),
                                recorded_cut_only_cases=recorded)


def run_tool_module(root, filenames, matches, list_only, durations=None):
    """Run current graph cohorts without importing unrelated test modules.

    ``durations``, if given, receives each module's wall seconds as TSV.
    """
    if isinstance(filenames, str):
        filenames = [filenames]
    if len(set(filenames)) != len(filenames):
        raise ValueError('Select each developer module once')
    paths = {}
    for filename in filenames:
        found = [root / folder / filename for folder in DEVELOPER_TEST_DIRECTORIES
                 if (root / folder / filename).is_file()]
        if not re.fullmatch(r'test_\w+\.py', filename) or len(found) != 1:
            raise ValueError('Select owned tools/tests or tests/fake_service test_*.py modules')
        paths[filename] = found[0]
    with tool_import_paths(root):
        candidates = []
        for filename in filenames:
            module = importlib.import_module(filename.removesuffix('.py'))
            if test_module_source(root, module.__name__) != paths[filename]:
                raise ValueError('Developer module origin does not match the selected path: ' + filename)
            loader = OwnedTestLoader()
            found = list(iter_tests(loader.loadTestsFromModule(module)))
            if loader.errors or not found:
                raise ValueError('Developer module lookup failed: ' + filename)
            candidates.extend(found)
        compatibility = set(compatibility_cases(root))
        replay = historical_selectors(root)
        recorded = set(recorded_cut_only_cases(root))
        selected, excluded_compat, excluded_history, excluded_recorded, excluded_match = [], [], [], [], []
        ids = set()
        for test in candidates:
            name = test.id()
            if name in ids:
                raise ValueError('Duplicate developer test: ' + name)
            ids.add(name)
            if matches and not any(fnmatchcase(name, match) if '*' in match else match in name
                                   for match in matches):
                excluded_match.append(name)
            elif name in compatibility:
                excluded_compat.append(name)
            elif name in recorded:
                excluded_recorded.append(name)
            elif historical_case(name, replay):
                excluded_history.append(name)
            else:
                selected.append(test)
        return report_selection(unittest.TestSuite(selected), 'CURRENT_DEVELOPER_MODULE', list_only,
                                separate_compatibility_cases=excluded_compat,
                                recorded_cut_only_cases=excluded_recorded,
                                separate_historical_cases=excluded_history, omitted_by_match=excluded_match,
                                durations=durations)


def compatibility_cases(root: Path) -> list[str]:
    return local_path(root, COMPATIBILITY_SELECTION).read_text(encoding='utf-8').splitlines()


def test_module_source(root, module_name):
    origin = getattr(sys.modules.get(module_name), '__file__', None)
    owned = {root / folder / (module_name + '.py') for folder in DEVELOPER_TEST_DIRECTORIES}
    if not origin or Path(origin).resolve() not in owned:
        raise ValueError('Selected test module is not from the developer checkout: ' + module_name)
    return Path(origin).resolve()


def run_selected_tools(root: Path, names: list[str] | None, compatibility: bool, list_only: bool,
                       historical: bool = False, source_binding=None) -> int:
    """Accept exact method names; never expand into implicit historical or duplicate cases."""
    compatibility_names = compatibility_cases(root)
    names = compatibility_names if compatibility else (names or [])
    if (not names or len(names) != len(set(names)) or
            any(not re.fullmatch(EXACT_METHOD, name) for name in names)):
        raise ValueError('Select exact unique tests as module.Class.test_method')
    if not compatibility and set(names).intersection(compatibility_names):
        raise ValueError('Historical reader cases require --compatibility')
    recorded = set(recorded_cut_only_cases(root))
    blocked = set(names) & recorded
    if blocked:
        raise ValueError('Recorded source cut only: ' + ', '.join(sorted(blocked)))
    scope = ('EXPLICIT_COMPATIBILITY_CASES' if compatibility else
             'HISTORICAL_REPLAY_CASES' if historical else 'EXPLICIT_CURRENT_CASES')
    if compatibility and list_only:
        print(json.dumps({'scope': scope, 'cases': names, 'product_qualification': 'NOT_RUN'}, indent=2))
        return 0
    with tool_import_paths(root):
        loader = unittest.TestLoader()
        selected = [loader.loadTestsFromName(name) for name in names]
        if loader.errors or any([test.id() for test in iter_tests(suite)] != [name]
                                for name, suite in zip(names, selected)):
            raise ValueError('Selected test lookup failed: ' + '\n'.join(loader.errors))
        suite = unittest.TestSuite(selected)
        replay = historical_selectors(root)
        # Explicit inherited selectors remain valid but cannot bypass either opt-in.
        seen = set()
        for test in iter_tests(suite):
            method = test.id().rsplit('.', 1)[1]
            owner = next(cls for cls in type(test).__mro__ if method in vars(cls))
            test_module_source(root, type(test).__module__)
            test_module_source(root, owner.__module__)
            defining = f'{owner.__module__}.{owner.__qualname__}.{method}'
            if defining in recorded:
                raise ValueError('Recorded source cut only: ' + defining)
            if defining in seen:
                raise ValueError('Inherited selectors duplicate the same defining case: ' + defining)
            seen.add(defining)
            if not compatibility and defining in compatibility_names:
                raise ValueError('Historical reader cases require --compatibility')
            if any(historical_case(name, replay) for name in (test.id(), defining)) != historical:
                raise ValueError('Archive-dependent cases require --historical; current cases must omit it')
        return report_selection(suite, scope, list_only, source_binding=source_binding)


def committed_source_binding(root, argv):
    from record_support import clean_git_tree, git_identity

    identity = git_identity(root)
    if not clean_git_tree(root):
        raise ValueError('--bind-source requires a clean committed checkout')

    def result():
        return dict(source=identity, project_root=str(root), argv=argv, python=sys.version,
                    source_stable=clean_git_tree(root) and git_identity(root) == identity,
                    source_scope='COMMITTED_REPOSITORY_ONLY')

    return result


def unique_contract_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate contract field: ' + key)
        result[key] = value
    return result


def static_contract(root: Path, source: str, record_type: str) -> dict:
    record = json.loads(local_path(root, source).read_text(encoding='utf-8'),
                        object_pairs_hook=unique_contract_pairs)
    if (not isinstance(record, dict) or type(record.get('schema_version')) is not int
            or record['schema_version'] != 2 or record.get('record_type') != record_type):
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


def contract_fields(value, required, optional, context):
    if not isinstance(value, dict) or not required.issubset(value):
        raise ValueError('Missing current catalog fields: ' + context)
    extra = value.keys() - required - optional
    if extra:
        raise ValueError('Unsupported current catalog fields: ' + context + ': ' + ', '.join(sorted(extra)))


def contract_text(value, context):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('Missing contract text: ' + context)


def contract_text_list(value, context):
    if not isinstance(value, list) or not value:
        raise ValueError('Missing contract text list: ' + context)
    for text in value:
        contract_text(text, context)


def contract_source(root, source, context, cache):
    contract_fields(source, {'path', 'heading'}, {'label'}, context + ' source')
    for field in source:
        contract_text(source[field], context + ' source ' + field)
    name = source['path']
    if name not in cache:
        path = local_path(root, name)
        if path.suffix != '.md' or not path.is_file():
            raise ValueError('Missing contract source: ' + name)
        cache[name] = path.read_text(encoding='utf-8')
    text = cache[name]
    headings = {match.group(1).strip().rstrip('#').strip()
                for match in re.finditer(r'^#{1,6} +(.+)$', text, re.MULTILINE)}
    if source['heading'] not in headings:
        raise ValueError('Missing source heading: ' + context + ': ' + source['heading'])
    if 'label' in source and source['label'] not in text:
        raise ValueError('Missing source label: ' + context + ': ' + source['label'])


def legacy_facets(root: Path) -> frozenset[str]:
    """The facet names `engine::legacy_facets` checks, read from its source."""
    text = local_path(root, LEGACY_FACETS_SOURCE).read_text(encoding='utf-8')
    start = text.find('pub fn legacy_facets(')
    end = text.find('\n}\n', start)
    if start < 0 or end < 0:
        raise ValueError('Missing legacy facet list: ' + LEGACY_FACETS_SOURCE)
    names = frozenset(re.findall(r'facet\("([a-z_]+)"', text[start:end]))
    if not names:
        raise ValueError('Missing legacy facet list: ' + LEGACY_FACETS_SOURCE)
    return names


def validate_binding_route(root: Path, binding: dict, context: str, facets: dict) -> None:
    """A binding names its route; an old or mixed one names what it uses of the old route."""
    if binding['route'] not in BINDING_ROUTES:
        raise ValueError('Invalid binding route: ' + context + ': ' + repr(binding['route']))
    uses = binding.get('old_route')
    if binding['route'] == 'engine':
        if uses is not None:
            raise ValueError('An engine binding names no old-route use: ' + context)
        return
    contract_text_list(uses, context + ' old_route')
    if len(set(uses)) != len(uses):
        raise ValueError('Duplicate old-route use: ' + context)
    unknown = [use for use in uses if use not in OLD_ROUTE_JOURNEYS]
    if unknown:
        if 'names' not in facets:
            facets['names'] = legacy_facets(root)
        unknown = [use for use in unknown if use not in facets['names']]
    if unknown:
        raise ValueError('Unknown old-route use (not a legacy facet or old journey): ' + context
                         + ': ' + ', '.join(unknown))


def validate_acceptance_routes(rows: list[dict], root: Path | None = None) -> dict[str, int]:
    """Validate descriptive bindings without running commands or inferring results."""
    counts: dict[str, int] = {}
    facets: dict = {}
    for row in rows:
        binding = row['current_binding']
        route = 'NO_CURRENT_BINDING' if binding is None else 'CURRENT_CHECK'
        if binding is not None:
            context = row['acceptance_id'] + ' current binding'
            contract_fields(binding, {'command', 'covers', 'limitations', 'route'},
                            {'inputs', 'old_route'}, context)
            for field in binding.keys() - {'old_route'}:
                contract_text(binding[field], context + ' ' + field)
            if root is not None:
                validate_binding_route(root, binding, context, facets)
            if re.search(r'(?<![\w-])--(?:compatibility|historical)(?![\w-])', binding['command']):
                raise ValueError('Historical replay is not a current acceptance binding: '
                                 + row['acceptance_id'])
        counts[route] = counts.get(route, 0) + 1
    return counts


def validate_frozen_case_ids(root: Path, cases: Collection[str]) -> None:
    """The catalog's case ids are exactly the frozen list, which is sorted and unique."""
    try:
        text = local_path(root, ACCEPTANCE_IDS).read_text(encoding='utf-8')
    except FileNotFoundError:
        raise ValueError('Missing frozen acceptance id list: ' + ACCEPTANCE_IDS) from None
    frozen = text.splitlines()
    if not text.endswith('\n') or frozen != sorted(set(frozen)) or '' in frozen:
        raise ValueError('The frozen acceptance id list is not one sorted unique id per line: '
                         + ACCEPTANCE_IDS)
    added, removed = sorted(set(cases) - set(frozen)), sorted(set(frozen) - set(cases))
    if added or removed:
        raise ValueError('The acceptance case set is frozen; change ' + ACCEPTANCE_IDS
                         + ' in the same commit to add or remove a case: added '
                         + (', '.join(added) or 'none') + '; removed ' + (', '.join(removed) or 'none'))


# Mechanical part of PASS criterion (b): a PASS binding names no native-only step.
NATIVE_ONLY_PART = re.compile(r'(?<![\w-])cargo(?![\w-])|tools\.tests\.|tools/test-[\w-]+\.sh'
                              r'|orders_merge_operator|(?<![\w-])-m unittest(?![\w-])')


def validate_case_result(case: dict) -> None:
    """PASS is the whole case; a subset pass is recorded only beside NOT_RUN."""
    key = case['acceptance_id']
    subset = case.get('subset_result')
    if case['verification_status'] == 'PASS':
        if case['current_binding'] is None:
            raise ValueError('PASS requires a current installed binding: ' + key)
        if subset is not None:
            raise ValueError('A PASS case has no separate subset result: ' + key)
        if NATIVE_ONLY_PART.search(case['current_binding']['command']):
            raise ValueError('A PASS binding cannot include a native-only step: ' + key)
    if subset is None:
        return
    context = key + ' subset result'
    if case['verification_status'] != 'NOT_RUN' or case['current_binding'] is None:
        raise ValueError('A subset result needs NOT_RUN and a current binding: ' + key)
    contract_fields(subset, {'status', 'cut', 'evidence', 'unmet'}, set(), context)
    if subset['status'] != 'PASS':
        raise ValueError('Invalid subset result status: ' + key)
    if not isinstance(subset['cut'], str) or not re.fullmatch(r'[0-9a-f]{8,40}', subset['cut']):
        raise ValueError('Invalid subset result cut: ' + key)
    contract_text(subset['evidence'], context + ' evidence')
    contract_text_list(subset['unmet'], context + ' unmet')


def pass_route(row: dict) -> str:
    """The count key of a PASS case: engine PASS is counted apart from old-route PASS."""
    route = row['current_binding']['route']
    return {'engine': 'PASS_ENGINE', 'old': 'PASS_OLD_ROUTE', 'mixed': 'PASS_MIXED_ROUTE'}[route]


def acceptance_status_counts(rows: list[dict]) -> dict[str, int]:
    """Count whole-case statuses and, separately, recorded subset passes.

    A PASS is counted by the route its binding exercises, so an old-route or
    mixed PASS is never part of the engine PASS count."""
    counts: dict[str, int] = {}
    for row in rows:
        status = row['verification_status']
        if status == 'NOT_RUN' and 'subset_result' in row:
            status = 'NOT_RUN_WITH_SUBSET_PASS'
        elif status == 'PASS':
            status = pass_route(row)
        counts[status] = counts.get(status, 0) + 1
    return counts


def route_report(rows: list[dict]) -> dict:
    """Strict PASS by route, and what each old or mixed binding uses of the old route."""
    by_route = {'PASS_ENGINE': 0, 'PASS_OLD_ROUTE': 0, 'PASS_MIXED_ROUTE': 0}
    bindings = {route: 0 for route in BINDING_ROUTES}
    cases, uses = [], {}
    for row in rows:
        binding = row['current_binding']
        if binding is None:
            continue
        bindings[binding['route']] += 1
        if row['verification_status'] == 'PASS':
            by_route[pass_route(row)] += 1
        if binding['route'] == 'engine':
            continue
        cases.append({'acceptance_id': row['acceptance_id'],
                      'verification_status': row['verification_status'],
                      'route': binding['route'], 'old_route': binding['old_route']})
        for use in binding['old_route']:
            uses.setdefault(use, []).append(row['acceptance_id'])
    return {'pass_by_route': by_route, 'bindings_by_route': bindings,
            'old_route_cases': cases,
            'cases_by_old_route_use': {use: uses[use] for use in sorted(uses)}}


def validate_contracts(root: Path):
    """Validate the current plan and reciprocal coverage without reading old authority."""
    items = static_contract(root, WORK_ITEMS, 'STATIC_WORK_ITEM_CONTRACTS')
    acceptance = static_contract(root, ACCEPTANCE, 'STATIC_ACCEPTANCE_CONTRACTS')
    contract_fields(items, {'schema_version', 'record_type', 'authority', 'release_task_id',
                           'milestones', 'tasks'}, {'scope', 'notes'}, WORK_ITEMS)
    contract_fields(acceptance, {'schema_version', 'record_type', 'authority', 'acceptance_cases'},
                    {'scope', 'notes', 'case_identity_notes'}, ACCEPTANCE)
    if items['authority'] != acceptance['authority']:
        raise ValueError('Current catalog authorities differ')
    authority = items['authority']
    contract_fields(authority, {'id', 'scope_path', 'approved_review_path', 'user_adjustments'},
                    set(), 'authority')
    contract_text(authority['id'], 'authority id')
    contract_text_list(authority['user_adjustments'], 'authority user adjustments')
    for field in ('scope_path', 'approved_review_path'):
        contract_text(authority[field], 'authority ' + field)
        if not local_path(root, authority[field]).is_file():
            raise ValueError('Missing current authority source: ' + authority[field])

    milestones = contract_index(items['milestones'], 'id')
    tasks = contract_index(items['tasks'], 'task_id')
    cases = contract_index(acceptance['acceptance_cases'], 'acceptance_id')
    contract_refs([items['release_task_id']], tasks, 'release task')
    cache = {}
    for key, milestone in milestones.items():
        contract_fields(milestone, {'id', 'title', 'source'}, set(), key)
        contract_text(milestone['title'], key + ' title')
        contract_source(root, milestone['source'], key, cache)

    pending = {}
    reverse = {key: set() for key in cases}
    for key, task in tasks.items():
        contract_fields(task, {'task_id', 'milestone', 'title', 'depends_on', 'deliverable',
                              'exit_criteria', 'acceptance_ids', 'source_refs', 'implementation_status'},
                        {'implementation_surfaces', 'parallel_start'}, key)
        contract_refs([task['milestone']], milestones, key + ' milestone')
        contract_refs(task['depends_on'], tasks, key + ' prerequisites')
        contract_refs(task['acceptance_ids'], cases, key + ' acceptance joins')
        if not task['acceptance_ids']:
            raise ValueError('Missing maintained acceptance joins: ' + key)
        for field in ('title', 'deliverable'):
            contract_text(task[field], key + ' ' + field)
        contract_text_list(task['exit_criteria'], key + ' exit criteria')
        if task['implementation_status'] not in {'NOT_STARTED', 'IN_PROGRESS', 'BLOCKED', 'COMPLETE'}:
            raise ValueError('Invalid implementation status: ' + key)
        if not isinstance(task['source_refs'], list) or not task['source_refs']:
            raise ValueError('Missing source references: ' + key)
        for source in task['source_refs']:
            contract_source(root, source, key, cache)
        if 'parallel_start' in task:
            contract_text(task['parallel_start'], key + ' parallel start')
        if 'implementation_surfaces' in task:
            contract_text_list(task['implementation_surfaces'], key + ' implementation surfaces')
            for path in task['implementation_surfaces']:
                local_path(root, path)
        pending[key] = set(task['depends_on'])
        for case in task['acceptance_ids']:
            reverse[case].add(key)
    while pending:
        ready = [key for key, deps in pending.items() if not deps]
        if not ready:
            raise ValueError('Maintained task dependency cycle')
        for key in ready:
            del pending[key]
        for deps in pending.values():
            deps.difference_update(ready)

    for key, case in cases.items():
        contract_fields(case, {'acceptance_id', 'family', 'source_case_id', 'title', 'expected_result',
                              'source', 'task_ids', 'verification_status', 'current_binding'},
                        {'adjustments', 'subset_result'}, key)
        for field in ('family', 'title', 'expected_result'):
            contract_text(case[field], key + ' ' + field)
        if case['source_case_id'] is not None:
            contract_text(case['source_case_id'], key + ' source case id')
        if 'adjustments' in case:
            contract_text_list(case['adjustments'], key + ' adopted adjustments')
        contract_refs(case['task_ids'], tasks, key + ' task joins')
        if not case['task_ids'] or not reverse[key]:
            raise ValueError('Missing acceptance owners: ' + key)
        if set(case['task_ids']) != reverse[key]:
            raise ValueError('Reciprocal acceptance join differs: ' + key)
        if case['verification_status'] not in {'NOT_RUN', 'PASS', 'FAIL', 'BLOCKED'}:
            raise ValueError('Invalid verification status: ' + key)
        validate_case_result(case)
        contract_source(root, case['source'], key, cache)
    validate_acceptance_routes(acceptance['acceptance_cases'], root)
    validate_frozen_case_ids(root, cases)
    return items, acceptance, tasks, cases


def task_contract_report(root: Path, task_id: str, include_tests: bool) -> dict:
    """Return current specifications only; never execute or reopen old authority."""
    items, _acceptance, tasks, cases = validate_contracts(root)
    if task_id not in tasks:
        raise ValueError('Unknown maintained task: ' + task_id)
    task = tasks[task_id]
    report = {
        'scope': 'STATIC_CONTRACT_LOOKUP_ONLY',
        'product_qualification': 'NOT_RUN',
        'contract_source': WORK_ITEMS,
        'contract': task,
        'authority': items['authority'],
    }
    if include_tests:
        report['acceptance_source'] = ACCEPTANCE
        report['acceptance_rows'] = [cases[key] for key in task['acceptance_ids']]
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1],
                        help='project root; defaults to the directory containing this tools folder')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('check-contracts', help='validate the current task and acceptance catalogs')
    commands.add_parser('route-report',
                        help='strict PASS by binding route, and the old-route uses of each '
                             'old or mixed case')
    task = commands.add_parser('task', help='show the current initial-release contract for one task')
    task.add_argument('task_id')
    task.add_argument('--tests', action='store_true', help='include all joined acceptance-register rows')
    tools = commands.add_parser('test-tools', help='run developer tests; skips exit nonzero')
    selection = tools.add_mutually_exclusive_group()
    selection.add_argument('--case', action='append', help='exact current test method; repeat to select more')
    selection.add_argument('--compatibility', action='store_true', help='explicit historical reader replay; not an initial-release gate')
    selection.add_argument('--module', action='append',
                           help='current owned cases in a tools/tests/test_*.py module; repeat to select more')
    tools.add_argument('--match', action='append', help='optional module case substring or glob; repeat to match any')
    tools.add_argument('--historical', action='store_true', help='opt in to archived recipes and evidence cases')
    tools.add_argument('--bind-source', action='store_true', help='include clean committed source identity for exact current cases')
    tools.add_argument('--list', action='store_true', help='list test IDs without executing tests')
    tools.add_argument('--durations', type=Path,
                       help='with --module: write each module\'s wall seconds to this TSV file')
    native = commands.add_parser('test-native', help='run exact fixture-dependent Rust controls')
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
                'tools_on_path': {name: shutil.which(name) for name in ['git', 'cargo', 'rustc', 'uv', 'node',
                                                                         'python3.14']},
                'python3.14_use': 'generates and checks the CLI reference pages (test-tools, '
                                  'public_docs.py); argparse help layout differs by Python minor version',
                'git_metadata_present': (root / '.git').exists(),
                'product_cargo_manifest_present': (root / 'Cargo.toml').is_file(),
                'note': 'Availability is not a supported target, version pin, or product qualification.',
            }, indent=2))
            return 0
        if args.command == 'test-tools':
            if (args.match or args.durations) and not args.module:
                raise ValueError('--match and --durations require --module')
            if args.module:
                if args.historical or args.bind_source:
                    raise ValueError('--module selects current cases without --historical or --bind-source')
                return run_tool_module(root, args.module, args.match, args.list, args.durations)
            if args.historical and (args.compatibility or not (args.list or args.case)):
                raise ValueError('--historical requires --list or an exact --case, not --compatibility')
            binding = None
            if args.bind_source:
                if (not args.case or args.historical or args.list
                        or root != Path(__file__).resolve().parents[1]):
                    raise ValueError('--bind-source requires exact current execution in the tool checkout')
                binding = committed_source_binding(root, sys.orig_argv if argv is None else
                                                   [sys.executable, str(Path(__file__).resolve()), *argv])
            if args.case or args.compatibility:
                return run_selected_tools(root, args.case, args.compatibility, args.list, args.historical, binding)
            return run_discovered_tools(root, args.list, args.historical)
        if args.command == 'test-native':
            from native_test_cases import run_native_cases
            return run_native_cases(root, args)
        if args.command == 'task':
            report = task_contract_report(root, args.task_id, args.tests)
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0
        if args.command == 'route-report':
            _items, acceptance, _tasks, _cases = validate_contracts(root)
            print(json.dumps({'status': 'PASS', 'scope': 'STATIC_CONTRACT_STRUCTURE_ONLY',
                              **route_report(acceptance['acceptance_cases']),
                              'product_qualification': 'NOT_RUN'}, indent=2))
            return 0
        if args.command == 'check-contracts':
            items, acceptance, tasks, cases = validate_contracts(root)
            print(json.dumps({'status': 'PASS', 'scope': 'STATIC_CONTRACT_STRUCTURE_ONLY',
                              'schema_version': 2, 'authority_id': items['authority']['id'],
                              'tasks': len(tasks), 'cases': len(cases),
                              'binding_counts': validate_acceptance_routes(acceptance['acceptance_cases']),
                              'status_counts': acceptance_status_counts(acceptance['acceptance_cases']),
                              'product_qualification': 'NOT_RUN'}, indent=2))
            return 0
    except (OSError, UnicodeError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as exc:
        print(json.dumps({'status': 'FAIL', 'error': str(exc)}, indent=2), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
