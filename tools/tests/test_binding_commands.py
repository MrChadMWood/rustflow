"""Every acceptance binding command names checks that exist at this checkout.

A binding command is evidence only if it runs as written. This module parses
each ``current_binding.command`` without executing it and resolves what it
names: repository files, Python modules and unittest names (imported on the
``sys.path`` the command itself would give the interpreter), unittest discover
directories and ``-k`` patterns, and cargo packages, targets, required
features and test-name filters. It also checks that a case's ``inputs`` text
declares the out-of-command inputs (``DECLARED_INPUTS``) that named checks need.
"""
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import tomllib
import unittest
from fnmatch import fnmatchcase
from pathlib import Path

from test_maintained_contracts import ACCEPTANCE, ROOT

# Repository scripts that run the rest of their argument list as a command.
WRAPPERS = frozenset(('tests/postgres_shared_deployment_fixture.sh',))
SEPARATORS = frozenset(('&&', '||', ';', '|', '&'))
PYTHON = re.compile(r'(?:.*/)?python(?:3(?:\.\d+)?)?')
ASSIGNMENT = re.compile(r'[A-Za-z_][A-Za-z0-9_]*=')
# Python options that consume the next word.
PYTHON_VALUE_OPTIONS = frozenset(('-W', '-X', '--check-hash-based-pycs'))
UNITTEST_VALUE_OPTIONS = frozenset(('-k', '--durations'))
CARGO_VALUE_OPTIONS = frozenset((
    '-j', '--jobs', '--features', '-F', '--target-dir', '--profile', '--target',
    '--manifest-path', '--message-format', '--color', '--config', '-Z',
))
LIBTEST_VALUE_OPTIONS = frozenset(('--skip', '--test-threads', '--format', '--color', '-Z'))


def split_segments(command):
    """The simple commands of a shell list, as word lists (quotes removed)."""
    lexer = shlex.shlex(command, posix=True, punctuation_chars='&|;')
    lexer.whitespace_split = True
    segment = []
    for word in lexer:
        if word in SEPARATORS:
            if segment:
                yield segment
            segment = []
        else:
            segment.append(word)
    if segment:
        yield segment


def _is_python(word):
    if word.startswith('$'):
        return 'python' in word.lower()
    return bool(PYTHON.fullmatch(word))


def _path_entries(value):
    return tuple(str((ROOT / entry).resolve()) for entry in value.split(':') if entry)


def checks(command):
    """The checks a command names: (kind, ...) tuples; see ``problems``."""
    for words in split_segments(command):
        yield from _segment_checks(words, {})


def _segment_checks(words, env):
    words = list(words)
    while True:
        while words and ASSIGNMENT.match(words[0]):
            name, _, value = words.pop(0).partition('=')
            env[name] = value
        if words[:1] == ['env']:
            words.pop(0)
            continue
        if words[:1] == ['unshare']:
            if '--' not in words:
                yield ('unknown', ' '.join(words))
                return
            words = words[words.index('--') + 1:]
            continue
        break
    if not words:
        return
    program = words[0]
    if program in ('bash', 'sh'):
        scripts = [word for word in words[1:] if not word.startswith('-')]
        if scripts:
            yield ('file', scripts[0])
        else:
            yield ('unknown', ' '.join(words))
    elif _is_python(program):
        # An installed interpreter imports rflow from the wheel; python/ is its source.
        installed = program.startswith('$') and 'installed' in program.lower()
        yield from _python_checks(words[1:], env, installed)
    elif program == 'cargo':
        yield from _cargo_checks(words[1:])
    elif '/' in program and not program.startswith(('$', '/')):
        yield ('file', program)
        if program in WRAPPERS:
            yield from _segment_checks(words[1:], dict(env))
    else:
        yield ('unknown', ' '.join(words))


def _python_checks(words, env, installed=False):
    flags = set()
    index = 0
    while index < len(words) and words[index].startswith('-') and words[index] not in ('-m', '-c'):
        word = words[index]
        if word in PYTHON_VALUE_OPTIONS:
            index += 2
            continue
        if not word.startswith('--'):
            flags.update(word[1:])
        index += 1
    if index >= len(words):
        yield ('unknown', 'python ' + ' '.join(words))
        return
    isolated = 'I' in flags
    path = () if isolated or 'E' in flags else _path_entries(env.get('PYTHONPATH', ''))
    if installed:
        path += _path_entries('python')
    word = words[index]
    if word in ('-m', '-c'):
        if index + 1 >= len(words):
            yield ('unknown', 'python ' + ' '.join(words))
            return
        value, rest = words[index + 1], words[index + 2:]
        cwd = () if isolated or 'P' in flags else (str(ROOT),)
        if word == '-m':
            path = cwd + path
            if value == 'unittest':
                yield from _unittest_checks(rest, path)
            else:
                yield ('module', path, value)
        elif 'unittest.main' in value:
            inserted = tuple(str((ROOT / entry).resolve()) for entry in
                             re.findall(r'''sys\.path\.insert\(\s*0\s*,\s*["']([^"']+)["']''', value))
            yield from _unittest_checks(rest, inserted + path)
        return
    yield ('file', word)


def _unittest_checks(words, path):
    if words[:1] == ['discover']:
        long = {'--start-directory': '-s', '--pattern': '-p', '--top-level-directory': '-t'}
        options = {'-s': '.', '-p': 'test*.py'}
        index = 1
        while index < len(words):
            option = long.get(words[index], words[index])
            if option in ('-s', '-p', '-t'):
                options[option] = words[index + 1]
                index += 2
            else:
                index += 1
        yield ('discover', options['-s'], options['-p'])
        return
    patterns, names = [], []
    index = 0
    while index < len(words):
        word = words[index]
        if word in UNITTEST_VALUE_OPTIONS:
            if word == '-k':
                patterns.append(words[index + 1])
            index += 2
        elif word.startswith('-'):
            index += 1
        else:
            # unittest also accepts a module's file path.
            if word.endswith('.py') and (ROOT / word).is_file():
                word = word[:-3].replace('/', '.')
            names.append(word)
            index += 1
    if not names:
        yield ('unknown', 'unittest with no test names: ' + ' '.join(words))
    for name in names:
        yield ('unittest', path, name, tuple(patterns))


def _cargo_checks(words):
    if words[:1] != ['test']:
        yield ('unknown', 'cargo ' + ' '.join(words))
        return
    words = words[1:]
    libtest = words[words.index('--') + 1:] if '--' in words else []
    words = words[:words.index('--')] if '--' in words else words
    packages, targets, features, filters = [], [], set(), []
    all_features = False
    index = 0
    while index < len(words):
        word = words[index]
        if word in ('-p', '--package'):
            packages.append(words[index + 1])
        elif word in ('--test', '--bin'):
            targets.append((word[2:], words[index + 1]))
        elif word == '--lib':
            targets.append(('lib', None))
        elif word in ('--features', '-F'):
            features.update(re.split(r'[ ,]+', words[index + 1].strip()))
        elif word == '--all-features':
            all_features = True
        elif not word.startswith('-'):
            filters.append(word)
            index += 1
            continue
        index += 2 if word in ('-p', '--package', '--test', '--bin') or word in CARGO_VALUE_OPTIONS else 1
    exact = False
    index = 0
    while index < len(libtest):
        word = libtest[index]
        if word == '--exact':
            exact = True
        elif word in LIBTEST_VALUE_OPTIONS:
            index += 1
        elif not word.startswith('-'):
            filters.append(word)
        index += 1
    if not packages:
        yield ('unknown', 'cargo test without -p: ' + ' '.join(words))
        return
    yield ('cargo', tuple(packages), tuple(targets), frozenset(features), all_features,
           tuple(filters), exact)


# ---------------------------------------------------------------------------
# Resolution


def _crates():
    crates = {}
    for manifest in (ROOT / 'crates').glob('*/Cargo.toml'):
        data = tomllib.loads(manifest.read_text())
        crates[data['package']['name']] = (manifest.parent, data)
    return crates


def _target(crate_dir, manifest, kind, name):
    """(source files, required features) of one target, or None when it does not exist."""
    if kind == 'lib':
        lib = crate_dir / manifest.get('lib', {}).get('path', 'src/lib.rs')
        if not lib.is_file():
            return None
        return [path for path in (crate_dir / 'src').rglob('*.rs')
                if 'bin' not in path.relative_to(crate_dir / 'src').parts[:1]], ()
    declared = {entry['name']: entry for entry in manifest.get(kind, [])}
    entry = declared.get(name, {})
    if kind == 'test':
        main = crate_dir / entry.get('path', f'tests/{name}.rs')
        folder = crate_dir / 'tests' / name
        if not main.is_file():
            main = folder / 'main.rs'
        if not main.is_file():
            return None
        return sorted(_module_tree(main) | set(folder.rglob('*.rs'))), tuple(
            entry.get('required-features', ()))
    # A binary shares its crate's module tree.
    candidates = [crate_dir / entry['path']] if 'path' in entry else [
        crate_dir / 'src/bin' / f'{name}.rs', crate_dir / 'src/bin' / name / 'main.rs']
    if name == manifest['package']['name'] and 'path' not in entry:
        candidates.append(crate_dir / 'src/main.rs')
    if not any(path.is_file() for path in candidates):
        return None
    return list((crate_dir / 'src').rglob('*.rs')), tuple(entry.get('required-features', ()))


MOD_DECLARATION = re.compile(r'(?:#\[path\s*=\s*"([^"]+)"\]\s*)?(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;')


def _module_tree(root_file):
    """The files of a module tree, following ``mod name;`` (and ``#[path]``) from ``root_file``."""
    seen, pending = set(), [root_file.resolve()]
    while pending:
        path = pending.pop()
        if path in seen or not path.is_file():
            continue
        seen.add(path)
        for explicit, name in MOD_DECLARATION.findall(path.read_text()):
            if explicit:
                pending.append((path.parent / explicit).resolve())
                continue
            # A file reached by #[path] may own its children beside it or below its stem.
            for folder in (path.parent, path.parent / path.stem):
                pending.extend((folder / f'{name}.rs', folder / name / 'mod.rs'))
    return seen


def _names(files):
    names = set()
    for path in files:
        if path.is_file():
            names.update(re.findall(r'\b(?:fn|mod)\s+(\w+)', path.read_text()))
            names.add(path.stem)
            names.add(path.parent.name)
    return names


def _cargo_problems(packages, targets, features, all_features, filters, exact):
    crates = _crates()
    files, problems = [], []
    for package in packages:
        if package not in crates:
            problems.append(f'no crate named {package}')
            continue
        crate_dir, manifest = crates[package]
        implicit = not targets
        selected = targets or [('lib', None), *(('test', path.stem) for path in
                                                 (crate_dir / 'tests').glob('*.rs'))]
        for kind, name in selected:
            found = _target(crate_dir, manifest, kind, name)
            if found is None:
                continue
            missing = set(found[1]) - features
            if missing and not all_features:
                # Cargo skips an implicit target whose features are off and
                # refuses an explicitly selected one.
                if not implicit:
                    problems.append(f'{package} {kind} {name} requires features {sorted(missing)}')
                continue
            files.extend(found[0])
    for kind, name in targets:
        if kind != 'lib' and not any(
                _target(*crates[package], kind, name) is not None
                for package in packages if package in crates):
            problems.append(f'no {kind} target {name} in {", ".join(packages)}')
    if 'lib' in (kind for kind, _ in targets) and not any(
            _target(*crates[package], 'lib', None) is not None
            for package in packages if package in crates):
        problems.append(f'no library in {", ".join(packages)}')
    names = _names(files)
    for selector in filters:
        parts = [part for part in selector.split('::') if part]
        if not parts:
            continue
        *modules, last = parts
        missing = [part for part in modules if part not in names]
        if exact:
            missing += [] if last in names else [last]
        elif not any(last in name for name in names):
            missing.append(last)
        if missing:
            problems.append(f'filter {selector!r} matches no test ({", ".join(missing)} not found)')
    return problems


_RESOLVER = r'''
import importlib, json, sys, unittest
from fnmatch import fnmatchcase
path, items = json.loads(sys.stdin.read())
sys.path[:0] = path
out = []
for kind, name, patterns in items:
    try:
        if kind == 'module':
            importlib.import_module(name)
            out.append(None)
            continue
        loader = unittest.TestLoader()
        suite = loader.loadTestsFromName(name)
        if loader.errors:
            out.append(loader.errors[0].strip().splitlines()[-1])
            continue
        ids = []
        def walk(test):
            if isinstance(test, unittest.TestSuite):
                for child in test:
                    walk(child)
            else:
                ids.append(test.id())
        walk(suite)
        failed = [i for i in ids if i.startswith('unittest.loader._FailedTest')]
        if failed or not ids:
            out.append('no tests found' if not ids else failed[0])
            continue
        unmatched = [p for p in patterns
                     if not any(fnmatchcase(i, p if '*' in p else '*' + p + '*') for i in ids)]
        out.append('-k ' + ', '.join(unmatched) + ' selects nothing' if unmatched else None)
    except BaseException as error:
        out.append(f'{type(error).__name__}: {error}')
print(json.dumps(out))
'''


def _python_problems(path, items):
    """One problem (or None) per (kind, name, patterns) item, resolved on ``path``."""
    with tempfile.TemporaryDirectory() as scratch:
        result = subprocess.run(
            [sys.executable, '-I', '-B', '-c', _RESOLVER], input=json.dumps([list(path), items]),
            capture_output=True, text=True, cwd=scratch, check=False, timeout=600,
            env={key: value for key, value in os.environ.items() if not key.startswith('PYTHON')},
        )
    if result.returncode != 0:
        return [f'resolver failed: {result.stderr.strip()[-500:]}'] * len(items)
    return json.loads(result.stdout.splitlines()[-1])


def problems(commands):
    """{(owner, check): problem} for every check of ``commands`` ({owner: command}) that fails."""
    found = {}
    python = {}
    for owner, command in commands.items():
        for check in checks(command):
            kind = check[0]
            if kind == 'unknown':
                found[owner, check] = f'unrecognised command form: {check[1]}'
            elif kind == 'file':
                if not (ROOT / check[1]).is_file():
                    found[owner, check] = f'no file {check[1]}'
            elif kind == 'discover':
                start = ROOT / check[1]
                if not start.is_dir() or not any(fnmatchcase(path.name, check[2])
                                                  for path in start.rglob('*.py')):
                    found[owner, check] = f'discover -s {check[1]} -p {check[2]} finds no module'
            elif kind == 'cargo':
                failures = _cargo_problems(*check[1:])
                if failures:
                    found[owner, check] = '; '.join(failures)
            else:
                item = (kind, check[2], list(check[3]) if kind == 'unittest' else [])
                python.setdefault(check[1], {}).setdefault(tuple(map(str, item[:2])) + tuple(item[2]),
                                                           (item, []))[1].append((owner, check))
    for path, entries in python.items():
        values = list(entries.values())
        for (item, owners), problem in zip(values, _python_problems(path, [item for item, _ in values])):
            if problem:
                shown = ':'.join(os.path.relpath(entry, ROOT) for entry in path) or '(none)'
                for owner, check in owners:
                    found[owner, check] = f'{check[2]} on sys.path {shown}: {problem}'
    return found


# Inputs a named check needs that its command text does not supply: a check
# whose segment names the key needs each token in the case's ``inputs`` text
# (an environment variable may instead be assigned in that segment).
DECLARED_INPUTS = (
    ('tests/installed/ordinary_deferral.py', ('rustflow-source-',)),
    ('tests/installed/ordinary_keyed_seal_loss.py', ('flow-local.debug',)),
    ('wheel_installed_public_schedule_batch_then_empty', ('RF_M405_INSTALLED_FLOW',)),
    ('web/catalog/postgres_operator_fixture.sh', ('INSTALLED_FLOW', 'CATALOG_BROWSER_PYTHON')),
    ('web/app/tests/', ('npm ci --offline --ignore-scripts',)),
)


def undeclared_inputs(bindings):
    """{(owner, key, token)} for each ``DECLARED_INPUTS`` token a binding leaves undeclared.

    ``bindings`` maps an owner to its (command, inputs text).
    """
    found = set()
    for owner, (command, inputs) in bindings.items():
        for words in split_segments(command):
            env = {}
            for word in words:
                if not ASSIGNMENT.match(word):
                    break
                env[word.partition('=')[0]] = True
            for key, tokens in DECLARED_INPUTS:
                if not any(key in word for word in words):
                    continue
                for token in tokens:
                    if token in env or re.search(r'(?<![A-Za-z0-9_])' + re.escape(token), inputs):
                        continue
                    found.add((owner, key, token))
    return found


def binding_inputs():
    cases = json.loads((ROOT / ACCEPTANCE).read_text())['acceptance_cases']
    return {case['acceptance_id']: (case['current_binding']['command'],
                                    case['current_binding'].get('inputs', ''))
            for case in cases
            if case['current_binding'] and case['current_binding'].get('command')}


def binding_commands():
    cases = json.loads((ROOT / ACCEPTANCE).read_text())['acceptance_cases']
    return {case['acceptance_id']: case['current_binding']['command'] for case in cases
            if case['current_binding'] and case['current_binding'].get('command')}


class BindingCommandsResolve(unittest.TestCase):
    def test_every_binding_command_names_existing_checks(self):
        failures = problems(binding_commands())
        self.assertEqual(
            sorted(f'{owner}: {problem}' for (owner, _), problem in failures.items()), [],
            'acceptance binding commands that would not run as written')

    def test_every_binding_declares_the_inputs_its_checks_need(self):
        self.assertEqual(
            sorted(f'{owner}: {key} needs {token!r} in inputs'
                   for owner, key, token in undeclared_inputs(binding_inputs())), [],
            'acceptance bindings whose inputs omit what a named check needs')


class DeclaredInputs(unittest.TestCase):
    def test_a_missing_input_is_detected_unless_declared_or_assigned(self):
        command = ('python3 -B tests/installed/ordinary_deferral.py "$wheel" && cargo test -p flow-cli '
                   '--test schedule_operator -- --exact wheel_installed_public_schedule_batch_then_empty')
        self.assertEqual(undeclared_inputs({'X': (command, 'A wheel.')}), {
            ('X', 'tests/installed/ordinary_deferral.py', 'rustflow-source-'),
            ('X', 'wheel_installed_public_schedule_batch_then_empty', 'RF_M405_INSTALLED_FLOW')})
        self.assertEqual(undeclared_inputs({'X': (
            'RF_M405_INSTALLED_FLOW="$flow" ' + command.split(' && ')[1] + ' && ' + command.split(' && ')[0],
            'rustflow-source-<cut>.tar.gz beside the wheel.')}), set())
        # A longer name that merely contains the token does not declare it.
        self.assertEqual(undeclared_inputs({'X': (
            'bash web/catalog/postgres_operator_fixture.sh',
            'RF_M405_INSTALLED_FLOW and CATALOG_BROWSER_PYTHON.')}),
            {('X', 'web/catalog/postgres_operator_fixture.sh', 'INSTALLED_FLOW')})



class CommandParsing(unittest.TestCase):
    def check(self, command):
        return list(problems({'X': command}).values())

    def test_segments_respect_quotes_and_separators(self):
        self.assertEqual(list(split_segments(
            'A="${B:?a b}" python3 -B x.py "$w" && cargo test -p c -- --exact a::b; bash s.sh')),
            [['A=${B:?a b}', 'python3', '-B', 'x.py', '$w'],
             ['cargo', 'test', '-p', 'c', '--', '--exact', 'a::b'], ['bash', 's.sh']])

    def test_existing_checks_resolve(self):
        self.assertEqual(self.check(
            'PYTHONPATH=python:tools/tests "$python" -B -m unittest '
            'tools.tests.test_binding_commands.CommandParsing.test_existing_checks_resolve'
            ' && python3 -B -m unittest discover -s tools/tests -p test_binding_commands.py'
            ' && tests/postgres_shared_deployment_fixture.sh python3.14 -E -s -B '
            'tests/installed/shared_deployment_control.py "$wheel"'
            ' && cargo test --offline -p flow-cli --test schedule_operator -- --ignored --exact '
            'installed_public_batch_capture::wheel_installed_public_schedule_batch_then_empty'
            ' && cargo test -p flow-engine --features conformance --test memory_conformance'), [])

    def test_a_module_that_needs_an_absent_path_entry_is_detected(self):
        # test_binding_commands imports test_maintained_contracts from tools/tests.
        [problem] = self.check('PYTHONPATH=python python3 -B -m unittest '
                               'tools.tests.test_binding_commands')
        self.assertIn("No module named 'test_maintained_contracts'", problem)

    def test_isolated_mode_ignores_pythonpath(self):
        [problem] = self.check('PYTHONPATH=tools/tests python3 -I -m unittest test_binding_commands')
        self.assertIn('test_binding_commands', problem)

    def test_missing_names_are_detected(self):
        for command, expected in (
                ('PYTHONPATH=tools/tests python3 -m unittest test_binding_commands.CommandParsing.test_gone',
                 'test_gone'),
                ('PYTHONPATH=tools/tests python3 -m unittest -k no_such_case test_binding_commands',
                 'no_such_case'),
                ('python3 -B tests/installed/no_such_journey.py "$wheel"', 'no file'),
                ('python3 -m unittest discover -s tools/tests -p test_no_such.py', 'finds no module'),
                ('cargo test -p flow-cli --test no_such_target', 'no test target'),
                ('cargo test -p no-such-crate --lib', 'no crate'),
                ('cargo test -p flow-cli --test schedule_operator -- --exact no_such_case_anywhere',
                 'no_such_case_anywhere'),
                ('cargo test -p flow-store --lib not_a_module::claim_race', 'not_a_module'),
                ('cargo test -p flow-engine --test memory_conformance', 'requires features'),
                ('docker run postgres', 'unrecognised')):
            with self.subTest(command=command):
                [problem] = self.check(command)
                self.assertIn(expected, problem)


if __name__ == '__main__':
    unittest.main()
