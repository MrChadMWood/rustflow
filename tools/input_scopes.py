#!/usr/bin/env python3
"""Version 3 input scopes for developer evidence; never runtime acceptance.

Unknown repository files are conservative build AND verification inputs. Scope
membership is not inferred only from suffixes: Rust include! assets are resolved
and promoted transitively. Dynamic includes need an explicit future contract.
"""
import hashlib
import argparse
import json
from pathlib import Path, PurePosixPath
import re
import tomllib

from record_support import source_names

VERSION = 3
POLICY = 'CONSERVATIVE_UNKNOWN_WITH_PROVENANCE_BOUND_ARTIFACT_DATA_STATIC_CARGO_AND_ARCHIVE_MODULE_GUARD_V3'
# Raw rejected/experimental copies whose role is retained in the existing
# completion-selection reviews and format runs.
# Exact names, not wildcard exclusions: new files in these areas remain code.
RETAINED_RAW_COPIES = (
    'completion-selection-scan-workflows.rs',
    'completion-selection-scan-workflow_terminal_verification_tests.rs',
    'pure-candidate-loan-07-formatted/crates/flow-store/src/cohort_scope_author_tests.rs',
    'pure-candidate-loan-07-formatted/crates/flow-store/src/expansion_cohort_publication.rs',
    'pure-candidate-loan-08-before-format/crates/flow-store/src/cohort_scope_author_tests.rs',
    'pure-candidate-loan-08-before-format/crates/flow-store/src/expansion_cohort_publication.rs',
    # Removed regressing lazy-segment candidate, explicitly preserved as source
    # in completion-selection-prior-todo.md and launch-body-prior-todo.md.
    'history-segment-source.rs',
)
SCOPES = ('product', 'verification', 'control')
INCLUDE = re.compile(r'\binclude(?:_str|_bytes)?\s*!\s*\(')
LITERAL = re.compile(r'\s*"([^"\\]+)"\s*\)')
PATH_MODULE = re.compile(r'#\s*\[\s*path\s*=')
PATH_LITERAL = re.compile(r'\s*"([^"\\]+)"\s*\]')
# include_*!(concat!(env!("CARGO_MANIFEST_DIR"), "/relative")): relative to the crate.
MANIFEST_LITERAL = re.compile(
    r'\s*concat\s*!\s*\(\s*env\s*!\s*\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,\s*"/([^"\\]+)"\s*,?\s*\)\s*\)')


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def memberships(name):
    parts = PurePosixPath(name).parts
    if name.startswith('.opencode/opencode-loop/'):
        return ()
    if name in ('todo.md', 'AGENTS.md', 'STATUS.md', 'Decisions.md'):
        return ('control',)
    if name in ('ruff.toml', 'mypy.ini'):
        return ('verification', 'control')
    if parts[0] == 'docs':
        return ('verification', 'control')
    if parts[0] in ('qualification', 'tools', 'tests', 'benchmarks', 'xtask'):
        return ('verification',)
    if parts[0] == 'crates' and len(parts) > 2 and parts[2] in ('tests', 'benches', 'examples'):
        return ('verification',)
    # Profiles/contracts are conservative product inputs: several are embedded,
    # others govern permission, ABI and external images at launch.
    if parts[0] in ('crates', 'python', 'schemas', 'profiles', 'contracts', 'third_party'):
        return ('product', 'verification')
    return ('product', 'verification')


def retained_source_data(files, paths):
    """Recognize raw retained copies, not a second set of source dependencies.

    Apart from the exact reviewed raw-copy selections above, an archival role
    AND bytes matching a recorded Rust input are required. Unrecognized copies
    remain conservative code roots. All bytes, including the provenance, retain
    their ordinary scope memberships. Explicit code references override data.
    """
    boundary = 'ownlogs/management-20261111/'
    recorded_rust_bytes = set()

    def record(name, sha256):
        if isinstance(name, str) and name.endswith('.rs') and isinstance(sha256, str):
            recorded_rust_bytes.add(sha256)

    def visit(value):
        if isinstance(value, dict):
            record(value.get('path'), value.get('sha256'))
            for key, item in value.items():
                record(key, item)
                if isinstance(item, (dict, list)):
                    visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    for name in files:
        if (name.startswith(boundary) and name.endswith('.json')
            and any(word in PurePosixPath(name).name for word in ('source', 'before', 'manifest', 'provenance', '-native'))):
            try:
                visit(json.loads(paths[name].read_bytes()))
            except (ValueError, UnicodeError):
                # An unrecognized historical format cannot grant a data role.
                continue
    data = {boundary + name for name in RETAINED_RAW_COPIES if boundary + name in files}
    for name, entry in files.items():
        if not name.startswith(boundary) or not name.endswith('.rs'):
            continue
        archived = name[len(boundary):]
        if not any(role in archived for role in ('before', 'tested', '-source/', '-formatted/', '-rejected-source/', '-corrected-', '-failed-', '-traced-')):
            continue
        if entry['sha256'] in recorded_rust_bytes:
            data.add(name)
    return data


def cargo_code_roots(root, files, paths, groups=None):
    """Follow the active static Cargo graph, never every archived Cargo.toml.

    This is conservative source-root admission, not a Cargo feature resolver.
    Archive entry points explicitly refuse instead of granting them data status.
    """
    roots, visited = {}, {}

    def checked(base, value):
        if (not isinstance(value, str) or not value or '\\' in value
            or Path(value).is_absolute() or any(char in value for char in '*?[]')):
            raise ValueError('UNSUPPORTED_CARGO_PATH:' + str(value))
        candidate = base / value
        if any(parent.is_symlink() for parent in (candidate, *candidate.parents)):
            raise ValueError('SYMLINK_CARGO_INPUT:' + str(candidate))
        target = candidate.resolve()
        if not target.is_relative_to(root):
            raise ValueError('EXTERNAL_CARGO_INPUT:' + str(candidate))
        return target

    def listed(path):
        name = path.relative_to(root).as_posix()
        if name not in files:
            raise ValueError('UNLISTED_CARGO_INPUT:' + name)
        return name

    def select(path, scopes):
        name = listed(path)
        if name.startswith('ownlogs/management-20261111/'):
            raise ValueError('UNSUPPORTED_ARCHIVAL_CARGO_CODE_ROOT:' + name)
        roots.setdefault(name, set()).update(scopes)

    pending = [(root / 'Cargo.toml', set())] if (root / 'Cargo.toml').exists() or 'Cargo.toml' in files else []
    workspace_dependencies = {}
    while pending:
        manifest, inherited_scopes = pending.pop()
        name = listed(manifest)
        scopes = (set(memberships(name)) & {'product', 'verification'}) | inherited_scopes
        scopes = scopes or {'product', 'verification'}
        if name in visited and scopes <= visited[name]:
            continue
        scopes |= visited.get(name, set())
        visited[name] = scopes
        if groups is not None:
            for scope in scopes:
                groups[scope].add(name)
        if name.startswith('ownlogs/management-20261111/'):
            raise ValueError('UNSUPPORTED_ARCHIVAL_CARGO_MANIFEST:' + name)
        try:
            document = tomllib.loads(paths[name].read_text())
        except (ValueError, UnicodeError) as error:
            raise ValueError('INVALID_CARGO_MANIFEST:' + name) from error
        base = manifest.parent
        workspace = document.get('workspace', {})
        if not isinstance(workspace, dict) or (workspace and manifest != root / 'Cargo.toml'):
            raise ValueError('UNSUPPORTED_CARGO_WORKSPACE:' + name)
        if manifest == root / 'Cargo.toml':
            workspace_dependencies = workspace.get('dependencies', {})
            if not isinstance(workspace_dependencies, dict):
                raise ValueError('UNSUPPORTED_CARGO_DEPENDENCIES:' + name)
        exclusions = workspace.get('exclude', [])
        members = workspace.get('members', [])
        if not all(isinstance(values, list) and all(isinstance(x, str) for x in values)
                   for values in (members, exclusions)):
            raise ValueError('UNSUPPORTED_CARGO_MEMBERS:' + name)
        if any(any(char in pattern for char in '*?[]') for pattern in exclusions):
            raise ValueError('UNSUPPORTED_CARGO_EXCLUDE:' + name)
        for member in members:
            # Only workspace members are patterns; target/dependency paths are literal.
            if Path(member).is_absolute() or '..' in Path(member).parts or '\\' in member or '**' in member:
                raise ValueError('UNSUPPORTED_CARGO_MEMBER:' + member)
            matches = list(base.glob(member))
            if not matches:
                raise ValueError('UNRESOLVED_CARGO_MEMBER:' + member)
            for directory in matches:
                relative = directory.relative_to(base).as_posix()
                if relative not in {PurePosixPath(pattern).as_posix() for pattern in exclusions}:
                    pending.append((checked(base, relative) / 'Cargo.toml', set()))

        def dependencies(table):
            if not isinstance(table, dict):
                raise ValueError('UNSUPPORTED_CARGO_DEPENDENCIES:' + name)
            for dependency, specification in table.items():
                dependency_base = base
                if isinstance(specification, dict) and specification.get('workspace') is True:
                    if dependency not in workspace_dependencies:
                        raise ValueError('UNRESOLVED_CARGO_WORKSPACE_DEPENDENCY:' + dependency)
                    specification = workspace_dependencies[dependency]
                    dependency_base = root
                if isinstance(specification, dict) and 'path' in specification:
                    pending.append((checked(dependency_base, specification['path']) / 'Cargo.toml', scopes))
                elif not isinstance(specification, (str, dict)):
                    raise ValueError('UNSUPPORTED_CARGO_DEPENDENCY:' + dependency)

        targets = document.get('target', {})
        patches = document.get('patch', {})
        if not isinstance(targets, dict) or not isinstance(patches, dict):
            raise ValueError('UNSUPPORTED_CARGO_TABLE:' + name)
        for table in (document, *targets.values()):
            if not isinstance(table, dict):
                raise ValueError('UNSUPPORTED_CARGO_TABLE:' + name)
            for key in ('dependencies', 'dev-dependencies', 'build-dependencies'):
                dependencies(table.get(key, {}))
        for table in patches.values():
            dependencies(table)
        dependencies(document.get('replace', {}))
        package = document.get('package')
        if package is None:
            continue
        if not isinstance(package, dict):
            raise ValueError('UNSUPPORTED_CARGO_PACKAGE:' + name)
        if 'workspace' in package and checked(base, package['workspace']) != root:
            raise ValueError('UNSUPPORTED_CARGO_WORKSPACE:' + name)
        build = package.get('build', True)
        if isinstance(build, str):
            select(checked(base, build), scopes)
        elif type(build) is not bool:
            raise ValueError('UNSUPPORTED_CARGO_BUILD:' + name)
        elif build and (base / 'build.rs').exists():
            select(checked(base, 'build.rs'), scopes)
        for kind, directory, auto in (('lib', 'src', 'autolib'), ('bin', 'src/bin', 'autobins'),
                                      ('example', 'examples', 'autoexamples'), ('test', 'tests', 'autotests'),
                                      ('bench', 'benches', 'autobenches')):
            target_scopes = scopes if kind in ('lib', 'bin') else {'verification'}
            enabled = package.get(auto, True)
            if type(enabled) is not bool:
                raise ValueError('UNSUPPORTED_CARGO_AUTO_TARGET:' + name)
            defaults = ['src/lib.rs'] if kind == 'lib' else ['src/main.rs'] if kind == 'bin' else []
            if enabled:
                for relative in defaults:
                    if (base / relative).exists():
                        select(checked(base, relative), target_scopes)
                if kind != 'lib':
                    for pattern in (directory + '/*.rs', directory + '/*/main.rs'):
                        for path in base.glob(pattern):
                            select(checked(base, path.relative_to(base).as_posix()), target_scopes)
            targets = [document['lib']] if kind == 'lib' and 'lib' in document else document.get(kind, [])
            if not isinstance(targets, list) or not all(isinstance(item, dict) for item in targets):
                raise ValueError('UNSUPPORTED_CARGO_TARGET:' + name)
            for target in targets:
                if 'path' in target:
                    select(checked(base, target['path']), target_scopes)
                else:
                    target_name = target.get('name', package.get('name') if kind in ('lib', 'bin') else None)
                    if not isinstance(target_name, str) or '/' in target_name or '\\' in target_name:
                        raise ValueError('UNRESOLVED_CARGO_TARGET:' + name)
                    candidates = defaults + [directory + '/' + target_name + '.rs',
                                             directory + '/' + target_name + '/main.rs']
                    found = {checked(base, item) for item in candidates if (base / item).is_file()}
                    if len(found) != 1:
                        raise ValueError('UNRESOLVED_CARGO_TARGET:' + name)
                    select(found.pop(), target_scopes)
    return roots


def capture(root, names=None):
    root = Path(root).resolve(strict=True)
    if names is None:
        names = source_names(root)
    names = sorted(set(names))
    files, paths = {}, {}
    groups = {scope: set() for scope in SCOPES}
    for name in names:
        part = PurePosixPath(name)
        if not name or part.is_absolute() or '..' in part.parts or '\\' in name or part.as_posix() != name:
            raise ValueError('UNSAFE_INPUT_PATH:' + name)
        selected = memberships(name)
        if not selected:
            continue
        path = root / name
        if any(parent.is_symlink() for parent in (path, *path.parents) if parent != root and parent.is_relative_to(root)):
            raise ValueError('SYMLINK_INPUT:' + name)
        if not path.is_file():
            raise ValueError('MISSING_INPUT:' + name)
        content = path.read_bytes()
        files[name] = dict(sha256=hashlib.sha256(content).hexdigest(), size_bytes=len(content),
                           executable=bool(path.stat().st_mode & 0o111))
        paths[name] = path
        for scope in selected:
            groups[scope].add(name)
    cargo_roots = cargo_code_roots(root, files, paths, groups)
    for name, scopes in cargo_roots.items():
        for scope in scopes:
            groups[scope].add(name)
    pending = list(groups['product'] | groups['verification'])
    artifact_data = retained_source_data(files, paths)
    rust_inputs = ({name for name in pending if name.endswith('.rs')} - artifact_data) | cargo_roots.keys()
    visited = set()
    edges = {}
    while pending:
        name = pending.pop()
        if name in visited or name not in rust_inputs:
            continue
        visited.add(name)
        text = paths[name].read_text()
        # An activated archived module can load implicit children which this
        # static include mapper does not resolve. Refuse rather than let a
        # child's data role hide its compiled inputs. Token matching deliberately
        # also refuses inline modules and occurrences in comments/strings.
        if name.startswith('ownlogs/management-20261111/') and re.search(r'\bmod\b', text):
            raise ValueError('UNSUPPORTED_ARCHIVAL_MODULE_TRAVERSAL:' + name)
        targets = set()
        references = [(match, LITERAL, bool(re.match(r'include\s*!', text[match.start():match.end()])))
                      for match in INCLUDE.finditer(text)]
        references += [(match, PATH_LITERAL, True) for match in PATH_MODULE.finditer(text)]
        # A #[path = "dir"] inline module: nested #[path] attributes resolve
        # inside that directory; its own `mod` children are ordinary Cargo code.
        module_dirs = []
        for match, syntax, code in sorted(references, key=lambda item: item[0].start()):
            literal = syntax.match(text, match.end())
            base = paths[name].parent
            if syntax is PATH_LITERAL and literal is not None:
                if (base / literal[1]).is_dir() and not (base / literal[1]).is_symlink():
                    module_dirs.append(base / literal[1])
                    continue
                base = next((folder for folder in reversed(module_dirs)
                             if (folder / literal[1]).is_file()), base)
            if literal is None and syntax is LITERAL:
                literal = MANIFEST_LITERAL.match(text, match.end())
                base = next((parent for parent in paths[name].parents
                             if (parent / 'Cargo.toml').is_file()), None) if literal else None
            if literal is None or base is None:
                raise ValueError('UNRESOLVED_EMBEDDED_INPUT:' + name)
            candidate = base / literal[1]
            if any(parent.is_symlink() for parent in (candidate, *candidate.parents)):
                raise ValueError('SYMLINK_EMBEDDED_INPUT:' + name)
            target = candidate.resolve()
            if not target.is_relative_to(root):
                raise ValueError('EXTERNAL_EMBEDDED_INPUT:' + name)
            relative = target.relative_to(root).as_posix()
            if relative not in files:
                raise ValueError('UNLISTED_EMBEDDED_INPUT:' + relative)
            targets.add(relative)
            if code:
                rust_inputs.add(relative)
            pending.append(relative)
        edges[name] = targets
    # Fixed point handles include! chains and a shared embedded asset reached by
    # both product and verification code, regardless of enumeration order.
    for scope in ('product', 'verification'):
        todo = list(groups[scope])
        while todo:
            for target in edges.get(todo.pop(), ()):
                if target not in groups[scope]:
                    groups[scope].add(target)
                    todo.append(target)
    result = dict(schema_version=VERSION, scope='VERSIONED_REPOSITORY_INPUT_SCOPES',
                  policy=POLICY)
    for scope in SCOPES:
        entries = {name: files[name] for name in sorted(groups[scope])}
        result[scope] = dict(files=entries, sha256=digest(entries))
    return result


def changes(before, after):
    result = {}
    for scope in SCOPES:
        old, new = before[scope]['files'], after[scope]['files']
        result[scope] = dict(added=sorted(new.keys() - old.keys()), removed=sorted(old.keys() - new.keys()),
                             changed=sorted(name for name in old.keys() & new.keys() if old[name] != new[name]))
    return result


def reusable_build(before, after, old_environment, new_environment):
    """Input equivalence only, not artifact authenticity or permission to skip tests."""
    if old_environment != new_environment:
        return False
    for manifest in (before, after):
        if not valid_manifest(manifest):
            return False
    return before['product'] == after['product']


def valid_manifest(manifest):
    if (not isinstance(manifest, dict) or type(manifest.get('schema_version')) is not int
        or manifest['schema_version'] != VERSION
        or manifest.get('scope') != 'VERSIONED_REPOSITORY_INPUT_SCOPES'
        or manifest.get('policy') != POLICY):
        return False
    for scope in SCOPES:
        group = manifest.get(scope)
        if not isinstance(group, dict) or set(group) != {'files', 'sha256'}:
            return False
        files = group['files']
        if not isinstance(files, dict) or (scope == 'product' and not files):
            return False
        for name, entry in files.items():
            if (not isinstance(name, str) or not name or PurePosixPath(name).is_absolute()
                or '..' in PurePosixPath(name).parts or '\\' in name
                or PurePosixPath(name).as_posix() != name):
                return False
            if not isinstance(entry, dict) or set(entry) != {'sha256', 'size_bytes', 'executable'}:
                return False
            if (not isinstance(entry['sha256'], str) or not re.fullmatch(r'[0-9a-f]{64}', entry['sha256'])
                or type(entry['size_bytes']) is not int or entry['size_bytes'] < 0
                or type(entry['executable']) is not bool):
                return False
        if group['sha256'] != digest(files):
            return False
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument('--manifest', action='store_true')
    args = parser.parse_args()
    manifest = capture(args.root)
    report = manifest if args.manifest else dict(schema_version=VERSION, scope=manifest['scope'],
        inputs={scope: dict(sha256=manifest[scope]['sha256'], files=len(manifest[scope]['files'])) for scope in SCOPES},
        product_qualification='NOT_RUN')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
