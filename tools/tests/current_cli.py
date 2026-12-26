"""Select current-source native executables from Cargo's build messages."""
from functools import cache
import hashlib
import json
import os
from pathlib import Path
import subprocess

# Bound at import: a test that patches subprocess.run still builds for real.
_run = subprocess.run


def build_current_cli(root: Path, *, release: bool = False, legacy_setting: str | None = None) -> Path:
    setting = 'RUSTFLOW_CURRENT_' + ('RELEASE' if release else 'DEBUG') + '_CLI'
    if legacy_setting and any(key in os.environ for key in (legacy_setting, legacy_setting + '_SHA256')):
        if any(key in os.environ for key in (setting, setting + '_SHA256')):
            raise AssertionError(f'Supply only one of {setting} and {legacy_setting}')
        setting = legacy_setting
    path, digest = os.environ.get(setting), os.environ.get(setting + '_SHA256')
    if path is not None or digest is not None:
        if not path or not digest or not Path(path).is_absolute():
            raise AssertionError(f'{setting} and {setting}_SHA256 require an absolute path and SHA-256')
        executable = Path(path).resolve(strict=True)
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise AssertionError(f'{setting} is not an executable file: {executable}')
        with executable.open('rb') as stream:
            actual = hashlib.file_digest(stream, 'sha256').hexdigest()
        if actual != digest:
            raise AssertionError(f'{setting} SHA-256 mismatch: {executable}')
        readers = json.loads((root / 'tests/fixtures/compatibility/readers.json').read_bytes())
        if any(reader['sha256'] == actual for reader in readers.values()):
            raise AssertionError(f'{setting} identifies a pinned compatibility executable, not current: {executable}')
        return executable
    return _build_executable(root, 'flow-cli', 'bin', 'rflow', release=release)


def build_current_example(root: Path, package: str, name: str, *, release: bool = False) -> Path:
    return _build_executable(root, package, 'example', name, release=release)


def build_current_binary(root: Path, package: str, name: str, *, release: bool = False) -> Path:
    return _build_executable(root, package, 'bin', name, release=release)


@cache  # One Cargo invocation per executable/profile in this test process.
def _build_executable(root: Path, package: str, kind: str, name: str,
                      *, release: bool = False) -> Path:
    env = dict(os.environ)
    args = ['cargo', 'build', '--locked', '--offline', '-p', package,
            f'--{kind}', name, '--message-format=json-render-diagnostics']
    if release:
        args.append('--release')
    result = _run(
        args,
        cwd=root, env=env, capture_output=True, text=True,
    )
    if result.returncode:
        raise AssertionError(result.stderr + result.stdout)
    manifest = (root / 'crates' / package / 'Cargo.toml').resolve(strict=True)
    artifacts = [Path(message['executable'])
                 for message in map(json.loads, result.stdout.splitlines())
                 if message['reason'] == 'compiler-artifact'
                 and Path(message['manifest_path']).resolve() == manifest
                 and message['target']['kind'] == [kind]
                 and message['target']['name'] == name
                 and message['executable']]
    if len(artifacts) != 1:
        raise AssertionError(f'Cargo did not report exactly one {package} {kind} {name} executable')
    return artifacts[0].resolve(strict=True)


@cache
def build_current_lib_tests(root: Path, package: str) -> Path:
    """The current source's unit-test executable of ``package``'s library."""
    result = _run(
        ['cargo', 'test', '--locked', '--offline', '-p', package, '--lib', '--no-run',
         '--message-format=json-render-diagnostics'],
        cwd=root, env=dict(os.environ), capture_output=True, text=True,
    )
    if result.returncode:
        raise AssertionError(result.stderr + result.stdout)
    manifest = (root / 'crates' / package / 'Cargo.toml').resolve(strict=True)
    artifacts = [Path(message['executable'])
                 for message in map(json.loads, result.stdout.splitlines())
                 if message['reason'] == 'compiler-artifact'
                 and Path(message['manifest_path']).resolve() == manifest
                 and message['target']['kind'] == ['lib']
                 and message['profile']['test']
                 and message['executable']]
    if len(artifacts) != 1:
        raise AssertionError(f'Cargo did not report exactly one {package} library test executable')
    return artifacts[0].resolve(strict=True)
