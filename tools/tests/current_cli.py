"""Select current-source native executables from Cargo's build messages."""
import json
import os
from pathlib import Path
import subprocess


def build_current_cli(root: Path, *, release: bool = False) -> Path:
    return _build_executable(root, 'flow-cli', 'bin', 'flow', release=release)


def build_current_example(root: Path, package: str, name: str) -> Path:
    return _build_executable(root, package, 'example', name)


def _build_executable(root: Path, package: str, kind: str, name: str,
                      *, release: bool = False) -> Path:
    env = dict(os.environ)
    local_home = root / '.cargo-home'
    if local_home.is_dir():
        env.setdefault('CARGO_HOME', str(local_home))
    args = ['cargo', 'build', '--locked', '--offline', '-p', package,
            f'--{kind}', name, '--message-format=json-render-diagnostics']
    if release:
        args.append('--release')
    result = subprocess.run(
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
