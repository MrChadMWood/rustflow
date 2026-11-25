"""Build the current checkout's native CLI for passive integration tests."""
import json
import os
from pathlib import Path
import subprocess


def build_current_cli(root: Path) -> Path:
    env = dict(os.environ)
    local_home = root / '.cargo-home'
    if local_home.is_dir():
        env.setdefault('CARGO_HOME', str(local_home))
    result = subprocess.run(
        ['cargo', 'build', '--locked', '--offline', '-p', 'flow-cli', '--bin', 'flow',
         '--message-format=json-render-diagnostics'],
        cwd=root, env=env, capture_output=True, text=True,
    )
    if result.returncode:
        raise AssertionError(result.stderr + result.stdout)
    manifest = (root / 'crates/flow-cli/Cargo.toml').resolve(strict=True)
    artifacts = [Path(message['executable'])
                 for message in map(json.loads, result.stdout.splitlines())
                 if message['reason'] == 'compiler-artifact'
                 and Path(message['manifest_path']).resolve() == manifest
                 and message['target']['kind'] == ['bin']
                 and message['target']['name'] == 'flow'
                 and message['executable']]
    if len(artifacts) != 1:
        raise AssertionError('Cargo did not report exactly one current flow executable')
    return artifacts[0].resolve(strict=True)
