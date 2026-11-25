"""Build the current checkout's native CLI for passive integration tests."""
import os
from pathlib import Path
import subprocess


def build_current_cli(root: Path) -> Path:
    env = dict(os.environ)
    local_home = root / '.cargo-home'
    if local_home.is_dir():
        env.setdefault('CARGO_HOME', str(local_home))
    result = subprocess.run(
        ['cargo', 'build', '--locked', '--offline', '-p', 'flow-cli', '--bin', 'flow'],
        cwd=root, env=env, capture_output=True, text=True,
    )
    if result.returncode:
        raise AssertionError(result.stderr)
    return root / env.get('CARGO_TARGET_DIR', 'target') / 'debug/flow'
