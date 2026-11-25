"""Shared execution and Git identity mechanics, without proof policy."""

import hashlib
import subprocess


def git_bytes(root, *args):
    return subprocess.check_output(['git', *args], cwd=root)


def source_names(root):
    return sorted(set(git_bytes(root, 'ls-files', '--cached', '--others',
                                '--exclude-standard', '-z').decode().split('\0')) - {''})


def git_identity(root):
    return dict(revision=git_bytes(root, 'rev-parse', 'HEAD').decode().strip(),
                index_sha256=hashlib.sha256(git_bytes(root, 'ls-files', '--stage', '-z')).hexdigest())


def source_changed(root, identity, snapshot, before):
    return git_identity(root) != identity or snapshot() != before


def run_command(argv, *, cwd, env=None, timeout, retain_timeout=False):
    """Record the process exit as-is. A timeout is not a numeric child exit."""
    try:
        result = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as failure:
        if not retain_timeout:
            raise
        return dict(argv=argv, exit_code=None, stdout=(failure.stdout or b'').decode(errors='replace'),
                    stderr=(failure.stderr or b'').decode(errors='replace'), timeout=True)
    return dict(argv=argv, exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr)
