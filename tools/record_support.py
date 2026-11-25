"""Shared execution and Git identity mechanics, without proof policy."""

import hashlib
import json
import os
import subprocess
import sys


def forward_fixed_test_input(env):
    # Test harnesses validate the explicit input against the current pin.
    name = 'RUSTFLOW_TEST_FIXED_PYTHON'
    if name in os.environ:
        env[name] = os.environ[name]


def git_bytes(root, *args):
    return subprocess.check_output(['git', *args], cwd=root)


def source_names(root):
    return sorted(set(git_bytes(root, 'ls-files', '--cached', '--others',
                                '--exclude-standard', '-z').decode().split('\0')) - {''})


def git_identity(root):
    return dict(revision=git_bytes(root, 'rev-parse', 'HEAD').decode().strip(),
                index_sha256=hashlib.sha256(git_bytes(root, 'ls-files', '--stage', '-z')).hexdigest())


def clean_git_tree(root):
    flags = git_bytes(root, 'ls-files', '-v', '-z').split(b'\0')
    return (not any(entry.startswith(b'S ') or entry[:1].islower() for entry in flags)
            and not git_bytes(root, 'status', '--porcelain', '-z', '--untracked-files=all'))


def source_changed(root, identity, snapshot, before):
    if git_identity(root) != identity:
        return True
    try:
        return snapshot() != before
    except OSError:
        # A file present in the initial snapshot may disappear during a run.
        # Refuse proof credit, but let callers retain the failed run receipt.
        return True


def tool_command(*args, python=sys.executable):
    return [python, '-B', 'tools/project.py', *args]


def suite_passes(row, scope):
    """Validate a maintained result, not merely the planned ID list."""
    if row.get('exit_code') != 0 or row.get('timeout'):
        return set()
    try:
        report = json.loads(row['stdout'])
        cases = report['cases']
        outcomes = report['case_outcomes']
        passed = {entry['case'] for entry in outcomes if entry['status'] == 'PASS'}
        if (report['scope'] == scope and report['status'] == 'PASS' and cases
                and all(isinstance(case, str) for case in cases)
                and len(passed) == len(cases) == len(outcomes) == report['tests_run']
                and passed == set(cases) and not report['fixture_outcomes']
                and all(report[key] == 0 for key in ('cases_not_run', 'errors', 'failures', 'skips'))):
            return passed
    except (ValueError, KeyError, TypeError):
        pass
    return set()


def historical_exit(task):
    """Do not turn a structural current check into an old exit oracle."""
    print(json.dumps(dict(task_id=task, scope='TASK_EXIT_READINESS_ONLY', status='BLOCKED',
                          task_exit_recorded=False, product_qualification=False,
                          input_errors=['HISTORICAL_RECIPE_REQUIRES_RECORDED_CUT'],
                          reason='The historical reference and evidence checks are not maintained commands. '
                                 'Use the source cut and prerequisites recorded with the original recipe.'), indent=2))
    return 4


def read_native_packet(path, row, key, errors, *, require_cases=False):
    """A timed-out exporter can leave an incomplete file, never a witness."""
    if not path.is_file():
        return False
    try:
        packet = json.loads(path.read_bytes())
        if require_cases and (not isinstance(packet, dict)
                or not isinstance(packet.get('observations'), list)
                or any(not isinstance(item, dict) or not isinstance(item.get('case', ''), str)
                       for item in packet['observations'])):
            raise ValueError('Malformed observations')
    except (OSError, ValueError):
        errors.append('UNREADABLE_NATIVE_PACKET:' + key)
        return False
    row[key] = packet
    return True


def checked_review(root, path, source, errors):
    """A missing or changed review blocks credit, not receipt creation."""
    try:
        data = path.read_bytes()
    except OSError:
        errors.append('REVIEW_SOURCE_UNAVAILABLE')
        return None
    if source.get(str(path.relative_to(root))) != hashlib.sha256(data).hexdigest():
        errors.append('REVIEW_SOURCE_CHANGED')
        return None
    return data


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
