"""Shared setup and command transport for current native SOURCE journeys."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile

from current_cli import build_current_cli
from wall_clock_profile import is_wall_clock_incidental, write_wall_clock_profile

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / 'profiles/candidates/builder-linux.json'


def build_journey_cli(cls, *, release=False):
    cls.observations = []
    cls.flow = build_current_cli(ROOT, release=release)


def setup_workspace(case):
    temp = tempfile.TemporaryDirectory(
        prefix='source-cli-', dir=os.environ.get('FLOW_NATIVE_TEST_FIXTURE_ROOT', ROOT / 'target')
    )
    case.addCleanup(temp.cleanup)
    case.root = Path(temp.name)
    case.workspace = case.root / 'workspace'
    case.source = case.root / 'ordinary source.py'
    case.marker = case.root / 'body'
    if is_wall_clock_incidental(case):
        case.profile = write_wall_clock_profile(
            getattr(case, 'profile', PROFILE), case.root / 'wall-clock-profile.json'
        )
    initialized = subprocess.run(
        [str(case.flow), 'init', '--workspace', str(case.workspace),
         '--profile', str(getattr(case, 'profile', PROFILE)), '--candidate-profile',
         '--intent', 'command:r128:' + 'a' * 32, '--json'],
        capture_output=True, text=True, timeout=10,
    )
    if initialized.returncode != 0:
        raise AssertionError(initialized.stdout + initialized.stderr)
    case.source.write_text(f'''from pathlib import Path
from flow_sdk import DAG,task
@task
def produce():
    Path({str(case.marker)!r}).open('a').write('produce\\n')
    return 7
@task
def consume(value):
    Path({str(case.marker)!r}).open('a').write('consume\\n')
    return value+1
with DAG('ordinary') as workflow:
    consume(produce())
''')


def source_argv(case, operation='run', intent=None, trust=True, interpreter=None):
    argv = [str(case.flow), operation]
    if operation != 'inspect':
        argv += [str(case.source), '--interpreter', interpreter or sys.executable]
    argv += ['--workspace', str(case.workspace), '--profile', str(getattr(case, 'profile', PROFILE)),
             '--candidate-profile', '--intent', intent or 'command:r128:' + 'b' * 32, '--json']
    if trust and operation != 'inspect':
        argv += ['--trust-project']
    return getattr(case, 'command_prefix', []) + argv


def call_source(case, operation='run', intent=None, trust=True, interpreter=None):
    argv = case.argv(operation, intent, trust, interpreter)
    environment = (
        {'PATH': '/nonexistent', 'HOME': str(case.root)}
        if operation == 'inspect' else getattr(case, 'environment', None)
    )
    result = subprocess.run(argv, capture_output=True, text=True, timeout=20, env=environment)
    case.observations.append(dict(case=case.id(), argv=argv, exit_code=result.returncode,
                                  stdout=result.stdout, stderr=result.stderr))
    return result
