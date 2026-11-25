#!/usr/bin/env python3
"""Verify explicit fixed-lane test input and, on request, the private observation."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess

ROOT = Path(__file__).resolve().parents[1]
FIXED_TEST_ENV = 'RUSTFLOW_TEST_FIXED_PYTHON'
OBSERVATION_SHA256 = '26cda76fc85212dc70176741189767040ffea2debe260fc2c6156af6f3084c25'


def fixed_test_interpreter(value=None):
    """Derive expectations from the reviewed pin, never from a worker hello."""
    if value is None:
        value = os.environ.get(FIXED_TEST_ENV)
    if not value or not Path(value).is_absolute():
        raise ValueError(f'Supply an absolute fixed interpreter path via {FIXED_TEST_ENV}')
    executable = Path(value).resolve(strict=True)
    pin = json.loads((ROOT/'contracts/python-fixed-runtime.json').read_bytes())
    if (pin['scope'] != 'INTERNAL_CPYTHON_313_FIXED_RUNTIME_V1'
            or pin['canonical_executable_sha256'] != 'sha256:'+hashlib.sha256(os.fsencode(executable)).hexdigest()):
        raise ValueError('INTERPRETER_LOCATION_MISMATCH')
    with os.fdopen(os.open(executable, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), 'rb') as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError('INTERPRETER_IO')
        digest = hashlib.sha256()
        remaining = (64 << 20) + 1
        while remaining and (chunk := stream.read(min(remaining, 65536))):
            remaining -= len(chunk)
            digest.update(chunk)
        if not remaining:
            raise ValueError('RESOURCE_LIMIT')
    if 'sha256:'+digest.hexdigest() != pin['interpreter_digest']:
        raise ValueError('INTERPRETER_IDENTITY_MISMATCH')
    root = executable.parent.parent
    return dict(scope='INTERNAL_PREPARED_INTERPRETER_LOCATION', executable=str(executable),
                interpreter_digest=pin['interpreter_digest'], prefix=str(root), exec_prefix=str(root),
                paths=[str(root/p) for p in ('lib/python313.zip', 'lib/python3.13', 'lib/python3.13/lib-dynload')],
                stdlib_content_qualification='NOT_COMPLETE')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--interpreter', required=True)
    parser.add_argument('--record', required=True, type=Path, help='exact private historical observation')
    args = parser.parse_args()
    retained = args.record.read_bytes()
    if hashlib.sha256(retained).hexdigest() != OBSERVATION_SHA256:
        raise SystemExit('Historical observation bytes changed')
    expected = fixed_test_interpreter(args.interpreter)
    if expected != json.loads(retained):
        raise SystemExit('Fixed pin does not reconstruct the historical observation')
    result = subprocess.run([expected['executable'], '-I', '-S', '-B', '-c',
        'import json,sys; print(json.dumps(dict(prefix=sys.prefix,exec_prefix=sys.exec_prefix,paths=sys.path)))'],
        capture_output=True, text=True, timeout=10, check=True, env={})
    if result.stderr or json.loads(result.stdout) != {key: expected[key] for key in ('prefix', 'exec_prefix', 'paths')}:
        raise SystemExit('Isolated startup differs from the historical observation')
    print('Fixed pin and isolated startup match the retained observation')


if __name__ == '__main__':
    main()
