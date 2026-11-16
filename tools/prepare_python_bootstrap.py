#!/usr/bin/env python3
"""Capture the already prepared dev interpreter for the internal bootstrap lane."""
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]


def main():
    executable = Path(sys.executable).resolve()
    if not executable.samefile(ROOT/'.venv-dev/bin/python'):
        raise SystemExit('Run using the existing prepared .venv-dev/bin/python')
    with executable.open('rb') as stream:
        digest = hashlib.file_digest(stream,'sha256').hexdigest()
    contract = {'scope':'INTERNAL_PREPARED_PYTHON_BOOTSTRAP_CANDIDATE',
        'implementation':sys.implementation.name,'version':list(sys.version_info[:3]),
        'interpreter_sha256':digest,'prepared_entry':'.venv-dev/bin/python',
        'runtime_library_and_stdlib_qualification':'NOT_COMPLETE',
        'support_and_distribution_clearance':'NOT_RUN'}
    destination = ROOT/'contracts/python-bootstrap-interpreter.json'
    if destination.exists():
        raise SystemExit('Refusing to overwrite an existing interpreter identity; review a successor explicitly')
    destination.write_text(json.dumps(contract,indent=2)+'\n')
    print(json.dumps(contract,indent=2))


if __name__ == '__main__':
    main()
