#!/usr/bin/env python3
"""Observe the prepared isolated interpreter's location; no installs or upgrades."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def main():
    executable = Path(sys.executable).resolve()
    if not executable.samefile(ROOT/'.venv-dev/bin/python'): raise SystemExit('Use prepared Python')
    with executable.open('rb') as stream: digest = hashlib.file_digest(stream,'sha256').hexdigest()
    expected = json.loads((ROOT/'contracts/python-bootstrap-interpreter.json').read_text())
    if digest != expected['interpreter_sha256']: raise SystemExit('Interpreter identity changed')
    result = subprocess.run([str(executable),'-I','-S','-B','-c',
        'import json,sys; print(json.dumps(dict(prefix=sys.prefix,exec_prefix=sys.exec_prefix,paths=sys.path)))'],
        capture_output=True,text=True,timeout=10,check=True,env={})
    if result.stderr: raise SystemExit('Isolated interpreter emitted startup diagnostics: '+result.stderr)
    data = {'scope':'INTERNAL_PREPARED_INTERPRETER_LOCATION','executable':str(executable),
        'interpreter_digest':'sha256:'+digest,**json.loads(result.stdout),
        'stdlib_content_qualification':'NOT_COMPLETE'}
    destination = ROOT/'contracts/python-bootstrap-location.json'
    if destination.exists(): raise SystemExit('Refusing to overwrite existing location evidence')
    destination.write_text(json.dumps(data,indent=2)+'\n')
    print(json.dumps(data,indent=2))


if __name__ == '__main__':
    main()
