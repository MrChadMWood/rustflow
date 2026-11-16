#!/usr/bin/env python3
"""Capture the already prepared interpreter ABI and finite internal builder profile."""
import hashlib
import json
from pathlib import Path
import struct
import sys
import sysconfig

ROOT = Path(__file__).resolve().parents[1]


def main():
    executable = Path(sys.executable).resolve()
    if not executable.samefile(ROOT/'.venv-dev/bin/python'):
        raise SystemExit('Use the existing prepared development interpreter')
    with executable.open('rb') as stream:
        digest = hashlib.file_digest(stream,'sha256').hexdigest()
    existing = json.loads((ROOT/'contracts/python-bootstrap-interpreter.json').read_text())
    if digest != existing['interpreter_sha256']:
        raise SystemExit('Interpreter changed; review a successor first')
    contract = {'scope':'INTERNAL_TRUSTED_BUILDER_CANDIDATE','implementation':sys.implementation.name,
        'version':list(sys.version_info[:3]),'abi':sysconfig.get_config_var('SOABI'),
        'interpreter_digest':'sha256:'+digest,'closure_status':'OPAQUE_NONCACHEABLE'}
    profile = json.loads((ROOT/'profiles/candidates/gate-linux.json').read_text())
    del profile['profile_id']; profile['limits']['source_bytes'] = '4096'
    raw = json.dumps(profile,sort_keys=True,separators=(',',':')).encode()
    preimage = b'localflow\0'+struct.pack('>HH',1,7)+b'profile'+struct.pack('>Q',len(raw))+raw
    profile['profile_id'] = 'profile:sha256:'+hashlib.sha256(preimage).hexdigest()
    for relative,body in [('contracts/python-builder-interpreter.json',contract),('profiles/candidates/builder-linux.json',profile)]:
        path = ROOT/relative
        if path.exists(): raise SystemExit('Refusing to overwrite candidate evidence: '+relative)
        path.write_text(json.dumps(body,indent=2)+'\n')
    print(json.dumps(contract,indent=2))


if __name__ == '__main__':
    main()
