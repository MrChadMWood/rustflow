#!/usr/bin/env python3
"""Materialize the explicitly scoped native-gate candidate inputs."""
import hashlib
import json
from pathlib import Path
import struct

ROOT = Path(__file__).resolve().parents[1]


def main():
    prior = json.loads((ROOT/'qualification/candidates/supervisor/namespace-probe.json').read_text())
    helper = Path('/usr/bin/unshare')
    with helper.open('rb') as stream:
        digest = hashlib.file_digest(stream,'sha256').hexdigest()
    if digest != prior['unshare_sha256']:
        raise SystemExit('Containment helper changed; requalification required')
    policy = {'scope':'INTERNAL_USER_PID_NAMESPACE_CANDIDATE', 'path':str(helper), 'sha256':digest,
        'version':prior['unshare_version'], 'license':'GPL-2.0-or-later',
        'source_tag':'v2.42.2', 'source_revision':'f44509230b9f8224993b8c6157f85888359a64e1',
        'review':'docs/dependencies/native-gate-review.md', 'distribution_clearance':'NOT_RUN'}
    (ROOT/'contracts/namespace-helper.json').write_text(json.dumps(policy,indent=2)+'\n')
    profile = json.loads((ROOT/'profiles/candidates/storage-linux.json').read_text())
    del profile['profile_id']
    profile['limits'].update(ipc_frame_bytes='16384',ipc_partial_bytes='16388',ipc_total_bytes='65536',
        handshake_timeout_ms='3000',task_deadline_ms='3000',force_reap_ms='2000',log_memory_bytes='65536',log_spool_bytes='65536')
    body = json.dumps(profile,sort_keys=True,separators=(',',':')).encode()
    preimage = b'localflow\0'+struct.pack('>HH',1,7)+b'profile'+struct.pack('>Q',len(body))+body
    profile['profile_id'] = 'profile:sha256:'+hashlib.sha256(preimage).hexdigest()
    (ROOT/'profiles/candidates/gate-linux.json').write_text(json.dumps(profile,indent=2)+'\n')
    print('Prepared scoped native gate helper identity and finite candidate profile')


if __name__ == '__main__':
    main()
