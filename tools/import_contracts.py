#!/usr/bin/env python3
"""Import exact implementation contract copies; never modify/reseal the baseline."""
import hashlib
import json
import struct
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COPIES = {
    'schemas/records.schema.json': 'schemas/records.schema.json',
    'schemas/value.schema.json': 'schemas/value.schema.json',
    'schemas/record-domains.json': 'schemas/record-domains.json',
    'schemas/operational-profile.schema.json': 'schemas/operational-profile.schema.json',
    'contracts/identity-vectors.json': 'examples/identity-vectors.json',
}


def main():
    provenance = {}
    for destination, original in COPIES.items():
        source = ROOT / 'docs/baseline' / original
        target = ROOT / destination
        raw = source.read_bytes()
        if target.exists() and target.read_bytes() != raw:
            raise SystemExit('Refusing to overwrite an adapted contract: ' + destination)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
        provenance[destination] = {'source': source.relative_to(ROOT).as_posix(),
                                   'sha256': hashlib.sha256(raw).hexdigest()}
    (ROOT / 'contracts/provenance.json').write_text(json.dumps(provenance, indent=2) + '\n')
    profile_path = ROOT / 'profiles/candidates/native-read.json'
    if not profile_path.exists():
        profile = json.loads((ROOT / 'docs/baseline/examples/operational-profile.fixture.json').read_text())
        del profile['profile_id']
        profile['target_identity'] = 'EXPLORATORY_LINUX_X86_64_NATIVE_READ'
        profile['limits'].update(metadata_document_bytes='1048576', inline_value_bytes='1048576', source_depth='64', value_depth='64',
                                 parser_work='10000', integer_digits='4096')
        body = json.dumps(profile, sort_keys=True, separators=(',', ':')).encode()
        preimage = b'localflow\0' + struct.pack('>HH', 1, 7) + b'profile' + struct.pack('>Q', len(body)) + body
        profile['profile_id'] = 'profile:sha256:' + hashlib.sha256(preimage).hexdigest()
        profile_path.parent.mkdir(parents=True, exist_ok=True)
        profile_path.write_text(json.dumps(profile, indent=2) + '\n')
    print('Imported ' + str(len(provenance)) + ' byte-identical contracts; public format freeze remains LF-T013.')


if __name__ == '__main__':
    main()
