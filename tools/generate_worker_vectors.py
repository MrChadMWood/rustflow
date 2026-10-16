#!/usr/bin/env python3
"""Independent Python wire identities for synthetic LF-T006 conformance vectors."""
import hashlib
import json
from pathlib import Path
import struct

ROOT = Path(__file__).resolve().parents[1]


def value(kind):
    if kind.startswith('list:'):
        return {'tag':'list', 'items':[value(kind[5:])]}
    if kind == 'uint':
        return {'tag':'int', 'decimal':'0'}
    if kind == 'text':
        return {'tag':'text', 'value':'synthetic'}
    if kind == 'bytes':
        return {'tag':'bytes', 'base64url':'YQ'}
    if kind == 'map':
        return {'tag':'map', 'entries':{}}
    if kind in ('value', 'nullable_id'):
        return {'tag':'null'}
    domain = kind[3:] if kind.startswith('id:') else 'message'
    return {'tag':'text', 'value':domain + ':sha256:' + '0'*64}


def main():
    catalog = json.loads((ROOT / 'schemas/message-payload-contracts.json').read_text())
    vectors = []
    for name, contract in catalog['messages'].items():
        sender = contract['sender']
        channel = 'channel:r128:' + '1'*32
        direction = 'WORKER_TO_PARENT' if sender == 'WORKER' else 'PARENT_TO_WORKER'
        canonical = json.dumps([channel, direction, '0'], separators=(',', ':')).encode()
        preimage = b'localflow\0' + struct.pack('>HH',1,7) + b'message' + struct.pack('>Q',len(canonical)) + canonical
        envelope = {'major':1,'minor':0,'type':name,'channel_id':channel,
            'incarnation':'incarnation:r128:'+'2'*32,'owner_generation':'1','run_id':'run:r128:'+'3'*32,
            'attempt_id':'attempt:r128:'+'4'*32,'segment_id':'segment:r128:'+'5'*32,'task_path':'group/task',
            'sequence':'0','message_id':'message:sha256:'+hashlib.sha256(preimage).hexdigest(),
            'payload':{'tag':'map','entries':{field:value(kind) for field,kind in contract['field_types'].items()}}}
        vectors.append({'sender':sender, 'field_types':contract['field_types'], 'envelope':envelope, 'message_preimage_hex':preimage.hex()})
    destination = ROOT / 'contracts/worker-vectors.json'
    destination.write_text(json.dumps({'scope':'SYNTHETIC_SHAPE_AND_IDENTITY_ONLY_NOT_PERMISSIONS', 'vectors':vectors},indent=2)+'\n')
    profile = json.loads((ROOT / 'profiles/candidates/native-read.json').read_text())
    del profile['profile_id']
    profile['target_identity'] = 'EXPLORATORY_UNIX_IPC_ONLY'
    profile['limits'].update(metadata_document_bytes='16384',inline_value_bytes='16384',source_depth='32',value_depth='32',
        parser_work='4096',integer_digits='64',ipc_frame_bytes='16384',ipc_partial_bytes='16388',ipc_total_bytes='32768',handshake_timeout_ms='500')
    body = json.dumps(profile,sort_keys=True,separators=(',',':')).encode()
    preimage = b'localflow\0' + struct.pack('>HH',1,7) + b'profile' + struct.pack('>Q',len(body)) + body
    profile['profile_id'] = 'profile:sha256:' + hashlib.sha256(preimage).hexdigest()
    (ROOT / 'profiles/candidates/ipc-boundary.json').write_text(json.dumps(profile,indent=2)+'\n')
    print(f'Generated {len(vectors)} independent synthetic worker-message vectors')


if __name__ == '__main__':
    main()
