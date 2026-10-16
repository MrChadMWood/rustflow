#!/usr/bin/env python3
"""Generate explicit LF-T005 candidate inputs from retained, verified evidence."""
import hashlib
import json
from pathlib import Path
import struct

ROOT = Path(__file__).resolve().parents[1]


def write_once(relative, data):
    path = ROOT / relative
    raw = (json.dumps(data, indent=2) + '\n').encode()
    if path.exists() and path.read_bytes() != raw:
        raise SystemExit('Candidate changed; record a successor rather than overwriting: ' + relative)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)


def main():
    source = next((ROOT / '.cargo-home/registry/src').glob('*/libsqlite3-sys-0.38.2/sqlite3/sqlite3.c'))
    expected = '44fd61b9f93b4155105cb2d80c957ae6c64a8b5bd6ed51a4992f0dbd438e4e11'
    with source.open('rb') as stream:
        actual = hashlib.file_digest(stream, 'sha3_256').hexdigest()
    if actual != expected:
        raise SystemExit('SQLite amalgamation does not match the upstream release digest')
    prior = ROOT / 'qualification/tasks/LF-T002/52fc1ce77f5e/linux-x86_64-inputs/observations.json'
    linked = json.loads(prior.read_text())['linked_sqlite']
    write_once('contracts/sqlite-build.json', {
        'sqlite_version': linked['sqlite_version'], 'sqlite_source_id': linked['sqlite_source_id'],
        'sqlite_compile_options': linked['sqlite_compile_options'], 'sqlite_c_sha3_256': actual,
        'upstream': 'https://sqlite.org/releaselog/3_53_2.html',
        'filesystem_magic': '2435016766', 'filesystem': 'btrfs',
        'status': 'INTERNAL_CANDIDATE_NOT_RELEASE_QUALIFIED',
    })
    profile = json.loads((ROOT / 'profiles/candidates/native-read.json').read_text())
    del profile['profile_id']
    profile['target_identity'] = 'EXPLORATORY_LINUX_X86_64_BTRFS_STORE'
    profile['limits'].update(parser_work='100000', query_rows='128', query_bytes='65536',
        wal_growth_bytes='16777216', transaction_batch_bytes='65536', transaction_batch_events='128',
        metadata_batch_bytes='65536', staging_bytes='33554432', memory_reservation_bytes='67108864',
        parser_memory_bytes='67108864', parser_cpu_ms='1000', task_deadline_ms='5000',
        invocation_deadline_ms='10000', worker_count='1', cpu_units='1', idle_wait_ms='0')
    body = json.dumps(profile, sort_keys=True, separators=(',', ':')).encode()
    preimage = b'localflow\0' + struct.pack('>HH', 1, 7) + b'profile' + struct.pack('>Q', len(body)) + body
    profile['profile_id'] = 'profile:sha256:' + hashlib.sha256(preimage).hexdigest()
    write_once('profiles/candidates/storage-linux.json', profile)
    print('Verified upstream SQLite SHA3-256; generated explicit candidate engine/profile inputs.')


if __name__ == '__main__':
    main()
