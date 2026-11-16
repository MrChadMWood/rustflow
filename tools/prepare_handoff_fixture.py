#!/usr/bin/env python3
"""Create-only source-bound PB-14 reference definition, never native acceptance."""
import argparse
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


def manifest():
    paths=['benchmarks/artifacts/reference.py','benchmarks/fixtures/handoff-v1.md',
        'tests/fixtures/process_tree/handoff_mutator.py','tools/prepare_handoff_fixture.py']
    source=[]
    for name in paths:
        raw=(ROOT/name).read_bytes();source.append({'path':name,'sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)})
    value={'schema_version':1,'fixture_kind':'PB14_REFERENCE_BYTES_NOT_NATIVE_DURABLE_HANDOFF',
        'definition':{'sizes_bytes':[1048576,5368709120],'block_bytes':65536,'word_bytes':32,
            'word':'SHA256_DOMAIN_NUL_LE_U64_BLOCK_ORDINAL','domain':'rustflow-pb14-reference-v1',
            'word_repetitions':2048,'compressible_pattern':True,'writer':'CREATE_ONLY_FULL_LOGICAL_WRITES_FSYNC_FILE_AND_DIRECTORY',
            'verification':'REOPEN_SIZE_TYPE_OWNER_LINK_PATTERN_FULL_DIGEST_AND_FSTAT_STABILITY',
            'generator_payload_buffer_bound_bytes':65536,'verifier_payload_buffer_bound_bytes':131072,
            'native_lifecycle':'NOT_RUN','native_durable_reference':'NOT_RUN','single_pass_optimization':'NOT_RUN'},
        'source_files':source,'native_handoff_qualified':False,'performance_qualified':False}
    raw=json.dumps(value,sort_keys=True,separators=(',',':')).encode()
    value['fixture_identity']='fixture:sha256:'+hashlib.sha256(raw).hexdigest()
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True);args=parser.parse_args()
    out=(ROOT/args.out).resolve()
    if not out.is_relative_to(ROOT/'benchmarks/fixtures'):raise SystemExit('Keep definition under benchmarks/fixtures')
    value=manifest()
    with out.open('x') as stream:json.dump(value,stream,indent=2);stream.write('\n')
    print(json.dumps({'definition':str(out.relative_to(ROOT)),'fixture_identity':value['fixture_identity'],
        'native_handoff_qualified':False,'protocol_binding':'NOT_BOUND'}))


if __name__=='__main__':main()
