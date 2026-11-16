#!/usr/bin/env python3
"""Create-only finite PB-05 reference definition; never native map qualification."""
import argparse
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


def manifest():
    paths=['benchmarks/mapping/reference.py','benchmarks/fixtures/mapping-v1.md','tools/prepare_mapping_fixture.py']
    source=[]
    for name in paths:
        raw=(ROOT/name).read_bytes();source.append({'path':name,'sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)})
    value={'schema_version':1,'fixture_kind':'PB05_FINITE_ASCII_KEY_SPOOL_NOT_NATIVE_LIFECYCLE',
        'definition':{'row_bytes':8,'key_encoding':'ASCII_K_PLUS_7_DECIMAL_DOMAIN_0_999999',
            'maximum_rows':'1000000','strata':['0','1','100','10000','1000000'],
            'variants':['ORDERED','REVERSED','LATE_DUPLICATE','CROSS_PRODUCT','EXPLICIT_CONTROL'],
            'cross_product_dimensions':['1000','1000'],'index_bytes':125000,'payload_buffer_bound_bytes':65536,
            'source_order':'FILE_ROW_ORDINAL','duplicate_lookup':'DISCLOSED_BOUNDED_SECOND_READ',
            'native_lifecycle':'NOT_RUN','arbitrary_typed_keys':'NOT_QUALIFIED'},
        'source_files':source,'native_mapping_qualified':False,'performance_qualified':False}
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
        'native_mapping_qualified':False,'protocol_binding':'NOT_BOUND'}))


if __name__=='__main__':main()
