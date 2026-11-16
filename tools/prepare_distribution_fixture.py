#!/usr/bin/env python3
"""Create-only synthetic distribution inventory references; never product packages."""
import argparse
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
BASE=['BUILD_MANIFEST','CAPABILITIES','NATIVE_BINARY','NOTICES','SCHEMAS','SDK','WORKER_BOOTSTRAP']


def manifest(variant):
    if variant not in ('NATIVE_SDK','NATIVE_SDK_WEB'):raise ValueError('DISTRIBUTION_VARIANT')
    source=[]
    for path in ('benchmarks/distribution/reference.py','benchmarks/fixtures/distribution-v1.md','tools/prepare_distribution_fixture.py'):
        raw=(ROOT/path).read_bytes();source.append({'path':path,'sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)})
    value={'schema_version':1,'fixture_kind':'SYNTHETIC_ARCHIVE_INVENTORY_NOT_PRODUCT_DISTRIBUTION',
        'definition':{'variant':variant,'browser_capability_required':True,
            'browser_delivery':'EMBEDDED_IN_NATIVE' if variant=='NATIVE_SDK' else 'BUNDLED_WEB_ASSETS',
            'required_roles':sorted(BASE+(['WEB_HTML','WEB_SCRIPT','WEB_STYLE'] if variant=='NATIVE_SDK_WEB' else [])),
            'archive_profile':'FINITE_CLASSIC_ZIP_PASSIVE_REFERENCE_ONLY','archive_cap_bytes':8388608,
            'decoded_cap_bytes':8388608,'member_cap_bytes':2097152,'member_count_cap':32,
            'central_directory_cap_bytes':16384,'maximum_read_request_bytes':65558,
            'product_build':'NOT_AVAILABLE','install_qualification':'NOT_RUN','notice_permission_qualification':'NOT_RUN'},
        'source_files':source,'product_distribution_qualified':False,'performance_qualified':False,'license_approved':False}
    raw=json.dumps(value,sort_keys=True,separators=(',',':')).encode()
    value['fixture_identity']='fixture:sha256:'+hashlib.sha256(raw).hexdigest()
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--variant',choices=['NATIVE_SDK','NATIVE_SDK_WEB'],required=True)
    parser.add_argument('--out',required=True);args=parser.parse_args();out=(ROOT/args.out).resolve()
    if not out.is_relative_to(ROOT/'benchmarks/fixtures'):raise SystemExit('Keep definition under benchmarks/fixtures')
    value=manifest(args.variant)
    with out.open('x') as stream:json.dump(value,stream,indent=2);stream.write('\n')
    print(json.dumps({'definition':str(out.relative_to(ROOT)),'fixture_identity':value['fixture_identity'],
        'product_distribution_qualified':False,'protocol_binding':'NOT_BOUND'}))


if __name__=='__main__':main()
