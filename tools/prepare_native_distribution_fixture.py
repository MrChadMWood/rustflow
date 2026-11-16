#!/usr/bin/env python3
"""Create-only native identity for synthetic distribution references, never release proof."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from prepare_distribution_fixture import manifest

ROOT=Path(__file__).resolve().parents[1]


def source_manifest(binary,variant):
    if variant not in ('NATIVE_SDK','NATIVE_SDK_WEB'):raise ValueError('DISTRIBUTION_VARIANT')
    web=variant=='NATIVE_SDK_WEB';operation='distribution-web-identity' if web else 'distribution-native-identity'
    result=subprocess.run([str(binary),'performance-fixture',operation],capture_output=True,text=True,timeout=30)
    if result.returncode:raise ValueError(result.stderr)
    value=json.loads(result.stdout)
    if value['definition']!=manifest(variant)['definition']:raise ValueError('Native distribution definition disagrees with Python reference')
    for reference in value['source_files']:
        raw=(ROOT/reference['path']).read_bytes()
        if hashlib.sha256(raw).hexdigest()!=reference['sha256'] or len(raw)!=reference['size_bytes']:
            raise ValueError('Distribution source changed since native compilation')
    observed=json.loads((ROOT/value['reference_cases_source']).read_text())
    if not observed['checks_passed'] or not observed['scratch_directory_removed']:raise ValueError('Reference archive verification/cleanup failed')
    case=observed['cases'][int(web)];checked=case['verification']
    if case['variant']!=variant or checked['status']!='VERIFIED_REFERENCE_INVENTORY':raise ValueError('Reference archive variant/outcome mismatch')
    for field,expected in value['reference_archive'].items():
        if checked[field]!=expected:raise ValueError('Reference archive bytes/digest differ from native binding')
    if checked['members']!=value['member_inventory']:raise ValueError('Reference members differ from native binding')
    if checked['encoded_archive_bytes']!=case['generation']['archive_bytes_written'] or checked['member_bytes_decoded']!=case['generation']['decoded_component_bytes']:
        raise ValueError('Physical reference archive work differs from inventory')
    if (checked['product_distribution_qualified'] is not False or checked['license_approved'] is not False
        or not case['cleanup']['absence_observed'] or not case['cleanup']['directory_removed']):
        raise ValueError('Reference scope or cleanup not preserved')
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--binary',required=True)
    parser.add_argument('--variant',choices=['NATIVE_SDK','NATIVE_SDK_WEB'],required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();out=(ROOT/args.out).resolve();value=source_manifest((ROOT/args.binary).resolve(),args.variant)
    if not out.is_relative_to(ROOT/'benchmarks/fixtures') or out!=ROOT/value['artifact_path']:
        raise SystemExit('Select the compiled distribution artifact path under benchmarks/fixtures')
    with out.open('x') as stream:json.dump(value,stream,indent=2);stream.write('\n')
    print(json.dumps({'definition':str(out.relative_to(ROOT)),'fixture_identity':value['fixture_identity'],
        'product_distribution_qualified':False,'license_approved':False}))


if __name__=='__main__':main()
