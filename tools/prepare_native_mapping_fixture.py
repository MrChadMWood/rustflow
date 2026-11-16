#!/usr/bin/env python3
"""Create-only native mapping reference identity, never native lifecycle proof."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from prepare_mapping_fixture import manifest

ROOT=Path(__file__).resolve().parents[1]


def source_manifest(binary):
    result=subprocess.run([str(binary),'performance-fixture','mapping-identity'],capture_output=True,text=True,timeout=30)
    if result.returncode:raise ValueError(result.stderr)
    value=json.loads(result.stdout)
    if value['definition']!=manifest()['definition']:raise ValueError('Native mapping method disagrees with Python reference')
    for reference in value['source_files']:
        raw=(ROOT/reference['path']).read_bytes()
        if hashlib.sha256(raw).hexdigest()!=reference['sha256'] or len(raw)!=reference['size_bytes']:
            raise ValueError('Mapping source changed since native compilation')
    observed=json.loads((ROOT/value['reference_cases_source']).read_text())
    if not observed['checks_passed'] or not observed['scratch_directory_removed']:raise ValueError('Reference cases failed or cleanup unobserved')
    for expected,case in zip(value['reference_spools'],observed['cases'],strict=True):
        checked=case['verification'];count=int(expected['row_count']);size=int(expected['size_bytes'])
        if (expected['label']!=case['label'] or expected['expected_status']!=checked['status']
            or checked['key_rows_checked']!=count or checked['spool_bytes_read']!=size
            or case['generation']['bytes_written']!=size or checked['payload_bytes_hashed']!=size
            or not checked['full_file_digest_verified'] or checked['dispatch_authorized'] is not False):
            raise ValueError('Reference physical work/outcome differs from native binding')
        if expected['sha256']!=checked['sha256'] or expected['sha256']!=case['generation']['sha256']:
            raise ValueError('Reference spool digest differs from native binding')
        if expected['expected_status']=='REJECTED':
            if (checked.get('error')!=expected['expected_error'] or str(checked.get('first_row_ordinal'))!=expected['first_row_ordinal']
                or str(checked.get('duplicate_row_ordinal'))!=expected['duplicate_row_ordinal']):
                raise ValueError('Required duplicate control did not reject at the bound ordinals')
        if not case['cleanup']['absence_observed'] or not case['cleanup']['directory_removed']:raise ValueError('Reference cleanup unobserved')
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--binary',required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();out=(ROOT/args.out).resolve();value=source_manifest((ROOT/args.binary).resolve())
    if not out.is_relative_to(ROOT/'benchmarks/fixtures') or out!=ROOT/value['artifact_path']:
        raise SystemExit('Select the compiled mapping artifact path under benchmarks/fixtures')
    with out.open('x') as stream:json.dump(value,stream,indent=2);stream.write('\n')
    print(json.dumps({'definition':str(out.relative_to(ROOT)),'fixture_identity':value['fixture_identity'],
        'native_mapping_qualified':False,'performance_qualified':False}))


if __name__=='__main__':main()
