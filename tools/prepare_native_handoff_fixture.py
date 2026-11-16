#!/usr/bin/env python3
"""Create-only native-bound PB-14 reference identity; never native qualification."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from prepare_handoff_fixture import manifest

ROOT=Path(__file__).resolve().parents[1]


def source_manifest(binary):
    result=subprocess.run([str(binary),'performance-fixture','handoff-identity'],capture_output=True,text=True,timeout=30)
    if result.returncode:raise ValueError(result.stderr)
    value=json.loads(result.stdout)
    if value['definition']!=manifest()['definition']:raise ValueError('Native handoff method disagrees with Python reference')
    for reference in value['source_files']:
        raw=(ROOT/reference['path']).read_bytes()
        if hashlib.sha256(raw).hexdigest()!=reference['sha256'] or len(raw)!=reference['size_bytes']:
            raise ValueError('Handoff source changed since native compilation')
    observed=json.loads((ROOT/value['reference_pair_source']).read_text())
    if not observed['checks_passed'] or not observed['scratch_directory_removed']:
        raise ValueError('Reference pair is not successfully verified/cleaned')
    for expected,case in zip(value['reference_payloads'],observed['cases'],strict=True):
        size=expected['size_bytes'];digest=expected['sha256']
        if case['size_bytes']!=size:raise ValueError('Reference size differs from native binding')
        for role in ('generation','verification','independent_digest'):
            if case[role]['sha256']!=digest or case[role]['payload_bytes_hashed']!=size:
                raise ValueError('Reference full-volume bytes/digest differ from native binding')
        if not case['cleanup']['absence_observed']:raise ValueError('Reference cleanup unobserved')
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--binary',required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();out=(ROOT/args.out).resolve();value=source_manifest((ROOT/args.binary).resolve())
    if not out.is_relative_to(ROOT/'benchmarks/fixtures') or out!=ROOT/value['artifact_path']:
        raise SystemExit('Select the compiled handoff artifact path under benchmarks/fixtures')
    with out.open('x') as stream:json.dump(value,stream,indent=2);stream.write('\n')
    print(json.dumps({'definition':str(out.relative_to(ROOT)),'fixture_identity':value['fixture_identity'],
        'native_handoff_qualified':False,'performance_qualified':False}))


if __name__=='__main__':main()
