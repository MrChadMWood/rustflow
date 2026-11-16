#!/usr/bin/env python3
"""Create-only native-bound successor of the Python coordinator proposal."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from prepare_coordinator_fixture import definition

ROOT=Path(__file__).resolve().parents[1]


def source_manifest(binary):
    result=subprocess.run([str(binary),'performance-fixture','coordinator-identity'],capture_output=True,text=True,timeout=30)
    if result.returncode:raise ValueError(result.stderr)
    value=json.loads(result.stdout)
    if value['definition']!=definition():raise ValueError('Native coordinator definition disagrees with independent Python reference')
    for reference in value['source_files']:
        raw=(ROOT/reference['path']).read_bytes()
        if hashlib.sha256(raw).hexdigest()!=reference['sha256'] or len(raw)!=reference['size_bytes']:
            raise ValueError('Coordinator source changed since native compilation')
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--binary',required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();out=(ROOT/args.out).resolve()
    value=source_manifest((ROOT/args.binary).resolve())
    if not out.is_relative_to(ROOT/'benchmarks/fixtures') or out!=ROOT/value['artifact_path']:
        raise SystemExit('Select the compiled coordinator artifact path under benchmarks/fixtures')
    with out.open('x') as stream:json.dump(value,stream,indent=2);stream.write('\n')
    print(json.dumps({'definition':str(out.relative_to(ROOT)),'fixture_identity':value['fixture_identity'],
        'native_execution_qualified':False,'performance_qualified':False}))


if __name__=='__main__':main()
