#!/usr/bin/env python3
"""Create an immutable startup budget-component definition, never approval."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--binary',required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();binary=(ROOT/args.binary).resolve();out=(ROOT/args.out).resolve()
    if not out.is_relative_to(ROOT/'benchmarks/fixtures') or out.exists():raise SystemExit('Select a new immutable fixture path')
    result=subprocess.run([str(binary),'performance-fixture','startup-identity'],capture_output=True,text=True,timeout=30)
    if result.returncode:raise SystemExit(result.stderr)
    manifest=json.loads(result.stdout)
    if out != (ROOT / manifest['artifact_path']).resolve():
        raise SystemExit('Output must match the native manifest artifact_path')
    if manifest['fixture_kind']!='STARTUP_BUDGET_COMPONENT_NOT_FULL_PB01':raise SystemExit('Unexpected fixture kind')
    for reference in manifest['source_files']:
        data=(ROOT/reference['path']).read_bytes()
        if len(data)!=reference['size_bytes'] or hashlib.sha256(data).hexdigest()!=reference['sha256']:
            raise SystemExit('Source changed since native fixture compilation')
    with out.open('x') as stream:json.dump(manifest,stream,indent=2);stream.write('\n')
    print(json.dumps({'fixture':str(out.relative_to(ROOT)),'fixture_identity':manifest['fixture_identity'],'warm_confirmation_qualified':False}))


if __name__=='__main__':raise SystemExit(main())
