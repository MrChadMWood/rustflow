#!/usr/bin/env python3
"""Materialize an immutable native-compiled analysis source manifest, not approval."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from project import local_path

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',required=True); parser.add_argument('--out',required=True)
    args=parser.parse_args(); binary=local_path(ROOT,args.binary); out=local_path(ROOT,args.out)
    if not out.is_relative_to(ROOT/'benchmarks/protocols') or not out.parent.is_dir() or out.exists():
        raise SystemExit('Use a new manifest path under benchmarks/protocols with an existing parent')
    result=subprocess.run([str(binary),'performance','analysis-identity'],cwd=ROOT,capture_output=True,text=True,timeout=30)
    if result.returncode:raise SystemExit(result.stderr)
    manifest=json.loads(result.stdout)
    if manifest.get('artifact_kind')!='ANALYSIS_SOURCE_MANIFEST_NOT_APPROVAL':raise SystemExit('Wrong native manifest kind')
    for reference in manifest['source_files']:
        path=local_path(ROOT,reference['path']); data=path.read_bytes()
        if len(data)!=reference['size_bytes'] or hashlib.sha256(data).hexdigest()!=reference['sha256']:
            raise SystemExit('Source changed since the native analyzer was compiled; do not reseal an old artifact')
    with out.open('x') as stream:json.dump(manifest,stream,indent=2); stream.write('\n')
    print(json.dumps({'manifest':str(out.relative_to(ROOT)),'approval_created':False,'performance_qualified':False}))


if __name__=='__main__':raise SystemExit(main())
