#!/usr/bin/env python3
"""Create-only source-bound receipt for the known real lock-close regression."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from record_gate_progress import snapshot,git
from record_slice import archive_binary

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True);args=parser.parse_args()
    out=(ROOT/args.out).resolve()
    if out.exists() or not out.is_relative_to(ROOT/'qualification/progress/LF-T007'):raise SystemExit('Use a new LF-T007 progress directory')
    source=snapshot();revision=git('rev-parse','HEAD').strip()
    command=[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_managed_output.py','-k','closes_sqlite_before','-v']
    with tempfile.TemporaryDirectory(prefix='quarantine-drop-red-',dir=ROOT/'target') as temporary:
        packet=Path(temporary)/'observations.json'
        result=subprocess.run(command,cwd=ROOT,env=dict(os.environ,RUSTFLOW_OUTPUT_EVIDENCE=str(packet)),capture_output=True,text=True,timeout=60)
        observations=json.loads(packet.read_text())
    reports=[row['quarantine_lock_close_order'] for row in observations['observations'] if 'quarantine_lock_close_order' in row]
    observed=result.returncode!=0 and len(reports)==1 and reports[0]['error']=='DATABASE_OPEN_AT_LOCK_RELEASE' and all(reports[0]['cleanup'].values())
    if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:raise SystemExit('SOURCE_CHANGED_DURING_REPRODUCTION')
    binary=archive_binary(ROOT/'target/debug/examples/managed_output','managed_output-drop-order-regression')
    out.mkdir(parents=True)
    raw={'argv':command,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr,'native_observations':observations}
    (out/'observations.json').write_text(json.dumps(raw,indent=2)+'\n')
    (out/'build-manifest.json').write_text(json.dumps({'source_revision':revision,'source_files':source,
        'source_sha256':hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest(),'binary':binary},indent=2)+'\n')
    (out/'receipt.json').write_text(json.dumps({'task_id':'LF-T007','expected_failure_observed':observed,
        'regression_fixed':False,'product_qualification':'FAILED_LOCK_CLOSE_BOUNDARY','source_revision':revision,
        'source_sha256':hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest(),
        'observations_sha256':hashlib.sha256((out/'observations.json').read_bytes()).hexdigest(),
        'build_manifest_sha256':hashlib.sha256((out/'build-manifest.json').read_bytes()).hexdigest()},indent=2)+'\n')
    print(json.dumps({'receipt':str(out/'receipt.json'),'expected_failure_observed':observed}))
    return 0 if observed else 1


if __name__=='__main__':raise SystemExit(main())
