#!/usr/bin/env python3
"""Rebind a changed owned workspace graph only; never renew advisory clearance."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tomllib
from dependencies import sha,verify_local_sources
from project import local_path

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--basis',required=True);parser.add_argument('--previous-revision',required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();basis=local_path(ROOT,args.basis);out=local_path(ROOT,args.out)
    if out.exists() or not out.is_relative_to(ROOT/'qualification/candidates'):raise SystemExit('Use a new candidate inventory path')
    report=json.loads(basis.read_text());policy=json.loads((ROOT/'docs/dependencies/native-policy.json').read_text())
    revision=subprocess.check_output(['git','rev-parse','--verify',args.previous_revision+'^{commit}'],cwd=ROOT,text=True).strip()
    old_raw=subprocess.check_output(['git','show',revision+':Cargo.lock'],cwd=ROOT)
    if hashlib.sha256(old_raw).hexdigest()!=report['lock_sha256']:raise SystemExit('Basis lock does not match the actual prior commit')
    old=tomllib.loads(old_raw.decode());current=tomllib.loads((ROOT/'Cargo.lock').read_text())
    def external(lock):return sorted((item for item in lock['package'] if item.get('source')),key=lambda p:(p['name'],p['version']))
    if external(old)!=external(current):raise SystemExit('External locked packages/checksums/dependency entries changed; requalification required')
    errors=verify_local_sources(report,policy,ROOT/'Cargo.toml')
    if errors!=['LOCK_CHANGED']:raise SystemExit('Only an owned lock change may be rebound: '+repr(errors))
    command=['cargo','metadata','--locked','--offline','--format-version','1','--manifest-path',str(ROOT/'Cargo.toml')]
    metadata=subprocess.check_output(command,cwd=ROOT,env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')))
    report.update(lock_sha256=sha(ROOT/'Cargo.lock'),metadata_command=command,metadata_sha256=hashlib.sha256(metadata).hexdigest(),
        rebound_at=datetime.now(timezone.utc).isoformat(),rebind_scope='OWNED_WORKSPACE_CHANGE_ONLY',
        basis_inventory={'path':str(basis.relative_to(ROOT)),'sha256':sha(basis)},basis_lock_revision=revision,
        external_sources_and_features_unchanged=True,advisory_clearance_renewed=False)
    errors=verify_local_sources(report,policy,ROOT/'Cargo.toml')
    if errors:raise SystemExit('Rebound inventory failed actual source checks: '+repr(errors))
    out.parent.mkdir(parents=True,exist_ok=True)
    with out.open('x') as stream:json.dump(report,stream,indent=2);stream.write('\n')
    print(json.dumps({'inventory':str(out.relative_to(ROOT)),'external_packages':len(report['packages']),
        'external_sources_and_features_unchanged':True,'advisory_clearance_renewed':False}));return 0


if __name__=='__main__':raise SystemExit(main())
