#!/usr/bin/env python3
"""Source-bound LF-T010 product development checks, never a task/release exit."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time
from dependencies import ROOT,sha
from project import local_path
from record_gate_progress import snapshot,git
from record_slice import archive_binary,prepare_target
import frontend_exit


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out');parser.add_argument('--focused',action='store_true');parser.add_argument('--task-exit',action='store_true');parser.add_argument('--plan',action='store_true');args=parser.parse_args()
    if args.focused and args.task_exit or args.plan and not args.task_exit:parser.error('Exit requires full checks; --plan requires --task-exit')
    revision=git('rev-parse','HEAD').strip();initial_entries=[entry for entry in git('status','--porcelain','-z','--untracked-files=all').split('\0') if entry]
    plan=frontend_exit.readiness(revision,initial_entries)
    if args.task_exit and (args.plan or plan['status']=='BLOCKED'):
        print(json.dumps(plan,indent=2));return 4 if plan['status']=='BLOCKED' else 0
    if args.task_exit and Path(sys.executable).resolve()!=(ROOT/'.venv-dev/bin/python').resolve():raise SystemExit('Use the prepared offline .venv-dev/bin/python for task exit')
    if not args.out and not args.task_exit:parser.error('--out is required for progress')
    out=local_path(ROOT,args.out or plan['out_path'])
    permitted=out==ROOT/plan['out_path'] if args.task_exit else out.is_relative_to(ROOT/'qualification/progress/LF-T010')
    if out.exists() or not permitted:raise SystemExit('Select a new correctly scoped LF-T010 evidence directory')
    source=snapshot();revision=git('rev-parse','HEAD').strip();index=hashlib.sha256(subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT)).hexdigest()
    commands=frontend_exit.batches()
    if args.focused:commands=commands[:10]
    prepare_target(ROOT)
    rows=[];errors=[];artifact=None;packet=None
    with tempfile.TemporaryDirectory(prefix='frontend-product-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary);env=dict(PATH=os.environ['PATH'],HOME=os.environ['HOME'],CARGO_HOME=str(ROOT/'.cargo-home'),CARGO_TARGET_DIR=str(temporary/'build'),CARGO_INCREMENTAL='0',TMPDIR=str(temporary))
        for batch_id,command in commands:
            evidence=temporary/f'frontend-{len(rows)}.json';started=time.monotonic()
            try:
                result=subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_FRONTEND_EVIDENCE=str(evidence),RUSTFLOW_FRONTEND_LOSS_EVIDENCE=str(evidence.with_name(evidence.stem+'-loss.json')),RUSTFLOW_FRONTEND_IO_EVIDENCE=str(evidence.with_name(evidence.stem+'-io.json')),RUSTFLOW_FRONTEND_BATCH_EVIDENCE=str(evidence.with_name(evidence.stem+'-batch.json')),RUSTFLOW_FRONTEND_REFS_EVIDENCE=str(evidence.with_name(evidence.stem+'-refs.json')),RUSTFLOW_FRONTEND_CORPUS_EVIDENCE=str(evidence.with_name(evidence.stem+'-corpus.json'))),capture_output=True,text=True,timeout=1200 if command[-1]=='test-tools' else 180)
                row=dict(argv=command,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr)
            except subprocess.TimeoutExpired as failure:
                row=dict(argv=command,exit_code=None,stdout=(failure.stdout or b'').decode(),stderr=(failure.stderr or b'').decode(),timeout=True)
            row['elapsed_seconds']=time.monotonic()-started
            row['batch_id']=batch_id
            observed_binary=temporary/'build/debug/flow'
            if observed_binary.is_file():
                status=observed_binary.stat();row['native_binary']=dict(sha256=sha(observed_binary),size_bytes=status.st_size,device=status.st_dev,inode=status.st_ino)
            if evidence.exists():row['frontend_observations']=json.loads(evidence.read_text())
            loss=evidence.with_name(evidence.stem+'-loss.json')
            if loss.exists():row['frontend_lifecycle_observations']=json.loads(loss.read_text())
            io=evidence.with_name(evidence.stem+'-io.json')
            if io.exists():row['frontend_io_observations']=json.loads(io.read_text())
            batch=evidence.with_name(evidence.stem+'-batch.json')
            if batch.exists():row['frontend_batch_observations']=json.loads(batch.read_text())
            refs=evidence.with_name(evidence.stem+'-refs.json')
            if refs.exists():row['frontend_ref_observations']=json.loads(refs.read_text())
            corpus=evidence.with_name(evidence.stem+'-corpus.json')
            if corpus.exists():row['frontend_corpus_observations']=json.loads(corpus.read_text())
            rows.append(row);print(json.dumps(dict(command=command,exit_code=row['exit_code'],elapsed_seconds=row['elapsed_seconds'])),flush=True)
        binary=temporary/'build/debug/flow'
        if binary.is_file():artifact=archive_binary(binary,'flow')
        if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
        if hashlib.sha256(subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT)).hexdigest()!=index:errors.append('INDEX_CHANGED')
        toolchain=subprocess.check_output(['rustc','--version','--verbose'],env=env,text=True)
        final_entries=[entry for entry in git('status','--porcelain','-z','--untracked-files=all').split('\0') if entry]
        if not args.focused:errors+=frontend_exit.completion_errors(rows,artifact,initial_entries,final_entries,require_clean=args.task_exit)
    out.mkdir(parents=True)
    raw=[]
    for number,row in enumerate(rows):
        for stream in ('stdout','stderr'):
            data=row[stream].encode();name=f'{number:02d}-{stream}.log';path=out/name;path.write_bytes(data)
            ref=dict(path=name,sha256=sha(path),size_bytes=len(data));raw.append(ref);row[stream]=ref
    (out/'source-manifest.json').write_text(json.dumps(source,indent=2)+'\n')
    (out/'observations.json').write_text(json.dumps(rows,indent=2)+'\n')
    (out/'readiness.json').write_text(json.dumps(plan,indent=2)+'\n')
    receipt=dict(task_id='LF-T010',scope='DIRTY_TREE_PRODUCT_FRONTEND_IMPORT_PROGRESS',executed_at=datetime.now(timezone.utc).isoformat(),checks_passed=not errors and all(row['exit_code']==0 for row in rows),slice_complete=False,whole_Q08_Q09_qualified=False,source_revision=revision,source_sha256=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest(),source_files=len(source),index_sha256=index,toolchain=toolchain,python=sys.version,platform=platform.platform(),focused=args.focused,raw=raw,binary=artifact,errors=errors,limitations=['Implementing-agent self-review only','Candidate steps structure is not a normalized Definition or parity qualification','Expansion source chains, full aggregate and product parent/helper loss/no-attempt syscall campaign remain open','RLIMIT_AS is address space, not RSS/cgroup enforcement','Exact profile/support/license/release approvals remain open'])
    receipt.update(schema_version=2,initial_tree_entries=initial_entries,final_tree_entries=final_entries,inputs=plan['inputs'],
        manifests={name:dict(sha256=sha(out/name),size_bytes=(out/name).stat().st_size) for name in ('source-manifest.json','observations.json','readiness.json')})
    if args.task_exit:
        receipt.update(scope='NATIVE_STRICT_OFFLINE_FRONTENDS_SLICE_EXIT',slice_complete=receipt['checks_passed'],evidence_level='E2',profile_name=frontend_exit.PROFILE_NAME)
    joined=frontend_exit.evidence_errors(ROOT,out,source,revision,require_exit=args.task_exit,receipt_data=receipt) if not args.focused else []
    if joined:
        receipt['checks_passed']=False;receipt['slice_complete']=False;receipt['errors']=sorted(set(receipt['errors']+joined))
    with (out/'receipt.json').open('x') as stream:json.dump(receipt,stream,indent=2);stream.write('\n')
    print(json.dumps(dict(out=str(out.relative_to(ROOT)),checks_passed=receipt['checks_passed'],slice_complete=receipt['slice_complete'],source_sha256=receipt['source_sha256'],errors=receipt['errors'])))
    return 0 if receipt['checks_passed'] else 1


if __name__=='__main__':raise SystemExit(main())
