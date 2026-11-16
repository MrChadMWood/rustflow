#!/usr/bin/env python3
"""Fresh LF-T007 native output evidence, never complete task/workflow/publication qualification."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from dependencies import sha
from project import local_path
from record_gate_progress import snapshot,git
from record_slice import archive_binary
from native_output_sizes import run as run_output_sizes
from artifact_exit import packet_errors,size_probe_errors,readiness,rust_suite_errors

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True)
    parser.add_argument('--scope',choices=['output-and-sizes','durability-errors','durability-cuts'],default='output-and-sizes');args=parser.parse_args()
    out=local_path(ROOT,args.out)
    if out.exists() or not out.is_relative_to(ROOT/'qualification/progress/LF-T007'):raise SystemExit('Use a new LF-T007 progress directory')
    source=snapshot();revision=git('rev-parse','HEAD').strip();dirty=git('status','--porcelain','--untracked-files=all')
    source_digest=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest()
    exit_readiness=readiness(revision,[entry for entry in git('status','--porcelain','-z','--untracked-files=all').split('\0') if entry])
    commands=[
        [sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/native-startup/workspace-inventory.json','--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],
        ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_managed_blob.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_managed_output.py','-v'],
        [sys.executable,'-B','tools/project.py','test-tools'],
        [sys.executable,'-B','tools/project.py','test-baseline'],
        [sys.executable,'-B','tools/project.py','verify']]
    if args.scope=='output-and-sizes':
        commands.append(['cargo','build','--release','--locked','--offline','-p','flow-runtime','--example','managed_output','-p','flow-cli','--bin','flow'])
    rows=[];errors=[];artifacts=[]
    with tempfile.TemporaryDirectory(prefix='artifact-progress-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary);env={'PATH':os.environ['PATH'],'HOME':os.environ['HOME'],'CARGO_HOME':str(ROOT/'.cargo-home'),
            'CARGO_TARGET_DIR':str(temporary/'clean-build'),'CARGO_INCREMENTAL':'0','TMPDIR':str(temporary)}
        for index,command in enumerate(commands):
            packet=temporary/f'{index}-artifact.json'
            output_packet=temporary/f'{index}-output.json'
            # The whole developer suite already took 291s before retention tests;
            # enlarge only this batch budget, not any product/case deadline.
            timeout=450 if command[-1]=='test-tools' else 180
            result=subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_ARTIFACT_EVIDENCE=str(packet),RUSTFLOW_OUTPUT_EVIDENCE=str(output_packet)),capture_output=True,text=True,
                timeout=timeout)
            row={'argv':command,'timeout_seconds':timeout,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
            if packet.exists():row['artifact_controls']=json.loads(packet.read_text())
            elif 'test_managed_blob.py' in command or command[-1]=='test-tools':errors.append('NATIVE_ARTIFACT_OBSERVATIONS_MISSING')
            if output_packet.exists():row['output_controls']=json.loads(output_packet.read_text())
            elif 'test_managed_output.py' in command or command[-1]=='test-tools':errors.append('NATIVE_OUTPUT_OBSERVATIONS_MISSING')
            if command[:2]==['cargo','test']:errors.extend(rust_suite_errors(result.stdout))
            if command[-1]=='test-tools':
                try:suite=json.loads(result.stdout)
                except ValueError:suite=None
                errors.extend(packet_errors({name:row[field] for name,field in [('artifact_boundaries','artifact_controls'),('output_boundaries','output_controls')] if field in row},suite))
            rows.append(row)
        binaries=[('managed_blob','debug/examples/managed_blob'),('managed_output','debug/examples/managed_output'),('flow','debug/flow')]
        if args.scope=='output-and-sizes':binaries.extend([('managed_output-release','release/examples/managed_output'),('flow-release','release/flow')])
        for name,path in binaries:
            binary=Path(env['CARGO_TARGET_DIR'])/path
            if binary.is_file():artifacts.append(archive_binary(binary,name))
            else:errors.append('NATIVE_BINARY_MISSING:'+name)
        size_probe={'status':'NOT_RUN','reason':'SCOPED_DURABILITY_INCREMENT','checks_passed':None,
            'historical_receipt':'qualification/progress/LF-T007/producer-file-limit-release/receipt.json',
            'historical_receipt_requalified':False}
        if args.scope=='output-and-sizes':
            size_probe=run_output_sizes(Path(env['CARGO_TARGET_DIR'])/'release/examples/managed_output',Path(env['CARGO_TARGET_DIR'])/'release/flow','release')
            if not size_probe['checks_passed']:errors.append('NATIVE_OUTPUT_SIZE_PROBE_FAILED')
            errors.extend(size_probe_errors(size_probe,{Path(item['path']).name:item for item in artifacts}))
        rustc=subprocess.check_output(['rustc','--version','--verbose'],cwd=ROOT,env=env,text=True)
    if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
    passed=not errors and all(row['exit_code']==0 for row in rows);out.mkdir(parents=True)
    def write(name,value):
        path=out/name;path.write_text(json.dumps(value,indent=2)+'\n')
        return {'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size}
    raw=[]
    raw.append(dict(write('task-exit-readiness.json',exit_readiness),role='supplement'))
    raw.append(dict(write('native-output-size-probe.json',size_probe),role='supplement'))
    for index,row in enumerate(rows):
        if 'artifact_controls' in row:
            reference=write(f'{index}-artifact-controls.json',row['artifact_controls']);raw.append(dict(reference,role='supplement'));row['artifact_controls']=reference
        if 'output_controls' in row:
            reference=write(f'{index}-output-controls.json',row['output_controls']);raw.append(dict(reference,role='supplement'));row['output_controls']=reference
        for stream in ('stdout','stderr'):
            data=row[stream].encode()
            if data:
                name=hashlib.sha256(data).hexdigest()+'.log';path=out/name
                if not path.exists():path.write_bytes(data)
                reference={'path':name,'sha256':sha(path),'size_bytes':len(data)};raw.append(dict(reference,role='supplement'));row[stream]=reference
            else:row[stream]=None
    raw.append(dict(write('observations.json',{'commands':rows,'errors':errors}),role='observations'))
    raw.append(dict(write('build-manifest.json',{'source_revision':revision,'source_sha256':source_digest,'source_files':source,'dirty_tree':dirty,
        'cargo_lock_sha256':sha(ROOT/'Cargo.lock'),'clean_build_directory':True,'binary_artifacts':artifacts,'python':sys.version,'rustc':rustc,
        'build_profiles':['dev-tests']+(['release-size-probe'] if args.scope=='output-and-sizes' else []),'inherited_compiler_overrides':False}),role='build_manifest'))
    raw.append(dict(write('fixture-manifest.json',{'test':'tools/tests/test_managed_blob.py','sha256':sha(ROOT/'tools/tests/test_managed_blob.py'),
        'producer':'tests/fixtures/artifacts/blob_producer.py','producer_sha256':sha(ROOT/'tests/fixtures/artifacts/blob_producer.py'),
        'output_tests':'tools/tests/test_managed_output.py','output_tests_sha256':sha(ROOT/'tools/tests/test_managed_output.py'),
        'fault_injector':'tools/artifact_faults.py','fault_injector_sha256':sha(ROOT/'tools/artifact_faults.py'),
        'native_scope':'OPAQUE_ARGV_FILE_OUTPUT_COMMIT_AND_BLOBS','tested_payloads_bytes':[0,1048576]+([5368709120] if args.scope=='output-and-sizes' else [])}),role='fixture_manifest'))
    raw.append(dict(write('profile-manifest.json',{'path':'profiles/candidates/builder-linux.json','sha256':sha(ROOT/'profiles/candidates/builder-linux.json'),
        'status':'CANDIDATE_UNQUALIFIED','power_loss_qualified':False,'aggregate_producer_quota_qualified':False,
        'producer_file_enforcement':'RLIMIT_FSIZE_NATIVE_GATE_READBACK_CANDIDATE'}),role='profile_manifest'))
    review=ROOT/'qualification/reviews/LF-T007/managed-blob-foundation-review.md';data=review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(review.relative_to(ROOT)))!=digest:errors.append('REVIEW_SOURCE_CHANGED');passed=False
    (out/review.name).write_bytes(data);review_ref={'path':review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(review_ref,role='supplement'))
    output_review=ROOT/'qualification/reviews/LF-T007/output-commit-review.md';data=output_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(output_review.relative_to(ROOT)))!=digest:errors.append('OUTPUT_REVIEW_SOURCE_CHANGED');passed=False
    (out/output_review.name).write_bytes(data);output_review_ref={'path':output_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(output_review_ref,role='supplement'))
    limit_review=ROOT/'qualification/reviews/LF-T007/producer-file-limit-review.md';data=limit_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(limit_review.relative_to(ROOT)))!=digest:errors.append('LIMIT_REVIEW_SOURCE_CHANGED');passed=False
    (out/limit_review.name).write_bytes(data);limit_review_ref={'path':limit_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(limit_review_ref,role='supplement'))
    fault_review=ROOT/'qualification/reviews/LF-T007/durability-syscall-review.md';data=fault_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(fault_review.relative_to(ROOT)))!=digest:errors.append('FAULT_REVIEW_SOURCE_CHANGED');passed=False
    (out/fault_review.name).write_bytes(data);fault_review_ref={'path':fault_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(fault_review_ref,role='supplement'))
    cut_review=ROOT/'qualification/reviews/LF-T007/durability-process-death-review.md';data=cut_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(cut_review.relative_to(ROOT)))!=digest:errors.append('CUT_REVIEW_SOURCE_CHANGED');passed=False
    (out/cut_review.name).write_bytes(data);cut_review_ref={'path':cut_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(cut_review_ref,role='supplement'))
    equal_review=ROOT/'qualification/reviews/LF-T007/equal-object-durability-review.md';data=equal_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(equal_review.relative_to(ROOT)))!=digest:errors.append('EQUAL_REVIEW_SOURCE_CHANGED');passed=False
    (out/equal_review.name).write_bytes(data);equal_review_ref={'path':equal_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(equal_review_ref,role='supplement'))
    early_review=ROOT/'qualification/reviews/LF-T007/early-output-crash-review.md';data=early_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(early_review.relative_to(ROOT)))!=digest:errors.append('EARLY_REVIEW_SOURCE_CHANGED');passed=False
    (out/early_review.name).write_bytes(data);early_review_ref={'path':early_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(early_review_ref,role='supplement'))
    read_review=ROOT/'qualification/reviews/LF-T007/verification-read-review.md';data=read_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(read_review.relative_to(ROOT)))!=digest:errors.append('READ_REVIEW_SOURCE_CHANGED');passed=False
    (out/read_review.name).write_bytes(data);read_review_ref={'path':read_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(read_review_ref,role='supplement'))
    pending_review=ROOT/'qualification/reviews/LF-T007/pending-output-inspection-review.md';data=pending_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(pending_review.relative_to(ROOT)))!=digest:errors.append('PENDING_REVIEW_SOURCE_CHANGED');passed=False
    (out/pending_review.name).write_bytes(data);pending_review_ref={'path':pending_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(pending_review_ref,role='supplement'))
    stage_review=ROOT/'qualification/reviews/LF-T007/stage-registration-review.md';data=stage_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(stage_review.relative_to(ROOT)))!=digest:errors.append('STAGE_REVIEW_SOURCE_CHANGED');passed=False
    (out/stage_review.name).write_bytes(data);stage_review_ref={'path':stage_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(stage_review_ref,role='supplement'))
    quarantine_review=ROOT/'qualification/reviews/LF-T007/stage-quarantine-review.md';data=quarantine_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(quarantine_review.relative_to(ROOT)))!=digest:errors.append('QUARANTINE_REVIEW_SOURCE_CHANGED');passed=False
    (out/quarantine_review.name).write_bytes(data);quarantine_review_ref={'path':quarantine_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(quarantine_review_ref,role='supplement'))
    syscall_review=ROOT/'qualification/reviews/LF-T007/quarantine-syscall-review.md';data=syscall_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(syscall_review.relative_to(ROOT)))!=digest:errors.append('QUARANTINE_SYSCALL_REVIEW_SOURCE_CHANGED');passed=False
    (out/syscall_review.name).write_bytes(data);syscall_review_ref={'path':syscall_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(syscall_review_ref,role='supplement'))
    failed_review=ROOT/'qualification/reviews/LF-T007/failed-producer-retention-review.md';data=failed_review.read_bytes();digest=hashlib.sha256(data).hexdigest()
    if source.get(str(failed_review.relative_to(ROOT)))!=digest:errors.append('FAILED_RETENTION_REVIEW_SOURCE_CHANGED');passed=False
    (out/failed_review.name).write_bytes(data);failed_review_ref={'path':failed_review.name,'sha256':digest,'size_bytes':len(data)};raw.append(dict(failed_review_ref,role='supplement'))
    write('receipt.json',{'task_id':'LF-T007','source_revision':revision,'source_sha256':source_digest,'executed_at':datetime.now(timezone.utc).isoformat(),
        'development_snapshot':True,'checks_passed':passed,'slice_complete':False,'scope':'NATIVE_OPAQUE_ARGV_OUTPUT_COMMIT','evidence_level':'E2',
        'raw_evidence':raw,'review':review_ref,'output_review':output_review_ref,'producer_limit_review':limit_review_ref,'durability_review':fault_review_ref,
        'process_death_review':cut_review_ref,'equal_object_review':equal_review_ref,'early_output_review':early_review_ref,
        'verification_read_review':read_review_ref,'pending_inspection_review':pending_review_ref,'stage_registration_review':stage_review_ref,
        'stage_quarantine_review':quarantine_review_ref,'quarantine_syscall_review':syscall_review_ref,
        'failed_producer_retention_review':failed_review_ref,
        'execution_scope':args.scope,'size_probe_reexecuted':args.scope=='output-and-sizes','device_full_qualified':False,'power_loss_qualified':False,
        'reviewer':'OpenCode implementation agent; self-review only','output_commit':'EXERCISED_WITH_FAILURE_CONTROLS',
        'reuse_eligibility':'NOT_EVALUATED','publication':'NOT_PUBLISHED','product_qualification':'PARTIAL_COMPONENT_ONLY',
        'limitations':['One opaque argv output, launch-only provenance; no complete workflow output/check/publication or automatic reuse eligibility',
            'Native size-probe outcomes are explicit; no aggregate disk quota/global reservation, full process-memory/IPC qualification, complete fault/disk-full/sync/crash sweep or pending-output recovery',
            'No general hostile concurrent VFS, power-loss, approved platform/default/performance or independent release qualification']})
    print(json.dumps({'receipt':str(out.relative_to(ROOT)/'receipt.json'),'checks_passed':passed,'slice_complete':False,'scope':'NATIVE_OPAQUE_ARGV_OUTPUT_COMMIT'}))
    return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
