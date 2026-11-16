#!/usr/bin/env python3
"""Record LF-T040 development checks and an honest 1.1-final INCONCLUSIVE case.

Actual native checker tests are E1 observations; their synthetic input receipts
are not product evidence. Whole-case review and release qualification stay open.
"""
from datetime import datetime, timezone
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shlex
import subprocess
import sys
import tempfile

from dependencies import sha
from project import local_path
from record_gate_progress import snapshot, git
from record_slice import archive_binary

ROOT=Path(__file__).resolve().parents[1]
AUTHORITY=ROOT/'docs/baseline/authority/trs/validation'


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out',required=True)
    args=parser.parse_args()
    out=local_path(ROOT,args.out)
    if out.exists() or not out.is_relative_to(ROOT/'qualification/progress/LF-T040'):
        raise SystemExit('Use a new LF-T040 progress directory')
    source=snapshot(); revision=git('rev-parse','HEAD').strip()
    source_digest=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest()
    dirty=git('status','--porcelain','--untracked-files=all')
    commands=[
        [sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/native-startup/workspace-inventory.json',
            '--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],
        ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_evidence_cli.py','-v'],
        [sys.executable,'-B','tools/project.py','test-tools'],
        [sys.executable,'-B','tools/project.py','test-baseline'],
        [sys.executable,'-B','tools/project.py','verify'],
    ]
    results=[]; errors=[]
    with tempfile.TemporaryDirectory(prefix='evidence-core-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary)
        env={'PATH':os.environ['PATH'],'HOME':os.environ['HOME'],'CARGO_HOME':str(ROOT/'.cargo-home'),
            'CARGO_TARGET_DIR':str(temporary/'clean-build'),'CARGO_INCREMENTAL':'0','TMPDIR':str(temporary)}
        for index,command in enumerate(commands):
            packet=temporary/f'{index}-checker.json'
            result=subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_EVIDENCE_CORE_OBSERVATIONS=str(packet)),
                capture_output=True,text=True,timeout=300 if command[-1]=='test-tools' else 180)
            row={'argv':command,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
            if packet.exists():row['native_checker_controls']=json.loads(packet.read_text())
            if index==4 and not packet.exists():errors.append('NATIVE_CHECKER_OBSERVATIONS_MISSING')
            results.append(row)
        binary=Path(env['CARGO_TARGET_DIR'])/'debug/xtask'
        artifact=archive_binary(binary,'xtask') if binary.is_file() else None
        rustc=subprocess.check_output(['rustc','--version','--verbose'],cwd=ROOT,env=env,text=True)
        if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
        if artifact is None:errors.append('NATIVE_CHECKER_BINARY_MISSING')
        passed=not errors and all(row['exit_code']==0 for row in results)
        out.mkdir(parents=True)

        def write(name,value):
            path=out/name; path.write_text(json.dumps(value,indent=2)+'\n')
            return {'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size}

        raw=[]; logs={}
        def retain_streams(row):
            for stream in ('stdout','stderr'):
                data=row[stream].encode()
                if data:
                    digest=hashlib.sha256(data).hexdigest(); name=digest+'.log'
                    path=out/name
                    if not path.exists():path.write_bytes(data)
                    logs[name]={'path':name,'sha256':digest,'size_bytes':len(data),'role':'supplement'}
                    row[stream]={'path':name,'sha256':digest,'size_bytes':len(data)}
                else:row[stream]={'path':None,'sha256':hashlib.sha256(b'').hexdigest(),'size_bytes':0}
        for row in results:
            retain_streams(row)
            for command in row.get('native_checker_controls',{}).get('commands',[]):
                retain_streams(command)
        build_identity='xtask:sha256:'+artifact['sha256'] if artifact else None
        fixture_identity='tests:sha256:'+sha(ROOT/'tools/tests/test_evidence_cli.py')
        timestamp=datetime.now(timezone.utc).isoformat()
        requirement=next(row for row in json.loads((AUTHORITY/'requirements_FINAL.json').read_text()) if row['requirement_id']=='LF-VER-011')
        reviewer='OpenCode implementation agent; self-review only'
        case_command=shlex.join(commands[4])
        context={'schema_version':2,'requirement_id':'LF-VER-011','verification_case':requirement['verification_case'],
            'build_identity':build_identity,'source_sha256':source_digest,'fixture_identity':fixture_identity,
            'profile':'NATIVE_EVIDENCE_CHECKER_LOCAL_SNAPSHOT','selected_store':'SQLITE_WAL','target':platform.platform(),
            'features':['native_receipt_check','content_addressed_evidence_writer','native_requirement_coverage','candidate_applicability_joins','native_public_claim_joins'],'tool_identity':rustc,
            'observation_kind':'REAL_NATIVE_TEST','evidence_schema_sha256':sha(AUTHORITY/'qualification-record_FINAL.schema.json'),
            'command':case_command,'executed_at':timestamp,'reviewer':reviewer}
        selected={key:context[key] for key in ('build_identity','source_sha256','profile','selected_store',
            'target','features','tool_identity','evidence_schema_sha256')}
        raw.append(dict(write('current-selection.json',selected),role='supplement'))
        claims_bytes=(ROOT/'docs/claims.json').read_bytes()
        claims_digest=hashlib.sha256(claims_bytes).hexdigest()
        if claims_digest!=source.get('docs/claims.json'):
            errors.append('CLAIMS_SOURCE_CHANGED_DURING_CHECKS'); passed=False
        (out/'claims-input.json').write_bytes(claims_bytes)
        raw.append({'path':'claims-input.json','sha256':claims_digest,'size_bytes':len(claims_bytes),'role':'supplement'})
        if artifact:
            claims_check=subprocess.run([str(binary),'evidence','claims','--claims',str(out/'claims-input.json'),
                '--selection',str(out/'current-selection.json'),'--evidence-root',str(out)],
                cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
            claims_result={'argv':claims_check.args,'exit_code':claims_check.returncode,
                'stdout':claims_check.stdout,'stderr':claims_check.stderr,'claims_source':'docs/claims.json',
                'claims_source_sha256':claims_digest}
            if claims_check.returncode:errors.append('PUBLIC_CLAIMS_JOIN_FAILED'); passed=False
        else:
            claims_result={'status':'NOT_RUN','reason':'Native checker binary unavailable.'}
        raw.append(dict(write('native-claims-result.json',claims_result),role='supplement'))
        review=ROOT/'qualification/reviews/LF-T040/candidate-slice-review.md'
        review_reference=None
        if review.exists():
            review_bytes=review.read_bytes(); review_digest=hashlib.sha256(review_bytes).hexdigest()
            if review_digest!=source.get(str(review.relative_to(ROOT))):
                errors.append('REVIEW_SOURCE_CHANGED_DURING_CHECKS'); passed=False
            (out/'candidate-slice-review.md').write_bytes(review_bytes)
            review_reference={'path':'candidate-slice-review.md','sha256':review_digest,'size_bytes':len(review_bytes)}
            raw.append(dict(review_reference,role='supplement'))
        case_verdict='INCONCLUSIVE' if passed else 'FAIL'
        observations=[
            'Attempted the native evidence checker/writer hostile-input suite with retained exact command/output digests.',
            'Inputs are E0 fixtures and explicitly forged hostile data; none is product qualification evidence. Observations concern actual native checker behavior only.',
            'Full requirement/release coverage and substantive independent review remain incomplete; no product qualification is asserted.']
        manifests={
            'observations':dict(requirement_id='LF-VER-011',verification_case=requirement['verification_case'],command=case_command,
                executed_at=timestamp,reviewer=reviewer,observations=observations,observation_kind='REAL_NATIVE_TEST',synthetic=False,
                case_results=[{'case_id':requirement['verification_case'],'verdict':case_verdict}],commands=results,errors=errors),
            'build_manifest':dict(build_identity=build_identity,source_sha256=source_digest,selected_store='SQLITE_WAL',target=context['target'],
                features=context['features'],tool_identity=rustc,evidence_schema_sha256=context['evidence_schema_sha256'],synthetic=False,
                selected_store_scope='RECEIPT_JOIN_SELECTOR_NOT_PHYSICAL_ENGINE_QUALIFICATION',source_files=source,base_revision=revision,
                dirty_tree=dirty,clean_build_directory=True,binary_artifact=artifact,cargo_lock_sha256=sha(ROOT/'Cargo.lock')),
            'fixture_manifest':dict(fixture_identity=fixture_identity,observation_kind='REAL_NATIVE_TEST',synthetic=False,
                fixture_source='tools/tests/test_evidence_cli.py',inputs='SYNTHETIC_E0_AND_FORGED_RECEIPT_CONTROLS',
                schema_source='docs/baseline/authority/trs/validation/qualification-record_FINAL.schema.json'),
            'profile_manifest':dict(profile=context['profile'],selected_store=context['selected_store'],target=context['target'],features=context['features'],
                synthetic=False,scope='BOUNDED_DEVELOPMENT_CHECKER_ONLY',checker_limits={'json_bytes':1048576,'raw_file_bytes':8388608,'aggregate_raw_bytes':33554432})}
        for role,body in manifests.items():
            raw.append(dict(write(role+'.json',body),role=role))
        raw.extend(logs.values())
        record={'schema_version':'1.1-final','requirement_id':'LF-VER-011','verification_case':requirement['verification_case'],
            'command':case_command,'expected':requirement['pass_criterion'],'reviewer':reviewer,
            'evidence_level':'E1','synthetic':False,'build_identity':build_identity,'source_sha256':source_digest,
            'fixture_identity':fixture_identity,'profile':context['profile'],'method':requirement['verification_method'],
            'executed_at':timestamp,'observations':observations,'raw_evidence':raw,'verdict':case_verdict,
            'reason':('Bounded native checker/writer component exercised; complete requirement coverage and independent substantive review remain open.'
                if passed else 'Development checks failed or their source binding was invalid; inspect retained exact commands and errors.')}
        write('qualification-record.json',record); write('expectation.json',context)
        verification=None
        if artifact:
            retained=out/'retained'; retained.mkdir()
            verification=subprocess.run([str(binary),'evidence','write','--record',str(out/'qualification-record.json'),
                '--evidence-root',str(out),'--expectation',str(out/'expectation.json'),'--out-dir',str(retained)],
                cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
            write('native-writer-result.json',{'argv':verification.args,'exit_code':verification.returncode,
                'stdout':verification.stdout,'stderr':verification.stderr})
        else:
            write('native-writer-result.json',{'status':'NOT_RUN','reason':'Native checker binary unavailable; no output receipt was claimed.'})
        passed=passed and verification is not None and verification.returncode==0
        write('receipt.json',{'task_id':'LF-T040','slice_complete':False,'checks_passed':passed,'source_revision':revision,
            'source_sha256':source_digest,'development_snapshot':True,'executed_at':timestamp,
            'qualification_record':'qualification-record.json','native_writer_result':'native-writer-result.json',
            'native_claims_result':'native-claims-result.json',
            'slice_self_review':review_reference,
            'raw_manifests':raw,'product_qualification':'NOT_PROVEN','requirement_verdict':case_verdict,
            'limitations':['No independent substantive evidence review','No aggregate release or conditional applicability closure',
                'Trusted local snapshot only; hostile concurrent filesystem, remote evidence retrieval and power-loss qualification not established',
                'Current source is explicitly dirty; no clean checkpoint or prior-receipt promotion is implied']})
    print(json.dumps({'receipt':str(out.relative_to(ROOT)/'receipt.json'),'checks_passed':passed,'slice_complete':False,'requirement_verdict':case_verdict}))
    return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
