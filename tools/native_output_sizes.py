"""Actual retained 1 MiB/5 GiB argv-output probes; no performance/support approval."""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import time

ROOT=Path(__file__).resolve().parents[1]


def timeout_result(command,error):
    def text(value):return value.decode('utf-8',errors='replace') if isinstance(value,bytes) else value or ''
    return {'argv':command,'status':'TIMED_OUT','stdout':text(error.stdout),'stderr':text(error.stderr),
        'shutdown':'NOT_INDEPENDENTLY_OBSERVED_BY_PILOT','success':False}


def content_id(domain,value):
    raw=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
    prefix=b'localflow\0'+struct.pack('>HH',1,len(domain))+domain.encode()+struct.pack('>Q',len(raw))
    return domain+':sha256:'+hashlib.sha256(prefix+raw).hexdigest()


def run(binary,flow,build_profile):
    if build_profile not in ('dev','release'):raise ValueError('Explicit native build profile required')
    parent=ROOT/'qualification/raw/output-size-pilots';parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    campaign=parent/os.urandom(16).hex();campaign.mkdir(mode=0o700)
    profile=json.loads((ROOT/'profiles/candidates/builder-linux.json').read_text());profile.pop('profile_id')
    profile['limits'].update(staging_bytes=str(6*1024**3),task_deadline_ms='30000',invocation_deadline_ms='90000',reader_lifetime_ms='60000')
    profile['profile_id']=content_id('profile',profile);profile_path=campaign/'profile.json'
    profile_path.write_text(json.dumps(profile,indent=2)+'\n');profile_path.chmod(0o600)
    rows=[];errors=[]
    for size in (1048576,5368709120):
        workspace=campaign/f'workspace-{size}';row={'size_bytes':size,'workspace':str(workspace.relative_to(ROOT))};rows.append(row)
        command=[str(flow),'init','--workspace',str(workspace),'--profile',str(profile_path),'--candidate-profile','--intent','command:r128:'+'a'*32,'--json']
        try:initialized=subprocess.run(command,cwd=ROOT,capture_output=True,text=True,timeout=30)
        except subprocess.TimeoutExpired as error:
            row['initialization']=timeout_result(command,error);errors.append('WORKSPACE_INIT_TIMED_OUT');continue
        row['initialization']={'argv':command,'exit_code':initialized.returncode,'stdout':initialized.stdout,'stderr':initialized.stderr}
        if initialized.returncode:errors.append('WORKSPACE_INIT_FAILED');continue
        started=time.monotonic_ns();expected=hashlib.sha256();block=b'a'*65536
        for _ in range(size//len(block)):expected.update(block)
        digest='sha256:'+expected.hexdigest();row['independent_expected_digest']={'digest':digest,'bytes_hashed':size,'buffer_bytes':len(block),'elapsed_ns':time.monotonic_ns()-started}
        config={'interpreter':sys.executable,'producer':str(ROOT/'tests/fixtures/artifacts/blob_producer.py'),'size_bytes':str(size),'mode':'stable',
            'expected_digest':digest,'launch_intent_id':'command:r128:'+'b'*32,'output_intent_id':'command:r128:'+'d'*32,'codec':'opaque.bytes','codec_version':'1'}
        path=campaign/f'run-{size}.json';raw=(json.dumps(config,sort_keys=True,separators=(',',':'))+'\n').encode();path.write_bytes(raw);path.chmod(0o600)
        command=[str(binary),'run',str(workspace),str(profile_path),str(path)];started=time.monotonic_ns()
        try:result=subprocess.run(command,cwd=ROOT,capture_output=True,text=True,timeout=120)
        except subprocess.TimeoutExpired as error:
            row['execution']=timeout_result(command,error);errors.append('OUTPUT_EXECUTION_TIMED_OUT');continue
        row['execution']={'argv':command,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr,
            'elapsed_ns':time.monotonic_ns()-started,'input_sha256':hashlib.sha256(raw).hexdigest()}
        if result.returncode:errors.append('OUTPUT_EXECUTION_FAILED');continue
        data=json.loads(result.stdout);record=data['receipt']['result'];blob=workspace/('blob-'+digest[7:])
        if (record['payload']['blob_digest']!=digest or record['payload']['byte_count']!=str(size)
            or data['receipt']['producer_file_size_limit_bytes']!=str(size) or not data['process_result']['quiescent']
            or blob.stat().st_size!=size or (workspace/'artifact.stage.pending').exists()):errors.append('OUTPUT_SIZE_OR_COMMIT_MISMATCH')
        inspection=campaign/f'inspect-{size}.json';inspection.write_text(json.dumps({'intent_id':config['output_intent_id']}));inspection.chmod(0o600)
        command=[str(binary),'inspect',str(workspace),str(profile_path),str(inspection)];started=time.monotonic_ns()
        try:checked=subprocess.run(command,cwd=ROOT,env={'PATH':'/nonexistent','HOME':str(campaign)},capture_output=True,text=True,timeout=90)
        except subprocess.TimeoutExpired as error:
            row['native_reopen']=timeout_result(command,error);errors.append('NATIVE_REOPEN_TIMED_OUT');continue
        row['native_reopen']={'argv':command,'exit_code':checked.returncode,'stdout':checked.stdout,'stderr':checked.stderr,'elapsed_ns':time.monotonic_ns()-started}
        if checked.returncode or json.loads(checked.stdout).get('receipt')!=data['receipt']:errors.append('PASSIVE_NATIVE_REOPEN_FAILED')
        row['retained_blob']={'path':str(blob.relative_to(ROOT)),'digest':digest,'size_bytes':blob.stat().st_size,
            'retained_committed_result':True,'native_final_hash_bytes':size,'native_commit_reverify_bytes':size,'native_inspection_reverify_bytes':size}
    return {'schema_version':1,'scope':'EXPLORATORY_NATIVE_OPAQUE_ARGV_SIZES_NOT_PERFORMANCE_CONFIRMATION','build_profile':build_profile,
        'binary_sha256':hashlib.sha256(Path(binary).read_bytes()).hexdigest(),'flow_sha256':hashlib.sha256(Path(flow).read_bytes()).hexdigest(),
        'profile':{'path':str(profile_path.relative_to(ROOT)),'sha256':hashlib.sha256(profile_path.read_bytes()).hexdigest(),'profile_id':profile['profile_id'],'approved':False},
        'cases':rows,'errors':errors,'checks_passed':not errors,'committed_workspaces_retained':True,
        'coordinator_rss_qualified':False,'ipc_byte_trace_qualified':False,'power_loss_qualified':False,'performance_qualified':False}
