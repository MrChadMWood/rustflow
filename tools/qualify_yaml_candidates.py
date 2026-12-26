#!/usr/bin/env python3
"""Create-only LF-T010 isolated parser/process evidence, never product adoption."""
import argparse
from datetime import datetime,timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import resource
import select
import selectors
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from dependencies import sha
from project import local_path
from record_gate_progress import snapshot,git
from record_slice import prepare_target

ROOT=Path(__file__).resolve().parents[1]
MANIFEST='qualification/candidates/yaml-parsers/Cargo.toml'
INVENTORY='qualification/candidates/yaml-parsers/inventory-reviewed.json'
POLICY='qualification/candidates/yaml-parsers/policy-reviewed.json'


class ParserEnforcementUnavailable(RuntimeError):
    pass


def admit_enforcement():
    """Refuse before fork if the requested materialized hard limit cannot be set."""
    required=((resource.RLIMIT_AS,64*1024*1024),(resource.RLIMIT_CPU,1),(resource.RLIMIT_CORE,0))
    try:
        for kind,amount in required:
            _,hard=resource.getrlimit(kind)
            if hard!=resource.RLIM_INFINITY and hard<amount:raise ParserEnforcementUnavailable('PARSER_ENFORCEMENT_UNAVAILABLE')
    except (OSError,ValueError) as failure:raise ParserEnforcementUnavailable('PARSER_ENFORCEMENT_UNAVAILABLE') from failure
    return required


def observed_process(argv,payload,environment,cwd,listener,withhold=False,output_limit=8192,hold_after_payload=False,held_watchdog=False):
    required=admit_enforcement()
    def limits():
        for kind,amount in required:
            resource.setrlimit(kind,(amount,amount))
            if resource.getrlimit(kind)!=(amount,amount):raise ParserEnforcementUnavailable('PARSER_ENFORCEMENT_READBACK_MISMATCH')
    started=time.monotonic();process=subprocess.Popen(argv,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
        cwd=cwd,env=environment,preexec_fn=limits)
    pidfd=os.pidfd_open(process.pid);selector=selectors.DefaultSelector();output={'stdout':bytearray(),'stderr':bytearray()}
    selector.register(listener,selectors.EVENT_READ,'canary');eof=set();contacts=0;status=None;usage=None;killed=False
    deadline=started+(.25 if withhold or held_watchdog else 3)
    try:
        if not withhold:
            process.stdin.write(payload);process.stdin.flush()
            if not hold_after_payload:process.stdin.close()
        for stream,name in ((process.stdout,'stdout'),(process.stderr,'stderr')):
            os.set_blocking(stream.fileno(),False);selector.register(stream,selectors.EVENT_READ,name)
        while status is None or len(eof)!=2:
            for key,_ in selector.select(.005):
                name=key.data
                if name=='canary':
                    connection,_=listener.accept();connection.close();contacts+=1;continue
                data=os.read(key.fileobj.fileno(),4096)
                if not data:selector.unregister(key.fileobj);eof.add(name)
                else:
                    output[name].extend(data)
                    if sum(len(data) for data in output.values())>output_limit:raise RuntimeError('PROBE_OUTPUT_LIMIT')
            if status is None:
                waited,raw_status,observed_usage=os.wait4(process.pid,os.WNOHANG)
                if waited:status=raw_status;usage=observed_usage;process.returncode=os.waitstatus_to_exitcode(status)
            if time.monotonic()>=deadline and not killed:
                if status is None:os.kill(process.pid,signal.SIGKILL)
                killed=True;deadline=time.monotonic()+2
            elif killed and time.monotonic()>=deadline:raise RuntimeError('UNOBSERVED_PROBE_QUIESCENCE')
        dead=bool(select.select([pidfd],[],[],0)[0])
        return dict(argv=argv,pid=process.pid,exit_code=process.returncode,stdout=output['stdout'].decode(errors='replace'),stderr=output['stderr'].decode(errors='replace'),
            wall_killed=killed,wait4_reaped=True,pidfd_dead=dead,pipe_eof=sorted(eof),canary_contacts=contacts,elapsed_seconds=time.monotonic()-started,
            peak_rss_kib=usage.ru_maxrss,user_cpu_seconds=usage.ru_utime,system_cpu_seconds=usage.ru_stime,
            resource_scope='ENTIRE_CHILD_LIFETIME_INCLUDING_PREEXEC_UNSHARE_AND_NATIVE_IMAGE',output_limit_bytes=output_limit,stdin_held_open=hold_after_payload)
    finally:
        if status is None:
            try:os.kill(process.pid,signal.SIGKILL)
            except ProcessLookupError:pass
            _,status,_=os.wait4(process.pid,0);process.returncode=os.waitstatus_to_exitcode(status)
        if not process.stdin.closed:process.stdin.close()
        process.stdout.close();process.stderr.close();selector.close();os.close(pidfd)


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True);parser.add_argument('--spans',action='store_true');parser.add_argument('--range-correction',action='store_true');parser.add_argument('--typed-scalars',action='store_true');parser.add_argument('--documents',action='store_true');parser.add_argument('--schemas',action='store_true');parser.add_argument('--io-monitor',action='store_true');parser.add_argument('--aggregate',action='store_true');args=parser.parse_args()
    if args.aggregate and not args.io_monitor:raise SystemExit('Aggregate scope requires all earlier process/trace/schema controls')
    if args.io_monitor and not args.schemas:raise SystemExit('I/O monitoring requires every earlier schema/document/parser control')
    if args.schemas and not args.documents:raise SystemExit('Schemas require all prior document/scalar/parser controls')
    if args.documents and not args.typed_scalars:raise SystemExit('Documents require all prior typed/parser/foreign-source controls')
    if args.typed_scalars and not args.range_correction:raise SystemExit('Typed scalars require attested corrected parser and preceding controls')
    if args.range_correction and not args.spans:raise SystemExit('Range correction requires independent span controls')
    manifest='qualification/candidates/yaml-typed-scalars/Cargo.toml' if args.typed_scalars else 'qualification/candidates/yaml-range-correction/Cargo.toml' if args.range_correction else MANIFEST
    out=local_path(ROOT,args.out)
    if out.exists() or not out.is_relative_to(ROOT/'qualification/progress/LF-T010'):raise SystemExit('Use a new LF-T010 progress directory')
    source=snapshot();revision=git('rev-parse','HEAD').strip();dirty=git('status','--porcelain','--untracked-files=all');index_before=hashlib.sha256(git('ls-files','--stage','-z').encode()).hexdigest()
    product_lock=sha(ROOT/'Cargo.lock');rows=[];errors=[];probes=[];prepare_target(ROOT)
    profile=json.loads((ROOT/'profiles/candidates/builder-linux.json').read_text())
    base=dict(bytes=int(profile['limits']['source_bytes']),depth=int(profile['limits']['source_depth']),events=int(profile['limits']['source_tokens']),
        key_bytes=int(profile['limits']['map_key_bytes']),scalar_bytes=int(profile['limits']['metadata_document_bytes']),work=int(profile['limits']['parser_work']))
    helper=json.loads((ROOT/'contracts/namespace-helper.json').read_text())
    if sha(Path(helper['path']))!=helper['sha256']:raise SystemExit('Namespace helper changed')
    with tempfile.TemporaryDirectory(prefix='yaml-qualification-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary);environment=dict(PATH=os.environ['PATH'],HOME=os.environ['HOME'],CARGO_HOME=str(ROOT/'.cargo-home'),CARGO_TARGET_DIR=str(temporary/'build'),CARGO_INCREMENTAL='0',TMPDIR=str(temporary))
        admission=[sys.executable,'-B','tools/verify_yaml_typed_candidate.py'] if args.typed_scalars else [sys.executable,'-B','tools/verify_yaml_range_correction.py'] if args.range_correction else [sys.executable,'-B','tools/dependencies.py','check',INVENTORY,'--manifest',manifest,'--policy',POLICY]
        commands=[admission,
            ['cargo','fmt','--manifest-path',manifest,'--','--check'],
            ['cargo','clippy','--manifest-path',manifest,'--all-targets','--locked','--offline','--','-D','warnings'],
            ['cargo','test','--manifest-path',manifest,'--locked','--offline'],
            ['cargo','build','--manifest-path',manifest,'--bin','yaml-policy-probe','--locked','--offline']]
        if args.spans:commands[-1]=['cargo','build','--manifest-path',manifest,'--bins','--locked','--offline']
        if args.range_correction:commands.insert(1,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_yaml_range_attestation.py','-v'])
        if args.typed_scalars:
            commands.insert(1,[sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/task-config/workspace-inventory.json','--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'])
            commands.append(['cargo','build','--locked','--offline','-p','flow-cli','--bin', 'rflow'])
        if args.io_monitor:commands.insert(1,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_yaml_enforcement.py','-v'])
        for command in commands:
            result=subprocess.run(command,cwd=ROOT,env=environment,capture_output=True,text=True,timeout=180)
            rows.append(dict(argv=command,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
            if result.returncode:errors.append('PREPARATION_CHECK_FAILED');break
        if not errors:
            binary=Path(environment['CARGO_TARGET_DIR'])/'debug/yaml-policy-probe'
            cases=[('valid_mapping',b'schema_version: 1\ndata: [safe, "yes", "001"]\n',None,{}),
                ('valid_empty_mapping',b'{}\n',None,{}),('valid_version_directive',b'%YAML 1.2\n---\na: safe\n',None,{}),
                ('duplicate_keys',b'same: 1\nsame: 2\n','YAML_DUPLICATE_KEY',{}),
                ('quoted_duplicate_keys',b'"same": 1\nsame: 2\n','YAML_DUPLICATE_KEY',{}),
                ('unicode_duplicate_keys','"é": 1\né: 2\n'.encode(),'YAML_DUPLICATE_KEY',{}),
                ('nested_scopes_allow_same_key',b'a: {same: 1}\nb: {same: 2}\n',None,{}),
                ('scalar_tag',b'a: !!str text\n','YAML_TAG_FORBIDDEN',{}),
                ('collection_tag',b'a: !!seq [safe]\n','YAML_TAG_FORBIDDEN',{}),
                ('alias',b'first: &one [safe]\nsecond: *one\n','YAML_REFERENCE_FORBIDDEN',{}),
                ('merge_key',b'<<: {}\n','YAML_MERGE_FORBIDDEN',{}),
                ('multiple_documents',b'a: safe\n---\nb: safe\n','YAML_MULTIPLE_DOCUMENTS',{}),
                ('nonfinite',b'a: .nan\n','YAML_NONFINITE_SCALAR',{}),
                ('overflow_float',b'a: 1e99999\n','YAML_NONFINITE_SCALAR',{}),
                ('ambiguous_boolean',b'a: yes\n','YAML_AMBIGUOUS_SCALAR',{}),
                ('ambiguous_timestamp',b'a: 2026-10-18\n','YAML_AMBIGUOUS_SCALAR',{}),
                ('non_string_key',b'1: safe\n','YAML_STRING_KEY_REQUIRED',{}),
                ('complex_key',b'? [a, b]\n: safe\n','YAML_STRING_KEY_REQUIRED',{}),
                ('unsupported_version',b'%YAML 1.1\n---\na: safe\n','YAML_DIRECTIVE_FORBIDDEN',{}),
                ('unused_tag_directive',b'%TAG !t! tag:example.invalid,2026:\n---\na: safe\n','YAML_DIRECTIVE_FORBIDDEN',{}),
                ('directive_text_inside_quote',b'a: "%YAML 1.1"\n',None,{}),
                ('multiline_directive_text_inside_quote',b'a: "first\n  %YAML 1.1\n  last"\n',None,{}),
                ('unindented_quote_continuation',b'a: "first\n%YAML 1.1\nlast"\n','YAML_SYNTAX',{}),
                ('invalid_utf8',b'a: \xff\n','INVALID_UTF8',{}),
                ('nul_cannot_hide_trailing_input',b'a: safe\x00\n---\nb: bad\n','YAML_CONTROL_CHARACTER',{}),
                ('byte_exact',b'{}\n',None,{'bytes':3}),('byte_over',b'{}\n ','RESOURCE_LIMIT',{'bytes':3}),
                ('depth_over',b'a: [[[safe]]]\n','RESOURCE_LIMIT',{'depth':2}),
                ('event_aggregate',b'a: [a, b, c, d, e, f]\n','RESOURCE_LIMIT',{'events':8}),
                ('key_over',b'abcd: safe\n','RESOURCE_LIMIT',{'key_bytes':3}),
                ('scalar_exact',b'a: x\n',None,{'scalar_bytes':2}),('scalar_aggregate',b'a: [xx, xx, xx]\n','RESOURCE_LIMIT',{'scalar_bytes':5}),
                ('work_over',b'a: safe\n','RESOURCE_LIMIT',{'work':1}),
                ('many_small_items',('a: ['+','.join('safe' for _ in range(100))+']\n').encode(),'RESOURCE_LIMIT',{'scalar_bytes':32})]
            listener=socket.socket();listener.bind(('127.0.0.1',0));listener.listen();listener.setblocking(False)
            connection=socket.create_connection(listener.getsockname());accepted,_=listener.accept();accepted.close();connection.close()
            port=listener.getsockname()[1]
            denied_code="import socket\ntry: socket.create_connection(('127.0.0.1',"+str(port)+"),.25)\nexcept OSError: print('NETWORK_DENIED')\nelse: raise SystemExit('NETWORK_ESCAPED')"
            prefix=[helper['path'],'--user','--map-root-user','--net','--']
            control=observed_process(prefix+[sys.executable,'-I','-S','-c',denied_code],b'',environment,temporary,listener)
            probes.append(dict(case='actual_namespace_denial_control',**control))
            if control['exit_code'] or control['stdout'].strip()!='NETWORK_DENIED' or control['canary_contacts']:errors.append('NETWORK_DENIAL_CONTROL_FAILED')
            controls=[('hard_memory_limit_positive_control',"try: value=bytearray(128*1024*1024)\nexcept MemoryError: print('MEMORY_REFUSED')\nelse: raise SystemExit('MEMORY_ESCAPED')",'MEMORY_REFUSED'),
                ('hard_memory_limit_raise_refused',"import resource\ntry: resource.setrlimit(resource.RLIMIT_AS,(128*1024*1024,128*1024*1024))\nexcept (ValueError,OSError): print('RAISE_REFUSED')\nelse: raise SystemExit('RAISE_ESCAPED')",'RAISE_REFUSED'),
                ('hard_cpu_limit_positive_control','while True: pass',None)]
            for name,code,expected in controls:
                observed=observed_process(prefix+[sys.executable,'-I','-S','-c',code],b'',environment,temporary,listener)
                success=(observed['exit_code']==0 and observed['stdout'].strip()==expected) if expected else (observed['exit_code']==-signal.SIGKILL and not observed['wall_killed'] and observed['user_cpu_seconds']+observed['system_cpu_seconds']>=.75)
                success=success and observed['wait4_reaped'] and observed['pidfd_dead'] and observed['pipe_eof']==['stderr','stdout']
                if not success:errors.append('RESOURCE_CONTROL_FAILED:'+name)
                probes.append(dict(case=name,passed=success,**observed))
            canary=temporary/'passive-canary';canary.write_text('positive');canary.unlink()
            cases.extend([('object_construction_tag',('a: !<tag:yaml.org,2002:python/object/apply:os.system> ["touch '+str(canary)+'"]\n').encode(),'YAML_TAG_FORBIDDEN',{}),
                ('remote_include_tag',('a: !include http://127.0.0.1:'+str(port)+'/canary\n').encode(),'YAML_TAG_FORBIDDEN',{}),
                ('url_is_unresolved_literal',('a: http://127.0.0.1:'+str(port)+'/canary\n').encode(),None,{})])
            for backend in ('yaml-rust2','saphyr'):
                for name,payload,expected,overrides in cases:
                    limits=dict(base,**overrides);argv=prefix+[str(binary),backend]+[str(limits[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work')]
                    observed=observed_process(argv,payload,environment,temporary,listener)
                    fields=observed['stdout'].strip().split('\t')
                    success=observed['exit_code']==(0 if expected is None else 2) and fields[0]==('POLICY_ACCEPTED' if expected is None else 'POLICY_REJECTED')
                    if expected is not None:success=success and len(fields)>1 and fields[1]==expected
                    if name in ('duplicate_keys','quoted_duplicate_keys','unicode_duplicate_keys'):
                        success=success and fields[2:4]==['2','1'] and fields[5:7]==['1','1']
                    success=success and observed['pidfd_dead'] and observed['pipe_eof']==['stderr','stdout'] and not observed['canary_contacts'] and not observed['wall_killed'] and not canary.exists()
                    if not success:errors.append('POLICY_ORACLE_FAILED:'+backend+':'+name)
                    probes.append(dict(case=name,backend=backend,expected_code=expected,passed=success,limits=limits,input_hex=payload.hex(),input_sha256=hashlib.sha256(payload).hexdigest(),**observed))
                argv=prefix+[str(binary),backend]+[str(base[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work')]
                observed=observed_process(argv,b'',environment,temporary,listener,withhold=True)
                success=observed['wall_killed'] and observed['exit_code']==-signal.SIGKILL and observed['pidfd_dead'] and observed['pipe_eof']==['stderr','stdout']
                if not success:errors.append('WATCHDOG_QUIESCENCE_FAILED:'+backend)
                probes.append(dict(case='withheld_input_forced_stop',backend=backend,passed=success,**observed))
            span_artifact=None;scalar_artifact=None;model_artifact=None;document_artifact=None;schema_artifact=None;io_artifact=None;io_observations=None;batch_artifact=None
            if args.spans:
                spec=importlib.util.spec_from_file_location('yaml_span_oracle',ROOT/'qualification/candidates/yaml-parsers/span_oracle.py')
                oracle=importlib.util.module_from_spec(spec);spec.loader.exec_module(oracle)
                lexical=None
                if args.range_correction:
                    sys.path.insert(0,str(ROOT/'qualification/candidates/yaml-parsers'))
                    try:
                        spec=importlib.util.spec_from_file_location('yaml_lexical_oracle',ROOT/'qualification/candidates/yaml-parsers/lexical_oracle.py')
                        lexical=importlib.util.module_from_spec(spec);spec.loader.exec_module(lexical)
                    finally:sys.path.pop(0)
                span_binary=Path(environment['CARGO_TARGET_DIR'])/'debug/yaml-span-probe';assertions=unittest.TestCase()
                for backend in ('yaml-rust2','saphyr'):
                    fixtures=lexical.cases() if args.range_correction and backend=='saphyr' else oracle.cases()
                    for fixture in fixtures:
                        payload=fixture['source'].encode();argv=prefix+[str(span_binary),'source',backend]+[str(base[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work')]
                        observed=observed_process(argv,payload,environment,temporary,listener);error=None
                        try:
                            assertions.assertEqual(observed['exit_code'],0)
                            if args.range_correction and backend=='saphyr':lexical.assert_full(assertions,fixture,oracle.parse(observed['stdout'].encode()))
                            else:oracle.assert_case(assertions,fixture,backend,oracle.parse(observed['stdout'].encode()))
                            assertions.assertTrue(observed['pidfd_dead']);assertions.assertEqual(observed['pipe_eof'],['stderr','stdout']);assertions.assertFalse(observed['wall_killed']);assertions.assertEqual(observed['canary_contacts'],0)
                        except AssertionError as failure:error=str(failure);errors.append('SOURCE_SPAN_ORACLE_FAILED:'+backend+':'+fixture['name'])
                        probes.append(dict(case='source_span:'+fixture['name'],backend=backend,passed=error is None,oracle_error=error,fixture=fixture,input_sha256=hashlib.sha256(payload).hexdigest(),**observed))
                    payload='é: café\nafter: tail\n'.encode();argv=prefix+[str(span_binary),'raw',backend]+[str(base[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work')]
                    observed=observed_process(argv,payload,environment,temporary,listener);fields=oracle.parse(observed['stdout'].encode())
                    tail=next((row for row in fields if len(row)>3 and row[1]==b'tail'.hex()),None)
                    success=observed['exit_code']==0 and tail is not None and int(tail[3])!=len('é: café\nafter: '.encode()) and observed['pidfd_dead'] and observed['pipe_eof']==['stderr','stdout']
                    if not success:errors.append('RAW_INDEX_NEGATIVE_CONTROL_FAILED:'+backend)
                    probes.append(dict(case='raw_index_is_not_utf8_byte_offset',backend=backend,passed=success,**observed))
                    for name,payload,code in [('alias',b'first: &one [safe]\nsecond: *one\n','YAML_REFERENCE_FORBIDDEN'),('duplicates',b'a: x\na: y\n','YAML_DUPLICATE_KEY'),('invalid_utf8',b'a: \xff\n','INVALID_UTF8')]:
                        argv=prefix+[str(span_binary),'source',backend]+[str(base[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work')]
                        observed=observed_process(argv,payload,environment,temporary,listener)
                        success=observed['exit_code']==2 and observed['stdout'].strip()=='REJECT\t'+code and observed['pidfd_dead'] and observed['pipe_eof']==['stderr','stdout']
                        if not success:errors.append('SOURCE_CAPTURE_REFUSAL_FAILED:'+backend+':'+name)
                        probes.append(dict(case='source_capture_refuses:'+name,backend=backend,passed=success,**observed))
                span_retained=ROOT/'qualification/raw/builds'/sha(span_binary)/'yaml-span-probe';span_retained.parent.mkdir(parents=True,exist_ok=True)
                if not span_retained.exists():shutil.copy2(span_binary,span_retained)
                if sha(span_retained)!=sha(span_binary):raise SystemExit('Retained span binary differs')
                span_artifact=dict(path=str(span_retained.relative_to(ROOT)),sha256=sha(span_retained),size_bytes=span_retained.stat().st_size)
            if args.typed_scalars:
                spec=importlib.util.spec_from_file_location('yaml_typed_scalar_oracle',ROOT/'qualification/candidates/yaml-parsers/typed_scalar_oracle.py')
                typed=importlib.util.module_from_spec(spec);spec.loader.exec_module(typed)
                scalar_binary=Path(environment['CARGO_TARGET_DIR'])/'debug/yaml-scalar-probe';model_binary=Path(environment['CARGO_TARGET_DIR'])/'debug/rflow';assertions=unittest.TestCase()
                for fixture in typed.cases():
                    observed=observed_process(prefix+typed.command(scalar_binary,fixture),fixture['raw'].encode(),environment,temporary,listener);error=None
                    try:typed.assert_case(assertions,fixture,observed['exit_code'],observed['stdout'])
                    except AssertionError as failure:error=str(failure);errors.append('TYPED_SCALAR_ORACLE_FAILED:'+fixture['name'])
                    probes.append(dict(case='typed_scalar:'+fixture['name'],passed=error is None,oracle_error=error,fixture=fixture,**observed))
                    if fixture['error'] is None and error is None:
                        _,tag,payload=observed['stdout'].rstrip('\n').split('\t');value=typed.value_record(tag,payload)
                        model_input=temporary/'typed-value.json';model_input.write_text(json.dumps(value,ensure_ascii=False))
                        argv=prefix+[str(model_binary),'value',str(model_input),'--profile',str(ROOT/'profiles/candidates/builder-linux.json'),'--candidate-profile']
                        model=observed_process(argv,b'',environment,temporary,listener,output_limit=int(profile['limits']['query_bytes']));model_error=None
                        try:
                            assertions.assertEqual(model['exit_code'],0,model['stdout']+model['stderr']);data=json.loads(model['stdout'])
                            canonical=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
                            domain=b'result';preimage=b'localflow\0'+struct.pack('>HH',1,len(domain))+domain+struct.pack('>Q',len(canonical))+canonical
                            assertions.assertEqual(data['record_id'],'result:sha256:'+hashlib.sha256(preimage).hexdigest());assertions.assertEqual(data['canonical_utf8_hex'],canonical.hex())
                        except (AssertionError,ValueError,KeyError) as failure:model_error=str(failure);errors.append('MODEL_VALUE_CONFORMANCE_FAILED:'+fixture['name'])
                        probes.append(dict(case='native_value_conformance:'+fixture['name'],passed=model_error is None,oracle_error=model_error,normalized_value=value,**model))
                for fixture in typed.documents():
                    observed=observed_process(prefix+typed.document_command(scalar_binary,fixture),fixture['source'].encode(),environment,temporary,listener);error=None
                    try:typed.assert_document(assertions,fixture,observed['exit_code'],observed['stdout'])
                    except AssertionError as failure:error=str(failure);errors.append('TYPED_DOCUMENT_ORACLE_FAILED:'+fixture['name'])
                    probes.append(dict(case='typed_document:'+fixture['name'],passed=error is None,oracle_error=error,fixture=fixture,**observed))
                for source_binary,name in ((scalar_binary,'yaml-scalar-probe'),(model_binary,'flow')):
                    retained_binary=ROOT/'qualification/raw/builds'/sha(source_binary)/name;retained_binary.parent.mkdir(parents=True,exist_ok=True)
                    if not retained_binary.exists():shutil.copy2(source_binary,retained_binary)
                    if sha(retained_binary)!=sha(source_binary):raise SystemExit('Retained scalar/model binary differs')
                    item=dict(path=str(retained_binary.relative_to(ROOT)),sha256=sha(retained_binary),size_bytes=retained_binary.stat().st_size)
                    if name=='flow':model_artifact=item
                    else:scalar_artifact=item
                if args.documents:
                    spec=importlib.util.spec_from_file_location('yaml_document_oracle',ROOT/'qualification/candidates/yaml-parsers/document_oracle.py')
                    documents=importlib.util.module_from_spec(spec);spec.loader.exec_module(documents)
                    document_binary=Path(environment['CARGO_TARGET_DIR'])/'debug/yaml-document-probe'
                    for fixture in documents.cases():
                        observed=observed_process(prefix+documents.command(document_binary,fixture),fixture['source'].encode(),environment,temporary,listener,output_limit=int(profile['limits']['query_bytes']));error=None
                        try:documents.assert_case(assertions,fixture,observed['exit_code'],observed['stdout'])
                        except (AssertionError,ValueError,KeyError) as failure:error=str(failure);errors.append('DOCUMENT_STRUCTURE_ORACLE_FAILED:'+fixture['name'])
                        probes.append(dict(case='document_structure:'+fixture['name'],passed=error is None,oracle_error=error,fixture=fixture,**observed))
                        if fixture['error'] is None and error is None:
                            value=json.loads(observed['stdout'])['value'];model_input=temporary/'document-value.json';model_input.write_text(json.dumps(value,ensure_ascii=False))
                            argv=prefix+[str(model_binary),'value',str(model_input),'--profile',str(ROOT/'profiles/candidates/builder-linux.json'),'--candidate-profile']
                            model=observed_process(argv,b'',environment,temporary,listener,output_limit=int(profile['limits']['query_bytes']));model_error=None
                            try:
                                assertions.assertEqual(model['exit_code'],0,model['stdout']+model['stderr']);data=json.loads(model['stdout'])
                                canonical=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode();domain=b'result';preimage=b'localflow\0'+struct.pack('>HH',1,len(domain))+domain+struct.pack('>Q',len(canonical))+canonical
                                assertions.assertEqual(data['record_id'],'result:sha256:'+hashlib.sha256(preimage).hexdigest());assertions.assertEqual(data['canonical_utf8_hex'],canonical.hex())
                            except (AssertionError,ValueError,KeyError) as failure:model_error=str(failure);errors.append('DOCUMENT_MODEL_CONFORMANCE_FAILED:'+fixture['name'])
                            probes.append(dict(case='document_native_value:'+fixture['name'],passed=model_error is None,oracle_error=model_error,normalized_value=value,**model))
                    document_retained=ROOT/'qualification/raw/builds'/sha(document_binary)/'yaml-document-probe';document_retained.parent.mkdir(parents=True,exist_ok=True)
                    if not document_retained.exists():shutil.copy2(document_binary,document_retained)
                    if sha(document_retained)!=sha(document_binary):raise SystemExit('Document binary differs')
                    document_artifact=dict(path=str(document_retained.relative_to(ROOT)),sha256=sha(document_retained),size_bytes=document_retained.stat().st_size)
                    if args.schemas:
                        spec=importlib.util.spec_from_file_location('yaml_schema_oracle',ROOT/'qualification/candidates/yaml-parsers/schema_oracle.py')
                        schemas=importlib.util.module_from_spec(spec);spec.loader.exec_module(schemas)
                        schema_binary=Path(environment['CARGO_TARGET_DIR'])/'debug/yaml-schema-probe'
                        for fixture in schemas.cases():
                            payload=json.dumps(fixture['request'],ensure_ascii=False).encode()
                            observed=observed_process(prefix+schemas.command(schema_binary,fixture),payload,environment,temporary,listener,output_limit=int(profile['limits']['query_bytes']));error=None
                            try:schemas.assert_case(assertions,fixture,observed['exit_code'],observed['stdout'])
                            except (AssertionError,ValueError,KeyError) as failure:error=str(failure);errors.append('PORTABLE_SCHEMA_ORACLE_FAILED:'+fixture['name'])
                            probes.append(dict(case='portable_schema:'+fixture['name'],passed=error is None,oracle_error=error,fixture=fixture,input_sha256=hashlib.sha256(payload).hexdigest(),**observed))
                        schema_retained=ROOT/'qualification/raw/builds'/sha(schema_binary)/'yaml-schema-probe';schema_retained.parent.mkdir(parents=True,exist_ok=True)
                        if not schema_retained.exists():shutil.copy2(schema_binary,schema_retained)
                        if sha(schema_retained)!=sha(schema_binary):raise SystemExit('Schema binary differs')
                        schema_artifact=dict(path=str(schema_retained.relative_to(ROOT)),sha256=sha(schema_retained),size_bytes=schema_retained.stat().st_size)
                        if args.io_monitor:
                            import yaml_io_monitor
                            io_binary=Path(environment['CARGO_TARGET_DIR'])/'debug/yaml-io-probe'
                            io_observations=yaml_io_monitor.run(io_binary,temporary);errors.extend(io_observations['errors'])
                            io_retained=ROOT/'qualification/raw/builds'/sha(io_binary)/'yaml-io-probe';io_retained.parent.mkdir(parents=True,exist_ok=True)
                            if not io_retained.exists():shutil.copy2(io_binary,io_retained)
                            if sha(io_retained)!=sha(io_binary):raise SystemExit('I/O binary differs')
                            io_artifact=dict(path=str(io_retained.relative_to(ROOT)),sha256=sha(io_retained),size_bytes=io_retained.stat().st_size)
                            if args.aggregate:
                                sys.path.insert(0,str(ROOT/'qualification/candidates/yaml-parsers'))
                                try:
                                    spec=importlib.util.spec_from_file_location('yaml_batch_oracle',ROOT/'qualification/candidates/yaml-parsers/batch_oracle.py');batch=importlib.util.module_from_spec(spec);spec.loader.exec_module(batch)
                                    batch_binary=Path(environment['CARGO_TARGET_DIR'])/'debug/yaml-batch-probe'
                                    calibration_count=0
                                    def calibration(fixture):
                                        nonlocal calibration_count
                                        calibration_count+=1
                                        observed=observed_process(prefix+batch.command(batch_binary,fixture),fixture['payload'],environment,temporary,listener,output_limit=int(profile['limits']['query_bytes']))
                                        success=observed['exit_code']==0
                                        if not success:errors.append('BATCH_CALIBRATION_FAILED')
                                        probes.append(dict(case='batch_calibration:'+str(calibration_count),passed=success,**observed))
                                        return subprocess.CompletedProcess(observed['argv'],observed['exit_code'],observed['stdout'].encode(),observed['stderr'].encode())
                                    fixtures=batch.cases()+batch.calibrated_cases(batch_binary,calibration)
                                    for fixture in fixtures:
                                        observed=observed_process(prefix+batch.command(batch_binary,fixture),fixture['payload'],environment,temporary,listener,output_limit=int(profile['limits']['query_bytes']),hold_after_payload=fixture.get('hold',False),held_watchdog=fixture.get('watchdog',False));error=None
                                        try:
                                            if fixture.get('watchdog'):
                                                assertions.assertTrue(observed['wall_killed']);assertions.assertEqual(observed['exit_code'],-signal.SIGKILL);assertions.assertEqual(observed['stdout'],'')
                                            else:
                                                batch.assert_case(assertions,fixture,observed['exit_code'],observed['stdout']);assertions.assertFalse(observed['wall_killed'])
                                        except (AssertionError,ValueError,KeyError) as failure:error=str(failure);errors.append('BATCH_ADMISSION_ORACLE_FAILED:'+fixture['name'])
                                        wire=fixture['payload'];metadata=dict(fixture);metadata.pop('payload')
                                        probes.append(dict(case='aggregate_admission:'+fixture['name'],passed=error is None,oracle_error=error,fixture=metadata,input_hex=wire.hex(),input_sha256=hashlib.sha256(wire).hexdigest(),**observed))
                                finally:sys.path.pop(0)
                                batch_retained=ROOT/'qualification/raw/builds'/sha(batch_binary)/'yaml-batch-probe';batch_retained.parent.mkdir(parents=True,exist_ok=True)
                                if not batch_retained.exists():shutil.copy2(batch_binary,batch_retained)
                                if sha(batch_retained)!=sha(batch_binary):raise SystemExit('Batch binary differs')
                                batch_artifact=dict(path=str(batch_retained.relative_to(ROOT)),sha256=sha(batch_retained),size_bytes=batch_retained.stat().st_size)
            listener.close()
            retained=ROOT/'qualification/raw/builds'/sha(binary)/'yaml-policy-probe';retained.parent.mkdir(parents=True,exist_ok=True)
            if not retained.exists():shutil.copy2(binary,retained)
            if sha(retained)!=sha(binary):raise SystemExit('Retained binary differs')
            artifact=dict(path=str(retained.relative_to(ROOT)),sha256=sha(retained),size_bytes=retained.stat().st_size)
        else:artifact=None;span_artifact=None;scalar_artifact=None;model_artifact=None;document_artifact=None;schema_artifact=None;io_artifact=None;io_observations=None;batch_artifact=None
        rustc=subprocess.check_output(['rustc','--version','--verbose'],env=environment,text=True)
    if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
    if sha(ROOT/'Cargo.lock')!=product_lock:errors.append('PRODUCT_LOCK_CHANGED')
    if hashlib.sha256(git('ls-files','--stage','-z').encode()).hexdigest()!=index_before:errors.append('MAIN_INDEX_CHANGED')
    passed=not errors;out.mkdir(parents=True);raw=[]
    def write(name,value,role):
        path=out/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(value,indent=2)+'\n');raw.append(dict(path=name,sha256=sha(path),size_bytes=path.stat().st_size,role=role))
    if io_observations is not None:
        references=[]
        for index,trace in enumerate(io_observations['traces']):
            name=f'io-traces/{index}.json';write(name,trace,'supplement');references.append(dict(path=name,case=trace['case'],passed=trace['passed']))
        io_observations=dict(io_observations,traces=references);write('io-observations.json',io_observations,'supplement')
    write('observations.json',dict(commands=rows,processes=probes,errors=errors),'observations')
    write('build-manifest.json',dict(source_revision=revision,source_sha256=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest(),source_files=source,
        dirty_tree=dirty,main_index_entries_sha256=index_before,product_lock_sha256=product_lock,candidate_manifest=manifest,candidate_lock_sha256=sha(ROOT/Path(manifest).with_name('Cargo.lock')),
        correction_provenance_sha256=sha(ROOT/'qualification/candidates/yaml-range-correction/provenance.json') if args.range_correction else None,
        typed_ancestry_sha256=sha(ROOT/'qualification/candidates/yaml-typed-scalars/ancestry.json') if args.typed_scalars else None,
        candidate_inventory_sha256=sha(ROOT/INVENTORY),policy_sha256=sha(ROOT/POLICY),binary=artifact,span_binary=span_artifact,scalar_binary=scalar_artifact,model_binary=model_artifact,document_binary=document_artifact,schema_binary=schema_artifact,io_binary=io_artifact,batch_binary=batch_artifact,rustc=rustc,python=sys.version,fresh_locked_offline_build=True),'build_manifest')
    write('fixture-manifest.json',dict(scope='SYNTAX_AND_EVENT_POLICY_ONLY',backends=['yaml-rust2 0.13.0','saphyr-parser 0.2.2+rustflow-scalar-range-1' if args.range_correction else 'saphyr/saphyr-parser 0.2.2'],
        portable_schema='EXPLICIT_2020_12_SUBSET_WITH_PREPARED_INDEPENDENT_ASSERTIONS' if args.schemas else 'NOT_RUN',
        product_incorporated=False,definition_schema='CLOSED_STEPS_STRUCTURAL_CANDIDATE_ONLY; NO_NORMALIZED_DEFINITION' if args.documents else 'NOT_RUN',scalar_normalization='STRICT_TYPED_SCALAR_CANDIDATE_WITH_NATIVE_VALUE_CONFORMANCE' if args.typed_scalars else 'NOT_RUN',source_byte_ranges='SELECTED_CORRECTED_SAPHYR_LEXICAL_CORPUS; yaml-rust2 unchanged/partial' if args.range_correction else 'SELECTED_CORPUS_COVERAGE_ONLY; yaml-rust2 start-only, block partial/empty unqualified' if args.spans else 'NOT_QUALIFIED; raw upstream indexes only',
        fixed_case_names=sorted({row['case'] for row in probes}),canary_positive_controls='Parent reached listener and wrote/read marker before removal'), 'fixture_manifest')
    write('profile-manifest.json',dict(source_profile='profiles/candidates/builder-linux.json',sha256=sha(ROOT/'profiles/candidates/builder-linux.json'),limits=base,
        child_limits=dict(address_space_bytes=64*1024*1024,cpu_seconds=1,core_bytes=0),normal_wall_seconds=3,withheld_wall_seconds=.25,
        network_denial='ACTUAL_USER_NET_NAMESPACE_CONTROL',attempted_http_dns_syscall_monitoring='OWN_CHILD_PTRACE_WITH_POSITIVE_CONTROLS' if args.io_monitor else 'NOT_RUN',status='CANDIDATE_UNQUALIFIED'),'profile_manifest')
    write('receipt.json',dict(task_id='LF-T010',scope='CUMULATIVE_TYPED_DOCUMENT_ADMISSION_COMPONENT' if args.aggregate else 'SYSCALL_OBSERVED_YAML_SCHEMA_AND_ENFORCEMENT_COMPONENT' if args.io_monitor else 'BOUNDED_PORTABLE_SCHEMA_ASSERTION_COMPONENT' if args.schemas else 'BOUNDED_YAML_DOCUMENT_STRUCTURE_COMPONENT' if args.documents else 'YAML_TYPED_SCALAR_AND_VALUE_CONFORMANCE' if args.typed_scalars else 'ATTESTED_YAML_SOURCE_RANGE_CORRECTION' if args.range_correction else 'ISOLATED_YAML_SCALAR_LOCATION_COMPARISON' if args.spans else 'ISOLATED_YAML_EVENT_POLICY_COMPARISON',checks_passed=passed,slice_complete=False,evidence_level='E2',
        source_revision=revision,source_sha256=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest(),executed_at=datetime.now(timezone.utc).isoformat(),raw_evidence=list(raw),reviewer='OpenCode implementing agent; self-review only',
        product_incorporated=False,q08_complete=False,q09_complete=False,limitations=['No Definition compiler, full scalar/schema vocabulary or qualified byte spans',
            'Own-child Linux/x86-64 entry monitoring is diagnostic/intervening, not a portable sandbox' if args.io_monitor else 'No attempted HTTP/DNS syscall monitoring; net namespace/canary observations only','Scanner scratch allocations use document/process bounds; per-node preallocation proof incomplete',
            'Observed RSS includes preexec/namespace/native child lifetime; not performance/support/release qualification']),'supplement')
    print(json.dumps(dict(receipt=str(out.relative_to(ROOT)/'receipt.json'),checks_passed=passed,process_observations=len(probes),product_incorporated=False)))
    return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
