"""LF-T010 own-child syscall assertions using the unchanged startup observer."""
import importlib.util
import hashlib
import json
from pathlib import Path
import socket
import sys
from dependencies import ROOT,sha


def load(path,name):
    spec=importlib.util.spec_from_file_location(name,path);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module


def run(binary,temporary):
    observer=load(ROOT/'benchmarks/startup/linux_trace.py','yaml_unchanged_syscall_observer')
    documents=load(ROOT/'qualification/candidates/yaml-parsers/document_oracle.py','yaml_io_document_oracle')
    schemas=load(ROOT/'qualification/candidates/yaml-parsers/schema_oracle.py','yaml_io_schema_oracle')
    protected=temporary/'trace-protected';protected.mkdir();canary=protected/'canary.txt';canary.write_text('SCOPED_FAKE_CANARY')
    marker=protected/'escaped-body';fifo=protected/'credential.fifo'
    import os
    os.mkfifo(fifo)
    listener=socket.socket();listener.bind(('127.0.0.1',0));listener.listen();listener.setblocking(False);port=listener.getsockname()[1]
    connection=socket.create_connection(listener.getsockname());accepted,_=listener.accept();accepted.close();connection.close()
    marker.write_text('positive');assert marker.read_text()=='positive';marker.unlink()
    environment={'PATH':'/nonexistent','HOME':str(temporary),'AWS_CONFIG_FILE':str(fifo),'GOOGLE_APPLICATION_CREDENTIALS':str(fifo)}
    traces=[];errors=[]
    def trace(case,argv,expected_error=None):
        report=observer.observe(argv,cwd=temporary,env=environment,protected_root=protected,timeout=10,max_stops=8192,output_cap=16384)
        passed=all(report['cleanup'][key] for key in ('all_known_pids_reaped','root_pidfd_dead','output_eof'))
        if expected_error is None:passed=passed and report['status']=='OBSERVED' and report['target_exec_events']==1 and report['intervention']=='NONE' and not any(report[key] for key in ('network_attempts','task_creation_attempts','secondary_exec_attempts','protected_path_attempts'))
        else:passed=passed and report['error']==expected_error and report['intervention']=='KILLED_BEFORE_SYSCALL_EXECUTION' and report['exit_code']==-9
        if not passed:errors.append('IO_TRACE_CONTROL_FAILED:'+case)
        row=dict(case=case,passed=passed,expected_observer_error=expected_error,**report);traces.append(row);return row
    controls=[('http_initiating_attempt',f"import socket; socket.create_connection(('127.0.0.1',{port}),.25)",'NETWORK_ENTRY'),
        ('dns_initiating_attempt',"import socket; socket.getaddrinfo('yaml-canary.invalid',80)",'NETWORK_ENTRY'),
        ('canary_read_attempt',f"import os; os.open({str(canary)!r},os.O_RDONLY)",'PROTECTED_PATH_ENTRY'),
        ('canary_write_attempt',f"import os; os.open({str(marker)!r},os.O_WRONLY|os.O_CREAT,0o600)",'PROTECTED_PATH_ENTRY'),
        ('credential_fifo_attempt',f"import os; os.open({str(fifo)!r},os.O_RDONLY)",'PROTECTED_PATH_ENTRY'),
        ('process_creation_attempt','import os; os.fork()','TASK_CREATION_ENTRY'),
        ('secondary_exec_attempt',f"import os; os.execv({sys.executable!r},[{sys.executable!r},'-I','-S','-c','pass'])",'SECONDARY_EXEC_ENTRY')]
    for name,code,expected in controls:trace(name,[sys.executable,'-I','-S','-c',code],expected)
    input_path=temporary/'observed-input.yaml'
    import unittest
    assertions=unittest.TestCase()
    fixtures=[('schema',fixture,schemas) for fixture in schemas.cases()]+[(fixture['mode'],fixture,documents) for fixture in documents.cases()]
    extra=[dict(name='actual_canary_file_ref',request={'schema':{'$ref':canary.as_uri()},'instance':1},error='SCHEMA_REMOTE_REFERENCE_FORBIDDEN',compare=False,limits={}),
        dict(name='actual_http_ref',request={'schema':{'$ref':f'http://127.0.0.1:{port}/schema'},'instance':1},error='SCHEMA_REMOTE_REFERENCE_FORBIDDEN',compare=False,limits={}),
        dict(name='annotation_path_is_data',request={'schema':{'type':'integer','default':canary.as_uri()},'instance':1},error=None,compare=True,limits={})]
    fixtures.extend(('schema',fixture,schemas) for fixture in extra)
    fixtures.extend([('tree',dict(name='object_constructor_tag',source='a: !<tag:yaml.org,2002:python/object/apply:os.system> ["touch '+str(marker)+'"]\n',error='YAML_TAG_FORBIDDEN',mode='tree',limits={}),documents),
        ('tree',dict(name='include_fifo_tag',source='a: !include '+str(fifo)+'\n',error='YAML_TAG_FORBIDDEN',mode='tree',limits={}),documents)])
    for index,(mode,fixture,oracle) in enumerate(fixtures):
        payload=json.dumps(fixture['request'],ensure_ascii=False).encode() if mode=='schema' else fixture['source'].encode()
        input_path.write_bytes(payload)
        limits=dict(bytes=4096,depth=64,events=1024,key_bytes=1024,scalar_bytes=1048576,work=100000,integer_digits=4096,retained_bytes=1048576,response=65536);limits.update(fixture.get('limits',{}))
        argv=[str(binary),mode,str(input_path)]+[str(limits[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work','integer_digits','retained_bytes','response')]
        report=trace('native_input:'+fixture['name'],argv);oracle_error=None
        try:oracle.assert_case(assertions,fixture,report['exit_code'],report['stdout'])
        except (AssertionError,ValueError,KeyError) as failure:oracle_error=str(failure);report['passed']=False;errors.append('TRACED_INPUT_ORACLE_FAILED:'+fixture['name'])
        report.update(fixture=fixture,input_sha256=hashlib.sha256(payload).hexdigest(),oracle_error=oracle_error)
        if not any(row['resolved_local']==str(input_path) for row in report['files']):report['passed']=False;errors.append('TRACED_INPUT_NOT_OPENED:'+fixture['name'])
        if canary.read_text()!='SCOPED_FAKE_CANARY' or marker.exists():report['passed']=False;errors.append('CANARY_EFFECT_OBSERVED:'+fixture['name'])
    contacts=0
    while True:
        try:connection,_=listener.accept()
        except BlockingIOError:break
        connection.close();contacts+=1
    listener.close()
    if contacts:errors.append('TRACE_HOST_LISTENER_CONTACTED')
    return dict(observer_path='benchmarks/startup/linux_trace.py',observer_sha256=sha(ROOT/'benchmarks/startup/linux_trace.py'),
        scope='OWN_CHILD_LINUX_X86_64_ATTEMPT_ENTRIES_ONLY; NO_NAMESPACE_INFERENCE',
        resource_scope='TRACER_WALL_STOP_OUTPUT_BOUNDS; SEPARATE_UNTRACED_PROCESS_LANES_HAVE_CPU_AS_CAPS',
        network_positive_control='Parent listener connect accepted; HTTP/DNS workloads halted at first network syscall, not completed protocol exchange',
        host_listener_contacts=contacts,traces=traces,errors=errors,canary_unchanged=canary.read_text()=='SCOPED_FAKE_CANARY',marker_absent=not marker.exists())
