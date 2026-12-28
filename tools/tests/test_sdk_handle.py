"""Real native sealed SDK descriptor to an isolated Python process."""
import array
import fcntl
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


class SdkHandle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from prepare_python_location import fixed_test_interpreter
        cls.interpreter = fixed_test_interpreter()['executable']
        cls.observations = []
        if os.environ.get('RUSTFLOW_SDK_SENDER'):
            cls.sender = Path(os.environ['RUSTFLOW_SDK_SENDER']).resolve(strict=True)
        else:
            result = subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','sdk_bundle','-p','flow-cli','--bin', 'rflow'],
                cwd=ROOT, env=dict(os.environ),capture_output=True,text=True)
            if result.returncode: raise AssertionError(result.stderr)
            cls.sender = ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/examples/sdk_bundle'
        cls.receiver = (ROOT/'python/rflow/_worker/sdk_handle.py').read_text()

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_SDK_BUNDLE_EVIDENCE')
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'): raise AssertionError('Evidence path')
            with path.open('x') as stream:
                json.dump(dict(scope='NATIVE_SEALED_SDK_HANDLE_CANDIDATE',observations=cls.observations),stream,indent=2)
                stream.write('\n')

    def setUp(self):
        if os.environ.get('RUSTFLOW_SDK_FIXTURE_ROOT'):
            self.root = Path(tempfile.mkdtemp(dir=os.environ['RUSTFLOW_SDK_FIXTURE_ROOT'], prefix='sdk-handle-'))
        else:
            self.temp = tempfile.TemporaryDirectory(dir=ROOT/'target',prefix='sdk-handle-')
            self.addCleanup(self.temp.cleanup)
            self.root = Path(self.temp.name)

    def test_shipped_observations_client_prepare_blueprint_import_signature_parity(self):
        probe = '''
import importlib,inspect,json
surfaces={'observations':['publish_completed_event','publish_empty_list'],
          'client':['compile_definition','run','declare_asset_alias','declare_external_asset','resolve_asset_binding'],
          'prepare':['prepare','prepare_yaml'],
          'blueprint':['prepared_permission','validate_requests','Registry']}
result={}
for module,names in surfaces.items():
    loaded=importlib.import_module('rflow.'+module)
    result[module]={name:str(inspect.signature(getattr(loaded,name))) for name in names}
print(json.dumps(result,sort_keys=True))
'''
        parent, child = socket.socketpair()
        self.addCleanup(parent.close)
        self.addCleanup(child.close)
        worker = self.child(child, "verified=receive_sdk_handle(connection,description)\nwith load_sdk_handle(verified).install('builder'):\n" +
                            '\n'.join('    ' + line for line in probe.splitlines()))
        sender = subprocess.run([str(self.sender), self.interpreter], stdin=parent, capture_output=True,
                                cwd=self.root, env={'PATH':'/nonexistent','HOME':str(self.root)})
        # The sender was the parent; the worker now sees end of file, not a timer.
        parent.close()
        output, error = worker.communicate()
        self.assertEqual(sender.returncode, 0, sender.stderr)
        self.assertEqual(worker.returncode, 0, error)
        installed = subprocess.run([self.interpreter, '-I', '-S', '-c',
            'import sys;sys.path.insert(0,sys.argv[1]);' + probe, str(ROOT/'python')],
            capture_output=True)
        self.assertEqual(installed.returncode, 0, installed.stderr)
        self.assertEqual(json.loads(output), json.loads(installed.stdout))
        (self.root/'module-signatures.json').write_bytes(output)

    def test_prepared_multimodule_blueprint_runs_through_shipped_prepare_and_client(self):
        flow = Path(os.environ.get('RUSTFLOW_SDK_FLOW', str(ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/rflow'))).resolve(strict=True)
        profile = ROOT/'profiles/candidates/prepared-python-linux-dx008.json'
        workspace = self.root/'workspace'
        initialized = subprocess.run([str(flow), 'init', '--workspace', str(workspace),
            '--profile', str(profile), '--candidate-profile', '--intent', 'command:r128:'+'a'*32, '--json'],
            capture_output=True)
        (self.root/'init.json').write_bytes(initialized.stdout)
        self.assertEqual(initialized.returncode, 0, initialized.stderr)
        tasks = self.root/'tasks.py'
        tasks.write_text('from rflow import task\nfrom helpers import bump\n'
                         'from rflow.observations import publish_empty_list\n'
                         '@task\ndef inc(x):\n    assert callable(publish_empty_list)\n    return bump(x)\n')
        helper = self.root/'helpers.py'
        helper.write_text('def bump(x):\n    return x+1\n')
        entry = self.root/'entry.py'
        entry.write_text('from rflow import DAG\nfrom rflow.blueprint import Registry\n'
                         'def build_definition(context):\n'
                         '    with DAG("prepared_sdk") as workflow:\n'
                         '        Registry.captured().instantiate("local.one@v1", instance_id="one", '
                         'config={"seed":41}, inputs={}, construction_inputs={})\n'
                         '    return workflow.definition(context)\n')
        implementation = dict(module='tasks', callable='inc', source_digest='sha256:'+hashlib.sha256(tasks.read_bytes()).hexdigest())
        manifest = dict(namespace='local', name='one', version='v1', interface_version=1,
            documentation='Retained multi-module SDK integration',
            config_schema=dict(type='object', properties=dict(seed=dict(type='integer')), required=['seed'], additionalProperties=False),
            inputs=[], outputs=['result'], input_contracts=[], construction_inputs=[], validators=[],
            output_contracts=[dict(name='result', optional=False, codec='json', codec_version='1', schema_id=None, managed=True)],
            builder=dict(kind='declarative', tasks=[dict(id='inc', implementation=implementation, bindings=dict(x=dict(config='seed')))],
                         outputs=dict(result=dict(output=['inc','result']))))
        registry = self.root/'registry.json'
        registry.write_text(json.dumps([manifest]))
        prepared = self.root/'prepared.py'
        request = dict(source=str(prepared), workspace=str(workspace), profile=str(profile),
            interpreter=self.interpreter, native_executable=str(flow), command_id='command:r128:'+'b'*32,
            trust_project=True, prepared_project=True, candidate_profile=True)
        body = '''
verified=receive_sdk_handle(connection,description)
with load_sdk_handle(verified).install('builder'):
    from rflow.prepare import prepare
    from rflow.client import run
    from rflow.blueprint import Registry
    from pathlib import Path
    registry=Registry(json.loads(Path(REGISTRY).read_text()))
    assert registry.inspect('local.one@v1')['builder']=='NOT_RUN'
    prepare(ENTRY, [('tasks',TASKS),('helpers',HELPERS)], [], PREPARED, blueprint_registry=REGISTRY)
    for name in (ENTRY,TASKS,HELPERS,REGISTRY):
        Path(name).rename(name+'.offline')
    result=run(REQUEST)
    Path(RESULT).write_text(json.dumps(result))
    assert result['outcomes']['execution']=='SUCCEEDED',result
    tasks=result['data']['workflow']['tasks']
    assert len(tasks)==1,tasks
    task=next(iter(tasks.values()))
    assert task['outputs']['result']['result']['payload']['value']=={'tag':'int','decimal':'42'},task
    Path(PREPARED).rename(PREPARED+'.offline')
    assert run(REQUEST)==result
    print(json.dumps({'prepared_multimodule':True,'shipped_client_prepare_blueprint':True,'offline_replay':True}))
'''
        for token, value in dict(REGISTRY=str(registry), ENTRY=str(entry), TASKS=str(tasks), HELPERS=str(helper),
                                 PREPARED=str(prepared), REQUEST=request, RESULT=str(self.root/'run.json')).items():
            body = body.replace(token, repr(value))
        parent, child = socket.socketpair()
        self.addCleanup(parent.close)
        self.addCleanup(child.close)
        worker = self.child(child, body)
        sender = subprocess.run([str(self.sender), self.interpreter], stdin=parent, capture_output=True,
                                cwd=self.root, env={'PATH':'/nonexistent','HOME':str(self.root)})
        # The sender was the parent; the worker now sees end of file, not a timer.
        parent.close()
        output, error = worker.communicate()
        (self.root/'prepared-native.log').write_bytes(output+error)
        self.assertEqual(sender.returncode, 0, sender.stderr)
        self.assertEqual(worker.returncode, 0, error)
        self.assertTrue(json.loads(output)['offline_replay'])

    def child(self, connection, body):
        code = self.receiver + '''
import json,os,socket,struct
connection=socket.socket(fileno=0)
def exact(count):
    result=b''
    while len(result)<count:
        part=connection.recv(count-len(result))
        if not part:raise ValueError('EOF')
        result+=part
    return result
description=json.loads(exact(struct.unpack('>I',exact(4))[0]))
''' + body
        process = subprocess.Popen([self.interpreter,'-I','-S','-c',code],stdin=connection,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
            cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)})
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        return process

    def test_native_package_loads_all_shipped_modules_without_project_lookup_or_python_path(self):
        parent, child = socket.socketpair()
        self.addCleanup(parent.close);self.addCleanup(child.close)
        worker = self.child(child, '''
import time,resource
started=time.monotonic_ns()
rss_before=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
verified=receive_sdk_handle(connection,description)
import sys
assert description['python_paths']==sys.path,(description['python_paths'],sys.path)
with load_sdk_handle(verified).install('builder') as sdk:
    import rflow
    import inspect
    assert rflow.DAG is sdk.DAG
    assert callable(rflow.compile_definition) and callable(rflow.run)
    assert rflow.__path__==[] and rflow.__file__.startswith('bundle:')
    signatures={name:str(inspect.signature(getattr(rflow,name))) for name in ('task','dag','Output','secret_ref','asset','multi_asset','AssetKey','AssetRef','definition_from_manifest','external_asset','virtual_asset','view_asset','registered_asset')}
    assert not any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in inspect.signature(rflow.task).parameters.values())
    print(json.dumps({'bundle_id':description['bundle_id'],'size_bytes':description['size_bytes'],'sdk_loaded':True,
        'public_signatures':signatures,
        'receive_verify_compile_install_elapsed_ns':time.monotonic_ns()-started,
        'own_high_water_rss_kib_before':rss_before,'own_high_water_rss_kib_after':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}))
assert not any(name=='rflow' or name.startswith('rflow.') for name in __import__('sys').modules)
''')
        sender = subprocess.run([str(self.sender),self.interpreter],stdin=parent,capture_output=True,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)})
        # The sender was the parent; the worker now sees end of file, not a timer.
        parent.close()
        self.assertEqual(sender.returncode,0,sender.stderr)
        output,error = worker.communicate()
        self.assertEqual(worker.returncode,0,error.decode())
        observed=json.loads(output);self.assertTrue(observed['sdk_loaded']);self.assertGreater(observed['size_bytes'],16384)
        installed = subprocess.run([self.interpreter, '-I', '-S', '-c',
            "import sys,json,inspect;sys.path.insert(0,sys.argv[1]);import rflow;print(json.dumps({name:str(inspect.signature(getattr(rflow,name))) for name in ('task','dag','Output','secret_ref','asset','multi_asset','AssetKey','AssetRef','definition_from_manifest','external_asset','virtual_asset','view_asset','registered_asset')}))", str(ROOT/'python')],
            capture_output=True, text=True)
        self.assertEqual(installed.returncode, 0, installed.stderr)
        self.assertEqual(observed['public_signatures'], json.loads(installed.stdout))
        self.observations.append(dict(case=self.id(),sender_exit_code=sender.returncode,worker_exit_code=worker.returncode,
            observed=observed,isolated_no_site=True,python_path_absent=True,sdk_modules_removed_after_context=True))

    def test_worker_integer_digit_limit_counts_digits_without_charging_the_sign(self):
        from worker_source import worker_source
        namespace = worker_source('framing.py', 'bootstrap.py', 'values.py')
        script = 'namespace={"__name__":"value_boundary_control"}\nexec('+repr(namespace)+',namespace)\n'+'''
import json
for sign in ('','-'):
    decimal=sign+'9'*4096
    assert str(namespace['decode_value']({'tag':'int','decimal':decimal}))==decimal
    try:
        namespace['decode_value']({'tag':'int','decimal':sign+'9'*4097})
    except ValueError:
        pass
    else:
        raise AssertionError('over-limit integer accepted')
print(json.dumps({'digits':4096,'both_signs':True,'one_over_refused':True}))
'''
        result = subprocess.run([self.interpreter,'-I','-S','-c',script],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout),dict(digits=4096,both_signs=True,one_over_refused=True))
        self.observations.append(dict(case=self.id(),exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))

    def test_worker_partition_context_requires_the_matching_native_permission_value(self):
        from worker_source import worker_source
        bootstrap = worker_source('framing.py', 'bootstrap.py')
        values = (ROOT/'python/rflow/_worker/values.py').read_text()
        executor = (ROOT/'python/rflow/_worker/task.py').read_text()
        for mode in ('matching','omitted','substituted','typed_matching','typed_binding_substituted','typed_calendar_substituted'):
            parent,child = socket.socketpair()
            self.addCleanup(parent.close); self.addCleanup(child.close)
            marker = self.root/('partition-body-'+mode)
            source = 'from pathlib import Path\nfrom rflow import task\n@task\ndef consume():\n    Path('+repr(str(marker))+').write_text("body")\n    return 7\n'
            body = 'verified=receive_sdk_handle(connection,description)\nnamespace={"__name__":"partition_worker_control","load_sdk_handle":load_sdk_handle}\n'
            for code in (bootstrap,values,executor): body += 'exec('+repr(code)+',namespace)\n'
            body += '''
import ast,hashlib,struct,copy
source=SOURCE
canonical=namespace['canonical']
def record(domain,payload):
    raw=canonical(payload); name=domain.encode()
    prefix=b'localflow\\0'+struct.pack('>HH',1,len(name))+name+struct.pack('>Q',len(raw))+raw
    return dict(schema_version=1,record_type=domain,record_id=domain+':sha256:'+hashlib.sha256(prefix).hexdigest(),payload=payload)
digest='sha256:'+hashlib.sha256(source.encode()).hexdigest()
source_record=record('source_snapshot',dict(language='python',encoding='UTF-8',original_digest=digest,byte_count=str(len(source.encode())),capture_policy_id='policy:sha256:'+'1'*64,source_blob=digest))
kind,ast_digest=namespace['code_digest'](ast.parse(source),source)
descriptor=dict(kind=kind,interpreter_identity='fixture',ast_digest=ast_digest)
implementation=record('fingerprint',descriptor)['record_id']
binding=dict(channel_id='channel:r128:'+'1'*32,incarnation='incarnation:r128:'+'2'*32,owner_generation='1',run_id='run:r128:'+'3'*32,attempt_id='attempt:r128:'+'4'*32,segment_id='segment:r128:'+'5'*32,task_path='consume')
empty=dict(tag='map',entries={})
partition=dict(tag='map',entries={'space_revision_id':dict(tag='text',value='partition_space:sha256:'+'6'*64),'values':dict(tag='map',entries={'tenant':dict(tag='text',value='a')})})
if MODE.startswith('typed_'):
    pin={'axis_binding_id':'partition_time_axis:sha256:'+'b'*64,'space_revision_id':'partition_space:sha256:'+'6'*64,
         'axis':'hour','calendar_contract_id':'contract:sha256:'+'c'*64,'source_digest':'sha256:'+'d'*64,'start_utc':'0','end_utc':'10000'}
    partition['entries']['time_axis']=dict(tag='map',entries={name:dict(tag='text',value=value) for name,value in pin.items()})
permission=dict(committed_permit_id=dict(tag='text',value='command:r128:'+'7'*32),plan_id=dict(tag='text',value='plan:sha256:'+'8'*64),definition_id=dict(tag='text',value='definition:sha256:'+'9'*64),environment_id=dict(tag='text',value='environment:sha256:'+'a'*64),input_bindings=empty)
if MODE!='omitted': permission['partition_key']=partition
runtime={name:dict(presence='PRESENT',value=dict(tag='text',value=binding[name])) for name in ('run_id','attempt_id','segment_id','task_path')}
runtime.update(configuration=dict(presence='PRESENT',value=empty),invocation_kind=dict(presence='PRESENT',value=dict(tag='text',value='MANUAL')),mapped_key=dict(presence='ABSENT'),logical_interval=dict(presence='ABSENT'),partition_key=dict(presence='PRESENT',value=partition))
if MODE=='substituted': runtime['partition_key']=dict(presence='PRESENT',value=empty)
if MODE in ('typed_binding_substituted','typed_calendar_substituted'):
    runtime['partition_key']=copy.deepcopy(runtime['partition_key'])
    name='axis_binding_id' if MODE=='typed_binding_substituted' else 'calendar_contract_id'
    original=runtime['partition_key']['value']['entries']['time_axis']['entries'][name]['value']
    runtime['partition_key']['value']['entries']['time_axis']['entries'][name]['value']=original[:-64]+'e'*64
task=dict(source_record=source_record,source_utf8=source,implementation_identity=implementation,implementation_descriptor=descriptor,callable=dict(module='rustflow_captured',qualname='consume.__wrapped__'),input_bindings=empty,configuration=empty,permission=dict(tag='map',entries=permission),authoring=verified,declared_outputs=[],runtime_context=runtime)
class Broker:
    def __init__(self): self.proposals=[]; self.socket=self
    def close(self): pass
    def send(self,value): self.proposals.append(value)
broker=Broker()
try:
    status=namespace['execute_task'](broker,binding,task,permission)
except ValueError:
    assert MODE not in ('matching','typed_matching') and not broker.proposals
    print(json.dumps(dict(mode=MODE,rejected_before_proposal=True)))
else:
    assert MODE in ('matching','typed_matching') and status==0 and len(broker.proposals)==1
    print(json.dumps(dict(mode=MODE,positive=True)))
'''.replace('SOURCE',repr(source)).replace('MODE',repr(mode))
            worker = self.child(child,body)
            sender = subprocess.run([str(self.sender),self.interpreter],stdin=parent,capture_output=True,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)})
            # The sender was the parent; the worker now sees end of file, not a timer.
            parent.close()
            self.assertEqual(sender.returncode,0,sender.stderr)
            output,error = worker.communicate()
            self.assertEqual(worker.returncode,0,error.decode())
            self.assertEqual(marker.exists(),mode in ('matching','typed_matching'))
            self.observations.append(dict(case=self.id(),mode=mode,stdout=output.decode(),stderr=error.decode(),exit_code=worker.returncode))

    def test_provider_worker_rejects_changed_delivered_bytes_before_execution_or_proposal(self):
        # Exercise the real worker and native sealed SDK at its byte-admission
        # seam. Native store permission/attestation is tested by the public
        # workflows; this isolated broker cannot itself accept a completion.
        from worker_source import worker_source
        bootstrap = worker_source('framing.py', 'bootstrap.py')
        values = (ROOT / 'python/rflow/_worker/values.py').read_text()
        provider = (ROOT / 'python/rflow/_worker/provider_task.py').read_text()
        marker = self.root / 'substituted-artifact-executed'
        original = 'def observe(request, credential):\n    return {"metrics": {"rows": "1"}}\n'
        expected_digest = 'sha256:' + hashlib.sha256(original.encode()).hexdigest()
        for altered in (False, True):
            parent, child = socket.socketpair()
            self.addCleanup(parent.close); self.addCleanup(child.close)
            delivered = ('from pathlib import Path\nPath(' + repr(str(marker)) + ').write_text("executed")\n' + original) if altered else original
            body = '''
verified=receive_sdk_handle(connection,description)
namespace={"__name__":"provider_artifact_control", "load_sdk_handle":load_sdk_handle}
'''
            for code in (bootstrap, values, provider):
                body += 'exec(' + repr(code) + ',namespace)\n'
            body += '''
binding={"channel_id":"channel:r128:"+"1"*32}
permission={"committed_permit_id":"command:r128:"+"2"*32,"input_bindings":{"tag":"map","entries":{}}}
class Broker:
    def __init__(self): self.proposals=[]; self.socket=self
    def close(self): pass
    def receive(self): return dict(kind="DRIVER_CODE",binding=binding,permit_id=permission["committed_permit_id"],
        driver_build_digest="sha256:"+"3"*64,source_digest=EXPECTED,source_utf8=DELIVERED)
    def send(self,value): self.proposals.append(value)
broker=Broker()
task=dict(source_record={},source_utf8="",implementation_identity="fingerprint:sha256:"+"4"*64,
    implementation_descriptor={},callable={},input_bindings=permission["input_bindings"],configuration={},permission=permission,
    authoring=verified,declared_outputs=[],runtime_context={},driver_artifact_digest=EXPECTED,
    driver_authorization={"credential_use":{"driver_build_digest":"sha256:"+"3"*64,"driver_id":"fixture","operation":"observe"},
                          "descriptor":{"implementation":{"entrypoint":"observe"}}})
try:
    status=namespace["execute_task"](broker,binding,task,permission)
    assert not ALTERED and status==0 and len(broker.proposals)==1
    print(json.dumps({"positive":True,"status":status}))
except ValueError as error:
    assert ALTERED and not broker.proposals
    print(json.dumps({"rejected_before_proposal":True,"diagnostic":str(error)}))
'''.replace('EXPECTED', repr(expected_digest)).replace('DELIVERED', repr(delivered)).replace('ALTERED', repr(altered))
            worker = self.child(child, body)
            sender = subprocess.run([str(self.sender), self.interpreter], stdin=parent, capture_output=True,
                                    cwd=self.root, env={'PATH':'/nonexistent','HOME':str(self.root)})
            # The sender was the parent; the worker now sees end of file, not a timer.
            parent.close()
            self.assertEqual(sender.returncode, 0, sender.stderr)
            output, error = worker.communicate()
            self.assertEqual(worker.returncode, 0, error.decode())
            observed = json.loads(output)
            self.assertTrue(observed['rejected_before_proposal'] if altered else observed['positive'])
            self.assertFalse(marker.exists())
            self.observations.append(dict(case=self.id(), altered=altered, observed=observed,
                                          worker_exit_code=worker.returncode, sender_exit_code=sender.returncode))

    def test_wrong_mutable_or_extra_handles_refuse_with_observed_descriptor_cleanup(self):
        for mode in ('mutable','size','multiple','truncated','wrong_marker','digest'):
            with self.subTest(mode=mode):
                parent, child = socket.socketpair()
                self.addCleanup(parent.close);self.addCleanup(child.close)
                process = self.child(child, '''
before=set(os.listdir('/proc/self/fd'))
try:
    receive_sdk_handle(connection,description)
    raise AssertionError('bad handle admitted')
except (ValueError,OSError):
    after=set(os.listdir('/proc/self/fd'))
    assert before==after,(before,after)
    print(json.dumps({'rejected':True,'descriptor_set_unchanged':True}))
''')
                raw=b'payload for refusal'
                description=dict(format=1,bundle_id='fingerprint:sha256:'+'0'*64,sha256='sha256:'+hashlib.sha256(raw).hexdigest(),
                    size_bytes=len(raw),loader_offset=12,loader_bytes=1,loader_digest='sha256:'+'0'*64,budget={},python_paths=[])
                fd=os.memfd_create('sdk-refusal',os.MFD_CLOEXEC|os.MFD_ALLOW_SEALING)
                try:
                    os.write(fd,raw)
                    # Linux UAPI header binding; prepared Python omits the names.
                    if mode!='mutable':fcntl.fcntl(fd,1033,0x0f)
                    if mode=='size':description['size_bytes']+=1
                    if mode=='digest':description['sha256']='sha256:'+'0'*64
                    encoded=json.dumps(description).encode();parent.sendall(struct.pack('>I',len(encoded))+encoded)
                    fds=[fd]*12 if mode=='truncated' else [fd,fd] if mode=='multiple' else [fd]
                    parent.sendmsg([b'X' if mode=='wrong_marker' else b'S'],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,array.array('i',fds))])
                    output,error=process.communicate()
                    self.assertEqual(process.returncode,0,error.decode())
                    self.assertTrue(json.loads(output)['descriptor_set_unchanged'])
                    self.observations.append(dict(case=self.id(),mode=mode,worker_exit_code=process.returncode,
                        observed=json.loads(output)))
                finally:
                    os.close(fd)
                    parent.close();child.close()

    def test_parent_loss_before_descriptor_refuses_without_loading_code(self):
        # The receiver has no timer; the parent's deadlines bound it and parent
        # loss reaches it as end of file instead of a descriptor.
        parent,child=socket.socketpair()
        self.addCleanup(child.close)
        process=self.child(child, '''
try:
    receive_sdk_handle(connection,description)
    raise AssertionError('missing descriptor admitted')
except ValueError as error:
    assert str(error)=='SDK_HANDLE_REFUSED',error
    print(json.dumps({'descriptor_refused_on_parent_loss':True}))
''')
        child.close()
        description=dict(format=1,bundle_id='fingerprint:sha256:'+'0'*64,sha256='sha256:'+'0'*64,
            size_bytes=32,loader_offset=12,loader_bytes=1,loader_digest='sha256:'+'0'*64,budget={},python_paths=[])
        encoded=json.dumps(description).encode();parent.sendall(struct.pack('>I',len(encoded))+encoded)
        parent.close()
        output,error=process.communicate()
        self.assertEqual(process.returncode,0,error.decode());self.assertTrue(json.loads(output)['descriptor_refused_on_parent_loss'])
        self.observations.append(dict(case=self.id(),worker_exit_code=process.returncode,observed=json.loads(output)))

if __name__ == '__main__':unittest.main()
