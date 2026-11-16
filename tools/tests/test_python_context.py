"""Actual decorated workers receive restricted native-bound typed context."""
import json
import array
import copy
import fcntl
import hashlib
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import unittest
import test_trusted_builder as fixtures
import test_python_workflow as workflows
import test_sdk_bundle as sdk_fixtures
from store_fixtures import database

ROOT=Path(__file__).resolve().parents[2]


class PythonContext(unittest.TestCase):
    setUpClass=classmethod(workflows.PythonWorkflow.setUpClass.__func__)
    setUp=fixtures.TrustedBuilder.setUp
    builder_source=fixtures.TrustedBuilder.builder_source
    authoring_source=fixtures.TrustedBuilder.authoring_source
    argv=fixtures.TrustedBuilder.argv
    call=fixtures.TrustedBuilder.call
    task_command=fixtures.TrustedBuilder.task_command
    task_context=fixtures.TrustedBuilder.task_context
    runtime_task_pause=fixtures.TrustedBuilder.runtime_task_pause
    run_workflow=workflows.PythonWorkflow.run_workflow

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_CONTEXT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'TYPED_TASK_CONTEXT_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def construct(self,body=None,signature='value, *, context: TaskContext',call='execute(7)',extra=''):
        body=body or '''assert type(context) is TaskContext
    Path(TASK_MARKER).write_text(json.dumps(dict(run_id=context.run_id,attempt_id=context.attempt_id,segment_id=context.segment_id,task_path=context.task_path,incarnation=context.incarnation,configuration=dict(context.configuration))))
    return value+1'''
        self.authoring_source('''import json
from pathlib import Path
from flow_sdk import DAG,task,TaskContext
@task
def execute('''+signature+'''):
    '''+body+'''
with DAG('context') as workflow:
    '''+call+'\n'+extra)
        return self.call()

    def prepared(self,**options):
        result=self.construct(**options);self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];self.source.unlink()
        return self.task_command(receipt,'execute')

    def test_typed_context_is_injected_after_permission_with_native_attempt_identity(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'before-task-execute')
        self.assertFalse(self.task_marker.exists())
        output,error=process.communicate(input='release\n',timeout=10);self.assertEqual(process.returncode,0,error)
        receipt=json.loads(output);self.assertEqual(receipt['execution_observed'],'SUCCEEDED')
        observed=json.loads(self.task_marker.read_text())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            admission=json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
        for field in ('run_id','attempt_id','segment_id','task_path','incarnation'):
            self.assertEqual(observed[field],admission['binding'][field])
        self.assertEqual(observed['configuration'],{})
        self.assertEqual(receipt['receipt']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        inspected=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent')
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertEqual(json.loads(inspected.stdout),receipt['receipt'])

    def test_typed_context_configuration_is_decoded_and_deeply_read_only(self):
        body='''assert context.configuration['nested']['items']==(None,True,b'hi')
    for change in (lambda:setattr(context,'run_id','forged'),lambda:context.configuration.__setitem__('x',1),lambda:context.configuration['nested'].__setitem__('items',())):
        try:change()
        except (TypeError,AttributeError):pass
        else:raise RuntimeError('mutable context')
    assert not hasattr(context,'__dict__')
    assert not hasattr(context,'workspace') and not hasattr(context,'channel_id') and not hasattr(context,'publish')
    return value'''
        extra='''def build_definition(c):
    result=workflow.definition(c)
    result['tasks'][0]['configuration']={'tag':'map','entries':{'nested':{'tag':'map','entries':{'items':{'tag':'list','items':[{'tag':'null'},{'tag':'bool','value':True},{'tag':'bytes','base64url':'aGk'}]}}}}}
    return result
'''
        command=self.prepared(body=body,extra=extra);result=self.task_context(command,'run-task')
        self.assertEqual(result.returncode,0,result.stderr);self.assertEqual(json.loads(result.stdout)['execution_observed'],'SUCCEEDED')

    def test_typed_context_cannot_be_overridden_by_authoring_argument(self):
        result=self.construct(call='execute(7,context="forged")')
        self.assertNotEqual(result.returncode,0);self.assertFalse(self.task_marker.exists())

    def test_untyped_reserved_context_parameter_rejects_explicitly(self):
        result=self.construct(signature='value, *, context')
        self.assertNotEqual(result.returncode,0);self.assertIn('UNSUPPORTED_PYTHON_CALLABLE',result.stderr)

    def test_positional_context_parameter_is_not_misbound_as_user_input(self):
        result=self.construct(signature='context: TaskContext, value=7',call='execute()')
        self.assertNotEqual(result.returncode,0);self.assertIn('UNSUPPORTED_PYTHON_CALLABLE',result.stderr)

    def test_defaulted_context_parameter_rejects_instead_of_using_ambient_value(self):
        result=self.construct(signature='value, *, context: TaskContext=None')
        self.assertNotEqual(result.returncode,0);self.assertIn('UNSUPPORTED_PYTHON_CALLABLE',result.stderr)

    def test_typed_context_owner_loss_before_grant_never_executes_body(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'before-task-execute')
        process.kill();process.communicate(timeout=5);self.assertFalse(self.task_marker.exists())
        self.assertIn('UNFINISHED_LAUNCH',self.task_context(command,'run-task').stderr)

    def test_forward_annotation_context_is_resolved_without_evaluating_annotation_code(self):
        command=self.prepared(signature="value, *, context: 'TaskContext'")
        result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['execution_observed'],'SUCCEEDED')

    def test_unknown_context_annotation_rejects_without_evaluation(self):
        result=self.construct(signature="value, *, context: 'untrusted.expression()'")
        self.assertNotEqual(result.returncode,0);self.assertIn('UNSUPPORTED_PYTHON_CALLABLE',result.stderr)

    def test_native_context_binding_cannot_be_forged_by_custom_construction(self):
        extra='''def build_definition(c):
    result=workflow.definition(c)
    result['tasks'][0]['bindings']['context']={'kind':'literal','value':{'tag':'text','value':'forged'}}
    return result
'''
        command=self.prepared(extra=extra);result=self.task_context(command,'run-task')
        self.assertIn('UNSUPPORTED_TASK_BINDING',result.stderr);self.assertFalse(self.task_marker.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_two_task_workflow_context_shares_run_and_keeps_distinct_attempts(self):
        workflows.PythonWorkflow.construct(self,source='''import json
from pathlib import Path
from flow_sdk import DAG,task,TaskContext
@task
def produce(*,context: TaskContext):
    Path(TASK_MARKER).open('a').write(json.dumps([context.run_id,context.attempt_id,context.task_path])+'\\n')
    return 7
@task
def consume(value,*,context: TaskContext):
    Path(TASK_MARKER).open('a').write(json.dumps([context.run_id,context.attempt_id,context.task_path])+'\\n')
    return value+1
with DAG('typed') as workflow:
    consume(produce())
''')
        result=self.run_workflow();self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout);self.assertEqual(receipt['execution'],'SUCCEEDED')
        contexts=[json.loads(line) for line in self.task_marker.read_text().splitlines()]
        self.assertEqual([item[2] for item in contexts],['produce','consume'])
        self.assertEqual({item[0] for item in contexts},{receipt['run']['record_id']})
        self.assertEqual(len({item[1] for item in contexts}),2)

    def sdk_peer(self):
        parent,child=socket.socketpair();self.addCleanup(parent.close)
        source=(ROOT/'python/rustflow_worker/sdk_handle.py').read_text()+'\n'+(ROOT/'python/rustflow_worker/values.py').read_text()+'\n'+(ROOT/'python/rustflow_worker/builder.py').read_text()
        interpreter=json.loads((ROOT/'contracts/python-bootstrap-location.json').read_text())['executable']
        process=subprocess.Popen([interpreter,'-I','-S','-c',source],stdin=child,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        child.close()
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate(timeout=5)
        self.addCleanup(cleanup);parent.settimeout(3)
        def send(value):
            raw=json.dumps(value,separators=(',',':')).encode();parent.sendall(struct.pack('>I',len(raw))+raw)
        def receive():
            def exact(count):
                data=b''
                while len(data)<count:
                    part=parent.recv(count-len(data));self.assertTrue(part);data+=part
                return data
            return json.loads(exact(struct.unpack('>I',exact(4))[0]))
        binding={'channel_id':'channel:r128:'+'c'*32}
        send(dict(major=1,challenge='probe',binding=binding));self.assertEqual(receive()['kind'],'BUILDER_HELLO')
        sdk_marker=self.root/'sdk-ran'
        # Explicitly synthetic SDK package: a marker initializer establishes the
        # loading/permission order, not real graph validation or native authority.
        code='from pathlib import Path\nPath('+repr(str(sdk_marker))+').write_text("loaded")\n'+(ROOT/'python/flow_sdk/authoring.py').read_text()
        sources=[('flow_sdk/__init__.py',b'from .authoring import Task,DAG,AuthoringError\n'),
            ('flow_sdk/_bundle.py',(ROOT/'python/flow_sdk/_bundle.py').read_bytes()),
            ('flow_sdk/_locations.py',(ROOT/'python/flow_sdk/_locations.py').read_bytes()),
            ('flow_sdk/authoring.py',code.encode())]
        manifest=sdk_fixtures.manifest(sources)
        encoded=json.dumps(manifest,sort_keys=True,separators=(',',':')).encode()
        raw=b'RFSKD001'+struct.pack('>I',len(encoded))+encoded+b''.join(data for _,data in sources)
        package=dict(format=1,bundle_id=manifest['bundle_id'],sha256='sha256:'+hashlib.sha256(raw).hexdigest(),size_bytes=len(raw),
            loader_offset=12+len(encoded)+len(sources[0][1]),loader_bytes=len(sources[1][1]),loader_digest='sha256:'+hashlib.sha256(sources[1][1]).hexdigest(),
            budget=json.loads((ROOT/'contracts/sdk-bundle-budget.json').read_text())['limits'],
            python_paths=json.loads((ROOT/'contracts/python-bootstrap-location.json').read_text())['paths'])
        grant=dict(major=1,kind='SDK_BUNDLE_V1',binding=binding,source_id='source',environment_id='environment',package=package)
        fd=os.memfd_create('sdk-order-probe',os.MFD_CLOEXEC|os.MFD_ALLOW_SEALING);self.addCleanup(os.close,fd)
        os.write(fd,raw);fcntl.fcntl(fd,1033,0x0f)
        def send_handle():parent.sendmsg([b'S'],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,array.array('i',[fd]))])
        return parent,process,send,receive,grant,send_handle,sdk_marker

    def sdk_build(self,send):
        source='from pathlib import Path\nPath('+repr(str(self.task_marker))+').write_text("import")\ndef build_definition(c):return {}\n'
        send(dict(major=1,kind='BUILD',binding={'channel_id':'channel:r128:'+'c'*32},source_id='source',environment_id='environment',source_utf8=source,
            source_work='1024', source_bytes=str(len(source.encode())), capture_policy_id='policy:sha256:'+'1'*64,
            authoring_budget=dict(schema_version=1,graph_nodes='1024',graph_edges='1024'),
            candidate_slot=None,
            source_digest='sha256:'+hashlib.sha256(source.encode()).hexdigest(),context={'interpreter_identity':'prepared'}))

    def test_builder_sdk_bundle_rejects_wrong_binding_shape_size_and_digest_before_build(self):
        for field,value,needs_fd in [('major',True,False),('kind','AUTHORING_SDK',False),('binding',{},False),
                ('format',True,False),('size_bytes',2**30,False),('sha256','sha256:'+'0'*64,True)]:
            with self.subTest(field=field):
                parent,process,send,_,grant,send_handle,marker=self.sdk_peer()
                if field in ('major','kind','binding'):grant[field]=value
                else:grant['package'][field]=value
                send(grant)
                if needs_fd:send_handle()
                self.assertEqual(process.wait(timeout=2),125)
                _,error=process.communicate(timeout=2);self.assertFalse(marker.exists());self.assertFalse(self.task_marker.exists())
                self.observations.append(dict(case=self.id(),field=field,rejected_before_build=True,exit_code=process.returncode,stderr=error.decode()))
                parent.close()

    def test_builder_sdk_bundle_subject_mismatch_refuses_before_evaluating_sdk_or_source(self):
        for field in ('source_id','environment_id'):
            parent,process,send,_,grant,send_handle,marker=self.sdk_peer();grant[field]='other'
            send(grant);send_handle();self.sdk_build(send)
            self.assertEqual(process.wait(timeout=2),125);self.assertFalse(marker.exists());self.assertFalse(self.task_marker.exists())
            self.observations.append(dict(case=self.id(),field=field,exit_code=process.returncode,subject_mismatch=True))
            parent.close()

    def test_valid_bundle_withheld_build_times_out_without_evaluating_sdk(self):
        parent,process,send,_,grant,send_handle,marker=self.sdk_peer();send(grant);send_handle()
        self.assertEqual(process.wait(timeout=5),125);self.assertFalse(marker.exists());self.assertFalse(self.task_marker.exists())
        self.observations.append(dict(case=self.id(),exit_code=process.returncode,sdk_not_evaluated_without_build=True))
        parent.close()

    def test_builder_sdk_valid_bundle_then_build_evaluates_the_same_verified_package(self):
        parent,process,send,receive,grant,send_handle,marker=self.sdk_peer();send(grant);send_handle();self.sdk_build(send)
        self.assertEqual(receive()['kind'],'CODE_IDENTITY');self.assertEqual(receive()['kind'],'CANDIDATE')
        self.assertEqual(process.wait(timeout=2),0);self.assertEqual(marker.read_text(),'loaded');self.assertEqual(self.task_marker.read_text(),'import')
        self.observations.append({'case':self.id(),'valid_bundle_then_build':'SDK_AND_SOURCE_IMPORTED','exit_code':process.returncode})
        parent.close()

    def test_builder_sdk_malformed_budget_refuses_before_project_evaluation(self):
        parent,process,send,receive,grant,send_handle,marker=self.sdk_peer()
        send(grant);send_handle()
        def malformed(value):
            value['authoring_budget']['graph_nodes']=True
            send(value)
        self.sdk_build(malformed)
        self.assertEqual(receive()['kind'],'CODE_IDENTITY')
        self.assertEqual(process.wait(timeout=2),125)
        self.assertEqual(marker.read_text(),'loaded')
        self.assertFalse(self.task_marker.exists())
        self.observations.append(dict(case=self.id(),malformed_budget=True,project_evaluated=False,exit_code=process.returncode))
        parent.close()

    def test_builder_sdk_malformed_candidate_budget_refuses_before_descriptor(self):
        parent,process,send,_,grant,send_handle,marker=self.sdk_peer()
        send(grant);send_handle()
        def malformed(value):
            value['candidate_slot']=dict(format=1,bytes='0',depth='32',nodes='100000',integer_digits='20')
            send(value)
        self.sdk_build(malformed)
        self.assertEqual(process.wait(timeout=2),125)
        self.assertFalse(marker.exists());self.assertFalse(self.task_marker.exists())
        self.observations.append(dict(case=self.id(),malformed_candidate_budget=True,sdk_and_project_not_evaluated=True,exit_code=process.returncode))
        parent.close()

    def test_builder_sdk_withheld_candidate_slot_times_out_before_project(self):
        parent,process,send,_,grant,send_handle,marker=self.sdk_peer()
        send(grant);send_handle()
        def withheld(value):
            value['candidate_slot']=dict(format=1,bytes='1048576',depth='32',nodes='100000',integer_digits='20')
            send(value)
        self.sdk_build(withheld)
        self.assertEqual(process.wait(timeout=5),125)
        self.assertFalse(marker.exists());self.assertFalse(self.task_marker.exists())
        self.observations.append(dict(case=self.id(),withheld_candidate_slot=True,sdk_and_project_not_evaluated=True,exit_code=process.returncode))
        parent.close()
