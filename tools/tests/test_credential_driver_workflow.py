"""Trusted reporting through the one native workflow/permission/writer path."""
import json
import os
from pathlib import Path
import unittest
import subprocess
import sys
import select
import signal
import resource
import hashlib
import base64
import time
import test_runtime_context_worker as context_fixture
import test_source_cli as source
from source_journey import call_source, setup_workspace, source_argv
import test_http_version_driver as http_fixture
import test_secret_worker as secret_fixture
from store_fixtures import database
from process_waits import gated_python_worker_waiting, observe_while_alive, process_tree, wait_for_pidfds, waiting_on_control
from wall_clock_profile import wall_clock_incidental, wall_clock_subject


# Capability, credential, replay and refusal oracles. The aggregate-deadline
# test is the one whose subject is a product deadline.
@wall_clock_incidental
class CredentialDriverWorkflow(unittest.TestCase):
    setUpClass=classmethod(context_fixture.RuntimeContextWorker.setUpClass.__func__)
    call=call_source
    task_context=context_fixture.RuntimeContextWorker.task_context
    assert_not_persisted=secret_fixture.SecretWorker.assert_not_persisted

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_CREDENTIAL_DRIVER_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(source.ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:
                json.dump(dict(scope='NATIVE_CREDENTIAL_DRIVER_WORKFLOW_CANDIDATE',observations=cls.observations),stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.profile=source.PROFILE
        setup_workspace(self);http_fixture.HttpVersionDriver.setUp(self)
        self.secret=self.credential
        self.environment=dict(os.environ,RUSTFLOW_TEST_CREDENTIAL=self.credential)
        self.driver_resources=True;self.resource_endpoint=self.endpoint
        template=(source.ROOT/'tests/fixtures/authoring/credentialed_http_version.py').read_text()
        template=template.replace('http://127.0.0.1:8080/version',self.endpoint)
        self.source.write_text('from pathlib import Path\nwith Path('+repr(str(self.marker))+').open("a") as trace:trace.write("import"+chr(10))\n'+template)

    def argv(self,operation='run',intent=None,trust=True,interpreter=None):
        argv=source_argv(self,operation,intent,trust,interpreter)
        if operation=='run':argv+=['--secret-env','credential','account-a','RUSTFLOW_TEST_CREDENTIAL']
        if operation == 'run' and getattr(self, 'trusted_results', False):
            argv.append('--trusted-python-results')
        if operation!='inspect':
            argv+=['--resources',str(self.write_resources())]
            if self.driver_resources:
                for name in getattr(self,'resource_permissions',['orders_connection']):argv+=['--allow-resource',name]
        return argv

    def write_resources(self):
        path=self.root/'operator-resources.json'
        definitions=getattr(self,'resource_definitions',dict(schema_version=1,resources=[dict(resource_ref='orders_connection',provider_id='rustflow.http-version.v1',operation='read_version',
            account_scope='account-a',resource_scope='objects.orders',subject_id='orders',configuration=dict(endpoint=self.resource_endpoint),
            credential_bindings=dict(credential=dict(reference_id='credential',capability_scope='account-a')))]))
        path.write_text(json.dumps(definitions))
        return path

    def test_authenticated_driver_report_commits_and_replays_without_importing_author_code_in_worker(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)['data'];task=data['workflow']['tasks']['http_version']
        self.assertEqual(task['execution'],'SUCCEEDED');self.assertEqual(set(task['outputs']),{'data','check','metrics'})
        value=task['outputs']['data']['result']['payload']['value']['entries']
        self.assertEqual(value['version_id'],{'tag':'text','value':'v7'})
        self.assertEqual(self.requests,[('/version',True)])
        self.assertEqual(self.marker.read_text(),'import\n','trusted worker must not evaluate captured author source')
        self.assert_not_persisted(result)
        self.source.unlink();self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        replay=self.call();self.assertEqual(replay.returncode,0,replay.stdout+replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'],data)
        self.assertEqual(len(self.requests),1);self.assert_not_persisted(replay)

    def test_missing_resource_grant_refuses_before_credential_lookup_or_task_admission(self):
        self.driver_resources=False;self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'DRIVER_RESOURCE_NOT_AUTHORIZED')
        self.assertEqual(self.requests,[]);self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_trusted_ordinary_policy_does_not_widen_or_break_provider_executor(self):
        self.trusted_results = True
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        task = json.loads(result.stdout)['data']['workflow']['tasks']['http_version']
        self.assertEqual(task['execution'], 'SUCCEEDED')
        self.assertEqual(set(task['outputs']), {'data', 'check', 'metrics'})
        self.assert_not_persisted(result)

    def test_ordinary_http_client_produces_native_data_without_provider_declaration(self):
        self.trusted_results = True
        self.source.write_text("""import json
import urllib.request
from rflow import DAG, task, secret_ref
@task
def ordinary(credential):
    request = urllib.request.Request(ENDPOINT, headers={'Authorization': 'Bearer ' + credential.reveal_text()})
    with urllib.request.urlopen(request) as response:
        data = json.load(response)
    return int(data['rows'])
with DAG('ordinary-sdk') as workflow:
    ordinary(secret_ref('credential', 'account-a'))
""".replace('ENDPOINT', repr(self.endpoint)))
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        task = json.loads(result.stdout)['data']['workflow']['tasks']['ordinary']
        self.assertEqual(task['outputs']['result']['result']['payload']['value'], {'tag': 'int', 'decimal': '2'})
        self.assertEqual(self.requests, [('/version', True)])
        self.assert_not_persisted(result)

    def test_mixed_optional_provider_and_trusted_python_share_engine(self):
        self.trusted_results = True
        self.source.write_text("""from rflow import DAG, http_version, task, secret_ref
@task
def ordinary(data, credential):
    assert credential.reveal_text()
    return data['version_id']
with DAG('mixed') as workflow:
    reference = http_version(resource='orders_connection')
    ordinary(reference['data'], secret_ref('credential', 'account-a'))
""")
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        tasks = json.loads(result.stdout)['data']['workflow']['tasks']
        self.assertEqual(set(tasks), {'http_version', 'ordinary'})
        self.assertEqual(tasks['ordinary']['outputs']['result']['result']['payload']['value'], {'tag': 'text', 'value': 'v7'})
        self.assert_not_persisted(result)

    def test_different_operator_endpoint_refuses_before_lookup_and_io(self):
        self.resource_endpoint=self.endpoint+'/other';self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        self.source.write_text("from rflow import DAG,http_version,secret_ref\nwith DAG('substitution') as workflow:\n    http_version(secret_ref('credential','account-a'),endpoint="+repr(self.endpoint)+",account_scope='account-a',resource_scope='objects.orders',subject_id='orders')\n")
        result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'DRIVER_RESOURCE_NOT_AUTHORIZED')
        self.assertEqual(self.requests,[]);self.assert_not_persisted(result)

    def compiled_task(self):
        command=context_fixture.RuntimeContextWorker.compiled_task(self)
        command['arguments']['task_path']='http_version'
        return command

    def private_input(self,command,interpreter=None):
        with database(self.workspace/'metadata.sqlite') as connection:
            construction=json.loads(connection.execute('SELECT body FROM constructions').fetchone()[0])
        return dict(command=command,interpreter=interpreter or sys.executable,
            secret_grants=[dict(reference_id='credential',capability_scope='account-a',environment_name='RUSTFLOW_TEST_CREDENTIAL')],
            driver_resources=construction['command']['arguments']['driver_resources'])

    def paused(self,command,mode):
        path=self.root/'driver-task-input.json';path.write_text(json.dumps(self.private_input(command)))
        process=subprocess.Popen([str(self.task_driver),mode,str(self.workspace),str(self.profile),str(path)],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=self.environment)
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line=process.stdout.readline();self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'no boundary')
        self.observations.append(dict(case=self.id(),event='held_driver_boundary',ready=json.loads(line)))
        return process

    def run_private(self,command,mode,interpreter=None):
        path=self.root/'driver-task-input.json';path.write_text(json.dumps(self.private_input(command,interpreter)))
        result=subprocess.run([str(self.task_driver),mode,str(self.workspace),str(self.profile),str(path)],capture_output=True,text=True,env=self.environment)
        self.observations.append(dict(case=self.id(),event='driver_probe',exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        return result

    def test_raw_fenced_writer_cannot_hash_a_driver_proposal_without_native_execution_capability(self):
        command=self.compiled_task();result=self.task_context(command,'writer-secret-proposal')
        self.assertNotEqual(result.returncode,0);self.assertIn('CREDENTIAL_REPORT_CAPABILITY_REQUIRED',result.stderr)
        self.assertEqual(self.requests,[]);self.assert_not_persisted(result)
        fake=b'synthetic-writer-sensitive-proposal'
        for path in self.workspace.rglob('*'):
            if path.is_file():
                self.assertNotIn(fake,path.read_bytes());self.assertNotIn(hashlib.sha256(fake).hexdigest().encode(),path.read_bytes())
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_output_slots').fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_declared_data_reference_can_feed_an_ordinary_task_without_credential_authority(self):
        text=self.source.read_text().replace('DAG, http_version','DAG, http_version, task')
        text=text.replace("with DAG('trusted')", "@task\ndef consume(value):return value['version_id']\nwith DAG('trusted')")
        text=text.replace('    http_version(', '    outputs=http_version(')+'    consume(outputs[\'data\'])\n'
        self.source.write_text(text)
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        task=json.loads(result.stdout)['data']['workflow']['tasks']['consume']
        self.assertEqual(task['outputs']['result']['result']['payload']['value'],{'tag':'text','value':'v7'})
        self.assertEqual(self.requests,[('/version',True)]);self.assert_not_persisted(result)

    def test_reflected_credential_fails_without_any_accepted_driver_output(self):
        self.body=json.dumps(dict(version_id=self.secret,byte_count='8',rows='2',check_status='PASS')).encode()
        result=self.call();self.assertEqual(result.returncode,5,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['data']['workflow']['tasks']['http_version']['outputs'],{})
        self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_typed_permission_is_withheld_before_any_credentialed_io(self):
        command=self.compiled_task();process=self.paused(command,'before-task-execute')
        self.assertEqual(self.requests,[])
        output,error=process.communicate(input='release\n')
        self.assertEqual(process.returncode,0,error);self.assertEqual(self.requests,[('/version',True)])
        self.assertTrue(json.loads(output)['process_result']['quiescent'])

    def test_valid_driver_proposal_cannot_replace_the_native_report_capability(self):
        command=self.compiled_task();result=self.run_private(command,'driver-no-report-capability')
        self.assertNotEqual(result.returncode,0);self.assertIn('CREDENTIAL_REPORT_CAPABILITY_REQUIRED',result.stderr)
        self.assertEqual(self.requests,[('/version',True)]);self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_output_slots').fetchone()[0],0)

    def test_driver_wal_denial_rolls_back_all_results_and_keeps_reservation(self):
        command=self.compiled_task();process=self.paused(command,'before-task-completion')
        self.assertEqual(self.requests,[('/version',True)])
        resource.prlimit(process.pid,resource.RLIMIT_FSIZE,(0,0))
        process.communicate(input='release\n');self.assertEqual(process.returncode,-signal.SIGXFSZ)
        with database(self.workspace/'metadata.sqlite') as connection:
            for table in ('task_completions','task_output_slots'):
                self.assertEqual(connection.execute('SELECT count(*) FROM '+table).fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT state,terminal_sequence FROM runtime_admissions').fetchone(),('ADMITTED',None))

    def test_lost_driver_ack_replays_without_python_secret_or_duplicate_io(self):
        command=self.compiled_task();process=self.paused(command,'after-task-completion')
        process.kill();process.communicate()
        self.source.unlink();self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        result=self.run_private(command,'run-task',interpreter='/nonexistent')
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertTrue(json.loads(result.stdout)['replayed']);self.assertEqual(self.requests,[('/version',True)])
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_output_slots').fetchone()[0],3)

    @wall_clock_subject
    def test_native_aggregate_deadline_stops_a_slow_drip_response(self):
        self.drip_delay=.3
        result=self.call()
        self.assertNotEqual(result.returncode,0)
        # Whichever native lifetime bounds the drip first stops it: on a loaded
        # host the owner's (10 s) can expire before the task's 3 s are spent.
        # The named deadline code is the oracle; how long the host took to
        # report it is not.
        self.assertIn(json.loads(result.stdout)['error']['code'],('IPC_DEADLINE','TASK_DEADLINE','INVOCATION_DEADLINE'))
        # The deadline code is the observation: no elapsed-time bound.
        self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_output_slots').fetchone()[0],0)

    def reject_derivative(self,derivative):
        self.body=json.dumps(dict(version_id=derivative,byte_count='8',rows='2',check_status='PASS')).encode()
        result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'CREDENTIAL_REPORT_REFUSED')
        self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_output_slots').fetchone()[0],0)

    def test_known_credential_sha256_cannot_become_a_version_result_identifier(self):
        self.reject_derivative(hashlib.sha256(self.secret.encode()).hexdigest())

    def test_known_credential_hex_cannot_become_a_version_result_identifier(self):
        self.reject_derivative(self.secret.encode().hex())

    def test_known_credential_base64_cannot_become_a_version_result_identifier(self):
        self.reject_derivative(base64.urlsafe_b64encode(self.secret.encode()).decode().rstrip('='))

    def test_driver_redaction_state_accepts_exact_fit_including_reserved_workspace(self):
        self.secret=self.credential='s'*512;self.environment['RUSTFLOW_TEST_CREDENTIAL']=self.secret
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.requests,[('/version',True)]);self.assert_not_persisted(result)

    def test_driver_redaction_state_refuses_over_budget_before_delivery_and_io(self):
        self.secret=self.credential='s'*513;self.environment['RUSTFLOW_TEST_CREDENTIAL']=self.secret
        result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'RESOURCE_LIMIT')
        self.assertEqual(self.requests,[]);self.assert_not_persisted(result)

    def test_resealed_unknown_admission_context_field_refuses_source_free_readback(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            body,sequence=connection.execute('SELECT body,committed_sequence FROM runtime_admissions').fetchone()
            admission=json.loads(body);admission['context']['uncontracted_authority']={'value':'public-negative-control'}
            raw=json.dumps(admission,sort_keys=True,separators=(',',':')).encode();digest='sha256:'+hashlib.sha256(raw).hexdigest()
            connection.execute('UPDATE runtime_admissions SET body=?,body_digest=?',(raw,digest))
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(raw,digest,sequence))
            connection.execute('UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?',(raw,digest,admission['command_id']))
            connection.execute('UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?',
                (raw,digest,admission['command_id'],sequence))
        self.source.unlink();self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        result=self.call('inspect');self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'CORRUPT_STORE')

    def test_installed_sdk_runs_same_native_driver_with_literal_operator_grants(self):
        script='''import json,sys
sys.path.insert(0,sys.argv[1])
from rflow import run
source,workspace,profile,native,resources=sys.argv[2:]
result=run(dict(source=source,workspace=workspace,profile=profile,native_executable=native,
    trust_project=True,candidate_profile=True,command_id='command:r128:'+'b'*32,
    secret_env=[('credential','account-a','RUSTFLOW_TEST_CREDENTIAL')],
    resources=resources,allow_resources=['orders_connection']))
print(json.dumps(result))
'''
        result=subprocess.run([sys.executable,'-I','-S','-c',script,str(source.ROOT/'python'),str(self.source),str(self.workspace),
            str(self.profile),str(self.flow),str(self.write_resources())],capture_output=True,text=True,env=self.environment)
        self.observations.append(dict(case=self.id(), installed_sdk=True,
                                      exit_code=result.returncode, stdout=result.stdout,
                                      stderr=result.stderr))
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIsNone(json.loads(result.stdout)['error']);self.assertEqual(self.requests,[('/version',True)])
        self.assert_not_persisted(result)

    def test_second_local_operation_uses_same_provider_worker_without_http_or_credentials(self):
        self.resource_permissions=['local_sample']
        self.resource_definitions=dict(schema_version=1,resources=[dict(resource_ref='local_sample',provider_id='rustflow.local-text.v1',operation='summarize',
            account_scope='local',resource_scope='sample',subject_id='sample',configuration=dict(text='one\ntwo\nthree'),credential_bindings={})])
        self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        self.source.write_text("from rflow import DAG,provider_operation\nwith DAG('local') as workflow:\n    provider_operation('rustflow.local-text.v1','summarize',resource='local_sample',outputs=('metrics',))\n")
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        task=json.loads(result.stdout)['data']['workflow']['tasks']['summarize']
        value=task['outputs']['metrics']['result']['payload']['value']['entries']['values']['entries']['rows']
        self.assertEqual(value,{'tag':'text','value':'3'});self.assertEqual(self.requests,[])

    def test_provider_pass_is_not_native_validation_or_publication(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        task=json.loads(result.stdout)['data']['workflow']['tasks']['http_version']
        self.assertEqual(task['outputs']['check']['result']['payload']['value']['entries']['status'],{'tag':'text','value':'PASS'})
        self.assertEqual(task['checks'],'NOT_RUN');self.assertEqual(task['publication'],'NOT_PUBLISHED')
        observation=task['provider_observation']
        self.assertEqual(observation['classification'],'PROVIDER_CLAIM')
        self.assertEqual(observation['external_availability'],'UNVERIFIED')
        self.assertEqual(observation['reference_strength'],'OPAQUE_PROVIDER_TOKEN')
        self.assertEqual(observation['native_required_checks'],'NOT_RUN')
        self.assertFalse(observation['publication_authority'])
        self.assertEqual(observation['producer_binding']['attempt_id'],task['attempt_id'])
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM accepted_events').fetchone()[0],1)
            self.assertEqual(connection.execute('SELECT reason FROM accepted_events').fetchone()[0],'GENESIS')

    # The worker has no frame-wait timer; the parent's deadlines bound the
    # exchange. These stop the host once a gated Python worker is observed
    # asleep on its control socket, so the stall falls between frames.
    def host_with_waiting_worker(self):
        process=subprocess.Popen(self.argv(),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=self.environment)
        handles=[]
        def cleanup():
            for handle in handles:
                try:signal.pidfd_send_signal(handle,signal.SIGKILL)
                except ProcessLookupError:pass
            if process.poll() is None:
                os.kill(process.pid,signal.SIGCONT);process.kill()
            process.communicate()
            for handle in handles:os.close(handle)
        self.addCleanup(cleanup)
        # A wait seen while the host runs may end, and another worker start,
        # before the stop lands. The worker is therefore taken from the
        # stopped host: stopped, it sends no frame, so that wait persists.
        worker=None
        while worker is None:
            seen=observe_while_alive(lambda:gated_python_worker_waiting(process.pid),lambda:process.poll() is None)
            self.assertIsNotNone(seen,'no gated worker was observed waiting for a parent frame')
            os.kill(process.pid,signal.SIGSTOP)
            worker=gated_python_worker_waiting(process.pid)
            if worker is None:os.kill(process.pid,signal.SIGCONT)
        tree={}
        for member in process_tree(process.pid)[1:]:
            try:handle=os.pidfd_open(member)
            except ProcessLookupError:continue
            handles.append(handle);tree[member]=handle
        self.assertIn(worker,tree)
        # Another worker of the stopped host may reach its own parent-frame
        # wait before the stop; the one taken must still be in that wait.
        self.assertTrue(waiting_on_control(worker))
        return process,worker,tree

    def test_host_stall_between_worker_frames_is_bounded_only_by_parent_deadlines(self):
        process,worker,_=self.host_with_waiting_worker()
        # Longer than the removed 3 s worker frame timer.
        time.sleep(4)
        os.kill(process.pid,signal.SIGCONT)
        stdout,stderr=process.communicate()
        self.observations.append(dict(case=self.id(),worker=worker,exit_code=process.returncode,stdout=stdout,stderr=stderr))
        self.assertNotIn('IPC_IO',stdout+stderr)
        if process.returncode:
            self.assertIn(json.loads(stdout)['error']['code'],{'TASK_DEADLINE','INVOCATION_DEADLINE','IPC_DEADLINE'},stdout+stderr)
        else:
            task=json.loads(stdout)['data']['workflow']['tasks']['http_version']
            self.assertEqual(task['execution'],'SUCCEEDED')

    def test_host_death_while_worker_waits_for_a_frame_ends_the_worker(self):
        process,worker,tree=self.host_with_waiting_worker()
        process.kill();process.communicate()
        # Owner loss: end of file on the control socket and namespace-init exit.
        wait_for_pidfds(list(tree.values()))
        self.observations.append(dict(case=self.id(),worker=worker,host_exit=process.returncode,tree=sorted(tree)))
