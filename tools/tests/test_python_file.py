"""Builtin managed files through real decorated workers and native installation."""
import hashlib
import json
import os
import resource
import signal
from pathlib import Path
import unittest
import test_python_context as contexts
from store_fixtures import database

ROOT=Path(__file__).resolve().parents[2]


class ManagedPythonFile(unittest.TestCase):
    setUpClass=classmethod(contexts.PythonContext.setUpClass.__func__)
    setUp=contexts.PythonContext.setUp
    builder_source=contexts.PythonContext.builder_source
    authoring_source=contexts.PythonContext.authoring_source
    argv=contexts.PythonContext.argv
    call=contexts.PythonContext.call
    task_command=contexts.PythonContext.task_command
    task_context=contexts.PythonContext.task_context
    runtime_task_pause=contexts.PythonContext.runtime_task_pause

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FILE_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'DECORATED_MANAGED_FILE_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def prepared(self,body=None,limit=1048576):
        body=body or "with output.open() as stream:stream.write(b'payload\\x00'*1024)"
        self.authoring_source('''from flow_sdk import DAG,task,TaskContext
@task(codec='file',max_bytes='''+str(limit)+''')
def execute(*,context: TaskContext):
    output=context.output_file()
    '''+body+'''
    return output
with DAG('file') as workflow:
    execute()
''')
        built=self.call()
        if built.returncode:
            with database(self.workspace/'metadata.sqlite') as connection:
                facts=connection.execute('SELECT sequence,kind FROM facts').fetchall()
                environments=[json.loads(row[0]) for row in connection.execute("SELECT canonical_body FROM records WHERE domain='environment'")]
            self.fail(built.stderr+repr(facts)+repr([item['dependency_files'] for item in environments]))
        command=self.task_command(json.loads(built.stdout)['receipt'],'execute');self.source.unlink()
        return command

    def test_decorated_file_is_native_hashed_installed_committed_and_passively_reopened(self):
        command=self.prepared();result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];self.assertEqual(receipt['execution'],'SUCCEEDED')
        slot=receipt['outputs']['result'];payload=slot['result']['payload'];raw=b'payload\x00'*1024
        self.assertEqual(payload['codec'],'file');self.assertIsNone(payload['value'])
        self.assertEqual(payload['blob_digest'],'sha256:'+hashlib.sha256(raw).hexdigest());self.assertEqual(payload['byte_count'],str(len(raw)))
        blob=self.workspace/('blob-'+payload['blob_digest'][7:]);self.assertEqual(blob.read_bytes(),raw)
        self.assertFalse(self.registered_stage().exists())
        inspected=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent')
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertEqual(json.loads(inspected.stdout),receipt)
        verified=self.task_context(command,'inspect-task-file',interpreter='/nonexistent')
        self.assertEqual(verified.returncode,0,verified.stderr);self.assertEqual(json.loads(verified.stdout)['current_content']['integrity'],'VERIFIED_NOW')

    def assert_no_output(self):
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='file' AND presence='PRESENT'").fetchone()[0],0)

    def registered_stage(self):
        with database(self.workspace/'metadata.sqlite') as connection:
            stages=[json.loads(row[0]) for row in connection.execute("SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'")]
        self.assertEqual(len(stages),1)
        self.assertEqual(stages[0]['output_name'],'result')
        return self.workspace/stages[0]['locator']

    def test_empty_managed_file_is_present_not_missing_or_json_null(self):
        command=self.prepared(body='pass',limit=1);result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        payload=json.loads(result.stdout)['receipt']['outputs']['result']['result']['payload']
        self.assertEqual(payload['byte_count'],'0');self.assertEqual(payload['blob_digest'],'sha256:'+hashlib.sha256(b'').hexdigest())

    def test_file_limit_blocks_actual_worker_write_before_output_commit(self):
        command=self.prepared(body="with output.open() as stream:stream.write(b'x'*1024)",limit=32)
        result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['receipt']['execution'],'FAILED');self.assert_no_output()
        self.assertLessEqual(self.registered_stage().stat().st_size,32)

    def test_returned_path_cannot_substitute_for_native_managed_file(self):
        command=self.prepared(body="return '/tmp/forged-file-output'")
        result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['receipt']['execution'],'FAILED');self.assert_no_output()

    def test_replaced_stage_refuses_typed_permission_and_never_creates_result(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'before-task-execute')
        stage=self.registered_stage();stage.rename(self.root/'retained-original-stage')
        stage.write_bytes(b'replaced');stage.chmod(0o600)
        _,error=process.communicate(input='release\n',timeout=10);self.assertNotEqual(process.returncode,0)
        self.assertIn('ARTIFACT_STAGE_BINDING',error);self.assert_no_output();self.assertEqual(stage.read_bytes(),b'replaced')

    def test_owner_loss_before_file_install_retains_stage_and_blocks_reexecution(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'before-task-completion')
        stage=self.registered_stage();self.assertEqual(stage.read_bytes(),b'payload\x00'*1024)
        process.kill();process.communicate(timeout=5);self.assert_no_output();self.assertTrue(stage.exists())
        replay=self.task_context(command,'run-task');self.assertNotEqual(replay.returncode,0)
        self.assertEqual(stage.read_bytes(),b'payload\x00'*1024)

    def test_lost_file_ack_replays_without_interpreter_or_duplicate_output(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'after-task-completion')
        process.kill();process.communicate(timeout=5)
        replay=self.task_context(command,'run-task',interpreter='/nonexistent');self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['receipt']['execution'],'SUCCEEDED')
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='file' AND presence='PRESENT'").fetchone()[0],1)

    def test_deleted_file_projection_is_corruption_not_permission_to_rerun(self):
        command=self.prepared();result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("DELETE FROM task_output_slots WHERE codec='file'")
        result=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent');self.assertIn('CORRUPT_STORE',result.stderr)

    def test_equal_file_content_reuses_blob_and_result_with_distinct_output_provenance(self):
        command=self.prepared();first=self.task_context(command,'run-task');self.assertEqual(first.returncode,0,first.stderr)
        a=json.loads(first.stdout)['receipt'];blob=self.workspace/('blob-'+a['outputs']['result']['result']['payload']['blob_digest'][7:]);inode=blob.stat().st_ino
        command=dict(command,command_id='command:r128:'+'b'*32);second=self.task_context(command,'run-task');self.assertEqual(second.returncode,0,second.stderr)
        b=json.loads(second.stdout)['receipt'];self.assertEqual(a['outputs']['result']['result'],b['outputs']['result']['result'])
        self.assertNotEqual(a['attempt_id'],b['attempt_id']);self.assertEqual(blob.stat().st_ino,inode)
        inspected=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent');self.assertEqual(inspected.returncode,0,inspected.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='file' AND presence='PRESENT'").fetchone()[0],2)

    def test_wal_write_denial_creates_no_file_result_or_completion(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'before-task-completion')
        resource.prlimit(process.pid,resource.RLIMIT_FSIZE,(0,0))
        process.communicate(input='release\n',timeout=10);self.assertEqual(process.returncode,-signal.SIGXFSZ)
        self.observations.append({'case':self.id(),'wal_growth_denied':'SIGXFSZ','exit_code':process.returncode})
        self.assert_no_output()
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
        self.assertNotEqual(self.task_context(command,'run-task').returncode,0)

    def test_one_mebibyte_file_payload_never_enters_output_ipc(self):
        command=self.prepared(body="with output.open() as stream:stream.write(b'x'*1048576)")
        result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];self.assertEqual(receipt['outputs']['result']['result']['payload']['byte_count'],'1048576')
        slot=receipt['completion_proposal']['payload']['entries']['output_slots']['items'][0]['entries']
        self.assertEqual(set(slot),{'output_name','presence','codec','codec_version','schema_id'})
        self.assertLess(len(result.stdout),65536)

    def test_corrupt_current_file_refuses_native_content_verification_but_preserves_history(self):
        command=self.prepared();result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];payload=receipt['outputs']['result']['result']['payload']
        (self.workspace/('blob-'+payload['blob_digest'][7:])).write_bytes(b'corrupt')
        verified=self.task_context(command,'inspect-task-file',interpreter='/nonexistent');self.assertIn('CORRUPT_ARTIFACT',verified.stderr)
        inspected=self.task_context(command,'inspect-task-completion',interpreter='/nonexistent')
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertEqual(json.loads(inspected.stdout),receipt)

    def test_file_result_birth_cannot_be_shifted_to_output_or_terminal_fact(self):
        command=self.prepared();result=self.task_context(command,'run-task');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['receipt'];slot=receipt['outputs']['result']
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE records SET created_sequence=? WHERE record_id=?',(int(slot['committed_sequence']),slot['result']['record_id']))
        self.assertIn('CORRUPT_STORE',self.task_context(command,'inspect-task-completion',interpreter='/nonexistent').stderr)

    def test_owner_death_after_file_install_keeps_unreferenced_blob_without_result(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'file-before-commit')
        digest=hashlib.sha256(b'payload\x00'*1024).hexdigest();blob=self.workspace/('blob-'+digest)
        self.assertEqual(blob.read_bytes(),b'payload\x00'*1024);self.assertFalse(self.registered_stage().exists())
        process.kill();process.communicate(timeout=5);self.assert_no_output()
        self.assertNotEqual(self.task_context(command,'run-task').returncode,0);self.assertEqual(blob.read_bytes(),b'payload\x00'*1024)

    def test_missing_stage_registration_cannot_authorize_file_body(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'before-task-execute')
        stage=self.registered_stage()
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("DELETE FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'")
        _,error=process.communicate(input='release\n',timeout=10);self.assertNotEqual(process.returncode,0)
        self.assertIn('ARTIFACT_STAGE_UNREGISTERED',error);self.assert_no_output();self.assertEqual(stage.stat().st_size,0)

    def test_changed_executor_environment_cannot_reach_file_body(self):
        command=self.prepared();process,_=self.runtime_task_pause(command,'before-task-execute')
        with database(self.workspace/'metadata.sqlite') as connection:
            admission=json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0]);environment=admission['context']['environment_id']
            payload=json.loads(connection.execute('SELECT canonical_body FROM records WHERE record_id=?',(environment,)).fetchone()[0])
            selected=next(item for item in payload['dependency_files'] if item['path']=='builtin:rustflow_worker/task.py')
            executor=(ROOT/'python/rustflow_worker/values.py').read_bytes()+b'\n'+(ROOT/'python/rustflow_worker/task.py').read_bytes()
            self.assertEqual(selected['digest'],'sha256:'+hashlib.sha256(executor).hexdigest())
            selected['digest']='sha256:'+'0'*64;raw=json.dumps(payload,sort_keys=True,separators=(',',':')).encode()
            connection.execute('UPDATE records SET canonical_body=?,body_digest=? WHERE record_id=?',(raw,'sha256:'+hashlib.sha256(raw).hexdigest(),environment))
        _,error=process.communicate(input='release\n',timeout=10);self.assertNotEqual(process.returncode,0);self.assertIn('CORRUPT_STORE',error)
        self.assert_no_output();self.assertEqual(self.registered_stage().stat().st_size,0)

    def test_file_admission_requires_matching_finite_native_producer_limit(self):
        command=self.prepared();result=self.task_context(command,'file-missing-limit')
        self.assertIn('ADMISSION_SPAWN_MISMATCH',result.stderr);self.assert_no_output();self.assertEqual(list(self.workspace.glob('artifact.stage*.pending')),[])

    def test_success_proposal_without_installed_blob_capability_cannot_commit_file(self):
        command=self.prepared();result=self.task_context(command,'file-no-installed-capability')
        self.assertIn('INSTALLED_BLOB_REQUIRED',result.stderr);self.assert_no_output()

    def test_worker_file_proposal_cannot_add_an_authoritative_path(self):
        command=self.prepared();result=self.task_context(command,'file-forged-proposal')
        self.assertIn('INVALID_OUTPUT_SLOT',result.stderr);self.assert_no_output()
