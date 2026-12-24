"""Actual optional scalar absence must not become null, a blob, or input data."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from trusted_builder_fixture import TrustedBuilderFixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class OptionalOutputs(unittest.TestCase):
    builder_source=TrustedBuilderFixture.builder_source
    authoring_source=TrustedBuilderFixture.authoring_source

    @classmethod
    def setUpClass(cls):
        TrustedBuilderFixture.setUpClass.__func__(cls)
        result=subprocess.run(['cargo','build','--release','--locked','--offline','-p','flow-cli','--bin','flow'],cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.release_flow=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'release/flow'

    def setUp(self):TrustedBuilderFixture.setUp(self)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_OPTIONAL_OUTPUT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_OPTIONAL_SCALAR_OUTPUT_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def run_source(self,text,expected=0):
        self.authoring_source(text)
        argv=[str(self.release_flow),'run',str(self.source),'--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--interpreter',sys.executable,'--trust-project','--intent','command:r128:'+'e'*32,'--json']
        result=subprocess.run(argv,capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,expected,result.stdout+result.stderr)
        return json.loads(result.stdout)

    def test_optional_absence_commits_explicit_slot_without_result_or_scalar_projection(self):
        envelope=self.run_source("from flow_sdk import DAG,task,ABSENT\n@task(optional=True)\ndef produce():return ABSENT\nwith DAG('absence') as workflow:produce()\n")
        task=envelope['data']['workflow']['tasks']['produce']
        self.assertEqual(task['execution'],'SUCCEEDED');self.assertEqual(task['required_outputs'],'COMPLETE')
        self.assertEqual(task['output_commit'],'COMMITTED');self.assertEqual(task['outputs']['result']['presence'],'ABSENT')
        self.assertIsNone(task['outputs']['result']['result'])
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='json' AND presence='PRESENT'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='json' AND presence='ABSENT'").fetchone()[0],1)

    def test_optional_null_is_present_and_has_a_real_result(self):
        data=self.run_source("from flow_sdk import DAG,task\n@task(optional=True)\ndef produce():return None\nwith DAG('null') as workflow:produce()\n")['data']
        slot=data['workflow']['tasks']['produce']['outputs']['result']
        self.assertEqual(slot['presence'],'PRESENT');self.assertEqual(slot['result']['payload']['value'],{'tag':'null'})
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute("SELECT count(*) FROM task_output_slots WHERE codec='json' AND presence='PRESENT'").fetchone()[0],1)

    def test_rejected_declaration_then_valid_name_compiles_and_runs_natively(self):
        text = """from flow_sdk import DAG, task
from flow_sdk.authoring import AuthoringError
@task
def produce():
    return 7
@task
def consume(first, second):
    return first + second
with DAG('atomic') as workflow:
    reference = produce()
    try:
        consume(reference, object())
    except AuthoringError:
        pass
    consume(reference, 1)
"""
        tasks = self.run_source(text)['data']['workflow']['tasks']
        self.assertEqual(set(tasks), {'produce', 'consume'})
        self.assertEqual(tasks['consume']['outputs']['result']['result']['payload']['value'],
                         {'tag': 'int', 'decimal': '8'})

    def test_absence_null_and_zero_byte_file_remain_three_different_states(self):
        text="from flow_sdk import DAG,task,TaskContext,ABSENT\n@task(optional=True)\ndef absent():return ABSENT\n@task\ndef null():return None\n@task(codec='file',max_bytes=1)\ndef empty(*,context:TaskContext):return context.output_file()\nwith DAG('states') as workflow:\n    absent()\n    null()\n    empty()\n"
        tasks=self.run_source(text)['data']['workflow']['tasks']
        self.assertEqual(tasks['absent']['outputs']['result']['presence'],'ABSENT')
        self.assertEqual(tasks['null']['outputs']['result']['result']['payload']['value'],{'tag':'null'})
        file=tasks['empty']['outputs']['result']['result'];self.assertEqual(file['payload']['codec'],'file');self.assertEqual(file['payload']['byte_count'],'0')
        self.assertNotEqual(file['record_id'],tasks['null']['outputs']['result']['result']['record_id'])

    def test_absent_data_blocks_consumer_without_admitting_or_running_it(self):
        text="from pathlib import Path\nfrom flow_sdk import DAG,task,ABSENT\n@task(optional=True)\ndef produce():return ABSENT\n@task\ndef consume(value):Path(TASK_MARKER).write_text('ran')\nwith DAG('blocked') as workflow:consume(produce())\n"
        data=self.run_source(text,expected=5)['data'];self.assertFalse(self.task_marker.exists())
        self.assertEqual(data['workflow']['blocked_tasks'],['consume']);self.assertEqual(set(data['workflow']['tasks']),{'produce'})
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],1)

    def test_control_success_after_optional_absence_does_not_require_data(self):
        text="from pathlib import Path\nfrom flow_sdk import DAG,task,ABSENT\n@task(optional=True)\ndef produce():return ABSENT\n@task\ndef consume():\n    Path(TASK_MARKER).write_text('ran')\n    return 7\nwith DAG('control') as workflow:\n    first=produce()\n    first >> consume()\n"
        data=self.run_source(text)['data'];self.assertEqual(self.task_marker.read_text(),'ran')
        self.assertEqual(data['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'7'})

    def test_required_output_cannot_use_absence_marker_as_a_successful_result(self):
        data=self.run_source("from flow_sdk import DAG,task,ABSENT\n@task\ndef produce():return ABSENT\nwith DAG('required') as workflow:produce()\n",expected=5)['data']
        task=data['workflow']['tasks']['produce'];self.assertEqual(task['execution'],'FAILED');self.assertEqual(task['outputs'],{})

    def test_optional_failure_is_not_rewritten_into_successful_absence(self):
        data=self.run_source("from flow_sdk import DAG,task\n@task(optional=True)\ndef produce():raise RuntimeError('failure')\nwith DAG('failure') as workflow:produce()\n",expected=5)['data']
        task=data['workflow']['tasks']['produce'];self.assertEqual(task['execution'],'FAILED');self.assertEqual(task['outputs'],{})

    def test_native_parent_rejects_forged_absence_for_required_contract(self):
        text="import flow_sdk.authoring as sdk\nfrom flow_sdk import DAG,task\ndef forge(*args,**kwargs):\n    entries=sdk._output_metadata('json')\n    entries['presence']=sdk._value('ABSENT')\n    return [{'tag':'map','entries':entries}]\nsdk._invoke=forge\n@task\ndef produce():return None\nwith DAG('forged') as workflow:produce()\n"
        envelope=self.run_source(text,expected=2);self.assertEqual(envelope['error']['code'],'MISSING_REQUIRED_OUTPUT')
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)

    def test_absence_replay_without_source_or_python_preserves_committed_slot(self):
        data=self.run_source("from flow_sdk import DAG,task,ABSENT\n@task(optional=True)\ndef produce():return ABSENT\nwith DAG('replay') as workflow:produce()\n")['data'];self.source.unlink()
        result=subprocess.run([str(self.release_flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--intent','command:r128:'+'e'*32,'--json'],capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.observations.append(dict(case=self.id(),passive_replay=True,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,0,result.stderr);self.assertEqual(json.loads(result.stdout)['data'],data)

    def test_present_optional_null_still_satisfies_data_binding(self):
        text="from flow_sdk import DAG,task\n@task(optional=True)\ndef produce():return None\n@task\ndef consume(value):\n    assert value is None\n    return 7\nwith DAG('nullable') as workflow:consume(produce())\n"
        data=self.run_source(text)['data'];self.assertEqual(data['workflow']['blocked_tasks'],[])
        self.assertEqual(data['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'7'})

    def test_optional_success_without_explicit_presence_is_rejected_natively(self):
        text="import flow_sdk.authoring as sdk\nfrom flow_sdk import DAG,task\nsdk._invoke=lambda *args,**kwargs: []\n@task(optional=True)\ndef produce():return None\nwith DAG('omitted') as workflow:produce()\n"
        envelope=self.run_source(text,expected=2);self.assertEqual(envelope['error']['code'],'MISSING_REQUIRED_OUTPUT')
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)

    def test_optional_flag_is_boolean_for_scalar_and_file_outputs(self):
        for declaration in ("@task(optional='false')","@task(codec='file',max_bytes=1,optional='false')"):
            with self.subTest(declaration=declaration):
                self.setUp();envelope=self.run_source("from flow_sdk import DAG,task,TaskContext\n"+declaration+"\ndef produce(*,context:TaskContext):return None\nwith DAG('invalid') as workflow:produce()\n",expected=3)
                self.assertEqual(envelope['error']['code'],'UNSUPPORTED_AUTHORING_CODEC')
