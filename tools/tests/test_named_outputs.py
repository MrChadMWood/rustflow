"""Actual named scalar output binding, storage and plan provenance."""
import json
import os
import subprocess
from pathlib import Path
import unittest
import test_optional_outputs as existing
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared fixture setUp binds the candidate
# with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class NamedOutputs(unittest.TestCase):
    builder_source=existing.OptionalOutputs.builder_source
    authoring_source=existing.OptionalOutputs.authoring_source
    run_source=existing.OptionalOutputs.run_source
    setUpClass=classmethod(existing.OptionalOutputs.setUpClass.__func__)
    setUp=existing.OptionalOutputs.setUp

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_NAMED_OUTPUT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_NAMED_SCALAR_PORT_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def source_text(self):
        return "from flow_sdk import DAG,task\n@task(output_name='answer')\ndef produce():return 7\n@task(output_name='total')\ndef consume(value):return value+1\nwith DAG('named') as workflow:consume(produce())\n"

    def test_named_scalar_port_binds_and_commits_selected_name_end_to_end(self):
        data=self.run_source(self.source_text())['data'];tasks=data['workflow']['tasks']
        self.assertEqual(set(tasks['produce']['outputs']),{'answer'});self.assertEqual(set(tasks['consume']['outputs']),{'total'})
        self.assertEqual(tasks['consume']['outputs']['total']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        units=data['workflow']['plan']['payload']['selected_units'];self.assertEqual({(unit['task_path'],unit['output_name']) for unit in units},{('produce','answer'),('consume','total')})
        with database(self.workspace/'metadata.sqlite') as connection:
            names={row[0] for row in connection.execute("SELECT output_name FROM task_output_slots WHERE codec='json' AND presence='PRESENT'")};self.assertEqual(names,{'answer','total'})

    def test_named_optional_absence_blocks_selected_data_without_result_alias(self):
        text="from flow_sdk import DAG,task,ABSENT\n@task(output_name='maybe',optional=True)\ndef produce():return ABSENT\n@task\ndef consume(value):raise RuntimeError('body')\nwith DAG('absent') as workflow:consume(produce())\n"
        data=self.run_source(text,expected=5)['data'];self.assertEqual(data['workflow']['blocked_tasks'],['consume'])
        slots=data['workflow']['tasks']['produce']['outputs'];self.assertEqual(set(slots),{'maybe'});self.assertEqual(slots['maybe']['presence'],'ABSENT')

    def test_equal_values_share_result_identity_without_losing_distinct_port_provenance(self):
        text="from flow_sdk import DAG,task\n@task(output_name='left')\ndef a():return 7\n@task(output_name='right')\ndef b():return 7\nwith DAG('equal') as workflow:\n    a()\n    b()\n"
        tasks=self.run_source(text)['data']['workflow']['tasks'];self.assertEqual(tasks['a']['outputs']['left']['result']['record_id'],tasks['b']['outputs']['right']['result']['record_id'])
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],1)
            self.assertEqual({row[0] for row in connection.execute("SELECT output_name FROM task_output_slots WHERE codec='json' AND presence='PRESENT'")},{'left','right'})

    def test_native_parent_refuses_worker_default_name_for_named_contract(self):
        text="import flow_sdk.authoring as sdk\nfrom flow_sdk import DAG,task\noriginal=sdk._output_metadata\nsdk._output_metadata=lambda codec,*names:original(codec)\n@task(output_name='answer')\ndef produce():return 7\nwith DAG('forged') as workflow:produce()\n"
        result=self.run_source(text,expected=2);self.assertEqual(result['error']['code'],'OUTPUT_SLOT_CONTRACT_MISMATCH')
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)

    def test_default_reference_alias_cannot_select_an_undeclared_named_port(self):
        text="from flow_sdk import DAG,task\n@task(output_name='answer')\ndef produce():return 7\n@task\ndef consume(value):return value\nwith DAG('alias') as workflow:\n    ref=produce()\n    ref.output_name='result'\n    consume(ref)\n"
        # The SDK refuses the unknown reference while authoring, before native admission.
        result=self.run_source(text,expected=2);self.assertEqual(result['error']['code'],'INVALID_AUTHORING_DEFINITION')

    def test_named_output_replay_without_source_or_python_preserves_plan_and_values(self):
        data=self.run_source(self.source_text())['data'];self.source.unlink()
        result=subprocess.run([str(self.release_flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--intent','command:r128:'+'e'*32,'--json'],capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.observations.append(dict(case=self.id(),passive_replay=True,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,0,result.stderr);self.assertEqual(json.loads(result.stdout)['data'],data)

    def test_projection_name_tampering_is_detected_during_passive_replay(self):
        self.run_source(self.source_text());self.source.unlink()
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("UPDATE task_output_slots SET output_name='wrong' WHERE codec='json'");connection.commit()
        result=subprocess.run([str(self.release_flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--intent','command:r128:'+'e'*32,'--json'],capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),projection_tampered=True,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,10,result.stdout+result.stderr);self.assertEqual(json.loads(result.stdout)['error']['code'],'CORRUPT_STORE')

    def test_invalid_port_names_refuse_before_worker_admission(self):
        for name in ('','..','a/b','a\\b','bad\x00name','x'*1025):
            with self.subTest(name=name[:20]):
                self.setUp();result=self.run_source("from flow_sdk import DAG,task\n@task(output_name="+repr(name)+")\ndef produce():return 7\nwith DAG('invalid') as workflow:produce()\n",expected=2)
                self.assertEqual(result['error']['code'],'INVALID_AUTHORING_DEFINITION')
                with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_named_file_uses_exact_selected_port(self):
        result=self.run_source("from flow_sdk import DAG,task,TaskContext\n@task(codec='file',max_bytes=1,output_name='named')\ndef produce(*,context:TaskContext):return context.output_file('named')\nwith DAG('file') as workflow:produce()\n")
        outputs=result['data']['workflow']['tasks']['produce']['outputs']
        self.assertEqual(set(outputs),{'named'})
        self.assertEqual(outputs['named']['result']['payload']['byte_count'],'0')
