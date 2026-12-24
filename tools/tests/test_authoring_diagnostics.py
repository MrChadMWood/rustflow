"""Public native authoring errors, with original-byte primary/related origins."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from jsonschema import Draft202012Validator
from trusted_builder_fixture import TrustedBuilderFixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class AuthoringDiagnostics(unittest.TestCase):
    builder_source=TrustedBuilderFixture.builder_source

    @classmethod
    def setUpClass(cls):TrustedBuilderFixture.setUpClass.__func__(cls)

    def setUp(self):TrustedBuilderFixture.setUp(self)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_AUTHORING_DIAGNOSTIC_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='PUBLIC_AUTHORING_DIAGNOSTIC_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def compile_error(self,text,operation='compile',code='INVALID_AUTHORING_DEFINITION'):
        self.source.write_bytes(text.encode('utf-8'))
        argv=[str(self.flow),operation,str(self.source),'--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--interpreter',sys.executable,'--trust-project','--intent','command:r128:'+'d'*32,'--json']
        result=subprocess.run(argv,capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,2,result.stdout+result.stderr);data=json.loads(result.stdout)
        self.assertEqual(data['error']['code'],code);self.assertIsNone(data['data']);self.assertFalse(self.task_marker.exists())
        Draft202012Validator(json.loads((ROOT/'schemas/command-result.schema.json').read_text())).validate(data)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='definition'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
        return data

    def source_text(self):
        return "from flow_sdk import DAG,task\r\n@task(task_id='same')\r\ndef value(number):raise RuntimeError('body')\r\nwith DAG('duplicate') as workflow:\r\n    label='é'; value(1); value(2)\r\n"

    def assert_span(self,span,text,lexeme,role):
        raw=text.encode('utf-8');start=raw.index(lexeme.encode());end=start+len(lexeme.encode());prefix=raw[:start].decode().replace('\r\n','\n').replace('\r','\n')
        self.assertEqual(span,dict(role=role,start_byte=start,end_byte=end,line=prefix.count('\n')+1,column=len(prefix.rsplit('\n',1)[-1])+1,coverage='CANDIDATE_RANGE'))

    def test_duplicate_full_path_public_error_reports_both_call_ranges(self):
        text=self.source_text();data=self.compile_error(text);spans=data['error']['source_spans']
        self.assertEqual(len(spans),2,data)
        self.assert_span(spans[0],text,'value(2)','ERROR');self.assert_span(spans[1],text,'value(1)','FIRST_DEFINITION')
        details=data['error']['details'];self.assertEqual(details['source_sha256'],'sha256:'+hashlib.sha256(text.encode()).hexdigest())
        self.assertEqual(details['source_path'],str(self.source));self.assertEqual(details['task_path'],'same')
        self.assertEqual(details['diagnostic_status'],'AVAILABLE');self.assertEqual(data['error']['cause_codes'],[])

    def test_run_source_duplicate_never_admits_workers_and_keeps_both_origins(self):
        data=self.compile_error(self.source_text(),'run')
        self.assertEqual(data['operation'],'run');self.assertEqual(len(data['error']['source_spans']),2)

    def test_root_and_group_collision_use_resolved_path_and_distinct_calls(self):
        text="from flow_sdk import DAG,task,TaskGroup\n@task(task_id='g/same')\ndef root(n):raise RuntimeError('body')\n@task(task_id='same')\ndef value(n):raise RuntimeError('body')\nwith DAG('collision') as workflow:\n    root(1)\n    with TaskGroup('g'):\n        value(2)\n"
        data=self.compile_error(text);spans=data['error']['source_spans']
        self.assertEqual(data['error']['details']['task_path'],'g/same')
        self.assert_span(spans[0],text,'value(2)','ERROR');self.assert_span(spans[1],text,'root(1)','FIRST_DEFINITION')

    def test_multiline_duplicate_retains_complete_expression_ranges(self):
        text="from flow_sdk import DAG,task\n@task(task_id='same')\ndef value(n):raise RuntimeError('body')\nwith DAG('multiline') as workflow:\n    value(\n        1\n    )\n    value(\n        2\n    )\n"
        data=self.compile_error(text);spans=data['error']['source_spans']
        self.assert_span(spans[0],text,'value(\n        2\n    )','ERROR');self.assert_span(spans[1],text,'value(\n        1\n    )','FIRST_DEFINITION')

    def test_repeated_loop_call_can_truthfully_have_the_same_source_range(self):
        text="from flow_sdk import DAG,task\n@task(task_id='same')\ndef value(n):raise RuntimeError('body')\nwith DAG('loop') as workflow:\n    for index in range(2):value(1)\n"
        data=self.compile_error(text);spans=data['error']['source_spans']
        self.assert_span(spans[0],text,'value(1)','ERROR');self.assert_span(spans[1],text,'value(1)','FIRST_DEFINITION')

    def test_caught_duplicate_cannot_attach_stale_origins_to_later_signature_error(self):
        text="from flow_sdk import DAG,task\n@task(task_id='same')\ndef value(n):raise RuntimeError('body')\nwith DAG('caught') as workflow:\n    value(1)\n    try:value(2)\n    except ValueError:pass\n    value()\n"
        data=self.compile_error(text);self.assertEqual(data['error']['source_spans'],[]);self.assertNotIn('details',data['error'])

    def test_dynamic_first_call_does_not_fabricate_a_related_captured_origin(self):
        text="from flow_sdk import DAG,task\n@task(task_id='same')\ndef value(n):raise RuntimeError('body')\nwith DAG('dynamic') as workflow:\n    exec('value(1)')\n    value(2)\n"
        data=self.compile_error(text);self.assertEqual(data['error']['source_spans'],[])

    def test_human_compile_renders_the_same_rejection_geometry_on_stderr(self):
        text=self.source_text();self.source.write_bytes(text.encode())
        argv=[str(self.flow),'compile',str(self.source),'--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--interpreter',sys.executable,'--trust-project','--intent','command:r128:'+'e'*32]
        result=subprocess.run(argv,capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,2);self.assertEqual(result.stdout,'');diagnostic=json.loads(result.stderr)
        self.assert_span(diagnostic['source_spans'][0],text,'value(2)','ERROR');self.assert_span(diagnostic['source_spans'][1],text,'value(1)','FIRST_DEFINITION')

    def test_forged_related_line_is_rejected_by_actual_native_bridge(self):
        # Deliberately trusted project code can alter builder memory. Such a
        # proposal still crosses real private IPC and must fail native geometry.
        text="import sys\nfrom flow_sdk import DAG,task\n@task(task_id='same')\ndef value(n):raise RuntimeError('body')\nwith DAG('forged') as workflow:\n    value(1)\n    sys._getframe().f_back.f_locals['locations'].calls[workflow]['same']['line']='999'\n    value(2)\n"
        data=self.compile_error(text,code='SOURCE_LOCATION_MISMATCH')
        self.assertEqual(data['error']['source_spans'],[]);self.assertNotIn('details',data['error'])
