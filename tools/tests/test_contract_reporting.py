"""Native compile completeness must not promote opaque annotations to type safety."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from jsonschema import Draft202012Validator
from store_fixtures import database
from trusted_builder_fixture import TrustedBuilderFixture
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class ContractReporting(unittest.TestCase):
    builder_source=TrustedBuilderFixture.builder_source
    authoring_source=TrustedBuilderFixture.authoring_source

    @classmethod
    def setUpClass(cls):TrustedBuilderFixture.setUpClass.__func__(cls)

    def setUp(self):TrustedBuilderFixture.setUp(self)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_CONTRACT_REPORT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_CONTRACT_COMPLETENESS_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def compile(self,text):
        self.authoring_source(text)
        argv=[str(self.flow),'compile',str(self.source),'--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--interpreter',sys.executable,'--trust-project','--intent','command:r128:'+'c'*32,'--json']
        result=subprocess.run(argv,capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assertFalse(self.task_marker.exists())
        data=json.loads(result.stdout)['data']
        Draft202012Validator(json.loads((ROOT/'schemas/contract-validation-report.schema.json').read_text())).validate(data['contract_validation'])
        return data

    def scalar_source(self):
        return "from pathlib import Path\nfrom flow_sdk import DAG,task\n@task\ndef produce()->int:\n    Path(TASK_MARKER).write_text('body')\n    return 'not an integer'\n@task\ndef consume(value:'NeverEvaluate()'):raise RuntimeError('body')\nwith DAG('opaque') as workflow:consume(produce())\n"

    def test_opaque_python_data_link_is_explicitly_unchecked_despite_annotations(self):
        data=self.compile(self.scalar_source());report=data['contract_validation']
        self.assertEqual(report['definition_id'],data['definition_ref']['definition_id'])
        self.assertEqual(report['dimensions']['graph_links'],'PASS')
        self.assertEqual(report['dimensions']['input_type_compatibility'],'UNCHECKED')
        self.assertEqual(report['counts']['bindings'],1);self.assertEqual(report['counts']['unchecked_bindings'],1)
        binding=report['bindings'][0];self.assertEqual((binding['task_path'],binding['input_name']),('consume','value'))
        self.assertEqual(binding['compatibility'],'UNCHECKED');self.assertEqual(binding['reason_code'],'CONSUMER_INPUT_CONTRACT_UNDECLARED')
        self.assertEqual(binding['producer']['codec'],'json')

    def test_file_codec_and_int_annotation_do_not_fabricate_an_input_type_contract(self):
        text="from flow_sdk import DAG,task,TaskContext\n@task(codec='file',max_bytes=32)\ndef produce(*,context:TaskContext):raise RuntimeError('body')\n@task\ndef consume(value:int):raise RuntimeError('body')\nwith DAG('file') as workflow:consume(produce())\n"
        report=self.compile(text)['contract_validation'];binding=report['bindings'][0]
        self.assertEqual(binding['producer']['codec'],'file');self.assertEqual(binding['compatibility'],'UNCHECKED')
        self.assertIsNone(binding['producer']['schema_id']);self.assertEqual(report['dimensions']['output_schemas'],'NOT_APPLICABLE')

    def test_control_only_edges_are_not_reported_as_typed_data_bindings(self):
        text="from flow_sdk import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('control') as workflow:\n    first=value()\n    second=value()\nfirst >> second\n"
        report=self.compile(text)['contract_validation']
        self.assertEqual(report['counts']['bindings'],0);self.assertEqual(report['bindings'],[])
        self.assertEqual(report['dimensions']['input_type_compatibility'],'NOT_APPLICABLE')

    def test_literal_runtime_bindings_are_unchecked_without_echoing_values_or_secret_labels(self):
        text="from flow_sdk import DAG,task,parameter,context_ref,secret_ref\n@task\ndef consume(literal,parameter_value,context_value,secret_value):raise RuntimeError('body')\nwith DAG('bindings',parameters={'setting':7}) as workflow:\n    consume('literal_DO_NOT_ECHO',parameter('setting'),context_ref('run_id'),secret_ref('reference_DO_NOT_ECHO','scope_DO_NOT_ECHO'))\n"
        report=self.compile(text)['contract_validation'];rows={row['binding_kind']:row for row in report['bindings']}
        self.assertEqual(set(rows),{'literal','parameter','context','secret'});self.assertEqual(report['counts']['unchecked_bindings'],4)
        self.assertEqual(rows['literal']['literal_tag'],'text')
        self.assertNotIn('DO_NOT_ECHO',json.dumps(report));self.assertTrue(all(row['compatibility']=='UNCHECKED' for row in rows.values()))

    def test_passive_source_free_replay_recomputes_same_report_without_writing_facts(self):
        data=self.compile(self.scalar_source());self.source.unlink()
        with database(self.workspace/'metadata.sqlite') as connection:before=connection.execute('SELECT count(*) FROM facts').fetchone()[0]
        argv=[str(self.flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile','--intent','command:r128:'+'c'*32,'--json']
        result=subprocess.run(argv,capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr,source_removed=True,python_unavailable=True))
        self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assertEqual(json.loads(result.stdout)['data'],data)
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM facts').fetchone()[0],before)

    def test_reports_use_native_full_group_paths_in_stable_binding_order(self):
        text="from flow_sdk import DAG,task,TaskGroup\n@task\ndef value(number):raise RuntimeError('body')\nwith DAG('groups') as workflow:\n    with TaskGroup('z'):\n        value(1)\n    with TaskGroup('a'):\n        value(2)\n"
        report=self.compile(text)['contract_validation']
        self.assertEqual([row['task_path'] for row in report['bindings']],['a/value','z/value'])
        self.assertTrue(all(row['literal_tag']=='int' and row['compatibility']=='UNCHECKED' for row in report['bindings']))
