"""Ordinary declarations resolve Definition parameters in the native pipeline."""
import json
import unittest
import os
from pathlib import Path
from source_journey import ROOT, build_journey_cli, call_source, setup_workspace, source_argv
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# These tests prove parameter resolution and results, not elapsed time, so each workspace binds the
# candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class ParameterWorker(unittest.TestCase):
    setUpClass=classmethod(build_journey_cli)
    setUp=setup_workspace
    argv=source_argv
    call=call_source

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_PARAMETER_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'NATIVE_PARAMETER_WORKER','observations':cls.observations},stream,indent=2);stream.write('\n')

    def parameter_source(self,parameters,expression='value',argument="parameter('threshold')"):
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG,task,parameter
@task
def consume(value):
    Path('''+repr(str(self.marker))+''').write_text(repr(value))
    return '''+expression+'''
with DAG('parameters',parameters='''+repr(parameters)+''') as workflow:
    consume('''+argument+''')
''')

    def test_ordinary_parameter_binding_reaches_fresh_worker_from_definition(self):
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG,task,parameter
@task
def consume(value):
    Path('''+repr(str(self.marker))+''').write_text(str(value))
    return value+1
with DAG('parameters',parameters={'threshold':7}) as workflow:
    consume(parameter('threshold'))
''')
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.marker.read_text(),'7')
        receipt=json.loads(result.stdout)['data']['workflow']['tasks']['consume']
        self.assertEqual(receipt['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})

    def test_missing_parameter_refuses_before_task_admission_or_body(self):
        self.parameter_source({});result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'UNRESOLVED_PARAMETER');self.assertFalse(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_present_null_parameter_reaches_worker_as_none_not_missing(self):
        self.parameter_source({'threshold':None});result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.marker.read_text(),'None');receipt=json.loads(result.stdout)['data']['workflow']['tasks']['consume']
        self.assertEqual(receipt['outputs']['result']['result']['payload']['value'],{'tag':'null'})

    def test_reference_looking_literal_argument_does_not_bind_a_parameter(self):
        self.parameter_source({'threshold':7},argument=repr('${threshold}'));result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        receipt=json.loads(result.stdout)['data']['workflow']['tasks']['consume']
        self.assertEqual(receipt['outputs']['result']['result']['payload']['value'],{'tag':'text','value':'${threshold}'})

    def test_parameter_change_recompiles_definition_and_changes_worker_input(self):
        self.parameter_source({'threshold':7});a=self.call();self.assertEqual(a.returncode,0,a.stdout+a.stderr)
        self.parameter_source({'threshold':17});b=self.call(intent='command:r128:'+'c'*32);self.assertEqual(b.returncode,0,b.stdout+b.stderr)
        first=json.loads(a.stdout)['data'];second=json.loads(b.stdout)['data']
        self.assertNotEqual(first['definition_ref']['definition_id'],second['definition_ref']['definition_id'])
        self.assertEqual(second['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'17'})

    def test_actual_parameter_reference_requires_map_not_unreferenced_general_value(self):
        self.parameter_source({'threshold':7})
        self.source.write_text(self.source.read_text()+'''\ndef build_definition(c):
    result=workflow.definition(c)
    result['parameters']={'tag':'null'}
    return result
''')
        result=self.call();self.assertNotEqual(result.returncode,0)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'INVALID_PARAMETERS');self.assertFalse(self.marker.exists())
