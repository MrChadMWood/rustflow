"""Public native builder/task package use and durable source-free provenance."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
import test_named_outputs as existing
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared fixture setUp binds the candidate
# with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class SdkTransport(unittest.TestCase):
    builder_source = existing.NamedOutputs.builder_source
    authoring_source = existing.NamedOutputs.authoring_source
    run_source = existing.NamedOutputs.run_source
    setUpClass = classmethod(existing.NamedOutputs.setUpClass.__func__)
    setUp = existing.NamedOutputs.setUp

    def test_output_names_installed_and_verified_bundle_parity(self):
        source = '''from flow_sdk import DAG, Output, task
@task(outputs={'answer': Output(), 'other': Output()})
def produce(): return {'answer': 7, 'other': 1}
@task(output_name='total')
def consume(value): return value + 1
with DAG('sdk_package') as workflow:
    ports = produce()
    assert ports.output_names == ('answer', 'other')
    consume(ports[ports.output_names[0]])
'''
        self.check_package_transport(source)

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_SDK_TRANSPORT_EVIDENCE')
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'): raise AssertionError('Evidence path')
            with path.open('x') as stream:
                json.dump(dict(scope='PRODUCTION_SDK_PACKAGE_TRANSPORT',observations=cls.observations),stream,indent=2)
                stream.write('\n')

    def test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package(self):
        source = '''from flow_sdk import DAG,task,compile_definition,run
assert callable(compile_definition) and callable(run)
@task(output_name='answer')
def produce():
    import flow_sdk
    assert flow_sdk.__file__.startswith('bundle:')
    assert callable(flow_sdk.compile_definition) and callable(flow_sdk.run)
    return 7
@task(output_name='total')
def consume(value):return value+1
with DAG('sdk_package') as workflow:consume(produce())
'''
        self.check_package_transport(source)

    def test_selected_join_has_installed_source_and_verified_bundle_parity(self):
        from test_terminal_handlers import TerminalHandlers

        TerminalHandlers.enable_handlers(self, min_one_success=True)
        source = '''from flow_sdk import DAG,task,compile_definition,run
assert callable(compile_definition) and callable(run)
@task(output_name='answer')
def produce():return 7
@task(output_name='total',trigger_rule='all_done_min_one_success')
def consume():
    import flow_sdk
    assert flow_sdk.__file__.startswith('bundle:')
    assert consume.trigger_rule == 'all_done_min_one_success'
    return 8
with DAG('sdk_package') as workflow:
    produce() >> consume()
'''
        self.check_package_transport(source)

    def write_handler_header(self, header):
        from test_terminal_handlers import TerminalHandlers

        TerminalHandlers.write_handler_header(self, header)

    def test_one_failed_has_installed_source_and_verified_bundle_parity_without_masking_failure(self):
        from test_terminal_handlers import TerminalHandlers

        TerminalHandlers.enable_handlers(self, one_failed=True)
        source = '''from flow_sdk import DAG,task,compile_definition,run
assert callable(compile_definition) and callable(run)
@task(output_name='answer')
def produce():
    raise ValueError('ordinary failed parent remains native FAILED')
@task(output_name='total',trigger_rule='one_failed')
def consume():
    import flow_sdk
    assert flow_sdk.__file__.startswith('bundle:')
    assert consume.trigger_rule == 'one_failed'
    return 8
with DAG('sdk_package') as workflow:
    produce() >> consume()
'''
        self.check_package_transport(source, expected=5, failed_parent=True)

    def check_early_completion_package_transport(self, rule):
        from test_terminal_handlers import TerminalHandlers

        TerminalHandlers.enable_handlers(self, early_completion=True)
        source = '''from flow_sdk import DAG,task,compile_definition,run
assert callable(compile_definition) and callable(run)
@task(output_name='answer')
def produce():return 7
@task(output_name='total',trigger_rule=RULE)
def consume():
    import flow_sdk
    assert flow_sdk.__file__.startswith('bundle:')
    assert consume.trigger_rule == RULE
    return 8
with DAG('sdk_package') as workflow:
    produce() >> consume()
'''.replace('RULE', repr(rule))
        self.check_package_transport(source)

    def test_one_success_has_installed_source_and_verified_bundle_parity(self):
        self.check_early_completion_package_transport('one_success')

    def test_one_done_has_installed_source_and_verified_bundle_parity(self):
        self.check_early_completion_package_transport('one_done')

    def check_package_transport(self, source, expected=0, failed_parent=False):
        data = self.run_source(source, expected=expected)['data']
        if failed_parent:
            self.assertEqual(data['workflow']['execution'], 'FAILED')
            self.assertEqual(data['workflow']['tasks']['produce']['execution'], 'FAILED')
            self.assertEqual(data['workflow']['tasks']['consume']['execution'], 'SUCCEEDED')
        self.assertEqual(data['workflow']['tasks']['consume']['outputs']['total']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        with database(self.workspace/'metadata.sqlite') as connection:
            environments=[json.loads(row[0]) for row in connection.execute("SELECT canonical_body FROM records WHERE domain='environment'")]
            admissions=[json.loads(row[0]) for row in connection.execute('SELECT body FROM runtime_admissions')]
            definition=json.loads(connection.execute("SELECT canonical_body FROM records WHERE domain='definition'").fetchone()[0])
        self.assertEqual(len(environments),1)
        dependencies=environments[0]['dependency_files']
        package=[item for item in dependencies if item['path']=='builtin:flow_sdk/bundle-v1']
        self.assertEqual(len(package),1)
        self.assertGreater(int(package[0]['size_bytes']),16384)
        self.assertTrue(all(item['context']['sdk_bundle_digest']==package[0]['digest'] for item in admissions))
        task=definition['tasks'][0]
        context=dict(module_name='rustflow_captured',implementation_identity=task['implementation']['source_identity'],
            environment_id=task['implementation']['environment_id'],policy_id=task['execution_policy_id'],resources=task['resources'])
        installed_script='''import sys,json,types
sys.path.insert(0,SDK_PATH)
import flow_sdk.authoring as sdk
module=types.ModuleType('rustflow_captured')
sys.modules[module.__name__]=module
exec(compile(SOURCE_TEXT,'installed-parity','exec',dont_inherit=True),module.__dict__)
candidate=sdk.definition_from_module(module,CONTEXT)
candidate['tasks'].sort(key=lambda task:task['path'])
candidate['edges'].sort(key=lambda edge:json.dumps(edge,sort_keys=True))
print(json.dumps(candidate,sort_keys=True))
'''.replace('SDK_PATH',repr(str(ROOT/'python'))).replace('SOURCE_TEXT',repr(self.source.read_text())).replace('CONTEXT',repr(context))
        installed=subprocess.run([sys.executable,'-I','-S','-c',installed_script],capture_output=True,text=True)
        self.assertEqual(installed.returncode,0,installed.stdout+installed.stderr)
        self.assertEqual(json.loads(installed.stdout),definition)
        self.source.unlink()
        replay=subprocess.run([str(self.release_flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'e'*32,'--json'],capture_output=True,text=True,env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(replay.returncode,0,replay.stdout+replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'],data)
        self.observations.append(dict(case=self.id(),package=package[0],source_free_passive_replay=True,
            installed_source_parity=True,installed_wheel_qualified=False,exit_code=replay.returncode))
