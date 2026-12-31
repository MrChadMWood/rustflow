"""Workspace setup and native builder/task command transport for Python tests."""
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile

from current_cli import build_current_cli, build_current_example
from store_fixtures import database
from wall_clock_profile import is_wall_clock_incidental, write_wall_clock_profile

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / 'profiles/candidates/builder-linux.json'


def write_builder_observations(observations):
    destination = os.environ.get('RUSTFLOW_BUILDER_EVIDENCE')
    if destination:
        path = Path(destination)
        if not path.resolve().is_relative_to(ROOT / 'target'):
            raise AssertionError('Evidence path')
        with path.open('x') as stream:
            json.dump({'scope': 'TRUSTED_BUILDER_CANDIDATE', 'observations': observations}, stream, indent=2)
            stream.write('\n')


class TrustedBuilderFixture:
    """Fixture methods only; concrete TestCases own their assertions."""

    @classmethod
    def setUpClass(cls):
        cls.observations = []
        cls.flow = build_current_cli(ROOT)
        for attribute, package, example in (
            ('driver', 'flow-runtime', 'trusted_builder'),
            ('gate', 'flow-runtime', 'gated_command'),
            ('source_inspector', 'flow-store', 'source_capture'),
            ('task_driver', 'flow-runtime', 'task_context'),
            ('sibling_driver', 'flow-runtime', 'sibling_workers'),
            ('policy_driver', 'flow-store', 'execution_policy'),
            ('bootstrap_driver', 'flow-runtime', 'python_bootstrap'),
        ):
            setattr(cls, attribute, build_current_example(ROOT, package, example, release=True))

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='trusted-builder-',dir=os.environ.get('FLOW_NATIVE_TEST_FIXTURE_ROOT', ROOT/'target')); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name); self.workspace = self.root/'workspace'
        self.profile=getattr(self, 'profile_path', PROFILE)
        if is_wall_clock_incidental(self):
            self.profile=write_wall_clock_profile(self.profile, self.root/'wall-clock-profile.json')
        self.source = self.root/'builder.py'; self.input = self.root/'input.json'
        self.import_marker = self.root/'imported'; self.task_marker = self.root/'task-ran'
        initialized = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        self.source.write_text(self.builder_source())
        description=subprocess.run([str(self.policy_driver),'describe-capture',str(self.workspace),str(self.profile),
            'command:r128:'+'0'*32,str(self.input)],capture_output=True,text=True)
        self.assertEqual(description.returncode,0,description.stderr)
        capture_policy_id=json.loads(description.stdout)['record_id']
        self.input.write_text(json.dumps({'interpreter':sys.executable,'source_path':str(self.source),'cwd':str(self.root),
            'capture_policy_id':capture_policy_id}))

    def builder_source(self, extra=''):
        return f'''from pathlib import Path
Path({str(self.import_marker)!r}).write_text("imported")
{extra}
def run(context):
    Path({str(self.task_marker)!r}).write_text("task body")
def build_definition(c):
    task = dict(path="task", implementation=dict(kind="python",module=c["module_name"],qualname="run",source_identity=c["implementation_identity"],environment_id=c["environment_id"]),
        bindings={{}},outputs=[dict(name="result",optional=False,codec="json",codec_version="1",schema_id=None,managed=True)],control_rule="all_success",
        effect_contract=dict(kind="OPAQUE",adapter_id=None,scope_id=None,dedup_contract_id=None),
        dependency_contract=dict(mode="OPAQUE_NONCACHEABLE",code_ids=[c["implementation_identity"]],environment_id=c["environment_id"],context_fields=[],scope_observation_ids=[]),
        configuration={{"tag":"map","entries":{{}}}},execution_policy_id=c["policy_id"],resources=c["resources"],mapping_id=None,partition_policy_id=None,branch_contract_id=None,continuation_contract_id=None,required_validator_ids=[])
    return dict(dag_id="built",tasks=[task],edges=[],component_lock_ids=[],construction_observation_ids=[],parameters={{"tag":"map","entries":{{}}}},schedule_id=None,partition_policy_ids=[],required_outputs=[],operational_policy_id=c["policy_id"])
'''

    def argv(self, mode, trust=True):
        args = [str(self.driver),mode,str(self.workspace),str(self.profile),str(self.input)]
        return args+(['--trust-project'] if trust else [])

    def call(self, mode='build', trust=True, hold_owner_clock=False):
        # A setup build (hold_owner_clock) is not an elapsed-time oracle: its
        # driver holds the owner and reader clock, so its compile approval
        # cannot pass the candidate's owner lifetime on a loaded host
        # (APPROVAL_EXPIRED). A build that is itself the subject never holds it.
        env = dict(os.environ, TRUSTED_BUILDER_HOLD_OWNER_CLOCK='1') if hold_owner_clock else None
        result = subprocess.run(self.argv(mode,trust),capture_output=True,text=True,env=env)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def paused(self, mode):
        process = subprocess.Popen(self.argv(mode),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
            self.observations.append({'case':self.id(),'owner_pid':process.pid,'returncode':process.returncode})
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line = process.stdout.readline(); self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        ready = json.loads(line); self.observations.append({'case':self.id(),'ready':ready})
        return process,ready

    def authoring_source(self,source=None):
        text=(ROOT/'tests/fixtures/minimal/two_tasks.py').read_text() if source is None else source
        self.source.write_text('TASK_MARKER='+repr(str(self.task_marker))+'\n'+text)

    def task_command(self, receipt, task='task'):
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            workspace,incarnation = connection.execute('SELECT workspace_id,incarnation FROM workspace_header').fetchone()
        return {'schema_version':1,'command_id':'command:r128:'+'9'*32,'workspace':workspace,'operation':'run',
            'arguments':{'construction_id':receipt['intent_id'],'construction_request_digest':receipt['request_digest'],'task_path':task},
            'profile_id':json.loads(self.profile.read_text())['profile_id'],'trust_grants':[],'expected_incarnation':incarnation}

    def runtime_task_setup(self, source=None):
        if source is not None:
            self.source.write_text(source)
        built = self.call(hold_owner_clock=True)
        self.assertEqual(built.returncode, 0, built.stderr)
        receipt = json.loads(built.stdout)['receipt']
        self.import_marker.unlink(missing_ok=True)
        return self.task_command(receipt)

    def task_context(self, command, mode='review', interpreter=None):
        path = self.root/'task-command.json'
        path.write_text(json.dumps({'command':command,'interpreter':interpreter or sys.executable}))
        result = subprocess.run([str(self.task_driver),mode,str(self.workspace),str(self.profile),str(path)],capture_output=True,text=True)
        self.observations.append({'case':self.id(),'event':'task_context_review','exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def runtime_task_pause(self, command, mode,restore_signals=True):
        path=self.root/'task-run.json'; path.write_text(json.dumps({'command':command,'interpreter':sys.executable}))
        process=subprocess.Popen([str(self.task_driver),mode,str(self.workspace),str(getattr(self,"profile",PROFILE)),str(path)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,restore_signals=restore_signals)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line=process.stdout.readline(); self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        ready=json.loads(line); self.observations.append({'case':self.id(),'event':'runtime_task_boundary','ready':ready})
        return process,ready
