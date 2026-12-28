"""Actual portable2 Model positives followed by unconditional native refusal."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

import test_declared_expansion as declared
from source_journey import source_argv
from trusted_builder_fixture import TrustedBuilderFixture
from store_fixtures import database
from current_cli import build_current_example

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target')
from wall_clock_profile import wall_clock_incidental
PROFILE = ROOT / 'profiles/candidates/builder-linux.json'


def setUpModule():
    # The examples the cases invoke by path.
    build_current_example(ROOT, 'flow-store', 'model_control_boundary')


SOURCE = '''from pathlib import Path
import json
from rflow import DAG, task, TaskContext
@task(codec='file', max_bytes=4096)
def rows(*, context: TaskContext):
    Path(TASK_MARKER).write_text('must not execute')
    output = context.output_file()
    with output.open() as stream:
        stream.write(b'')
    return output
@task
def work(chunk):
    Path(TASK_MARKER).write_text('must not execute')
    return chunk
@task(codec='file', max_bytes=4096)
def bridge(values, *, context: TaskContext):
    Path(TASK_MARKER).write_text('must not execute')
    output = context.output_file()
    with output.open() as stream:
        stream.write(b'')
    return output
@task
def next_work(chunk):
    Path(TASK_MARKER).write_text('must not execute')
    return chunk
with DAG('independent_native_fence') as workflow:
    first_rows = rows()
    first = work(chunk=None)
    workflow.keyed_map(first, first_rows, input_names=['chunk'])
SECOND
def build_definition(context):
    payload = workflow.definition(context)
    payload['keyed_expansions']['format_version'] = VERSION
    Path(PAYLOAD).write_text(json.dumps(payload))
    return payload
'''


def semantic_image(workspace):
    with database(workspace / 'metadata.sqlite') as c:
        tables = {name: c.execute('SELECT * FROM ' + name).fetchall()
                  for name in ['workflows', 'runtime_admissions', 'task_completions']}
        tables['records'] = c.execute("SELECT * FROM records WHERE domain IN ('definition','run','plan','attempt','segment','result')").fetchall()
        tables['facts'] = c.execute("SELECT * FROM facts WHERE kind LIKE 'WORKFLOW%' OR kind LIKE 'KEYED%' OR kind IN ('TASK_ADMITTED','TASK_COMPLETED','DEFINITION_REGISTERED')").fetchall()
        tables['projections'] = c.execute("SELECT * FROM read_projection_versions WHERE projection_name LIKE 'workflow%' OR entity_key LIKE 'declared-keyed-role:%'").fetchall()
        image={name: repr(sorted(rows, key=repr)) for name, rows in tables.items()}
        image['header_sha256']=hashlib.sha256((workspace/'format.json').read_bytes()).hexdigest()
        return image


# Model-control oracles, not elapsed time: the workspace and boundary driver
# bind the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py).
@wall_clock_incidental
class NativeModelFence(declared.DeclaredExpansion):
    def setUp(self):
        super().setUp()
        self.enable_declared()
        header=json.loads((self.workspace/'format.json').read_bytes()[5:])
        required=header['record_contracts']['required_contracts']
        self.assertEqual(required['workflow-declared-keyed-expansions'],1)
        self.assertNotIn('workflow-declared-expansion-generations',required)
        self.payload_path = self.root / 'portable-payload.json'
        self.case_records = []
        def preserve():
            folder = ROOT / 'target' / 'model-control-fixtures' / (self._testMethodName + '-' + self.root.name)
            folder.parent.mkdir(exist_ok=True)
            shutil.copytree(self.root, folder)
            (folder / 'control-receipt.json').write_text(json.dumps(self.case_records, indent=2) + '\n')
        self.addCleanup(preserve)

    def source_for(self, version, dependent):
        second = '''    more_rows = bridge(first.collect())
    second = next_work(chunk=None)
    workflow.keyed_map(second, more_rows, input_names=['chunk'])''' if dependent else ''
        self.authoring_source(SOURCE.replace('SECOND',second).replace('VERSION',str(version)).replace('PAYLOAD',repr(str(self.payload_path))))
        self.source_digest=hashlib.sha256(self.source.read_bytes()).hexdigest()
        self.case_records.append(dict(source_sha256=self.source_digest,version=version,dependent=dependent))

    def checked_model(self, register=False):
        argv = [str(BUILD / 'debug/examples/model_control_boundary'), 'register' if register else 'validate',
                str(self.workspace), str(getattr(self, 'profile', PROFILE)), str(self.payload_path)]
        before=hashlib.sha256(self.payload_path.read_bytes()).hexdigest()
        result = subprocess.run(argv,capture_output=True,text=True)
        after=hashlib.sha256(self.payload_path.read_bytes()).hexdigest()
        self.assertEqual(before,after)
        self.assertEqual(hashlib.sha256(self.source.read_bytes()).hexdigest(),self.source_digest)
        self.case_records.append(dict(argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr,
            payload_sha256=before,payload_post_sha256=after))
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)
        self.assertTrue(data['portable_model_valid'])
        return data

    def construction_fence(self, dependent):
        self.source_for(2,dependent)
        process, ready = TrustedBuilderFixture.paused(self,'before-construction-commit')
        self.assertEqual(ready['state'],'CONSTRUCTION_VALIDATED')
        self.case_records.append(dict(route='NATIVE_MODEL_VALIDATED_BEFORE_COMMIT',ready=ready))
        model = self.checked_model()
        self.assertEqual(len(model['portable_cohorts']),2 if dependent else 1)
        before = semantic_image(self.workspace)
        stdout,stderr=process.communicate('release\n')
        self.case_records.append(dict(route='commit_construction',exit_code=process.returncode,stdout=stdout,stderr=stderr))
        self.assertNotEqual(process.returncode,0)
        self.assertEqual(stderr.strip(),'UNSUPPORTED_STORE_CONTRACT')
        after=semantic_image(self.workspace)
        self.assertEqual(before,after)
        self.case_records.append(dict(scope='SEMANTIC_PUBLICATION_NOT_WHOLE_SQL',before=before,after=after))
        self.assertFalse(self.task_marker.exists())
        before=semantic_image(self.workspace)
        registered=self.checked_model(register=True)
        self.assertEqual(registered['store_error'],'UNSUPPORTED_STORE_CONTRACT')
        after=semantic_image(self.workspace)
        self.assertEqual(after,before)
        self.case_records.append(dict(route='REGISTER_DEFINITION',scope='SEMANTIC_PUBLICATION_NOT_WHOLE_SQL',before=before,after=after))
        self.passed=True

    def test_valid_single_format2_template_cannot_fall_into_old_batch(self):
        self.construction_fence(False)

    def test_valid_two_generation_bridge_refuses_construction_and_registration(self):
        self.construction_fence(True)

    def test_public_source_compile_reaches_store_fence_with_portable_model_positive(self):
        self.source_for(2,True)
        before=semantic_image(self.workspace)
        argv=source_argv(self,operation='compile',intent='command:r128:'+'e'*32)
        result=subprocess.run(argv,capture_output=True,text=True)
        self.case_records.append(dict(route='PUBLIC_SOURCE_COMPILE',argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        self.assertEqual(result.returncode,3,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'UNSUPPORTED_STORE_CONTRACT')
        model=self.checked_model()
        self.assertEqual(len(model['portable_cohorts']),2)
        after=semantic_image(self.workspace)
        self.assertEqual(after,before)
        self.case_records.append(dict(route='PUBLIC_SOURCE_COMPILE',scope='SEMANTIC_PUBLICATION_NOT_WHOLE_SQL',before=before,after=after))
        self.assertFalse(self.task_marker.exists())
        self.passed=True

    def test_format1_single_family_same_native_setup_constructs_and_registers(self):
        self.source_for(1,False)
        result=self.call()
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        model=self.checked_model(register=True)
        self.assertIsNone(model['store_error'])
        self.assertEqual(model['definition']['payload']['keyed_expansions']['format_version'],1)
        self.assertFalse(self.task_marker.exists())
        self.passed=True


if __name__=='__main__':
    (ROOT/'target').mkdir(exist_ok=True)
    suite=unittest.TestSuite(NativeModelFence(name) for name in [
        'test_valid_single_format2_template_cannot_fall_into_old_batch',
        'test_valid_two_generation_bridge_refuses_construction_and_registration',
        'test_public_source_compile_reaches_store_fence_with_portable_model_positive',
        'test_format1_single_family_same_native_setup_constructs_and_registers'])
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
