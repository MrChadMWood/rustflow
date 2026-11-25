"""Author integration probes: real preparation, never generation execution."""

import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from flow_sdk import DAG, definition_from_manifest
from flow_sdk.prepare import prepare, prepare_yaml

import test_declared_expansion as declared
import test_model_control_fence as fence
import test_python_file_workflow as files
import test_source_cli as source_cli
from store_fixtures import database

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / os.environ.get("CARGO_TARGET_DIR", "target")
PROFILE = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
MODULE = """from flow_sdk import task, TaskContext
@task(codec='file', max_bytes=1024)
def a_rows(*, context: TaskContext):
    raise AssertionError('task body must not execute')
@task
def b_work(chunk):
    raise AssertionError('task body must not execute')
@task(codec='file', max_bytes=1024)
def c_bridge(values, *, context: TaskContext):
    raise AssertionError('task body must not execute')
@task
def d_next(chunk):
    raise AssertionError('task body must not execute')
"""


def yaml_source(version, dependent=True):
    bridge = """  c_bridge:
    callable: gen_parity_tasks.c_bridge
    inputs:
      values: {task: b_work, output: result, collection: true}
  d_next:
    callable: gen_parity_tasks.d_next
    inputs:
      chunk: {literal: null}
""" if dependent else ""
    second = """    - task_path: d_next
      producer: {task_path: c_bridge, output_name: result}
      input_names: [chunk]
""" if dependent else ""
    return """schema_version: 1
dag_id: parity
producers:
  a_rows:
    callable: gen_parity_tasks.a_rows
  b_work:
    callable: gen_parity_tasks.b_work
    inputs:
      chunk: {literal: null}
""" + bridge + f"""keyed_expansions:
  format_version: {version}
  templates:
    - task_path: b_work
      producer: {{task_path: a_rows, output_name: result}}
      input_names: [chunk]
""" + second


class GenerationAuthoringParity(unittest.TestCase):
    enable_keyed_capabilities = files.FileWorkflow.enable_keyed_capabilities
    enable_declared = declared.DeclaredExpansion.enable_declared

    def setUp(self):
        directory = Path(os.environ["GENERATION_PARITY_FIXTURES"])
        directory.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix=self._testMethodName + "-", dir=directory))
        self.workspace = self.root / "workspace"
        self.flow = BUILD / "debug/flow"
        self.profile = PROFILE
        self.initialize_workspace()
        self.enable_declared()
        self.module = self.root / "gen_parity_tasks.py"
        self.module.write_text(MODULE)

    def initialize_workspace(self):
        initialized = subprocess.run([
            str(self.flow), "init", "--workspace", str(self.workspace),
            "--profile", str(self.profile), "--candidate-profile",
            "--intent", "command:r128:" + "a" * 32, "--json",
        ], capture_output=True, text=True, timeout=30)
        self.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)

    def native_report(self, version, dependent=True):
        path = self.root / f"workflow-{version}.yaml"
        path.write_text(yaml_source(version, dependent))
        result = subprocess.run([
            str(self.flow), "validate-yaml", str(path), "--asset-workflow",
            "--profile", str(self.profile), "--candidate-profile", "--json",
        ], capture_output=True, text=True, timeout=30)
        (self.root / f"report-{version}.json").write_text(result.stdout)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        report = json.loads(result.stdout)["data"]
        self.assertIs(report["execution_authorized"], False)
        self.assertIs(report["apply_authorized"], False)
        self.assertEqual(report["manifest"]["keyed_expansions"]["format_version"], version)
        return path, report

    def prepared_yaml(self, version, dependent=True):
        path, report = self.native_report(version, dependent)
        self.source = self.root / f"yaml-{version}.rfpy"
        prepare_yaml(path, [("gen_parity_tasks", self.module)], [], self.source,
                     native_executable=self.flow, profile=self.profile, candidate_profile=True)
        return report

    def compile_source(self):
        argv = source_cli.SourceCli.argv(self, operation="compile") + ["--prepared-project"]
        result = subprocess.run(argv, capture_output=True, text=True, timeout=40)
        (self.root / "compile-result.json").write_text(json.dumps(dict(
            argv=argv, exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr,
        ), indent=2))
        return result

    def test_original_builder_byte_cap_refuses_before_source_started(self):
        self.prepared_yaml(2)
        original_bytes = self.source.read_bytes()
        original_hash = hashlib.sha256(original_bytes).hexdigest()
        self.assertEqual(len(original_bytes), 4280)
        self.assertGreater(len(original_bytes), 4096)
        self.workspace = self.root / "original-builder-workspace"
        self.profile = ROOT / "profiles/candidates/builder-linux.json"
        self.initialize_workspace()
        before = fence.semantic_image(self.workspace)
        result = self.compile_source()
        self.assertEqual(result.returncode, 8, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "RESOURCE_LIMIT")
        after = fence.semantic_image(self.workspace)
        self.assertEqual(before, after)
        self.assertEqual(self.source.read_bytes(), original_bytes)
        self.assertEqual(hashlib.sha256(self.source.read_bytes()).hexdigest(), original_hash)
        with database(self.workspace / "metadata.sqlite") as connection:
            facts = connection.execute("SELECT sequence, kind FROM facts ORDER BY sequence").fetchall()
            self.assertEqual(facts, [(1, "WORKSPACE_INITIALIZED"),
                                     (2, "GENESIS_ACCEPTED"), (3, "OWNER_ACQUIRED")])
            for table in ("source_commands", "source_capture_intents", "constructions",
                          "workflows", "runtime_admissions", "task_completions"):
                self.assertEqual(connection.execute("SELECT count(*) FROM " + table).fetchone()[0], 0)
            self.assertEqual(connection.execute(
                "SELECT count(*) FROM records WHERE domain IN ('definition','run','plan','attempt','segment','result')"
            ).fetchone()[0], 0)
        (self.root / "original-byte-cap-control.json").write_text(json.dumps(dict(
            source_bytes=len(original_bytes), source_sha256=original_hash,
            source_after_sha256=hashlib.sha256(self.source.read_bytes()).hexdigest(),
            capture_cap=4096, bounded_read_limit=4097, facts=facts,
            before=before, after=after, native_exit=result.returncode,
            native_error=json.loads(result.stdout)["error"]["code"],
        ), indent=2))

    def assert_native_two_denied(self):
        before = fence.semantic_image(self.workspace)
        result = self.compile_source()
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT")
        after = fence.semantic_image(self.workspace)
        self.assertEqual(before, after)
        (self.root / "semantic-images.json").write_text(json.dumps(dict(before=before, after=after), indent=2))

    def test_actual_prepared_yaml_two_reaches_native_store_refusal(self):
        self.prepared_yaml(2)
        self.assert_native_two_denied()

    def test_actual_prepared_python_two_reaches_native_store_refusal(self):
        entry = self.root / "entry.py"
        entry.write_text("""from flow_sdk import DAG
from gen_parity_tasks import a_rows, b_work, c_bridge, d_next
with DAG('parity', keyed_expansions_version=2) as workflow:
    a = a_rows()
    b = b_work(chunk=None)
    workflow.keyed_map(b, a, input_names=['chunk'])
    c = c_bridge(b.collect())
    d = d_next(chunk=None)
    workflow.keyed_map(d, c, input_names=['chunk'])
""")
        self.source = self.root / "python.rfpy"
        prepare(entry, [("gen_parity_tasks", self.module)], [], self.source)
        self.assert_native_two_denied()

    def test_neighbor_prepared_yaml_one_compiles_without_task_execution(self):
        self.prepared_yaml(1, dependent=False)
        result = self.compile_source()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(json.loads(result.stdout)["data"]["definition_ref"]["definition_id"].startswith("definition:sha256:"))

    def test_complete_python_yaml_proposals_and_actual_returned_isolation(self):
        spec = importlib.util.spec_from_file_location("gen_parity_tasks", self.module)
        module = importlib.util.module_from_spec(spec)
        previous = sys.modules.get("gen_parity_tasks")
        sys.modules["gen_parity_tasks"] = module
        self.addCleanup(lambda: sys.modules.pop("gen_parity_tasks", None) if previous is None else sys.modules.__setitem__("gen_parity_tasks", previous))
        spec.loader.exec_module(module)
        context = dict(module_name="gen_parity_tasks", prepared_modules=["gen_parity_tasks"],
                       environment_id="environment:test", implementation_identity="source:test",
                       policy_id="policy:test", resources={})
        for version in (1, 2):
            _, report = self.native_report(version)
            graph = DAG("parity", keyed_expansions_version=version)
            with graph:
                a = module.a_rows()
                b = module.b_work(chunk=None)
                graph.keyed_map(b, a, input_names=["chunk"])
                c = module.c_bridge(b.collect())
                d = module.d_next(chunk=None)
                graph.keyed_map(d, c, input_names=["chunk"])
            actual = graph.definition(context)
            expected = copy.deepcopy(actual)
            self.assertEqual(definition_from_manifest(report["manifest"], context), expected)
            (self.root / f"proposal-{version}.json").write_text(json.dumps(expected, sort_keys=True))
            actual["keyed_expansions"]["templates"].clear()
            actual["tasks"][0]["outputs"].clear()
            actual["tasks"][1]["bindings"]["chunk"]["value"] = {"tag": "text", "value": "mutated"}
            self.assertEqual(graph.definition(context), expected)


if __name__ == "__main__":
    unittest.main()
