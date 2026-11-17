"""Blueprint declaration rollback and actual captured native construction."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import DAG
from flow_sdk.authoring import AuthoringError
from flow_sdk.blueprint import Registry
from flow_sdk.prepare import prepare, prepare_yaml
import test_source_cli as native
from test_environment_store import content_id


def manifests(digest):
    implementation = dict(module="tasks", callable="inc", source_digest=digest)
    tasks = []
    for index in range(4):
        name = "inc" if index == 0 else "inc_" + str(index + 1)
        previous = "inc" if index == 1 else "inc_" + str(index)
        tasks.append(dict(id=name, implementation=implementation,
            bindings={"x": {"config": "seed"} if index == 0 else {"output": [previous, "result"]}}))
    base = dict(namespace="local", name="four", version="v1", interface_version=1,
        documentation="Four independently addressable ordinary tasks.",
        config_schema={"type":"object","properties":{"seed":{"type":"integer"}},"required":["seed"],"additionalProperties":False},
        inputs=[], outputs=["result"], construction_inputs=[],
        validators=[dict(module="tasks", callable="valid", source_digest=digest)],
        builder=dict(kind="declarative", tasks=tasks, outputs={"result":{"output":["inc_4","result"]}}))
    python = copy.deepcopy(base)
    python["name"] = "python_four"
    python["builder"] = dict(kind="python", implementation=dict(module="tasks", callable="build", source_digest=digest))
    return [base, python]


class RegistryControls(unittest.TestCase):
    def test_static_inspection_never_imports_and_never_claims_validation(self):
        registry = Registry(manifests("sha256:" + "1" * 64))
        with patch("importlib.import_module", side_effect=AssertionError("import canary")):
            report = registry.inspect("local.python_four@v1")
        self.assertEqual(report["builder"], "NOT_RUN")
        self.assertEqual(report["custom_validators"][0]["status"], "NOT_RUN")
        report["manifest"]["name"] = "changed"
        self.assertEqual(registry.inspect("local.python_four@v1")["manifest"]["name"], "python_four")

    def test_registration_collision_is_atomic_in_both_orders(self):
        first = manifests("sha256:" + "1" * 64)[0]
        second = copy.deepcopy(first)
        second["documentation"] = "different"
        errors = []
        for candidates in ([first, second], [second, first]):
            registry = Registry()
            with self.assertRaises(AuthoringError) as caught:
                registry.register(candidates)
            errors.append(str(caught.exception))
            self.assertEqual(registry._manifests, {})
        self.assertEqual(errors[0], errors[1])

    def test_denied_trust_does_not_import_or_mutate_graph(self):
        registry = Registry(manifests("sha256:" + "1" * 64))
        with DAG("denied") as graph:
            before = {name: copy.copy(value) if type(value) in (dict, list, set) else value for name, value in graph.__dict__.items()}
            with patch("importlib.import_module", side_effect=AssertionError("import canary")):
                with self.assertRaisesRegex(AuthoringError, "BLUEPRINT_TRUST_REQUIRED"):
                    registry.instantiate("local.four@v1", instance_id="four", config={"seed":1}, inputs={}, construction_inputs={})
            self.assertEqual(graph.__dict__, before)


class NativeBlueprints(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        native.SourceCli.setUpClass.__func__(cls)

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = native.SourceCli.argv(self, operation, intent, trust, interpreter)
        if operation != "inspect":
            args.append("--prepared-project")
        return args
    call = native.SourceCli.call

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="blueprint-", dir=native.ROOT / "target")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.workspace = self.root / "workspace"
        self.source = self.root / "prepared.py"
        self.marker = self.root / "body"
        # Existing prepared-project fixture profile, unchanged numeric values.
        profile = json.loads(native.PROFILE.read_text())
        profile.pop("profile_id")
        profile["limits"]["source_bytes"] = "131072"
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / "prepared-profile.json"
        self.profile.write_text(json.dumps(profile))
        initialized = subprocess.run([str(self.flow), "init", "--workspace", str(self.workspace),
            "--profile", str(self.profile), "--candidate-profile", "--intent", "command:r128:" + "a" * 32, "--json"],
            capture_output=True, text=True)
        self.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
        self.tasks = self.root / "tasks.py"
        self.tasks.write_text("from flow_sdk import task\nfrom pathlib import Path\n"
            "@task\ndef inc(x):\n    Path(" + repr(str(self.marker)) + ").open('a').write('task\\n')\n    return x + 1\n"
            "def valid(config, inputs):\n    return config['seed'] >= 0\n"
            "def build(config, inputs, construction_inputs):\n    value = config['seed']\n    for _ in range(4):\n        value = inc(value)\n    return {'result': value}\n")
        digest = "sha256:" + hashlib.sha256(self.tasks.read_bytes()).hexdigest()
        self.registry = self.root / "registry.json"
        self.registry.write_text(json.dumps(manifests(digest)))

    def prepare(self, form="four", seed=1, yaml=False):
        if yaml:
            source = self.root / "workflow.yaml"
            source.write_text("schema_version: 1\ndag_id: example\nproducers: {}\nblueprints:\n  component:\n"
                f"    component: local.{form}@v1\n    config: {{seed: {seed}}}\n    inputs: {{}}\n    construction_inputs: {{}}\n")
            prepare_yaml(source, [("tasks", self.tasks)], [], self.source, native_executable=self.flow,
                profile=self.profile, candidate_profile=True, blueprint_registry=self.registry)
        else:
            entry = self.root / "entry.py"
            entry.write_text("from flow_sdk import DAG\nfrom flow_sdk.blueprint import Registry\n"
                "with DAG('example') as workflow:\n"
                f"    Registry.captured().instantiate('local.{form}@v1', instance_id='component', config={{'seed': {seed}}}, inputs={{}}, construction_inputs={{}})\n")
            prepare(entry, [("tasks", self.tasks)], [], self.source, blueprint_registry=self.registry)

    def test_python_declarative_native_compile_and_cold_inspect(self):
        self.prepare()
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())
        self.assertIn("blueprint_provenance", result.stdout)
        self.assertIn("component/inc_4", result.stdout)
        self.source.unlink()
        self.tasks.unlink()
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(result.stdout)["data"], json.loads(inspected.stdout)["data"])

    def test_yaml_python_builder_native_compile(self):
        self.prepare("python_four", yaml=True)
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())
        self.assertIn("blueprint_provenance", result.stdout)
        self.assertIn("component/inc_4", result.stdout)

    def test_failed_required_validator_blocks_native_execution(self):
        self.prepare(seed=-1)
        result = self.call()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("BLUEPRINT_REQUIRED_VALIDATION_BLOCKED", result.stdout + result.stderr)
        self.assertFalse(self.marker.exists())


if __name__ == "__main__":
    unittest.main()
