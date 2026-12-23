"""RF-A11: explicit provider lowering/inspection and reserved-name nonauthority."""

import copy
import hashlib
import json
import os
from pathlib import Path
import unittest

import test_asset_authoring as prepared
import test_http_version_driver as http
import test_secret_worker as private
import test_source_cli as fixture
from source_journey import build_journey_cli, call_source, setup_workspace, source_argv
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = fixture.ROOT
BRIDGE = ROOT / "tests/fixtures/authoring/provider_graph_parity.py"


# Proves provider graph parity and artifact inspection, not elapsed time, so each workspace binds
# its profile with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class ProviderFrontendMechanism(unittest.TestCase):
    setUpClass = classmethod(build_journey_cli)
    setUp = setup_workspace
    call = call_source
    prepare = prepared.AssetAuthoring.prepare
    prepare_yaml = prepared.AssetAuthoring.prepare_yaml
    assert_not_persisted = private.SecretWorker.assert_not_persisted
    profile = fixture.PROFILE

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = source_argv(self, operation, intent, trust, interpreter)
        if operation != "inspect" and getattr(self, "prepared", False):
            argv.append("--prepared-project")
        if operation != "inspect" and getattr(self, "provider", False):
            argv += [
                "--resources",
                str(self.resources),
                "--allow-resource",
                "orders_connection",
            ]
        if operation == "run" and getattr(self, "provider", False):
            argv += [
                "--secret-env",
                "credential",
                "account-a",
                "RUSTFLOW_TEST_CREDENTIAL",
            ]
        return argv

    def configure(self):
        http.HttpVersionDriver.setUp(self)
        self.secret = self.credential
        self.environment = dict(os.environ, RUSTFLOW_TEST_CREDENTIAL=self.secret)
        self.provider = True
        self.resources = self.root / "operator-resources.json"
        self.resources.write_text(
            json.dumps(
                dict(
                    schema_version=1,
                    resources=[
                        dict(
                            resource_ref="orders_connection",
                            provider_id="rustflow.http-version.v1",
                            operation="read_version",
                            account_scope="account-a",
                            resource_scope="objects.orders",
                            subject_id="orders",
                            configuration=dict(endpoint=self.endpoint),
                            credential_bindings=dict(
                                credential=dict(
                                    reference_id="credential",
                                    capability_scope="account-a",
                                )
                            ),
                        )
                    ],
                )
            )
        )

    def build(self, language):
        if self.source.name in ("project.rfpy", "yaml.rfpy"):
            self.source.unlink(missing_ok=True)
        modules = {"bridge": BRIDGE.read_text()}
        if language == "python":
            self.prepare(
                "from flow_sdk import DAG\nfrom bridge import observe\nwith DAG('mechanism') as workflow: observe()\n",
                modules,
            )
        else:
            self.prepare_yaml(
                """schema_version: 1
dag_id: mechanism
producers:
  observe:
    callable: bridge.observe
    assets:
      result: {namespace: demo, path: [provider-metrics]}
    scope:
      name: [local]
      account_scope: account-a
      resource_scope: objects.orders
""",
                modules,
            )

    def invoke(self, number, expected):
        result = self.call(intent="command:r128:" + f"{number:032x}")
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        if getattr(self, "provider", False):
            self.assert_not_persisted(result)
        return json.loads(result.stdout)

    def public_descriptor(self, envelope):
        data = envelope["data"]
        tasks = data["workflow"]["tasks"]
        self.assertEqual(set(tasks), {"observe/driver"})
        task = tasks["observe/driver"]
        self.assertTrue(task["completion_committed"])
        self.assertTrue(task["resources_released"])
        self.assertEqual(task["shutdown"], "QUIESCENT")
        resources = data["command"]["arguments"]["driver_resources"]
        selected = [
            item for item in resources if item["resource_ref"] == "orders_connection"
        ]
        self.assertEqual(len(selected), 1)
        descriptor = selected[0]["descriptor"]
        implementation = descriptor["implementation"]
        self.assertEqual(implementation["executor_abi"], "provider-python/1")
        self.assertEqual(
            implementation["artifact_path"], "builtin:rustflow_worker/http_version.py"
        )
        artifact = (
            ROOT / "python" / implementation["artifact_path"].removeprefix("builtin:")
        )
        self.assertEqual(
            implementation["artifact_digest"],
            "sha256:" + hashlib.sha256(artifact.read_bytes()).hexdigest(),
        )
        self.assertEqual(
            str(artifact.stat().st_size), implementation["artifact_size_bytes"]
        )
        provider = (
            (ROOT / "python/rustflow_worker/values.py").read_bytes()
            + b"\n"
            + (ROOT / "python/rustflow_worker/provider_task.py").read_bytes()
        )
        self.assertEqual(
            implementation["executor_digest"],
            "sha256:" + hashlib.sha256(provider).hexdigest(),
        )
        observation = task["provider_observation"]
        for field in ("provider_id", "operation", "contract_id"):
            self.assertEqual(observation[field], descriptor["contract"][field])
        self.assertEqual(
            observation["implementation_id"], implementation["implementation_id"]
        )
        self.assertEqual(observation["resource_ref"], "orders_connection")
        self.assertEqual(
            observation["producer_binding"]["attempt_id"], task["attempt_id"]
        )
        self.assertEqual(observation["external_availability"], "UNVERIFIED")
        self.assertEqual(observation["classification"], "PROVIDER_CLAIM")
        self.assertEqual(observation["reference_strength"], "OPAQUE_PROVIDER_TOKEN")
        self.assertEqual(
            observation["check_authority"], "PROVIDER_REPORTED_NOT_NATIVE_EVIDENCE"
        )
        self.assertEqual(observation["native_required_checks"], "NOT_RUN")
        self.assertFalse(observation["publication_authority"])
        self.assertEqual(task["checks"], "NOT_RUN")
        self.assertEqual(task["publication"], "NOT_PUBLISHED")
        self.observations.append(
            dict(
                case=self.id(),
                public_inspected_descriptor=descriptor,
                public_provider_observation=observation,
                only_actual_terminal_worker=True,
            )
        )
        return descriptor

    def normalized(self, envelope):
        data = envelope["data"]
        with database(self.workspace / "metadata.sqlite") as connection:
            body = json.loads(
                connection.execute(
                    "SELECT body FROM constructions WHERE intent_id=?",
                    (data["definition_ref"]["construction_id"],),
                ).fetchone()[0]
            )
        definition = copy.deepcopy(body["definition"]["payload"])
        self.assertEqual(len(definition["tasks"]), 1)
        task = definition["tasks"][0]
        self.assertEqual(task["path"], "observe/driver")
        self.assertEqual(task["implementation"]["kind"], "provider_operation")
        observation = data["workflow"]["tasks"]["observe/driver"][
            "provider_observation"
        ]
        for field in (
            "provider_id",
            "operation",
            "resource_ref",
            "contract_id",
            "implementation_id",
        ):
            self.assertEqual(task["implementation"][field], observation[field])
        self.assertEqual(
            set(port["name"] for port in task["outputs"]), {"data", "check", "metrics"}
        )
        self.assertEqual(
            task["dependency_contract"]["code_ids"],
            [task["implementation"]["implementation_id"]],
        )
        declaration = definition["assets"][0]
        self.assertEqual(declaration["task_path"], "observe/driver")
        self.assertEqual(declaration["output_name"], "metrics")
        plan = copy.deepcopy(data["workflow"]["plan"]["payload"])
        self.assertEqual(plan["definition_id"], data["definition_ref"]["definition_id"])
        for field in (
            "request_id",
            "source_map_id",
            "expires_policy_id",
        ):
            self.assertIsInstance(plan.pop(field), str)
        report = copy.deepcopy(data["contract_validation"])
        report.pop("definition_id")
        return dict(
            definition=definition,
            plan=plan,
            contracts=data["task_contracts"],
            report=report,
        )

    def test_python_yaml_explicit_provider_graph_matches_and_inspects_actual_artifact(
        self,
    ):
        self.configure()
        normalized = []
        outcomes = []
        for index, language in enumerate(("python", "yaml")):
            self.build(language)
            self.status = 503
            failed = self.invoke(8100 + index * 10, 5)
            self.public_descriptor(failed)
            self.status = 200
            corrected = self.invoke(8101 + index * 10, 0)
            descriptor = self.public_descriptor(corrected)
            normalized.append(self.normalized(corrected))
            task = corrected["data"]["workflow"]["tasks"]["observe/driver"]
            self.assertEqual(
                task["outputs"]["check"]["result"]["payload"]["value"]["entries"][
                    "status"
                ],
                dict(tag="text", value="PASS"),
            )
            self.assertEqual(set(task["outputs"]), {"data", "check", "metrics"})
            self.source.unlink()
            (self.root / "entry.py").unlink(missing_ok=True)
            (self.root / "bridge.py").unlink()
            outcomes.append(
                (
                    language,
                    self.source,
                    8100 + index * 10,
                    failed,
                    corrected,
                    descriptor,
                )
            )
        self.assertEqual(normalized[0], normalized[1])
        self.assertEqual(self.requests, [("/version", True)] * 4)
        self.environment.pop("RUSTFLOW_TEST_CREDENTIAL")
        self.server.shutdown()
        self.thread.join(timeout=3)
        operator_bytes = self.resources.read_bytes()
        self.resources.unlink()
        for language, path, number, failed, corrected, descriptor in outcomes:
            self.source = path
            for intent, original in ((number, failed), (number + 1, corrected)):
                inspected = self.call(
                    "inspect", intent="command:r128:" + f"{intent:032x}"
                )
                self.assertEqual(
                    inspected.returncode, 0, inspected.stdout + inspected.stderr
                )
                envelope = json.loads(inspected.stdout)
                self.assertEqual(envelope["data"], original["data"])
                self.assertEqual(self.public_descriptor(envelope), descriptor)
                self.assert_not_persisted(inspected)
            self.resources.write_bytes(operator_bytes)
            self.assertEqual(self.invoke(number, 5)["data"], failed["data"])
            self.assertEqual(self.invoke(number + 1, 0)["data"], corrected["data"])
            self.resources.unlink()
        self.assertEqual(len(self.requests), 4)
        self.provider = False
        self.prepared = False
        self.source = self.root / "following.py"
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef following(): return 9\nwith DAG('following') as workflow: following()\n"
        )
        self.invoke(8120, 0)

    def test_reserved_module_and_callable_names_remain_ordinary_without_provider_authority(
        self,
    ):
        self.prepare(
            "from flow_sdk import DAG\nfrom rustflow_builtin import http_version\nwith DAG('reserved') as workflow: http_version()\n",
            {
                "rustflow_builtin": "from flow_sdk import task\n@task\ndef http_version(): return 73\n"
            },
        )
        result = self.invoke(8130, 0)
        data = result["data"]
        task = data["workflow"]["tasks"]["http_version"]
        self.assertEqual(
            task["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="73"),
        )
        self.assertIsNone(task["provider_observation"])
        self.assertNotIn("driver_resources", data["command"]["arguments"])
        with database(self.workspace / "metadata.sqlite") as connection:
            admission = json.loads(
                connection.execute(
                    "SELECT body FROM runtime_admissions WHERE command_id=?",
                    (task["command_id"],),
                ).fetchone()[0]
            )
            construction = json.loads(
                connection.execute(
                    "SELECT body FROM constructions WHERE intent_id=?",
                    (data["definition_ref"]["construction_id"],),
                ).fetchone()[0]
            )
            environment = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (admission["context"]["environment_id"],),
                ).fetchone()[0]
            )
        implementation = construction["definition"]["payload"]["tasks"][0][
            "implementation"
        ]
        self.assertEqual(implementation["kind"], "python")
        self.assertEqual(implementation["module"], "rustflow_builtin")
        self.assertEqual(implementation["qualname"], "http_version.__wrapped__")
        self.assertIsNone(admission["context"]["driver_authorization"])
        executor = [
            item
            for item in environment["dependency_files"]
            if item["path"] == "builtin:rustflow_worker/task.py"
        ]
        self.assertEqual(len(executor), 1)
        raw = (
            (ROOT / "python/rustflow_worker/values.py").read_bytes()
            + b"\n"
            + (ROOT / "python/rustflow_worker/task.py").read_bytes()
        )
        self.assertEqual(
            executor[0]["digest"], "sha256:" + hashlib.sha256(raw).hexdigest()
        )
        self.source.unlink()
        (self.root / "entry.py").unlink()
        (self.root / "rustflow_builtin.py").unlink()
        inspected = self.call("inspect", intent="command:r128:" + f"{8130:032x}")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], data)
        self.assertEqual(self.invoke(8130, 0)["data"], data)
        self.observations.append(
            dict(
                case=self.id(),
                reserved_names_grant_no_authority=True,
                ordinary_executor=executor[0]["digest"],
                native_implementation=implementation,
            )
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_PROVIDER_FRONTEND_MECHANISM_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="RF_A11_PROVIDER_FRONTEND_MECHANISM",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
