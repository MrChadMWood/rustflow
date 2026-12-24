"""RF-A10: distinct ordinary HTTP and SQL clients through the generic engine."""

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import unittest

import test_asset_authoring as prepared
import test_http_version_driver as http
import test_secret_worker as private
import test_source_cli as fixture
from source_journey import build_journey_cli, call_source, setup_workspace, source_argv
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = fixture.ROOT
MODULE = ROOT / "tests/fixtures/authoring/ordinary_external_operations.py"


# Its oracle is not elapsed time: setup_workspace
# binds the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class OrdinaryExternalOperations(unittest.TestCase):
    setUpClass = classmethod(build_journey_cli)
    setUp = setup_workspace
    call = call_source
    prepare = prepared.AssetAuthoring.prepare
    assert_not_persisted = private.SecretWorker.assert_not_persisted
    profile = fixture.PROFILE

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = source_argv(self, operation, intent, trust, interpreter)
        if operation != "inspect" and getattr(self, "prepared", False):
            argv.append("--prepared-project")
        if operation == "run" and getattr(self, "credentialed", False):
            for grant in self.grants:
                argv += ["--secret-env", *grant]
            if getattr(self, "trusted_results", True):
                argv.append("--trusted-python-results")
        return argv

    def build(self, operation, **arguments):
        if self.source.name == "project.rfpy":
            self.source.unlink(missing_ok=True)
        invocation = ", ".join(f"{name}={value!r}" for name, value in arguments.items())
        if operation == "http_rows":
            invocation += ", credential=secret_ref('credential','account-a')"
        entry = (
            "from flow_sdk import DAG,secret_ref\n"
            f"from operations import {operation}\n"
            f"with DAG('ordinary-external') as workflow: {operation}({invocation})\n"
        )
        self.prepare(entry, {"operations": MODULE.read_text()})

    def invoke(self, number, expected):
        result = self.call(intent="command:r128:" + f"{number:032x}")
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        if getattr(self, "credentialed", False):
            self.assert_not_persisted(result)
        return result, json.loads(result.stdout)

    def generic_authority(self, envelope, operation, expected_value=None):
        receipt = envelope["data"]["workflow"]["tasks"][operation]
        self.assertEqual(receipt["shutdown"], "QUIESCENT")
        self.assertTrue(receipt["completion_committed"])
        self.assertTrue(receipt["resources_released"])
        self.assertEqual(receipt["external_effects"], "NOT_RECONCILED")
        self.assertIsNone(receipt["provider_observation"])
        if expected_value is not None:
            self.assertEqual(
                receipt["outputs"]["result"]["result"]["payload"]["value"],
                dict(tag="int", decimal=str(expected_value)),
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            admission = json.loads(
                connection.execute(
                    "SELECT body FROM runtime_admissions WHERE command_id=?",
                    (receipt["command_id"],),
                ).fetchone()[0]
            )
            definition = json.loads(
                connection.execute(
                    "SELECT body FROM constructions WHERE intent_id=?",
                    (envelope["data"]["definition_ref"]["construction_id"],),
                ).fetchone()[0]
            )["definition"]
            environment = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (admission["context"]["environment_id"],),
                ).fetchone()[0]
            )
        implementation = definition["payload"]["tasks"][0]["implementation"]
        self.assertEqual(implementation["kind"], "python")
        self.assertEqual(implementation["module"], "operations")
        self.assertEqual(implementation["qualname"], operation + ".__wrapped__")
        self.assertIsNone(admission["context"]["driver_authorization"])
        self.assertEqual(admission["context"]["callable"]["module"], "operations")
        expected_executor = hashlib.sha256(
            (ROOT / "python/rustflow_worker/values.py").read_bytes()
            + b"\n"
            + (ROOT / "python/rustflow_worker/task.py").read_bytes()
        ).hexdigest()
        executors = [
            item
            for item in environment["dependency_files"]
            if item["path"] == "builtin:rustflow_worker/task.py"
        ]
        self.assertEqual(len(executors), 1)
        executor_digest = executors[0]["digest"]
        self.assertEqual(executor_digest, "sha256:" + expected_executor)
        provider_executor = hashlib.sha256(
            (ROOT / "python/rustflow_worker/values.py").read_bytes()
            + b"\n"
            + (ROOT / "python/rustflow_worker/provider_task.py").read_bytes()
        ).hexdigest()
        self.assertNotEqual(executor_digest, "sha256:" + provider_executor)
        self.assertEqual(
            envelope["data"]["task_contracts"][operation]["reuse_eligibility"],
            "NONCACHEABLE",
        )
        self.observations.append(
            dict(
                case=self.id(),
                operation=operation,
                implementation=implementation,
                effective_executor_digest=executor_digest,
                worker_components_sha256=expected_executor,
                native_process=receipt["process_receipt"],
                native_result=receipt["outputs"].get("result"),
                external_inputs="UNVERSIONED_MUTABLE_LOCATION_LITERALS",
                native_external_snapshot_claim=False,
            )
        )
        return receipt

    def replay(self, number, original, expected):
        inspected = self.call("inspect", intent="command:r128:" + f"{number:032x}")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], original["data"])
        repeated, envelope = self.invoke(number, expected)
        self.assertEqual(envelope["data"], original["data"])
        return repeated

    def following(self, number):
        self.credentialed = False
        self.prepared = False
        self.source = self.root / "following.py"
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef following(): return 9\nwith DAG('following') as workflow: following()\n"
        )
        self.invoke(number, 0)

    def test_ordinary_authenticated_http_failure_correction_replay_and_private_boundary(
        self,
    ):
        http.HttpVersionDriver.setUp(self)
        self.secret = self.credential
        self.environment = dict(os.environ, RUSTFLOW_TEST_CREDENTIAL=self.secret)
        self.grants = [("credential", "account-a", "RUSTFLOW_TEST_CREDENTIAL")]
        self.credentialed = True
        self.trusted_results = True
        self.build("http_rows", endpoint=self.endpoint)
        self.status = 503
        _, failed = self.invoke(8000, 5)
        self.generic_authority(failed, "http_rows")
        self.assertEqual(
            failed["data"]["task_failures"]["http_rows"]["kind"],
            "PRIVATE_EXCEPTION_SUPPRESSED",
        )
        self.status = 200
        _, corrected = self.invoke(8001, 0)
        self.generic_authority(corrected, "http_rows", 2)
        self.assertEqual(self.requests, [("/version", True), ("/version", True)])
        self.source.unlink()
        (self.root / "entry.py").unlink()
        (self.root / "operations.py").unlink()
        self.environment.pop("RUSTFLOW_TEST_CREDENTIAL")
        self.server.shutdown()
        self.thread.join()
        self.replay(8000, failed, 5)
        self.replay(8001, corrected, 0)
        self.assertEqual(len(self.requests), 2)
        self.following(8002)

    def test_ordinary_readonly_sql_aggregate_failure_correction_replay_and_no_reexecution(
        self,
    ):
        app = self.root / "business.sqlite"
        with sqlite3.connect(app) as connection:
            connection.execute("CREATE TABLE sales(amount INTEGER NOT NULL)")
            connection.executemany("INSERT INTO sales VALUES (?)", [(20,), (22,)])
        before = hashlib.sha256(app.read_bytes()).hexdigest()
        uri = app.as_uri() + "?mode=ro"
        self.build("sql_total", database_uri=uri, statement="UPDATE sales SET amount=0")
        _, failed = self.invoke(8010, 5)
        self.generic_authority(failed, "sql_total")
        self.assertEqual(
            failed["data"]["task_failures"]["sql_total"]["kind"], "USER_EXCEPTION"
        )
        self.assertEqual(hashlib.sha256(app.read_bytes()).hexdigest(), before)
        self.build(
            "sql_total", database_uri=uri, statement="SELECT sum(amount) FROM sales"
        )
        _, corrected = self.invoke(8011, 0)
        self.generic_authority(corrected, "sql_total", 42)
        self.assertEqual(hashlib.sha256(app.read_bytes()).hexdigest(), before)
        self.source.unlink()
        (self.root / "entry.py").unlink()
        (self.root / "operations.py").unlink()
        app.unlink()
        self.replay(8010, failed, 5)
        self.replay(8011, corrected, 0)
        self.assertFalse(app.exists())
        self.following(8012)

    def test_ordinary_http_denied_grant_and_restrictive_policy_are_not_provider_exemptions(
        self,
    ):
        http.HttpVersionDriver.setUp(self)
        self.secret = self.credential
        self.environment = dict(os.environ, RUSTFLOW_TEST_CREDENTIAL=self.secret)
        self.grants = []
        self.credentialed = True
        self.trusted_results = True
        self.build("http_rows", endpoint=self.endpoint)
        denied = self.call(intent="command:r128:" + f"{8020:032x}")
        self.assertEqual(
            json.loads(denied.stdout)["error"]["code"], "SECRET_NOT_AUTHORIZED"
        )
        self.assertEqual(self.requests, [])
        self.assert_not_persisted(denied)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            pending = connection.execute(
                "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
            ).fetchone()[0]
        self.observations.append(
            dict(
                case=self.id(),
                denied_grant=True,
                external_requests=0,
                pending_sources=pending,
                no_automatic_recovery_claim=True,
            )
        )
        self.assertEqual(pending, 1)
        self.credentialed = False
        self.prepared = False
        self.source = self.root / "after-denied-grant.py"
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef next_task(): return 1\nwith DAG('next') as workflow: next_task()\n"
        )
        refused = self.call(intent="command:r128:" + f"{8021:032x}")
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "SOURCE_RECOVERY_REQUIRED"
        )
        self.assert_not_persisted(refused)
        self.assertEqual(self.requests, [])

    def test_restrictive_ordinary_http_failure_then_explicit_trusted_correction(self):
        http.HttpVersionDriver.setUp(self)
        self.secret = self.credential
        self.environment = dict(os.environ, RUSTFLOW_TEST_CREDENTIAL=self.secret)
        self.grants = [("credential", "account-a", "RUSTFLOW_TEST_CREDENTIAL")]
        self.credentialed = True
        self.trusted_results = False
        self.build("http_rows", endpoint=self.endpoint)
        _, failed = self.invoke(8030, 5)
        self.generic_authority(failed, "http_rows")
        self.assertEqual(
            failed["data"]["task_failures"]["http_rows"]["kind"],
            "PRIVATE_EXCEPTION_SUPPRESSED",
        )
        self.trusted_results = True
        _, corrected = self.invoke(8031, 0)
        self.generic_authority(corrected, "http_rows", 2)
        self.assertEqual(self.requests, [("/version", True), ("/version", True)])

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_ORDINARY_EXTERNAL_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="RF_A10_ORDINARY_HTTP_AND_SQL",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
