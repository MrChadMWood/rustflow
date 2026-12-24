"""Join a pinned local SQL fixture to exact native checks and publication."""

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

import test_publication_journey as publication
import test_source_cli as source
from wall_clock_profile import is_wall_clock_incidental, wall_clock_incidental, write_wall_clock_profile


MODULE = source.ROOT / "tests/fixtures/authoring/checked_local_sql.py"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


# Its oracle is not elapsed time: each workspace
# binds the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class CheckedLocalSql(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        binary = os.environ.get("FLOW_CHECKED_LOCAL_SQL_BINARY")
        if binary:
            cls.flow = Path(binary).resolve(strict=True)
        else:
            source.SourceCli.setUpClass.__func__(cls)

    native = publication.PublicationJourney.native
    argv = publication.PublicationJourney.argv
    call = source.SourceCli.call

    def setUp(self):
        parent = os.environ.get("FLOW_NATIVE_TEST_FIXTURE_ROOT")
        self.observations = []
        if parent is None:
            temporary = tempfile.TemporaryDirectory(prefix="checked-sql-")
            self.root = Path(temporary.name)
            self.addCleanup(temporary.cleanup)
        else:
            self.root = Path(tempfile.mkdtemp(prefix="checked-sql-", dir=parent))
            self.addCleanup(self.retain_transcript)
        self.workspace = self.root / "workspace"
        self.profile = source.PROFILE
        if is_wall_clock_incidental(self):
            # Outside the root's own files, which the cold check moves out of use.
            (self.root / "profile").mkdir()
            self.profile = write_wall_clock_profile(self.profile, self.root / "profile/wall-clock-profile.json")
        self.counter = 100
        self.environment = dict(os.environ, HOME=str(self.root), PYTHONDONTWRITEBYTECODE="1")
        self.execute([
            self.flow, "init", "--workspace", self.workspace, "--profile", self.profile,
            "--candidate-profile", "--json", "--intent", "command:r128:" + "a" * 32,
        ])

    def execute(self, argv):
        argv = list(map(str, argv))
        run = subprocess.run(
            argv, capture_output=True, text=True, env=self.environment
        )
        self.observations.append(
            dict(argv=argv, exit_code=run.returncode, stdout=run.stdout, stderr=run.stderr)
        )
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

    def retain_transcript(self):
        (self.root / "transcript.json").write_text(
            json.dumps(self.observations, indent=2) + "\n"
        )

    def pin(self, external, version):
        snapshot = self.root / (version + ".sqlite")
        with snapshot.open("xb") as file:
            file.write(external.read_bytes())
        snapshot.chmod(0o400)
        sha256 = digest(snapshot)
        self.observations.append(
            dict(version=version, snapshot=str(snapshot), sha256=sha256)
        )
        return snapshot, sha256

    def produce(self, snapshot, sha256, intent, total):
        entry = self.root / "entry.py"
        module = self.root / "sql_recipe.py"
        self.source = self.root / "project.rfpy"
        entry.write_text(
            "from flow_sdk import DAG\nfrom sql_recipe import snapshot_total\n"
            "with DAG('checked-sql') as workflow:\n"
            f"    snapshot_total({str(snapshot)!r}, {sha256!r})\n"
        )
        module.write_bytes(MODULE.read_bytes())
        self.execute(
            [sys.executable, "-I", "-S", "-B", "-c",
             "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));"
             "runpy.run_module('flow_sdk.prepare',run_name='__main__')",
             source.ROOT / "python", "--entry", entry,
             "--module", "sql_recipe", module, "--out", self.source]
        )
        self.prepared = True
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        result = self.result(json.loads(run.stdout)["data"])
        self.assertEqual(result["payload"]["value"], dict(tag="int", decimal=str(total)))
        self.assertEqual(digest(snapshot), sha256)
        materialization = self.native(
            "asset", "capture", write=dict(
                source_command_id=intent, task_path="snapshot_total", output_name="total",
                key=dict(namespace="demo", path=["checked-sql-total"]),
                scope=dict(name=["production"], account_scope="local", resource_scope="demo"),
                producer_name="main", metadata=dict(tag="map", entries={}),
            ),
        )["data"]["record"]
        material = materialization["payload"]
        self.assertEqual(material["result_id"], result["record_id"])
        for name in ("entry.py", "sql_recipe.py", "project.rfpy"):
            (self.root / name).rename(self.root / (snapshot.stem + "-" + name))
        return dict(
            materialization_id=materialization["record_id"], result_id=result["record_id"]
        )

    @staticmethod
    def result(source_data):
        task = source_data["workflow"]["tasks"]["snapshot_total"]
        return task["outputs"]["total"]["result"]

    def check(self, contract, exact, verdict):
        record = self.native("check", "run", write=dict(
            contract_id=contract, subjects=dict(data=exact["materialization_id"]),
        ))["data"]["record"]
        self.assert_evidence(record, contract, exact, verdict)
        return record["record_id"]

    def assert_evidence(self, record, contract, exact, verdict):
        payload = record["payload"]
        self.assertEqual(payload["contract_id"], contract)
        self.assertEqual(payload["subjects"], dict(data=exact))
        self.assertEqual(payload["verdict"], verdict)
        self.assertEqual(payload["sampling"], "FULL")

    def candidate(self, parent, contract, exact, verdict):
        candidate = self.native("asset", "prepare-publication", write=dict(
            expected_parent=parent, materializations=[exact["materialization_id"]], removals=[],
        ))["data"]
        self.assertEqual(candidate["parent_event"], parent)
        self.assertEqual(candidate["checks"], verdict)
        (check_id,) = candidate["check_ids"]
        record = self.native("check", "inspect", check_id)["data"]["record"]
        self.assert_evidence(record, contract, exact, verdict)
        return candidate

    def published(self):
        return self.native("asset", "published")["data"]

    def test_changed_sql_source_cannot_replace_checked_result(self):
        external = self.root / "sales.sqlite"
        with closing(sqlite3.connect(external)) as db, db:
            db.execute("CREATE TABLE sales(amount INTEGER NOT NULL)")
            db.executemany("INSERT INTO sales VALUES (?)", [(20,), (22,)])
        v1, sha1 = self.pin(external, "v1")
        # Change the actual application file before running against the old copy.
        with closing(sqlite3.connect(external)) as db, db:
            db.execute("UPDATE sales SET amount=amount+1 WHERE amount=22")
        v2, sha2 = self.pin(external, "v2")
        self.assertNotEqual(sha1, sha2)

        first_intent = "command:r128:" + f"{10:032x}"
        first = self.produce(v1, sha1, first_intent, 42)
        sealed = self.native("check", "seal", write=dict(
            kind="NATIVE_CHECK_CONTRACT_V1", revision="1", subjects=["data"],
            predicate=dict(kind="VALUE_EQUALS", subject="data", expected=dict(tag="int", decimal="42")),
        ))["data"]
        self.native("check", "register", write=sealed)
        contract = sealed["record_id"]
        genesis = self.published()
        standalone = self.check(contract, first, "PASS")
        self.assertEqual(self.published()["head_acceptance"], genesis["head_acceptance"])
        activated = self.native("asset", "activate-policy", write=dict(
            expected_parent=genesis["head_acceptance"],
            materialization=first["materialization_id"], check_contract=contract,
        ))["data"]
        good = self.candidate(activated["event_id"], contract, first, "PASS")
        self.assertNotIn(standalone, good["check_ids"])
        unpublished = self.published()
        self.assertEqual(unpublished["head_acceptance"], activated["event_id"])
        self.assertEqual(unpublished["bindings"], [])
        accepted = self.native("asset", "accept", good["candidate_id"])["data"]["event_id"]
        head = self.published()
        self.assertEqual(head["head_acceptance"], accepted)
        (binding,) = head["bindings"]
        self.assertEqual({key: binding[key] for key in first}, first)

        second = self.produce(v2, sha2, "command:r128:" + f"{11:032x}", 43)
        for key in first:
            self.assertNotEqual(second[key], first[key])
        self.check(contract, second, "FAIL")
        wrong = self.candidate(accepted, contract, second, "FAIL")
        self.assertEqual(wrong["policy_id"], head["policy_id"])
        refused = self.native("asset", "accept", wrong["candidate_id"], expected=5)
        self.assertEqual(refused["error"]["code"], "REQUIRED_CHECK_NOT_PASS")
        self.assertEqual(digest(external), sha2)
        self.assertEqual(digest(v1), sha1)
        self.assertEqual(digest(v2), sha2)

        retained = self.root / "removed-from-use"
        retained.mkdir()
        for path in self.root.iterdir():
            if path.is_file():
                path.rename(retained / path.name)
        cold = self.published()
        for key in ("head_acceptance", "root", "policy_id", "bindings"):
            self.assertEqual(cold[key], head[key])
        self.assertEqual(cold["current_health"], "NOT_EVALUATED")
        inspected = self.call("inspect", intent=first_intent)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        cold_result = self.result(json.loads(inspected.stdout)["data"])
        self.assertEqual(cold_result["record_id"], cold["bindings"][0]["result_id"])
        self.assertEqual(cold_result["payload"]["value"], dict(tag="int", decimal="42"))
        self.assertFalse(any(path.is_file() for path in self.root.iterdir()))
