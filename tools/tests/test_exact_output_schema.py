"""Independent schema evidence through the public native CLI."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from jsonschema import Draft202012Validator

from source_journey import ROOT, build_journey_cli
from test_environment_store import content_id
from wall_clock_profile import wall_clock_incidental, write_wall_clock_profile


# Proves exact schema publication and stale-evidence refusal, not elapsed time, so each workspace binds
# its profile with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class ExactOutputSchema(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        selected = os.environ.get("FLOW_EXACT_SCHEMA_BINARY")
        if selected:
            cls.flow = Path(selected).resolve(strict=True)
        else:
            build_journey_cli(cls)

    def setUp(self):
        retained = os.environ.get("FLOW_EXACT_SCHEMA_FIXTURES")
        if retained:
            self.root = Path(tempfile.mkdtemp(prefix="schema-", dir=retained))
        else:
            temporary = tempfile.TemporaryDirectory(prefix="schema-")
            self.addCleanup(temporary.cleanup)
            self.root = Path(temporary.name)
        self.transcript = self.root / "transcript.jsonl"
        self.workspace = self.root / "workspace"
        self.profile = write_wall_clock_profile(
            ROOT / "profiles/candidates/builder-linux-dx008.json",
            self.root / "wall-clock-profile.json",
        )
        self.counter = 0

    def intent(self):
        self.counter += 1
        return f"command:r128:{self.counter:032x}"

    def execute(self, argv, *, offline_path=True):
        argv = list(map(str, argv))
        inputs = {
            arg: hashlib.sha256(Path(arg).read_bytes()).hexdigest()
            for arg in argv[1:]
            if arg.endswith((".py", ".rfpy", ".json")) and Path(arg).is_file()
        }
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        if offline_path:
            env.update(PATH="/nonexistent", HOME=str(self.root))
        run = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=30)
        with self.transcript.open("a") as stream:
            stream.write(json.dumps(dict(argv=argv, inputs_before=inputs, exit=run.returncode,
                                         stdout=run.stdout, stderr=run.stderr)) + "\n")
        return run

    def cli(self, *args, write=None, raw=None, mutate=False, intent=None, workspace=True,
            error=None, binary=None, offline_path=True):
        command = [binary or self.flow, *args]
        if write is not None or raw is not None:
            path = self.root / (f"request-{self.intent().split(':')[-1]}.json")
            path.write_bytes(raw if raw is not None else json.dumps(write).encode())
            command.append(path)
        command += ["--profile", self.profile, "--candidate-profile", "--json"]
        if workspace:
            command += ["--workspace", self.workspace]
        if mutate:
            command += ["--intent", intent or self.intent()]
        run = self.execute(command, offline_path=offline_path)
        envelope = json.loads(run.stdout)
        if error is not None:
            self.assertNotEqual(run.returncode, 0, envelope)
            self.assertEqual(envelope["error"]["code"], error, envelope)
            return envelope
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        return envelope["data"]

    @staticmethod
    def declaration(fields=None, revision="1"):
        return dict(kind="NATIVE_CHECK_CONTRACT_V3", revision=revision, subjects=["data"],
                    predicate=dict(kind="REQUIRED_TYPED_FIELDS", subject="data",
                                   fields={"count": "int", "reviewed": "null"} if fields is None else fields))

    def seal(self, payload):
        return self.cli("check", "seal", write=payload, workspace=False)

    def declare(self, payload):
        contract = self.seal(payload)
        self.cli("check", "register", write=contract, mutate=True)
        return contract["record_id"]

    def produce(self, value):
        intent = self.intent()
        project = self.root / intent.split(":")[-1]
        project.mkdir()
        entry = project / "entry.py"
        helper = project / "helper.py"
        marker = self.root / "producer-count"
        entry.write_text(
            "from pathlib import Path\nfrom flow_sdk import DAG, task\nfrom helper import value\n"
            f"@task\ndef produce():\n    Path({str(marker)!r}).open('a').write('run\\n')\n"
            "    return value()\nwith DAG('schema') as workflow:\n    produce()\n"
        )
        helper.write_text(f"def value():\n    return {value!r}\n")
        archive = project / "project.rfpy"
        prepared = self.execute([
            sys.executable, "-I", "-S", "-c",
            "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
            ROOT / "python", "--entry", entry, "--module", "helper", helper, "--out", archive,
        ])
        self.assertEqual(prepared.returncode, 0, prepared.stdout + prepared.stderr)
        result = self.cli("run", archive, "--interpreter", sys.executable,
                          "--trust-project", "--prepared-project", intent=intent, mutate=True,
                          offline_path=False)
        # Author sources/archive no longer occupy their execution locations.
        project.rename(project.with_name(project.name + "-retained-offline"))
        captured = self.cli("asset", "capture", mutate=True, write=dict(
            source_command_id=intent, task_path="produce", output_name="result",
            key=dict(namespace="demo", path=["schema-output"]),
            scope=dict(name=["production"], account_scope="local", resource_scope="demo"),
            producer_name="main", metadata={"tag": "map", "entries": {}},
        ))["record"]
        result_id = result["workflow"]["tasks"]["produce"]["outputs"]["result"]["result"]["record_id"]
        self.assertEqual(captured["payload"]["result_id"], result_id)
        return captured["record_id"], result_id

    def run_check(self, contract, materialization, **kw):
        data = self.cli("check", "run", mutate=True, write=dict(
            contract_id=contract, subjects=dict(data=materialization[0])), **kw)
        if "error" in kw:
            return data
        record = data["record"]
        payload = record["payload"]
        self.assertEqual(payload["contract_id"], contract)
        self.assertEqual(payload["subjects"], {"data": dict(materialization_id=materialization[0],
                                                            result_id=materialization[1])})
        self.assertEqual(payload["sampling"], "FULL")
        return record

    def activate(self, materialization, contract, *, legacy=None):
        head = self.cli("asset", "published")["head_acceptance"]
        if legacy is None:
            policy_request = dict(materialization=materialization[0], check_contract=contract)
        else:
            captured = self.cli("asset", "inspect", materialization[0])["record"]["payload"]
            coordinate = {key: captured[key] for key in ("asset_key_id", "scope", "partition")}
            coordinate_id = content_id("asset_coordinate", coordinate)
            policy_request = dict(policy=dict(
                kind="NATIVE_PUBLICATION_POLICY_V2", revision="2", mode="NATIVE_JSON_RESULTS_V1",
                members=[dict(coordinate=coordinate, producer_rule=dict(mode="AUTHORIZED_NATIVE_SOURCE_RUNS"))],
                requirements=[dict(name=name, contract_id=check, applies_to=[coordinate_id],
                                   subjects=dict(data=coordinate_id))
                              for name, check in [("legacy", legacy), ("quality", contract)]],
                release_groups=[],
            ))
        return self.cli("asset", "activate-policy", mutate=True,
                        write=dict(expected_parent=head, **policy_request))["event_id"]

    def prepare(self, materialization, parent):
        return self.cli("asset", "prepare-publication", mutate=True, write=dict(
            expected_parent=parent, materializations=[materialization[0]], removals=[],
        ))

    def inspect_check(self, check_id):
        return self.cli("check", "inspect", check_id)["record"]

    def test_prepared_exact_schema_publication_retains_fail_and_rejects_stale_evidence(self):
        self.cli("init", "--output-schema-checks", mutate=True)
        contract = self.declare(self.declaration())
        good = self.produce({"count": 42, "reviewed": None, "extra": [True]})
        prior = self.cli("asset", "published")["head_acceptance"]
        intent = self.intent()
        good_check = self.run_check(contract, good, intent=intent)
        self.assertEqual(good_check["payload"]["verdict"], "PASS")
        self.assertEqual(self.cli("asset", "published")["head_acceptance"], prior)
        parent = self.activate(good, contract)
        prepared = self.prepare(good, parent)
        self.assertEqual(prepared["checks"], "PASS")
        self.assertNotIn(good_check["record_id"], prepared["check_ids"])
        accepted = self.cli("asset", "accept", prepared["candidate_id"], mutate=True)
        stale = self.prepare(good, accepted["event_id"])
        same_parent_pass = self.inspect_check(stale["check_ids"][0])["payload"]
        self.assertEqual(same_parent_pass["verdict"], "PASS")
        self.assertEqual(same_parent_pass["subjects"]["data"]["materialization_id"], good[0])

        cases = [({"count": "42", "reviewed": None}, "wrong type"),
                 ({"count": 42}, "missing null field"),
                 ({"count": None, "reviewed": None}, "unexpected null"), (None, "not a map")]
        for output, case in cases:
            with self.subTest(case=case):
                bad = self.produce(output)
                self.assertNotEqual(bad, good)
                retained = self.run_check(contract, bad)
                self.assertEqual(retained["payload"]["verdict"], "FAIL")
                self.assertEqual(self.inspect_check(retained["record_id"]), retained)
                if case == "wrong type":
                    self.run_check(contract, bad, intent=intent, error="INTENT_COLLISION")
                    rejected = self.prepare(bad, accepted["event_id"])
                    self.assertEqual(rejected["parent_event"], stale["parent_event"])
                    self.assertEqual(rejected["policy_id"], stale["policy_id"])
                    self.assertNotEqual(rejected["check_ids"], stale["check_ids"])
                    check = self.inspect_check(rejected["check_ids"][0])["payload"]
                    self.assertEqual(check["verdict"], "FAIL")
                    self.assertEqual(check["subjects"]["data"]["materialization_id"], bad[0])
                    self.cli("asset", "accept", rejected["candidate_id"], mutate=True,
                             error="REQUIRED_CHECK_NOT_PASS")
                    self.assertEqual(self.cli("asset", "published")["head_acceptance"], accepted["event_id"])

        revised = self.declare(self.declaration(revision="2"))
        self.assertNotEqual(contract, revised)
        legacy = self.declare(dict(kind="NATIVE_CHECK_CONTRACT_V1", revision="1", subjects=["data"],
                                   predicate=dict(kind="VALUE_TAG", subject="data", tag="map")))
        revised_parent = self.activate(good, revised, legacy=legacy)
        self.run_check(revised, good, intent=intent, error="INTENT_COLLISION")
        self.cli("asset", "accept", stale["candidate_id"], mutate=True, error="STALE_PARENT_ACCEPTANCE")
        fresh = self.prepare(good, revised_parent)
        evidence = [self.inspect_check(check)["payload"] for check in fresh["check_ids"]]
        self.assertEqual({item["contract_id"] for item in evidence}, {legacy, revised})
        self.assertEqual({item["verdict"] for item in evidence}, {"PASS"})
        self.assertEqual({item["implementation_id"] for item in evidence},
                         {good_check["payload"]["implementation_id"]})
        self.cli("asset", "accept", fresh["candidate_id"], mutate=True)
        self.assertEqual(self.inspect_check(good_check["record_id"]), good_check)
        self.assertEqual((self.root / "producer-count").read_text().splitlines(), ["run"] * 5)

    def test_bounds_grammar_and_default_registration_refusal(self):
        self.cli("init", mutate=True)
        full = self.declaration({"界" * 42 + "xy": "null", **{f"f{i}": "map" for i in range(31)}})
        good = self.seal(full)
        schema = json.loads((ROOT / "schemas/records.schema.json").read_text())
        Draft202012Validator(schema).validate(good)
        self.cli("check", "register", write=good, mutate=True, error="UNSUPPORTED_STORE_CONTRACT")
        self.cli("check", "inspect", good["record_id"], error="CHECK_CONTRACT_NOT_FOUND")
        invalid = [
            (self.declaration({**full["predicate"]["fields"], "overflow": "text"}), "RESOURCE_LIMIT"),
            (self.declaration({"界" * 43: "int"}), "RESOURCE_LIMIT"),
            (self.declaration({}), "INVALID_CHECK_CONTRACT"),
            (self.declaration({"": "int"}), "INVALID_CHECK_CONTRACT"),
            (self.declaration({"x": "integer"}), "INVALID_CHECK_CONTRACT"),
            (self.declaration({"x": {"kind": "int"}}), "INVALID_CHECK_CONTRACT"),
            (dict(self.declaration(), subjects=["wrong"]), "INVALID_CHECK_SUBJECTS"),
            (dict(self.declaration(), subjects=["data", "extra"]), "INVALID_CHECK_CONTRACT"),
        ]
        for payload, error in invalid:
            with self.subTest(payload=payload):
                self.cli("check", "seal", write=payload, workspace=False, error=error)
        for kind in ("NATIVE_CHECK_CONTRACT_V1", "NATIVE_CHECK_CONTRACT_V2"):
            self.cli("check", "seal", write=dict(self.declaration(), kind=kind),
                     workspace=False, error="INVALID_CHECK_CONTRACT")
        self.cli("check", "seal", raw=b" " * 1_048_577, workspace=False, error="RESOURCE_LIMIT")
        self.cli("check", "run", mutate=True, error="RESOURCE_LIMIT", write=dict(
            contract_id=good["record_id"], subjects={f"s{i}": "materialization:sha256:" + "0" * 64
                                                     for i in range(129)},
        ))

    def test_default_check_compatibility_with_exact_parents_and_opt_in_refusal(self):
        def parent(name, digest):
            setting = f"FLOW_EXACT_SCHEMA_{name}_BINARY"
            configured = os.environ.get(setting)
            self.assertTrue(configured, f"Set {setting} to the retained exact parent {name} executable")
            executable = Path(configured).resolve(strict=True)
            with executable.open("rb") as stream:
                self.assertEqual(hashlib.file_digest(stream, "sha256").hexdigest(), digest, setting)
            return executable

        a = parent("A", "521b49eef8dfeac6de367dbc93f9bd30c693216b93fe30e7ba3b1935ed373204")
        b = parent("B", "72218276b37194f35cb31565dbd25c179e196ac2c4fb6a6a783c686a982e5cad")
        stamp_a = "fingerprint:sha256:ae4d3b5534e40ca40518ab1acc6c34026aec143e34149addc57aadc8d819aa7c"
        stamp_b = "fingerprint:sha256:4018a7869121c6599ef38ee6a3dcc355f71d72128991536fda8f5d54d5c8b187"

        self.cli("init", mutate=True, binary=a)
        good = self.produce({"count": 42})
        legacy = self.declare(dict(kind="NATIVE_CHECK_CONTRACT_V1", revision="1", subjects=["data"],
                                   predicate=dict(kind="VALUE_TAG", subject="data", tag="map")))
        historical = self.run_check(legacy, good, binary=a)
        self.assertEqual(historical["payload"]["implementation_id"], stamp_a)
        self.assertEqual(historical["payload"]["verdict"], "PASS")
        self.assertEqual(self.inspect_check(historical["record_id"]), historical)

        current = self.run_check(legacy, good)
        self.assertEqual(current["payload"]["implementation_id"], stamp_b)
        self.assertEqual(current["payload"]["verdict"], "PASS")
        self.cli("check", "inspect", current["record_id"], binary=a, error="UNSUPPORTED_CHECK_IMPLEMENTATION")
        self.assertEqual(self.cli("check", "inspect", current["record_id"], binary=b)["record"], current)
        matched = self.run_check(legacy, good, binary=b)
        self.assertEqual(matched["payload"]["implementation_id"], stamp_b)
        self.assertEqual(matched["payload"]["verdict"], "PASS")
        self.assertEqual(self.inspect_check(matched["record_id"]), matched)

        v3 = self.seal(self.declaration())
        self.workspace = self.root / "opt-in"
        self.cli("init", "--output-schema-checks", mutate=True)
        self.cli("check", "register", write=v3, mutate=True)
        for name, binary in (("A", a), ("B", b)):
            with self.subTest(parent=name):
                self.cli("check", "seal", write=v3["payload"], workspace=False, binary=binary,
                         error="INVALID_CHECK_CONTRACT")
                self.cli("check", "inspect", v3["record_id"], binary=binary, error="UNSUPPORTED_STORE_CONTRACT")

    def test_backup_restores_schema_evidence_inactive(self):
        self.cli("init", "--output-schema-checks", mutate=True)
        contract = self.declare(self.declaration())
        good = self.produce({"count": 42, "reviewed": None})
        passed = self.run_check(contract, good)
        backup, restored = self.root / "backup", self.root / "restored"
        self.cli("backup", "--output", backup)
        self.cli("restore", "--input", backup, "--output", restored, workspace=False)
        self.workspace = restored
        self.assertEqual(self.inspect_check(passed["record_id"]), passed)
        self.assertEqual(self.inspect_check(contract)["payload"], self.declaration())
        self.run_check(contract, good, error="INACTIVE_WORKSPACE")
