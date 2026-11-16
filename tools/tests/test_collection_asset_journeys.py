"""Four bounded real-worker controls; unrun author contribution, not approval.

Install beside test_collection_data.py in the coordinator's private source.
Requires explicitly selected prepared binaries; never builds or enables product
capabilities. Positive cases require the separately reviewed native guard change.
"""

from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import unittest

import test_asset_registry as registry
import test_python_file_workflow as files
from test_collection_data import CollectionData
from store_fixtures import database


PREDECESSOR = Path("/tmp/opencode/dx009-asset-prejoin-reader-20261030-v1")


class CollectionAssetJourneys(CollectionData):
    asset = registry.AssetRegistry.asset
    seal = registry.AssetRegistry.seal
    register = registry.AssetRegistry.register
    asset_definition = registry.AssetRegistry.asset_definition

    @classmethod
    def setUpClass(cls):
        selected = os.environ.get("COLLECTION_PREPARED_BINARIES")
        if not selected:
            raise RuntimeError("COLLECTION_PREPARED_BINARIES is required; no build fallback")
        target = Path(selected)
        names = ["flow"] + ["examples/" + name for name in (
            "trusted_builder", "gated_command", "source_capture", "task_context",
            "sibling_workers", "execution_policy", "python_bootstrap", "python_workflow",
        )]
        cls.preflight_hashes = {}
        for name in names:
            binary = target / name
            if not binary.is_file() or not os.access(binary, os.X_OK):
                raise RuntimeError("Missing prepared executable: " + str(binary))
            cls.preflight_hashes[str(binary)] = hashlib.sha256(binary.read_bytes()).hexdigest()
        binding = json.loads((PREDECESSOR / "binding.json").read_text())
        if not binding["source_files_match_current_main"]:
            raise RuntimeError("Predecessor capture is not the matched reviewed operator cut")
        for name in ("flow", "python_workflow"):
            binary = PREDECESSOR / name
            actual = hashlib.sha256(binary.read_bytes()).hexdigest()
            if actual != binding["binaries"][name]["sha256"]:
                raise RuntimeError("Predecessor executable hash mismatch: " + name)
            if binary.stat().st_size != binding["binaries"][name]["size_bytes"]:
                raise RuntimeError("Predecessor executable size mismatch: " + name)
            if not os.access(binary, os.X_OK):
                raise RuntimeError("Predecessor executable is not executable: " + name)
        super().setUpClass()

    def construct_asset(self, *, empty=False, capability=True):
        rows = b"" if empty else (
            b'{"key":"z","inputs":{"label":{"tag":"text","value":"one"}}}\n'
            b'{"key":"a","inputs":{"label":{"tag":"text","value":"two"}}}\n'
        )
        source = """from pathlib import Path
from flow_sdk import DAG, task, asset, AssetKey, TaskContext
@task(codec='file', max_bytes=4096)
def produce(*, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(ROWS)
    Path(TASK_MARKER).open('a').write('produce\\n')
    return output
@task
def child(label):
    Path(TASK_MARKER).open('a').write('child:' + label + '\\n')
    return label
@task
def scalar():
    Path(TASK_MARKER).open('a').write('scalar\\n')
    return 'prefix:'
@asset(key=AssetKey('test', ['collection']))
def collect_rows(a, b, prefix):
    assert a == b
    assert a == EXPECTED
    Path(TASK_MARKER).open('a').write('collector\\n')
    return prefix + '|'.join(row['key'] + ':' + row['value'] for row in a)
@task
def downstream(value):
    Path(TASK_MARKER).open('a').write('downstream\\n')
    return value + ';done'
with DAG('collection_assets') as workflow:
    producer = produce()
    template = child('placeholder')
    producer >> template
    reduced = collect_rows(template.collect(), template.collect(), scalar())
    downstream(reduced)
"""
        expected = [] if empty else [
            dict(key="z", presence="PRESENT", value="one"),
            dict(key="a", presence="PRESENT", value="two"),
        ]
        source = source.replace("stream.write(ROWS)", "stream.write(" + repr(rows) + ")")
        source = source.replace("assert a == EXPECTED", "assert a == " + repr(expected))
        self.construct(source=source)
        payload = json.loads(self.workflow_input.read_text())
        payload.update(task_path="child", discovery_inputs=["label"],
                       discovery_intent="command:r128:" + "d" * 32,
                       seal_intent="command:r128:" + "e" * 32)
        self.workflow_input.write_text(json.dumps(payload))
        self.enable_keyed_capabilities(family=True, control_join=True,
                                       collection_data=True, asset_collections=capability)
        self.profile = files.fixtures.PROFILE
        self.next_intent = 51000
        self.scope = dict(name=["production"], account_scope="local", resource_scope="orders")
        schema = json.loads((files.ROOT / "schemas/records.schema.json").read_text())
        files.Draft202012Validator.check_schema(schema)
        self.validator = files.Draft202012Validator(schema)

    def materialize_collector(self, outcome):
        # The prepared workflow driver is not run_source. Use existing public
        # registry/materialize APIs, not source capture or a forged source link.
        with database(self.workspace / "metadata.sqlite") as connection:
            construction, = [json.loads(row[0]) for row in connection.execute(
                "SELECT body FROM constructions WHERE state='COMMITTED'")]
        definition = construction["definition"]
        declaration = next(item for item in definition["payload"]["assets"]
                           if item["task_path"] == "collect_rows")
        self.scope = declaration["scope"]
        key = self.register(self.seal("asset_key", dict(namespace="test", path=["collection"])))
        asset_definition_payload = self.asset_definition(key)
        asset_definition_payload["producer_names"] = [declaration["producer_name"]]
        asset_definition = self.register(self.seal("asset_definition", asset_definition_payload))
        footprint = sorted([
            dict(task_path=task["path"], output_name=output["name"])
            for task in definition["payload"]["tasks"] for output in task["outputs"]
        ], key=lambda item: (item["task_path"], item["output_name"]))
        producer = self.register(self.seal("producer_binding", dict(
            producer_name=declaration["producer_name"], definition_id=definition["record_id"],
            environment_id=construction["bindings"]["environment_id"], scope=self.scope,
            outputs=[dict(asset_key_id=key, asset_definition_id=asset_definition,
                          output=dict(task_path="collect_rows", output_name="result"))],
            subset_capability="WHOLE_DEFINITION",
            execution_task_paths=sorted(task["path"] for task in definition["payload"]["tasks"]),
            execution_footprint=footprint, effect_scope_ids=[], unscoped_effects=True,
        )))
        binding = self.register(self.seal("asset_binding", dict(
            asset_key_id=key, asset_definition_id=asset_definition, scope=self.scope,
            partition=None, target=dict(kind="PRODUCED", producer_binding_id=producer,
                                        output=dict(task_path="collect_rows", output_name="result")),
        )))
        proposal = dict(asset_binding_id=binding,
                        producer_command_id=outcome["tasks"]["collect_rows"]["command_id"],
                        metadata={"tag": "map", "entries": {}})
        record = self.asset("materialize", write=proposal)["data"]["record"]
        self.validator.validate(record)
        return record, proposal

    def image(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            return self.catalog_image(connection)

    def check_journey(self, empty):
        self.construct_asset(empty=empty)
        with database(self.workspace / "metadata.sqlite") as connection:
            accepted_before = connection.execute("SELECT * FROM accepted_events ORDER BY rowid").fetchall()
            head_before = connection.execute("SELECT head_acceptance FROM workspace_header").fetchone()
        self.assertFalse(self.source.exists())  # construct already removes it
        result = self.run_workflow("schedule-sealed-family")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        observed = json.loads(result.stdout)
        outcome = observed["workflow"]
        self.assertEqual(outcome, observed["inspected_workflow"])
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(outcome["checks"], "NOT_RUN")
        self.assertEqual(outcome["publication"], "NOT_PUBLISHED")
        tasks = outcome["tasks"]
        for name in ("produce", "scalar", "collect_rows", "downstream"):
            self.assertEqual(tasks[name]["execution"], "SUCCEEDED", name)
        suffix = "" if empty else "z:one|a:two"
        self.assertEqual(tasks["downstream"]["outputs"]["result"]["result"]["payload"]["value"],
                         {"tag": "text", "value": "prefix:" + suffix + ";done"})
        marker = self.task_marker.read_text()
        phases = marker.splitlines()
        expected = ["produce", "scalar", "collector", "downstream"]
        if not empty:
            expected += ["child:one", "child:two"]
            self.assertLess(phases.index("produce"), phases.index("child:one"))
            self.assertLess(phases.index("child:one"), phases.index("child:two"))
            self.assertLess(phases.index("child:two"), phases.index("collector"))
        self.assertEqual(Counter(phases), Counter(expected))
        self.assertEqual(phases[-2:], ["collector", "downstream"])
        record, proposal = self.materialize_collector(outcome)
        payload = record["payload"]
        self.assertEqual(payload["result_id"], tasks["collect_rows"]["outputs"]["result"]["result"]["record_id"])
        self.assertEqual(payload["consumed_result_ids"], {
            "prefix": tasks["scalar"]["outputs"]["result"]["result"]["record_id"]})
        self.assertEqual(set(payload["consumed_collections"]), {"a", "b"})
        query_before = self.image()
        with database(self.workspace / "metadata.sqlite") as connection:
            completions = connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall()
            admissions = [json.loads(row[0]) for row in connection.execute("SELECT body FROM runtime_admissions")]
        self.assertEqual(len(completions), 4 if empty else 6)
        collector = next(row for row in admissions if row["context"]["task_path"] == "collect_rows")
        dependencies = self.asset("dependencies", record["record_id"])["data"]
        self.assertEqual(set(dependencies["inputs"]), {"a", "b", "prefix"})
        for name in ("a", "b"):
            consumed = payload["consumed_collections"][name]
            self.assertEqual(set(consumed), {"workflow_id", "run_id", "producer_task_path", "reference"})
            self.assertEqual(consumed["workflow_id"], self.command["command_id"])
            self.assertEqual(consumed["run_id"], outcome["run"]["record_id"])
            self.assertEqual(consumed["producer_task_path"], "child")
            reference = collector["command"]["arguments"]["input_collections"][name]
            self.assertEqual(consumed["reference"], reference)
            self.assertEqual(reference["producer_command_id"], tasks["child"]["command_id"])
            self.assertEqual(reference["seal_id"], observed["seal"]["record"]["record_id"])
            self.assertRegex(reference["family_sequence"], r"^[1-9][0-9]*$")
            self.assertRegex(reference["family_digest"], r"^sha256:[0-9a-f]{64}$")
            dependency = dependencies["inputs"][name]
            self.assertEqual(dependency["kind"], "COLLECTION")
            self.assertEqual(dependency["proof"], dict(reference, workflow_id=consumed["workflow_id"],
                                                       run_id=consumed["run_id"], producer_task_path="child"))
            self.assertNotIn("members", dependency["proof"])  # compact even when nonempty
        member_admissions = [row for row in admissions if row["context"]["task_path"] not in
                             {"produce", "scalar", "collect_rows", "downstream"}]
        self.assertEqual(len(member_admissions), 0 if empty else 2)
        for member in member_admissions:
            command_id = member["command_id"]
            response = subprocess.run([
                str(self.flow), "asset", "output-impact", command_id, "--output", "result",
                "--workspace", str(self.workspace), "--profile", str(self.profile),
                "--candidate-profile", "--json",
            ], capture_output=True, text=True, timeout=20)
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            impact = json.loads(response.stdout)["data"]
            self.assertEqual(impact["producer_command_id"], command_id)
            self.assertEqual({edge["input_name"] for edge in impact["consumers"]}, {"a", "b"})
            for edge in impact["consumers"]:
                self.assertEqual(edge["materialization_id"], record["record_id"])
                self.assertEqual(edge["producer_command_id"], tasks["collect_rows"]["command_id"])
                selected, = edge["proof"]["members"]
                self.assertEqual(selected["command_id"], command_id)
                self.assertEqual(selected["producer_task_path"], member["context"]["task_path"])
                self.assertEqual(selected["result_id"], impact["result_id"])
                self.assertNotEqual(command_id, reference["producer_command_id"])
        if empty:
            # The managed discovery producer is real, but is not an invented
            # physical member of the observed empty JSON-output family.
            response = subprocess.run([
                str(self.flow), "asset", "output-impact", tasks["produce"]["command_id"],
                "--output", "result", "--workspace", str(self.workspace),
                "--profile", str(self.profile), "--candidate-profile", "--json",
            ], capture_output=True, text=True, timeout=20)
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            self.assertEqual(json.loads(response.stdout)["data"]["consumers"], [])
        self.assertEqual(self.image(), query_before)
        before = self.image()
        replay = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        self.assertEqual(self.image(), before)
        # Active source-free replay reacquires the writer owner, but may not
        # repeat workers, alter completions or move accepted heads (checked below).
        replay = self.run_workflow("run", interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        before = self.image()
        inspected = self.asset("inspect", record["record_id"])["data"]
        self.assertEqual(inspected["record"], record)
        self.assertEqual(inspected["reference_strength"], "NATIVE_TASK_RESULT_CANDIDATE")
        self.assertEqual(inspected["native_checks"], "NOT_RUN")
        self.assertEqual(inspected["publication"], "NOT_PUBLISHED")
        self.assertEqual(self.image(), before)
        repeated = self.asset("materialize", write=proposal)["data"]["record"]
        self.assertEqual(repeated, record)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall(), completions)
            self.assertEqual(connection.execute("SELECT * FROM accepted_events ORDER BY rowid").fetchall(), accepted_before)
            self.assertEqual(connection.execute("SELECT head_acceptance FROM workspace_header").fetchone(), head_before)
        self.assertEqual(self.task_marker.read_text(), marker)
        self.assertFalse(self.source.exists())
        self.collection_test_passed = True

    def test_nonempty_asset_collects_ordered_named_inputs_then_fixed_data(self):
        self.check_journey(empty=False)

    def test_empty_asset_preserves_two_named_collection_dependencies(self):
        self.check_journey(empty=True)

    def test_missing_asset_capability_refuses_before_effects(self):
        self.construct_asset(capability=False)
        payload = json.loads(self.workflow_input.read_text())
        self.workflow_input.write_text(json.dumps({key: payload[key] for key in ("command", "interpreter")}))
        process, observed = self.paused("before-workflow-prepare")
        self.assertEqual(observed["state"], "BEFORE_WORKFLOW_PREPARE")
        before = self.image()
        stdout, stderr = process.communicate("release\n", timeout=20)
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn("UNSUPPORTED_COLLECTION_ASSET_OUTPUT", stderr)
        self.assertFalse(self.task_marker.exists())
        self.assertEqual(self.image(), before)
        self.collection_test_passed = True

    def test_actual_prejoin_reader_refuses_new_capability_without_mutation(self):
        self.construct_asset()
        before = self.image()
        format_before = (self.workspace / "format.json").read_bytes()
        refused = subprocess.run([
            str(PREDECESSOR / "flow"), "inspect", "--workspace", str(self.workspace),
            "--profile", str(self.profile), "--candidate-profile", "--json",
        ], env={"PATH": "/nonexistent", "HOME": str(self.root)},
            capture_output=True, text=True, timeout=20)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        self.assertEqual(self.image(), before)
        self.assertEqual((self.workspace / "format.json").read_bytes(), format_before)
        self.assertFalse(self.task_marker.exists())
        self.collection_test_passed = True


def load_tests(loader, tests, pattern):
    selected = os.environ.get("RUSTFLOW_ASSET_PROFILE")
    if selected is not None:
        import test_trusted_builder
        profile = Path(selected).resolve(strict=True)
        files.fixtures.PROFILE = profile
        test_trusted_builder.PROFILE = profile
    return unittest.TestSuite(CollectionAssetJourneys(name) for name in sorted(
        CollectionAssetJourneys.__dict__) if name.startswith("test_"))


if __name__ == "__main__":
    unittest.main()
