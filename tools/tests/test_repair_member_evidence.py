"""Real partitioned acceptance and observed consumer for passive repair evidence."""

import json
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import test_partition_completeness as coverage_fixture
import test_asset_authoring as authoring
from current_cli import build_current_example
from test_environment_store import content_id
from wall_clock_profile import wall_clock_incidental

ROOT = coverage_fixture.ROOT


class RepairMemberEvidence(unittest.TestCase):
    setUpClass = classmethod(coverage_fixture.PartitionCompleteness.setUpClass.__func__)
    asset = coverage_fixture.PartitionCompleteness.asset
    seal = coverage_fixture.PartitionCompleteness.seal
    register = coverage_fixture.PartitionCompleteness.register
    call = coverage_fixture.PartitionCompleteness.call
    capture = coverage_fixture.PartitionCompleteness.capture
    native = coverage_fixture.PartitionCompleteness.native
    application_state = coverage_fixture.PartitionCompleteness.application_state
    argv = coverage_fixture.PartitionCompleteness.argv
    space = coverage_fixture.PartitionCompleteness.space
    quality = coverage_fixture.PartitionCompleteness.quality
    policy = coverage_fixture.PartitionCompleteness.policy
    accept = coverage_fixture.PartitionCompleteness.accept
    asset_record = authoring.AssetAuthoring.asset_record

    def setUp(self):
        self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        if cap := os.environ.get("FLOW_REPAIR_GATE_PROFILE_CAP"):
            profile = json.loads(self.profile.read_text())
            profile["limits"]["query_bytes"] = cap
            profile.pop("profile_id")
            profile["profile_id"] = content_id("profile", profile)
            temporary = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False,
                                                    dir=os.environ.get("FLOW_NATIVE_TEST_FIXTURE_ROOT"))
            self.addCleanup(Path(temporary.name).unlink, missing_ok=True)
            with temporary:
                json.dump(profile, temporary)
            self.profile = Path(temporary.name)
        coverage_fixture.PartitionCompleteness.setUp(self)

    # Partition, window, selection and replay oracles, not elapsed time: these cases
    # bind their candidates with only the wall-clock lifetimes raised
    # (wall_clock_profile.py). Compatibility cases reopen pinned stores born under
    # the candidate and keep it.
    @wall_clock_incidental
    def test_partitioned_accepted_producer_has_exact_observed_consumer(self):
        _, space = self.space(["a"])
        self.source.write_text('''from rflow import DAG, asset, AssetKey
@asset(key=AssetKey('demo',['covered']))
def produce(): return 42
@asset(key=AssetKey('demo',['consumer']))
def consume(value): return value+1
with DAG('repair_fixture') as workflow:
    consume(produce())
''')
        self.selected = (space, 0)
        intent = "command:r128:" + f"{45100:032x}"
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        tasks = json.loads(run.stdout)["data"]["workflow"]["tasks"]
        producer = self.capture("covered", 45101, source_intent=intent)
        contract = self.quality()
        policy, _ = self.policy([producer], contract)
        _, accepted = self.accept([producer], policy)
        request = dict(expected_space_revision_id=space,
                       asset_key_id=producer["payload"]["asset_key_id"],
                       scope=self.scope, acceptance_event_id=accepted["event_id"])
        before = self.asset("impact", producer["record_id"])["data"]
        self.assertEqual(before["consumers"], [])
        evidence_request = dict(coverage=request, member_index=0)
        before_join = self.asset("repair-evidence", write=evidence_request)["data"]
        self.assertEqual(before_join["direct_observed_impact"]["consumers"], [])
        destination = os.environ.get("FLOW_REPAIR_FIXTURE")
        if destination:
            destination = Path(destination)
            shutil.copytree(self.workspace, destination / "workspace")
            (destination / "fixture.json").write_text(json.dumps(dict(
                coverage=request, source_intent=intent,
                producer=producer["record_id"], producer_command=tasks["produce"]["command_id"],
                consumer_command=tasks["consume"]["command_id"],
                cli_sha256=hashlib.sha256(self.flow.read_bytes()).hexdigest(),
            )))
        consumer = self.capture("consumer", 45102, source_intent=intent)
        observed = self.asset("impact", producer["record_id"])["data"]
        edges = observed["consumers"]
        self.assertEqual(len(edges), 1)
        self.assertEqual(edges[0]["materialization_id"], consumer["record_id"])
        self.assertEqual(edges[0]["input_name"], "value")
        self.assertEqual(edges[0]["producer_command_id"], tasks["consume"]["command_id"])
        self.assertEqual(edges[0]["proof"]["producer_command_id"], tasks["produce"]["command_id"])
        self.assertEqual(edges[0]["proof"]["producer_task_path"], "produce")
        self.assertEqual(edges[0]["proof"]["producer_output_name"], "result")
        self.assertGreater(int(observed["read_cut"]), int(before["read_cut"]))
        self.source.unlink()
        state = self.application_state()
        joined = self.asset("repair-evidence", write=evidence_request)["data"]
        self.assertEqual(joined["coverage"]["acceptance_event_id"], accepted["event_id"])
        self.assertEqual(joined["coverage"]["read_cut"], joined["direct_observed_impact"]["read_cut"])
        self.assertEqual(joined["direct_observed_impact"]["consumers"], edges)
        self.assertEqual(joined["validity"], "UNKNOWN")
        self.assertEqual(joined["availability"], "NOT_ASSESSED")
        self.assertEqual(joined["repair_plan"], "NOT_COMPUTED")
        self.assertEqual(joined["reuse"], "NOT_ASSESSED")
        self.assertFalse(joined["repair_authorized"])
        self.asset("repair-evidence", write=dict(evidence_request, member_index=1), expected=2)
        self.asset("repair-evidence", write=dict(evidence_request, extra=True), expected=2)
        self.assertEqual(self.application_state(), state)

    @wall_clock_incidental
    def test_output_gate_fixture_many_observed_consumers(self):
        # Run once with the ordinary profile to measure complete stdout, then
        # create fresh workspaces with only query_bytes reduced to that size and
        # one byte less. The latter expects the shared final-output seam; before
        # integration it deliberately fails after proving a complete over-cap
        # success rather than passing at an unrelated earlier refusal.
        _, space = self.space(["a"])
        self.source.write_text('''from rflow import DAG, asset, AssetKey
@asset(key=AssetKey('demo',['covered']))
def produce(): return 42
@asset(key=AssetKey('demo',['consumer']))
def consume(value): return value+1
with DAG('repair_fixture') as workflow:
    consume(produce())
''')
        self.selected = (space, 0)
        intent = "command:r128:" + f"{45200:032x}"
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        tasks = json.loads(run.stdout)["data"]["workflow"]["tasks"]
        producer = self.capture("covered", 45201, source_intent=intent)
        contract = self.quality()
        policy, _ = self.policy([producer], contract)
        _, accepted = self.accept([producer], policy)
        consumer = self.capture("consumer", 45202, source_intent=intent)
        ids = {consumer["record_id"]}
        for index in range(12):
            alias = self.asset_record("materialize", dict(
                asset_binding_id=consumer["payload"]["asset_binding_id"],
                producer_command_id=consumer["payload"]["producer_command_id"],
                metadata=dict(tag="text", value=f"alias-{index}")), number=45300 + index)
            ids.add(alias["data"]["record"]["record_id"])
        coverage = dict(expected_space_revision_id=space,
                        asset_key_id=producer["payload"]["asset_key_id"],
                        scope=self.scope, acceptance_event_id=accepted["event_id"])
        assessed = self.asset("completeness", write=coverage)["data"]
        self.assertEqual(assessed["covered"][0]["materialization_id"], producer["record_id"])
        impact = self.asset("impact", producer["record_id"])["data"]
        self.assertEqual({edge["materialization_id"] for edge in impact["consumers"]}, ids)
        before = self.application_state()
        path = self.root / "repair-many.json"
        path.write_text(json.dumps(dict(coverage=coverage, member_index=0)))
        probe = build_current_example(ROOT, "flow-store", "repair_member_probe")
        native = subprocess.run([str(probe), str(self.workspace), str(self.profile), str(path)],
                                capture_output=True)
        self.assertEqual(native.returncode, 0, native.stdout + native.stderr)
        native_data = json.loads(native.stdout)
        self.assertEqual(native_data["coverage"]["read_cut"], impact["read_cut"])
        self.assertEqual({edge["materialization_id"] for edge in native_data["direct_observed_impact"]["consumers"]}, ids)
        if cap := os.environ.get("FLOW_REPAIR_GATE_PROFILE_CAP"):
            self.assertLess(len(json.dumps(native_data, sort_keys=True, separators=(",", ":")).encode()), int(cap))
        result = subprocess.run([str(self.flow), "asset", "repair-evidence", str(path),
                                 "--workspace", str(self.workspace), "--profile", str(self.profile),
                                 "--candidate-profile", "--json"], capture_output=True)
        if os.environ.get("FLOW_REPAIR_EXPECT_GATE_REFUSAL"):
            reply = json.loads(result.stdout)
            if result.returncode == 0:
                data = reply["data"]
                self.assertEqual(len(result.stdout), int(os.environ["FLOW_REPAIR_GATE_PROFILE_CAP"]) + 1)
                self.assertLess(len(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()),
                                int(os.environ["FLOW_REPAIR_GATE_PROFILE_CAP"]))
                self.assertEqual({edge["materialization_id"] for edge in data["direct_observed_impact"]["consumers"]}, ids)
                self.assertEqual(self.application_state(), before)
                self.fail("CLI emitted complete success one byte over cap; final output gate not applied")
            self.assertEqual(result.returncode, 8, result.stdout + result.stderr)
            self.assertEqual(reply["error"]["code"], "RESOURCE_LIMIT")
            self.assertIsNone(reply["data"])
            self.assertEqual(self.application_state(), before)
            return
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        self.assertEqual(data, native_data)
        edges = data["direct_observed_impact"]["consumers"]
        self.assertEqual({edge["materialization_id"] for edge in edges}, ids)
        self.assertEqual(len(edges), len(ids))
        self.assertTrue(all(edge["input_name"] == "value" for edge in edges))
        self.assertTrue(all(edge["proof"]["producer_command_id"] == tasks["produce"]["command_id"] and
                            edge["producer_command_id"] == tasks["consume"]["command_id"] and
                            edge["proof"]["producer_output_name"] == "result" for edge in edges))
        data_bytes = len(json.dumps(data, sort_keys=True, separators=(",", ":")).encode())
        self.assertLess(data_bytes + 1, len(result.stdout))
        if cap := os.environ.get("FLOW_REPAIR_GATE_PROFILE_CAP"):
            self.assertEqual(len(result.stdout), int(cap))
        self.assertEqual(self.application_state(), before)
        print(f"repair_many_response_bytes={len(result.stdout)} data_bytes={data_bytes} workflow_response_bytes={len(run.stdout.encode())}")
