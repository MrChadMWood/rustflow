"""Real partitioned acceptance and observed consumer for passive repair evidence."""

import json
import hashlib
import os
from pathlib import Path
import shutil
import unittest

import test_partition_completeness as coverage_fixture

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

    def setUp(self):
        self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        coverage_fixture.PartitionCompleteness.setUp(self)

    def test_partitioned_accepted_producer_has_exact_observed_consumer(self):
        _, space = self.space(["a"])
        self.source.write_text('''from flow_sdk import DAG, asset, AssetKey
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
