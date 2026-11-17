"""Fresh native CLI / ordinary Python producer integration, no positive SQL."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))
from flow_sdk.observations import publish_completed_event


class LocalObservation(unittest.TestCase):
    def setUp(self):
        base = Path(os.environ["OBSERVATION_FIXTURE_ROOT"])
        self.root = Path(tempfile.mkdtemp(prefix="native-", dir=base))
        self.source = self.root / "source"
        self.source.mkdir(mode=0o700)
        self.workspace = self.root / "workspace"
        self.flow = os.environ["FLOW"]
        self.number = 0
        self.reg = dict(schema_version=1, source_id="s", channel_id="c", scope_revision="1",
                        producer_registration_id="p1", producer_id="p", generation_id="g",
                        wire="rf-local-files-single-event-dev/1",
                        event_schema_bundle_digest="sha256:" + hashlib.sha256(
                            (ROOT / "schemas/observation-run-event-dev-v1.schema.json").read_bytes()).hexdigest(),
                        capture_policy="EXACT_NONSECRET_OBSERVATION_V1",
                        event_key_contract="rf-exact-event-key/1", producer_order_contract=None,
                        required_facets=[], retry_policy="immutable-once-per-scan/1")
        self.registration = self.root / "registration.json"
        self.registration.write_text(json.dumps(self.reg))
        self.event = json.dumps(dict(eventType="COMPLETE", eventTime="2026-11-17T00:00:00Z",
                                    run=dict(runId="00000000-0000-0000-0000-000000000001"),
                                    job=dict(namespace="n", name="j"), producer="urn:p",
                                    schemaURL="urn:rustflow:openlineage:run-event-dev:1"),
                                separators=(",", ":")).encode()

    def intent(self):
        self.number += 1
        return "command:r128:" + format(self.number, "032x")

    def call(self, action, *, expect=0, **flags):
        args = [self.flow, "observation", action, "--workspace", str(self.workspace),
                "--profile", str(ROOT / "profiles/candidates/builder-linux.json"),
                "--candidate-profile", "--json"]
        for name, value in flags.items():
            args.extend(["--" + name.replace("_", "-"), str(value)])
        result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
        tag = f"{len(list(self.root.glob('command-*.json'))):03}-{action}"
        (self.root / ("command-" + tag + ".json")).write_bytes(result.stdout)
        (self.root / ("stderr-" + tag + ".txt")).write_bytes(result.stderr)
        self.assertEqual(result.returncode, expect, (args, result.stdout, result.stderr))
        return json.loads(result.stdout)

    def initialize(self):
        self.call("init-development", intent=self.intent())
        self.source_intent = self.intent()
        self.call("register", intent=self.source_intent, directory=self.source, registration=self.registration)

    def publish(self, name, event=None, key=None):
        return publish_completed_event(self.source, self.reg, self.event if event is None else event,
                                       locator=name + ".json", list_locator=name + ".rf-list.json",
                                       immutable_version=hashlib.sha256(name.encode()).hexdigest()[:32], event_id=key)

    def scan(self):
        intent = self.intent()
        response = self.call("list", intent=intent, source_intent=self.source_intent,
                             directory=self.source, limit=128)
        return intent, response

    def test_complete_replay_multiplicity_key_conflict_and_cold_inspection(self):
        self.publish("a")
        self.initialize()
        scan, _ = self.scan()
        first = self.intent()
        self.call("replay", intent=first, cursor=scan, index=0, directory=self.source)
        self.call("replay", intent=self.intent(), cursor=scan, index=0, directory=self.source)
        data = self.call("inspect")["data"]
        self.assertEqual(len(data["receipts"]), 1)
        self.assertIsNone(data["applied_cut"])
        self.publish("b")
        scan, _ = self.scan()
        self.call("replay", intent=self.intent(), cursor=scan, index=1, directory=self.source)
        self.assertEqual(len(self.call("inspect")["data"]["receipts"]), 2)
        self.publish("c", key="key")
        self.publish("d", key="key")
        self.publish("e", self.event.replace(b'"COMPLETE"', b'"FAIL"'), key="key")
        scan, _ = self.scan()
        for index in [2, 3, 4]:
            self.call("replay", intent=self.intent(), cursor=scan, index=index, directory=self.source)
        data = self.call("inspect")["data"]
        self.assertEqual(len(data["receipts"]), 5)
        self.assertEqual(len(data["conflicting_logical_keys"]), 1)
        moved = self.root / "producer-offline"
        self.source.rename(moved)
        self.call("replay", intent=first, cursor="command:r128:" + format(3, "032x"), index=0, directory=self.source)
        data = self.call("inspect")["data"]
        self.assertTrue(all(r["replay_capability"] == "ORIGINAL_RETAINED" for r in data["receipts"]))

    def test_readonly_single_receipt_original_intent_and_source_free_inspection(self):
        self.publish("readonly")
        for path in self.source.iterdir():
            path.chmod(0o444)
        self.source.chmod(0o555)

        def source_state():
            result = {}
            for path in [self.source, *sorted(self.source.iterdir())]:
                stat = path.stat()
                result[path.name] = (stat.st_mode, stat.st_uid, stat.st_gid,
                                     stat.st_ino, stat.st_nlink, stat.st_size,
                                     stat.st_mtime_ns, stat.st_ctime_ns,
                                     None if path.is_dir() else path.read_bytes())
            return result

        before = source_state()
        self.initialize()
        scan, _ = self.scan()
        original = self.intent()
        first = self.call("replay", intent=original, cursor=scan, index=0, directory=self.source)
        duplicate = self.call("replay", intent=self.intent(), cursor=scan, index=0, directory=self.source)
        self.assertEqual(first["data"]["receipts"], duplicate["data"]["receipts"])
        self.assertEqual(before, source_state())
        self.source.rename(self.root / "producer-offline")
        retry = self.call("replay", intent=original, cursor=scan, index=0, directory=self.source)
        self.assertEqual(first["data"]["receipts"], retry["data"]["receipts"])
        self.assertEqual(retry["data"]["source_access"], "NOT_REQUIRED")
        inspected = self.call("inspect")["data"]
        self.assertEqual(len(inspected["receipts"]), 1)
        receipt = inspected["receipts"][0]
        self.assertEqual(receipt["raw_event_utf8"].encode(), self.event)
        self.assertEqual(receipt["replay_capability"], "ORIGINAL_RETAINED")
        self.assertIsNone(inspected["applied_cut"])
        native = receipt["native"]
        self.assertEqual(native["record"]["payload"]["data"],
                         {"stage_intent": native["stage"]["receipt"]["intent_id"]})


if __name__ == "__main__":
    unittest.main()
