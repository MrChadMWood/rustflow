"""Fresh native CLI / ordinary Python producer integration, no positive SQL."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import tracemalloc
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))
from flow_sdk.observations import _canonical, _canonical_size_bounded, publish_completed_event, publish_empty_list


class ProducerAdmission(unittest.TestCase):
    def test_size_matches_canonical_unicode_and_nested_values(self):
        values = [None, True, -9007199254740991, 'é😀\n"\\\x00',
                  {"😀": ["x" * 513, {"\ue000": False}], "a": 1}]
        for value in values:
            with self.subTest(value=value):
                expected = len(_canonical(value).encode("utf-8"))
                self.assertEqual(_canonical_size_bounded(value, expected), expected)
                with self.assertRaisesRegex(ValueError, "RESOURCE_LIMIT"):
                    _canonical_size_bounded(value, expected - 1)

    def test_boundary_refusal_and_no_clobber(self):
        reg = dict(capture_policy="EXACT_NONSECRET_OBSERVATION_V1",
                   wire="rf-local-files-single-event-dev/1", source_id="é\n😀",
                   producer_id="p", generation_id="g", event_schema_bundle_digest="sha256:" + "a" * 64)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for empty in (True, False):
                def publish(limit, suffix):
                    if empty:
                        return publish_empty_list(root, reg, list_locator=suffix + ".rf-list.json", maximum_bytes=limit)
                    return publish_completed_event(root, reg, b"{}", locator="event-" + suffix,
                                                   list_locator=suffix + ".rf-list.json",
                                                   immutable_version="a" * 32, maximum_bytes=limit)
                publish(4096, "a" + str(empty))
                raw = (root / ("a" + str(empty) + ".rf-list.json")).read_bytes()
                parsed = json.loads(raw)
                self.assertEqual(raw, _canonical(parsed).encode("utf-8"))
                payload = _canonical(parsed["payload"]).encode("utf-8")
                preimage = b"localflow\0\0\1\0\10contract" + len(payload).to_bytes(8, "big") + payload
                self.assertEqual(parsed["document_id"], "contract:sha256:" + hashlib.sha256(preimage).hexdigest())
                # Same-length locators make the exact boundary independent of name.
                before = {p.name: p.read_bytes() for p in root.iterdir()}
                with self.assertRaisesRegex(ValueError, "RESOURCE_LIMIT"):
                    publish(len(raw) - 1, "b" + str(empty))
                self.assertEqual(before, {p.name: p.read_bytes() for p in root.iterdir()})
                publish(len(raw), "c" + str(empty))
                self.assertEqual(len((root / ("c" + str(empty) + ".rf-list.json")).read_bytes()), len(raw))
                with self.assertRaises(FileExistsError):
                    publish(len(raw), "a" + str(empty))
                self.assertEqual((root / ("a" + str(empty) + ".rf-list.json")).read_bytes(), raw)
            existing = (root / "aFalse.rf-list.json").read_bytes()
            with self.assertRaises(FileExistsError):
                publish_completed_event(root, reg, b"{}", locator="new-event",
                                        list_locator="aFalse.rf-list.json",
                                        immutable_version="b" * 32, maximum_bytes=4096)
            self.assertEqual((root / "aFalse.rf-list.json").read_bytes(), existing)
            self.assertEqual((root / "new-event").read_bytes(), b"{}")

    def test_large_registration_refused_without_large_preparation(self):
        reg = dict(capture_policy="EXACT_NONSECRET_OBSERVATION_V1",
                   wire="rf-local-files-single-event-dev/1", source_id="x" * 8_000_000,
                   producer_id="p", generation_id="g", event_schema_bundle_digest="d")
        with tempfile.TemporaryDirectory() as directory:
            tracemalloc.start()
            try:
                for empty in (True, False):
                    with self.assertRaisesRegex(ValueError, "RESOURCE_LIMIT"):
                        if empty:
                            publish_empty_list(directory, reg, list_locator="a.rf-list.json")
                        else:
                            publish_completed_event(directory, reg, b"{}", locator="event",
                                                    list_locator="a.rf-list.json")
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertLess(peak, 200_000)
            self.assertEqual(list(Path(directory).iterdir()), [])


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
                "--profile", str(ROOT / "profiles/candidates" / os.environ.get("OBSERVATION_PROFILE", "builder-linux.json")),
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

    def inspect_all(self):
        receipts = []
        cursor = None
        while True:
            page = self.call("inspect", **({"cursor": cursor} if cursor else {}))["data"]
            receipts.extend(page["receipts"])
            cursor = page["next_cursor"]
            if cursor is None:
                self.assertTrue(page["complete_at_cut"])
                return dict(receipts=receipts, applied_cut=page["applied_cut"])

    def test_complete_replay_multiplicity_key_conflict_and_cold_inspection(self):
        self.publish("a")
        self.initialize()
        scan, _ = self.scan()
        first = self.intent()
        self.call("replay", intent=first, cursor=scan, index=0, directory=self.source)
        self.call("replay", intent=self.intent(), cursor=scan, index=0, directory=self.source)
        data = self.inspect_all()
        self.assertEqual(len(data["receipts"]), 1)
        self.assertIsNone(data["applied_cut"])
        self.publish("b")
        scan, _ = self.scan()
        self.call("replay", intent=self.intent(), cursor=scan, index=1, directory=self.source)
        self.assertEqual(len(self.inspect_all()["receipts"]), 2)
        self.publish("c", key="key")
        self.publish("d", key="key")
        self.publish("e", self.event.replace(b'"COMPLETE"', b'"FAIL"'), key="key")
        scan, _ = self.scan()
        for index in [2, 3, 4]:
            self.call("replay", intent=self.intent(), cursor=scan, index=index, directory=self.source)
        data = self.inspect_all()
        self.assertEqual(len(data["receipts"]), 5)
        keyed = [r for r in data["receipts"] if r["native"]["stage"]["record"]["payload"]["data"]["logical_key"] is not None]
        ids = [r["native"]["receipt"]["intent_id"] for r in keyed]
        self.assertEqual(self.call("compare", left=ids[0], right=ids[1])["data"]["status"], "SAME_LOGICAL_EVENT")
        self.assertEqual(self.call("compare", left=ids[0], right=ids[2])["data"]["status"], "CONFLICT")
        moved = self.root / "producer-offline"
        self.source.rename(moved)
        self.call("replay", intent=first, cursor="command:r128:" + format(3, "032x"), index=0, directory=self.source)
        data = self.inspect_all()
        self.assertTrue(all(r["replay_capability"] == "ORIGINAL_RETAINED" for r in data["receipts"]))

    def test_readonly_single_receipt_original_intent_and_source_free_inspection(self):
        options = dict(locator="readonly.json", list_locator="readonly.rf-list.json",
                       immutable_version=hashlib.sha256(b"readonly").hexdigest()[:32])
        with tempfile.TemporaryDirectory() as sizing:
            publish_completed_event(sizing, self.reg, self.event, **options)
            boundary = (Path(sizing) / options["list_locator"]).stat().st_size
        publish_completed_event(self.source, self.reg, self.event, maximum_bytes=boundary, **options)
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
        alias = self.intent()
        duplicate = self.call("replay", intent=alias, cursor=scan, index=0, directory=self.source)
        self.assertEqual(first["data"]["receipts"], duplicate["data"]["receipts"])
        self.assertEqual(before, source_state())
        self.source.rename(self.root / "producer-offline")
        retry = self.call("replay", intent=original, cursor=scan, index=0, directory=self.source)
        self.assertEqual(first["data"]["receipts"], retry["data"]["receipts"])
        self.assertEqual(retry["data"]["source_access"], "NOT_REQUIRED")
        alias_retry = self.call("replay", intent=alias, cursor=scan, index=0, directory=self.source)
        self.assertEqual(alias_retry["data"]["receipts"], first["data"]["receipts"])
        self.assertEqual(alias_retry["data"]["source_access"], "NOT_REQUIRED")
        collision = self.call("replay", intent=alias, cursor=scan, index=1,
                              directory=self.source, expect=7)
        self.assertEqual(collision["error"]["code"], "INTENT_COLLISION")
        inspected = self.call("inspect")["data"]
        self.assertEqual(len(inspected["receipts"]), 1)
        receipt = inspected["receipts"][0]
        self.assertEqual(receipt["raw_event_utf8"].encode(), self.event)
        self.assertEqual(receipt["replay_capability"], "ORIGINAL_RETAINED")
        self.assertIsNone(inspected["applied_cut"])
        native = receipt["native"]
        self.assertEqual(native["record"]["payload"]["data"],
                          {"stage_intent": native["stage"]["receipt"]["intent_id"]})

    def test_exact_boundary_completed_list_native_replay(self):
        options = dict(locator="event.json", list_locator="event.rf-list.json",
                       immutable_version="a" * 32)
        with tempfile.TemporaryDirectory() as sizing:
            publish_completed_event(sizing, self.reg, self.event, **options)
            expected = (Path(sizing) / options["list_locator"]).read_bytes()
        publish_completed_event(self.source, self.reg, self.event,
                                maximum_bytes=len(expected), **options)
        self.assertEqual((self.source / options["list_locator"]).read_bytes(), expected)
        self.initialize()
        scan, _ = self.scan()
        result = self.call("replay", intent=self.intent(), cursor=scan, index=0, directory=self.source)
        self.assertEqual(len(result["data"]["receipts"]), 1)

    def test_empty_list_durable_source_free_completion(self):
        with tempfile.TemporaryDirectory() as sizing:
            publish_empty_list(sizing, self.reg, list_locator="empty.rf-list.json")
            boundary = (Path(sizing) / "empty.rf-list.json").stat().st_size
        publish_empty_list(self.source, self.reg, list_locator="empty.rf-list.json", maximum_bytes=boundary)
        self.initialize()
        scan, _ = self.scan()
        intent = self.intent()
        result = self.call("replay", intent=intent, cursor=scan, index=0, directory=self.source)
        self.assertEqual(result["data"]["receipts"], [])
        self.source.rename(self.root / "producer-offline")
        retry = self.call("replay", intent=intent, cursor=scan, index=0, directory=self.source)
        self.assertEqual(retry["data"]["source_access"], "NOT_REQUIRED")
        self.assertEqual(retry["data"]["list_outcome"]["record"]["payload"]["data"]["status"], "INGESTED_LIST")
        self.assertEqual(self.inspect_all()["receipts"], [])

    def test_unsafe_candidate_durable_outcome_and_later_progress(self):
        (self.source / "a.rf-list.json").symlink_to(self.root / "absent")
        self.publish("b")
        self.initialize()
        scan, _ = self.scan()
        intent = self.intent()
        failed = self.call("replay", intent=intent, cursor=scan, index=0,
                           directory=self.source, expect=2)
        self.assertEqual(failed["error"]["code"], "OBSERVATION_SOURCE_UNAVAILABLE")
        outcome = self.call("intent", intent=intent)["data"]
        self.assertEqual(outcome["record"]["payload"]["data"]["status"], "INCOMPLETE")
        self.call("replay", intent=self.intent(), cursor=scan, index=1, directory=self.source)
        self.source.rename(self.root / "producer-offline")
        retry = self.call("replay", intent=intent, cursor=scan, index=0,
                          directory=self.source, expect=2)
        self.assertEqual(retry["error"]["code"], "OBSERVATION_SOURCE_UNAVAILABLE")
        self.assertEqual(len(self.inspect_all()["receipts"]), 1)

    def test_cold_lookup_corruption_refuses_owned_copies(self):
        self.publish("a")
        self.initialize()
        scan, _ = self.scan()
        intent = self.intent()
        receipt = self.call("replay", intent=intent, cursor=scan, index=0,
                            directory=self.source)["data"]["receipts"][0]
        birth = int(receipt["receipt"]["committed_sequence"])
        original = self.workspace
        mutations = {
            "missing-primary-fact": ("DELETE FROM facts WHERE sequence=?", (birth,)),
            "missing-primary-projection": ("DELETE FROM read_projection_versions WHERE projection_name='observation-v1' AND entity_key=?", (intent,)),
            "missing-key-fact": ("DELETE FROM facts WHERE sequence=?", (birth + 1,)),
            "missing-key-projection": ("DELETE FROM read_projection_versions WHERE projection_name='observation-key-v2' AND valid_from=?", (birth + 1,)),
            "wrong-key-entity": ("UPDATE facts SET entity_id='wrong' WHERE sequence=?", (birth + 1,)),
            "wrong-key-birth": ("UPDATE facts SET causal_sequence=1 WHERE sequence=?", (birth + 1,)),
            "wrong-key-body": ("UPDATE facts SET canonical_body=CAST('{}' AS BLOB) WHERE sequence=?", (birth + 1,)),
            "orphan-record": ("DELETE FROM intents WHERE intent_id=?", (intent,)),
            "missing-record": ("DELETE FROM records WHERE record_id=?", (receipt["receipt"]["record_id"],)),
            "orphan-primary-projection": ("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key||'-orphan',valid_from,valid_to,tombstone,body,body_digest FROM read_projection_versions WHERE projection_name='observation-v1' AND entity_key=?", (intent,)),
            "orphan-key-projection": ("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key||'-orphan',valid_from,valid_to,tombstone,body,body_digest FROM read_projection_versions WHERE projection_name='observation-key-v2' AND valid_from=?", (birth + 1,)),
            "superseded-key-projection": ("UPDATE read_projection_versions SET valid_to=valid_from+1 WHERE projection_name='observation-key-v2' AND valid_from=?", (birth + 1,)),
            "wrong-key-projection-version": ("UPDATE read_projection_versions SET projection_version='1' WHERE projection_name='observation-key-v2' AND valid_from=?", (birth + 1,)),
            "malformed-primary-json": ("UPDATE facts SET canonical_body=CAST('{bad' AS BLOB) WHERE sequence=?", (birth,)),
            "extra-key-fact": ("INSERT INTO facts SELECT sequence+1000,incarnation,owner_generation,entity_id,kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?", (birth + 1,)),
        }
        for name, (sql, args) in mutations.items():
            with self.subTest(name=name):
                self.workspace = self.root / name
                shutil.copytree(original, self.workspace)
                # SQL is confined to fixture-owned negative copies. The native
                # positive and its source remain intact and are rechecked below.
                with closing(sqlite3.connect(self.workspace / "metadata.sqlite")) as connection:
                    with connection:
                        connection.execute(sql, args)
                result = self.call("inspect", expect=10)
                self.assertEqual(result["error"]["code"], "CORRUPT_STORE")
                missing = self.call("intent", intent="command:r128:" + "f" * 32, expect=10)
                self.assertEqual(missing["error"]["code"], "CORRUPT_STORE")
        self.workspace = original
        self.assertEqual(len(self.inspect_all()["receipts"]), 1)

    def test_unqualified_event_ids_preserve_multiplicity(self):
        self.reg["event_key_contract"] = None
        self.registration.write_text(json.dumps(self.reg))
        self.publish("a", key="same-unqualified-id")
        self.publish("b", key="same-unqualified-id")
        self.initialize()
        scan, _ = self.scan()
        ids = [self.intent(), self.intent()]
        for index, intent in enumerate(ids):
            self.call("replay", intent=intent, cursor=scan, index=index, directory=self.source)
        receipts = self.inspect_all()["receipts"]
        self.assertEqual(len(receipts), 2)
        self.assertTrue(all(r["native"]["stage"]["record"]["payload"]["data"]["logical_key"] is None
                            for r in receipts))
        self.assertEqual(self.call("compare", left=ids[0], right=ids[1])["data"]["status"], "INCOMPARABLE")

    def test_opaque_number_lexemes_remain_exact_conflicts(self):
        event = json.loads(self.event)
        event["run"]["facets"] = {"opaque": {"_producer": "urn:p", "_schemaURL": "urn:opaque", "value": "NUMBER"}}
        template = json.dumps(event, separators=(",", ":")).encode()
        first = template.replace(b'"NUMBER"', b'1.0000000000000000000000000000000000000001')
        second = template.replace(b'"NUMBER"', b'1.0000000000000000000000000000000000000002')
        self.publish("a", first, key="key")
        self.publish("b", second, key="key")
        self.initialize()
        scan, _ = self.scan()
        ids = [self.intent(), self.intent()]
        for index, intent in enumerate(ids):
            self.call("replay", intent=intent, cursor=scan, index=index, directory=self.source)
        self.assertEqual(self.call("compare", left=ids[0], right=ids[1])["data"]["status"], "CONFLICT")
        self.assertEqual([r["raw_event_utf8"].encode() for r in self.inspect_all()["receipts"]], [first, second])

    def test_malformed_changed_and_unknown_schema_durable_outcomes(self):
        # Separate fresh invocations/fixtures retain each failed producer version;
        # a valid later candidate must remain usable in the same frozen scan.
        for mode in ("malformed-list", "malformed-event", "unknown-schema", "changed-list"):
            with self.subTest(mode=mode):
                case = LocalObservation()
                case.setUp()
                if mode == "malformed-list":
                    (case.source / "a.rf-list.json").write_bytes(b'{"invalid":')
                else:
                    event = b'{"invalid":' if mode == "malformed-event" else case.event
                    if mode == "unknown-schema":
                        event = event.replace(b"urn:rustflow:openlineage:run-event-dev:1", b"urn:unknown")
                    case.publish("a", event)
                case.publish("b")
                case.initialize()
                scan, _ = case.scan()
                if mode == "changed-list":
                    path = case.source / "a.rf-list.json"
                    path.write_bytes(path.read_bytes() + b"\n")
                intent = case.intent()
                result = case.call("replay", intent=intent, cursor=scan, index=0,
                                   directory=case.source, expect=2)
                expected = "CHANGED" if mode == "changed-list" else "CORRUPT"
                self.assertEqual(result["error"]["code"], "OBSERVATION_SOURCE_" + expected)
                outcome = case.call("intent", intent=intent)["data"]["record"]["payload"]["data"]
                self.assertEqual(outcome["status"], expected)
                self.assertIsNone(outcome["empty_list"])
                self.assertEqual(outcome["receipt_intents"], [])
                case.call("replay", intent=case.intent(), cursor=scan, index=1, directory=case.source)
                case.source.rename(case.root / "source-offline")
                retry = case.call("replay", intent=intent, cursor=scan, index=0,
                                  directory=case.source, expect=2)
                self.assertEqual(retry["error"]["code"], result["error"]["code"])
                self.assertEqual(len(case.inspect_all()["receipts"]), 1)

    def test_oversized_candidate_does_not_renew_budget_or_store_raw_outcome(self):
        (self.source / "a.rf-list.json").write_bytes(b"x" * 1025)
        self.publish("b")
        self.initialize()
        scan, _ = self.scan()
        intent = self.intent()
        result = self.call("replay", intent=intent, cursor=scan, index=0, directory=self.source, expect=8)
        self.assertEqual(result["error"]["code"], "RESOURCE_LIMIT")
        missing = self.call("intent", intent=intent, expect=2)
        self.assertEqual(missing["error"]["code"], "OBSERVATION_INTENT_MISSING")
        self.call("replay", intent=self.intent(), cursor=scan, index=1, directory=self.source)
        self.assertEqual(len(self.inspect_all()["receipts"]), 1)


if __name__ == "__main__":
    unittest.main()
