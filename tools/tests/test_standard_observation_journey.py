"""Run the local journey with the installed wheel and FLOW_INSTALLED_OBSERVATION."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import selectors
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from flow_sdk.observations import (
    _canonical,
    publish_indexed_segment,
    publish_openlineage_append,
    publish_openlineage_segment,
)

ROOT = Path(__file__).resolve().parents[2]
FLOW = os.environ.get("FLOW_BINARY")
INSTALLED_FLOW = os.environ.get("FLOW_INSTALLED_OBSERVATION")
PINNED_READER = os.environ.get("FLOW_PINNED_OBSERVATION_TEST_BINARY")
SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
FACET = "https://openlineage.io/spec/facets/"
LIFECYCLE = FACET + "1-0-0/LifecycleStateChangeDatasetFacet.json"
RUN = {"runId": "00000000-0000-0000-0000-000000000001"}


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def event(family, *, event_time="2026-11-01T00:00:00Z", **fields):
    return json.dumps(dict(schemaURL=f"{SCHEMA}#/$defs/{family}", producer="urn:test:emitter",
                            eventTime=event_time, **fields), separators=(",", ":")).encode()


def named(name, **fields):
    return dict(namespace="warehouse", name=name, **fields)


def lifecycle_event(change, *, phase="OTHER", schema=LIFECYCLE):
    facet = dict(_producer="urn:test:lifecycle", _schemaURL=schema, **change)
    raw = event("RunEvent", eventType=phase, run=RUN, job=named("build"),
                outputs=[named("renamed", facets={"lifecycleStateChange": facet})])
    return raw, json.dumps(facet, separators=(",", ":")).encode()


def intent(number):
    return f"command:r128:{number:032x}"


@unittest.skipUnless(INSTALLED_FLOW or FLOW, "set FLOW_INSTALLED_OBSERVATION or FLOW_BINARY")
class StandardObservationJourney(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "source"
        self.source.mkdir(mode=0o700)
        if INSTALLED_FLOW:
            response = self.call("init-indexed-development", intent=intent(1))
            self.profile_id = response["operational_profile_id"]
            self.bundle_digest = response["openlineage_bundle_digest"]
            self.assertEqual(
                self.call("init-indexed-development", intent=intent(1)), response,
            )
            return
        self.profile = self.root / "profile.json"
        p = json.loads((ROOT / "profiles/candidates/prepared-python-linux-dx008.json").read_bytes())
        del p["profile_id"]
        p["limits"].update(observation_object_bytes="16384", observation_frame_bytes="16384",
                           observation_staging_bytes="65536", observation_invocation_work="300000",
                           parser_work="32000000", parser_memory_bytes="268435456", reader_lifetime_ms="10000")
        raw = _canonical(p).encode()
        p["profile_id"] = "profile:" + digest(b"localflow\0\0\1\0\7profile" + len(raw).to_bytes(8, "big") + raw)
        self.profile.write_text(_canonical(p))
        self.profile_id = p["profile_id"]
        self.bundle_digest = digest(
            (ROOT / "crates/flow-model/src/observation/event/openlineage-2-0-2-support.json").read_bytes()
        )
        self.call("init-indexed-development", intent=intent(1))

    def invoke(self, action, *, response_sink=None, **options):
        if INSTALLED_FLOW:
            command, operands = {
                "init-indexed-development": ("init", ("intent",)),
                "indexed-register": ("register", ("intent", "directory", "registration")),
                "indexed-catalog": ("catalog", ("intent", "sources")),
                "indexed-step": ("step", ("intent", "catalog", "directory")),
                "indexed-inspect": ("inspect", ("catalog",)),
                "indexed-lineage-snapshot": ("lineage-snapshot", ("catalog", "source_intent")),
                "intent": ("intent", ("intent",)),
            }[action]
            args = [str(Path(INSTALLED_FLOW).resolve()), "observation", command, str(self.root / "store")]
            for key in operands:
                value = options[key]
                args.extend(value if key == "sources" and isinstance(value, tuple) else (str(value),))
            env = dict(os.environ)
            env.pop("PYTHONPATH", None)
            result = subprocess.run(
                args, cwd=self.root, env=env,
                stdout=subprocess.PIPE if response_sink is None else response_sink,
                stderr=subprocess.PIPE, check=False, timeout=30,
            )
            if response_sink is not None:
                return result, None
            if result.returncode:
                self.assertEqual(result.stdout, b"")
                self.assertRegex(result.stderr, rb"\Aflow-local: [A-Z_0-9]+\n\Z")
                code = result.stderr.decode().strip().removeprefix("flow-local: ")
                return result, {"data": None, "error": {"code": code}}
            self.assertEqual(result.stderr, b"")
            return result, {"data": json.loads(result.stdout)}
        args = [str(Path(FLOW).resolve()), "observation", action, "--json", "--candidate-profile",
                "--profile", str(self.profile), "--workspace", str(self.root / "store")]
        for key, value in options.items():
            if key == "sources" and isinstance(value, tuple):
                value = ",".join(value)
            args += [f"--{key.replace('_', '-')}", str(value)]
        result = subprocess.run(args, capture_output=True, check=False, timeout=30)
        response = json.loads(result.stdout)
        self.assertEqual(response["outcomes"]["publication"], "NOT_APPLICABLE")
        self.assertEqual(response["outcomes"]["execution"], "NOT_APPLICABLE")
        return result, response

    def call(self, action, **options):
        result, response = self.invoke(action, **options)
        self.assertEqual(result.returncode, 0, (action, response, result.stderr))
        return response["data"]

    def register(self, framing):
        reg = dict(wire="rf-local-indexed-observation-dev/1", generation_id="generation", producer_id="publisher",
                   source=dict(schema_version=1, profile="INDEXED_BATCHES/1", source_id="source", locator_scope="direct-local-files",
                               privacy_policy_id="EXACT_NONSECRET_OBSERVATION_V1", source_policy_id="immutable-generation/1",
                               operational_profile_id=self.profile_id, producer_registration_id="registered-publisher"),
                   head_locator="head.json", producer_order_contract="rf-generation-u64-order/1",
                   event_key_contract="rf-generation-event-key/1" if framing == "envelope" else None,
                   event_schema_bundle_digest=self.bundle_digest, facet_schema_bundle_digest=self.bundle_digest,
                   required_facets=[],
                   head_policy="exclusive-owner-replace/1", framing=f"openlineage-2-0-2-{framing}/1")
        path = self.root / "registration.json"
        path.touch(mode=0o600)
        path.write_text(_canonical(reg))
        self.call("indexed-register", intent=intent(2), directory=self.source, registration=path)
        self.call("indexed-catalog", intent=intent(3), directory=self.source, sources=intent(2))
        return reg

    def test_two_local_sources_keep_independent_applied_receipts(self):
        a, b = intent(2), intent(8)
        order = [b, a]  # Keep the caller's order, rather than sorting by intent.
        reg_a = self.register("jsonl")
        dir_b = self.root / "second"
        dir_b.mkdir(mode=0o700)
        reg_b = dict(reg_a, source=dict(reg_a["source"], source_id="second-source",
                                      producer_registration_id="second-owner-registration"))
        pin = self.root / "second.json"
        pin.touch(mode=0o600)
        pin.write_text(_canonical(reg_b))
        self.call("indexed-register", intent=b, directory=dir_b, registration=pin)
        if INSTALLED_FLOW:
            # A second intent is not an independent source if it names the
            # same directory grant, even with different registration labels.
            alias = intent(90)
            alias_pin = self.root / "alias.json"
            alias_pin.touch(mode=0o600)
            alias_pin.write_text(_canonical(dict(reg_b, source=dict(
                reg_b["source"], source_id="alias-source", producer_registration_id="alias-owner",
            ))))
            self.call("indexed-register", intent=alias, directory=self.source, registration=alias_pin)
            for sources in ((a, a), (a, alias)):
                result, error = self.invoke("indexed-catalog", intent=intent(91), directory=self.source,
                                            sources=sources)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(error["error"]["code"], "OBSERVATION_SCOPE_MISMATCH")
        catalog = intent(9)
        selected = self.call("indexed-catalog", intent=catalog, directory=self.source, sources=tuple(order))
        self.assertEqual(selected["record"]["payload"]["data"]["sources"], order)
        self.assertEqual(self.call("intent", intent=catalog), selected)

        directories = {a: self.source, b: dir_b}
        registrations = {a: reg_a, b: reg_b}
        heads = {a: None, b: None}

        def publish(source, raw, locator, *, seal=False):
            heads[source] = publish_openlineage_segment(
                directories[source], registrations[source], raw, locator=locator,
                previous_head=heads[source], seal=seal,
            )

        def next_source():
            view = self.call("indexed-inspect", catalog=catalog)
            self.assertIs(view["native_authority"], False)
            latest = view["latest_turn"]
            if latest is None:
                return order[0]
            receipt = self.call("intent", intent=latest["intent_id"])
            self.assertEqual(receipt["record"]["record_id"], latest["record_id"])
            return order[int(receipt["record"]["payload"]["data"]["next_source"])]

        def turn(n, source, status, directory=None):
            self.assertEqual(next_source(), source)
            response = self.call("indexed-step", intent=intent(n), catalog=catalog,
                                 directory=directories[source] if directory is None else directory)
            receipt = response["turn"]
            data = receipt["record"]["payload"]["data"]
            self.assertEqual(data["source_intent"], source)
            self.assertEqual(data["status"], status)
            self.assertEqual(response["lists"], "0")
            return response, data

        def snapshot(source):
            view = self.call("indexed-lineage-snapshot", catalog=catalog, source_intent=source)
            self.assertIs(view["native_authority"], False)
            self.assertEqual(view["source_intent"], source)
            return view

        # Same reported producer, job, dataset names and event bytes at both
        # roots. Only the enrolled registration supplies their attribution.
        shared = self.snapshot_fixture("orders") + b"\n"
        publish(a, shared, "orders.jsonl")
        publish(b, shared, "orders.jsonl")
        _, wrong = turn(10, b, "POISON", directory=self.source)
        self.assertEqual(wrong["retry_key"]["outcome"], "OBSERVATION_SCOPE_MISMATCH")
        self.assertEqual((wrong["capture_bytes"], wrong["occurrences"]), ("", []))
        self.assertIsNone(snapshot(b)["applied_progress"])
        original_a, applied_a = turn(11, a, "APPLIED")
        original_b, applied_b = turn(12, b, "APPLIED")
        applied_by_source = {a: [applied_a], b: [applied_b]}
        for source, applied in ((a, applied_a), (b, applied_b)):
            self.assertEqual(applied["capture_bytes"].encode("latin1"), shared)
            [occurrence] = applied["occurrences"]
            self.assertEqual(occurrence["physical"][0], registrations[source]["source"]["source_id"])
            self.assertEqual(occurrence["payload_digest"], digest(shared[:-1]))
        self.assertNotEqual(applied_a["occurrences"][0]["physical"], applied_b["occurrences"][0]["physical"])

        aside = dir_b.rename(self.root / "second-offline")
        b_before = snapshot(b)["applied_progress"]
        turn(13, a, "UNCHANGED")
        unavailable, rejected = turn(14, b, "POISON_UNCHANGED")
        self.assertEqual(unavailable["source_access"], "UNAVAILABLE_OR_UNSAFE")
        self.assertEqual(rejected["occurrences"], [])
        self.assertEqual(snapshot(b)["applied_progress"], b_before)
        late = self.snapshot_fixture("orders", "2025-01-01") + b"\n"
        publish(a, late, "late.jsonl")
        _, late_a = turn(15, a, "APPLIED")
        applied_by_source[a].append(late_a)
        self.assertEqual(snapshot(b)["applied_progress"], b_before)
        aside.rename(dir_b)
        publish(b, late, "late.jsonl")
        late_b_turn, late_b = turn(16, b, "APPLIED")
        applied_by_source[b].append(late_b)
        self.assertEqual(late_b["capture_bytes"].encode("latin1"), late)
        turn(17, a, "UNCHANGED")

        b_latest = snapshot(b)["applied_progress"]
        publish(b, self.snapshot_fixture("must-not-apply") + b"\n{\n", "poison.jsonl")
        _, poison = turn(18, b, "POISON")
        self.assertEqual(poison["retry_key"]["outcome"], "INVALID_OBSERVATION_EVENT")
        self.assertEqual(poison["occurrences"], [])
        self.assertEqual(snapshot(b)["applied_progress"], b_latest)
        sealed = self.snapshot_fixture("orders", "2025-02-01") + b"\n"
        publish(a, sealed, "final.jsonl", seal=True)
        _, final_a = turn(19, a, "APPLIED")
        applied_by_source[a].append(final_a)
        self.assertTrue(final_a["progress"]["closed"])

        self.source.rename(self.root / "first-offline")
        turn(20, b, "POISON_UNCHANGED")
        closed, _ = turn(21, a, "CLOSED")
        self.assertEqual((closed["source_access"], closed["reads"]), ("NOT_REQUIRED", "0"))
        dir_b.rename(self.root / "second-offline")

        for source, applied in applied_by_source.items():
            view = snapshot(source)
            self.assertEqual(view["applied_progress"]["receipt"]["intent_id"], intent(19 if source == a else 16))
            self.assertEqual(view["applied_progress"]["progress"], applied[-1]["progress"])
            self.assertEqual(view["latest_source_turn"]["status"], "CLOSED" if source == a else "POISON_UNCHANGED")
            occurrences = {digest(_canonical(row["physical"]).encode())
                           for receipt in applied for row in receipt["occurrences"]}
            self.assertCountEqual(
                [occurrence for claim in view["edge_claims"] for occurrence in claim["occurrences"]],
                occurrences,
            )
            self.assertEqual({edge["to"]["name"] for claim in view["edge_claims"] for edge in claim["edges"]},
                             {"orders"})
        for n, original in ((11, original_a), (12, original_b), (16, late_b_turn)):
            receipt = original["turn"]
            self.assertEqual(self.call("intent", intent=intent(n)), receipt)
            replay = self.call("indexed-step", intent=intent(n), catalog=catalog, directory=dir_b)
            self.assertEqual(replay, {"source_access": "NOT_REQUIRED", "turn": receipt})
        self.assertEqual(
            self.call("indexed-catalog", intent=catalog, directory=self.source, sources=tuple(order)),
            selected,
        )
        result, error = self.invoke("indexed-catalog", intent=catalog, directory=self.source, sources=(a, b))
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(error["error"]["code"], "INTENT_COLLISION")
        self.assertEqual(next_source(), b)  # Replaying earlier turns did not rotate.
        self.assert_no_execution()

    @unittest.skipUnless(INSTALLED_FLOW, "stock enrollment and dispatch controls")
    def test_installed_crossed_enrollment_source_and_turn_do_not_apply(self):
        reg = self.register("jsonl")
        path = self.root / "registration.json"
        options = dict(intent=intent(20), directory=self.source, registration=path)
        for crossed in (
            dict(reg, source=dict(reg["source"], operational_profile_id="other")),
            dict(reg, source=dict(reg["source"], profile="SEALED_ATTEMPT/1")),
            dict(reg, source=dict(reg["source"], profile="SEALED_ATTEMPT/1", locator_scope="sealed-managed-s3/1"),
                 head_policy="sealed-managed-s3/1", head_locator="sealed-object"),
        ):
            path.write_text(_canonical(crossed))
            result, refused = self.invoke("indexed-register", **options)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(refused["error"]["code"], "UNSUPPORTED_OBSERVATION_CONTRACT")
        path.write_text(_canonical(reg))
        path.chmod(0o644)
        result, refused = self.invoke("indexed-register", **options)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(refused["error"]["code"], "INVALID_OBSERVATION_REGISTRATION")

        first = self.snapshot_fixture("first") + b"\n"
        head = publish_openlineage_segment(self.source, reg, first, locator="first.jsonl")
        applied = self.step(4)["turn"]
        progress = self.lineage_snapshot()["applied_progress"]
        late = self.snapshot_fixture("late", "2025-01-01") + b"\n"
        publish_openlineage_segment(self.source, reg, late, locator="late.jsonl", previous_head=head)
        mirror = self.root / "mirror"
        shutil.copytree(self.source, mirror)
        refused = self.call("indexed-step", intent=intent(5), catalog=intent(3), directory=mirror)
        disposition = refused["turn"]["record"]["payload"]["data"]
        self.assertEqual(disposition["status"], "POISON")
        self.assertEqual(disposition["retry_key"]["outcome"], "OBSERVATION_SCOPE_MISMATCH")
        self.assertEqual(disposition["occurrences"], [])
        self.assertEqual(self.lineage_snapshot()["applied_progress"], progress)
        self.call("indexed-catalog", intent=intent(21), directory=self.source, sources=intent(2))
        result, refused = self.invoke("indexed-step", intent=intent(4), catalog=intent(21), directory=mirror)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(refused["error"]["code"], "INTENT_COLLISION")
        self.assertEqual(self.lineage_snapshot()["applied_progress"], progress)
        late_turn = self.step(6)["turn"]
        self.assertEqual(late_turn["record"]["payload"]["data"]["capture_bytes"].encode("latin1"), late)
        self.source.rename(self.root / "offline")
        self.assertEqual(self.call("intent", intent=intent(4)), applied)
        self.assertEqual(self.step(6)["turn"], late_turn)
        self.assert_no_execution()

    def step(self, n):
        return self.call("indexed-step", intent=intent(n), catalog=intent(3), directory=self.source)

    def overlapping_step(self, n):
        with ThreadPoolExecutor(max_workers=2) as pool:
            requests = [
                pool.submit(self.invoke, "indexed-step", intent=intent(n), catalog=intent(3),
                            directory=self.source)
                for _ in range(2)
            ]
            replies = [request.result() for request in requests]
        applied = []
        replays = []
        for result, response in replies:
            if result.returncode != 0:
                self.assertEqual(response["error"]["code"], "WORKSPACE_BUSY", response)
                self.assertIsNone(response["data"])
            elif response["data"]["source_access"] == "READ_ONLY":
                applied.append(response["data"]["turn"])
            else:
                self.assertEqual(response["data"]["source_access"], "NOT_REQUIRED")
                replays.append(response["data"]["turn"])
        self.assertEqual(len(applied), 1, replies)
        original, = applied
        for turn in replays:
            self.assertEqual(turn, original)
        return original

    def inspect(self):
        view = self.call("indexed-inspect", catalog=intent(3))
        self.assertIs(view["native_authority"], False)
        return view

    def lineage_snapshot(self):
        return self.call("indexed-lineage-snapshot", catalog=intent(3), source_intent=intent(2))

    def segment(self, head):
        raw = (self.source / (head["manifest_digest"][7:] + ".manifest.json")).read_bytes()
        self.assertEqual(digest(raw), head["manifest_digest"])
        segment, = json.loads(raw)["segments"]
        return segment

    def assert_no_execution(self):
        uri = (self.root / "store" / "metadata.sqlite").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM runtime_admissions").fetchone(), (0,))
            self.assertEqual(db.execute("SELECT count(*) FROM task_completions").fetchone(), (0,))

    def assert_same_inspection(self, before):
        after = self.inspect()
        # The indexed-step writer can append administrative facts on open.
        # Require identical observation evidence and receipts, not a fixed db cut.
        self.assertGreaterEqual(int(after.pop("as_of_cut")), int(before["as_of_cut"]))
        self.assertEqual(after, {key: value for key, value in before.items() if key != "as_of_cut"})

    def snapshot_fixture(self, target, date="2026-11-01"):
        lineage = dict(_producer="urn:test:facet", _schemaURL=FACET+"1-0-0/LineageFacet.json#/$defs/LineageJobFacet",
                       entries=[dict(named(target), type="DATASET", inputs=[dict(named("source-dataset"), type="DATASET")])])
        raw = event("JobEvent", job=named("build", facets={"lineage":lineage}))
        return raw.replace(b"2026-11-01", date.encode())

    def test_append_snapshot_keeps_exact_completed_prefix_and_original_replay(self):
        reg = self.register("jsonl")
        active = self.source / "active.jsonl"
        active.touch(mode=0o600)
        raw_facet = b'{ "_producer":"urn:test:custom", "_schemaURL":"urn:test:facet", "n":1e999 }'
        first = event("DatasetEvent", dataset=named("observed", facets={"custom": "opaque"}))
        first = first.replace(b'"opaque"', raw_facet) + b"\r\n"
        late = self.snapshot_fixture("late", "2025-01-01") + b"\n"
        split = len(late) // 2

        def publish(previous_head, **options):
            return publish_openlineage_append(self.source, reg, active.name,
                                              previous_head=previous_head, **options)

        def assert_segment(head, retained, new):
            segment = self.segment(head)
            self.assertEqual(segment["source_digest"], digest(new))
            self.assertEqual(int(segment["byte_count"]), len(new))
            _, _, _, source, cursor, prefix, _ = segment["locator"].split("-")
            self.assertEqual(int(cursor, 16), len(retained))
            self.assertEqual("sha256:" + prefix, digest(retained))
            return source, segment["immutable_version"], segment

        active.write_bytes(first[:-1])
        self.assertIsNone(publish(None))
        self.assertFalse((self.source / reg["head_locator"]).exists())
        active.write_bytes(first + late[:split])
        head = publish(None)
        self.assertEqual(head["publication_sequence"], "0")
        source, version, segment = assert_segment(head, first, first)
        first_turn = self.step(4)["turn"]
        first_data = first_turn["record"]["payload"]["data"]
        self.assertEqual(first_data["status"], "APPLIED")
        self.assertEqual(first_data["capture_bytes"].encode("latin1"), first)
        self.assertIn(raw_facet, first_data["capture_bytes"].encode("latin1"))
        self.assertEqual(first_data["occurrences"][0]["physical"], ["source", version, "0"])
        self.assertEqual(first_data["occurrences"][0]["payload_digest"], digest(first[:-1]))
        progress = self.lineage_snapshot()["applied_progress"]

        self.assertEqual(publish(head), head)
        with self.assertRaisesRegex(ValueError, "INVALID_OBSERVATION_SEAL"):
            publish(head, seal=True)
        self.assertEqual(self.step(5)["turn"]["record"]["payload"]["data"]["status"], "UNCHANGED")
        self.assertEqual(self.lineage_snapshot()["applied_progress"], progress)

        with active.open("ab") as stream:
            stream.write(late[split:])
        next_head = publish(head)
        self.assertEqual(next_head["publication_sequence"], "1")
        late_source, late_version, late_segment = assert_segment(next_head, first + late, late)
        self.assertEqual(late_source, source)
        self.assertNotEqual(late_version, version)
        with self.assertRaisesRegex(ValueError, "OBSERVATION_HEAD_CONFLICT"):
            publish(head)
        self.assertEqual(publish(next_head), next_head)
        late_turn = self.overlapping_step(6)
        late_data = late_turn["record"]["payload"]["data"]
        self.assertEqual(late_data["status"], "APPLIED")
        self.assertEqual(late_data["capture_bytes"].encode("latin1"), late)
        self.assertEqual(late_data["occurrences"][0]["physical"], ["source", late_version, "0"])
        self.assertEqual(late_data["occurrences"][0]["locator"], late_segment["locator"])
        discovery = self.call("intent", intent=late_data["discovery_intent"])
        data = discovery["record"]["payload"]["data"]
        self.assertEqual(data["head"], next_head)
        self.assertEqual([manifest["segments"][0] for manifest in data["chain"]], [late_segment, segment])
        retained = self.lineage_snapshot()
        self.assertEqual([edge["to"]["name"] for claim in retained["edge_claims"] for edge in claim["edges"]],
                         ["late"])

        old_head_bytes = (self.source / "head.json").read_bytes()
        names = set(self.source.iterdir())
        active.write_bytes(first)
        with self.assertRaisesRegex(ValueError, "OBSERVATION_APPEND_TRUNCATED"):
            publish(next_head)
        active.write_bytes((first + late).replace(b"observed", b"modified") + first)
        with self.assertRaisesRegex(ValueError, "OBSERVATION_APPEND_PREFIX_MISMATCH"):
            publish(next_head)
        active.write_bytes(first + late)
        offline = active.rename(self.root / "offline.jsonl")
        with self.assertRaises(FileNotFoundError):
            publish(next_head)
        active.write_bytes(first + late + first)
        active.chmod(0o600)
        with self.assertRaisesRegex(ValueError, "OBSERVATION_APPEND_SOURCE_REPLACED"):
            publish(next_head)
        offline.replace(active)
        self.assertEqual((self.source / "head.json").read_bytes(), old_head_bytes)
        self.assertEqual(set(self.source.iterdir()), names)
        head_path = self.source / "head.json"
        missing_head = head_path.rename(self.root / "offline-head.json")
        with self.assertRaisesRegex(ValueError, "OBSERVATION_HEAD_CONFLICT"):
            publish(next_head)
        self.assertEqual(self.lineage_snapshot(), retained)
        missing_head.rename(head_path)

        self.source.rename(self.root / "offline-source")
        with (self.root / "store" / "owner.lock").open("r+b") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertEqual(self.lineage_snapshot(), retained)
            self.assertEqual(self.call("intent", intent=intent(6)), late_turn)
        for n, original in ((4, first_turn), (6, late_turn)):
            self.assertEqual(self.call("intent", intent=intent(n)), original)
            replay = self.step(n)
            self.assertEqual(replay, {"source_access": "NOT_REQUIRED", "turn": original})
        self.assertEqual(self.lineage_snapshot()["applied_progress"], retained["applied_progress"])
        self.assert_no_execution()

    def test_append_snapshot_bounds_each_segment_and_seals_only_at_end(self):
        reg = self.register("jsonl")
        active = self.source / "active.jsonl"
        active.touch(mode=0o600)
        first = self.snapshot_fixture("first") + b"\n"
        second = self.snapshot_fixture("second") + b"\n"
        final = self.snapshot_fixture("last") + b"\n"
        self.assertLess(len(first + second), 1024)
        self.assertGreater(len(first + second + final), 1024)
        active.write_bytes(first + second + final)

        def publish(head, *, seal=False):
            return publish_openlineage_append(self.source, reg, active.name, previous_head=head,
                                              seal=seal, maximum_bytes=1024)

        with self.assertRaisesRegex(ValueError, "INVALID_OBSERVATION_SEAL"):
            publish(None, seal=True)
        self.assertEqual(set(self.source.iterdir()), {active, self.source / ".head.json.owner"})
        head = publish(None)
        data = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["capture_bytes"].encode("latin1"), first + second)
        self.assertFalse(data["progress"]["closed"])

        sealed = publish(head, seal=True)
        self.assertEqual(sealed["publication_sequence"], "1")
        data = self.step(5)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["capture_bytes"].encode("latin1"), final)
        self.assertTrue(data["progress"]["closed"])
        with self.assertRaisesRegex(ValueError, "OBSERVATION_GENERATION_CLOSED"):
            publish(sealed)
        active.unlink()
        turn = self.step(6)
        self.assertEqual(turn["source_access"], "NOT_REQUIRED")
        self.assertEqual(turn["turn"]["record"]["payload"]["data"]["status"], "CLOSED")

    @unittest.skipUnless(INSTALLED_FLOW, "requires the stock installed CLI and SDK")
    def test_publication_crash_keeps_exact_head_and_native_replay(self):
        reg = self.register("jsonl")
        initial = self.snapshot_fixture("initial") + b"\n"
        late = self.snapshot_fixture("late", "2025-01-01") + b"\n"
        head_path = self.source / reg["head_locator"]
        owner = self.source / ".head.json.owner"
        head = publish_openlineage_segment(self.source, reg, initial, locator="initial.jsonl")
        self.assertEqual(self.step(4)["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        before = self.lineage_snapshot()["applied_progress"]

        publisher = """\
import json
from pathlib import Path
import sys
from flow_sdk import observations

root, reg, head, locator, phase, raw = sys.argv[1:]
replace = observations.os.replace
fsync = observations.os.fsync
replaced = False

def stop():
    print("READY", flush=True)
    sys.stdin.buffer.read(1)
    raise AssertionError("expected SIGKILL")

def replace_head(*args, **kwargs):
    global replaced
    if phase == "before":
        stop()
    replace(*args, **kwargs)
    replaced = True

def sync(fd):
    fsync(fd)
    if replaced:
        stop()

observations.os.replace = replace_head
observations.os.fsync = sync
report = observations.publish_openlineage_segment(
    Path(root), json.loads(reg), bytes.fromhex(raw), locator=locator,
    previous_head=json.loads(head),
)
print(json.dumps(report), flush=True)
"""

        def kill_publication(locator, phase, check_paused):
            args = [sys.executable, "-IB", "-c", publisher, str(self.source),
                    json.dumps(reg), json.dumps(head), locator, phase, late.hex()]
            with subprocess.Popen(args, cwd=self.root, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE) as child:
                try:
                    with selectors.DefaultSelector() as ready:
                        ready.register(child.stdout, selectors.EVENT_READ)
                        self.assertTrue(ready.select(5), "publisher did not reach crash boundary")
                    self.assertEqual(child.stdout.readline(), b"READY\n")
                    check_paused()
                finally:
                    if child.poll() is None:
                        child.kill()
                stdout, stderr = child.communicate(timeout=5)
                self.assertEqual((child.returncode, stdout, stderr), (-signal.SIGKILL, b"", b""))

        def publish(locator):
            return publish_openlineage_segment(self.source, reg, late, locator=locator, previous_head=head)

        def files():
            return {item.name: item.read_bytes() for item in self.source.iterdir() if item != owner}

        def before_head():
            self.assertEqual(head_path.read_bytes(), _canonical(head).encode())
            self.assertEqual((self.source / "orphan.jsonl").read_bytes(), late)
            captured = files()
            with self.assertRaisesRegex(ValueError, "^OBSERVATION_PUBLICATION_BUSY$"):
                publish("blocked.jsonl")
            # The previous implementation acquires ownership with precisely this exclusive create.
            with self.assertRaises(FileExistsError):
                os.open(owner, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            self.assertEqual(files(), captured)
            self.assertEqual(self.step(5)["turn"]["record"]["payload"]["data"]["status"], "UNCHANGED")
            self.assertEqual(self.lineage_snapshot()["applied_progress"], before)

        inode = owner.stat().st_ino
        kill_publication("orphan.jsonl", "before", before_head)
        old_files = files()
        with self.assertRaises(FileExistsError):
            publish("orphan.jsonl")
        kill_publication("recovered.jsonl", "after",
                         lambda: self.assertNotEqual(head_path.read_bytes(), _canonical(head).encode()))
        self.assertEqual(owner.stat().st_ino, inode)
        self.assertEqual(list(owner.iterdir()), [])
        current_files = files()
        self.assertEqual({name: current_files[name] for name in old_files if name != head_path.name},
                         {name: raw for name, raw in old_files.items() if name != head_path.name})

        # No SDK acknowledgement arrived. Verify the durable head and exact
        # predecessor, then let native step validate and apply that publication.
        recovered = json.loads(head_path.read_bytes())
        self.assertEqual(recovered["publication_sequence"], "1")
        self.assertEqual(recovered["registration_id"], head["registration_id"])
        manifest = json.loads((self.source / (recovered["manifest_digest"][7:] + ".manifest.json")).read_bytes())
        self.assertEqual(manifest["previous_manifest_digest"], head["manifest_digest"])
        segment = self.segment(recovered)
        self.assertEqual(segment["locator"], "recovered.jsonl")
        self.assertEqual(segment["source_digest"], digest(late))
        self.assertEqual((self.source / segment["locator"]).read_bytes(), late)
        with self.assertRaisesRegex(ValueError, "^OBSERVATION_HEAD_CONFLICT$"):
            publish("duplicate.jsonl")
        self.assertFalse((self.source / "duplicate.jsonl").exists())
        applied = self.step(6)["turn"]
        data = applied["record"]["payload"]["data"]
        self.assertEqual(data["status"], "APPLIED")
        self.assertEqual(data["capture_bytes"].encode("latin1"), late)
        self.assertEqual([entry["locator"] for entry in data["occurrences"]], ["recovered.jsonl"])
        retained = self.inspect()
        self.source.rename(self.root / "offline-source")
        self.assertEqual(self.call("intent", intent=intent(6)), applied)
        self.assertEqual(self.step(6), {"source_access": "NOT_REQUIRED", "turn": applied})
        self.assert_same_inspection(retained)
        self.assert_no_execution()

    @unittest.skipUnless(INSTALLED_FLOW, "requires the stock installed CLI and SDK")
    def test_live_append_snapshot_while_cooperative_writer_runs(self):
        reg = self.register("jsonl")
        active = self.source / "active.jsonl"
        owner = self.source / ".head.json.owner"
        active.touch(mode=0o600)
        first = self.snapshot_fixture("first") + b"\r\n"
        late = self.snapshot_fixture("late", "2025-01-01") + b"\n"
        split = len(late) // 2
        writer = """\
import fcntl
import os
import sys

with open(sys.argv[1], "ab", buffering=0) as stream:
    for line in sys.stdin:
        fcntl.flock(stream, fcntl.LOCK_EX)
        stream.write(bytes.fromhex(line))
        os.fsync(stream.fileno())
        print("LOCKED", flush=True)
        assert sys.stdin.readline() == "\\n"
        fcntl.flock(stream, fcntl.LOCK_UN)
        print("READY", flush=True)
"""

        def publish(head, **options):
            return publish_openlineage_append(self.source, reg, active.name,
                                              previous_head=head, **options)

        def publication_files():
            return {path.name: path.read_bytes() for path in self.source.iterdir() if path not in (active, owner)}

        with subprocess.Popen(
            [sys.executable, "-IB", "-c", writer, str(active)],
            cwd=self.root, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as producer:
            try:
                def signal(frame, expected):
                    producer.stdin.write(frame + b"\n")
                    producer.stdin.flush()
                    with selectors.DefaultSelector() as ready:
                        ready.register(producer.stdout, selectors.EVENT_READ)
                        self.assertTrue(ready.select(5), "producer did not acknowledge")
                    self.assertEqual(producer.stdout.readline(), expected + b"\n")

                signal((first + late[:split]).hex().encode(), b"LOCKED")
                signal(b"", b"READY")
                head = publish(None)
                first_turn = self.step(4)["turn"]["record"]["payload"]["data"]
                self.assertEqual(first_turn["status"], "APPLIED")
                self.assertEqual(first_turn["capture_bytes"].encode("latin1"), first)
                self.assertEqual(publish(head), head)
                with self.assertRaisesRegex(ValueError, "INVALID_OBSERVATION_SEAL"):
                    publish(head, seal=True)

                before = self.lineage_snapshot()
                publication = publication_files()
                lock_inode = owner.stat().st_ino
                signal(late[split:].hex().encode(), b"LOCKED")
                # Bound the test itself in case a regressed publisher waits.
                with ThreadPoolExecutor(max_workers=1) as pool:
                    attempt = pool.submit(publish, head)
                    try:
                        with self.assertRaisesRegex(ValueError, "^OBSERVATION_APPEND_BUSY$"):
                            attempt.result(timeout=5)
                        self.assertEqual(publication_files(), publication)
                        self.assertEqual(owner.stat().st_ino, lock_inode)
                        self.assertEqual(self.lineage_snapshot(), before)
                    finally:
                        signal(b"", b"READY")

                next_head = publish(head)
                self.assertIsNone(producer.poll(), "snapshot required the live producer to exit")
                self.assertEqual(next_head["publication_sequence"], "1")
                self.assertEqual(self.segment(next_head)["source_digest"], digest(late))
                self.assertEqual(publish(next_head), next_head)
                with open("/dev/full", "wb") as sink:
                    lost, _ = self.invoke("indexed-step", intent=intent(5), catalog=intent(3),
                                          directory=self.source, response_sink=sink)
                self.assertEqual((lost.returncode, lost.stderr), (1, b""))
                producer.communicate(timeout=5)
                self.assertEqual(producer.returncode, 0)
            finally:
                if producer.poll() is None:
                    producer.kill()

        self.source.rename(self.root / "offline-source")
        original = self.call("intent", intent=intent(5))
        accepted = original["record"]["payload"]["data"]
        self.assertEqual(accepted["status"], "APPLIED")
        self.assertEqual(accepted["capture_bytes"].encode("latin1"), late)
        self.assertEqual(accepted["progress"]["manifest_digest"], next_head["manifest_digest"])
        retained = self.lineage_snapshot()
        self.assertEqual(retained["applied_progress"]["receipt"]["intent_id"], intent(5))
        before_replay = self.inspect()
        self.assertEqual(self.step(5), {"source_access": "NOT_REQUIRED", "turn": original})
        self.assert_same_inspection(before_replay)
        self.assertEqual(self.lineage_snapshot()["applied_progress"], retained["applied_progress"])
        self.assert_no_execution()

    def test_jsonl_acceptance_reopen_late_lifecycle_and_explicit_paths(self):
        reg = self.register("jsonl")
        raw_facet = (b'{ "_producer": "urn:test:ext", "_schemaURL": "https://never-fetch.invalid/v1", '
                     b'"huge": 1e999, "label": "caf\\u00e9" }')
        complete = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build", facets={"custom": "opaque"}))
        complete = complete.replace(b'"opaque"', raw_facet)
        job_facet = dict(_producer="urn:test:emitter", _schemaURL=FACET+"1-0-0/LineageFacet.json#/$defs/LineageJobFacet",
                         entries=[dict(named(target), type="DATASET", inputs=[dict(named(source), type="DATASET")])
                                  for source, target in [("a", "x"), ("b", "y")]])
        legacy = dict(_producer="urn:test:legacy", _schemaURL=FACET+"1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
                      fields={"bad": {"inputFields": [dict(named("wrong"), field="k")]}})
        job = event("JobEvent", job=named("build", facets={"lineage": job_facet}), inputs=[named("a"), named("b")],
                    outputs=[named("x", facets={"columnLineage": legacy}), named("y")])
        dataset = event("DatasetEvent", dataset=named("x"))
        first = b"\r\n".join([complete, job, dataset, complete]) + b"\r\n"
        head = publish_openlineage_segment(self.source, reg, first, locator="a.jsonl", maximum_bytes=16384)
        first_turn = self.step(4)["turn"]
        data = first_turn["record"]["payload"]["data"]
        self.assertEqual(data["status"], "APPLIED")
        self.assertFalse(data["progress"]["closed"], "COMPLETE is not an explicit seal")
        occurrences = data["occurrences"]
        self.assertEqual(len(occurrences), 4)
        self.assertEqual(occurrences[0]["event_offset"], "0")
        self.assertEqual(occurrences[0]["payload_digest"], digest(complete+b"\r"))
        self.assertEqual(occurrences[0]["payload_digest"], occurrences[3]["payload_digest"])
        self.assertNotEqual(occurrences[0]["physical"], occurrences[3]["physical"])
        self.assertEqual(data["capture_bytes"].encode("latin1"), first)
        # The producer has one full new record and the beginning of the next.
        # Both are older-dated than the already accepted COMPLETE.
        older_time = "2025-11-01T00:00:00Z"
        start = event("RunEvent", event_time=older_time, eventType="START", run=RUN, job=named("build"))
        late_lineage = dict(job_facet, entries=[dict(named("late-output"), type="DATASET",
                                                    inputs=[dict(named("late-input"), type="DATASET")])])
        other = event("RunEvent", event_time=older_time, eventType="OTHER", run=RUN,
                      job=named("build", facets={"lineage": late_lineage}))
        active = self.source / "producer-active.jsonl"
        split = len(other) // 2
        active.write_bytes(start + b"\n" + other[:split])
        names_before = set(self.source.iterdir())
        old_head_bytes = (self.source / "head.json").read_bytes()
        with self.assertRaisesRegex(ValueError, "OBSERVATION_TRUNCATED_FRAME"):
            publish_openlineage_segment(self.source, reg, active.read_bytes(), locator="rotated.jsonl",
                                        previous_head=head, seal=True, maximum_bytes=16384)
        self.assertEqual(set(self.source.iterdir()), names_before)
        self.assertEqual((self.source / "head.json").read_bytes(), old_head_bytes)
        before = self.lineage_snapshot()["applied_progress"]
        tail_turn = self.step(5)
        tail = tail_turn["turn"]["record"]["payload"]["data"]
        self.assertEqual(tail_turn["lists"], "0")
        self.assertEqual(tail["status"], "UNCHANGED")
        self.assertEqual(tail["occurrences"], [])
        self.assertEqual(tail["progress"], data["progress"])
        self.assertEqual(self.lineage_snapshot()["applied_progress"], before)

        # Finish the tail and rotate the producer file before making the bytes
        # visible via the registered head. Repeat COMPLETE at a new position.
        with active.open("ab") as stream:
            stream.write(other[split:] + b"\n" + complete + b"\r\n")
        rotated_input = active.rename(self.source / "producer-closed.jsonl")
        second = rotated_input.read_bytes()
        rotated = publish_openlineage_segment(self.source, reg, second, locator="rotated.jsonl",
                                              previous_head=head, seal=True, maximum_bytes=16384)
        version = self.segment(rotated)["immutable_version"]
        second_turn = self.overlapping_step(6)
        accepted = second_turn["record"]["payload"]["data"]
        self.assertEqual(accepted["status"], "APPLIED")
        self.assertEqual(accepted["previous_source_turn"], intent(5))
        self.assertTrue(accepted["progress"]["closed"])
        self.assertEqual(accepted["progress"]["publication_sequence"], rotated["publication_sequence"])
        self.assertEqual(accepted["progress"]["manifest_digest"], rotated["manifest_digest"])
        self.assertEqual(accepted["capture_bytes"].encode("latin1"), second)
        physical = [reg["source"]["source_id"], version, str(len(start) + 1)]
        self.assertEqual(len(accepted["occurrences"]), 3)
        self.assertEqual(accepted["occurrences"][1], dict(
            physical=physical, logical=None, logical_conflict=False, producer_order=None,
            locator="rotated.jsonl", source_digest=digest(second), payload_digest=digest(other),
            event_offset=physical[2], event_length=str(len(other)),
        ))
        duplicate = accepted["occurrences"][2]
        self.assertEqual(duplicate["payload_digest"], occurrences[0]["payload_digest"])
        self.assertEqual(duplicate["physical"], [physical[0], version, str(len(start) + len(other) + 2)])
        self.assertNotEqual(duplicate["physical"][1], occurrences[0]["physical"][1])

        with self.assertRaisesRegex(ValueError, "OBSERVATION_GENERATION_CLOSED"):
            publish_openlineage_segment(self.source, reg, dataset + b"\n", locator="after-seal.jsonl",
                                        previous_head=rotated, maximum_bytes=16384)
        self.assertFalse((self.source / "after-seal.jsonl").exists())
        self.source.rename(self.root / "offline")
        closed = self.step(7)
        self.assertEqual(closed["source_access"], "NOT_REQUIRED")
        self.assertEqual(closed["reads"], "0")
        disposition = closed["turn"]["record"]["payload"]["data"]
        self.assertEqual(disposition["status"], "CLOSED")
        self.assertEqual(disposition["occurrences"], [])
        self.assertEqual(disposition["progress"], accepted["progress"])

        # These passive reads run in fresh CLI processes, before any replay.
        with (self.root / "store" / "owner.lock").open("r+b") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            busy, response = self.invoke("indexed-step", intent=intent(6), catalog=intent(3),
                                         directory=self.source)
            self.assertNotEqual(busy.returncode, 0, response)
            self.assertEqual(response["error"]["code"], "WORKSPACE_BUSY")
            self.assertEqual(self.call("intent", intent=intent(6))["record"], second_turn["record"])
            view = self.inspect()
        payloads = [a["payload"] for p in view["projection"] for a in p["alternatives"]]
        self.assertEqual({p["family"] for p in payloads if "family" in p}, {"RunEvent", "DatasetEvent", "JobEvent"})
        self.assertTrue(any(raw_facet.decode() in p.get("raw", "") for p in payloads))
        run, = [p for p in view["diagnostics"]["contexts"] if p["context"][0] == "openlineage-run-state"]
        self.assertEqual(run["state"], "COMPLETE")
        self.assertFalse(run["missing_start"])
        self.assertFalse(run["ambiguous_start"])
        late, = [a for p in view["projection"] if p["context"] == run["context"]
                 for a in p["alternatives"] if a["payload"]["event_type"] == "OTHER"]
        self.assertEqual(late["physical_witnesses"], [physical])
        self.assertEqual(late["payload_digest"], digest(other))
        self.assertEqual(late["payload"]["event_time"], older_time)
        self.assertEqual(late["payload"]["producer"], "urn:test:emitter")
        self.assertEqual(late["qualifier"], ["registered-publisher", "publisher", "generation",
                                             "rf-generation-u64-order/1"])
        lineage = next(p["lineage"] for p in payloads if p.get("family") == "JobEvent")
        self.assertEqual([(e["inputs"][0]["name"], e["name"]) for e in lineage["explicit"]], [("a", "x"), ("b", "y")])
        self.assertIs(lineage["legacy_columns"][0]["effective"], False)
        snapshot = self.lineage_snapshot()
        self.assertEqual(snapshot["as_of_cut"], view["as_of_cut"])
        self.assertEqual(snapshot["scope"], "OBSERVATION_WORKSPACE_ONLY")
        self.assertFalse(snapshot["native_authority"])
        self.assertEqual(snapshot["source_intent"], intent(2))
        self.assertEqual(snapshot["source_id"], reg["source"]["source_id"])
        registration_record = self.call("intent", intent=intent(2))["record"]
        self.assertEqual(snapshot["source_registration_record_id"], registration_record["record_id"])
        self.assertEqual(snapshot["latest_source_turn"]["status"], "CLOSED")
        self.assertEqual(snapshot["applied_progress"]["receipt"]["intent_id"], intent(6))
        self.assertEqual(snapshot["applied_progress"]["receipt"]["record_id"], second_turn["record"]["record_id"])
        self.assertEqual(snapshot["applied_progress"]["applied_input_cut"], accepted["input_cut"])
        job_claim, = [c for c in snapshot["edge_claims"] if c["event_family"] == "JobEvent"]
        edges = job_claim["edges"]
        self.assertEqual([(e["from"]["name"], e["to"]["name"]) for e in edges], [("a", "x"), ("b", "y")])
        late_claim, = [c for c in snapshot["edge_claims"] if c["event_family"] == "RunEvent"]
        self.assertEqual(late_claim["observed_event_time"], older_time)
        self.assertEqual(late_claim["occurrences"], [digest(_canonical(physical).encode())])
        edge, = late_claim["edges"]
        self.assertEqual((edge["from"]["name"], edge["to"]["name"]), ("late-input", "late-output"))
        self.assertNotIn("never-fetch", json.dumps(snapshot))
        self.assertNotIn("wrong", json.dumps(snapshot))

        for n, original in [(4, first_turn), (5, tail_turn["turn"]), (6, second_turn), (7, closed["turn"])]:
            historical = self.call("intent", intent=intent(n))
            self.assertEqual(historical["record"], original["record"])
            replay = self.step(n)
            self.assertEqual(replay["source_access"], "NOT_REQUIRED")
            self.assertEqual(replay["turn"], original)
        self.assert_same_inspection(view)
        after = self.lineage_snapshot()
        self.assertGreaterEqual(int(after.pop("as_of_cut")), int(snapshot["as_of_cut"]))
        self.assertEqual(after, {key: value for key, value in snapshot.items() if key != "as_of_cut"})
        self.assert_no_execution()

    @unittest.skipUnless(os.environ.get("OBSERVATION_STORE_TEST"),
                         "set OBSERVATION_STORE_TEST to the same-cut native test binary")
    def test_raw_ack_restart_with_producer_offline(self):
        reg = self.register("jsonl")
        self.call("indexed-catalog", intent=intent(9), directory=self.source, sources=intent(2))
        complete = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build"))
        head = publish_openlineage_segment(self.source, reg, complete+b"\r\n",
                                           locator="before.jsonl", maximum_bytes=16384)
        first = self.step(4)["turn"]
        before = self.inspect()
        extension = b'{ "_producer": "urn:test:emitter", "_schemaURL": "urn:test:custom", "number": 1e999 }'
        other = event("RunEvent", event_time="2024-01-01T00:00:00Z", eventType="OTHER",
                      run=RUN, job=named("build", facets={"extension": "opaque"}))
        other = other.replace(b'"opaque"', extension)
        records = [complete, event("JobEvent", job=named("build")),
                   event("DatasetEvent", dataset=named("x")), other, complete]
        raw = b"\r\n".join(records) + b"\r\n"
        rotated = publish_openlineage_segment(self.source, reg, raw, locator="rotation.jsonl",
                                              previous_head=head, seal=True, maximum_bytes=16384)
        version = self.segment(rotated)["immutable_version"]
        manifest = lambda h: json.loads(
            (self.source / (h["manifest_digest"][7:] + ".manifest.json")).read_bytes())

        def witness(path):
            st = path.stat()
            mtime, mtime_nsec = divmod(st.st_mtime_ns, 10**9)
            ctime, ctime_nsec = divmod(st.st_ctime_ns, 10**9)
            return {key: str(value) for key, value in dict(
                device=st.st_dev, inode=st.st_ino, size=st.st_size, mode=st.st_mode,
                uid=st.st_uid, gid=st.st_gid, links=st.st_nlink, mtime=mtime,
                mtime_nsec=mtime_nsec, ctime=ctime, ctime_nsec=ctime_nsec,
            ).items()}

        marker = self.root / "raw-ack-committed"
        request = self.root / "crash-input.json"
        request.write_text(json.dumps(dict(
            workspace=str(self.root / "store"),
            profile=str(ROOT / "crates/flow-cli/observation-local-profile.json"
                        if INSTALLED_FLOW else self.profile),
            phase="raw_ack", marker=str(marker), intent=intent(5), catalog=intent(3),
            indexed=True, head=rotated, chain=[manifest(rotated), manifest(head)],
            raw=str(self.source / "rotation.jsonl"),
            file_witness=witness(self.source / "rotation.jsonl"),
            head_witness=witness(self.source / "head.json"),
        )))
        command = [str(Path(os.environ["OBSERVATION_STORE_TEST"]).resolve()),
                   "observation_crash_child", "--ignored", "--nocapture", "--test-threads=1"]
        child = subprocess.Popen(command, env=dict(os.environ, OBSERVATION_CHILD_INPUT=str(request)),
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 30
            while not marker.exists() and child.poll() is None and time.monotonic() < deadline:
                time.sleep(.02)
        finally:
            if child.poll() is None:
                child.kill()
            log, _ = child.communicate(timeout=10)
        self.assertTrue(marker.exists(), log)
        self.assertEqual(child.returncode, -signal.SIGKILL, log)
        ack_id = log.decode().split("RAW_ACK_INTENT ", 1)[1].splitlines()[0]

        self.source.rename(self.root / "offline")
        ack = self.call("intent", intent=ack_id)
        self.assertEqual(ack["record"]["payload"]["kind"], "IRAW")
        self.assertEqual(ack["record"]["payload"]["data"]["capture_bytes"].encode("latin1"), raw)
        self.assert_same_inspection(before)  # capture is not projection or applied progress
        result, error = self.invoke("intent", intent=intent(5))
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(error["error"]["code"], "OBSERVATION_INTENT_MISSING")
        result, error = self.invoke("indexed-step", intent=intent(6), catalog=intent(3),
                                    directory=self.source)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(error["error"]["code"], "OBSERVATION_RAW_PENDING")
        result, error = self.invoke("indexed-step", intent=intent(5), catalog=intent(9),
                                    directory=self.source)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(error["error"]["code"], "INTENT_COLLISION")

        recovered = self.step(5)
        turn = recovered["turn"]
        self.assertEqual((recovered["source_access"], recovered["reads"]), ("NOT_REQUIRED", "0"))
        d = turn["record"]["payload"]["data"]
        self.assertEqual((d["status"], d["raw_ack"]), ("APPLIED", ack_id))
        self.assertEqual(d["previous_turn"], first["receipt"]["intent_id"])
        self.assertEqual(d["capture_bytes"].encode("latin1"), raw)
        self.assertEqual(len(d["occurrences"]), len(records))
        start = 0
        for record, occurrence in zip(records, d["occurrences"], strict=True):
            self.assertEqual(occurrence["physical"], [reg["source"]["source_id"], version, str(start)])
            self.assertEqual(occurrence["event_offset"], str(start))
            self.assertEqual(occurrence["event_length"], str(len(record)+1))
            self.assertEqual(occurrence["payload_digest"], digest(record+b"\r"))
            start += len(record)+2
        view = self.inspect()
        payloads = [a["payload"] for group in view["projection"] for a in group["alternatives"]]
        self.assertEqual({p["family"] for p in payloads if "family" in p},
                         {"RunEvent", "JobEvent", "DatasetEvent"})
        self.assertTrue(any(p.get("raw") == extension.decode() for p in payloads))
        self.assertTrue(any(p.get("event_type") == "OTHER" and
                            p.get("event_time") == "2024-01-01T00:00:00Z" for p in payloads))
        complete_witnesses = [physical for group in view["projection"]
                              if group["context"][0] == "openlineage-run-state"
                              for a in group["alternatives"] if a["payload"]["event_type"] == "COMPLETE"
                              for physical in a["physical_witnesses"]]
        expected_witnesses = [first["record"]["payload"]["data"]["occurrences"][0]["physical"],
                              d["occurrences"][0]["physical"], d["occurrences"][-1]["physical"]]
        self.assertEqual(sorted(complete_witnesses), sorted(expected_witnesses))
        self.assertEqual(self.step(5)["turn"], turn)
        self.assert_same_inspection(view)
        self.assertEqual(self.step(6)["turn"]["record"]["payload"]["data"]["status"], "CLOSED")
        self.assert_no_execution()

    def test_framed_conflicting_events_share_one_producer_key_not_one_occurrence(self):
        reg = self.register("envelope")
        complete = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build"))
        fail = event("RunEvent", eventType="FAIL", run=RUN, job=named("build"))
        publish_indexed_segment(self.source, reg, [(complete, "key", 1), (fail, "key", 1)], locator="events", maximum_bytes=16384)
        data = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["status"], "APPLIED")
        self.assertIs(data["occurrences"][1]["logical_conflict"], True)
        self.assertTrue(any(p.get("terminal_conflict") is True for p in self.inspect()["diagnostics"]["contexts"]))

    def test_one_json_document(self):
        reg = self.register("json")
        raw = b"  " + event("DatasetEvent", dataset=named("original")) + b"\n"
        publish_openlineage_segment(self.source, reg, raw, locator="dataset.json", maximum_bytes=16384)
        data = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["status"], "APPLIED")
        self.assertEqual(data["occurrences"][0]["payload_digest"], digest(raw))

    def test_transform_projection_retains_before_after_and_influence(self):
        reg = self.register("json")
        def facet(schema, **fields):
            return dict(_producer="urn:test:emitter", _schemaURL=schema, **fields)

        def version(v):
            return facet(FACET+"1-0-0/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet", datasetVersion=v)

        before = named("target", facets={"version": version("before")})
        column = facet(FACET+"1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
                       fields={"value": dict(inputFields=[named("landing", field="v", transformations=[dict(type="DIRECT", subtype="IDENTITY")])])},
                       dataset=[named("target", field="id", transformations=[dict(type="INDIRECT", subtype="JOIN")])])
        after = named("target", facets={"version": version("after"), "columnLineage": column})
        subset = facet(FACET+"1-1-0/BaseSubsetDatasetFacet.json#/$defs/InputSubsetDatasetFacet",
                       inputCondition=dict(type="location", locations=["s3://test/batch"]))
        sql = facet(FACET+"1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet", query="MERGE INTO target ...", dialect="test")
        transform = facet("urn:rustflow:openlineage:transform:1", operation="MERGE", matchPredicate="t.id = s.id",
                          captureMethod="declared", branches=[{"when": "MATCHED", "action": "UPDATE"},
                                                             {"when": "NOT_MATCHED", "action": "INSERT"}])
        raw = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build", facets={"sql": sql, "rustflow_transform": transform}),
                    inputs=[before, named("landing", inputFacets={"subset": subset})], outputs=[after])
        publish_openlineage_segment(self.source, reg, raw, locator="merge.json", maximum_bytes=16384)
        self.assertEqual(self.step(4)["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        payloads = [a["payload"] for p in self.inspect()["projection"] for a in p["alternatives"]]
        facets = [p["normalized"] for p in payloads if p.get("normalized") is not None]
        self.assertEqual({f["body"]["datasetVersion"] for f in facets if f["kind"] == "dataset_version"}, {"before", "after"})
        self.assertEqual(next(f for f in facets if f["kind"] == "input_subset")["body"]["inputCondition"]["locations"], ["s3://test/batch"])
        self.assertEqual(next(f for f in facets if f["kind"] == "sql")["body"]["dialect"], "test")
        self.assertEqual([b["action"] for b in next(f for f in facets if f["kind"] == "merge_summary")["body"]["branches"]], ["UPDATE", "INSERT"])
        body = next(p["lineage"] for p in payloads if p.get("family") == "RunEvent")["legacy_columns"][0]["body"]
        self.assertEqual(body["fields"]["value"]["inputFields"][0]["transformations"][0]["type"], "DIRECT")
        self.assertEqual(body["dataset"][0]["transformations"][0]["type"], "INDIRECT")
        snapshot = self.lineage_snapshot()
        edges = snapshot["edge_claims"][0]["edges"]
        self.assertEqual({e["relation"] for e in edges}, {"DIRECT", "INDIRECT"})
        self.assertNotIn("MERGE INTO", json.dumps(snapshot))
        self.assertNotIn("s3://test/batch", json.dumps(snapshot))

    def test_supported_standard_facet_versions_replay_from_exact_raw_bytes(self):
        reg = self.register("jsonl")
        standard = {}

        def facet(kind, version, file=None, **body):
            schema = f"{FACET}{version}/{file or kind}.json#/$defs/{kind}"
            value = dict(_producer="urn:test:facets", _schemaURL=schema, **body)
            standard[schema] = value
            return value

        origin = dict(named("landing"), type="DATASET")
        records = [
            event("JobEvent", job=named(f"query-{version}", facets={
                "sql": facet("SQLJobFacet", version, query="SELECT id FROM landing"),
            }))
            for version in ("1-0-0", "1-1-0")
        ]
        records.extend(
            event("DatasetEvent", dataset=named(f"schema-{version}", facets={
                "schema": facet("SchemaDatasetFacet", version, fields=[{"name":"id","type":"BIGINT"}]),
            }))
            for version in ("1-1-1", "1-2-0")
        )
        explicit = facet("LineageDatasetFacet", "1-0-0", file="LineageFacet", inputs=[origin])
        column = facet("ColumnLineageDatasetFacet", "1-2-0", fields={
            "id": {"inputFields": [dict(named("legacy"), field="id")]},
        })
        records.append(event("DatasetEvent", dataset=named(
            "dataset-target", facets={"lineage": explicit, "columnLineage": column},
        )))
        version = facet("DatasetVersionDatasetFacet", "1-0-0", datasetVersion="v2")
        lifecycle = facet("LifecycleStateChangeDatasetFacet", "1-0-0", lifecycleStateChange="RENAME",
                          previousIdentifier=named("before"))
        job_lineage = facet("LineageJobFacet", "1-0-0", file="LineageFacet",
                            entries=[dict(named("after"), type="DATASET", inputs=[origin])])
        input_subset = facet("InputSubsetDatasetFacet", "1-1-0", file="BaseSubsetDatasetFacet",
                             inputCondition={"type":"location","locations":["file:///input"]})
        output_subset = facet("OutputSubsetDatasetFacet", "1-1-0", file="BaseSubsetDatasetFacet",
                              outputCondition={"type":"location","locations":["file:///output"]})
        opaque = {"_producer":"urn:test:custom", "_schemaURL":"urn:test:opaque", "details":{"kept":True}}
        records.append(event(
            "RunEvent", eventType="OTHER", run=RUN, job=named("transform", facets={"lineage":job_lineage}),
            inputs=[named("landing", inputFacets={"subset":input_subset})],
            outputs=[named(
                "after", facets={"version":version, "lifecycleStateChange":lifecycle, "custom":opaque},
                outputFacets={"subset":output_subset},
            )],
        ))
        records.append(records[-1])
        raw = b"\n".join(records) + b"\n"
        publish_openlineage_segment(
            self.source, reg, raw, locator="facet-versions.jsonl", maximum_bytes=16384,
        )
        original = self.step(4)["turn"]
        applied = original["record"]["payload"]["data"]
        self.assertEqual(applied["status"], "APPLIED")
        self.assertEqual(applied["capture_bytes"].encode("latin1"), raw)
        self.assertEqual([part["payload_digest"] for part in applied["occurrences"]],
                         [digest(record) for record in records])

        view = self.inspect()
        payloads = [a["payload"] for row in view["projection"] for a in row["alternatives"]]
        observed = [p for p in payloads if p.get("support") == "NORMALIZED"]
        self.assertEqual({p["schema_url"] for p in observed}, set(standard))
        for p in observed:
            self.assertEqual(p["raw"], json.dumps(standard[p["schema_url"]], separators=(",", ":")))
        unknown = [p for p in payloads if p.get("schema_url") == opaque["_schemaURL"]]
        self.assertEqual(len(unknown), 2)
        for p in unknown:
            self.assertEqual(p["support"], "UNKNOWN")
            self.assertEqual(p["raw"], json.dumps(opaque, separators=(",", ":")))
        edges = {(e["from"]["name"], e["to"]["name"])
                 for claim in self.lineage_snapshot()["edge_claims"] for e in claim["edges"]}
        self.assertIn(("landing", "dataset-target"), edges)
        self.assertNotIn(("legacy", "dataset-target"), edges)
        self.source.rename(self.root / "offline")
        self.assertEqual(self.step(4), {"source_access":"NOT_REQUIRED","turn":original})
        self.assert_same_inspection(view)
        self.assert_no_execution()

    def test_similar_producer_job_and_dataset_names_stay_distinct(self):
        # R32-G: producers, namespaces, jobs and datasets that differ only by
        # case, trailing separator or whitespace are separate reported claims.
        # Nothing folds case, trims or treats one producer as an alias.
        reg = self.register("jsonl")
        variants = (
            ("urn:test:emitter", "warehouse", "build", "orders"),
            ("urn:test:Emitter", "Warehouse", "Build", "Orders"),
            ("urn:test:emitter/", "warehouse ", "build ", "orders "),
        )

        def facet(ns, target):
            return dict(_producer="urn:test:facet", _schemaURL=FACET+"1-0-0/LineageFacet.json#/$defs/LineageJobFacet",
                        entries=[dict(namespace=ns, name=target, type="DATASET",
                                      inputs=[dict(namespace=ns, name="source-dataset", type="DATASET")])])

        records = []
        for n, (producer, ns, job, dataset) in enumerate(variants, start=1):
            run = {"runId": f"00000000-0000-0000-0000-00000000010{n}"}
            records += [
                event("JobEvent", job=dict(namespace=ns, name=job, facets={"lineage": facet(ns, dataset)})),
                event("RunEvent", eventType="COMPLETE", run=run, job=dict(namespace=ns, name=job),
                      outputs=[dict(namespace=ns, name=dataset)]),
                event("DatasetEvent", dataset=dict(namespace=ns, name=dataset)),
            ]
            records[-3:] = [raw.replace(b'"producer":"urn:test:emitter"',
                                        b'"producer":' + json.dumps(producer).encode()) for raw in records[-3:]]
        raw = b"\n".join(records) + b"\n"
        publish_openlineage_segment(self.source, reg, raw, locator="similar.jsonl", maximum_bytes=16384)
        applied = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(applied["status"], "APPLIED")
        self.assertEqual(len(applied["occurrences"]), 9)
        self.source.rename(self.root / "offline")

        view = self.inspect()
        rows = [alt for row in view["projection"] for alt in row["alternatives"] if "family" in alt["payload"]]
        self.assertEqual(len(rows), 9)
        reported = {(alt["payload"]["producer"], alt["payload"]["family"],
                     tuple(alt["payload"]["job"] or alt["payload"]["dataset"])) for alt in rows}
        self.assertEqual(reported, {
            (producer, family, (ns, name))
            for producer, ns, job, dataset in variants
            for family, name in (("JobEvent", job), ("RunEvent", job), ("DatasetEvent", dataset))
        })
        states = {(tuple(row["context"][1]), row["context"][2]): row["state"]
                  for row in view["diagnostics"]["contexts"] if row["context"][0] == "openlineage-run-state"}
        self.assertEqual(states, {
            ((ns, job), f"00000000-0000-0000-0000-00000000010{n}"): "COMPLETE"
            for n, (_, ns, job, _) in enumerate(variants, start=1)
        })
        edges = {(claim["event_family"], (e["from"]["namespace"], e["from"]["name"]),
                  (e["to"]["namespace"], e["to"]["name"]))
                 for claim in self.lineage_snapshot()["edge_claims"] for e in claim["edges"]}
        self.assertEqual(edges, {
            ("JobEvent", (ns, "source-dataset"), (ns, dataset)) for _, ns, _, dataset in variants
        })
        self.assert_no_execution()

    def test_malformed_segment_does_not_commit_a_valid_prefix(self):
        reg = self.register("jsonl")
        original = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build")) + b"\n"
        head = publish_openlineage_segment(self.source, reg, original, locator="original.jsonl")
        accepted = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(accepted["status"], "APPLIED")
        before = self.inspect()["projection"]
        progress = self.lineage_snapshot()["applied_progress"]
        prefix = event("DatasetEvent", dataset=named("visible-only-on-commit")) + b"\n"
        publish_openlineage_segment(self.source, reg, prefix + b"{\n", locator="malformed.jsonl",
                                    previous_head=head, seal=True)
        rejected = self.step(5)["turn"]
        data = rejected["record"]["payload"]["data"]
        self.assertEqual(data["status"], "POISON")
        self.assertEqual(data["retry_key"]["outcome"], "INVALID_OBSERVATION_EVENT")
        self.assertEqual(data["occurrences"], [])
        self.assertEqual(data["capture_bytes"], "")
        self.assertEqual(data["cuts"]["applied"], accepted["cuts"]["applied"])
        self.assertEqual(data["progress"], accepted["progress"])
        blocked = self.step(6)
        self.assertEqual(blocked["source_access"], "HEAD_ONLY")
        self.assertEqual(blocked["parsed_objects"], "0")
        same_head = blocked["turn"]["record"]["payload"]["data"]
        self.assertEqual(same_head["status"], "POISON_UNCHANGED")
        self.assertEqual(same_head["disposition_intent"], intent(5))
        self.source.rename(self.root / "offline")
        replay = self.step(5)
        self.assertEqual(replay["source_access"], "NOT_REQUIRED")
        self.assertEqual(replay["turn"], rejected)
        self.assertEqual(self.inspect()["projection"], before)
        self.assertEqual(self.lineage_snapshot()["applied_progress"], progress)
        self.assert_no_execution()

    @unittest.skipUnless(PINNED_READER and not INSTALLED_FLOW, "requires the staged native snapshot fixture")
    def test_pinned_snapshot_excludes_late_ingestion_and_poison(self):
        reg = self.register("jsonl")
        empty = self.lineage_snapshot()
        self.assertIsNone(empty["latest_source_turn"])
        self.assertIsNone(empty["applied_progress"])
        head = publish_openlineage_segment(self.source, reg, self.snapshot_fixture("original")+b"\n", locator="first.jsonl")
        self.step(4)
        env = dict(os.environ, LINEAGE_TEST_PROFILE=str(self.profile), LINEAGE_TEST_WORKSPACE=str(self.root / "store"),
                   LINEAGE_TEST_CATALOG=intent(3), LINEAGE_TEST_SOURCE=intent(2))
        with subprocess.Popen([str(Path(PINNED_READER).resolve()), "--ignored", "--exact", "hold_pinned_lineage_snapshot", "--nocapture"],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env) as child:
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(child.stdout, selectors.EVENT_READ)
                    stdout = b""
                    while b"LINEAGE_READY " not in stdout or not stdout.endswith(b"\n"):
                        self.assertTrue(selector.select(5), stdout)
                        chunk = os.read(child.stdout.fileno(), 65536)
                        self.assertTrue(chunk, stdout)
                        stdout += chunk
                pinned = json.loads(stdout.split(b"LINEAGE_READY ", 1)[1])
                self.assertEqual(pinned["applied_progress"]["receipt"]["intent_id"], intent(4))
                head = publish_openlineage_segment(self.source, reg, self.snapshot_fixture("late", "2025-01-01")+b"\n",
                                                   locator="second.jsonl", previous_head=head)
                second = self.step(5)["turn"]["record"]["payload"]["data"]
                publish_openlineage_segment(self.source, reg, b"{\n", locator="invalid.jsonl", previous_head=head)
                self.assertEqual(self.step(6)["turn"]["record"]["payload"]["data"]["status"], "POISON")
                self.source.rename(self.root / "offline")
                now = self.lineage_snapshot()
                self.assertGreater(int(now["as_of_cut"]), int(pinned["as_of_cut"]))
                self.assertEqual(now["latest_source_turn"]["status"], "POISON")
                self.assertEqual(now["latest_source_turn"]["receipt"]["intent_id"], intent(6))
                self.assertEqual(now["applied_progress"]["receipt"]["intent_id"], intent(5))
                self.assertEqual(now["applied_progress"]["applied_input_cut"], second["input_cut"])
                self.assertEqual(now["applied_progress"]["progress"], second["progress"])
                by_target = {e["to"]["name"]: claim["observed_event_time"] for claim in now["edge_claims"] for e in claim["edges"]}
                self.assertEqual(by_target, {"original":"2026-11-01T00:00:00Z", "late":"2025-01-01T00:00:00Z"})
                stdout, stderr = child.communicate(b"\n", timeout=5)
                self.assertEqual(child.returncode, 0, (stdout, stderr))
            finally:
                if child.poll() is None:
                    child.kill()

    def test_ordered_replacement_is_whole_and_history_remains(self):
        reg = self.register("envelope")
        def observed(value, **extra):
            facet = dict(_producer="urn:test:ext", _schemaURL="urn:test:facet", field=value, **extra)
            return named("output", facets={"custom": facet})

        old = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build"),
                    outputs=[observed("old", removed="old only"), named("other")])
        older_time = "2025-11-01T00:00:00Z"
        new = event("RunEvent", event_time=older_time, eventType="OTHER", run=RUN, job=named("build"),
                    outputs=[named("other"), observed("new")])
        head = publish_indexed_segment(self.source, reg, [(old, "first", 10)], locator="first", maximum_bytes=16384)
        first = self.step(4)["turn"]
        self.assertEqual(first["record"]["payload"]["data"]["status"], "APPLIED")
        head = publish_indexed_segment(self.source, reg, [(new, "second", 11)], locator="second",
                                       previous_head=head, maximum_bytes=16384)
        physical = [reg["source"]["source_id"], self.segment(head)["immutable_version"], "0"]
        second = self.step(5)["turn"]
        self.assertEqual(second["record"]["payload"]["data"]["status"], "APPLIED")
        self.source.rename(self.root / "offline")

        view = self.inspect()
        context, = [p for p in view["projection"] if p["context"][-1] == "custom"]
        replacement, = context["alternatives"]
        self.assertEqual(replacement["order"], "11")
        self.assertEqual(replacement["physical_witnesses"], [physical])
        self.assertEqual(replacement["payload"]["position"], "1")  # output array index, not frame ordinal
        self.assertEqual(json.loads(replacement["payload"]["raw"]), observed("new")["facets"]["custom"])
        run, = [p for p in view["diagnostics"]["contexts"] if p["context"][0] == "openlineage-run-state"]
        self.assertEqual(run["state"], "COMPLETE")
        for n, original, raw in [(4, first, old), (5, second, new)]:
            historical = self.call("intent", intent=intent(n))["record"]["payload"]["data"]
            occurrence, = historical["occurrences"]
            offset = int(occurrence["event_offset"])
            capture = historical["capture_bytes"].encode("latin1")
            self.assertEqual(capture[offset:offset + int(occurrence["event_length"])], raw)
            replay = self.step(n)
            self.assertEqual(replay["source_access"], "NOT_REQUIRED")
            self.assertEqual(replay["turn"], original)
        self.assert_same_inspection(view)

    def test_run_output_rename_and_ordered_tombstone_replay(self):
        reg = self.register("envelope")
        previous = {"namespace": "old-warehouse", "name": "original"}
        rename, facet = lifecycle_event(
            {"lifecycleStateChange": "RENAME", "previousIdentifier": previous, "ext": "opaque"},
            phase="COMPLETE",
        )
        # Unknown extension data does not participate in typed normalization.
        rename, facet = (raw.replace(b'"opaque"', b"1e999") for raw in (rename, facet))
        start = event("RunEvent", eventType="START", run=RUN, job=named("build"))
        start = start.replace(b"2026-11-01", b"2026-10-31")
        first = publish_indexed_segment(self.source, reg, [(start, "start", 0), (rename, "rename", 1)],
                                        locator="renamed", maximum_bytes=16384)
        applied = self.step(4)
        accepted = applied["turn"]["record"]["payload"]["data"]
        self.assertEqual(accepted["status"], "APPLIED")
        manifest_path = self.source / (first["manifest_digest"][7:] + ".manifest.json")
        version = json.loads(manifest_path.read_bytes())["segments"][0]["immutable_version"]
        _, occurrence = accepted["occurrences"]
        self.assertEqual(occurrence["physical"], ["source", version, "1"])
        self.assertEqual(occurrence["payload_digest"], digest(rename))
        capture = accepted["capture_bytes"].encode("latin1")
        offset = int(occurrence["event_offset"])
        self.assertEqual(capture[offset:offset + int(occurrence["event_length"])], rename)
        rename_view = self.inspect()
        renamed, = [row for row in rename_view["projection"] if row["context"][-1] == "lifecycleStateChange"]
        self.assertEqual(renamed["context"], [["openlineage", "outputs",
                                              [["warehouse", "build"], RUN["runId"], ["warehouse", "renamed"]]],
                                             "facets", "lifecycleStateChange"])
        alternative, = renamed["alternatives"]
        self.assertEqual(alternative["physical"], occurrence["physical"])
        self.assertEqual(alternative["qualifier"], ["registered-publisher", "publisher", "generation",
                                                    "rf-generation-u64-order/1"])
        self.assertEqual(alternative["payload"], dict(raw=facet.decode(), schema_url=LIFECYCLE,
                         producer="urn:test:lifecycle", position="0", support="NORMALIZED",
                         normalized={"kind": "dataset_lifecycle", "body": {
                             "lifecycleStateChange": "RENAME", "previousIdentifier": previous}}))
        offline = self.root / "offline"
        self.source.rename(offline)
        replay = self.step(4)
        self.assertEqual(replay["source_access"], "NOT_REQUIRED")
        self.assertEqual(replay["turn"], applied["turn"])
        self.assert_same_inspection(rename_view)
        offline.rename(self.source)

        fragment = LIFECYCLE + "#/$defs/LifecycleStateChangeDatasetFacet"
        tombstone, raw_tombstone = lifecycle_event({"_deleted": True}, schema=fragment)
        tombstone = tombstone.replace(b"2026-11-01", b"2025-11-01")
        publish_indexed_segment(self.source, reg, [(tombstone, "tombstone", 2)], locator="corrected",
                                previous_head=first)
        removed = self.step(5)
        removal = removed["turn"]["record"]["payload"]["data"]
        self.assertEqual(removal["status"], "APPLIED")
        view = self.inspect()
        current = next(row for row in view["projection"] if row["context"] == renamed["context"])
        alternative, = current["alternatives"]
        self.assertEqual(alternative["physical"], removal["occurrences"][0]["physical"])
        self.assertEqual(alternative["payload"]["schema_url"], fragment)
        self.assertEqual(alternative["payload"]["raw"], raw_tombstone.decode())
        self.assertEqual(alternative["payload"]["normalized"], {"kind": "dataset_lifecycle", "deleted": True})
        run_state, = [row for row in view["diagnostics"]["contexts"] if row["context"][0] == "openlineage-run-state"]
        self.assertEqual(run_state["state"], "COMPLETE")
        self.assertFalse(run_state["missing_start"])
        self.assertEqual(self.lineage_snapshot()["edge_claims"], [])

        self.source.rename(self.root / "offline")
        for n, original in [(4, applied), (5, removed)]:
            replay = self.step(n)
            self.assertEqual(replay["source_access"], "NOT_REQUIRED")
            self.assertEqual(replay["turn"], original["turn"])
        self.assert_same_inspection(view)

    def test_unsupported_lifecycle_claims_remain_raw(self):
        reg = self.register("json")
        inputs = [
            ({"lifecycleStateChange": "RENAME"}, LIFECYCLE),
            ({"lifecycleStateChange": "DROP"}, LIFECYCLE),
            ({"lifecycleStateChange": "RENAME", "previousIdentifier": named("old")},
             LIFECYCLE.replace("1-0-0", "99-0-0")),
        ]
        head = None
        for i, (claim, schema) in enumerate(inputs):
            raw, _ = lifecycle_event(claim, schema=schema)
            head = publish_openlineage_segment(self.source, reg, raw, locator=f"raw-{i}", previous_head=head)
            self.assertEqual(self.step(4 + i)["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        row, = [row for row in self.inspect()["projection"] if row["context"][-1] == "lifecycleStateChange"]
        self.assertCountEqual(
            [(alt["payload"]["support"], alt["payload"]["normalized"], alt["payload"]["schema_url"],
              json.loads(alt["payload"]["raw"])["lifecycleStateChange"]) for alt in row["alternatives"]],
            [("UNKNOWN", None, schema, claim["lifecycleStateChange"]) for claim, schema in inputs],
        )

    def assert_rejected_lifecycle(self, *, immutable_conflict):
        reg = self.register("jsonl")
        rename, _ = lifecycle_event({"lifecycleStateChange": "RENAME", "previousIdentifier": named("original")})
        first = publish_openlineage_segment(self.source, reg, rename + b"\n", locator="original.jsonl")
        applied = self.step(4)
        self.assertEqual(applied["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        before = self.inspect()["projection"]
        progress = self.lineage_snapshot()["applied_progress"]
        self.assertEqual(progress["receipt"]["intent_id"], intent(4))

        deletion, _ = lifecycle_event({"_deleted": True})
        if immutable_conflict:
            locator = "original.jsonl"
            (self.source / locator).unlink()  # deliberately violate immutable publication
            replacement = deletion + b"\n"
            expected = "OBSERVATION_IMMUTABILITY_CONFLICT"
        else:
            locator = "malformed.jsonl"
            invalid, _ = lifecycle_event({"lifecycleStateChange": "RENAME", "previousIdentifier": named(12)})
            replacement = deletion + b"\n" + invalid + b"\n"
            expected = "INVALID_OBSERVATION_EVENT"
        publish_openlineage_segment(self.source, reg, replacement, locator=locator, previous_head=first,
                                    maximum_bytes=16384)
        rejected = self.step(5)
        failure = rejected["turn"]["record"]["payload"]["data"]
        self.assertEqual(failure["status"], "POISON")
        self.assertEqual(failure["retry_key"]["outcome"], expected)
        self.assertEqual(failure["occurrences"], [])
        self.assertEqual(self.inspect()["projection"], before)
        self.assertEqual(self.lineage_snapshot()["applied_progress"], progress)
        self.source.rename(self.root / "offline")
        for n, original in [(4, applied), (5, rejected)]:
            replay = self.step(n)
            self.assertEqual(replay["source_access"], "NOT_REQUIRED")
            self.assertEqual(replay["turn"], original["turn"])

    def test_malformed_rename_never_applies_valid_prefix(self):
        self.assert_rejected_lifecycle(immutable_conflict=False)

    def test_conflicting_rename_locator_never_advances_progress(self):
        self.assert_rejected_lifecycle(immutable_conflict=True)


if __name__ == "__main__":
    unittest.main()
