"""Coherently resealed negative copies reach native observation relationships."""
from contextlib import closing
import hashlib
import json
import shutil
import sqlite3
import unittest

import observation_files_development as fixtures
from flow_sdk.observations import _canonical, publish_empty_list


def encode(value):
    return _canonical(value).encode()


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def content_id(domain, value):
    raw = encode(value)
    tag = domain.encode()
    return domain + ":" + digest(b"localflow\0" + (1).to_bytes(2, "big") + len(tag).to_bytes(2, "big") + tag + len(raw).to_bytes(8, "big") + raw)


def reseal(db, intent, mutate):
    receipt = json.loads(db.execute("SELECT receipt_body FROM intents WHERE intent_id=?", (intent,)).fetchone()[0])
    old = receipt["record_id"]
    payload = json.loads(db.execute("SELECT canonical_body FROM records WHERE record_id=?", (old,)).fetchone()[0])
    mutate(payload["data"])
    raw = encode(payload)
    new = content_id("observation", payload)
    db.execute("UPDATE records SET record_id=?,canonical_body=?,body_digest=? WHERE record_id=?", (new, raw, digest(raw), old))
    receipt["record_id"] = new
    body = encode(receipt)
    birth = int(receipt["committed_sequence"])
    profile = db.execute("SELECT profile_id FROM workspace_header").fetchone()[0]
    request = digest(encode(dict(operation="observation_v1", record_id=new, profile_id=profile)))
    db.execute("UPDATE intents SET receipt_body=?,receipt_digest=?,request_digest=? WHERE intent_id=?", (body, digest(body), request, intent))
    db.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?", (body, digest(body), birth))
    db.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='observation-v1' AND entity_key=?", (body, digest(body), intent))
    for sequence, key_body in db.execute("SELECT sequence,canonical_body FROM facts WHERE kind='OBSERVATION_KEY_V2' AND causal_sequence=?", (birth,)).fetchall():
        key = json.loads(key_body)
        key["record_id"] = new
        raw = encode(key)
        db.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?", (raw, digest(raw), sequence))
        db.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='observation-key-v2' AND valid_from=?", (raw, digest(raw), sequence))


class CrossReferences(unittest.TestCase):
    def test_resealed_native_relationships(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a", key="key")
        fixture.publish("b", key="other")
        fixture.initialize()
        scan, _ = fixture.scan()
        intent = fixture.intent()
        receipt = fixture.call("replay", intent=intent, cursor=scan, index=0, directory=fixture.source)["data"]["receipts"][0]
        stage = receipt["stage"]["receipt"]["intent_id"]
        alias = fixture.intent()
        fixture.call("replay", intent=alias, cursor=scan, index=0, directory=fixture.source)
        publish_empty_list(fixture.source, fixture.reg, list_locator="z.rf-list.json")
        empty_scan, _ = fixture.scan()
        empty = fixture.intent()
        fixture.call("replay", intent=empty, cursor=empty_scan, index=2, directory=fixture.source)
        original = fixture.workspace

        def source_producer(data):
            data["registration"]["producer_id"] = "different-producer"
            data["scope_id"] = content_id("scope", data["registration"])

        def source_field(field, value):
            def mutate(data):
                data["registration"][field] = value
                data["scope_id"] = content_id("scope", data["registration"])
            return mutate

        def resealed_generation(data):
            data["list"]["payload"]["generation_id"] = "different-generation"
            data["list"]["document_id"] = content_id("contract", data["list"]["payload"])

        def nonempty_outcome(data):
            data["empty_list"]["payload"]["objects"] = receipt["stage"]["record"]["payload"]["data"]["list"]["payload"]["objects"]
            data["empty_list"]["document_id"] = content_id("contract", data["empty_list"]["payload"])

        cases = [
            ("valid-reseal-control", stage, lambda d: None, intent, True),
            ("source-producer", fixture.source_intent, source_producer, intent, False),
            ("source-channel", fixture.source_intent, source_field("channel_id", "other-channel"), intent, False),
            ("source-revision", fixture.source_intent, source_field("scope_revision", "2"), intent, False),
            ("source-registration", fixture.source_intent, source_field("producer_registration_id", "p2"), intent, False),
            ("source-wire", fixture.source_intent, source_field("wire", "unknown-wire"), intent, False),
            ("source-required-facet", fixture.source_intent, source_field("required_facets", ["unknown-required"]), intent, False),
            ("scan-root", scan, lambda d: d["directory_version"]["root"].update(inode="1"), intent, False),
            ("stage-root", stage, lambda d: d["root"].update(inode="1"), intent, False),
            ("stage-other-candidate", stage, lambda d: d.update(candidate_index="1"), intent, False),
            ("resealed-list-generation", stage, resealed_generation, intent, False),
            ("stage-logical-key", stage, lambda d: d.update(logical_key="observation:sha256:" + "0" * 64), intent, False),
            ("stage-physical-key", stage, lambda d: d.update(physical_key="observation:sha256:" + "0" * 64), intent, False),
            ("stage-false-completion", stage, lambda d: d.update(list_complete=False), intent, False),
            ("stage-forward-progress", stage, lambda d: d.update(previous_receipts=[intent]), intent, False),
            ("stage-forward-source", stage, lambda d: d.update(source_intent=intent), intent, False),
            ("alias-other-candidate", alias, lambda d: d.update(candidate_index="1"), alias, False),
            ("alias-false-completion", alias, lambda d: d.update(list_complete=False), alias, False),
            ("alias-forward-target", alias, lambda d: d.update(receipt_intent=alias), alias, False),
            ("empty-wrong-candidate", empty, lambda d: d.update(candidate_index="0"), empty, False),
            ("empty-resealed-nonempty-list", empty, nonempty_outcome, empty, False),
            ("empty-false-progress", empty, lambda d: d.update(receipt_intents=[intent]), empty, False),
        ]
        for name, modified, mutate, inspected, valid in cases:
            with self.subTest(name=name):
                fixture.workspace = fixture.root / name
                shutil.copytree(original, fixture.workspace)
                with closing(sqlite3.connect(fixture.workspace / "metadata.sqlite")) as db:
                    with db:
                        reseal(db, modified, mutate)
                response = fixture.call("intent", intent=inspected, expect=0 if valid else 10)
                if not valid:
                    self.assertEqual(response["error"]["code"], "CORRUPT_STORE")
        fixture.workspace = original
        self.assertEqual(len(fixture.inspect_all()["receipts"]), 1)


if __name__ == "__main__":
    unittest.main()
