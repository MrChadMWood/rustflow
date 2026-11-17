"""Review-HOLD regressions on fresh native histories and private negative copies."""
from contextlib import closing
import json
import os
import shutil
import sqlite3
import subprocess
import unittest

import observation_files_development as fixtures
from observation_crossrefs_development import encode, digest


def displace(db, intent, prefix):
    """Reseal only asserted lookup metadata; native payload and ID stay intact."""
    receipt = json.loads(db.execute(
        "SELECT receipt_body FROM intents WHERE intent_id=?", (intent,)).fetchone()[0])
    birth = int(receipt["committed_sequence"])
    for ordinal, text in enumerate(receipt["lookup_keys"]):
        key = json.loads(text)
        if key[0] != prefix:
            continue
        key[-1] = "displaced-subject"
        changed = encode(key).decode()
        receipt["lookup_keys"][ordinal] = changed
        sequence = birth + ordinal + 1
        body = json.loads(db.execute(
            "SELECT canonical_body FROM facts WHERE sequence=?", (sequence,)).fetchone()[0])
        body["key"] = changed
        raw = encode(body)
        db.execute("UPDATE facts SET entity_id=?,canonical_body=?,body_digest=? WHERE sequence=?",
                   (changed, raw, digest(raw), sequence))
        db.execute("UPDATE read_projection_versions SET entity_key=?,body=?,body_digest=? "
                   "WHERE projection_name='observation-key-v2' AND valid_from=?",
                   (changed + ":" + intent, raw, digest(raw), sequence))
    raw = encode(receipt)
    db.execute("UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?",
               (raw, digest(raw), intent))
    db.execute("UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
               (raw, digest(raw), birth))
    db.execute("UPDATE read_projection_versions SET body=?,body_digest=? "
               "WHERE projection_name='observation-v1' AND entity_key=?",
               (raw, digest(raw), intent))


class Corrections(unittest.TestCase):
    def test_scan_continuation_changed_directory_and_late_low_name(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("m")
        fixture.publish("z")
        fixture.initialize()
        first = fixture.intent()
        page = fixture.call("list", intent=first, source_intent=fixture.source_intent,
                            directory=fixture.source, limit=3)["data"]["record"]["payload"]["data"]
        second = fixture.intent()
        following = fixture.call("list", intent=second, source_intent=fixture.source_intent,
                                 directory=fixture.source, limit=3, cursor=first)["data"]["record"]["payload"]["data"]
        # Limits count directory entries, including non-list entries and dots.
        names = [candidate["locator"] for candidate in page["candidates"] + following["candidates"]]
        self.assertEqual(sorted(names), ["m.rf-list.json", "z.rf-list.json"])
        self.assertNotEqual(page["next_offset"], following["next_offset"])
        self.assertEqual(following["previous_scan"], first)
        fixture.publish("a")
        failed = fixture.call("list", intent=fixture.intent(), source_intent=fixture.source_intent,
                              directory=fixture.source, limit=1, cursor=second, expect=2)
        self.assertEqual(failed["error"]["code"], "INVALID_OBSERVATION_CURSOR")
        _, fresh = fixture.scan()
        candidates = fresh["data"]["record"]["payload"]["data"]["candidates"]
        self.assertEqual({candidate["locator"] for candidate in candidates},
                         {"a.rf-list.json", "m.rf-list.json", "z.rf-list.json"})

    def test_h2_public_request_and_h3_alias_final_check(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a")
        fixture.initialize()
        scan, _ = fixture.scan()
        intent = fixture.intent()
        receipt = fixture.call("replay", intent=intent, cursor=scan, index=0,
                               directory=fixture.source)["data"]["receipts"][0]
        other_scan, _ = fixture.scan()
        request = fixture.root / "writer-input.json"
        request.write_text(json.dumps(dict(
            workspace=str(fixture.workspace), profile=str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
            registration=fixture.reg, data=receipt["stage"]["record"]["payload"]["data"],
            intent=intent, other_scan=other_scan, raw=str(fixture.source / "a.json"))))
        result = subprocess.run([os.environ["OBSERVATION_STORE_TEST"],
            "workspace::observation_receipts::crash_tests::observation_writers_child",
            "--ignored", "--exact", "--nocapture"],
            env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)),
            capture_output=True, timeout=60)
        (fixture.root / "writers-native.log").write_bytes(result.stdout + result.stderr)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(b"1 passed", result.stdout)

    def test_h1_native_payload_authorizes_hits_and_absence(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a")
        fixture.initialize()
        scan, _ = fixture.scan()
        intent = fixture.intent()
        receipt = fixture.call("replay", intent=intent, cursor=scan, index=0,
                               directory=fixture.source)["data"]["receipts"][0]
        stage = receipt["stage"]["receipt"]["intent_id"]
        source = fixture.call("intent", intent=fixture.source_intent)["data"]
        for prefix, modified in (("source", fixture.source_intent), ("physical", stage),
                                 ("version", stage), ("locator", stage),
                                 ("physical-receipt", intent), ("valid", stage)):
            with self.subTest(prefix=prefix):
                private = fixture.root / ("negative-" + prefix)
                shutil.copytree(fixture.workspace, private)
                with closing(sqlite3.connect(private / "metadata.sqlite")) as db:
                    before = db.execute("SELECT * FROM records ORDER BY record_id").fetchall()
                    with db:
                        displace(db, modified, prefix)
                    self.assertEqual(before, db.execute(
                        "SELECT * FROM records ORDER BY record_id").fetchall())
                request = fixture.root / (prefix + "-input.json")
                request.write_text(json.dumps(dict(
                    workspace=str(private), profile=str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
                    registration=fixture.reg, root=source["record"]["payload"]["data"]["root"],
                    hit=modified, valid=prefix == "valid")))
                result = subprocess.run([os.environ["OBSERVATION_STORE_TEST"],
                    "workspace::observation_receipts::crash_tests::observation_h1_child", "--ignored", "--exact", "--nocapture"],
                    env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)),
                    capture_output=True, timeout=60)
                (fixture.root / (prefix + "-native.log")).write_bytes(result.stdout + result.stderr)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(b"1 passed", result.stdout)


if __name__ == "__main__":
    unittest.main()
