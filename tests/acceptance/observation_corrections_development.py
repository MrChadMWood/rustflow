"""Review-HOLD regressions on fresh native histories and private negative copies."""
from contextlib import closing
import json
import os
import shutil
import sqlite3
import subprocess
import select
import unittest

import observation_files_development as fixtures
from observation_crossrefs_development import encode, digest
from flow_sdk.observations import _sealed_list, _publish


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
    def test_mixed_keyed_history_observation_retention_and_plan_admission(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a")
        request = fixture.root / "mixed-root-input.json"
        profile = fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"
        unrelated = fixture.root / "unrelated.raw"
        unrelated.write_bytes(b"unreferenced mixed-retention fixture")
        data = dict(workspace=str(fixture.workspace), raw=str(unrelated), capture_digest=digest(fixture.event),
                    profile=str(profile), preview=str(fixture.root / "unprotected-preview.json"))

        def run(action):
            request.write_text(json.dumps(dict(data, action=action)))
            result = subprocess.run([os.environ["OBSERVATION_STORE_TEST"],
                "workspace::observation_receipts::crash_tests::observation_root_absence_child",
                "--ignored", "--exact", "--nocapture"],
                env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)),
                capture_output=True, timeout=60)
            (fixture.root / (action + ".log")).write_bytes(result.stdout + result.stderr)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn(b"1 passed", result.stdout)

        run("mixed-init")
        run("prepare")
        run("plan-memory")
        source = fixture.root / "keyed.py"
        source.write_text('from flow_sdk import DAG, task, TaskContext\n'
            '@task(codec="file", max_bytes=1024)\ndef rows(*, context: TaskContext):\n    raise RuntimeError("deliberate producer failure")\n'
            '@task\ndef mapped(item=None):\n    return item\n'
            'with DAG("mixed_retention", keyed_expansions_version=2) as workflow:\n'
            '    producer = rows()\n    child = mapped()\n'
            '    workflow.keyed_map(child, producer, input_names=["item"])\n')
        policy = fixture.root / "invocation-policy.json"
        policy.write_text(json.dumps(dict(version=2, clock_kind="LINUX_BOOTTIME_TIME_NAMESPACE_CS:2",
            recovery="QUIESCENT_NEVER_ADMITTED:1", maximum_segments="3",
            overall_deadline_ms="30000", segment_deadline_ms="9000")))
        result = subprocess.run([fixture.flow, "run", str(source), "--workspace", str(fixture.workspace),
            "--profile", str(profile), "--candidate-profile", "--interpreter",
            os.environ.get("OBSERVATION_PYTHON", "/home/developer/Projects/RustFlow/rustflow/.venv-dev/bin/python"),
            "--trust-project", "--invocation-policy-file", str(policy),
            "--intent", fixture.intent(), "--json"], capture_output=True, timeout=60)
        (fixture.root / "keyed-run.json").write_bytes(result.stdout)
        (fixture.root / "keyed-run.stderr").write_bytes(result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["outcomes"]["execution"], "FAILED", outcome)
        saved_source = fixture.root / "saved.py"
        saved_source.write_text('from flow_sdk import DAG, task\n'
            '@task\ndef useful():\n    return 3\n'
            'with DAG("saved_retention") as graph:\n    useful()\n')
        saved = subprocess.run([fixture.flow, "plan", str(saved_source), "--workspace", str(fixture.workspace),
            "--profile", str(profile), "--candidate-profile", "--interpreter",
            os.environ.get("OBSERVATION_PYTHON", "/home/developer/Projects/RustFlow/rustflow/.venv-dev/bin/python"),
            "--trust-project", "--intent", fixture.intent(), "--plan-intent", fixture.intent(),
            "--save-intent", fixture.intent(), "--json"], capture_output=True, timeout=60)
        (fixture.root / "saved-plan.json").write_bytes(saved.stdout)
        (fixture.root / "saved-plan.stderr").write_bytes(saved.stderr)
        self.assertEqual(saved.returncode, 0, saved.stdout + saved.stderr)
        fixture.source_intent = fixture.intent()
        fixture.call("register", intent=fixture.source_intent, directory=fixture.source, registration=fixture.registration)
        scan, _ = fixture.scan()
        fixture.call("replay", intent=fixture.intent(), cursor=scan, index=0, directory=fixture.source)
        run("mixed-check")

    def test_retention_preview_and_confirm_require_complete_observation_journal(self):
        for corruption in ("orphan_fact", "orphan_projection", "lost_capture_primaries"):
            with self.subTest(corruption=corruption):
                fixture = fixtures.LocalObservation()
                fixture.setUp()
                fixture.publish("a")
                fixture.initialize()
                request = fixture.root / "root-proof-input.json"
                data = dict(workspace=str(fixture.workspace), raw=str(fixture.source / "a.json"),
                    profile=str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
                    preview=str(fixture.root / "earlier-unprotected-preview.json"))

                def run(action):
                    request.write_text(json.dumps(dict(data, action=action)))
                    result = subprocess.run([os.environ["OBSERVATION_STORE_TEST"],
                        "workspace::observation_receipts::crash_tests::observation_root_absence_child",
                        "--ignored", "--exact", "--nocapture"],
                        env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)),
                        capture_output=True, timeout=60)
                    (fixture.root / ("roots-" + action + ".log")).write_bytes(result.stdout + result.stderr)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertIn(b"1 passed", result.stdout)

                run("prepare")
                scan, _ = fixture.scan()
                fixture.call("replay", intent=fixture.intent(), cursor=scan, index=0, directory=fixture.source)
                run("protected")
                # Clone only the owned database, preserving the genuine managed
                # file inode/witness in this private fixture. Keep the untouched
                # seed database/WAL/SHM; never mutate the preserved positive DB.
                database = fixture.workspace / "metadata.sqlite"
                clone = fixture.root / "negative.sqlite"
                with closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True)) as source:
                    with closing(sqlite3.connect(clone)) as destination:
                        source.backup(destination)
                for suffix in ("", "-wal", "-shm"):
                    original = fixture.workspace / ("metadata.sqlite" + suffix)
                    if original.exists():
                        original.rename(fixture.root / ("positive-metadata.sqlite" + suffix))
                clone.rename(database)
                database.chmod(0o600)
                with closing(sqlite3.connect(database)) as db:
                    if corruption == "orphan_fact":
                        columns = [row[1] for row in db.execute("PRAGMA table_info(facts)")]
                        values = list(db.execute("SELECT * FROM facts WHERE kind='OBSERVATION_KEY_V2' LIMIT 1").fetchone())
                        values[columns.index("sequence")] = db.execute("SELECT max(sequence)+1 FROM facts").fetchone()[0]
                        values[columns.index("causal_sequence")] = 1
                        values[columns.index("entity_id")] = "orphan-key"
                        db.execute("INSERT INTO facts VALUES(" + ",".join("?" for _ in values) + ")", values)
                    elif corruption == "orphan_projection":
                        columns = [row[1] for row in db.execute("PRAGMA table_info(read_projection_versions)")]
                        values = list(db.execute("SELECT * FROM read_projection_versions WHERE projection_name='observation-key-v2' LIMIT 1").fetchone())
                        values[columns.index("entity_key")] = "orphan-projection"
                        values[columns.index("valid_from")] = db.execute("SELECT max(sequence)+1 FROM facts").fetchone()[0]
                        db.execute("INSERT INTO read_projection_versions VALUES(" + ",".join("?" for _ in values) + ")", values)
                    else:
                        records = [(id, json.loads(raw)) for id, raw in db.execute("SELECT record_id,canonical_body FROM records WHERE domain='observation'")]
                        removed = 0
                        for record_id, payload in records:
                            if payload["kind"] not in ("STAGE", "RECEIPT"):
                                continue
                            intent = payload["intent_id"]
                            db.execute("DELETE FROM facts WHERE kind='OBSERVATION_V1' AND entity_id=?", (intent,))
                            db.execute("DELETE FROM read_projection_versions WHERE projection_name='observation-v1' AND entity_key=?", (intent,))
                            db.execute("DELETE FROM intents WHERE intent_id=?", (intent,))
                            db.execute("DELETE FROM records WHERE record_id=?", (record_id,))
                            removed += 1
                        self.assertEqual(removed, 2)
                        self.assertGreater(db.execute("SELECT count(*) FROM facts WHERE kind='OBSERVATION_KEY_V2'").fetchone()[0], 0)
                    db.commit()
                run(corruption)

    def test_parent_prefix_rejects_empty_single_and_other_scan(self):
        self.parent_prefix_case(False)

    def test_parent_alias_prefix_continues_original_request(self):
        self.parent_prefix_case(True)

    def test_parent_alias_prefix_single_scan_continuation(self):
        # Distinct ordinary finite history. The two-scan alias continuation's
        # retained resource failure remains a separate held test above.
        self.parent_prefix_case(True, other_scan=False)

    def parent_prefix_case(self, alias_prefix, other_scan=True):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        a = fixture.publish("a")
        b = fixture.publish("b")
        fd = os.open(fixture.source, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for name, entries in [("m", a["payload"]["objects"] + b["payload"]["objects"]), ("z", [])]:
                _, raw = _sealed_list(fixture.reg, entries, 1024)
                _publish(fd, name + ".rf-list.json", raw)
        finally:
            os.close(fd)
        fixture.initialize()
        scan, page = fixture.scan()
        other_scan = fixture.scan()[0] if other_scan else scan
        names = [candidate["locator"] for candidate in page["data"]["record"]["payload"]["data"]["candidates"]]
        request = fixture.root / "parent-prefix-input.json"
        request.write_text(json.dumps(dict(workspace=str(fixture.workspace), directory=str(fixture.source),
            profile=str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
            scan=scan, other_scan=other_scan, alias_prefix=alias_prefix, index=names.index("m.rf-list.json"),
            empty_index=names.index("z.rf-list.json"), single_index=names.index("a.rf-list.json"))))

        def tables():
            with closing(sqlite3.connect(f"file:{fixture.workspace}/metadata.sqlite?mode=ro", uri=True)) as db:
                names = [row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
                return {name: db.execute('SELECT * FROM "' + name.replace('"', '""') + '" ORDER BY rowid').fetchall() for name in names}

        child = subprocess.Popen([os.environ["OBSERVATION_RUNTIME_TEST"],
            "observation::replay::parent_prefix_binding_child", "--ignored", "--exact", "--nocapture"],
            env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        output = bytearray()

        def wait(marker):
            while marker not in output:
                self.assertTrue(select.select([child.stdout], [], [], 30)[0], output)
                byte = os.read(child.stdout.fileno(), 1)
                self.assertTrue(byte, output)
                output.extend(byte)

        try:
            wait(b"PREFIX_READY\n")
            before = tables()
            child.stdin.write(b"x")
            child.stdin.flush()
            wait(b"REFUSED\n")
            self.assertEqual(before, tables())
            rest, error = child.communicate(b"x", timeout=60)
            output.extend(rest)
            (fixture.root / "parent-prefix-native.log").write_bytes(output + error)
            self.assertEqual(child.returncode, 0, output + error)
            self.assertIn(b"1 passed", output)
        finally:
            if child.poll() is None:
                child.kill()
                rest, error = child.communicate(timeout=10)
                (fixture.root / "parent-prefix-failed.log").write_bytes(output + rest + error)

    def test_same_five_occurrence_corpus_in_finite_pairwise_workspaces(self):
        # Full corpus retained unchanged in one producer directory. These are
        # separate ordinary workspace consumers, not a replacement PASS for the
        # held five-receipt single-workspace invocation/history obligation.
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a")
        fixture.publish("b")
        fixture.publish("c", key="key")
        fixture.publish("d", key="key")
        fixture.publish("e", fixture.event.replace(b'"COMPLETE"', b'"FAIL"'), key="key")
        for path in fixture.source.iterdir():
            path.chmod(0o444)
        fixture.source.chmod(0o555)
        before = {path.name: (path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_ctime_ns)
                  for path in fixture.source.iterdir()}
        workspaces = []
        observed = set()
        for left, right, status in [(0,1,"INCOMPARABLE"), (2,3,"SAME_LOGICAL_EVENT"), (2,4,"CONFLICT")]:
            fixture.workspace = fixture.root / f"pair-{left}-{right}"
            fixture.number = 0
            fixture.initialize()
            scan, page = fixture.scan()
            self.assertEqual(len(page["data"]["record"]["payload"]["data"]["candidates"]), 5)
            ids = []
            physical = []
            for index in (left, right):
                intent = fixture.intent()
                replay = fixture.call("replay", intent=intent, cursor=scan, index=index, directory=fixture.source)
                ids.append(intent)
                physical.append(replay["data"]["receipts"][0]["stage"]["record"]["payload"]["data"]["physical_key"])
                observed.add(index)
            self.assertNotEqual(*physical)
            self.assertEqual(fixture.call("compare", left=ids[0], right=ids[1])["data"]["status"], status)
            alias = fixture.intent()
            fixture.call("replay", intent=alias, cursor=scan, index=left, directory=fixture.source)
            self.assertEqual(len(fixture.inspect_all()["receipts"]), 2)
            workspaces.append((fixture.workspace, scan, [(ids[0],left), (ids[1],right), (alias,left)]))
        self.assertEqual(observed, set(range(5)))
        self.assertEqual(before, {path.name: (path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_ctime_ns)
                                  for path in fixture.source.iterdir()})
        fixture.source.rename(fixture.root / "source-offline")
        for workspace, scan, requests in workspaces:
            fixture.workspace = workspace
            for intent, index in requests:
                self.assertEqual(fixture.call("replay", intent=intent, cursor=scan, index=index,
                                              directory=fixture.source)["data"]["source_access"], "NOT_REQUIRED")
            self.assertEqual(len(fixture.inspect_all()["receipts"]), 2)

    def test_five_occurrence_corpus_published_before_one_scan(self):
        # Same five producer occurrences and logical outcomes as the original
        # incremental-arrival journey; no event/list/profile ceiling is reduced.
        # A single genuine scan avoids retaining three historical discovery pages.
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a")
        fixture.publish("b")
        fixture.publish("c", key="key")
        fixture.publish("d", key="key")
        fixture.publish("e", fixture.event.replace(b'"COMPLETE"', b'"FAIL"'), key="key")
        fixture.initialize()
        scan, _ = fixture.scan()
        intents = []
        for index in range(5):
            intent = fixture.intent()
            fixture.call("replay", intent=intent, cursor=scan, index=index, directory=fixture.source)
            intents.append(intent)
        receipts = fixture.inspect_all()["receipts"]
        self.assertEqual(len(receipts), 5)
        self.assertEqual(fixture.call("compare", left=intents[2], right=intents[3])["data"]["status"], "SAME_LOGICAL_EVENT")
        self.assertEqual(fixture.call("compare", left=intents[2], right=intents[4])["data"]["status"], "CONFLICT")
        self.assertEqual(fixture.call("compare", left=intents[0], right=intents[1])["data"]["status"], "INCOMPARABLE")
        alias = fixture.intent()
        fixture.call("replay", intent=alias, cursor=scan, index=0, directory=fixture.source)
        fixture.source.rename(fixture.root / "source-offline")
        for intent, index in [*zip(intents, range(5)), (alias, 0)]:
            replay = fixture.call("replay", intent=intent, cursor=scan, index=index, directory=fixture.source)
            self.assertEqual(replay["data"]["source_access"], "NOT_REQUIRED")
        self.assertEqual(len(fixture.inspect_all()["receipts"]), 5)

    def test_incomplete_prefix_child_binds_original_scan_and_member(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        a = fixture.publish("a")
        b = fixture.publish("b")
        document, raw_list = _sealed_list(fixture.reg, a["payload"]["objects"] + b["payload"]["objects"], 1024)
        fd = os.open(fixture.source, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            _publish(fd, "m.rf-list.json", raw_list)
        finally:
            os.close(fd)
        fixture.initialize()
        scan, _ = fixture.scan()
        stages = []
        for index in (0, 1):
            receipt = fixture.call("replay", intent=fixture.intent(), cursor=scan, index=index,
                                   directory=fixture.source)["data"]["receipts"][0]
            stages.append(receipt["stage"]["record"]["payload"]["data"])
        fixture.workspace = fixture.root / "prefix-workspace"
        fixture.number = 0
        fixture.initialize()
        original, page = fixture.scan()
        other_scan, _ = fixture.scan()
        candidate = page["data"]["record"]["payload"]["data"]["candidates"][2]
        self.assertEqual(candidate["locator"], "m.rf-list.json")
        for index, stage in enumerate(stages):
            stage.update(scan_intent=original, list=document, list_locator=candidate["locator"],
                         list_witness=candidate["witness"], candidate_index="2", entry_index=str(index),
                         list_complete=index == 1)
        request = fixture.root / "prefix-input.json"
        request.write_text(json.dumps(dict(workspace=str(fixture.workspace),
            profile=str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
            registration=fixture.reg, data=stages, other_scan=other_scan,
            raw=[str(fixture.source / "a.json"), str(fixture.source / "b.json")])))
        result = subprocess.run([os.environ["OBSERVATION_STORE_TEST"],
            "workspace::observation_receipts::crash_tests::observation_prefix_child",
            "--ignored", "--exact", "--nocapture"],
            env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)), capture_output=True, timeout=60)
        (fixture.root / "prefix-native.log").write_bytes(result.stdout + result.stderr)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(b"1 passed", result.stdout)

    def test_h3_actual_held_list_descriptor_replacement(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a")
        fixture.initialize()
        scan, _ = fixture.scan()
        receipt = fixture.call("replay", intent=fixture.intent(), cursor=scan, index=0,
                               directory=fixture.source)["data"]["receipts"][0]
        request = fixture.root / "descriptor-input.json"
        request.write_text(json.dumps(dict(
            workspace=str(fixture.workspace), directory=str(fixture.source),
            profile=str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
            registration=fixture.reg, data=receipt["stage"]["record"]["payload"]["data"])))

        def tables():
            with closing(sqlite3.connect(f"file:{fixture.workspace}/metadata.sqlite?mode=ro", uri=True)) as db:
                names = [row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
                return {name: db.execute('SELECT * FROM "' + name.replace('"', '""') + '" ORDER BY rowid').fetchall() for name in names}

        child = subprocess.Popen([os.environ["OBSERVATION_RUNTIME_TEST"],
            "observation::replay::alias_list_replacement_child", "--ignored", "--exact", "--nocapture"],
            env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        prefix = b""
        try:
            # The Store owner is acquired before READY; snapshots include every
            # table after owner acquisition and bracket only the failed request.
            while b"READY\n" not in prefix:
                self.assertTrue(select.select([child.stdout], [], [], 30)[0])
                byte = os.read(child.stdout.fileno(), 1)
                self.assertTrue(byte, prefix)
                prefix += byte
            before = tables()
            output, error = child.communicate(b"x", timeout=30)
            (fixture.root / "descriptor-native.log").write_bytes(prefix + output + error)
            self.assertEqual(child.returncode, 0, prefix + output + error)
            self.assertIn(b"1 passed", output)
            self.assertEqual(before, tables())
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=10)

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
