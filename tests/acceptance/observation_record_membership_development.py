"""One unowned same-birth SOURCE row must not hide behind its genuine neighbor."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import unittest

import observation_files_development as fixtures
from observation_crossrefs_development import content_id, digest, encode


def tables(path):
    # Sealed historical copies are closed; immutable reads must not introduce
    # WAL/SHM alternatives that would preempt the native membership gate.
    options = "mode=ro&immutable=1" if path.name == "historical.sqlite" else "mode=ro"
    with closing(sqlite3.connect(f"file:{path}?{options}", uri=True)) as db:
        names = [row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
        return {name: [[dict(blob=value.hex()) if isinstance(value, bytes) else value for value in row]
                       for row in db.execute('SELECT * FROM "' + name.replace('"', '""') + '" ORDER BY rowid')]
                for name in names}


def shadow(path, source_intent):
    """SQL is used only on a private negative DB, never as positive authority."""
    before = tables(path)
    with closing(sqlite3.connect(path)) as db:
        row = db.execute("SELECT r.* FROM records r JOIN intents i ON i.committed_sequence=r.created_sequence "
                         "WHERE i.intent_id=? AND r.domain='observation'", (source_intent,)).fetchone()
        columns = [row[1] for row in db.execute("PRAGMA table_info(records)")]
        values = dict(zip(columns, row))
        payload = json.loads(values["canonical_body"])
        assert payload["kind"] == "SOURCE"
        payload["intent_id"] = "command:r128:" + "d" * 32
        payload["data"]["registration"]["source_id"] = "shadow-source"
        payload["data"]["scope_id"] = content_id("scope", payload["data"]["registration"])
        raw = encode(payload)
        values.update(record_id=content_id("observation", payload), canonical_body=raw, body_digest=digest(raw))
        assert values["domain"] == "observation" and values["format_major"] == 1
        db.execute("INSERT INTO records VALUES(" + ",".join("?" for _ in columns) + ")",
                   [values[name] for name in columns])
        db.commit()
    after = tables(path)
    for name in before:
        if name != "records":
            assert before[name] == after[name], name
    assert len(after["records"]) == len(before["records"]) + 1
    assert all(row in after["records"] for row in before["records"])
    return dict(record_id=values["record_id"], birth=values["created_sequence"],
                domain=values["domain"], version=values["format_major"], payload=payload,
                only_added_record=True, other_tables_equal=True)


def seal_bundle(bundle):
    manifest = json.loads((bundle / "backup-manifest.json").read_bytes())
    for entry in manifest["payloads"]:
        if entry["role"] == "native_metadata":
            raw = (bundle / entry["locator"]).read_bytes()
            entry.update(digest=digest(raw), byte_count=len(raw))
    raw = encode(manifest)
    (bundle / "backup-manifest.json").write_bytes(raw)
    magic = (bundle / "format.json").read_bytes()[:6]
    outer = json.loads((bundle / "format.json").read_bytes()[6:])
    outer["manifest_digest"] = digest(raw)
    (bundle / "format.json").write_bytes(magic + encode(outer))
    checks = []
    for entry in manifest["payloads"]:
        if entry["availability"] == "AVAILABLE":
            raw = (bundle / entry["locator"]).read_bytes()
            assert len(raw) == entry["byte_count"] and digest(raw) == entry["digest"]
            checks.append(dict(locator=entry["locator"], digest=entry["digest"], byte_count=len(raw)))
    assert outer["manifest_digest"] == digest((bundle / "backup-manifest.json").read_bytes())
    return dict(manifest_digest=outer["manifest_digest"], payloads=checks)


class RecordMembership(unittest.TestCase):
    def test_shadow_source_record_rejected_by_complete_native_journal(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.publish("a")
        fixture.initialize()
        profile = fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"
        request = fixture.root / "membership-input.json"
        data = dict(workspace=str(fixture.workspace), raw=str(fixture.source / "a.json"),
                    profile=str(profile), preview=str(fixture.root / "unprotected-preview.json"))
        commands = []

        def native(name, body):
            request.write_text(json.dumps(body))
            argv = [os.environ["OBSERVATION_STORE_TEST"],
                    "workspace::observation_receipts::crash_tests::" + name,
                    "--ignored", "--exact", "--nocapture"]
            result = subprocess.run(argv, env=dict(os.environ, OBSERVATION_CORRECTION_INPUT=str(request)),
                                    capture_output=True, timeout=120)
            label = body.get("action", "positive" if body.get("valid") else "negative")
            (fixture.root / (name + "-" + label + ".log")).write_bytes(result.stdout + result.stderr)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn(b"1 passed", result.stdout)

        def call(label, args, error=None):
            argv = [fixture.flow, *map(str, args), "--profile", str(profile), "--candidate-profile", "--json"]
            result = subprocess.run(argv, env=dict(os.environ, PATH="/nonexistent"),
                                    capture_output=True, text=True, timeout=120)
            commands.append(dict(label=label, argv=argv, exit=result.returncode,
                                 stdout=result.stdout, stderr=result.stderr, expected=error))
            (fixture.root / "commands.json").write_text(json.dumps(commands, indent=2))
            if error:
                self.assertNotEqual(result.returncode, 0, commands[-1])
                self.assertEqual(json.loads(result.stdout)["error"]["code"], error, commands[-1])
            else:
                self.assertEqual(result.returncode, 0, commands[-1])

        # Native install/preview supplies real AVAILABLE bytes and an authentic
        # unprotected preview. No SQL-generated positive record or receipt.
        native("observation_root_absence_child", dict(data, action="prepare"))
        source = fixture.call("intent", intent=fixture.source_intent)["data"]
        body = dict(workspace=str(fixture.workspace), profile=str(profile), registration=fixture.reg,
                    root=source["record"]["payload"]["data"]["root"], hit=fixture.source_intent)
        native("observation_h1_child", dict(body, valid=True, images=str(fixture.root / "valid-owner")))
        intact = fixture.root / "intact-bundle"
        call("intact-backup", ["backup", "--workspace", fixture.workspace, "--output", intact])
        restored = fixture.root / "intact-restored"
        call("intact-restore", ["restore", "--input", intact, "--output", restored])
        call("intact-inactive-source", ["observation", "intent", "--intent", fixture.source_intent, "--workspace", restored])
        # Keep the genuine seed files. Only the private database clone takes the
        # active fixture locator; original managed files/inodes stay untouched.
        database = fixture.workspace / "metadata.sqlite"
        clone = fixture.root / "negative.sqlite"
        with closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True)) as original:
            with closing(sqlite3.connect(clone)) as target:
                original.backup(target)
        for suffix in ("", "-wal", "-shm"):
            original = fixture.workspace / ("metadata.sqlite" + suffix)
            if original.exists():
                original.rename(fixture.root / ("intact-metadata.sqlite" + suffix))
        clone.rename(database)
        database.chmod(0o600)
        added = shadow(database, fixture.source_intent)
        native("observation_h1_child", dict(body, valid=False, images=str(fixture.root / "negative-owner")))
        # Images above are taken after legitimate native writer acquisition.
        for label in ("valid-owner", "negative-owner"):
            self.assertEqual((fixture.root / (label + "-before.txt")).read_bytes(),
                             (fixture.root / (label + "-after.txt")).read_bytes())
        before = tables(database)
        refused = fixture.root / "refused-backup"
        call("shadow-backup", ["backup", "--workspace", fixture.workspace, "--output", refused], "CORRUPT_STORE")
        self.assertFalse(refused.exists())
        call("shadow-missing-intent", ["observation", "intent", "--intent", "command:r128:" + "f" * 32,
                                      "--workspace", fixture.workspace], "CORRUPT_STORE")
        native("observation_root_absence_child", dict(data, action="shadow-record"))
        self.assertEqual(tables(database), before)
        (fixture.root / "live-before.json").write_text(json.dumps(before, indent=2))
        (fixture.root / "live-after.json").write_text(json.dumps(tables(database), indent=2))
        negative = fixture.root / "shadow-bundle"
        shutil.copytree(intact, negative, symlinks=True)
        inactive_added = shadow(negative / "historical.sqlite", fixture.source_intent)
        checksums = seal_bundle(negative)
        # All outer and payload checks pass, leaving native exact membership as
        # the refusing gate, not a checksum or live-inode substitute.
        inventory = {str(p.relative_to(negative)): hashlib.sha256(p.read_bytes()).hexdigest()
                     for p in negative.rglob("*") if p.is_file() and not p.is_symlink()}
        inactive_refused = fixture.root / "refused-restore"
        call("shadow-restore", ["restore", "--input", negative, "--output", inactive_refused], "CORRUPT_STORE")
        self.assertFalse(inactive_refused.exists())
        inactive = fixture.root / "shadow-inactive"
        shutil.copytree(restored, inactive, symlinks=True)
        shadow(inactive / "historical.sqlite", fixture.source_intent)
        inactive_checksums = seal_bundle(inactive)
        inactive_image = {str(p.relative_to(inactive)): hashlib.sha256(p.read_bytes()).hexdigest()
                          for p in inactive.rglob("*") if p.is_file() and not p.is_symlink()}
        call("shadow-inactive-open", ["observation", "intent", "--intent", fixture.source_intent, "--workspace", inactive],
             "CORRUPT_STORE")
        self.assertEqual(inactive_image, {str(p.relative_to(inactive)): hashlib.sha256(p.read_bytes()).hexdigest()
                                         for p in inactive.rglob("*") if p.is_file() and not p.is_symlink()})
        self.assertEqual(inventory, {str(p.relative_to(negative)): hashlib.sha256(p.read_bytes()).hexdigest()
                                    for p in negative.rglob("*") if p.is_file() and not p.is_symlink()})
        self.assertEqual(tables(database), before)
        (fixture.root / "membership-results.json").write_text(json.dumps(dict(
            status="PASS", fixture=str(fixture.root), live_shadow=added, inactive_shadow=inactive_added,
            checksums=checksums, inactive_checksums=inactive_checksums,
            all_tables_equal=True, negative_bundle_unchanged=True,
            native_hit_miss_register=True, retention_preview_and_confirm=True,
            no_backup_or_restore_destination=True), indent=2))


if __name__ == "__main__":
    unittest.main()
