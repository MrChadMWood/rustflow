"""Physical DDL, semantic contracts and source provenance are separate gates."""

import hashlib
import json
from pathlib import Path
import unittest
import test_store_cli as stores
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# Store format and recovery oracles, not elapsed time: setUp binds the candidate
# with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class StorageFormatLayers(unittest.TestCase):
    setUpClass = classmethod(stores.NativeStore.setUpClass.__func__)
    setUp = stores.NativeStore.setUp
    argv = stores.NativeStore.argv
    call = stores.NativeStore.call
    observe = stores.NativeStore.observe
    paused = stores.NativeStore.paused

    def initialized(self):
        result, body = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        raw = (self.workspace / "format.json").read_bytes()
        self.assertEqual(raw[:5], b"lf/2\n")
        return json.loads(raw[5:])

    def rewrite_catalog(self, transform):
        with database(self.workspace / "metadata.sqlite") as connection:
            sql = connection.execute(
                "SELECT sql FROM sqlite_master WHERE name='records'"
            ).fetchone()[0]
            connection.execute("PRAGMA writable_schema=ON")
            connection.execute(
                "UPDATE sqlite_master SET sql=? WHERE name='records'", (transform(sql),)
            )
            connection.execute("PRAGMA writable_schema=OFF")

    def test_current_descriptor_separates_physical_semantic_and_raw_source_identity(
        self,
    ):
        descriptor = self.initialized()
        source = (
            "sha256:"
            + hashlib.sha256(
                (ROOT / "crates/flow-store/src/schema.sql").read_bytes()
            ).hexdigest()
        )
        self.assertEqual(descriptor["ddl_source_digest"], source)
        self.assertNotEqual(descriptor["schema_digest"], source)
        self.assertEqual(
            descriptor["record_contracts"]["required_contracts"]["task-context"], 3
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT schema_digest FROM schema_info").fetchone()[
                    0
                ],
                descriptor["schema_digest"],
            )
            initial = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE sequence=1"
                ).fetchone()[0]
            )
            self.assertEqual(
                initial["record_contracts_digest"],
                descriptor["record_contracts_digest"],
            )

    def test_comment_only_actual_catalog_changes_open_without_mutation(self):
        self.initialized()
        self.rewrite_catalog(
            lambda sql: sql.replace("CREATE TABLE", "CREATE /* source-only */ TABLE", 1)
        )
        before = (self.workspace / "metadata.sqlite").read_bytes()
        result, body = self.call("inspect")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(before, (self.workspace / "metadata.sqlite").read_bytes())

    def test_constraint_substitution_rejects_even_with_correct_claimed_physical_digest(
        self,
    ):
        self.initialized()
        self.rewrite_catalog(
            lambda sql: sql.replace("format_major=1", "format_major=2")
        )
        before = (self.workspace / "metadata.sqlite").read_bytes()
        result, body = self.call("inspect")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(body["error"]["code"], "UNSUPPORTED_STORE_SCHEMA")
        self.assertEqual(before, (self.workspace / "metadata.sqlite").read_bytes())

    def test_unsupported_required_semantics_is_not_reported_as_physical_schema_failure(
        self,
    ):
        descriptor = self.initialized()
        descriptor["record_contracts"]["required_contracts"]["provider-operation"] = 3
        semantic = json.dumps(
            descriptor["record_contracts"], sort_keys=True, separators=(",", ":")
        ).encode()
        descriptor["record_contracts_digest"] = (
            "sha256:" + hashlib.sha256(semantic).hexdigest()
        )
        (self.workspace / "format.json").write_bytes(
            b"lf/2\n" + json.dumps(descriptor).encode()
        )
        before = {
            p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()
        }
        result, body = self.call("inspect")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(body["error"]["code"], "UNSUPPORTED_STORE_CONTRACT")
        self.assertEqual(
            before,
            {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()},
        )

    def test_header_semantic_manifest_substitution_does_not_override_committed_genesis(
        self,
    ):
        descriptor = self.initialized()
        descriptor["record_contracts"]["optional_contracts"]["display-only"] = 1
        semantic = json.dumps(
            descriptor["record_contracts"], sort_keys=True, separators=(",", ":")
        ).encode()
        descriptor["record_contracts_digest"] = (
            "sha256:" + hashlib.sha256(semantic).hexdigest()
        )
        (self.workspace / "format.json").write_bytes(
            b"lf/2\n" + json.dumps(descriptor).encode()
        )
        result, body = self.call("inspect")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(body["error"]["code"], "CORRUPT_STORE")

    def test_interrupted_lf2_init_recovers_same_genesis_and_all_three_identities(self):
        for mode in ("init-before-commit", "init-after-commit"):
            with self.subTest(mode=mode):
                self.workspace = Path(self.temp.name) / mode
                process, _ = self.paused(mode)
                original = json.loads(
                    (self.workspace / "init-request.json").read_text()
                )
                self.assertFalse((self.workspace / "format.json").exists())
                process.kill()
                process.wait()
                descriptor = self.initialized()
                result, body = self.call()
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(
                    body["data"]["genesis_event_id"], original["genesis_event_id"]
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    genesis = json.loads(
                        connection.execute(
                            "SELECT canonical_body FROM facts WHERE sequence=1"
                        ).fetchone()[0]
                    )
                    self.assertEqual(
                        genesis["record_contracts_digest"],
                        descriptor["record_contracts_digest"],
                    )
                    self.assertEqual(
                        genesis["ddl_source_digest"], descriptor["ddl_source_digest"]
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT schema_digest FROM schema_info"
                        ).fetchone()[0],
                        descriptor["schema_digest"],
                    )
                self.assertEqual(
                    self.call("inspect")[1]["data"]["accepted_event_count"], "1"
                )
