"""Reached format seal errors preserve committed genesis and same-intent recovery."""

import importlib.util
import json
import os
from pathlib import Path
import unittest

import test_store_cli as existing
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# Store format and recovery oracles, not elapsed time: setUp binds the candidate
# with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class InitializationSealPhases(unittest.TestCase):
    setUp = existing.NativeStore.setUp
    argv = existing.NativeStore.argv
    call = existing.NativeStore.call
    paused = existing.NativeStore.paused
    observe = existing.NativeStore.observe

    @classmethod
    def setUpClass(cls):
        existing.NativeStore.setUpClass.__func__(cls)

    def seal_fault(self, boundary):
        process, _ = self.paused("init-after-commit")
        request = json.loads((self.workspace / "init-request.json").read_text())
        self.assertFalse((self.workspace / "format.json").exists())
        with database(
            f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True
        ) as connection:
            genesis = connection.execute(
                "SELECT head_acceptance,last_sequence,record_count,accepted_event_count FROM workspace_header"
            ).fetchone()
        self.assertEqual(genesis[0], request["genesis_event_id"])
        self.assertEqual(genesis[3], 1)
        spec = importlib.util.spec_from_file_location(
            "init_seal_faults", ROOT / "tools/artifact_faults.py"
        )
        faults = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(faults)
        report = faults.release_with_fault(
            process,
            self.workspace,
            boundary,
            initialization_descriptor=True,
            observe_lock_close=True,
        )
        self.observe("format_seal_fault", report=report, genesis=genesis)
        self.assertEqual(report["status"], "OBSERVED", report)
        self.assertTrue(all(report["cleanup"].values()), report)
        self.assertNotEqual(report["exit_code"], 0)
        self.assertEqual(report["stdout"], "")
        self.assertEqual(report["stderr"].strip(), "STORAGE_IO")
        self.assertEqual(len(report["injected"]), 1)
        self.assertEqual(
            {event["lock"] for event in report["lock_release_observations"]},
            {"owner.lock", "retention.lock"},
        )
        self.assertTrue(
            all(
                not event["open_database_descriptors"]
                for event in report["lock_release_observations"]
            )
        )
        self.assertEqual(
            (self.workspace / "format.json").exists(), boundary == "directory-sync"
        )
        with database(
            f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True
        ) as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT head_acceptance,last_sequence,record_count,accepted_event_count FROM workspace_header"
                ).fetchone(),
                genesis,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='GENESIS_ACCEPTED'"
                ).fetchone()[0],
                1,
            )
        recovered, result = self.call()
        self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
        self.assertEqual(
            result["data"]["genesis_event_id"], request["genesis_event_id"]
        )
        self.assertEqual(self.call("inspect")[1]["data"]["accepted_event_count"], "1")

    def test_format_file_sync_error_after_sql_commit_has_no_ack_and_recovers(self):
        self.seal_fault("file-sync")

    def test_format_directory_sync_error_after_rename_has_no_ack_and_recovers(self):
        self.seal_fault("directory-sync")

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_INITIALIZATION_SEAL_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="INITIALIZATION_FORMAT_SEAL_PHASES",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")


if __name__ == "__main__":
    unittest.main()
