"""Compact durable construction copies preserve public compile and replay."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

from source_journey import PROFILE, build_journey_cli, call_source, setup_workspace, source_argv
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# Compile membership oracles; none is elapsed time.
@wall_clock_incidental
class ConstructionMembers(unittest.TestCase):
    argv = source_argv
    call = call_source

    @classmethod
    def setUpClass(cls):
        build_journey_cli(cls)

    def setUp(self):
        setup_workspace(self)

    def compile_count(self, count):
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef unit():raise RuntimeError('compile must not execute tasks')\nwith DAG('members') as workflow:\n    for _ in range("
            + str(count)
            + "):unit()\n"
        )
        result = self.call("compile")
        return result, json.loads(result.stdout)

    def physical(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            identifier, body, sequence = connection.execute(
                "SELECT intent_id,body,last_sequence FROM constructions WHERE state='COMMITTED'"
            ).fetchone()
            copies = [
                row[0]
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE sequence=? UNION ALL SELECT body FROM read_projection_versions WHERE entity_key=? AND valid_from=? AND projection_name='metadata' AND projection_version='1' UNION ALL SELECT receipt_body FROM intents WHERE intent_id=?",
                    (sequence, identifier, sequence, identifier),
                )
            ]
            records = connection.execute(
                "SELECT record_id,canonical_body,created_sequence FROM records"
            ).fetchall()
        logical = json.loads(body)
        compact = json.loads(copies[0])
        self.assertEqual(len(copies), 3)
        self.assertTrue(all(copy == copies[0] for copy in copies))
        self.assertEqual(
            compact["members"],
            dict(
                format=1,
                definition=logical["definition"]["record_id"],
                source_map=logical["source_map"]["record_id"],
            ),
        )
        self.assertNotIn("definition", compact)
        self.assertNotIn("source_map", compact)
        self.assertNotIn("implementation_descriptor", compact)
        self.assertEqual(
            set(compact),
            set(logical) - {"definition", "source_map", "implementation_descriptor"}
            | {"members"},
        )
        self.assertGreater(len(body), len(copies[0]))
        for member in ("definition", "source_map"):
            matching = [
                entry for entry in records if entry[0] == logical[member]["record_id"]
            ]
            self.assertEqual(len(matching), 1)
            self.assertEqual(json.loads(matching[0][1]), logical[member]["payload"])
            self.assertLessEqual(matching[0][2], sequence)
        self.observations.append(
            dict(
                case=self.id(),
                physical_full_bytes=len(body),
                physical_compact_bytes=len(copies[0]),
                three_copy_bytes_removed=3 * (len(body) - len(copies[0])),
                group_sequence=sequence,
                member_references=compact["members"],
            )
        )
        return logical

    def accepted_compile(self, count):
        result, envelope = self.compile_count(count)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len(envelope["data"]["task_contracts"]), count)
        logical = self.physical()
        self.assertEqual(len(logical["definition"]["payload"]["tasks"]), count)
        self.source.unlink()
        for operation in ("compile", "inspect"):
            replay = self.call(operation)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["data"], envelope["data"])
        self.assertFalse(self.marker.exists())

    def test_eight_task_compile_now_commits_and_replays_without_source(self):
        self.accepted_compile(8)

    def test_twelve_task_bulk_compile_now_commits_and_replays_without_source(self):
        self.accepted_compile(12)

    def test_sixteen_task_bulk_compile_now_commits_and_replays_without_source(self):
        self.accepted_compile(16)

    def test_dense_output_compile_commits_with_compact_member_copies(self):
        self.source.write_text(
            "from flow_sdk import DAG,task,Output\n@task(outputs={f'port_{i}':Output() for i in range(128)})\ndef unit():raise RuntimeError('no body')\nwith DAG('dense') as workflow:unit()\n"
        )
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            len(self.physical()["definition"]["payload"]["tasks"][0]["outputs"]), 128
        )

    def test_current_projection_only_corruption_is_native_refusal(self):
        result, _ = self.compile_count(2)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        logical = self.physical()
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE read_projection_versions SET tombstone=1 WHERE entity_key=? AND valid_to IS NULL",
                (logical["intent_id"],),
            )
        refused = self.call("inspect")
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"],
            "CORRUPT_STORE",
            refused.stdout + refused.stderr,
        )

    def test_required_contract_preserves_matched_readers_and_refuses_crossed_stores(
        self,
    ):
        packet = json.loads(
            (
                ROOT
                / "qualification/progress/LF-T011/candidate-output-slot-development-v1/receipt.json"
            ).read_text()
        )
        old = next(
            entry for entry in packet["binaries"] if entry["name"] == "flow-release"
        )
        archive = ROOT / old["path"]
        self.assertEqual(
            hashlib.sha256(archive.read_bytes()).hexdigest(), old["sha256"]
        )
        executable = self.root / "prior-flow"
        shutil.copyfile(archive, executable)
        executable.chmod(0o700)
        current_flow = self.flow
        current_workspace = self.workspace
        accepted, _ = self.compile_count(2)
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        self.flow = executable
        self.workspace = self.root / "prior-workspace"
        argv = [
            str(executable),
            "init",
            "--workspace",
            str(self.workspace),
            "--profile",
            str(PROFILE),
            "--candidate-profile",
            "--intent",
            "command:r128:" + "a" * 32,
            "--json",
        ]
        initialized = subprocess.run(argv, capture_output=True, text=True, timeout=10)
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        old_result = self.call("compile")
        self.assertEqual(
            old_result.returncode, 0, old_result.stdout + old_result.stderr
        )
        old_inspect = self.call("inspect")
        self.assertEqual(
            old_inspect.returncode, 0, old_inspect.stdout + old_inspect.stderr
        )
        old_workspace = self.workspace

        def snapshot(workspace):
            return {
                path.relative_to(workspace).as_posix(): hashlib.sha256(
                    path.read_bytes()
                ).hexdigest()
                for path in workspace.rglob("*")
                if path.is_file()
            }

        for reader, workspace in (
            (current_flow, old_workspace),
            (executable, current_workspace),
        ):
            self.flow = reader
            self.workspace = workspace
            before = snapshot(workspace)
            rejected = self.call("inspect")
            self.assertEqual(
                json.loads(rejected.stdout)["error"]["code"],
                "UNSUPPORTED_STORE_CONTRACT",
                rejected.stdout + rejected.stderr,
            )
            self.assertEqual(snapshot(workspace), before)
        self.flow = current_flow
        self.workspace = current_workspace
        current_inspect = self.call("inspect")
        self.assertEqual(
            current_inspect.returncode,
            0,
            current_inspect.stdout + current_inspect.stderr,
        )
        self.observations.append(
            dict(
                case=self.id(),
                prior_binary=old,
                old_old=True,
                new_new=True,
                crossed_readers_refused_without_mutation=True,
            )
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_CONSTRUCTION_MEMBERS_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="CONSTRUCTION_MEMBERS_V1", observations=cls.observations
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")


if __name__ == "__main__":
    unittest.main()
