"""Current lf/2 reopening/version refusal over real scalar/file output history."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import unittest

import test_optional_outputs as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Its oracle is not elapsed time: the shared fixture setUp binds the candidate
# with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class PopulatedStorage(unittest.TestCase):
    def test_resealed_shared_record_reference_cannot_override_workflow_scope(self):
        self.populated()
        with database(self.workspace / "metadata.sqlite") as connection:
            body, sequence = connection.execute(
                "SELECT body,committed_sequence FROM runtime_admissions LIMIT 1"
            ).fetchone()
            admission = json.loads(body)
            self.assertEqual(set(admission["plan"]), {"record_id"})
            admission["plan"]["record_id"] = "plan:sha256:" + "f" * 64
            raw = json.dumps(admission, sort_keys=True, separators=(",", ":")).encode()
            digest = "sha256:" + hashlib.sha256(raw).hexdigest()
            connection.execute(
                "UPDATE runtime_admissions SET body=?,body_digest=? WHERE command_id=?",
                (raw, digest, admission["command_id"]),
            )
            connection.execute(
                "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                (raw, digest, sequence),
            )
            connection.execute(
                "UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?",
                (raw, digest, admission["command_id"]),
            )
            connection.execute(
                "UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?",
                (raw, digest, admission["command_id"], sequence),
            )
        refused = self.inspect()
        self.assertEqual(json.loads(refused.stdout)["error"]["code"], "CORRUPT_STORE")

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_POPULATED_STORAGE_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_POPULATED_LF2_RECOVERY",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    setUpClass = classmethod(fixture.OptionalOutputs.setUpClass.__func__)
    setUp = fixture.OptionalOutputs.setUp
    builder_source = fixture.OptionalOutputs.builder_source
    authoring_source = fixture.OptionalOutputs.authoring_source
    run_source = fixture.OptionalOutputs.run_source

    def populated(self):
        result = self.run_source("""from flow_sdk import DAG, task, Output, TaskContext, ABSENT
@task(outputs={'data': Output(codec='file'), 'empty': Output(codec='file'), 'maybe': Output(optional=True), 'number': Output()}, max_bytes=32)
def produce(*, context: TaskContext):
    output = context.output_file('data')
    with output.open() as stream:
        stream.write(b'native persisted data')
    return {'data': output, 'empty': context.output_file('empty'), 'maybe': ABSENT, 'number': 42}
@task
def consume(value):
    return value + 1
with DAG('history') as workflow:
    reference = produce()
    consume(reference['number'])
""")
        self.assertTrue(
            (self.workspace / "format.json").read_bytes().startswith(b"lf/2\n")
        )
        self.source.unlink()
        return result

    def inspect(self):
        return subprocess.run(
            [
                str(self.release_flow),
                "inspect",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "e" * 32,
                "--json",
            ],
            env={"PATH": "/nonexistent", "HOME": str(self.root)},
            capture_output=True,
            text=True,
        )

    def test_populated_scalar_file_absence_history_reopens_without_source_or_python(
        self,
    ):
        original = self.populated()
        reopened = self.inspect()
        self.assertEqual(reopened.returncode, 0, reopened.stdout + reopened.stderr)
        self.assertEqual(json.loads(reopened.stdout)["data"], original["data"])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
            slots = connection.execute(
                "SELECT codec,presence FROM task_output_slots"
            ).fetchall()
            self.assertEqual(slots.count(("file", "PRESENT")), 2)
            self.assertEqual(slots.count(("json", "ABSENT")), 1)

    def test_unsupported_semantic_version_refuses_populated_store_without_mutation(
        self,
    ):
        original = self.populated()
        path = self.workspace / "format.json"
        retained = path.read_bytes()
        descriptor = json.loads(retained[5:])
        descriptor["record_contracts"]["required_contracts"]["native-bootstrap"] = 999
        raw = json.dumps(
            descriptor["record_contracts"], sort_keys=True, separators=(",", ":")
        ).encode()
        descriptor["record_contracts_digest"] = (
            "sha256:" + hashlib.sha256(raw).hexdigest()
        )
        path.write_bytes(b"lf/2\n" + json.dumps(descriptor).encode())
        before = {
            p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()
        }
        refused = self.inspect()
        self.assertEqual(
            json.loads(refused.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
        )
        self.assertEqual(
            before,
            {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()},
        )
        path.write_bytes(retained)
        reopened = self.inspect()
        self.assertEqual(reopened.returncode, 0, reopened.stdout + reopened.stderr)
        self.assertEqual(json.loads(reopened.stdout)["data"], original["data"])
