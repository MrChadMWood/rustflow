"""Mixed and multi-file output sets use real native stage capabilities."""

import json
import hashlib
import os
import resource
import signal
import subprocess
from pathlib import Path
import unittest
import test_output_sets as existing
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared fixture setUp binds the candidate
# with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class FileOutputSets(unittest.TestCase):
    def test_actual_admission_payload_budget_still_refuses_without_consumer_permission(
        self,
    ):
        text = """from pathlib import Path
from flow_sdk import DAG, task, Output, TaskContext
@task(outputs={'a': Output(codec='file'), 'b': Output(codec='file'), 'c': Output(codec='file')}, max_bytes=32)
def produce(*, context: TaskContext):
    return {name: context.output_file(name) for name in ('a', 'b', 'c')}
@task
def consume(a, b, c, d, e):
    Path(TASK_MARKER).write_text('must not execute')
    return 1
with DAG('admission-budget') as workflow:
    outputs = produce()
    consume(outputs['a'], outputs['b'], outputs['c'], outputs['a'], outputs['b'])
"""
        # The unchanged five-input workload now fits the default operation
        # allowance. Preserve that capacity witness, then exercise the actual
        # transaction-byte gate explicitly instead of depending on duplicate
        # reconstruction to exhaust parser work before consumer permission.
        completed = self.run_source(text)
        self.assertEqual(completed["data"]["workflow"]["execution"], "SUCCEEDED")
        self.assertEqual(self.task_marker.read_text(), "must not execute")
        with database(self.workspace / "metadata.sqlite") as connection:
            bodies = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
            consumer = next(
                body for body in bodies if body["context"]["task_path"] == "consume"
            )
            sequence = int(consumer["committed_sequence"])
            full_bytes = connection.execute(
                "SELECT length(body) FROM runtime_admissions WHERE command_id=?",
                (consumer["command_id"],),
            ).fetchone()[0]
            compact_bytes = connection.execute(
                "SELECT length(canonical_body) FROM facts WHERE sequence=?", (sequence,)
            ).fetchone()[0]
            launch_bytes = connection.execute(
                "SELECT length(canonical_body) FROM facts WHERE sequence=?",
                (sequence + 1,),
            ).fetchone()[0]
            record_bytes = sum(
                connection.execute(
                    "SELECT length(canonical_body) FROM records WHERE record_id=?",
                    (consumer[field]["record_id"],),
                ).fetchone()[0]
                for field in ("attempt", "segment")
            )
            # This excludes the workspace projection, so it is a strict lower
            # bound on the real atomic admission payload, not an estimated cost.
            minimum_payload = (
                full_bytes + 3 * compact_bytes + 3 * launch_bytes + record_bytes
            )
        current = json.loads(self.profile.read_text())
        self.assertLess(
            minimum_payload, int(current["limits"]["transaction_batch_bytes"])
        )
        events = int(current["limits"]["transaction_batch_events"])
        self.setUp()
        self.select_event_budget(
            events, transaction_batch_bytes=str(minimum_payload - 1)
        )
        refused = self.run_source(text, expected=8)
        self.assertEqual(refused["error"]["code"], "RESOURCE_LIMIT")
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            admitted = [
                json.loads(row[0])["context"]["task_path"]
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
            self.assertEqual(admitted, ["produce"])

    builder_source = existing.OutputSets.builder_source
    authoring_source = existing.OutputSets.authoring_source
    run_source = existing.OutputSets.run_source
    setUpClass = classmethod(existing.OutputSets.setUpClass.__func__)
    setUp = existing.OutputSets.setUp
    call = existing.OutputSets.call
    argv = existing.OutputSets.argv
    task_command = existing.OutputSets.task_command
    task_context = existing.OutputSets.task_context
    runtime_task_pause = existing.OutputSets.runtime_task_pause
    select_event_budget = existing.OutputSets.select_event_budget

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_FILE_OUTPUT_SET_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_FILE_OUTPUT_SET_CANDIDATE",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def test_mixed_named_files_equal_content_empty_absence_and_scalar_bind_exact_ports(
        self,
    ):
        text = """from flow_sdk import DAG,task,Output,TaskContext,ABSENT
@task(outputs={'first':Output(codec='file'),'same':Output(codec='file'),'empty':Output(codec='file'),
    'missing':Output(codec='file',optional=True),'count':Output()},max_bytes=1024)
def produce(*,context:TaskContext):
    for name in ('first','same'):
        with context.output_file(name).open() as stream:stream.write(b'payload')
    with context.output_file('missing').open() as stream:stream.write(b'retained')
    return {'first':context.output_file('first'),'same':context.output_file('same'),'empty':context.output_file('empty'),
        'missing':ABSENT,'count':2}
@task
def consume(a,b,e):
    with a.open() as first,b.open() as same,e.open() as empty:
        assert first.read()==same.read()==b'payload'
        assert empty.read()==b''
    return 14
with DAG('files') as workflow:
    outputs=produce()
    consume(outputs['first'],outputs['same'],outputs['empty'])
"""
        try:
            data = self.run_source(text)["data"]
        except AssertionError as failure:
            with database(self.workspace / "metadata.sqlite") as connection:
                reached = connection.execute(
                    "SELECT kind,entity_id FROM facts ORDER BY sequence DESC LIMIT 8"
                ).fetchall()
                reached += connection.execute(
                    "SELECT json_extract(body,'$.context.task_path'),length(body) FROM runtime_admissions"
                ).fetchall()
            raise AssertionError(str(failure) + "; reached=" + repr(reached)) from None
        tasks = data["workflow"]["tasks"]
        outputs = tasks["produce"]["outputs"]
        self.assertEqual(
            outputs["first"]["result"]["record_id"],
            outputs["same"]["result"]["record_id"],
        )
        self.assertEqual(outputs["empty"]["result"]["payload"]["byte_count"], "0")
        self.assertEqual(outputs["missing"]["presence"], "ABSENT")
        self.assertIsNone(outputs["missing"]["result"])
        self.assertEqual(
            outputs["count"]["result"]["payload"]["value"],
            {"tag": "int", "decimal": "2"},
        )
        self.assertEqual(
            tasks["consume"]["outputs"]["result"]["result"]["payload"]["value"],
            {"tag": "int", "decimal": "14"},
        )
        stages = tasks["produce"]["file_stages"]
        self.assertEqual(set(stages), {"first", "same", "empty", "missing"})
        self.assertEqual(stages["missing"]["disposition"], "OMITTED_RETAINED")
        retained = self.workspace / stages["missing"]["locator"]
        self.assertEqual(retained.read_bytes(), b"retained")
        with database(self.workspace / "metadata.sqlite") as connection:
            producer = next(
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_admissions")
                if json.loads(row[0])["binding"]["task_path"] == "produce"
            )
            self.assertEqual(producer["resources"]["staging_bytes"], "4096")
            for body_raw, sequence in connection.execute(
                "SELECT body,committed_sequence FROM runtime_admissions"
            ):
                stored = json.loads(body_raw)
                for field in ("expiry_policy", "plan", "run"):
                    self.assertEqual(set(stored[field]), {"record_id"})
                    self.assertEqual(
                        stored[field]["record_id"],
                        stored["context"]["workflow_scope"][field]["record_id"],
                    )
                # Four persisted admission copies, three launch copies, only
                # newly inserted immutable payloads, and the workspace view.
                launch_bytes = connection.execute(
                    "SELECT length(canonical_body) FROM facts WHERE sequence=?",
                    (sequence + 1,),
                ).fetchone()[0]
                new_bytes = connection.execute(
                    "SELECT coalesce(sum(length(canonical_body)),0) FROM records WHERE created_sequence=?",
                    (sequence,),
                ).fetchone()[0]
                workspace_bytes = connection.execute(
                    "SELECT length(body) FROM read_projection_versions WHERE entity_key='workspace' AND valid_from=?",
                    (sequence + 1,),
                ).fetchone()[0]
                self.assertLessEqual(
                    4 * len(body_raw) + 3 * launch_bytes + new_bytes + workspace_bytes,
                    65536,
                )
            registrations = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
                )
            ]
            self.assertEqual({item["byte_limit"] for item in registrations}, {"1024"})
            self.assertEqual(
                {item["output_name"] for item in registrations},
                {"first", "same", "empty", "missing"},
            )
            self.assertEqual(len({item["locator"] for item in registrations}), 4)
        self.observations.append(
            dict(
                case=self.id(),
                mixed_set=True,
                exact_file_ports=True,
                omission_retained=True,
            )
        )
        self.source.unlink()
        replay = subprocess.run(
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
            capture_output=True,
            text=True,
            env={"PATH": "/nonexistent", "HOME": str(self.root)},
        )
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], data)

    def prepared_files(self, distinct=False):
        self.authoring_source("""from flow_sdk import DAG,task,Output,TaskContext,ABSENT
@task(outputs={'a':Output(codec='file'),'b':Output(codec='file'),'missing':Output(codec='file',optional=True)},max_bytes=16)
def produce(*,context:TaskContext):
    for name in ('a','b'):
        with context.output_file(name).open() as stream:stream.write(b'payload')
    return {'a':context.output_file('a'),'b':context.output_file('b'),'missing':ABSENT}
with DAG('atomic') as workflow:produce()
""")
        if distinct:
            self.effect_counter = self.root / "file-producer-effects"
            text = self.source.read_text().replace(
                "stream.write(b'payload')", "stream.write(name.encode()+b'-payload')"
            )
            text = text.replace(
                "def produce(*,context:TaskContext):",
                "def produce(*,context:TaskContext):\n    with open("
                + repr(str(self.effect_counter))
                + ",'a') as counter:counter.write('produce\\n')",
            )
            self.source.write_text(text)
        built = self.call()
        self.assertEqual(built.returncode, 0, built.stderr)
        command = self.task_command(json.loads(built.stdout)["receipt"], "produce")
        self.source.unlink()
        return command

    def assert_uncommitted(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_output_slots").fetchone()[
                    0
                ],
                0,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='result'"
                ).fetchone()[0],
                0,
            )

    def test_multi_file_lost_ack_replays_whole_set_without_source_or_python(self):
        command = self.prepared_files()
        process, _ = self.runtime_task_pause(command, "after-task-completion")
        process.kill()
        process.communicate()
        replay = self.task_context(command, "run-task", interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stderr)
        receipt = json.loads(replay.stdout)["receipt"]
        self.assertEqual(set(receipt["outputs"]), {"a", "b", "missing"})
        self.assertEqual(
            receipt["outputs"]["a"]["result"], receipt["outputs"]["b"]["result"]
        )
        self.assertEqual(
            receipt["file_stages"]["missing"]["disposition"], "OMITTED_RETAINED"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_output_slots").fetchone()[
                    0
                ],
                3,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='result'"
                ).fetchone()[0],
                1,
            )

    def test_multi_file_wal_denial_accepts_no_prefix_or_completion(self):
        command = self.prepared_files()
        process, _ = self.runtime_task_pause(command, "before-task-completion")
        resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (0, 0))
        process.communicate(input="release\n")
        self.assertEqual(process.returncode, -signal.SIGXFSZ)
        self.assert_uncommitted()
        self.assertNotEqual(self.task_context(command, "run-task").returncode, 0)

    def test_post_install_wal_denial_retains_distinct_orphans_and_runtime_reservation(
        self,
    ):
        command = self.prepared_files(distinct=True)
        process, ready = self.runtime_task_pause(command, "file-before-commit")
        self.assertEqual(ready["state"], "TASK_FILE_INSTALLED_BEFORE_COMMIT")
        expected = {name: (name + "-payload").encode() for name in ("a", "b")}
        blobs = {
            name: self.workspace / ("blob-" + hashlib.sha256(data).hexdigest())
            for name, data in expected.items()
        }
        for name, path in blobs.items():
            self.assertEqual(path.read_bytes(), expected[name])
        self.assertEqual(self.effect_counter.read_text(), "produce\n")

        def state():
            with database(
                f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True
            ) as connection:
                return dict(
                    header=connection.execute(
                        "SELECT head_acceptance,last_sequence,record_count,accepted_event_count FROM workspace_header"
                    ).fetchone(),
                    slots=connection.execute(
                        "SELECT count(*) FROM task_output_slots"
                    ).fetchone()[0],
                    completions=connection.execute(
                        "SELECT count(*) FROM task_completions"
                    ).fetchone()[0],
                    results=connection.execute(
                        "SELECT count(*) FROM records WHERE domain='result'"
                    ).fetchone()[0],
                    admissions=connection.execute(
                        "SELECT command_id,state,terminal_sequence FROM runtime_admissions"
                    ).fetchall(),
                    launches=connection.execute(
                        "SELECT launch_id,state,last_sequence FROM launches"
                    ).fetchall(),
                    completion_facts=connection.execute(
                        "SELECT count(*) FROM facts WHERE kind='TASK_COMPLETED'"
                    ).fetchone()[0],
                )

        before = state()
        self.assertEqual(
            (before["slots"], before["completions"], before["results"]), (0, 0, 0)
        )
        with database(
            f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True
        ) as connection:
            retained = next(
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
                )
                if json.loads(row[0])["output_name"] == "missing"
            )
        retained_path = self.workspace / retained["locator"]
        retained_info = retained_path.stat()
        self.assertEqual(retained_info.st_size, 0)
        self.assertEqual(before["admissions"][0][1:], ("ADMITTED", None))
        self.assertEqual(before["launches"][0][1], "QUIESCENT")
        resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (0, 0))
        process.communicate(input="release\n")
        self.assertEqual(process.returncode, -signal.SIGXFSZ)
        after_denial = state()
        self.assertEqual(after_denial, before)
        self.assertEqual(
            (retained_path.stat().st_ino, retained_path.stat().st_size),
            (retained_info.st_ino, 0),
        )
        for name, path in blobs.items():
            self.assertEqual(path.read_bytes(), expected[name])
        retried = self.task_context(command, "run-task")
        self.assertNotEqual(retried.returncode, 0)
        self.assertEqual(
            retried.stderr.strip(),
            "UNFINISHED_ADMISSION",
            retried.stdout + retried.stderr,
        )
        after = state()
        self.assertEqual(after["launches"], before["launches"])
        self.assertEqual(after["admissions"], before["admissions"])
        self.assertEqual(
            (after["slots"], after["completions"], after["results"]), (0, 0, 0)
        )
        self.assertEqual(self.effect_counter.read_text(), "produce\n")
        self.observations.append(
            dict(
                case=self.id(),
                phase="AFTER_ALL_INSTALLS_BEFORE_METADATA",
                before=before,
                after_denial=after_denial,
                blobs={
                    name: dict(
                        digest="sha256:" + hashlib.sha256(data).hexdigest(),
                        bytes=len(data),
                    )
                    for name, data in expected.items()
                },
                sigxfsz_observed=True,
                retry_fenced=True,
                producer_executions=1,
            )
        )

    def test_late_file_stage_replacement_cannot_accept_earlier_installed_prefix(self):
        command = self.prepared_files()
        process, _ = self.runtime_task_pause(command, "before-task-completion")
        with database(self.workspace / "metadata.sqlite") as connection:
            registration = next(
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
                )
                if json.loads(row[0])["output_name"] == "b"
            )
        stage = self.workspace / registration["locator"]
        stage.rename(self.root / "retained-late-stage")
        stage.write_bytes(b"payload")
        stage.chmod(0o600)
        _, error = process.communicate(input="release\n")
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("ARTIFACT_STAGE_REPLACED", error)
        self.assert_uncommitted()
        self.assertEqual((self.root / "retained-late-stage").read_bytes(), b"payload")

    def test_resealed_retained_registration_after_launch_registration_refuses_replay(
        self,
    ):
        command = self.prepared_files()
        completed = self.task_context(command, "run-task")
        self.assertEqual(completed.returncode, 0, completed.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            stages = connection.execute(
                "SELECT sequence,canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
            ).fetchall()
            old, raw = next(
                (seq, raw)
                for seq, raw in stages
                if json.loads(raw)["output_name"] == "missing"
            )
            launch_sequence, launch_raw = next(
                (seq, raw)
                for seq, raw in connection.execute(
                    "SELECT sequence,canonical_body FROM facts WHERE kind='LAUNCH_TRANSITION'"
                )
                if json.loads(raw)["state"] == "REGISTERED"
            )

            def seal(body):
                raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
                return raw, "sha256:" + hashlib.sha256(raw).hexdigest()

            stage = json.loads(raw)
            stage["committed_sequence"] = str(launch_sequence)
            launch = json.loads(launch_raw)
            self.assertNotIn("committed_sequence", launch)
            # Swap complete fact positions, preserving each fact's attributes and
            # hashes. The retained stage now follows launch registration.
            temporary = connection.execute(
                "SELECT max(sequence)+1 FROM facts"
            ).fetchone()[0]
            connection.execute(
                "UPDATE facts SET sequence=? WHERE sequence=?", (temporary, old)
            )
            connection.execute(
                "UPDATE facts SET sequence=? WHERE sequence=?", (old, launch_sequence)
            )
            connection.execute(
                "UPDATE facts SET sequence=? WHERE sequence=?",
                (launch_sequence, temporary),
            )
            for seq, body in ((old, launch), (launch_sequence, stage)):
                raw, digest = seal(body)
                connection.execute(
                    "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                    (raw, digest, seq),
                )
            row = connection.execute(
                "SELECT body,committed_sequence FROM task_completions"
            ).fetchone()
            receipt = json.loads(row[0])
            receipt["file_stages"]["missing"]["registration_sequence"] = str(
                launch_sequence
            )
            raw, digest = seal(receipt)
            connection.execute(
                "UPDATE task_completions SET body=?,body_digest=?", (raw, digest)
            )
            connection.execute(
                "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                (raw, digest, row[1]),
            )
        replay = self.task_context(
            command, "inspect-task-completion", interpreter="/nonexistent"
        )
        self.assertNotEqual(replay.returncode, 0)
        self.assertIn("CORRUPT_STORE", replay.stderr)

    def test_stage_descriptor_budget_refuses_before_creating_or_registering_files(self):
        self.select_event_budget(128, live_descriptors="16")
        result = self.run_source(
            """from flow_sdk import DAG,task,Output,TaskContext
@task(outputs={str(n):Output(codec='file') for n in range(8)},max_bytes=1)
def produce(*,context:TaskContext):return {str(n):context.output_file(str(n)) for n in range(8)}
with DAG('descriptors') as workflow:produce()
""",
            expected=8,
        )
        self.assertEqual(result["error"]["code"], "RESOURCE_LIMIT")
        self.assertEqual(list(self.workspace.glob("artifact.stage*.pending")), [])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
                ).fetchone()[0],
                0,
            )

    def test_late_malformed_file_port_refuses_before_installing_any_blob(self):
        result = self.run_source(
            """import sys
from flow_sdk import DAG,task,Output,TaskContext
@task(outputs={'a':Output(codec='file'),'b':Output(codec='file')},max_bytes=16)
def produce(*,context:TaskContext):
    frame=sys._getframe()
    while frame is not None and 'channel' not in frame.f_locals:frame=frame.f_back
    channel=frame.f_locals['channel'];original=channel.send
    def tamper(message):
        if message.get('type')=='COMPLETION_PROPOSED':
            message['payload']['entries']['output_slots']['items'][-1]['entries']['output_name']={'tag':'text','value':'unknown'}
        original(message)
    channel.send=tamper
    for name in ('a','b'):
        with context.output_file(name).open() as stream:stream.write(b'payload')
    return {'a':context.output_file('a'),'b':context.output_file('b')}
with DAG('malformed') as workflow:produce()
""",
            expected=2,
        )
        self.assertEqual(result["error"]["code"], "OUTPUT_SLOT_CONTRACT_MISMATCH")
        self.assert_uncommitted()
        self.assertEqual(list(self.workspace.glob("blob-*")), [])
        self.assertEqual(len(list(self.workspace.glob("artifact.stage*.pending"))), 2)

    def test_multi_file_event_budget_refuses_whole_set_after_individually_fitting_control(
        self,
    ):
        for count, expected in ((2, 0), (3, 8)):
            with self.subTest(files=count):
                self.setUp()
                self.select_event_budget(6)
                result = self.run_source(
                    """from flow_sdk import DAG,task,Output,TaskContext
@task(outputs={str(n):Output(codec='file') for n in range(COUNT)},max_bytes=8)
def produce(*,context:TaskContext):
    for n in range(COUNT):
        with context.output_file(str(n)).open() as stream:stream.write(bytes([n]))
    return {str(n):context.output_file(str(n)) for n in range(COUNT)}
with DAG('events') as workflow:produce()
""".replace("COUNT", str(count)),
                    expected=expected,
                )
                if expected:
                    self.assertEqual(result["error"]["code"], "RESOURCE_LIMIT")
                    self.assert_uncommitted()
                    with database(self.workspace / "metadata.sqlite") as connection:
                        self.assertEqual(
                            connection.execute(
                                "SELECT state,terminal_sequence FROM runtime_admissions"
                            ).fetchone(),
                            ("ADMITTED", None),
                        )

    def test_retained_file_changed_after_capability_capture_cannot_commit(self):
        command = self.prepared_files()
        process, _ = self.runtime_task_pause(command, "file-before-commit")
        with database(self.workspace / "metadata.sqlite") as connection:
            registration = next(
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
                )
                if json.loads(row[0])["output_name"] == "missing"
            )
        (self.workspace / registration["locator"]).write_bytes(b"changed")
        _, error = process.communicate(input="release\n")
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("ARTIFACT_STAGE_BINDING", error)
        self.assert_uncommitted()

    def test_multi_file_transaction_bytes_refuse_after_individually_fitting_ports(self):
        def prepare(indices):
            self.authoring_source(
                """from flow_sdk import DAG,task,Output,TaskContext
names=[str(n) for n in INDICES]
@task(outputs={'padding':Output(),**{name:Output(codec='file') for name in names}},max_bytes=8)
def produce(*,context:TaskContext):
    for n,name in enumerate(names):
        with context.output_file(name).open() as stream:stream.write(bytes([n]))
    return {'padding':'x'*3000,**{name:context.output_file(name) for name in names}}
with DAG('bytes') as workflow:produce()
""".replace("INDICES", repr(indices))
            )
            built = self.call()
            self.assertEqual(built.returncode, 0, built.stderr)
            return self.task_command(json.loads(built.stdout)["receipt"], "produce")

        for index in range(3):
            with self.subTest(individually_fitting_port=index):
                self.setUp()
                command = prepare([index])
                result = self.task_context(command, "run-task")
                with database(self.workspace / "metadata.sqlite") as connection:
                    facts = connection.execute(
                        "SELECT kind FROM facts ORDER BY sequence"
                    ).fetchall()
                self.assertEqual(result.returncode, 0, result.stderr + repr(facts))
        self.setUp()
        command = prepare([0, 1, 2])
        result = self.task_context(command, "run-task")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("RESOURCE_LIMIT", result.stderr)
        self.assert_uncommitted()
        # All stages reached durable installation and the producer exited;
        # exhaustion belongs to the aggregate acceptance transaction.
        with database(self.workspace / "metadata.sqlite") as connection:
            facts = connection.execute(
                "SELECT kind FROM facts ORDER BY sequence"
            ).fetchall()
            self.assertEqual(len(list(self.workspace.glob("blob-*"))), 3, repr(facts))
            self.assertEqual(
                connection.execute(
                    "SELECT state,terminal_sequence FROM runtime_admissions"
                ).fetchone(),
                ("ADMITTED", None),
            )
            self.assertEqual(
                connection.execute("SELECT state FROM launches").fetchone(),
                ("QUIESCENT",),
            )

    def test_common_per_file_limit_bounds_all_registered_stages_and_failure_is_not_absence(
        self,
    ):
        text = """from flow_sdk import DAG,task,Output,TaskContext
@task(outputs={'a':Output(codec='file'),'b':Output(codec='file',optional=True)},max_bytes=8)
def produce(*,context:TaskContext):
    with context.output_file('a').open() as stream:stream.write(b'good')
    with context.output_file('b').open() as stream:stream.write(b'over-limit')
    return {'a':context.output_file('a'),'b':context.output_file('b')}
with DAG('limit') as workflow:produce()
"""
        data = self.run_source(text, expected=5)["data"]
        task = data["workflow"]["tasks"]["produce"]
        self.assertEqual(task["execution"], "FAILED")
        self.assertEqual(task["outputs"], {})
        self.assertTrue(
            all(
                stage["disposition"] == "FAILED_RETAINED"
                for stage in task["file_stages"].values()
            )
        )
        self.assertLessEqual(
            sum(
                (self.workspace / stage["locator"]).stat().st_size
                for stage in task["file_stages"].values()
            ),
            16,
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_output_slots").fetchone()[
                    0
                ],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='result'"
                ).fetchone()[0],
                0,
            )

    def test_equal_content_stage_replacement_refuses_before_typed_permission_or_body(
        self,
    ):
        self.authoring_source("""from pathlib import Path
from flow_sdk import DAG,task,Output,TaskContext
@task(outputs={'a':Output(codec='file'),'b':Output(codec='file')},max_bytes=16)
def produce(*,context:TaskContext):
    Path(TASK_MARKER).write_text('body')
    return {'a':context.output_file('a'),'b':context.output_file('b')}
with DAG('replacement') as workflow:produce()
""")
        built = self.call()
        self.assertEqual(built.returncode, 0, built.stderr)
        command = self.task_command(json.loads(built.stdout)["receipt"], "produce")
        process, _ = self.runtime_task_pause(command, "before-task-execute")
        with database(self.workspace / "metadata.sqlite") as connection:
            registration = next(
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
                )
                if json.loads(row[0])["output_name"] == "b"
            )
        stage = self.workspace / registration["locator"]
        stage.rename(self.root / "retained-original")
        stage.write_bytes(b"")
        stage.chmod(0o600)
        _, error = process.communicate(input="release\n")
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("ARTIFACT_STAGE_BINDING", error)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
