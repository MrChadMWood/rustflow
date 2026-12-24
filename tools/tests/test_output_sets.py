"""Real public output-set production, exact input ports and atomic refusal."""

import json
import os
from pathlib import Path
import subprocess
import resource
import shutil
import signal
import struct
import hashlib
import unittest
import test_named_outputs as existing
from trusted_builder_fixture import TrustedBuilderFixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class OutputSets(unittest.TestCase):
    builder_source = existing.NamedOutputs.builder_source
    authoring_source = existing.NamedOutputs.authoring_source
    run_source = existing.NamedOutputs.run_source
    setUpClass = classmethod(existing.NamedOutputs.setUpClass.__func__)

    def setUp(self):
        existing.NamedOutputs.setUp(self)
        # Match the generation fixture's archive-before-temporary-cleanup route.
        # This suite calls setUp repeatedly inside some tests: capture this root,
        # not self.root, which will point at a later control by cleanup time.
        root = self.root
        case = self.id()

        def preserve():
            destination = (
                ROOT / "target" / "worker-fixtures"
                / (self._testMethodName + "-" + root.name)
            )
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(root, destination)
            with (destination / "output-set-observations.json").open("x") as stream:
                json.dump(
                    dict(
                        scope="RAW_OUTPUT_SET_FIXTURE_NOT_QUALIFICATION",
                        case=case,
                        origin=str(root),
                        observations=[
                            item for item in self.observations if item.get("case") == case
                        ],
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

        self.addCleanup(preserve)
    call = TrustedBuilderFixture.call
    argv = TrustedBuilderFixture.argv
    task_command = TrustedBuilderFixture.task_command
    task_context = TrustedBuilderFixture.task_context
    runtime_task_pause = TrustedBuilderFixture.runtime_task_pause

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_OUTPUT_SET_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="PUBLIC_OUTPUT_SET_CANDIDATE",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def test_one_computation_commits_equal_outputs_by_independent_ports_and_binds_both_inputs(
        self,
    ):
        text = """from pathlib import Path
from flow_sdk import DAG,task,Output
@task(outputs={'right':Output(),'left':Output()})
def produce():
    with Path(TASK_MARKER).open('a') as trace:trace.write('once\\n')
    return {'left':7,'right':7}
@task
def consume(a,b):return a+b
with DAG('multiple') as workflow:
    values=produce()
    consume(values['left'],values.output('right'))
"""
        data = self.run_source(text)["data"]
        tasks = data["workflow"]["tasks"]
        self.assertEqual(self.task_marker.read_text(), "once\n")
        self.assertEqual(set(tasks["produce"]["outputs"]), {"left", "right"})
        self.assertEqual(
            tasks["produce"]["outputs"]["left"]["result"]["record_id"],
            tasks["produce"]["outputs"]["right"]["result"]["record_id"],
        )
        self.assertEqual(
            tasks["consume"]["outputs"]["result"]["result"]["payload"]["value"],
            {"tag": "int", "decimal": "14"},
        )
        units = data["workflow"]["plan"]["payload"]["selected_units"]
        self.assertEqual(
            {(unit["task_path"], unit["output_name"]) for unit in units},
            {("produce", "left"), ("produce", "right"), ("consume", "result")},
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            admissions = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
            self.assertEqual(len(admissions), 2)
            producer = next(
                item for item in admissions if item["binding"]["task_path"] == "produce"
            )
            consumer = next(
                item for item in admissions if item["binding"]["task_path"] == "consume"
            )
            self.assertEqual(
                {
                    item["producer_output_name"]
                    for item in consumer["context"]["input_provenance"].values()
                },
                {"left", "right"},
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM task_output_slots WHERE command_id=?",
                    (producer["command_id"],),
                ).fetchone()[0],
                2,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT record_count FROM workspace_header"
                ).fetchone()[0],
                connection.execute("SELECT count(*) FROM records").fetchone()[0],
            )
        self.source.unlink()
        result = subprocess.run(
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
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)["data"], data)
        self.observations.append(
            dict(case=self.id(), source_free_replay=True, exit_code=result.returncode)
        )

    def test_partial_absence_preserves_present_null_and_blocks_only_absent_data(self):
        text = """from flow_sdk import DAG,task,Output,ABSENT
@task(outputs={'present':Output(),'missing':Output(optional=True)})
def produce():return {'present':None,'missing':ABSENT}
@task
def blocked(value):raise AssertionError('absent data must not run')
@task
def after():return 1
with DAG('absence') as workflow:
    values=produce()
    blocked(values['missing'])
    values >> after()
"""
        data = self.run_source(text, expected=5)["data"]
        tasks = data["workflow"]["tasks"]
        self.assertEqual(data["workflow"]["blocked_tasks"], ["blocked"])
        self.assertEqual(tasks["produce"]["outputs"]["missing"]["presence"], "ABSENT")
        self.assertEqual(
            tasks["produce"]["outputs"]["present"]["result"]["payload"]["value"],
            {"tag": "null"},
        )
        self.assertEqual(tasks["after"]["execution"], "SUCCEEDED")

    def test_zero_output_effect_has_explicit_task_only_plan_and_control_acknowledgement(
        self,
    ):
        text = """from pathlib import Path
from flow_sdk import DAG,task
@task(outputs={})
def effect():Path(TASK_MARKER).write_text('ack')
@task
def after():return 1
with DAG('effect') as workflow:effect() >> after()
"""
        data = self.run_source(text)["data"]
        task = data["workflow"]["tasks"]["effect"]
        self.assertEqual(self.task_marker.read_text(), "ack")
        self.assertEqual(task["outputs"], {})
        self.assertEqual(task["execution"], "SUCCEEDED")
        self.assertEqual(task["required_outputs"], "COMPLETE")
        effect = next(
            unit
            for unit in data["workflow"]["plan"]["payload"]["selected_units"]
            if unit["task_path"] == "effect"
        )
        self.assertIsNone(effect["output_name"])

    def test_late_forged_port_refuses_entire_worker_proposal_without_any_output_rows(
        self,
    ):
        text = """import sys
from flow_sdk import DAG,task,Output
@task(outputs={'first':Output(),'last':Output()})
def produce():
    frame=sys._getframe()
    while frame is not None and 'channel' not in frame.f_locals:frame=frame.f_back
    assert frame is not None
    channel=frame.f_locals['channel']
    original=channel.send
    def tamper(message):
        if message.get('type')=='COMPLETION_PROPOSED':
            message['payload']['entries']['output_slots']['items'][-1]['entries']['output_name']={'tag':'text','value':'unknown'}
        original(message)
    channel.send=tamper
    return {'first':7,'last':8}
with DAG('forged') as workflow:produce()
"""
        result = self.run_source(text, expected=2)
        self.assertEqual(result["error"]["code"], "OUTPUT_SLOT_CONTRACT_MISMATCH")
        with database(self.workspace / "metadata.sqlite") as connection:
            for table in ("task_completions", "task_output_slots"):
                self.assertEqual(
                    connection.execute("SELECT count(*) FROM " + table).fetchone()[0], 0
                )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='result'"
                ).fetchone()[0],
                0,
            )

    def test_missing_optional_report_is_failure_not_partial_acceptance_or_implicit_absence(
        self,
    ):
        text = """from flow_sdk import DAG,task,Output
@task(outputs={'kept':Output(),'omitted':Output(optional=True)})
def produce():return {'kept':7}
with DAG('missing') as workflow:produce()
"""
        data = self.run_source(text, expected=5)["data"]
        task = data["workflow"]["tasks"]["produce"]
        self.assertEqual(task["execution"], "FAILED")
        self.assertEqual(task["outputs"], {})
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

    def test_task_only_reference_cannot_be_coerced_to_data_or_a_result_alias(self):
        text = """from pathlib import Path
from flow_sdk import DAG,task
@task(outputs={})
def effect():Path(TASK_MARKER).write_text('body')
@task
def consume(value):return value
with DAG('not_data') as workflow:consume(effect())
"""
        result = self.run_source(text, expected=2)
        self.assertEqual(result["error"]["code"], "INVALID_AUTHORING_DEFINITION")
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )

    def prepare_outputs(self, declaration, expression):
        self.authoring_source(
            """from pathlib import Path
from flow_sdk import DAG,task,Output
@task(outputs=DECLARATION)
def produce():
    with Path(TASK_MARKER).open('a') as trace:trace.write('once\\n')
    return EXPRESSION
with DAG('atomic') as workflow:produce()
""".replace("DECLARATION", declaration).replace("EXPRESSION", expression)
        )
        built = self.call()
        self.assertEqual(built.returncode, 0, built.stderr)
        return self.task_command(json.loads(built.stdout)["receipt"], "produce")

    def prepare_two_ports(self, equal=False):
        return self.prepare_outputs(
            "{'left':Output(),'right':Output()}",
            "{'left':7,'right':" + ("7" if equal else "8") + "}",
        )

    def select_event_budget(self, events, **limits):
        profile = json.loads(self.profile.read_text())
        profile.pop("profile_id")
        profile["limits"]["transaction_batch_events"] = str(events)
        profile["limits"].update(limits)
        raw = json.dumps(profile, sort_keys=True, separators=(",", ":")).encode()
        preimage = (
            b"localflow\0"
            + struct.pack(">HH", 1, 7)
            + b"profile"
            + struct.pack(">Q", len(raw))
            + raw
        )
        profile["profile_id"] = "profile:sha256:" + hashlib.sha256(preimage).hexdigest()
        self.profile = self.root / "event-budget.json"
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / "event-budget-workspace"
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        described = subprocess.run(
            [
                str(self.policy_driver),
                "describe-capture",
                str(self.workspace),
                str(self.profile),
                "command:r128:" + "0" * 32,
                str(self.input),
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(described.returncode, 0, described.stderr)
        request = json.loads(self.input.read_text())
        request["capture_policy_id"] = json.loads(described.stdout)["record_id"]
        self.input.write_text(json.dumps(request))

    def test_real_wal_denial_cannot_commit_a_prefix_of_the_output_set(self):
        command = self.prepare_two_ports()
        process, _ = self.runtime_task_pause(command, "before-task-completion")
        self.assertEqual(self.task_marker.read_text(), "once\n")
        resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (0, 0))
        process.communicate(input="release\n")
        self.assertEqual(process.returncode, -signal.SIGXFSZ)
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
        self.assertNotEqual(self.task_context(command, "run-task").returncode, 0)
        self.assertEqual(self.task_marker.read_text(), "once\n")
        self.observations.append(
            dict(
                case=self.id(),
                wal_write_denial="SIGXFSZ",
                exit_code=process.returncode,
                no_partial_output_set=True,
            )
        )

    def test_lost_ack_replays_complete_multi_output_set_without_source_or_interpreter(
        self,
    ):
        command = self.prepare_two_ports()
        process, _ = self.runtime_task_pause(command, "after-task-completion")
        process.kill()
        process.communicate()
        self.source.unlink()
        replay = self.task_context(command, "run-task", interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stderr)
        receipt = json.loads(replay.stdout)["receipt"]
        self.assertEqual(set(receipt["outputs"]), {"left", "right"})
        self.assertTrue(
            all(slot["presence"] == "PRESENT" for slot in receipt["outputs"].values())
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_output_slots").fetchone()[
                    0
                ],
                2,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                1,
            )
        self.assertEqual(self.task_marker.read_text(), "once\n")

    def test_missing_late_projection_refuses_whole_set_during_source_free_inspection(
        self,
    ):
        command = self.prepare_two_ports()
        result = self.task_context(command, "run-task")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.source.unlink()
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "DELETE FROM task_output_slots WHERE output_name='right'"
            )
        inspected = self.task_context(
            command, "inspect-task-completion", interpreter="/nonexistent"
        )
        self.assertNotEqual(inspected.returncode, 0)
        self.assertIn("CORRUPT_STORE", inspected.stderr)
        self.assertEqual(self.task_marker.read_text(), "once\n")

    def assert_no_accepted_prefix(self):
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
            self.assertEqual(
                connection.execute(
                    "SELECT state,terminal_sequence FROM runtime_admissions"
                ).fetchone(),
                ("ADMITTED", None),
            )
        self.assertEqual(self.task_marker.read_text(), "once\n")

    def test_aggregate_transaction_bytes_refuse_without_partial_outputs_or_release(
        self,
    ):
        for name, value in (("left", "x"), ("right", "y")):
            self.setUp()
            command = self.prepare_outputs(
                "{" + repr(name) + ":Output()}",
                "{" + repr(name) + ":" + repr(value) + "*3000}",
            )
            control = self.task_context(command, "run-task")
            self.assertEqual(control.returncode, 0, control.stderr)
        self.setUp()
        command = self.prepare_outputs(
            "{'left':Output(),'right':Output()}", "{'left':'x'*3000,'right':'y'*3000}"
        )
        result = self.task_context(command, "run-task")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("RESOURCE_LIMIT", result.stderr)
        self.assert_no_accepted_prefix()

    def test_aggregate_transaction_events_refuse_without_partial_outputs_or_release(
        self,
    ):
        self.select_event_budget(6)
        command = self.prepare_outputs(
            "{str(n):Output() for n in range(5)}", "{str(n):n for n in range(5)}"
        )
        control = self.task_context(command, "run-task")
        self.assertEqual(control.returncode, 0, control.stderr)
        self.setUp()
        self.select_event_budget(6)
        command = self.prepare_outputs(
            "{str(n):Output() for n in range(6)}", "{str(n):n for n in range(6)}"
        )
        result = self.task_context(command, "run-task")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("RESOURCE_LIMIT", result.stderr)
        self.assert_no_accepted_prefix()

    def test_equal_port_result_birth_cannot_move_to_the_second_port(self):
        command = self.prepare_two_ports(equal=True)
        result = self.task_context(command, "run-task")
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads(result.stdout)["receipt"]
        self.source.unlink()
        right = receipt["outputs"]["right"]
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE records SET created_sequence=? WHERE record_id=?",
                (int(right["committed_sequence"]), right["result"]["record_id"]),
            )
        self.assertIn(
            "CORRUPT_STORE",
            self.task_context(
                command, "inspect-task-completion", interpreter="/nonexistent"
            ).stderr,
        )

    def test_later_equal_result_keeps_complete_original_birth_authority(self):
        damages = (
            "completion_projection",
            "completion_and_fact",
            "output_projection",
            "output_projection_digest",
            "admission",
            "permission",
            "equal_sibling_name",
            "later_birth",
        )
        for index, damage in enumerate(damages):
            with self.subTest(damage=damage):
                if index:
                    self.setUp()
                original = self.prepare_two_ports(equal=True)
                produced = self.task_context(original, "run-task")
                self.assertEqual(produced.returncode, 0, produced.stderr)
                original_receipt = json.loads(produced.stdout)["receipt"]
                later = json.loads(json.dumps(original))
                later["command_id"] = "command:r128:" + "f6" * 16
                repeated = self.task_context(later, "run-task")
                self.assertEqual(repeated.returncode, 0, repeated.stderr)
                later_receipt = json.loads(repeated.stdout)["receipt"]
                self.assertEqual(
                    original_receipt["outputs"]["left"]["result"],
                    later_receipt["outputs"]["right"]["result"],
                )
                self.source.unlink()
                clean = self.task_context(
                    later, "inspect-task-completion", interpreter="/nonexistent"
                )
                self.assertEqual(clean.returncode, 0, clean.stderr)
                with database(self.workspace / "metadata.sqlite") as connection:
                    command_id = original["command_id"]
                    if damage in ("completion_projection", "completion_and_fact"):
                        connection.execute(
                            "DELETE FROM task_completions WHERE command_id=?",
                            (command_id,),
                        )
                        if damage == "completion_and_fact":
                            connection.execute(
                                "DELETE FROM facts WHERE entity_id=? AND kind='TASK_COMPLETED'",
                                (command_id,),
                            )
                    elif damage == "output_projection":
                        connection.execute(
                            "DELETE FROM task_output_slots WHERE command_id=? AND output_name='left'",
                            (command_id,),
                        )
                    elif damage == "output_projection_digest":
                        # Keep the row, Result and first sequence intact so this
                        # reaches physical projection authentication, not the
                        # earlier minimum-birth guard exercised by deletion.
                        connection.execute(
                            "UPDATE task_output_slots SET body_digest=? WHERE command_id=? AND output_name='left'",
                            ("sha256:" + "0" * 64, command_id),
                        )
                    elif damage == "admission":
                        connection.execute(
                            "UPDATE runtime_admissions SET body_digest=? WHERE command_id=?",
                            ("sha256:" + "0" * 64, command_id),
                        )
                    elif damage == "permission":
                        self.assertEqual(
                            connection.execute(
                                "SELECT count(*) FROM runtime_workers WHERE admission_id=?",
                                (command_id,),
                            ).fetchone()[0],
                            1,
                        )
                        connection.execute(
                            "UPDATE runtime_workers SET body_digest=? WHERE admission_id=?",
                            ("sha256:" + "0" * 64, command_id),
                        )
                    elif damage == "equal_sibling_name":
                        birth = int(
                            original_receipt["outputs"]["left"]["committed_sequence"]
                        )
                        body = json.loads(
                            connection.execute(
                                "SELECT canonical_body FROM facts WHERE sequence=?",
                                (birth,),
                            ).fetchone()[0]
                        )
                        body["output_name"] = "right"
                        encoded = json.dumps(
                            body,
                            sort_keys=True,
                            separators=(",", ":"),
                            ensure_ascii=False,
                        ).encode()
                        connection.execute(
                            "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                            (
                                encoded,
                                "sha256:" + hashlib.sha256(encoded).hexdigest(),
                                birth,
                            ),
                        )
                    else:
                        connection.execute(
                            "UPDATE records SET created_sequence=? WHERE record_id=?",
                            (
                                int(
                                    later_receipt["outputs"]["left"][
                                        "committed_sequence"
                                    ]
                                ),
                                later_receipt["outputs"]["left"]["result"]["record_id"],
                            ),
                        )
                with database(self.workspace / "metadata.sqlite") as connection:
                    before = list(connection.iterdump())
                refused = self.task_context(
                    later, "inspect-task-completion", interpreter="/nonexistent"
                )
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn("CORRUPT_STORE", refused.stderr)
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(list(connection.iterdump()), before)
                self.observations.append(
                    dict(
                        case=self.id(),
                        damage=damage,
                        original_birth_closure=True,
                        no_mutation=True,
                    )
                )

    def test_resealed_equal_port_fact_order_cannot_replace_the_canonical_commit_order(
        self,
    ):
        command = self.prepare_two_ports(equal=True)
        result = self.task_context(command, "run-task")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.source.unlink()
        receipt = json.loads(result.stdout)["receipt"]
        id = receipt["command_id"]

        def encode(value):
            raw = json.dumps(
                value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ).encode()
            return raw, "sha256:" + hashlib.sha256(raw).hexdigest()

        with database(self.workspace / "metadata.sqlite") as connection:
            rows = connection.execute(
                "SELECT output_name,body,committed_sequence FROM task_output_slots WHERE command_id=? ORDER BY output_name",
                (id,),
            ).fetchall()
            connection.execute(
                "UPDATE task_output_slots SET output_name='temporary-key' WHERE command_id=? AND output_name='left'",
                (id,),
            )
            for name, body, sequence in reversed(rows):
                new_name = "right" if name == "left" else "left"
                value = json.loads(body)
                value["output_name"] = new_name
                raw, digest = encode(value)
                old_key = "temporary-key" if name == "left" else name
                connection.execute(
                    "UPDATE task_output_slots SET output_name=?,body=?,body_digest=? WHERE command_id=? AND output_name=?",
                    (new_name, raw, digest, id, old_key),
                )
                connection.execute(
                    "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                    (raw, digest, sequence),
                )
            (
                receipt["outputs"]["left"]["committed_sequence"],
                receipt["outputs"]["right"]["committed_sequence"],
            ) = (
                receipt["outputs"]["right"]["committed_sequence"],
                receipt["outputs"]["left"]["committed_sequence"],
            )
            raw, digest = encode(receipt)
            connection.execute(
                "UPDATE task_completions SET body=?,body_digest=? WHERE command_id=?",
                (raw, digest, id),
            )
            connection.execute(
                "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                (raw, digest, int(receipt["committed_sequence"])),
            )
            connection.execute(
                "UPDATE read_projection_versions SET body=?,body_digest=? WHERE entity_key=? AND valid_from=?",
                (raw, digest, id, int(receipt["committed_sequence"])),
            )
        self.assertIn(
            "CORRUPT_STORE",
            self.task_context(
                command, "inspect-task-completion", interpreter="/nonexistent"
            ).stderr,
        )
