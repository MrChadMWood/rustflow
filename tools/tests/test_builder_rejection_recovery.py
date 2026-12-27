"""Observed native builder rejection: truthful failure, replay and continued use."""

import array
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import time
import unittest

import test_asset_authoring as fixture
from process_waits import accept_while_alive
from store_fixtures import database
from wall_clock_profile import is_wall_clock_incidental, raise_wall_clock_limits, wall_clock_incidental

CYCLE_MODULE = """import time
time.sleep(0.2)
from rflow import task,graph_asset,AssetKey
@task
def step(value): raise RuntimeError('task must not execute')
@graph_asset(key=AssetKey('demo',['left']))
def left(value=0): return step(value)
@graph_asset(key=AssetKey('demo',['right']))
def right(value=0): return step(value)
"""
CYCLE_YAML = """schema_version: 1
dag_id: cycle
producers:
  left:
    callable: tasks.left
    inputs:
      value: {task: right, output: result}
    assets:
      result: {namespace: demo, path: [left]}
  right:
    callable: tasks.right
    inputs:
      value: {task: left, output: result}
    assets:
      result: {namespace: demo, path: [right]}
"""
CORRECTED = """from rflow import DAG,task
@task
def source(): return 7
@task
def consume(value): return value+1
with DAG('corrected') as workflow:
    consume(source())
"""


# Oracles are durable rejection, replay and recovery, not elapsed time; the
# borrowed AssetAuthoring setUp binds the raised wall-clock lifetimes when the
# class carries its own mark (wall_clock_profile.py).
@wall_clock_incidental
class BuilderRejectionRecovery(unittest.TestCase):
    setUpClass = classmethod(fixture.AssetAuthoring.setUpClass.__func__)
    setUp = fixture.AssetAuthoring.setUp
    argv = fixture.AssetAuthoring.argv
    call = fixture.AssetAuthoring.call
    prepare_yaml = fixture.AssetAuthoring.prepare_yaml

    def observed_compile(self, intent, operation):
        argv = self.argv(operation, intent)
        process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()

        self.addCleanup(cleanup)
        handle = None
        identity = None
        while process.poll() is None:
            # Do not open a raw SQLite connection during native Store::open's
            # descriptor/SHM setup. The builder marker establishes that launch
            # registration and the persistent writer connection are complete.
            if not self.marker.exists():
                time.sleep(0.002)
                continue
            with database(
                f"file:{self.workspace / 'metadata.sqlite'}?mode=ro", uri=True
            ) as connection:
                row = connection.execute(
                    "SELECT body FROM launches WHERE state='PERMITTED' ORDER BY last_sequence DESC LIMIT 1"
                ).fetchone()
            if row:
                identity = json.loads(row[0])["process"]
                try:
                    handle = os.pidfd_open(int(identity["pid"]))
                    break
                except ProcessLookupError:
                    pass
            time.sleep(0.002)
        if handle is None:
            stdout, stderr = process.communicate()
            self.fail(
                f"actual builder pidfd must be opened while live: exit={process.returncode} argv={argv} {stdout.decode()}{stderr.decode()}"
            )
        try:
            alive = not bool(select.select([handle], [], [], 0)[0])
            stdout, stderr = process.communicate()
            dead = bool(select.select([handle], [], [])[0])
        finally:
            os.close(handle)
        stdout, stderr = stdout.decode(), stderr.decode()
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=process.returncode,
                stdout=stdout,
                stderr=stderr,
                builder_identity=identity,
                live_before_response=alive,
                death_observed_after_response=dead,
            )
        )
        self.assertTrue(alive)
        self.assertTrue(dead)
        return json.loads(stdout)

    def state(self, phase):
        with database(self.workspace / "metadata.sqlite") as connection:
            sources = connection.execute(
                "SELECT command_id,intended_sequence,terminal_sequence FROM source_commands ORDER BY intended_sequence"
            ).fetchall()
            constructions = connection.execute(
                "SELECT intent_id,state,last_sequence FROM constructions ORDER BY last_sequence"
            ).fetchall()
            launches = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT body FROM launches ORDER BY last_sequence"
                )
            ]
            rejections = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED' ORDER BY sequence"
                )
            ]
            counts = {
                table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in (
                    "workflows",
                    "runtime_admissions",
                    "task_completions",
                    "candidates",
                    "accepted_events",
                )
            }
            counts["definitions"] = connection.execute(
                "SELECT count(*) FROM records WHERE domain='definition'"
            ).fetchone()[0]
        state = dict(
            sources=sources,
            constructions=constructions,
            launches=launches,
            rejections=rejections,
            counts=counts,
            construction_marker=self.marker.read_text()
            if self.marker.exists()
            else None,
        )
        self.observations.append(dict(case=self.id(), phase=phase, durable_state=state))
        return state

    def recover(self, code, origin, operation, compile_only=False):
        intent = "command:r128:" + f"{2600:032x}"
        baseline = self.state("BEFORE_REJECTION")
        rejected = self.observed_compile(intent, operation)
        self.assertEqual(rejected["error"]["code"], code, rejected)
        state = self.state("OBSERVED_REJECTION")
        self.assertEqual(state["counts"], baseline["counts"])
        self.assertEqual(state["counts"]["workflows"], 0)
        self.assertEqual(state["counts"]["definitions"], 0)
        self.assertIsNotNone(state["sources"][0][2])
        self.assertEqual(state["constructions"][0][1], "INTENDED")
        terminal = state["rejections"][0]
        self.assertEqual(terminal["rejection_origin"], origin)
        self.assertEqual(terminal["construction_disposition"], "REJECTED_NO_DEFINITION")
        self.assertEqual(terminal["task_execution"], "NOT_STARTED")
        self.assertEqual(terminal["external_effects"], "NOT_RECONCILED")
        self.assertEqual(state["launches"][0]["state"], "QUIESCENT")
        self.assertEqual(state["launches"][0]["observed_exit"]["exit_code"], 0)
        old_source = self.source
        old_prepared = getattr(self, "prepared", False)
        self.source = self.root / "corrected.py"
        self.source.write_text(CORRECTED)
        self.prepared = False
        corrected_id = "command:r128:" + f"{2601:032x}"
        corrected = self.call("compile" if compile_only else "run", intent=corrected_id)
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        corrected_data = json.loads(corrected.stdout)["data"]
        inspected = self.call("inspect", intent=corrected_id)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], corrected_data)
        self.source.unlink()
        old_source.unlink()
        self.source = old_source
        self.prepared = old_prepared
        for action in (operation, "inspect"):
            replay = self.call(action, intent=intent)
            self.assertEqual(
                json.loads(replay.stdout)["error"],
                rejected["error"],
                replay.stdout + replay.stderr,
            )
        changed = self.call(operation, intent=intent, interpreter="/nonexistent")
        self.assertEqual(
            json.loads(changed.stdout)["error"]["code"], "INTENT_COLLISION"
        )
        self.prepared = False
        self.source = self.root / "ordinary.py"
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('next') as workflow: ordinary()\n"
        )
        ordinary = self.call(
            "compile" if compile_only else "run",
            intent="command:r128:" + f"{2602:032x}",
        )
        self.assertEqual(ordinary.returncode, 0, ordinary.stdout + ordinary.stderr)
        final = self.state("AFTER_REPLAY_AND_SUBSEQUENT_USE")
        self.assertEqual(final["rejections"], [terminal])
        self.assertEqual(final["counts"]["task_completions"], 0 if compile_only else 3)
        self.assertEqual(len(final["launches"]), 3 if compile_only else 6)
        self.assertEqual(self.marker.read_text(), "1")
        self.assertTrue(all(row[2] is not None for row in final["sources"]))

    def test_native_prepared_cycle_rejection_recovers_with_original_error_replay(self):
        module = CYCLE_MODULE.replace(
            "time.sleep(0.2)",
            f"from pathlib import Path\nmarker=Path({str(self.marker)!r})\nmarker.write_text(str(int(marker.read_text())+1 if marker.exists() else 1))\ntime.sleep(0.2)",
        )
        self.prepare_yaml(CYCLE_YAML, {"tasks": module})
        self.recover("GRAPH_CYCLE", "NATIVE_DEFINITION", "compile")

    def test_validated_authoring_duplicate_rejection_uses_the_same_recovery_boundary(
        self,
    ):
        self.source.write_text(
            f"from pathlib import Path\nmarker=Path({str(self.marker)!r})\nmarker.write_text(str(int(marker.read_text())+1 if marker.exists() else 1))\n"
            + """import time
time.sleep(0.2)
from rflow import DAG,task
@task(task_id='same')
def source(): raise RuntimeError('must not execute')
with DAG('duplicate') as workflow:
    source()
    source()
"""
        )
        self.recover("INVALID_AUTHORING_DEFINITION", "AUTHORING_DECLARATION", "run")

    def test_authoring_rejection_without_optional_geometry_uses_the_same_recovery(self):
        self.source.write_text(
            f"from pathlib import Path\nmarker=Path({str(self.marker)!r})\nmarker.write_text(str(int(marker.read_text())+1 if marker.exists() else 1))\n"
            + """import time
time.sleep(0.2)
from rflow import task
def factory():
    @task
    def local(): return 7
    return local
factory()
"""
        )
        self.recover("UNSUPPORTED_PYTHON_CALLABLE", "AUTHORING_DECLARATION", "compile")

    def oversized_source(self, count, prefix=""):
        return (
            f"from pathlib import Path\nmarker=Path({str(self.marker)!r})\nmarker.write_text(str(int(marker.read_text())+1 if marker.exists() else 1))\n"
            + prefix
            + "import time\ntime.sleep(0.2)\nfrom rflow import DAG,task\n@task\ndef unit(): raise RuntimeError('no task execution')\nwith DAG('oversized') as workflow:\n    for _ in range("
            + str(count)
            + "): unit()\n"
        )

    def test_inline_only_frame_overflow_recovers_compile_and_replays_refusal(self):
        self.inline_only()
        self.source.write_text(self.oversized_source(12))
        self.recover(
            "RESOURCE_LIMIT", "AUTHORING_DECLARATION", "compile", compile_only=True
        )

    def test_inline_only_string_overflow_recovers_compile_and_replays_refusal(self):
        self.inline_only()
        self.source.write_text(self.oversized_source(16))
        self.recover(
            "RESOURCE_LIMIT", "AUTHORING_DECLARATION", "compile", compile_only=True
        )

    def test_candidate_overflow_with_nonzero_exit_keeps_source_unfinished(self):
        self.inline_only()
        self.source.write_text(
            self.oversized_source(
                12, "import atexit,os\natexit.register(lambda:os._exit(17))\n"
            )
        )
        failed = self.observed_compile("command:r128:" + f"{2970:032x}", "compile")
        self.assertEqual(failed["error"]["code"], "BUILDER_EXIT_FAILED")
        state = self.state("NONZERO_CAPACITY_REFUSAL")
        self.assertEqual(state["rejections"], [])
        self.assertIsNone(state["sources"][0][2])
        self.source.write_text(CORRECTED)
        following = self.call(intent="command:r128:" + f"{2971:032x}")
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )

    def inline_only(self):
        from test_environment_store import content_id

        selected = json.loads(fixture.fixture.PROFILE.read_text())
        selected.pop("profile_id")
        selected["limits"]["live_descriptors"] = "1"
        selected["profile_id"] = content_id("profile", selected)
        if is_wall_clock_incidental(self):
            selected = raise_wall_clock_limits(selected)
        self.profile = self.root / "inline-profile.json"
        self.profile.write_text(json.dumps(selected))
        self.workspace = self.root / "inline-workspace"
        argv = [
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
        ]
        result = subprocess.run(argv, capture_output=True, text=True)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_bulk_payload_overflow_retains_known_refusal_recovery(self):
        self.source.write_text(self.oversized_source(1024))
        self.recover("RESOURCE_LIMIT", "AUTHORING_DECLARATION", "compile")

    def test_partial_candidate_frame_is_not_a_qualified_capacity_refusal(self):
        self.source.write_text(
            "import sys,struct,os\nchannel=sys._getframe().f_back.f_locals['channel']\nchannel.socket.sendall(struct.pack('>I',128)+b'{')\nchannel.socket.close()\nos._exit(0)\n"
        )
        failed = self.call("compile", intent="command:r128:" + f"{2972:032x}")
        self.assertEqual(json.loads(failed.stdout)["error"]["code"], "IPC_TRUNCATED")
        state = self.state("PARTIAL_CANDIDATE_EOF")
        self.assertEqual(state["rejections"], [])
        self.assertIsNone(state["sources"][0][2])
        self.assertEqual(state["counts"]["definitions"], 0)
        self.source.write_text(CORRECTED)
        following = self.call(intent="command:r128:" + f"{2973:032x}")
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )

    def test_forged_capacity_rejection_cannot_bypass_native_subject_binding(self):
        self.source.write_text(
            "import sys,os\nframe=sys._getframe().f_back.f_locals\nchannel=frame['channel'];grant=frame['grant'];initial=frame['initial']\nchannel.send({'major':1,'kind':'AUTHORING_REJECTED','binding':initial['binding'],'source_id':'wrong-source','environment_id':grant['environment_id'],'code':'AUTHORING_RESOURCE_LIMIT','diagnostic':None,'diagnostic_omitted':False})\nchannel.socket.close()\nos._exit(0)\n"
        )
        failed = self.call("compile", intent="command:r128:" + f"{2974:032x}")
        self.assertEqual(
            json.loads(failed.stdout)["error"]["code"], "BUILDER_BINDING_MISMATCH"
        )
        state = self.state("FORGED_CAPACITY_SUBJECT")
        self.assertEqual(state["rejections"], [])
        self.assertIsNone(state["sources"][0][2])
        self.assertEqual(state["counts"]["definitions"], 0)

    def test_bound_worker_native_field_error_is_not_a_qualified_native_rejection(self):
        self.source.write_text(
            "import sys,os\nframe=sys._getframe().f_back.f_locals\n"
            "channel=frame['channel'];grant=frame['grant'];initial=frame['initial']\n"
            "channel.send({'major':1,'kind':'AUTHORING_REJECTED','binding':initial['binding'],'source_id':grant['source_id'],'environment_id':grant['environment_id'],'code':'INVALID_FIELDS','diagnostic':None,'diagnostic_omitted':False})\n"
            "channel.socket.close();os._exit(0)\n"
        )
        failed = self.call("compile", intent="command:r128:" + f"{2975:032x}")
        self.assertEqual(
            json.loads(failed.stdout)["error"]["code"], "INVALID_BUILDER_PROPOSAL"
        )
        state = self.state("BOUND_WORKER_CANNOT_CLAIM_NATIVE_FIELD_ERROR")
        self.assertEqual(state["rejections"], [])
        self.assertEqual(len(state["sources"]), 1)
        self.assertIsNone(state["sources"][0][2])
        for name in (
            "definitions",
            "runtime_admissions",
            "task_completions",
            "workflows",
        ):
            self.assertEqual(state["counts"][name], 0)
        self.source.write_text(CORRECTED)
        following = self.call(intent="command:r128:" + f"{2976:032x}")
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )

    def test_missing_log_eof_keeps_builder_rejection_and_next_request_fenced(self):
        server = socket.socket(socket.AF_UNIX)
        self.addCleanup(server.close)
        temporary = tempfile.TemporaryDirectory(
            prefix="br-", dir=fixture.fixture.ROOT / "target"
        )
        self.addCleanup(temporary.cleanup)
        path = Path(temporary.name) / "holder.sock"
        server.bind(str(path))
        server.listen(1)
        prefix = f"""import socket,array
channel=socket.socket(socket.AF_UNIX)
channel.connect({str(path)!r})
channel.sendmsg([b'x'],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,array.array('i',[2]))])
channel.close()
"""
        self.source.write_text(
            prefix
            + """from rflow import DAG,task
@task
def node(): return 1
with DAG('cycle') as workflow:
    reference=node()
    reference >> reference
"""
        )
        argv = self.argv("compile", "command:r128:" + f"{2700:032x}")
        process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()

        self.addCleanup(cleanup)
        accepted = accept_while_alive(server, process)
        self.assertIsNotNone(accepted, "builder exited before connecting to the holder")
        connection, _ = accepted
        with connection:
            _, ancillary, _, _ = connection.recvmsg(
                1, socket.CMSG_SPACE(array.array("i").itemsize)
            )
        handles = array.array("i")
        for level, kind, data in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                handles.frombytes(data[: len(data) - len(data) % handles.itemsize])
        self.assertEqual(len(handles), 1)
        try:
            stdout, stderr = process.communicate()
        finally:
            for handle in handles:
                os.close(handle)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=process.returncode,
                stdout=stdout.decode(),
                stderr=stderr.decode(),
                held_log_descriptor=True,
            )
        )
        self.assertEqual(json.loads(stdout)["error"]["code"], "SHUTDOWN_UNRESOLVED")
        state = self.state("UNRESOLVED_LOG_EOF")
        self.assertEqual(state["rejections"], [])
        self.assertIsNone(state["sources"][0][2])
        self.assertEqual(state["launches"][0]["state"], "PERMITTED")
        self.source.write_text(CORRECTED)
        following = self.call(intent="command:r128:" + f"{2701:032x}")
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )

    def test_task_failure_is_terminal_and_allows_corrected_fresh_execution(self):
        self.source.write_text(
            CORRECTED.replace("return value+1", "raise RuntimeError('task failure')")
        )
        intent = "command:r128:" + f"{2800:032x}"
        failed = self.call(intent=intent)
        self.assertEqual(failed.returncode, 5, failed.stdout + failed.stderr)
        self.source.write_text(CORRECTED)
        fixed = self.call(intent="command:r128:" + f"{2801:032x}")
        self.assertEqual(fixed.returncode, 0, fixed.stdout + fixed.stderr)
        replay = self.call("inspect", intent=intent)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(
            json.loads(replay.stdout)["data"], json.loads(failed.stdout)["data"]
        )

    def test_pre_source_admission_refusals_leave_no_work_and_allow_correction(self):
        self.source.write_text(CORRECTED)
        before = self.state("BEFORE_ADMISSION")
        denied = self.call(intent="command:r128:" + f"{2900:032x}", trust=False)
        self.assertEqual(json.loads(denied.stdout)["error"]["code"], "TRUST_REQUIRED")
        invalid = self.call(
            intent="command:r128:" + f"{2901:032x}", interpreter="/nonexistent"
        )
        self.assertEqual(json.loads(invalid.stdout)["error"]["code"], "INTERPRETER_IO")
        after = self.state("AFTER_ADMISSION_REFUSALS")
        self.assertEqual(after, before)
        corrected = self.call(intent="command:r128:" + f"{2902:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)

    def test_unclassified_python_exception_keeps_its_side_effect_and_recovery_fence(
        self,
    ):
        self.source.write_text(
            f"from pathlib import Path\nPath({str(self.marker)!r}).write_text('construction side effect')\nraise RuntimeError('unclassified failure')\n"
        )
        failed = self.call("compile", intent="command:r128:" + f"{2950:032x}")
        self.assertIn(
            json.loads(failed.stdout)["error"]["code"],
            ("IPC_TRUNCATED", "SHUTDOWN_UNRESOLVED"),
        )
        self.assertEqual(self.marker.read_text(), "construction side effect")
        self.assertEqual(self.state("UNCLASSIFIED_EXCEPTION")["rejections"], [])
        self.source.write_text(CORRECTED)
        following = self.call(intent="command:r128:" + f"{2951:032x}")
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )

    def test_nonzero_builder_exit_after_validation_rejection_cannot_retire_source(self):
        self.source.write_text(
            f"from pathlib import Path\nPath({str(self.marker)!r}).write_text('builder started')\n"
            + """import atexit,os,time
atexit.register(lambda:os._exit(17))
time.sleep(0.2)
from rflow import DAG,task
@task
def node(): return 1
with DAG('cycle') as workflow:
    reference=node()
    reference >> reference
"""
        )
        failed = self.observed_compile("command:r128:" + f"{2960:032x}", "compile")
        self.assertEqual(failed["error"]["code"], "BUILDER_EXIT_FAILED")
        state = self.state("NONZERO_BUILDER_EXIT")
        self.assertEqual(state["rejections"], [])
        self.assertIsNone(state["sources"][0][2])
        self.source.write_text(CORRECTED)
        following = self.call(intent="command:r128:" + f"{2961:032x}")
        self.assertEqual(
            json.loads(following.stdout)["error"]["code"], "UNFINISHED_LAUNCH"
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_BUILDER_REJECTION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="OBSERVED_BUILDER_REJECTION_RECOVERY",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
