"""Real local workers overlap only within declared native reservation capacity."""

import hashlib
import json
import os
from pathlib import Path
import signal
import select
import subprocess
import sys
import time
import unittest

from source_journey import PROFILE, ROOT, build_journey_cli, call_source, setup_workspace, source_argv
from current_cli import build_current_example
from test_environment_store import content_id
from store_fixtures import database
from wall_clock_profile import is_wall_clock_incidental, raise_wall_clock_limits, wall_clock_incidental

# The kernel wait channel of a read on an empty Unix stream socket: a task
# gate blocked there has sent its pid and awaits its release frame.
RELEASE_WAIT = 'unix_stream_data_wait'


# Capacity, reservation, ordering and cleanup oracles, not elapsed time: each
# derived profile raises only the candidate's wall-clock lifetimes
# (wall_clock_profile.py).
@wall_clock_incidental
class ParallelWorkflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_journey_cli(cls, release=True)
        cls.admission_driver = build_current_example(ROOT, 'flow-runtime', 'python_workflow', release=True)

    setUp = setup_workspace
    argv = source_argv
    call = call_source

    def tearDown(self):
        self.observations.append(dict(case=self.id(), scope='BOUNDED_PARALLEL_EXECUTION'))

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_PARALLEL_EVIDENCE')
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / 'target'):
                raise AssertionError('Evidence path')
            with path.open('x') as stream:
                json.dump(dict(scope='BOUNDED_PARALLEL_EXECUTION', observations=cls.observations), stream, indent=2)
                stream.write('\n')

    def select_profile(self, workers, cpu, suffix=""):
        profile = json.loads(PROFILE.read_bytes())
        del profile["profile_id"]
        profile["limits"]["worker_count"] = str(workers)
        profile["limits"]["cpu_units"] = str(cpu)
        # Memory, log, transaction and IPC limits remain the original caps,
        # and so does every time limit except the raised wall-clock lifetimes.
        profile["profile_id"] = content_id("profile", profile)
        if is_wall_clock_incidental(self):
            profile = raise_wall_clock_limits(profile)
        self.profile = self.root / f"parallel-{workers}-{cpu}.json"
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / f"workspace-{workers}-{cpu}{suffix}"
        result = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
                "--intent",
                "command:r128:" + "a" * 32,
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def program(self, rendezvous=False):
        # A rendezvous program ends each task only after both have started, so
        # their intervals overlap however the host schedules them; it can only
        # finish when the two run at once. Otherwise each task sleeps briefly,
        # and a serial schedule cannot overlap them however long they take.
        wait = ("    Path(STARTED + name).write_text('started')\n"
                "    while not Path(STARTED + peer).exists(): time.sleep(0.002)\n" if rendezvous
                else "    time.sleep(0.6)\n")
        self.source.write_text("""import time
from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def a():
    name, peer = 'a', 'b'
    started=time.monotonic_ns()
WAIT    return {'start':started, 'end':time.monotonic_ns()}
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def b():
    name, peer = 'b', 'a'
    started=time.monotonic_ns()
WAIT    return {'start':started, 'end':time.monotonic_ns()}
with DAG('parallel') as workflow:
    a()
    b()
""".replace('WAIT', wait).replace('STARTED', repr(str(self.root / 'started-'))))

    def admission_input(self, memory=16777216, logs=16384):
        self.source.write_text("""from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':MEMORY, 'log_bytes':LOGS})
def probe():
    Path(MARKER).write_text('must not execute')
    return 7
with DAG('native-admission') as workflow:
    probe()
    probe()
    probe()
""".replace('MEMORY', str(memory)).replace('LOGS', str(logs)).replace('MARKER', repr(str(self.marker))))
        compiled = self.call('compile')
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        with database(self.workspace / 'metadata.sqlite') as connection:
            construction, digest = connection.execute('SELECT intent_id,request_digest FROM constructions').fetchone()
            workspace, incarnation = connection.execute('SELECT workspace_id,incarnation FROM workspace_header').fetchone()
        command = dict(schema_version=1, command_id='command:r128:' + '9' * 32,
                       workspace=workspace, operation='run_workflow',
                       arguments=dict(construction_id=construction, construction_request_digest=digest),
                       profile_id=json.loads(self.profile.read_bytes())['profile_id'],
                       trust_grants=[], expected_incarnation=incarnation)
        inputs = self.root / 'native-admission.json'
        inputs.write_text(json.dumps(dict(command=command, interpreter=sys.executable)))
        self.source.unlink()
        return [str(self.admission_driver), 'admission-boundary', str(self.workspace), str(self.profile), str(inputs)]

    def assert_admission_probe(self, result, admitted, error):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)
        self.assertEqual(len(data['attempts']), admitted + 1)
        self.assertTrue(all('admission' in item for item in data['attempts'][:admitted]))
        self.assertEqual(data['attempts'][-1]['error'], error)
        self.assertEqual(len(data['cleanup']), admitted)
        self.assertTrue(all(item['state'] == 'QUIESCENT' for item in data['cleanup']))
        self.assertFalse(self.marker.exists())
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], admitted)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 0)
            # The rejected probe creates neither a child attempt nor a launch.
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_ADMITTED'").fetchone()[0], admitted)
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_workers').fetchone()[0], admitted)

    def test_direct_native_admission_accepts_exact_capacity_and_refuses_each_overcommit_axis(self):
        for axis, workers, cpu, memory, logs in (
            ('workers', 2, 3, 16777216, 16384),
            ('cpu', 3, 2, 16777216, 16384),
            ('memory', 3, 3, 33554432, 16384),
            ('logs', 3, 3, 16777216, 32768),
        ):
            with self.subTest(axis=axis):
                self.select_profile(workers, cpu, '-' + axis)
                args = self.admission_input(memory, logs)
                result = subprocess.run(args, capture_output=True, text=True)
                self.assert_admission_probe(result, 2, 'RESOURCE_BUSY')

    def test_direct_native_admission_refuses_foreign_run_binding(self):
        self.select_profile(3, 3)
        args = self.admission_input()
        args[1] = 'admission-foreign-run'
        result = subprocess.run(args, capture_output=True, text=True)
        self.assert_admission_probe(result, 1, 'WORKFLOW_SCOPE_MISMATCH')

    def test_direct_native_admission_refuses_malformed_active_peer_projection(self):
        for table, update in (('runtime_workers', "state='REGISTERED'"),
                              ('runtime_admissions', "state='TERMINAL'")):
            with self.subTest(table=table):
                self.select_profile(3, 3, '-' + table)
                args = self.admission_input()
                args[1] = 'admission-pause'
                process = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                           stderr=subprocess.PIPE, text=True)
                def cleanup(process=process):
                    if process.poll() is None:
                        process.kill()
                    process.communicate()
                self.addCleanup(cleanup)
                self.assertTrue(select.select([process.stdout], [], [])[0])
                self.assertEqual(json.loads(process.stdout.readline())['state'], 'FIRST_ADMISSION_PERMITTED')
                with database(self.workspace / 'metadata.sqlite') as connection:
                    connection.execute(f'UPDATE {table} SET {update}')
                output, error = process.communicate(input='release\n')
                self.assert_admission_probe(subprocess.CompletedProcess(args, process.returncode, output, error),
                                            1, 'CORRUPT_STORE')

    def intervals(self, tasks):
        result = []
        for name in ("a", "b"):
            value = tasks[name]["outputs"]["result"]["result"]["payload"]["value"][
                "entries"
            ]
            result.append(tuple(int(value[key]["decimal"]) for key in ("start", "end")))
            self.assertTrue(tasks[name]["resources_released"])
            self.assertEqual(tasks[name]["shutdown"], "QUIESCENT")
        return result

    def test_two_workers_overlap_and_source_free_replay_has_no_new_attempts(self):
        self.select_profile(2, 2)
        self.program(rendezvous=True)
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        receipt = json.loads(run.stdout)["data"]
        first, second = self.intervals(receipt["workflow"]["tasks"])
        with database(self.workspace / "metadata.sqlite") as connection:
            admissions = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
            self.assertEqual(len(admissions), 2)
            self.assertEqual(
                sum(int(row["resources"]["memory_bytes"]) for row in admissions),
                67108864,
            )
            self.assertEqual(
                sum(int(row["resources"]["log_bytes"]) for row in admissions), 65536
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
            trace = connection.execute(
                "SELECT sequence,kind,wall_utc FROM facts WHERE kind LIKE 'TASK_%' ORDER BY sequence"
            ).fetchall()
        self.assertLess(
            max(first[0], second[0]),
            min(first[1], second[1]),
            json.dumps(
                dict(
                    intervals=[first, second],
                    resources=[row["resources"] for row in admissions],
                    trace=trace,
                )
            ),
        )
        self.source.unlink()
        replay = self.call()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], receipt)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )

    def test_capacity_one_remains_serial(self):
        self.select_profile(1, 2)
        self.program()
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        first, second = self.intervals(
            json.loads(run.stdout)["data"]["workflow"]["tasks"]
        )
        self.assertLessEqual(first[1], second[0])

    def test_oldest_blocked_reservation_drains_before_younger_work(self):
        self.select_profile(2, 2)
        self.source.write_text("""import time
from rflow import DAG, task
@task(resources={'cpu_units':1, 'memory_bytes':16777216, 'log_bytes':16384})
def a():
    start = time.monotonic_ns()
    time.sleep(0.7)
    return {'start': start, 'end': time.monotonic_ns()}
@task(resources={'cpu_units':2, 'memory_bytes':16777216, 'log_bytes':16384})
def b():
    start = time.monotonic_ns()
    time.sleep(0.2)
    return {'start': start, 'end': time.monotonic_ns()}
@task(resources={'cpu_units':1, 'memory_bytes':16777216, 'log_bytes':16384})
def c():
    start = time.monotonic_ns()
    return {'start': start, 'end': time.monotonic_ns()}
with DAG('fair-drain') as workflow:
    a()
    b()
    c()
""")
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        tasks = json.loads(run.stdout)['data']['workflow']['tasks']
        intervals = {}
        for name in ('a', 'b', 'c'):
            value = tasks[name]['outputs']['result']['result']['payload']['value']['entries']
            intervals[name] = tuple(int(value[key]['decimal']) for key in ('start', 'end'))
            self.assertTrue(tasks[name]['resources_released'])
        self.assertLessEqual(intervals['a'][1], intervals['b'][0], str(intervals))
        self.assertLessEqual(intervals['b'][1], intervals['c'][0], str(intervals))

    def test_drain_target_survives_new_lexically_earlier_ready_tasks(self):
        self.select_profile(3, 3)
        self.source.write_text("""import time
from pathlib import Path
from rflow import DAG, task
@task(resources={'cpu_units':1, 'memory_bytes':16777216, 'log_bytes':16384})
def a():
    start = time.monotonic_ns()
    # Outlast b1 by more than the asserted window, whenever b1 runs.
    while not Path(B1_ENDED).exists(): time.sleep(0.002)
    time.sleep(0.6)
    return {'start': start, 'end': time.monotonic_ns()}
@task(resources={'cpu_units':1, 'memory_bytes':16777216, 'log_bytes':16384})
def b1():
    start = time.monotonic_ns()
    time.sleep(0.2)
    end = time.monotonic_ns()
    Path(B1_ENDED).write_text('ended')
    return {'start': start, 'end': end}
@task(resources={'cpu_units':1, 'memory_bytes':16777216, 'log_bytes':16384})
def b2(previous):
    start = time.monotonic_ns()
    time.sleep(0.2)
    return {'start': start, 'end': time.monotonic_ns()}
@task(resources={'cpu_units':1, 'memory_bytes':16777216, 'log_bytes':16384})
def b3(previous):
    start = time.monotonic_ns()
    return {'start': start, 'end': time.monotonic_ns()}
@task(resources={'cpu_units':3, 'memory_bytes':16777216, 'log_bytes':16384})
def z():
    start = time.monotonic_ns()
    time.sleep(0.2)
    return {'start': start, 'end': time.monotonic_ns()}
with DAG('fair-persistent-drain') as workflow:
    a()
    b3(b2(b1()))
    z()
""".replace('B1_ENDED', repr(str(self.root / 'b1-ended'))))
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        tasks = json.loads(run.stdout)['data']['workflow']['tasks']
        intervals = {}
        for name in ('a', 'b1', 'b2', 'b3', 'z'):
            value = tasks[name]['outputs']['result']['result']['payload']['value']['entries']
            intervals[name] = tuple(int(value[key]['decimal']) for key in ('start', 'end'))
            self.assertTrue(tasks[name]['resources_released'])
        print('persistent-drain intervals_ns:', json.dumps(intervals, sort_keys=True), file=sys.stderr)
        self.assertLess(intervals['b1'][1], intervals['a'][1], str(intervals))
        self.assertLessEqual(intervals['a'][1], intervals['z'][0], str(intervals))
        self.assertLessEqual(intervals['z'][1], intervals['b2'][0], str(intervals))
        self.assertLessEqual(intervals['b2'][1], intervals['b3'][0], str(intervals))
        # Wall-time window includes durable completion/dispatch overhead; it is
        # not a direct measurement of the instant b2 becomes ready.
        self.assertGreater(intervals['a'][1] - intervals['b1'][1], 500_000_000, str(intervals))

    def test_overlapping_managed_file_producers_keep_exact_ports_and_stages(self):
        self.select_profile(2, 2)
        self.source.write_text("""import time
from pathlib import Path
from rflow import DAG, task, Output, TaskContext
@task(outputs={'left': Output(codec='file'), 'right': Output(codec='file'), 'result': Output()},
      max_bytes=32, resources={'memory_bytes':33554432, 'log_bytes':32768})
def produce(label, *, context: TaskContext):
    started = time.monotonic_ns()
    Path(STARTED + label).write_text('started')
    outputs = {}
    for port in ('left', 'right'):
        output = context.output_file(port)
        with output.open() as stream:
            stream.write((label + ':' + port).encode())
        outputs[port] = output
    # End only after the other producer has started: the two overlap.
    while not Path(STARTED + {'a': 'b', 'b': 'a'}[label]).exists(): time.sleep(0.002)
    outputs['result'] = {'start': started, 'end': time.monotonic_ns()}
    return outputs
with DAG('parallel-files') as workflow:
    produce('a')
    produce('b')
""".replace('STARTED', repr(str(self.root / 'producer-started-'))))
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        receipt = json.loads(run.stdout)['data']
        completed = receipt['workflow']['tasks']
        tasks = {'a': completed['produce'], 'b': completed['produce_2']}
        first, second = self.intervals(tasks)
        self.assertLess(max(first[0], second[0]), min(first[1], second[1]))
        for name, task in tasks.items():
            self.assertEqual(set(task['file_stages']), {'left', 'right'})
            for port in ('left', 'right'):
                payload = task['outputs'][port]['result']['payload']
                expected = (name + ':' + port).encode()
                self.assertEqual(payload['blob_digest'], 'sha256:' + hashlib.sha256(expected).hexdigest())
                self.assertEqual(payload['byte_count'], str(len(expected)))
                self.assertEqual(task['file_stages'][port]['disposition'], 'INSTALLED')
        with database(self.workspace / 'metadata.sqlite') as connection:
            registrations = [json.loads(row[0]) for row in connection.execute(
                "SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'"
            )]
            self.assertEqual(len(registrations), 4)
            self.assertEqual(len({row['locator'] for row in registrations}), 4)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 2)
        self.source.unlink()
        replay = self.call()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'], receipt)

    def test_out_of_order_completion_refills_only_durably_released_capacity(self):
        self.select_profile(2, 2)
        self.source.write_text("""import time
from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def a():
    # Commit only after c has run in the slot b released.
    while not Path(C_RAN).exists(): time.sleep(0.002)
    return 1
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def b():
    return 7
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def c(value):
    Path(C_RAN).write_text('ran')
    return value+1
with DAG('refill') as workflow:
    a()
    c(b())
""".replace('C_RAN', repr(str(self.root / 'c-ran'))))
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        tasks = json.loads(run.stdout)["data"]["workflow"]["tasks"]
        self.assertLess(
            int(tasks["b"]["committed_sequence"]), int(tasks["c"]["admission_sequence"])
        )
        self.assertLess(
            int(tasks["c"]["admission_sequence"]), int(tasks["a"]["committed_sequence"])
        )
        self.assertEqual(
            tasks["c"]["outputs"]["result"]["result"]["payload"]["value"],
            dict(tag="int", decimal="8"),
        )
        for task in tasks.values():
            self.assertEqual(task["shutdown"], "QUIESCENT")
            self.assertTrue(task["resources_released"])

    def test_reported_failure_blocks_descendant_without_cancelling_independent_work(
        self,
    ):
        self.select_profile(2, 2)
        marker = self.root / "blocked-body"
        self.source.write_text(
            """import time
from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def a_fail():
    raise RuntimeError('expected')
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def b_safe():
    time.sleep(0.2)
    return 7
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def blocked(value):
    Path(MARKER).write_text('must not execute')
    return value
with DAG('failure') as workflow:
    blocked(a_fail())
    b_safe()
""".replace("MARKER", repr(str(marker)))
        )
        run = self.call()
        self.assertEqual(run.returncode, 5, run.stdout + run.stderr)
        workflow = json.loads(run.stdout)["data"]["workflow"]
        self.assertEqual(workflow["blocked_tasks"], ["blocked"])
        self.assertEqual(set(workflow["tasks"]), {"a_fail", "b_safe"})
        self.assertEqual(workflow["tasks"]["b_safe"]["execution"], "SUCCEEDED")
        self.assertFalse(marker.exists())
        for task in workflow["tasks"].values():
            self.assertTrue(task["resources_released"])
            self.assertEqual(task["shutdown"], "QUIESCENT")

    def test_fatal_worker_eof_stops_and_observes_all_owned_peers_without_false_release(
        self,
    ):
        self.select_profile(2, 2)
        marker = self.root / "peer-started"
        self.source.write_text(
            """import os, time
from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def a_truncate():
    while not Path(MARKER).exists():
        time.sleep(0.002)
    os._exit(0)
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def b_wait():
    Path(MARKER).write_text('started')
    # Still running when the run stops it, however long the host takes.
    while True: time.sleep(0.05)
with DAG('fatal') as workflow:
    a_truncate()
    b_wait()
""".replace("MARKER", repr(str(marker)))
        )
        run = self.call()
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(json.loads(run.stdout)["error"]["code"], "IPC_TRUNCATED")
        reports = [
            json.loads(line) for line in run.stderr.splitlines() if line.startswith("{")
        ]
        cleanup = {
            row["task_path"]: row["cleanup"] for row in reports if "cleanup" in row
        }
        self.assertEqual(set(cleanup), {"a_truncate", "b_wait"}, run.stderr)
        for report in cleanup.values():
            self.assertEqual(report["state"], "QUIESCENT")
            self.assertTrue(
                report["gate_exited"]
                and report["launcher_reaped"]
                and report["log_eof"]
            )
            self.assertFalse(report["observation_failed"])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'"
                ).fetchone()[0],
                2,
            )

    def test_peer_unresolved_log_eof_overrides_original_eof_error_and_keeps_reservations(
        self,
    ):
        self.select_profile(2, 2)
        started = self.root / "unresolved-peer-started"
        release = self.root / "unresolved-release"
        self.source.write_text(
            """import os, time
from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def a_eof():
    while not Path(RELEASE).exists():
        time.sleep(0.002)
    os._exit(0)
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def b_peer():
    Path(STARTED).write_text('started')
    # Still running when the run stops it, however long the host takes.
    while True: time.sleep(0.05)
with DAG('unresolved') as workflow:
    a_eof()
    b_peer()
""".replace("STARTED", repr(str(started))).replace("RELEASE", repr(str(release)))
        )
        process = subprocess.Popen(
            self.argv(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()

        self.addCleanup(cleanup)
        while not started.exists():
            self.assertIsNone(process.poll(), 'startup-stop controller exited before stimulus')
            time.sleep(0.002)
        with database(self.workspace / "metadata.sqlite") as connection:
            workers = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_workers")
            ]
        peer = next(
            worker for worker in workers if worker["binding"]["task_path"] == "b_peer"
        )
        # A controlled host-side duplicate keeps only the log pipe open after
        # owned process death. Native cleanup must report unresolved EOF honestly.
        held = os.open(
            "/proc/" + peer["process"]["pid"] + "/fd/2", os.O_WRONLY | os.O_CLOEXEC
        )
        try:
            release.write_text("release")
            output, error = process.communicate()
        finally:
            os.close(held)
        self.assertNotEqual(process.returncode, 0, output + error)
        self.assertEqual(
            json.loads(output)["error"]["code"], "SHUTDOWN_UNRESOLVED", output + error
        )
        rows = [json.loads(line) for line in error.splitlines() if line.startswith("{")]
        self.assertTrue(
            any(row.get("workflow_error") == "IPC_TRUNCATED" for row in rows), error
        )
        peer_cleanup = next(
            row["cleanup"]
            for row in rows
            if row.get("task_path") == "b_peer" and "cleanup" in row
        )
        self.assertTrue(peer_cleanup["gate_exited"] and peer_cleanup["launcher_reaped"])
        self.assertFalse(peer_cleanup["log_eof"])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'"
                ).fetchone()[0],
                2,
            )

    def test_fatal_stop_interrupts_sibling_startup_before_user_execution(self):
        self.select_profile(2, 2)
        release = self.root / "startup-release-eof"
        first_started = self.root / 'startup-first-started'
        forbidden = self.root / "startup-user-executed"
        self.source.write_text(
            """import os, time
from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def a_eof():
    # Publish the status whole: the test reads it as soon as the name exists.
    staged = Path(FIRST_STARTED + '.staged')
    staged.write_text(Path('/proc/self/status').read_text())
    os.replace(staged, FIRST_STARTED)
    while not Path(RELEASE).exists():
        time.sleep(0.002)
    os._exit(0)
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def b_startup():
    Path(FORBIDDEN).write_text('must not execute')
    return 7
with DAG('startup-stop') as workflow:
    a_eof()
    b_startup()
""".replace("RELEASE", repr(str(release))).replace("FORBIDDEN", repr(str(forbidden))).replace('FIRST_STARTED', repr(str(first_started)))
        )
        process = subprocess.Popen(
            self.argv(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()

        self.addCleanup(cleanup)
        while not first_started.exists():
            if process.poll() is not None:
                output, error = process.communicate()
                self.fail(output + error)
            time.sleep(0.001)
        # Observe the owned process tree, without acquiring SQLite read locks
        # while the coordinator is admitting the second child. Each task has a
        # namespace launcher and its gate; the first task is already executing.
        children = Path(f"/proc/{process.pid}/task/{process.pid}/children")
        # /proc is the retained host procfs, so PPid identifies the first
        # worker's gate, then its launcher. Do not sample all current children:
        # the second launcher may already exist when the marker is observed.
        first_gate = next(line.split()[1] for line in first_started.read_text().splitlines()
                          if line.startswith('PPid:'))
        first_launcher = next(line.split()[1] for line in Path(f'/proc/{first_gate}/status').read_text().splitlines()
                              if line.startswith('PPid:'))
        first_launchers = {first_launcher}
        # Freeze the second task's gate while it waits for its release. The
        # gate first sends the engine its pid, then blocks reading the release
        # frame, and forks the task interpreter only after that frame. A gate
        # frozen there, with no child, holds the sibling before its interpreter
        # exists whatever the host load; the engine's release, acknowledgement
        # and connection waits then observe the fatal stop and report the
        # sibling's startup cleanup. Only when the release reached the gate
        # before it was frozen is its interpreter frozen too.
        gate_pid = None
        while gate_pid is None:
            if process.poll() is not None:
                output, error = process.communicate()
                self.fail(str(process.returncode) + output + error)
            for launcher in set(children.read_text().split()) - first_launchers:
                gates = Path(f"/proc/{launcher}/task/{launcher}/children")
                try:
                    descendants = gates.read_text().split()
                except FileNotFoundError:
                    continue
                if descendants:
                    self.assertEqual(len(descendants), 1)
                    gate_pid = int(descendants[0])
                    break
            if gate_pid is None:
                time.sleep(0.001)
        frozen = []

        def stop_owned():
            for handle in frozen:
                try:
                    signal.pidfd_send_signal(handle, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                finally:
                    os.close(handle)

        self.addCleanup(stop_owned)

        def freeze(pid):
            handle = os.pidfd_open(pid)
            frozen.append(handle)
            signal.pidfd_send_signal(handle, signal.SIGSTOP)
            # Group stop is asynchronous: wait until every thread is stopped.
            while True:
                states = []
                for task in Path(f"/proc/{pid}/task").glob("*"):
                    stat = (task / "stat").read_text()
                    states.append(stat[stat.rfind(")") + 2])
                self.assertTrue(states and all(state not in "ZX" for state in states), states)
                if all(state in "tT" for state in states):
                    return
                time.sleep(0.001)

        gate_children = Path(f"/proc/{gate_pid}/task/{gate_pid}/children")
        while (Path(f"/proc/{gate_pid}/wchan").read_text() != RELEASE_WAIT
               and not gate_children.read_text().split()):
            if process.poll() is not None:
                output, error = process.communicate()
                self.fail(str(process.returncode) + output + error)
            time.sleep(0.001)
        freeze(gate_pid)
        targets = gate_children.read_text().split()
        self.assertLessEqual(len(targets), 1)
        if targets:
            freeze(int(targets[0]))
        self.observations.append(dict(case=self.id(), frozen="interpreter" if targets else "gate"))
        self.assertFalse(
            forbidden.exists(), "startup stimulus missed pre-execution boundary"
        )
        release.write_text("release")
        output, error = process.communicate()
        self.assertNotEqual(process.returncode, 0, output + error)
        self.assertEqual(
            json.loads(output)["error"]["code"], "IPC_TRUNCATED", output + error
        )
        self.assertFalse(forbidden.exists())
        reports = [
            json.loads(line) for line in error.splitlines() if line.startswith("{")
        ]
        def startup_stopped(row):
            return ((row.get("task_path") == "b_startup"
                     or row.get("process", {}).get("pid") == str(gate_pid))
                    and row.get("startup_cleanup", {}).get("state") == "QUIESCENT")

        def interpreter_stopped(row):
            # The release reached the gate first, so the engine had handed the
            # sibling to its frozen interpreter: it is stopped as a started
            # task, still before any user code ran (no forbidden marker).
            return (row.get("task_path") == "b_startup"
                    and row.get("task_error") == "LOCAL_TASK_STOP_REQUESTED"
                    and row.get("cleanup", {}).get("state") == "QUIESCENT")

        accepted = (startup_stopped, interpreter_stopped) if targets else (startup_stopped,)
        self.assertTrue(
            any(shape(row) for row in reports for shape in accepted),
            error + "\nfrozen: " + ("interpreter" if targets else "gate"),
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )

    def test_cpu_reservation_prevents_overlap_even_with_two_worker_slots(self):
        self.select_profile(2, 1)
        self.program()
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        first, second = self.intervals(
            json.loads(run.stdout)["data"]["workflow"]["tasks"]
        )
        self.assertLessEqual(first[1], second[0])

    def test_memory_and_log_reservations_each_prevent_overcommit(self):
        for label, before, after in (
            ("memory", "33554432", "67108864"),
            ("logs", "32768", "65536"),
        ):
            with self.subTest(axis=label):
                self.select_profile(2, 2, "-" + label)
                self.program()
                self.source.write_text(self.source.read_text().replace(before, after))
                run = self.call()
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                first, second = self.intervals(
                    json.loads(run.stdout)["data"]["workflow"]["tasks"]
                )
                self.assertLessEqual(first[1], second[0])

    def test_older_unresolved_child_cannot_be_hidden_by_later_completion(self):
        for corruption in (
            "false-terminal",
            "deleted-admission",
            "false-quiescence",
            "false-workflow-terminal",
        ):
            with self.subTest(corruption=corruption):
                self.select_profile(2, 2, "-" + corruption)
                a_started = self.root / (corruption + "-a-started")
                b_started = self.root / (corruption + "-b-started")
                release_b = self.root / (corruption + "-release-b")
                forbidden = self.root / (corruption + "-c-executed")
                self.source.write_text(
                    """import time
from pathlib import Path
from rflow import DAG, task
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def a_wait():
    Path(A_STARTED).write_text('started')
    # Still running when the run stops it, however long the host takes.
    while True: time.sleep(0.05)
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def b_release():
    Path(B_STARTED).write_text('started')
    while not Path(RELEASE_B).exists():
        time.sleep(0.002)
    return 7
@task(resources={'memory_bytes':33554432, 'log_bytes':32768})
def c_probe(value):
    Path(FORBIDDEN).write_text('must not run')
    return value
with DAG('reservation-integrity') as workflow:
    a_wait()
    c_probe(b_release())
""".replace("A_STARTED", repr(str(a_started)))
                    .replace("B_STARTED", repr(str(b_started)))
                    .replace("RELEASE_B", repr(str(release_b)))
                    .replace("FORBIDDEN", repr(str(forbidden)))
                )
                process = subprocess.Popen(
                    self.argv(),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )

                def cleanup(process=process):
                    if process.poll() is None:
                        process.kill()
                    process.communicate()

                self.addCleanup(cleanup)
                while not (a_started.exists() and b_started.exists()):
                    self.assertIsNone(
                        process.poll(), "public worker exited before integrity stimulus"
                    )
                    time.sleep(0.002)
                with database(self.workspace / "metadata.sqlite") as connection:
                    bodies = [
                        json.loads(row[0])
                        for row in connection.execute(
                            "SELECT body FROM runtime_admissions"
                        )
                    ]
                    older = next(
                        body
                        for body in bodies
                        if body["binding"]["task_path"] == "a_wait"
                    )
                    if corruption == "false-terminal":
                        connection.execute(
                            "UPDATE runtime_admissions SET state='TERMINAL',terminal_sequence=? WHERE command_id=?",
                            (int(older["committed_sequence"]), older["command_id"]),
                        )
                    elif corruption == "deleted-admission":
                        connection.execute(
                            "DELETE FROM runtime_admissions WHERE command_id=?",
                            (older["command_id"],),
                        )
                    elif corruption == "false-quiescence":
                        connection.execute(
                            "UPDATE launches SET state='QUIESCENT' WHERE launch_id=?",
                            (older["launch_intent_id"],),
                        )
                    else:
                        connection.execute(
                            "UPDATE workflows SET terminal_sequence=?",
                            (int(older["committed_sequence"]),),
                        )
                release_b.write_text("release")
                output, error = process.communicate()
                self.assertNotEqual(process.returncode, 0, output + error)
                self.assertEqual(
                    json.loads(output)["error"]["code"], "CORRUPT_STORE", output + error
                )
                self.assertFalse(forbidden.exists())
                with database(self.workspace / "metadata.sqlite") as connection:
                    admitted = [
                        json.loads(row[0])["binding"]["task_path"]
                        for row in connection.execute(
                            "SELECT body FROM runtime_admissions"
                        )
                    ]
                    self.assertNotIn("c_probe", admitted)
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM accepted_events"
                        ).fetchone()[0],
                        1,
                    )
                self.observations.append(
                    dict(
                        case=self.id(),
                        corruption=corruption,
                        exit_code=process.returncode,
                        stdout=output,
                        stderr=error,
                    )
                )
