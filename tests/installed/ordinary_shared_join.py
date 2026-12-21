"""Default shared mode: compatible new workers join a live run (R32-WP01).

Drives the public wheel CLI and SDK on local SQLite, or with `--postgres` on a
disposable socket-only PostgreSQL 16 server. No lane names a route, pool,
slot or worker: new participants are started with the ordinary `flow resume`
command (or `flow_sdk.local.resume`) on the same store while the original
`flow run` is still executing.

- Scalar: the original worker holds one gated root. A CLI joiner and then an
  SDK joiner each claim another ready root while every earlier body is still
  running, so three fresh worker incarnations hold concurrent attempts. Their
  consumer reads all three accepted values.
- Built-in JSON objects and named JSON outputs: a joiner claims ready object
  work beside the original worker and decodes accepted object inputs it did
  not produce.
- Configured shared mode with a named task-group profile: profiles allow a
  whole group and the policy has no routes. A replacement revision adds a new
  profile by group selection only; its worker claims queued group work under
  the new revision while the original worker's admitted task completes on its
  original fence.

Every participant registers a fresh incarnation (automatic workers share the
default logical name). Every body runs once at epoch 1, and every runner
reports the same final outcomes. Afterwards a late resume returns the retained
report without registering a worker.
"""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import ExitStack, closing
from pathlib import Path
from time import monotonic, sleep

from local_preview import ROOT, require
from ordinary_rerun import install
from postgres_preview import Journey

GATE = """\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def gate(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")
    deadline = monotonic() + 60
    while not Path(name + ".release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture gate timed out")
        sleep(0.02)
"""

SCALAR_DAG = GATE + """

@task
def a():
    gate("a")
    return 1


@task
def b():
    gate("b")
    return False


@task
def c():
    gate("c")
    return None


@task(inputs={"x": "a", "y": "b", "z": "c"})
def total(x, y, z):
    gate("total")
    return [x, y, z].count(None) + x + 40
"""

JSON_DAG = GATE + """

@task(output_codec="json")
def a():
    gate("a")
    return {"rows": [1, False, None]}


@task(output_codec="json")
def b():
    gate("b")
    return {"rows": [2.5, "x"]}


@task(inputs={"x": "a", "y": "b"})
def total(x, y):
    gate("total")
    assert x["rows"][1] is False and y["rows"][0] == 2.5
    return len(x["rows"]) + len(y["rows"])
"""

NAMED_DAG = GATE + """

@task(outputs={"label": {"id": "json", "max_bytes": 64},
               "values": {"id": "json", "max_bytes": 256}})
def producer():
    gate("producer")
    return {"label": "sample", "values": [19, 23]}


@task(inputs={"payload": {"task": "producer", "output": "values"}})
def consumer(payload):
    gate("consumer")
    return sum(payload)


@task(inputs={"label": {"task": "producer", "output": "label"}})
def label_length(label):
    gate("label_length")
    return len(label)
"""

SDK_RESUME = """\
import json, sys
from flow_sdk import local
source, store, artifacts = sys.argv[1:4]
options = {"postgres": True} if store == "--postgres" else {"db": store}
if artifacts:
    options["artifact_root"] = artifacts
print(json.dumps(local.resume(source, workers=1, **options)))
"""


class Lane:
    def __init__(self, journey, name, dag, postgres, *, objects=False):
        self.journey = journey
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.source.write_text(dag, encoding="utf-8")
        self.pg = name if postgres else None
        self.db = self.cwd / "run.sqlite"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {name}")
            self.env = journey.flow_env(name)
        else:
            self.env = journey.env
        self.storage = ["--postgres"] if postgres else ["--db", self.db]
        self.postgres = postgres
        self.schema = "flow_native_v1." if postgres else ""
        self.engine = False
        self.artifacts = None
        if objects:
            self.artifacts = self.cwd / "objects"
            self.artifacts.mkdir(mode=0o700)
        self.placement = self.cwd / "placement.json"
        self.configured = False

    def args(self, operation):
        extra = ["--artifact-root", self.artifacts] if self.artifacts else []
        if self.configured:
            return [self.journey.flow, operation, self.source, *self.storage, *extra,
                    "--placement", self.placement]
        return [self.journey.flow, operation, self.source, *self.storage, *extra,
                "--workers", "1"]

    def sdk_resume(self):
        store = "--postgres" if self.pg else str(self.db)
        return [self.journey.flow.with_name("python"), "-I", "-c", SDK_RESUME,
                self.source, store, str(self.artifacts or "")]

    def start(self, args):
        return subprocess.Popen(args, cwd=self.cwd, env=self.env, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True, start_new_session=True)

    def finish(self, label, proc, codes=(0,)):
        try:
            stdout, stderr = proc.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.communicate(timeout=5)
            raise
        require(not any(s in stdout or s in stderr for s in self.journey.sentinels),
                f"{label}: secret or task output leaked")
        require(proc.returncode in codes,
                f"{label}: exit {proc.returncode}\n{stdout}\n{stderr}")
        return json.loads(stdout)

    def release(self, *names):
        for name in names:
            (self.cwd / f"{name}.release").touch()

    def entered(self):
        found = {path.stem: path.read_bytes() for path in self.cwd.glob("*.effect")}
        require(all(data == b"once\n" for data in found.values()),
                f"a body ran more than once: {found}")
        return set(found)

    def wait_entered(self, count, procs):
        deadline = monotonic() + 20
        while len(entered := self.entered()) < count:
            for proc in procs:
                if proc.poll() is not None:
                    stdout, stderr = proc.communicate()
                    require(False, f"a participant exited early ({proc.returncode}): "
                                   f"{proc.args}\n{stdout}\n{stderr}")
            require(monotonic() < deadline, f"only {sorted(entered)} entered")
            sleep(0.02)
        require(len(entered) == count, f"unexpected concurrent bodies: {sorted(entered)}")
        return entered

    def rows(self, statement):
        if self.pg:
            return [tuple(line.split("|"))
                    for line in self.journey.sql(self.pg, statement).splitlines()]
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
            return [tuple(str(v) for v in row) for row in conn.execute(statement)]

    def use_engine(self):
        """A plain scalar plan runs on the execution engine (its v2 tables)."""
        self.engine = True
        self.schema = "flow_native_v2." if self.postgres else ""

    def attempts(self):
        """task -> (worker, epoch, state, placement revision) for every attempt."""
        rows = self.rows(
            f"SELECT task, worker_incarnation, epoch, state, 0 FROM {self.schema}attempt "
            "ORDER BY task, epoch" if self.engine else
            f"SELECT task, worker, epoch, state, coalesce(placement_revision, 0) "
            f"FROM {self.schema}attempt ORDER BY task, epoch")
        result = {}
        for task, worker, epoch, state, revision in rows:
            require(task not in result, f"{task} has more than one attempt: {rows}")
            result[task] = (worker, int(epoch), state, int(revision))
        return result

    def wait_revision(self, revision, procs):
        """Wait until a placement revision is committed."""
        deadline = monotonic() + 20
        statement = f"SELECT max(revision) FROM {self.schema}placement_policy"
        while self.rows(statement) != [(str(revision),)]:
            for proc in procs:
                require(proc.poll() is None, f"a participant exited early: {proc.args}")
            require(monotonic() < deadline, f"revision {revision} was not installed")
            sleep(0.02)

    def workers(self):
        return dict(self.rows(f"SELECT incarnation, logical_id FROM {self.schema}worker"))

    def cleanup(self, procs):
        for name in ("a", "b", "c", "total", "producer", "consumer", "label_length"):
            self.release(name)
        for proc in procs:
            if proc.poll() is None:
                try:
                    proc.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.communicate(timeout=5)


def statuses(report):
    return {task: entry.get("status", entry.get("state")) for task, entry in report["tasks"].items()}


def settle(lane, reports, expected_tasks, participants):
    """Common final checks: one report, one attempt per body, fresh workers."""
    first = reports[0]
    for report in reports[1:]:
        require(report == first, f"participants reported different outcomes:\n{first}\n{report}")
    require(statuses(first) == dict.fromkeys(expected_tasks, "succeeded"),
            f"unexpected outcomes: {first}")
    attempts = lane.attempts()
    require(set(attempts) == set(expected_tasks)
            and all(epoch == 1 for _, epoch, _, _ in attempts.values()),
            f"a task did not run exactly once at epoch 1: {attempts}")
    for task, entry in first["tasks"].items():
        # The engine report names no worker; its attempt rows are the record.
        require("worker" not in entry if lane.engine else entry["worker"] == attempts[task][0],
                f"report and attempt disagree for {task}")
    workers = lane.workers()
    used = {worker for worker, _, _, _ in attempts.values()}
    require(len(used) == participants and used <= set(workers),
            f"expected {participants} distinct registered participants: {attempts} {workers}")
    require(lane.entered() == set(expected_tasks), "a body did not run exactly once")
    return attempts, workers


def late_resume(lane, report, workers):
    """A resume after completion returns the retained report, registering nothing."""
    late = lane.finish("late resume", lane.start(lane.args("resume")))
    require(late == report, f"late resume changed the report: {late}")
    require(lane.workers() == workers, "late resume registered a worker")


def check_scalar(journey, postgres):
    lane = Lane(journey, "shared_scalar", SCALAR_DAG, postgres)
    lane.use_engine()
    procs = []
    try:
        original = lane.start(lane.args("run"))
        procs.append(original)
        lane.wait_entered(1, procs)
        joiner = lane.start(lane.args("resume"))
        procs.append(joiner)
        lane.wait_entered(2, procs)
        sdk_joiner = lane.start(lane.sdk_resume())
        procs.append(sdk_joiner)
        roots = lane.wait_entered(3, procs)
        require(roots == {"a", "b", "c"}, f"joiners did not claim the ready roots: {roots}")
        live = lane.attempts()
        require(len({worker for worker, _, _, _ in live.values()}) == 3,
                f"three participants did not hold concurrent attempts: {live}")
        lane.release("a", "b", "c")
        lane.wait_entered(4, procs)
        lane.release("total")
        reports = [lane.finish("original run", original), lane.finish("CLI joiner", joiner),
                   lane.finish("SDK joiner", sdk_joiner)]
    finally:
        lane.cleanup(procs)
    require(reports[0]["tasks"]["total"]["value"] == 42, f"wrong consumer value: {reports[0]}")
    attempts, workers = settle(lane, reports, ("a", "b", "c", "total"), 3)
    require(len(set(workers)) == len(workers) == 3, f"workers were not fresh: {workers}")
    require({attempts[t][0] for t in ("a", "b", "c")} == set(workers),
            f"each participant did not claim one root: {attempts}")
    late_resume(lane, reports[0], workers)
    print(f"Scalar: original, CLI and SDK joiners held a, b and c concurrently on "
          f"{len(workers)} fresh incarnations ({sorted(set(workers.values()))}); total = 42")


def check_json(journey, postgres):
    lane = Lane(journey, "shared_json", JSON_DAG, postgres, objects=True)
    procs = []
    try:
        original = lane.start(lane.args("run"))
        procs.append(original)
        lane.wait_entered(1, procs)
        joiner = lane.start(lane.args("resume"))
        procs.append(joiner)
        require(lane.wait_entered(2, procs) == {"a", "b"}, "the joiner did not claim a root")
        lane.release("a", "b")
        lane.wait_entered(3, procs)
        lane.release("total")
        reports = [lane.finish("original run", original), lane.finish("joiner", joiner)]
    finally:
        lane.cleanup(procs)
    report = reports[0]
    require(report["tasks"]["total"]["value"] == 5
            and all(report["tasks"][t]["object"]["codec"]["id"] == "json" for t in ("a", "b")),
            f"wrong object report: {report}")
    attempts, workers = settle(lane, reports, ("a", "b", "total"), 2)
    producers = {attempts["a"][0], attempts["b"][0]}
    require(len(producers) == 2, f"both roots ran on one worker: {attempts}")
    late_resume(lane, report, workers)
    print("JSON objects: a joiner produced one root object beside the original worker; "
          "the consumer decoded both")


def check_named(journey, postgres):
    lane = Lane(journey, "shared_named", NAMED_DAG, postgres, objects=True)
    procs = []
    try:
        original = lane.start(lane.args("run"))
        procs.append(original)
        lane.wait_entered(1, procs)
        lane.release("producer")
        # The original worker takes one consumer and holds it; the other
        # stays ready until a new worker joins.
        consumers = lane.wait_entered(2, procs) - {"producer"}
        joiner = lane.start(lane.args("resume"))
        procs.append(joiner)
        require(lane.wait_entered(3, procs) == {"producer", "consumer", "label_length"},
                "the joiner did not claim the remaining consumer")
        lane.release("consumer", "label_length")
        reports = [lane.finish("original run", original), lane.finish("joiner", joiner)]
    finally:
        lane.cleanup(procs)
    report = reports[0]
    require(report["tasks"]["consumer"]["value"] == 42
            and report["tasks"]["label_length"]["value"] == 6
            and set(report["tasks"]["producer"]["named_outputs"]) == {"label", "values"},
            f"wrong named report: {report}")
    attempts, workers = settle(lane, reports, ("producer", "consumer", "label_length"), 2)
    [held] = consumers
    joined = ({"consumer", "label_length"} - {held}).pop()
    require(attempts[joined][0] != attempts["producer"][0]
            and attempts[held][0] == attempts["producer"][0],
            f"the joiner did not decode a slot produced by another worker: {attempts}")
    late_resume(lane, report, workers)
    print(f"Named JSON: the joiner decoded {joined}'s slot produced by the original worker")


def check_group_profile(journey, postgres):
    """Configured shared mode: a new group-selecting profile needs no route."""
    lane = Lane(journey, "shared_group", SCALAR_DAG, postgres)
    lane.configured = True
    group = [{"name": "batch", "scope": "recursive"}]
    lane.placement.write_text(json.dumps({
        "groups": {"batch": {"tasks": ["a", "b", "c", "total"]}},
        "profiles": {"first": {"allow": {"groups": group}}},
    }), encoding="utf-8")
    procs = []
    try:
        original = lane.start(lane.args("run"))
        procs.append(original)
        [held] = lane.wait_entered(1, procs)
        before = lane.attempts()
        # Add a profile only by group selection. No route, pool or task list.
        lane.placement.write_text(json.dumps({
            "expected_revision": 1,
            "groups": {"batch": {"tasks": ["a", "b", "c", "total"]}},
            "profiles": {"first": {"allow": {"groups": group}},
                         "second": {"allow": {"groups": group}}},
        }), encoding="utf-8")
        replacement = lane.start(lane.args("resume"))
        procs.append(replacement)
        lane.wait_entered(3, procs)
        live = lane.attempts()
        slots = {}
        for task, (worker, _, _, revision) in live.items():
            slots[task] = (lane.workers()[worker], revision)
        require(live[held] == before[held] and slots[held] == ("first", 1),
                f"the admitted task changed when the profile was added: {live}")
        new = {slot for task, slot in slots.items() if task != held}
        require(new == {("first", 2), ("second", 2)},
                f"the new group profile did not claim queued work under revision 2: {slots}")
        lane.release("a", "b", "c")
        # The original runner completes its admitted task, then has no
        # accepted worker left and exits incomplete.
        lane.wait_entered(4, [replacement])
        lane.release("total")
        first = lane.finish("original configured run", original, codes=(1,))
        final = lane.finish("replacement", replacement)
    finally:
        lane.cleanup(procs)
    require(final.pop("placement_revision", 2) == 2
            and statuses(final) == dict.fromkeys(("a", "b", "c", "total"), "succeeded")
            and final["tasks"]["total"]["value"] == 42,
            f"wrong configured outcome: {final}")
    require(first.get("placement_revision") == 2 and statuses(first)[held] == "succeeded"
            and statuses(first)["total"] == "pending",
            f"the original runner did not stop after its admitted task: {first}")
    settled = lane.attempts()
    require(settled[held][:2] == before[held][:2] and settled[held][3] == 1
            and all(epoch == 1 for _, epoch, _, _ in settled.values()),
            f"a body was repeated or the original fence changed: {settled}")
    require(lane.entered() == {"a", "b", "c", "total"}, "a body did not run exactly once")
    print(f"Configured shared group profile: {held} completed on its revision-1 fence; the "
          "added profile 'second' claimed queued group work under revision 2 without a route")


LANES = {"scalar": check_scalar, "json": check_json, "named": check_named,
         "group-profile": check_group_profile}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image")
    parser.add_argument("--lane", choices=sorted(LANES), action="append",
                        help="run only this lane (repeatable; default: all)")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-shared-join-") as temporary, ExitStack() as stack:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve() if docker else None)
            install(root, wheel, journey.env)
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "use a shorter TMPDIR")
                backend = f"PostgreSQL {stack.enter_context(journey.server(args.image))}"
            for lane in args.lane or LANES:
                LANES[lane](journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed shared join ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed shared join ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
