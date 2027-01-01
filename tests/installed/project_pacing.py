"""Two tasks that pace their own calls of one service under a named limit
(``rflow.local.limit``), from an exact installed wheel.

    python3 -B tests/installed/project_pacing.py WHEEL [--postgres]

Two fresh venvs each install only the wheel: one for each worker process.
The journey serves a small HTTP fixture on the loopback interface that
records when each call arrived, and writes a project whose target is a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment. The limit ``youtube`` (``slots: 1``, ``rate: 1/1s``) has two
members: the evaluator task of the sensor ``playlists.watch`` and the task
``fetch`` of the flow ``tracks``. Each calls ``limit("youtube")`` and then the
fixture, twenty times. Through the installed ``rflow``:

1. ``rflow project plan`` refuses a ``limit("youtube")`` call no run could
   make, before anything runs: with ``LIMIT_SHARED`` while the limit has
   ``slots: 2`` and with ``LIMIT_NOT_HELD`` while ``tracks.fetch`` is not a
   member. The project as written is planned and applied;
2. two worker processes, one from each venv, start together: ``rflow run
   --target shared tracks`` and ``rflow run --target shared``. The sensor is
   due, so one of them starts its evaluation; the two tasks then hold the
   limit one after the other. The fixture received forty calls, the twenty
   of one task and then the twenty of the other, and every call arrived at
   least the interval, less 1 ms, after the call before it left: each task
   sends the monotonic time at which ``limit`` let the call go (the instant
   the task's pacer took for the unit, so a pause of the task between
   ``limit`` returning and reading the clock cannot shorten a gap), and the
   fixture compares it with the next arrival on the same clock (the arrivals
   themselves, which also carry each request's own latency, are printed).
   That holds across the hand-over from one task, process and venv to the
   other. ``rflow inspect`` reports ``limits.youtube.units`` 20 for each
   task, on its one attempt. No file whose name contains ``lock`` appeared
   under the journey's directory;
3. the sensor is paused, and two more flows are run one at a time, each
   once and then three counted times: ``paced`` whose task calls
   ``limit("quota")`` five times
   (``rate: 20/1s``), and ``plain`` whose task is the same but sleeps the
   interval itself and never calls ``limit``. Every run commits the same
   number of transactions that change the store: pacing adds none. On
   PostgreSQL the count is read from the server's write-ahead log
   (``pg_walinspect``): the committed transactions that inserted, updated
   or deleted a row, with autovacuum off; on SQLite it is the commit
   frames appended to the write-ahead log, which the journey keeps from
   being reset by holding a read transaction open.

Every wait polls a condition, bounded by the processes that can make it
true.
"""

import argparse
import http.server
import json
import os
import shutil
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import parse_qs, quote, urlsplit

from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "named limits",
    "interpreters": "3.14",
    "summary": (
        "a member of a limit with `slots: 1` paces its own calls with `rflow.local.limit`: "
        "the wait is in the task's process, the worker's reply carries the units spent and "
        "the completion transaction moves the limit's stored time, so two tasks in two "
        "installed worker processes are spaced across the hand-over, on SQLite and "
        "PostgreSQL, against a loopback HTTP fixture that records arrivals; the pacing "
        "itself is plain SDK code on the monotonic clock, and no lock file or extra store "
        "commit is made."
    ),
    "lanes": {"project_pacing": (), "postgres-project_pacing": ("--postgres",)},
}

SCHEMA = "rf_pacing"
DATABASE = "pacing"
SENSOR = "playlists.watch"
CALLS = 20
INTERVAL_NS = 1_000_000_000
TOLERANCE_NS = 1_000_000
COUNTED_RUNS = 3
PROJECT = """\
version: 1
name: pacing
default-target: shared
targets:
  shared:
    backend: {backend}
limits:
  youtube:
    slots: {slots}
    rate: 1/1s
    tasks: [{members}]
  quota:
    slots: 1
    rate: 20/1s
    tasks: [paced.page]
  quota-plain:
    slots: 1
    rate: 20/1s
    tasks: [plain.page]
"""
MEMBERS = "playlists.watch.watch, tracks.fetch"
# One call of the service after each `limit`: the request carries the
# monotonic time at which `limit` let it go, read from the task's own pacer
# (a private attribute of the SDK): a clock read after `limit` returned
# would add any pause of the task in between, and a gap measured from it
# could fall short of the interval though the pacing held it.
CALLER = """\
import socket
from http.client import HTTPConnection

import rflow.local
from rflow.local import Evaluation, limit, sensor, task

ADDRESS = {address!r}


def calls(who):
    # One connection, made and used once before the first call, so that
    # a call's arrival carries as little of its own latency as it can.
    service = HTTPConnection(*ADDRESS)
    service.connect()
    service.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    service.request("GET", "/ready")
    service.getresponse().read()
    for call in range({calls}):
        limit("youtube")
        left = rflow.local._HELD_LIMITS["youtube"].last
        service.request("GET", f"/{{who}}?call={{call}}&left={{left}}")
        service.getresponse().read()
    service.close()
    return {calls}


"""
WATCH = CALLER + """\
@sensor(every="1w")
def watch(cursor):
    calls("watch")
    return Evaluation([], cursor=(cursor or 0) + 1)
"""
FETCH = CALLER + """\
@task
def fetch():
    return calls("fetch")
"""
PACED = """\
from rflow.local import limit, task


@task
def page():
    for _ in range(5):
        limit("quota")
    return 5
"""
PLAIN = """\
import time

from rflow.local import task


@task
def page():
    for call in range(5):
        if call:
            time.sleep(0.05)
    return 5
"""


class Fixture:
    """An HTTP service on the loopback interface that records, for each
    call, who made it, when it arrived and when its caller says ``limit``
    let it go: both on the host's monotonic clock."""

    def __init__(self):
        self.calls = []
        self.lock = threading.Lock()
        fixture = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                arrived = time.monotonic_ns()
                url = urlsplit(self.path)
                query = parse_qs(url.query)
                if query:
                    with fixture.lock:
                        fixture.calls.append({
                            "who": url.path.lstrip("/"), "call": int(query["call"][0]),
                            "left": int(query["left"][0]), "arrived": arrived,
                        })
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.address = self.server.server_address[:2]
        # The journey's own thread must not keep the interpreter from the
        # thread that records an arrival: the default is up to 5 ms.
        sys.setswitchinterval(1e-4)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def seen(self):
        with self.lock:
            return sorted(self.calls, key=lambda call: call["arrived"])

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class Worker:
    """One ``rflow run --target shared`` process of one venv."""

    def __init__(self, case, journey, name, *args):
        directory = case.root / "workers" / name
        directory.mkdir(parents=True)
        self.name = name
        self.output = (directory / "stdout").open("w+b")
        self.errors = (directory / "stderr").open("w+b")
        self.process = subprocess.Popen(
            [journey.flow, "run", "--target", "shared", *args],
            cwd=case.project, env=journey.env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=self.errors, start_new_session=True,
        )
        case.started.append(self)

    def finish(self, code=0):
        """The JSON lines of the process, once it exited with ``code``."""
        returned = self.process.wait()
        self.output.seek(0)
        self.errors.seek(0)
        stdout = self.output.read().decode("utf-8", errors="replace")
        stderr = self.errors.read().decode("utf-8", errors="replace")
        require(returned == code, f"{self.name}: exit {returned}\n{stdout}\n{stderr}")
        return [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]


class Case:
    def __init__(self, journey, second, postgres, fixture):
        self.journey, self.second, self.postgres, self.fixture = (
            journey, second, postgres, fixture)
        self.root = journey.root / "pacing"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.started = []
        self.database = self.root / "deployment.db"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.backend = f"{{sqlite: {json.dumps(str(self.database))}}}"
        self.config = self.project / "rflow_project.yml"
        self.write()
        for name, text in (("playlists", WATCH), ("tracks", FETCH)):
            (self.project / "flows" / f"{name}.py").write_text(
                text.format(address=fixture.address, calls=CALLS))
        (self.project / "flows" / "paced.py").write_text(PACED)
        (self.project / "flows" / "plain.py").write_text(PLAIN)

    def write(self, slots=1, members=MEMBERS):
        self.config.write_text(
            PROJECT.format(backend=self.backend, slots=slots, members=members))

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def json(self, *args):
        return json.loads(self.command(" ".join(str(a) for a in args[:2]), *args))

    def inspect(self, run):
        return self.json("inspect", "--run-id", run, "--target", "shared")

    def sensor(self):
        return self.json("sensors", "show", SENSOR, "--target", "shared")

    def mark(self):
        """A position in the store's record of its commits."""
        if self.postgres:
            return self.journey.sql(DATABASE, "SELECT pg_current_wal_flush_lsn()").strip()
        wal = Path(f"{self.database}-wal")
        data = wal.read_bytes() if wal.exists() else b""
        if len(data) < 32:
            return 0, None
        _, _, page, _, *salts = struct.unpack(">6I", data[:24])
        count, offset = 0, 32
        while offset + 24 + page <= len(data):
            _, size, *found = struct.unpack(">4I", data[offset:offset + 16])
            if found != salts:
                break
            # The last frame of a transaction records the database size.
            count += size != 0
            offset += 24 + page
        return count, salts

    def commits_since(self, mark):
        """How many transactions that changed the store committed since
        ``mark``. On PostgreSQL they are read from the server's write-ahead
        log: the committed transactions that inserted, updated or deleted
        a row. One that only locked rows, as a claim that finds nothing
        does, changed nothing and is not counted. On SQLite they are the
        commit frames appended to the write-ahead log."""
        if self.postgres:
            records = (f"pg_get_wal_records_info('{mark}', pg_current_wal_flush_lsn()) "
                       "WHERE xid <> 0 AND ")
            return int(self.journey.sql(DATABASE, f"""
                SELECT count(*) FROM (
                    SELECT xid FROM {records} (
                        (resource_manager = 'Heap'
                         AND record_type ~ '^(INSERT|UPDATE|HOT_UPDATE|DELETE)')
                        OR (resource_manager = 'Heap2' AND record_type ~ '^MULTI_INSERT'))
                    INTERSECT
                    SELECT xid FROM {records}
                        resource_manager = 'Transaction' AND record_type ~ '^COMMIT'
                ) AS changed""").strip())
        (before, sequence), (after, same) = mark, self.mark()
        require(sequence in (None, same),
                "the write-ahead log was reset while its commits were counted")
        return after - before


def lock_files(root):
    """Every path under the journey's directory whose name contains
    ``lock``, apart from the venvs and the PostgreSQL socket directory
    (the server's own socket lock)."""
    found = set()
    for directory, names, files in os.walk(root):
        names[:] = [name for name in names if name not in ("venv", "sock")]
        found.update(str(Path(directory, name)) for name in (*names, *files)
                     if "lock" in name.lower())
    return found


def refused(case):
    # 1. A call no run could make is refused when the project is planned.
    plan = case.root / "plan.json"
    case.write(slots=2)
    case.command("plan shared", "project", "plan", "--out", plan, code=2,
                 error="LIMIT_SHARED: limit('youtube') is called here")
    case.write(members="playlists.watch.watch")
    case.command("plan not held", "project", "plan", "--out", plan, code=2,
                 error="LIMIT_NOT_HELD: limit('youtube') is called here, but no task of "
                       "flows/tracks.py is a member of limits.youtube")
    require(not plan.exists(), "a refused plan was written")
    case.write()
    case.command("deploy init", "deploy", "init", "--target", "shared")
    text = case.command("project plan", "project", "plan", "--out", plan)
    require("create limit youtube" in text, f"plan: {text}")
    case.command("project apply", "project", "apply", plan)


def paced(case):
    # 2. Two workers, two members, one limit: forty calls a second apart.
    before = lock_files(case.journey.root)
    first = Worker(case, case.journey, "first", "tracks")
    second = Worker(case, case.second, "second")
    workers = [first, second]

    def done():
        return case.sensor()["sensor"]["revision"] == 1 and first.process.poll() is not None

    # A worker with nothing it may start exits; while a task is still to
    # run, the second venv always has a worker.
    while not done():
        if second.process.poll() is not None:
            second.finish()
            second = Worker(case, case.second, f"second-{len(workers)}")
            workers.append(second)
        time.sleep(0.05)
    (exited,) = [line for line in first.finish() if line.get("event") == "exited"]
    second.finish()
    run = exited["runs"]["started"]
    calls = case.fixture.seen()
    require(len(calls) == 2 * CALLS, f"{len(calls)} calls reached the fixture")
    order = [call["who"] for call in calls]
    require(order in (["watch"] * CALLS + ["fetch"] * CALLS,
                      ["fetch"] * CALLS + ["watch"] * CALLS)
            and [call["call"] for call in calls] == [*range(CALLS)] * 2,
            f"the two holders' calls are not one task's and then the other's: {order}")
    spaced = [later["arrived"] - earlier["left"] for earlier, later in zip(calls, calls[1:])]
    arrivals = [later["arrived"] - earlier["arrived"] for earlier, later in zip(calls, calls[1:])]
    print("gaps between arrivals in ms:",
          [round(gap / 1e6, 3) for gap in arrivals], flush=True)
    require(min(spaced) >= INTERVAL_NS - TOLERANCE_NS,
            f"a call arrived {min(spaced) / 1e6:.3f} ms after the call before it left "
            f"(call {spaced.index(min(spaced)) + 1}); gaps in ms: "
            f"{[round(gap / 1e6, 3) for gap in spaced]}")
    report = case.inspect(run)
    fetch = report["tasks"]["fetch"]
    require((report["state"], fetch["state"], fetch["attempts"], fetch["value"],
             fetch["limits"]["youtube"]["units"]) == ("succeeded", "succeeded", 1, CALLS, CALLS)
            and fetch["limits"]["youtube"]["waited_ms"] > 0,
            f"the fetch run: {report}")
    shown = case.sensor()
    require(shown["sensor"]["cursor"] == "1", f"the sensor: {shown}")
    watch = case.inspect(f"{SENSOR}:eval-1")["tasks"]["watch"]
    require((watch["state"], watch["attempts"], watch["limits"]["youtube"]["units"])
            == ("succeeded", 1, CALLS), f"the evaluation: {watch}")
    limit = case.json("limits", "show", "youtube", "--target", "shared")["limit"]
    require((limit["running"], limit["waiting"]) == (0, 0), f"limits show: {limit}")
    appeared = lock_files(case.journey.root) - before
    require(not appeared, f"lock files appeared: {sorted(appeared)}")
    return min(spaced), min(arrivals), order[0]


def counted(case):
    # 3. Pacing commits nothing: a run whose task calls `limit` commits as
    # many write transactions as the same run without the calls.
    case.command("sensors pause", "sensors", "pause", SENSOR, "--target", "shared")
    pin = None
    if case.postgres:
        # No background vacuum or analyze writes meanwhile.
        case.journey.sql("postgres", "ALTER SYSTEM SET autovacuum = off")
        case.journey.sql("postgres", "SELECT pg_reload_conf()")
        case.journey.sql(DATABASE, "CREATE EXTENSION pg_walinspect")
    else:
        # A reader that began before the next write keeps the write-ahead
        # log from being checkpointed and reset while it is counted.
        pin = sqlite3.connect(case.database, isolation_level=None)
        pin.execute("BEGIN")
        pin.execute("SELECT count(*) FROM sqlite_master").fetchall()
    try:
        counts = {"paced": [], "plain": []}
        # The first run of each flow is not counted: it may record what a
        # deployment records once.
        for turn in range(COUNTED_RUNS + 1):
            for flow in counts:
                mark = case.mark()
                worker = Worker(case, case.journey, f"{flow}-{turn}", flow)
                (exited,) = [line for line in worker.finish() if line.get("event") == "exited"]
                if turn:
                    counts[flow].append(case.commits_since(mark))
                report = case.inspect(exited["runs"]["started"])
                page = report["tasks"]["page"]
                require((report["state"], page["attempts"], page["value"]) == ("succeeded", 1, 5)
                        and page.get("limits") == (
                            {"quota": {"units": 5, "waited_ms": page["limits"]["quota"]["waited_ms"]}}
                            if flow == "paced" else None),
                        f"the {flow} run: {report}")
    finally:
        if pin is not None:
            pin.close()
    require(len({*counts["paced"], *counts["plain"]}) == 1 and counts["paced"][0] > 0,
            f"write transactions of each run: {counts}")
    return counts["paced"][0]


def run(journey, second, postgres):
    fixture = Fixture()
    case = Case(journey, second, postgres, fixture)
    try:
        refused(case)
        spaced, arrivals, first = paced(case)
        commits = counted(case)
    finally:
        for worker in case.started:
            if worker.process.poll() is None:
                os.killpg(worker.process.pid, 9)
                worker.process.wait()
        fixture.close()
    return (f"{first} first; least time from one call leaving to the next arriving "
            f"{spaced / 1e6:.3f} ms; least gap between arrivals {arrivals / 1e6:.3f} ms; "
            f"{commits} write transactions a run with or without limit()")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pace-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            # The second worker's own installation.
            (root / "second").mkdir()
            second = Journey(root / "second", None)
            second.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                measured = run(journey, second, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed project pacing ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project pacing ({backend}): {wheel} ({measured})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
