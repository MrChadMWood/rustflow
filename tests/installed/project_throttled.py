"""A task its service throttles (HTTP 429 with ``Retry-After``) under a
named limit, from an exact installed wheel.

    python3 -B tests/installed/project_throttled.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey serves a small HTTP
fixture on the loopback interface and writes a project whose target is a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment. The flow ``fetch`` has one task ``orders`` that calls the
fixture and raises ``rflow.local.Throttled`` with the ``Retry-After`` header
of a 429 answer; it is the member of the limit ``vendor``. The flow
``burst`` has one task ``flaky`` with ``retry={"delay_ms": 1, "max_retries":
1}`` under the limit ``flaky-api``. Through the installed ``rflow``:

1. ``rflow project show`` reports each limit's ``on-throttle`` policy with
   its defaults, and the plan creates the limits;
2. the fixture answers the first call of ``orders`` with 429 and
   ``Retry-After: 3``. A ``rflow run --target T fetch`` process starts the
   task, which is throttled: ``rflow inspect`` reports it in ``retry_wait``
   with ``throttles_used`` 1, ``retries_used`` 0 and a wake three seconds
   after the failure by the store's clock, and ``rflow limits show vendor``
   reports the limit paused until that wake by that task. The process is
   still there: it sleeps until the wake;
3. the process is stopped (SIGTERM) during the wait and exits 0, leaving
   the run active. Once the store's clock reaches the wake, the next
   ``rflow run --target T`` finishes the run: the second call is answered
   200, no earlier than three seconds after the first by the fixture's
   clock, and the task succeeded on its second attempt with no retry used;
4. the fixture throttles the next call again. One ``rflow run --target T
   fetch`` process, left alone, works through the wait and exits 0 with its
   run succeeded: it did not exit while the task waited;
5. the fixture answers ``flaky`` with 429 five times (``Retry-After: 0``),
   then 503 once (the body raises ``RetryTask``), then 200. One ``rflow run
   --target T burst`` process finishes the run: seven attempts,
   ``throttles_used`` 5 and ``retries_used`` 1, so the five throttles left
   the task its one retry;
6. with ``vendor`` paused by an operator, ``rflow run --target T fetch``
   starts no body, exits 4 with ``RUN_BLOCKED`` and the resume command, and
   leaves the run active; after ``rflow limits resume`` the next ``rflow
   run --target T`` finishes it.

Every wait polls a condition, bounded by the processes that can make it
true, or waits for a time the store recorded.
"""

import argparse
import http.server
import json
import os
import shutil
import signal
import sys
import tempfile
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey
from project_limits import Invocation

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "named limits",
    "interpreters": "3.14",
    "summary": (
        "a member task that raises `Throttled` waits by its limit's `on-throttle` policy and "
        "the `Retry-After` it was given, counted apart from its own retries, and pauses the "
        "limit until the wake: native engine behaviour in the completion transaction on SQLite "
        "and PostgreSQL, driven through installed `rflow run --target` processes against a "
        "loopback HTTP fixture that answers 429; `rflow run --target T FLOW` works until its "
        "run settles and exits 4 while its limit is paused."
    ),
    "lanes": {"project_throttled": (), "postgres-project_throttled": ("--postgres",)},
}

SCHEMA = "rf_throttled"
DATABASE = "throttled"
RETRY_AFTER_S = 3
PROJECT = """\
version: 1
name: throttled
default-target: shared
targets:
  shared:
    backend: {backend}
limits:
  vendor:
    slots: 2
    tasks: [fetch.orders]
    on-throttle: {{delay_ms: 100, jitter: 0}}
  flaky-api:
    slots: 1
    tasks: [burst.flaky]
    on-throttle: {{delay_ms: 1, backoff: fixed, jitter: 0}}
"""
# Each task is one call of the fixture: a 429 is `Throttled` with the
# header as it came, any other refusal is `RetryTask`.
CALLER = """\
import json
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener

from rflow.local import RetryTask, Throttled, task

URL = {url!r}
OPENER = build_opener(ProxyHandler({{}}))


def call(path):
    try:
        with OPENER.open(URL + path) as reply:
            return json.load(reply)
    except HTTPError as error:
        if error.code == 429:
            raise Throttled(f"{{path}} answered 429",
                            retry_after=error.headers.get("Retry-After")) from None
        raise RetryTask(f"{{path}} answered {{error.code}}") from None


@task{options}
def {name}():
    return call("/{name}")
"""


class Fixture:
    """An HTTP service on the loopback interface. Each path answers from
    its script, one entry a call: ``(status, Retry-After or None)``; past
    the script it answers 200. Every call is recorded with its time."""

    def __init__(self):
        self.scripts = {}
        self.calls = []
        self.lock = threading.Lock()
        fixture = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                with fixture.lock:
                    script = fixture.scripts.get(self.path, [])
                    status, retry_after = script.pop(0) if script else (200, None)
                    fixture.calls.append((self.path, status, time.monotonic()))
                    number = sum(1 for path, _, _ in fixture.calls if path == self.path)
                body = json.dumps({"call": number}).encode()
                self.send_response(status)
                if retry_after is not None:
                    self.send_header("Retry-After", retry_after)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def script(self, path, *answers):
        with self.lock:
            self.scripts[path] = list(answers)

    def seen(self, path):
        """``(status, time)`` of each call of ``path``, in order."""
        with self.lock:
            return [(status, at) for called, status, at in self.calls if called == path]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class Case:
    def __init__(self, journey, postgres, fixture):
        self.journey, self.postgres, self.fixture = journey, postgres, fixture
        self.root = journey.root / "throttled"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.started = []
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            backend = f"{{sqlite: {json.dumps(str(self.root / 'deployment.db'))}}}"
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
        for flow, name, options in (
            ("fetch", "orders", ""),
            ("burst", "flaky", '(retry={"delay_ms": 1, "max_retries": 1})'),
        ):
            (self.project / "flows" / f"{flow}.py").write_text(
                CALLER.format(url=fixture.url, name=name, options=options))

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def json(self, *args):
        return json.loads(self.command(" ".join(str(a) for a in args[:2]), *args))

    def wait(self, what, predicate, *processes):
        """Poll `predicate`; fail once every named process has exited."""
        while True:
            ended = bool(processes) and all(p.process.poll() is not None for p in processes)
            value = predicate()
            if value:
                return value
            require(not ended, f"every process exited before {what}")
            time.sleep(0.05)

    def inspect(self, run):
        return self.json("inspect", "--run-id", run, "--target", "shared")

    def limit(self, name):
        return self.json("limits", "show", name, "--target", "shared")["limit"]

    def attempts(self, run, task):
        report = self.json("inspect", "--run-id", run, "--attempts", "--target", "shared")
        (invocation,) = [row for row in report["invocations"] if row["task"] == task]
        return invocation["attempts"]


def finished(invocation, code=0):
    """The ``exited`` event and stderr of a process that ended with ``code``."""
    returned, lines, stderr = invocation.finish()
    require(returned == code, f"{invocation.name}: exit {returned}\n{lines}\n{stderr}")
    (exited,) = [line for line in lines if line.get("event") == "exited"]
    return exited, stderr


def started_run(invocation):
    """The run a ``rflow run --target T FLOW`` process reported starting,
    read while the process still runs."""
    while True:
        invocation.output.flush()
        text = Path(invocation.output.name).read_text(encoding="utf-8", errors="replace")
        for line in text.splitlines():
            if line.startswith("{") and line.endswith("}"):
                found = json.loads(line)
                if found.get("action") == "started":
                    return found["run"]
        require(invocation.process.poll() is None,
                f"{invocation.name} exited before it reported its run: {text}")
        time.sleep(0.05)


def define(case):
    # 1. The policy resolves over its defaults; the plan creates the limits.
    shown = case.json("project", "show", "--json")["settings"]["limits"]
    require({field: (leaf["value"], leaf["origin"])
             for field, leaf in shown["vendor"]["on-throttle"].items()}
            == {"max_retries": (20, "default"), "delay_ms": (100, "explicit"),
                "backoff": ("exponential", "default"), "max_delay_ms": (3600000, "default"),
                "jitter": (0.0, "explicit")}, f"project show: {shown['vendor']}")
    case.command("deploy init", "deploy", "init", "--target", "shared")
    plan = case.root / "plan.json"
    text = case.command("project plan", "project", "plan", "--out", plan)
    require("create limit vendor" in text and "create limit flaky-api" in text,
            f"plan: {text}")
    case.command("project apply", "project", "apply", plan)
    text = case.command("project plan", "project", "plan", "--out", plan)
    require("0 changes" in text, f"the applied policy plans a change: {text}")
    limit = case.limit("vendor")
    require((limit["on_throttle"]["max_retries"], limit["on_throttle"]["delay_ms"],
             limit["on_throttle"]["backoff"], limit["paused"])
            == (20, 100, "exponential", False), f"limits show: {limit}")


def throttled_and_stopped(case):
    # 2. The first call is throttled: the task waits, and so does the process.
    case.fixture.script("/orders", (429, str(RETRY_AFTER_S)))
    process = Invocation(case, "fetch-1", "fetch")
    run = started_run(process)

    def waiting():
        task = case.inspect(run)["tasks"]["orders"]
        return task if task["state"] == "retry_wait" else None

    task = case.wait("the throttled task waits", waiting, process)
    throttle = task.get("throttled") or {}
    wake = throttle.get("wake_at_ms")
    require((task["attempts"], task["retries_used"], task.get("throttles_used"),
             task.get("failure_class"), throttle.get("attempt"),
             throttle.get("retry_after_ms")) == (1, 0, 1, "throttled", 1, RETRY_AFTER_S * 1000)
            and wake == throttle["at_ms"] + RETRY_AFTER_S * 1000 == task["eligible_at_ms"]
            and "/orders answered 429" in task.get("failure_message", ""),
            f"inspect of the throttled task: {task}")
    limit = case.limit("vendor")
    require(limit["paused_until_ms"] in (wake, None)
            and (limit["paused"], limit["pause"] and limit["pause"]["throttled"])
            in ((True, {"run": run, "task": "orders"}), (False, None))
            and (limit["paused"] or limit["now_ms"] >= wake),
            f"limits show while the task waits: {limit} (wake {wake})")
    require(limit["running"] == 0, f"the waiting task kept its slot: {limit}")
    # 3. Stopped during the wait, the process leaves the run active.
    still_waiting = process.process.poll() is None
    process.process.send_signal(signal.SIGTERM)
    exited, _ = finished(process)
    report = case.inspect(run)
    if report["tasks"]["orders"]["state"] == "retry_wait":
        require(still_waiting and exited["exit"] == "drained" and report["state"] == "active"
                and exited["runs"]["active"] == 1,
                f"a process stopped during the wait: {exited} {report}")
    # The next invocation finishes it once the store's clock reaches the wake.
    case.wait("the store's clock reaches the wake",
              lambda: case.limit("vendor")["now_ms"] >= wake)
    exited, _ = finished(Invocation(case, "drain-1"))
    report = case.inspect(run)
    task = report["tasks"]["orders"]
    require((report["state"], task["state"], task["attempts"], task["retries_used"],
             task["throttles_used"], task["value"])
            == ("succeeded", "succeeded", 2, 0, 1, {"call": 2}),
            f"the run after the wait: {report}")
    (first, at), (second, again) = case.fixture.seen("/orders")
    require((first, second) == (429, 200) and again - at >= RETRY_AFTER_S,
            f"the second call came {again - at:.3f} s after the 429")
    second_attempt = case.attempts(run, "orders")[-1]
    require(second_attempt["started_at_ms"] >= wake,
            f"the second attempt started before the wake {wake}: {second_attempt}")
    require(not case.limit("vendor")["paused"], "the pause outlived its wake")


def waits_through(case):
    # 4. Left alone, one process works through the wait until its run settles.
    case.fixture.script("/orders", (429, str(RETRY_AFTER_S)))
    before = len(case.fixture.seen("/orders"))
    process = Invocation(case, "fetch-2", "fetch")
    exited, stderr = finished(process)
    run = exited["runs"]["started"]
    report = case.inspect(run)
    task = report["tasks"]["orders"]
    require((report["state"], task["state"], task["attempts"], task["retries_used"],
             task["throttles_used"]) == ("succeeded", "succeeded", 2, 0, 1)
            and exited["runs"]["succeeded"] == 1 and exited["claimed"] == 2,
            f"one process through a throttle wait: {exited} {report}\n{stderr}")
    (first, at), (second, again) = case.fixture.seen("/orders")[before:]
    require((first, second) == (429, 200) and again - at >= RETRY_AFTER_S,
            f"the second call came {again - at:.3f} s after the 429")


def keeps_its_retry(case):
    # 5. Five throttles, then the task's one retry, then success.
    case.fixture.script("/flaky", *[(429, "0")] * 5, (503, None))
    exited, stderr = finished(Invocation(case, "burst", "burst"))
    run = exited["runs"]["started"]
    report = case.inspect(run)
    task = report["tasks"]["flaky"]
    require((report["state"], task["state"], task["attempts"], task["retries_used"],
             task["throttles_used"], task["value"])
            == ("succeeded", "succeeded", 7, 1, 5, {"call": 7}),
            f"five throttles and one retry: {report}\n{stderr}")
    require([status for status, _ in case.fixture.seen("/flaky")] == [429] * 5 + [503, 200],
            f"calls: {case.fixture.seen('/flaky')}")
    classes = [attempt.get("failure_class") for attempt in case.attempts(run, "flaky")]
    require(classes == ["throttled"] * 5 + ["retryable", None], f"attempts: {classes}")


def paused(case):
    # 6. An operator's pause: the run is blocked, not finished, and exit 4.
    before = len(case.fixture.seen("/orders"))
    case.command("limits pause", "limits", "pause", "vendor", "--reason", "quota spent",
                 "--target", "shared")
    process = Invocation(case, "fetch-paused", "fetch")
    exited, stderr = finished(process, code=4)
    run = exited["runs"]["started"]
    require("RUN_BLOCKED" in stderr and f"run {run} is still active" in stderr
            and "rflow limits resume vendor --target shared" in stderr
            and exited["runs"]["waiting"] == {"run": run, "paused": ["vendor"], "held": []}
            and exited["exit"] == "idle" and exited["runs"]["active"] == 1,
            f"a run whose limit is paused: {exited}\n{stderr}")
    report = case.inspect(run)
    require(report["state"] == "active"
            and report["tasks"]["orders"]["waiting_on"]["reason"] == "paused"
            and len(case.fixture.seen("/orders")) == before,
            f"a paused limit: {report}")
    case.command("limits resume", "limits", "resume", "vendor", "--target", "shared")
    finished(Invocation(case, "drain-2"))
    report = case.inspect(run)
    require((report["state"], report["tasks"]["orders"]["attempts"]) == ("succeeded", 1),
            f"the run after the resume: {report}")


def run(journey, postgres):
    fixture = Fixture()
    case = Case(journey, postgres, fixture)
    try:
        define(case)
        throttled_and_stopped(case)
        waits_through(case)
        keeps_its_retry(case)
        paused(case)
    finally:
        for invocation in case.started:
            if invocation.process.poll() is None:
                os.killpg(invocation.process.pid, 9)
                invocation.process.wait()
        fixture.close()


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
        with tempfile.TemporaryDirectory(prefix="rf-thr-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                run(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed project throttled ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project throttled ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
