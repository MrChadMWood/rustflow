"""Authored checkpoint deferral on the execution engine, from an exact wheel.

    python3 -B tests/installed/engine_deferral.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. Each case writes one Python (or YAML)
DAG whose root declares ``deferral="checkpoint_v1"`` and runs it with the
installed ``rflow`` on a fresh SQLite database or (``--postgres``) a fresh
database of a disposable socket-only PostgreSQL 16 server:

- ``wait``: the first segment returns ``defer(delay_ms=, checkpoint=)``;
  ``rflow run`` waits for the wake and calls the body again with the exact
  checkpoint bytes; the continuation starts no earlier than the wake, the
  dependent receives its value, and each segment ran once;
- ``again``: a continuation may defer again; the third dispatch receives the
  second checkpoint;
- ``stopped``: the run command is killed while the root waits; ``rflow
  inspect`` reports ``deferred`` with the wake as ``eligible_at_ms`` (never
  the checkpoint bytes), and ``rflow resume`` finishes the run from the
  committed checkpoint, no earlier than the wake; a further resume changes
  nothing;
- ``reentry``: the engine is SIGKILLed inside the continuation of a root
  declaring ``loss_policy="retry_safe"``; ``rflow resume`` expires the lost
  epoch 2 and re-enters the same checkpoint on epoch 3, accepted once;
- ``hold``: the same loss without the declaration leaves the root held for
  an operator (``rflow recovery list``) and runs nothing again;
- ``first``: a lost first segment has no committed checkpoint and stays held
  even under ``retry_safe``;
- ``restore`` (SQLite): a deployment whose root waits is deactivated,
  copied with ``rflow restore copy`` and validated; the inactive copy
  refuses resume; activated under a new incarnation, its resume re-enters
  the retained checkpoint once and runs the dependent, and the source stays
  inactive;
- ``yaml``: the YAML declaration ``deferral: checkpoint_v1`` defers and
  continues the same way.

Every wait polls a condition bounded by the process that can make it true.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path

from local_preview import ROOT, require
from postgres_preview import Journey

CHECKPOINT = b'{"cursor":7}'
DELAY_MS = 1500
PRELUDE = """\
from pathlib import Path
from time import sleep
from rflow.local import defer, task


def mark(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")


def lose():
    # Held until the journey has killed the engine; no time budget of its own.
    Path("lost.marker").write_bytes(b"")
    while not Path("release").is_file():
        sleep(0.01)
    mark("late_return")
"""
DAG = PRELUDE + """

@task(deferral="checkpoint_v1"OPTION)
def poll(*, checkpoint):
    if checkpoint is None:
        mark("first")
        FIRST
        return defer(delay_ms=DELAY, checkpoint=CHECKPOINT)
    assert checkpoint == CHECKPOINT, checkpoint
    mark("continuation")
    CONTINUATION
    return 42


@task(inputs={"value": "poll"})
def downstream(value):
    mark("downstream")
    return value + 1
"""
# The first continuation is lost inside its body; a re-entry completes.
LOSE_ONCE = """if not Path("lost.marker").exists():
        lose()"""
AGAIN = PRELUDE + """

@task(deferral="checkpoint_v1")
def poll(*, checkpoint):
    mark("dispatch")
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=b"one")
    if checkpoint == b"one":
        return defer(delay_ms=1, checkpoint=b"two")
    assert checkpoint == b"two", checkpoint
    return 3
"""
YAML = """\
schema_version: 1
dag_id: checkpoint
producers:
  poll:
    callable: tasks.poll
    deferral: checkpoint_v1
  downstream:
    callable: tasks.downstream
    inputs:
      value: {task: poll, output: result}
"""
YAML_TASKS = f"""\
from rflow.local import defer


def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms={DELAY_MS}, checkpoint={CHECKPOINT!r})
    assert checkpoint == {CHECKPOINT!r}
    return 42


def downstream(value):
    return value + 1
"""


def dag(option="", first="pass", continuation="pass", delay=DELAY_MS):
    return (DAG.replace("OPTION", option).replace("FIRST", first)
            .replace("CONTINUATION", continuation).replace("DELAY", str(delay))
            .replace("CHECKPOINT", repr(CHECKPOINT)))


def now_ms():
    return time.time_ns() // 1_000_000


class Case:
    def __init__(self, journey, postgres, name, source, *, yaml=None):
        self.journey, self.name = journey, name
        self.cwd = journey.root / name
        self.cwd.mkdir()
        if yaml is None:
            self.source = self.cwd / "dag.py"
            self.source_args = [self.source]
        else:
            self.source = self.cwd / "tasks.py"
            (self.cwd / "dag.yaml").write_text(yaml, encoding="utf-8")
            self.source_args = [self.source, "--yaml", self.cwd / "dag.yaml"]
        self.source.write_text(source, encoding="utf-8")
        if postgres:
            database = f"defer_{name}"
            journey.sql("postgres", f"CREATE DATABASE {database}")
            self.target, self.env = ["--postgres"], journey.flow_env(database)
        else:
            self.target, self.env = ["--db", self.cwd / "run.sqlite"], journey.env

    def args(self, verb, *extra):
        if verb == "inspect":
            return [self.journey.flow, verb, *self.target, *extra]
        return [self.journey.flow, verb, *self.source_args, *self.target, "--workers", "1",
                *extra]

    def call(self, verb, *extra, code=0):
        stdout = self.journey.command(f"{self.name}: {verb}", self.args(verb, *extra),
                                      cwd=self.cwd, env=self.env, code=code)
        return json.loads(stdout)

    def tasks(self, verb="inspect", code=0):
        return self.call(verb, code=code)["tasks"]

    def state(self, task="poll"):
        """The task's state, or None before the run's store exists."""
        result = subprocess.run(self.args("inspect"), cwd=self.cwd, env=self.env,
                                capture_output=True, check=False)
        if result.returncode != 0:
            return None
        return json.loads(result.stdout)["tasks"].get(task, {}).get("state")

    def attempts(self, task="poll"):
        """The task's attempts in epoch order: (epoch, state, started_at_ms)."""
        value = self.call("inspect", "--attempts")
        rows = [attempt for row in value["invocations"] if row["task"] == task
                for attempt in row["attempts"]]
        return sorted((row["epoch"], row["state"], row["started_at_ms"], row["id"])
                      for row in rows)

    def effects(self):
        return {path.stem: path.read_bytes().count(b"once\n")
                for path in sorted(self.cwd.glob("*.effect"))}

    def start(self, verb="run"):
        log = (self.cwd / f"{verb}.stderr").open("wb")
        return subprocess.Popen(self.args(verb), cwd=self.cwd, env=self.env,
                                stdout=subprocess.DEVNULL, stderr=log)

    def wait(self, what, predicate, process):
        """Poll `predicate` while `process` runs; fail once it has exited."""
        while True:
            value = predicate()
            if value:
                return value
            require(process.poll() is None,
                    f"{self.name}: the command exited ({process.returncode}) before {what}")
            time.sleep(0.05)

    def kill_engine(self, cli):
        """SIGKILL only this CLI's native engine, never its live body."""
        children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
        pids = children.read_text().split()
        require(len(pids) == 1, f"{self.name}: expected one engine child of rflow: {pids}")
        pid = int(pids[0])
        fd = os.pidfd_open(pid)
        try:
            exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
            require(exe.name == "flow-local"
                    and exe.is_relative_to(self.journey.flow.parents[1]),
                    "refusing to signal a process outside the installed engine")
            require(children.read_text().split() == pids, "the engine child changed")
            signal.pidfd_send_signal(fd, signal.SIGKILL)
        finally:
            os.close(fd)
        require(cli.wait() == 137, f"{self.name}: the engine did not die by SIGKILL")

    def lose(self):
        """Kill the run's engine while a body waits in `lose()`, then release
        the orphaned body and wait for it to return."""
        cli = self.start()
        try:
            self.wait("the body to wait", (self.cwd / "lost.marker").exists, cli)
            self.kill_engine(cli)
        finally:
            (self.cwd / "release").touch()
            if cli.poll() is None:
                cli.kill()
            cli.wait()
        while not (self.cwd / "late_return.effect").exists():  # the body returns once released
            time.sleep(0.01)


def check_wait(journey, postgres):
    case = Case(journey, postgres, "wait", dag())
    report = case.call("run")
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "succeeded"
            and tasks["poll"]["value"] == 42 and tasks["downstream"]["value"] == 43,
            f"wait: {report}")
    (first, deferred, started, _), (second, done, resumed, _) = case.attempts()
    require((first, deferred, second, done) == (1, "deferred", 2, "succeeded"),
            f"wait: attempts {case.attempts()}")
    require(resumed >= started + DELAY_MS, f"wait: the continuation started before its wake")
    require(case.effects() == {"continuation": 1, "downstream": 1, "first": 1},
            f"wait: effects {case.effects()}")
    require(case.call("resume")["tasks"] == tasks, "wait: a settled resume changed the run")
    require(case.effects() == {"continuation": 1, "downstream": 1, "first": 1},
            "wait: a settled resume ran a body")


def check_again(journey, postgres):
    case = Case(journey, postgres, "again", AGAIN)
    tasks = case.tasks("run")
    require(tasks["poll"]["value"] == 3, f"again: {tasks}")
    require([row[:2] for row in case.attempts()]
            == [(1, "deferred"), (2, "deferred"), (3, "succeeded")],
            f"again: attempts {case.attempts()}")
    require(case.effects() == {"dispatch": 3}, f"again: effects {case.effects()}")


def check_stopped(journey, postgres):
    # Long enough that the journey stops the command while the root waits;
    # the resume then sleeps until the wake.
    delay = 4000
    case = Case(journey, postgres, "stopped", dag(delay=delay))
    cli = case.start()
    try:
        case.wait("the deferral", lambda: case.state() == "deferred", cli)
        case.kill_engine(cli)
    finally:
        if cli.poll() is None:
            cli.kill()
        cli.wait()
    report = case.call("inspect")
    poll = report["tasks"]["poll"]
    [(epoch, state, started, _)] = case.attempts()
    require(report["state"] == "active" and poll["state"] == "deferred"
            and (epoch, state) == (1, "deferred")
            and started + delay <= poll["eligible_at_ms"], f"stopped: inspect {report}")
    shown = json.dumps(report)
    require(CHECKPOINT.decode() not in shown and CHECKPOINT.hex() not in shown,
            "stopped: the report shows the checkpoint")
    require(report["tasks"]["downstream"]["state"] == "waiting", f"stopped: {report}")
    eligible = poll["eligible_at_ms"]
    tasks = case.tasks("resume")
    require(tasks["poll"]["value"] == 42 and tasks["downstream"]["value"] == 43,
            f"stopped: resume {tasks}")
    (_, _, _, _), (second, done, resumed, _) = case.attempts()
    require((second, done) == (2, "succeeded") and resumed >= eligible,
            f"stopped: the continuation {case.attempts()} ran before {eligible}")
    require(case.tasks("resume") == tasks, "stopped: a further resume changed the run")
    require(case.effects() == {"continuation": 1, "downstream": 1, "first": 1},
            f"stopped: effects {case.effects()}")


def check_reentry(journey, postgres):
    case = Case(journey, postgres, "reentry", dag(', loss_policy="retry_safe"', delay=1,
                                                  continuation=LOSE_ONCE))
    case.lose()
    first, lost = case.attempts()
    require(first[:2] == (1, "deferred") and lost[:2] == (2, "running"),
            f"reentry: before resume {case.attempts()}")
    # The resume waits out the lost lease, expires epoch 2 and re-enters.
    tasks = case.tasks("resume")
    require(tasks["poll"]["value"] == 42 and tasks["downstream"]["value"] == 43,
            f"reentry: resume {tasks}")
    again, expired, reentered = case.attempts()
    require(again == first and expired[:2] == (2, "expired") and expired[3] == lost[3]
            and reentered[:2] == (3, "succeeded") and reentered[3] not in (first[3], lost[3]),
            f"reentry: attempts {case.attempts()}")
    require(case.effects() == {"continuation": 2, "downstream": 1, "first": 1,
                               "late_return": 1}, f"reentry: effects {case.effects()}")
    require(case.tasks("resume") == tasks, "reentry: a further resume changed the run")


def check_hold(journey, postgres):
    case = Case(journey, postgres, "hold", dag(delay=1, continuation="lose()"))
    case.lose()
    # The lost continuation is held once its lease ends: the run is blocked.
    report = case.call("resume", code=1)
    require(report["tasks"]["poll"]["state"] == "held"
            and report["tasks"]["downstream"]["state"] == "waiting", f"hold: {report}")
    require([row[:2] for row in case.attempts()] == [(1, "deferred"), (2, "held")],
            f"hold: attempts {case.attempts()}")
    holds = json.loads(case.journey.command(
        "hold: recovery list", [case.journey.flow, "recovery", "list", *case.target],
        cwd=case.cwd, env=case.env))
    require([h["task"] for h in holds["holds"]] == ["poll"],
            f"hold: recovery list {holds}")
    require(case.effects() == {"continuation": 1, "first": 1, "late_return": 1},
            f"hold: effects {case.effects()}")
    require(case.call("resume", code=1)["tasks"] == report["tasks"],
            "hold: a further resume changed the held root")


def check_first(journey, postgres):
    case = Case(journey, postgres, "first", dag(', loss_policy="retry_safe"', first="lose()"))
    case.lose()
    report = case.call("resume", code=1)
    require(report["tasks"]["poll"]["state"] == "held", f"first: {report}")
    require([row[:2] for row in case.attempts()] == [(1, "held")],
            f"first: the lost first segment was restarted: {case.attempts()}")
    require(case.effects() == {"first": 1, "late_return": 1}, f"first: effects {case.effects()}")


def check_restore(journey, postgres):
    case = Case(journey, postgres, "restore", dag(delay=4000))
    flow, db = journey.flow, case.cwd / "run.sqlite"
    cli = case.start()
    try:
        case.wait("the deferral", lambda: case.state() == "deferred", cli)
        case.kill_engine(cli)
    finally:
        if cli.poll() is None:
            cli.kill()
        cli.wait()
    eligible = case.tasks()["poll"]["eligible_at_ms"]

    def restore(verb, *extra, code=0, error=None):
        stdout = journey.command(f"restore: {verb}", [flow, "restore", verb, *extra],
                                 cwd=case.cwd, env=case.env, code=code, error=error)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    source = restore("status", "--db", db)["incarnation"]
    restore("deactivate", "--db", db, "--expect-incarnation", source)
    copy = case.cwd / "restored.sqlite"
    copied = restore("copy", "--db", db, "--target-db", copy, "--expect-incarnation", source)
    require(copied["incarnation"] == source and not copied["active"], f"restore: copy {copied}")
    report = restore("validate", "--db", copy, "--expect-incarnation", source)
    require(report["problems"] == [] and not report["active"], f"restore: validate {report}")
    restored = ["--db", copy]
    journey.command("restore: resume the inactive copy",
                    [flow, "resume", case.source, *restored, "--workers", "1"],
                    cwd=case.cwd, env=case.env, code=2,
                    error="the deployment is not active under this incarnation")
    activated = restore("activate", "--db", copy, "--expect-incarnation", source)
    require(activated["active"] and activated["incarnation"] != source,
            f"restore: activate {activated}")
    tasks = json.loads(journey.command(
        "restore: resume the copy", [flow, "resume", case.source, *restored, "--workers", "1"],
        cwd=case.cwd, env=case.env))["tasks"]
    require(tasks["poll"]["value"] == 42 and tasks["downstream"]["value"] == 43,
            f"restore: resumed copy {tasks}")
    attempts = json.loads(journey.command(
        "restore: attempts", [flow, "inspect", "--attempts", *restored],
        cwd=case.cwd, env=case.env))
    rows = sorted((a["epoch"], a["state"], a["started_at_ms"]) for row in attempts["invocations"]
                  if row["task"] == "poll" for a in row["attempts"])
    require([row[:2] for row in rows] == [(1, "deferred"), (2, "succeeded")]
            and rows[1][2] >= eligible, f"restore: attempts {rows}")
    require(case.effects() == {"continuation": 1, "downstream": 1, "first": 1},
            f"restore: effects {case.effects()}")
    require(not restore("status", "--db", db)["active"], "restore: the source was reactivated")


def check_yaml(journey, postgres):
    case = Case(journey, postgres, "yaml", YAML_TASKS, yaml=YAML)
    tasks = case.tasks("run")
    require(tasks["poll"]["value"] == 42 and tasks["downstream"]["value"] == 43, f"yaml: {tasks}")
    (_, deferred, started, _), (_, done, resumed, _) = case.attempts()
    require((deferred, done) == ("deferred", "succeeded") and resumed >= started + DELAY_MS,
            f"yaml: attempts {case.attempts()}")


CASES = (check_wait, check_again, check_stopped, check_reentry, check_hold, check_first,
         check_restore, check_yaml)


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
        with tempfile.TemporaryDirectory(prefix="rf-defer-") as temp:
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
                for check in CASES:
                    if args.postgres and check is check_restore:
                        continue  # `rflow restore copy` copies a SQLite deployment
                    check(journey, args.postgres)
                    print(f"{backend} {check.__name__[6:]}: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed engine deferral ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine deferral ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
