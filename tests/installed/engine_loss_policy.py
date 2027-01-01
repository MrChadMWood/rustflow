"""A task's loss policy on the execution engine, from an exact wheel.

    python3 -B tests/installed/engine_loss_policy.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. Each case writes one DAG (``a_seed``,
then ``producer`` and ``z_independent`` reading it, then ``consumer`` reading
``producer``) and runs it with the installed ``rflow run FILE`` on a fresh
SQLite database or (``--postgres``) a fresh database of a disposable
socket-only PostgreSQL 16 server, one worker slot. In every case the engine
process is SIGKILLed while ``producer``'s first attempt runs; the orphaned
body is then released and returns into a dead worker:

- ``hold``: without a declaration ``rflow resume`` waits out the lost lease
  and holds ``producer`` for an operator (``rflow recovery list``); the
  independent task succeeds, ``consumer`` waits, nothing runs again;
- ``retry_safe``: under ``loss_policy="retry_safe"`` the same resume first
  runs the independent task while the lost lease is live, then expires the
  lost epoch 1 and accepts a fresh attempt at epoch 2 (another attempt id);
  ``consumer`` receives its value. A resume of the source with the
  declaration removed is another plan revision and is refused without
  changing the run. On PostgreSQL the server is also crashed and reopened
  while the lost lease is live, before the resume. A settled resume and
  inspect change nothing;
- ``retry``: ``retry_safe`` beside ``retry={"max_retries": 1}`` on the same
  task: the lost attempt spends no retry, so a later ``RetryTask`` failure is
  still retried and epoch 3 is accepted;
- ``wide``: a 64-task plan whose 60 other consumers wait on the retry-safe
  ``producer``: after the recovery every one of them is found and runs once;
- ``killed_command``: only the ``rflow run`` command is SIGKILLed while the
  retry-safe ``producer``'s first attempt runs: its engine stops with it and
  stops that body (which never returns), leaving the run unfinished instead of
  going on unobserved; ``rflow resume`` then recovers the lost attempt and
  settles the run;
- ``yaml``: the YAML declaration ``loss_policy: retry_safe``, beside
  ``retry`` on the same producer and an ``all_done`` join after it, recovers
  the same way.

The other cases SIGKILL the engine itself, which leaves the body running.
Every wait polls a condition bounded by the process that can make it true.
"""

import argparse
import json
import os
import select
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

BODIES = """\
import os
from pathlib import Path
from time import sleep
IMPORT


def mark(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")


def dispatches(name):
    path = Path(name + ".effect")
    return path.read_bytes().count(b"once\\n") if path.exists() else 0


def lose():
    # Held until the journey has killed the engine; no time budget of its own.
    Path("lost.marker").write_text(str(os.getpid()))
    while not Path("release").is_file():
        sleep(0.01)
    mark("late_return")


DECORATOR_SEED
def a_seed():
    mark("a_seed")
    return False


DECORATOR_PRODUCER
def producer(flag):
    mark("producer")
    if dispatches("producer") == 1:
        lose()
        return 101
    SECOND
    return 99


DECORATOR_CONSUMER
def consumer(value):
    mark("consumer")
    return value


DECORATOR_INDEPENDENT
def z_independent(flag):
    mark("z_independent")
    return 42
"""
WAITING = """

DECORATOR
def NAME(value):
    mark("NAME")
    return value
"""
# The 60 waiting consumers sort between `producer` and `z_independent`.
WIDE = [f"waiting_{index:02d}" for index in range(60)]
YAML = """\
schema_version: 1
dag_id: loss
producers:
  a_seed:
    callable: tasks.a_seed
  producer:
    callable: tasks.producer
    loss_policy: retry_safe
    retry: {delay_ms: 10, max_retries: 1}
    inputs:
      flag: {task: a_seed, output: result}
  consumer:
    callable: tasks.consumer
    inputs:
      value: {task: producer, output: result}
  report:
    callable: tasks.a_seed
    after: [producer]
    trigger_rule: all_done
  z_independent:
    callable: tasks.z_independent
    inputs:
      flag: {task: a_seed, output: result}
"""
SAFE = ', loss_policy="retry_safe"'


def dag(options="", second="pass", waiting=()):
    source = (BODIES.replace("IMPORT", "from rflow.local import RetryTask, task")
              .replace("DECORATOR_SEED", "@task")
              .replace("DECORATOR_PRODUCER", f'@task(inputs={{"flag": "a_seed"}}{options})')
              .replace("DECORATOR_CONSUMER", '@task(inputs={"value": "producer"})')
              .replace("DECORATOR_INDEPENDENT", '@task(inputs={"flag": "a_seed"})')
              .replace("SECOND", second))
    for name in waiting:
        source += (WAITING.replace("DECORATOR", '@task(inputs={"value": "producer"})')
                   .replace("NAME", name))
    return source


def yaml_tasks():
    return "".join(
        line for line in BODIES.replace("IMPORT", "").replace("SECOND", "pass")
        .splitlines(keepends=True) if not line.startswith("DECORATOR")
    )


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
            database = f"loss_{name}"
            journey.sql("postgres", f"CREATE DATABASE {database}")
            self.target, self.env = ["--postgres"], journey.flow_env(database)
        else:
            self.target, self.env = ["--db", self.cwd / "run.sqlite"], journey.env

    def args(self, verb, *extra):
        if verb in ("inspect", "recovery"):
            return [self.journey.flow, verb, *extra, *self.target]
        return [self.journey.flow, verb, *self.source_args, *self.target, "--workers", "1",
                *extra]

    def call(self, verb, *extra, code=0):
        stdout = self.journey.command(f"{self.name}: {verb}", self.args(verb, *extra),
                                      cwd=self.cwd, env=self.env, code=code)
        return json.loads(stdout)

    def attempts(self):
        """Each task's attempts in epoch order: (epoch, state, started, ended, id)."""
        value = self.call("inspect", "--attempts")
        found = {}
        for row in value["invocations"]:
            found[row["task"]] = sorted(
                (a["epoch"], a["state"], a["started_at_ms"], a["ended_at_ms"], a["id"])
                for a in row["attempts"]
            )
        return {task: rows for task, rows in found.items() if rows}

    def effects(self):
        return {path.stem: path.read_bytes().count(b"once\n")
                for path in sorted(self.cwd.glob("*.effect"))}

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
        """Kill the run's engine while producer's first attempt runs, then
        release the orphaned body and wait for it to return. Returns the
        attempts seen just after the kill."""
        log = (self.cwd / "run.stderr").open("wb")
        cli = subprocess.Popen(self.args("run"), cwd=self.cwd, env=self.env,
                               stdout=subprocess.DEVNULL, stderr=log)
        try:
            self.wait("the producer body to wait", (self.cwd / "lost.marker").exists, cli)
            self.kill_engine(cli)
        finally:
            (self.cwd / "release").touch()
            if cli.poll() is None:
                cli.kill()
            cli.wait()
        while not (self.cwd / "late_return.effect").exists():  # returns once released
            time.sleep(0.01)
        lost = self.attempts()
        require(lost.keys() == {"a_seed", "producer"}
                and [row[:2] for row in lost["a_seed"]] == [(1, "succeeded")]
                and [row[:2] for row in lost["producer"]] == [(1, "running")],
                f"{self.name}: unexpected attempts after the kill {lost}")
        return lost


def check_hold(journey, postgres):
    case = Case(journey, postgres, "hold", dag())
    lost = case.lose()
    report = case.call("resume", code=1)
    tasks = report["tasks"]
    require(tasks["producer"]["state"] == "held" and tasks["consumer"]["state"] == "waiting"
            and tasks["z_independent"]["value"] == 42, f"hold: {report}")
    attempts = case.attempts()
    require([row[:2] for row in attempts["producer"]] == [(1, "held")]
            and attempts["producer"][0][4] == lost["producer"][0][4]
            and "consumer" not in attempts, f"hold: attempts {attempts}")
    holds = case.call("recovery", "list")["holds"]
    require([(h["task"], h["reason"]) for h in holds] == [("producer", "prior_dispatch_unresolved")],
            f"hold: recovery list {holds}")
    require(case.effects() == {"a_seed": 1, "late_return": 1, "producer": 1,
                               "z_independent": 1}, f"hold: effects {case.effects()}")
    require(case.call("resume", code=1)["tasks"] == tasks, "hold: a further resume changed it")


def recovered(case, lost, value=99, epochs=((1, "expired"), (2, "succeeded")), consumers=()):
    """The settled run after a retry-safe recovery: the lost epoch is
    expired under its own attempt id, a fresh attempt is accepted, and
    the independent task ran while the lost lease was still live."""
    attempts = case.attempts()
    producer = attempts["producer"]
    require([row[:2] for row in producer] == list(epochs)
            and producer[0][4] == lost["producer"][0][4]
            and len({row[4] for row in producer}) == len(producer),
            f"{case.name}: producer attempts {producer}")
    expired_at = producer[0][3]
    [independent] = attempts["z_independent"]
    require(independent[:2] == (1, "succeeded") and independent[2] < expired_at,
            f"{case.name}: the independent task waited for the recovery: {attempts}")
    require(all(row[2] >= expired_at for row in producer[1:]),
            f"{case.name}: a fresh attempt started before the lost one expired: {producer}")
    for task in ("consumer", *consumers):
        require([row[:2] for row in attempts[task]] == [(1, "succeeded")],
                f"{case.name}: {task} attempts {attempts[task]}")
    report = case.call("inspect")
    require(report["state"] == "succeeded"
            and report["tasks"]["producer"]["value"] == value
            and all(report["tasks"][t]["value"] == value for t in ("consumer", *consumers)),
            f"{case.name}: {report}")
    return report


def check_retry_safe(journey, postgres):
    source = dag(SAFE)
    case = Case(journey, postgres, "retry_safe", source)
    lost = case.lose()
    if postgres:
        started = journey.sql("postgres", "SELECT pg_postmaster_start_time()")
        journey.crash_and_reopen()
        require(journey.sql("postgres", "SELECT pg_postmaster_start_time()") != started,
                "retry_safe: the server did not restart")
        require(case.attempts() == lost, "retry_safe: the server restart changed the run")
    # Without the declaration the plan is another revision: refused, unchanged.
    case.source.write_text(dag(), encoding="utf-8")
    case.journey.command("retry_safe: resume a changed loss policy", case.args("resume"),
                         cwd=case.cwd, env=case.env, code=2)
    require(case.attempts() == lost, "retry_safe: a refused resume changed the run")
    case.source.write_text(source, encoding="utf-8")
    tasks = case.call("resume")["tasks"]
    report = recovered(case, lost)
    require(report["tasks"] == tasks, f"retry_safe: resume {tasks}")
    require(case.effects() == {"a_seed": 1, "consumer": 1, "late_return": 1, "producer": 2,
                               "z_independent": 1}, f"retry_safe: effects {case.effects()}")
    settled = case.attempts()
    require(case.call("resume")["tasks"] == tasks and case.attempts() == settled
            and case.call("inspect")["tasks"] == tasks,
            "retry_safe: a settled resume or inspect changed the run")
    require(case.call("recovery", "list")["holds"] == [], "retry_safe: a hold was opened")


def check_retry(journey, postgres):
    case = Case(journey, postgres, "retry", dag(
        SAFE + ', retry={"delay_ms": 10, "max_retries": 1}',
        second='if dispatches("producer") == 2:\n        raise RetryTask("once more")'))
    lost = case.lose()
    case.call("resume")
    recovered(case, lost, epochs=((1, "expired"), (2, "failed"), (3, "succeeded")))
    require(case.effects() == {"a_seed": 1, "consumer": 1, "late_return": 1, "producer": 3,
                               "z_independent": 1}, f"retry: effects {case.effects()}")


def check_wide(journey, postgres):
    case = Case(journey, postgres, "wide", dag(SAFE, waiting=WIDE))
    lost = case.lose()
    case.call("resume")
    recovered(case, lost, consumers=WIDE)
    require(case.effects() == {"a_seed": 1, "consumer": 1, "late_return": 1, "producer": 2,
                               "z_independent": 1, **dict.fromkeys(WIDE, 1)},
            f"wide: effects {case.effects()}")


def check_killed_command(journey, postgres):
    case = Case(journey, postgres, "killed_command", dag(SAFE))
    log = (case.cwd / "run.stderr").open("wb")
    cli = subprocess.Popen(case.args("run"), cwd=case.cwd, env=case.env,
                           stdout=subprocess.DEVNULL, stderr=log)
    fds = []
    try:
        case.wait("the producer body to wait", (case.cwd / "lost.marker").exists, cli)
        children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children").read_text().split()
        require(len(children) == 1, f"killed_command: expected one engine child: {children}")
        engine = os.pidfd_open(int(children[0]))
        fds.append(engine)
        body = os.pidfd_open(int((case.cwd / "lost.marker").read_text()))
        fds.append(body)
        cli.kill()
        require(cli.wait() == -signal.SIGKILL, "killed_command: rflow did not die by SIGKILL")
        # The engine ends once its command is gone, and stops the body first.
        select.select([engine], [], [])
        require(select.select([body], [], [], 0)[0] == [body],
                "killed_command: the body outlived its engine")
        lost = case.attempts()
        require([row[0] for row in lost["producer"]] == [1]
                and lost["producer"][0][1] != "succeeded" and "consumer" not in lost,
                f"killed_command: the run went on after its command was killed: {lost}")
    finally:
        (case.cwd / "release").touch()
        if cli.poll() is None:
            cli.kill()
        cli.wait()
        for fd in fds:
            os.close(fd)
    report = case.call("resume")
    require(report["state"] == "succeeded" and report["tasks"]["consumer"]["value"] == 99,
            f"killed_command: {report}")
    attempts = case.attempts()
    require([row[0] for row in attempts["producer"]] == [1, 2]
            and attempts["producer"][-1][1] == "succeeded",
            f"killed_command: producer attempts {attempts['producer']}")
    require(case.effects() == {"a_seed": 1, "consumer": 1, "producer": 2, "z_independent": 1},
            f"killed_command: effects {case.effects()}")


def check_yaml(journey, postgres):
    case = Case(journey, postgres, "yaml", yaml_tasks(), yaml=YAML)
    lost = case.lose()
    case.call("resume")
    report = recovered(case, lost)
    require(report["tasks"]["report"]["state"] == "succeeded", f"yaml: {report}")
    # The all_done join waits for the replacement: an expired epoch is not
    # the producer's end.
    attempts = case.attempts()
    require([row[:2] for row in attempts["report"]] == [(1, "succeeded")]
            and attempts["report"][0][2] >= attempts["producer"][-1][3],
            f"yaml: report attempts {attempts}")
    # `report` runs the seed's callable once more, after the recovered producer.
    require(case.effects() == {"a_seed": 2, "consumer": 1, "late_return": 1, "producer": 2,
                               "z_independent": 1}, f"yaml: effects {case.effects()}")


CASES = (check_hold, check_retry_safe, check_retry, check_wide, check_killed_command,
         check_yaml)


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
        with tempfile.TemporaryDirectory(prefix="rf-loss-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            server = journey.server(args.image, persistent=True) if args.postgres else nullcontext()
            with server:
                for check in CASES:
                    check(journey, args.postgres)
                    print(f"{backend} {check.__name__[6:]}: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed engine loss policy ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine loss policy ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
