"""A scheduled job repeats one plain `flow run`, on SQLite or PostgreSQL.

The job has no knowledge of what the previous job did. The same command
continues the one unfinished run of its plan revision and starts a new run
only when there is none:

- the quickstart stops after one attempt, loses its CSV and the same command
  (or `python orders.py`) continues the run to the total 4000;
- after a success the same command starts a new run;
- a repeated `--run-id` request key whose run finished, and a plain resume,
  have nothing to do and change nothing;
- four plain runs started at once share one run: one admits it, the others
  join it, and every task has exactly one attempt;
- several unfinished runs are refused with ENGINE_RUNS_UNFINISHED, naming
  them, and nothing is written;
- a held task keeps its run unfinished: plain runs report it blocked, start
  no new run and never repeat the held body.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from time import sleep

from local_preview import ROOT, db_snapshot, require
from postgres_preview import Journey

FIRST_WORKFLOW = ROOT / "examples/tutorials/first-workflow"
CONTINUED = "flow-local: continued unfinished run "
NOTHING = "flow-local: nothing to do: run "

# Four independent tasks that block until the test releases them, so four
# runners with one slot each can only all be running when each joined the run.
GATED = """\
from os import getcwd, getpid
from pathlib import Path
from time import sleep

from flow_sdk.local import task


def gated(name):
    with Path("effects").open("a") as effect:
        effect.write(f"{name} {getpid()}\\n")
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    while not Path("release").exists():
        getcwd()
        sleep(0.01)
    return name


@task
def a():
    return gated("a")


@task
def b():
    return gated("b")


@task
def c():
    return gated("c")


@task
def d():
    return gated("d")
"""

HELD = """\
from os import getcwd
from pathlib import Path
from time import sleep

from flow_sdk.local import task


@task
def lost():
    with Path("lost.effect").open("ab") as effect:
        effect.write(b"lost\\n")
    while not Path("release").exists():
        getcwd()
        sleep(0.01)
    return 5


@task(inputs={"value": "lost"})
def dependent(value):
    Path("dependent.effect").touch()
    return value + 1


@task
def z_independent():
    with Path("independent.effect").open("ab") as effect:
        effect.write(b"independent\\n")
    return 42
"""


class Case:
    """One deployment: a work directory and its own SQLite file or database."""

    def __init__(self, journey, name, postgres):
        self.journey = journey
        self.dir = journey.root / name
        self.dir.mkdir()
        self.name = name
        self.postgres = postgres
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {name}")
            self.env = journey.flow_env(name)
            self.backend = ["--postgres"]
        else:
            self.env = dict(journey.env)
            self.backend = ["--db", str(self.dir / "runs.sqlite")]

    def snapshot(self):
        if self.postgres:
            return self.journey.snapshot(self.name)
        return db_snapshot(self.dir / "runs.sqlite", ignore_empty_wal=True)

    def call(self, label, argv, *, code=0, error=None, backend=True):
        result = subprocess.run(
            [*argv, *(self.backend if backend else ())],
            cwd=self.dir, env=self.env, capture_output=True, timeout=300, check=False,
        )
        stdout = result.stdout.decode("utf-8", errors="replace")
        stderr = result.stderr.decode("utf-8", errors="replace")
        require(self.journey.secret not in stdout + stderr, f"{label}: the DSN secret leaked")
        require(result.returncode == code,
                f"{label}: expected exit {code}, got {result.returncode}\n"
                f"stdout: {stdout}\nstderr: {stderr}")
        if error is not None:
            require(error in stderr, f"{label}: unexpected diagnostic: {stderr}")
        return stdout, stderr

    def flow(self, label, *argv, code=0, error=None):
        return self.call(label, [self.journey.flow, *argv], code=code, error=error)

    def report(self, label, *argv, code=0):
        stdout, stderr = self.flow(label, *argv, code=code)
        report = json.loads(stdout)
        require(report.get("route") == "engine" and "action" not in report,
                f"{label}: not an engine run report: {report}")
        return report, stderr

    def runs(self):
        stdout, _ = self.flow("runs list", "runs", "list")
        return [row["run"] for row in json.loads(stdout)["runs"]]


def quickstart(journey, postgres, name, rerun):
    """The tutorial files; `rerun` continues the stopped run."""
    case = Case(journey, name, postgres)
    for file in ("orders.csv", "orders.py"):
        shutil.copyfile(FIRST_WORKFLOW / file, case.dir / file)
    if postgres:
        source = (case.dir / "orders.py").read_text(encoding="utf-8")
        require(source.count('db="orders.sqlite"') == 1, "orders.py changed its database")
        (case.dir / "orders.py").write_text(
            source.replace('db="orders.sqlite"', "postgres=True"), encoding="utf-8")
    else:
        # The file's own `run(__file__, db="orders.sqlite")` and the command
        # line address the same deployment.
        case.backend = ["--db", str(case.dir / "orders.sqlite")]
        case.snapshot = lambda: db_snapshot(case.dir / "orders.sqlite", ignore_empty_wal=True)
    stopped, stderr = case.report("stopped run", "run", "orders.py", "--max-attempts", "1",
                                  code=1)
    states = {task: row["state"] for task, row in stopped["tasks"].items()}
    require(states == {"read_orders": "succeeded", "paid_total": "ready"}
            and not stderr, f"{name}: the stopped run: {stopped} {stderr}")
    (case.dir / "orders.csv").rename(case.dir / "orders.csv.saved")
    return case, stopped, rerun(case)


def continue_by_flow(case):
    report, stderr = case.report("plain run continues", "run", "orders.py")
    require(stderr.startswith(CONTINUED + report["run"]) and "(now succeeded)" in stderr,
            f"the continuation must say so: {stderr!r}")
    return report


def continue_by_python(case):
    stdout, stderr = case.call("python orders.py continues",
                               [case.journey.flow.with_name("python"), "orders.py"],
                               backend=False)
    require(stdout == "4000\n", f"python orders.py printed {stdout!r} {stderr}")
    return case.report("inspect", "inspect")[0]


def check_quickstart(journey, postgres):
    case, stopped, report = quickstart(journey, postgres, "quickstart", continue_by_flow)
    tasks = report["tasks"]
    require(report["run"] == stopped["run"] and report["state"] == "succeeded"
            and tasks["paid_total"]["value"] == 4000 and tasks["read_orders"]["attempts"] == 1,
            f"the plain run must continue the stopped run to 4000: {report}")
    require(case.runs() == [stopped["run"]], "the continuation started another run")

    # The same command after a success starts the next run.
    (case.dir / "orders.csv.saved").rename(case.dir / "orders.csv")
    following, stderr = case.report("plain run after success", "run", "orders.py")
    require(following["run"] != stopped["run"] and following["state"] == "succeeded"
            and following["tasks"]["paid_total"]["value"] == 4000 and not stderr,
            f"a plain run after a success must start a new run: {following} {stderr}")
    require(sorted(case.runs()) == sorted([stopped["run"], following["run"]]),
            "the deployment must hold the two runs")

    # A plain resume has nothing to do: the newest run, unchanged.
    idle, _ = case.report("plain resume", "resume", "orders.py")
    require(idle == following, f"a plain resume must report the newest run: {idle}")
    # A repeated request key whose run finished has nothing to do.
    keyed, stderr = case.report("keyed run", "run", "orders.py", "--run-id", "orders-day-1")
    require(keyed["state"] == "succeeded" and not stderr, f"keyed run: {keyed} {stderr}")
    retained = case.snapshot()
    (case.dir / "orders.csv").unlink()
    again, stderr = case.report("repeated keyed run", "run", "orders.py", "--run-id",
                                "orders-day-1")
    require(again == keyed and stderr == f"{NOTHING}orders-day-1 is succeeded\n",
            f"a repeated finished key must have nothing to do: {again} {stderr!r}")
    require(case.snapshot() == retained, "nothing to do changed the deployment")
    case.flow("new run with a key", "run", "orders.py", "--run-id", "x", "--new-run", code=2)

    # The workflow file run by Python continues the same way.
    py_case, py_stopped, py_report = quickstart(
        journey, postgres, "quickstart_python", continue_by_python)
    require(py_report["run"] == py_stopped["run"]
            and py_report["tasks"]["paid_total"]["value"] == 4000
            and py_case.runs() == [py_stopped["run"]],
            f"python orders.py must continue the stopped run: {py_report}")


def check_concurrent(journey, postgres):
    case = Case(journey, "concurrent", postgres)
    (case.dir / "dag.py").write_text(GATED, encoding="utf-8")
    argv = [journey.flow, "run", "dag.py", *case.backend, "--workers", "1"]
    runners = [
        subprocess.Popen(argv, cwd=case.dir, env=case.env, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE)
        for _ in range(4)
    ]
    try:
        # Each runner holds one slot: four running bodies mean four runners
        # each joined the one run before any task settled.
        effects = case.dir / "effects"
        while not effects.exists() or effects.read_text().count("\n") < 4:
            require(all(runner.poll() is None for runner in runners),
                    "a runner exited before every task was running")
            sleep(0.05)
    finally:
        (case.dir / "release").touch()
    outputs = []
    for runner in runners:
        stdout, stderr = runner.communicate(timeout=300)
        require(runner.returncode == 0, f"runner exit {runner.returncode}: {stderr!r}")
        outputs.append((json.loads(stdout), stderr.decode()))
    run = outputs[0][0]["run"]
    for report, _ in outputs:
        require(report["run"] == run and report["state"] == "succeeded",
                f"every runner must report the one run: {report}")
        require(all(row["attempts"] == 1 for row in report["tasks"].values()),
                f"each task must have one attempt: {report}")
    joined = [stderr for _, stderr in outputs if stderr.startswith(CONTINUED + run)]
    require(len(joined) == 3 and sum(not stderr for _, stderr in outputs) == 1,
            f"one runner must admit the run and three join it: {[s for _, s in outputs]}")
    effects = (case.dir / "effects").read_text().splitlines()
    require(sorted(line.split()[0] for line in effects) == ["a", "b", "c", "d"]
            and len({line.split()[1] for line in effects}) == 4,
            f"each body must run once, in four workers: {effects}")
    require(case.runs() == [run], "concurrent plain runs must share one run")


def check_several(journey, postgres):
    case = Case(journey, "several", postgres)
    (case.dir / "dag.py").write_text("from flow_sdk.local import task\n\n\n"
                                     "@task\ndef one():\n    return 1\n", encoding="utf-8")
    first, _ = case.report("new run 1", "run", "dag.py", "--new-run", "--slots", "0")
    second, _ = case.report("new run 2", "run", "dag.py", "--new-run", "--slots", "0")
    require(first["run"] != second["run"] and first["state"] == second["state"] == "active",
            "--new-run must start a run each time")
    retained = case.snapshot()
    for label, argv in (("plain run", ("run", "dag.py")),
                        ("plain resume", ("resume", "dag.py"))):
        stdout, stderr = case.flow(label, *argv, code=2, error="ENGINE_RUNS_UNFINISHED")
        require(not stdout and first["run"] in stderr and second["run"] in stderr
                and "--new-run" in stderr, f"{label}: the refusal must name both: {stderr}")
    require(case.snapshot() == retained, "a refused plain run wrote state")
    # Settling one leaves the other as the one a plain run continues.
    case.flow("cancel one", "cancel", "--run-id", second["run"])
    report, stderr = case.report("plain run after the cancel", "run", "dag.py")
    require(report["run"] == first["run"] and report["state"] == "succeeded"
            and stderr.startswith(CONTINUED + first["run"]),
            f"the plain run must continue the remaining run: {report} {stderr}")


def check_held(journey, postgres):
    case = Case(journey, "held", postgres)
    (case.dir / "dag.py").write_text(HELD, encoding="utf-8")
    argv = [journey.flow, "run", "dag.py", *case.backend, "--workers", "2"]
    live = subprocess.Popen(argv, cwd=case.dir, env=case.env, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE)
    try:
        while not (case.dir / "lost.effect").exists():
            require(live.poll() is None, "the run exited before the body started")
            sleep(0.02)
        ack = json.loads(case.flow("cancel the live body", "cancel", "lost")[0])
        require(ack.get("outcome") == "held_for_recovery", f"cancel: {ack}")
    finally:
        (case.dir / "release").touch()
    stdout, stderr = live.communicate(timeout=300)
    require(live.returncode == 1, f"held run exit {live.returncode}: {stderr!r}")
    held = json.loads(stdout)
    require(held["state"] == "blocked" and held["tasks"]["lost"]["state"] == "held",
            f"the run must be blocked by the hold: {held}")
    retained = case.snapshot()
    for attempt in (1, 2):
        report, stderr = case.report(f"plain run {attempt} on the hold", "run", "dag.py",
                                     code=1)
        require(report == held and stderr == f"{NOTHING}{held['run']} is blocked\n",
                f"a plain run must report the held run and start nothing: {report} {stderr!r}")
    require(case.snapshot() == retained, "a plain run on a held run wrote state")
    require(case.runs() == [held["run"]], "a hold must not start a new run")
    require((case.dir / "lost.effect").read_bytes() == b"lost\n"
            and not (case.dir / "dependent.effect").exists(),
            "the held body ran again or its dependant ran")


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
        with tempfile.TemporaryDirectory(prefix="rf-sched-") as temp:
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
                check_quickstart(journey, args.postgres)
                check_concurrent(journey, args.postgres)
                check_several(journey, args.postgres)
                check_held(journey, args.postgres)
            # Let bodies that outlived a runner finish before cleanup.
            sleep(0.5)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed scheduled re-entry ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed scheduled re-entry ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
