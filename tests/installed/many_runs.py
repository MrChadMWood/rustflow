"""Exercise several engine runs in one installed deployment (SQLite or PostgreSQL).

Plain `flow run` submits a new run into the same deployment each time; the
runs keep separate state, outputs and effects. Old command forms without
`--run-id` refuse with ENGINE_RUN_REQUIRED once the choice is ambiguous, and
name the run explicitly with it. `--tasks N` instead runs one plan of N
independent tasks at the default limits and prints the elapsed time.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path

from postgres_preview import ROOT, Journey, require

DAG = '''from pathlib import Path

from flow_sdk.local import task


def effect(name):
    with open(name + ".effects", "a") as stream:
        stream.write("x")


@task
def root():
    effect("root")
    return int(Path("seed").read_text())


@task(inputs={"value": "root"})
def double(value):
    effect("double")
    return value * 2


@task(inputs={"value": "root"}, after=["double"])
def fail(value):
    effect("fail")
    if value == 3:
        raise ValueError("planned failure for seed 3")
    return value + 1
'''

WIDE = '''from flow_sdk.local import task

{tasks}
'''


class Case:
    def __init__(self, journey, name, postgres):
        self.journey = journey
        self.dir = journey.root / name
        self.dir.mkdir()
        self.postgres = postgres
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {name}")
            self.env = journey.flow_env(name)
            self.backend = ["--postgres"]
        else:
            self.env = journey.env
            self.backend = ["--db", str(self.dir / "runs.sqlite")]

    def flow(self, label, *argv, code=0, error=None, timeout=120):
        return self.journey.command(
            label, [self.journey.flow, *argv, *self.backend],
            cwd=self.dir, env=self.env, code=code, error=error, timeout=timeout,
        )

    def report(self, label, *argv, code=0, timeout=120):
        report = json.loads(self.flow(label, *argv, code=code, timeout=timeout))
        require(report.get("route") == "engine" and report.get("version") == 1,
                f"{label}: not an engine reply: {report}")
        return report


def effects(case, name):
    path = case.dir / f"{name}.effects"
    return len(path.read_text()) if path.exists() else 0


def check_many(journey, postgres):
    case = Case(journey, "many_runs", postgres)
    (case.dir / "dag.py").write_text(DAG)
    reports = {}
    for seed in (1, 2, 3):
        (case.dir / "seed").write_text(str(seed))
        code = 1 if seed == 3 else 0
        report = case.report(f"run seed {seed}", "run", "dag.py", "--workers", "2", code=code)
        require(report["sealed"] and report["task_count"] == 3, f"seed {seed}: run shape")
        tasks = report["tasks"]
        require(tasks["root"]["value"] == seed and tasks["double"]["value"] == 2 * seed,
                f"seed {seed}: outputs of another run leaked: {tasks}")
        if seed == 3:
            require(report["state"] == "failed" and tasks["fail"]["state"] == "failed"
                    and tasks["fail"]["failure_class"] == "task" and "value" not in tasks["fail"],
                    f"seed 3: expected the planned failure: {report}")
        else:
            require(report["state"] == "succeeded" and tasks["fail"]["value"] == seed + 1,
                    f"seed {seed}: expected success: {report}")
        reports[report["run"]] = report
    require(len(reports) == 3, "each plain run must create a new run")
    require(all(effects(case, name) == 3 for name in ("root", "double", "fail")),
            "each task body must run once per run")

    listing = case.report("runs list", "runs", "list")
    listed = {row["run"]: row for row in listing["runs"]}
    require(listed.keys() == reports.keys() and listing.get("next") is None,
            f"runs list must show exactly the three runs: {listing}")
    revisions = {row["revision"] for row in listing["runs"]}
    require(len(revisions) == 1, "the same plan has one revision across runs")
    for run, report in reports.items():
        again = case.report(f"inspect {run}", "inspect", "--run-id", run)
        require(again == report, f"{run}: inspect differs from the run report")

    # Old forms without --run-id cannot choose among three runs.
    for label, argv in (
        ("inspect without --run-id", ("inspect",)),
        ("cancel without --run-id", ("cancel", "root")),
        ("resume without --run-id", ("resume", "dag.py", "--workers", "1")),
    ):
        stderr_code = 2
        case.flow(label, *argv, code=stderr_code, error="ENGINE_RUN_REQUIRED")
    require(all(effects(case, name) == 3 for name in ("root", "double", "fail")),
            "refused commands must not run task bodies")

    # Resume of a settled run is idempotent; nothing that succeeded reruns.
    failed = next(run for run, report in reports.items() if report["state"] == "failed")
    resumed = case.report("resume failed run", "resume", "dag.py", "--run-id", failed,
                          "--workers", "1", code=1)
    require(resumed == reports[failed], "resume of a settled run changed it")

    # A submitted (unexecuted) run is the only active one: resume finds it.
    (case.dir / "seed").write_text("5")
    submitted = case.report("submit seed 5", "run", "dag.py", "--slots", "0")
    require(submitted["state"] == "active" and submitted["run"] not in reports,
            f"submit must create an active run: {submitted}")
    finished = case.report("resume the active run", "resume", "dag.py", "--workers", "2")
    require(finished["run"] == submitted["run"] and finished["state"] == "succeeded"
            and finished["tasks"]["double"]["value"] == 10, f"resume target: {finished}")
    for run, report in reports.items():
        require(case.report(f"reinspect {run}", "inspect", "--run-id", run) == report,
                f"{run}: another run's execution changed it")

    # Cancelling one run does not touch the others.
    (case.dir / "seed").write_text("7")
    queued = case.report("submit seed 7", "run", "dag.py", "--slots", "0")
    cancel = json.loads(case.flow("cancel one run", "cancel", "--run-id", queued["run"]))
    require(cancel.get("run") == queued["run"]
            and set(cancel.get("tasks", {}).values()) == {"cancelled_before_dispatch"},
            f"run cancel outcome: {cancel}")
    cancelled = case.report("inspect cancelled run", "inspect", "--run-id", queued["run"])
    require(cancelled["state"] == "cancelled", f"cancelled run state: {cancelled}")
    require(effects(case, "root") == 4, "a cancelled queued run must not dispatch")
    listing = case.report("final runs list", "runs", "list")
    require(len(listing["runs"]) == 5, "five runs share the deployment")


def check_wide(journey, postgres, count):
    case = Case(journey, "wide_plan", postgres)
    body = "\n".join(f"@task\ndef t{index:06d}():\n    return {index % 7}\n" for index in range(count))
    (case.dir / "dag.py").write_text(WIDE.format(tasks=body))
    started = time.monotonic()
    report = case.report(f"run {count} tasks", "run", "dag.py", "--workers", "4", timeout=36000)
    elapsed = time.monotonic() - started
    require(report["state"] == "succeeded" and report["task_count"] == count
            and report["counts"] == {"succeeded": count}, f"wide plan: {report['counts']}")
    require(report["tasks"][f"t{count - 1:06d}"]["value"] == (count - 1) % 7, "wide plan value")
    print(f"wide plan: tasks={count} slots=4 elapsed_seconds={elapsed:.1f}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for the PostgreSQL fixture")
    parser.add_argument("--tasks", type=int, help="run one plan of N independent tasks instead")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    if args.tasks is not None and not 1 <= args.tasks <= 100_000:
        parser.error("--tasks is 1 to 100000")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-runs-") as temp:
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
                if args.tasks is None:
                    check_many(journey, args.postgres)
                else:
                    check_wide(journey, args.postgres, args.tasks)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed many runs ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed many runs ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
