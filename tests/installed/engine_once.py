"""Once-only scopes on the execution engine, from an exact installed wheel.

    python3 -B tests/installed/engine_once.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. One Python DAG declares three
``once=`` targets (``export`` and ``other`` write two days of
``wh:orders``, ``refund`` one day of ``wh:refunds``) and a ``child`` that
reads ``export``'s value; ``export`` declares a retry policy. Through the
installed ``rflow`` on a fresh SQLite database or (``--postgres``) a fresh
database of a disposable socket-only PostgreSQL 16 server:

1. The native engine is SIGKILLed while the ``export`` and ``refund`` bodies
   are inside their attempts, after ``other`` completed. ``rflow resume``
   holds both lost attempts (``prior_dispatch_unresolved``) and runs
   nothing again, whatever ``export``'s retry policy allows; ``rflow
   recovery list`` and ``inspect`` show the holds, the admitted once scopes
   and the held reservations.
2. Nothing bypasses a hold or a completed admission: a further resume, a new
   run (also of an edited source) and a rerun of the held task leave every
   body unstarted. The new run settles blocked instead of waiting forever.
3. The operator reconciles ``export`` with the value its body returned
   (``reconcile-completion --value 7``): the identical request replays, a
   different value is refused, and the resumed run gives ``child`` the
   value 7 without a second ``export`` body. ``refund``'s exclusion is
   released without a repeat (``release-exclusion``): the resumed run
   still holds it and starts nothing. ``authorise-repeat`` with the risk
   label, recorded as a resolution of its own beside the release, then
   lets the resume run ``refund`` exactly once more.
4. The completed admissions stay retained: the new run is still blocked
   and a rerun from ``export`` is refused, while a rerun from ``child``
   reruns it alone.

Every wait polls a condition bounded by the process that can make it true.
"""

import argparse
import hashlib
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

DAG = """\
from pathlib import Path
from time import sleep

from rflow.local import task


def mark(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")


def lose(name):
    # Held until the journey has killed the engine; no time budget of its own.
    if not Path("lose").exists():
        return
    Path(name + ".lost").write_bytes(b"")
    while not Path("release").is_file():
        sleep(0.01)
    mark(name + "_late")


# A retry policy with its retry unused: it never bypasses the hold.
@task(once={"asset": "wh:orders", "partition": "2026-12-01"}, retry={"delay_ms": 1})
def export():
    mark("export")
    lose("export")
    return 7


@task(once={"asset": "wh:refunds", "partition": "2026-12-01"})
def refund():
    mark("refund")
    lose("refund")
    return 2


@task(once={"asset": "wh:orders", "partition": "2026-12-02"})
def other():
    mark("other")
    return 1


@task(inputs={"value": "export"})
def child(value):
    mark("child")
    return value + 1
"""
RISK = "possible_overlap_and_duplicate_effects"


def digest(text):
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


class Case:
    def __init__(self, journey, postgres):
        self.journey = journey
        self.cwd = journey.root / "once"
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.source.write_text(DAG, encoding="utf-8")
        if postgres:
            journey.sql("postgres", "CREATE DATABASE engine_once")
            self.target, self.env = ["--postgres"], journey.flow_env("engine_once")
        else:
            self.target, self.env = ["--db", self.cwd / "run.sqlite"], journey.env

    def flow(self, label, *args, code=0, error=None):
        stdout = self.journey.command(label, [self.journey.flow, *args], cwd=self.cwd,
                                      env=self.env, code=code, error=error)
        return json.loads(stdout) if code != 2 and stdout.strip() else None

    def execute(self, verb, run, *, source=None, code=0, error=None):
        return self.flow(f"{verb} {run}", verb, source or self.source, *self.target,
                         "--run-id", run, "--workers", "3", code=code, error=error)

    def recovery(self, verb, *args, code=0, error=None):
        return self.flow(f"recovery {verb}", "recovery", verb, *self.target, *args,
                         code=code, error=error)

    def resolve(self, task, action, *extra, code=0, error=None):
        return self.recovery("resolve", "--run", "first", "--task", task, "--epoch", "1",
                             "--action", action, "--actor", "journey",
                             "--explanation", f"the journey decided {action}", *extra,
                             code=code, error=error)

    def effects(self):
        return {path.stem: path.read_bytes().count(b"once\n")
                for path in sorted(self.cwd.glob("*.effect"))}

    def attempts(self, run):
        value = self.flow(f"attempts {run}", "inspect", *self.target, "--run-id", run,
                          "--attempts")
        return sorted((row["task"], attempt["epoch"], attempt["state"])
                      for row in value["invocations"] for attempt in row["attempts"])

    def state(self, task):
        result = subprocess.run([self.journey.flow, "inspect", *self.target, "--run-id",
                                 "first"], cwd=self.cwd, env=self.env, capture_output=True,
                                check=False)
        if result.returncode != 0:
            return None
        return json.loads(result.stdout)["tasks"].get(task, {}).get("state")

    def wait(self, what, predicate, process):
        """Poll `predicate` while `process` runs; fail once it has exited."""
        while True:
            value = predicate()
            if value:
                return value
            require(process.poll() is None,
                    f"the command exited ({process.returncode}) before {what}")
            time.sleep(0.05)

    def kill_engine(self, cli):
        """SIGKILL only this CLI's native engine, never its live bodies."""
        children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
        pids = children.read_text().split()
        require(len(pids) == 1, f"expected one engine child of rflow: {pids}")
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
        require(cli.wait() == 137, "the engine did not die by SIGKILL")


def lose(case):
    # 1. Kill the engine inside two once bodies, after `other` completed.
    (case.cwd / "lose").touch()
    log = (case.cwd / "run.stderr").open("wb")
    cli = subprocess.Popen(
        [case.journey.flow, "run", case.source, *case.target, "--run-id", "first",
         "--workers", "3"], cwd=case.cwd, env=case.env, stdout=subprocess.DEVNULL, stderr=log)
    try:
        def lost_after_other():
            other = case.state("other")
            require(other not in ("held", "failed", "cancelled", "skipped"),
                    f"lose: `other` ended {other} before the engine was killed")
            return ((case.cwd / "export.lost").exists()
                    and (case.cwd / "refund.lost").exists() and other == "succeeded")

        case.wait("both bodies were lost", lost_after_other, cli)
        case.kill_engine(cli)
    finally:
        (case.cwd / "release").touch()
        if cli.poll() is None:
            cli.kill()
        cli.wait()
        log.close()
    (case.cwd / "lose").unlink()
    # The orphaned bodies return once released; their results reach nothing.
    while not all((case.cwd / f"{task}_late.effect").exists() for task in ("export", "refund")):
        time.sleep(0.01)
    lost = {"export": 1, "export_late": 1, "other": 1, "refund": 1, "refund_late": 1}
    require(case.effects() == lost, f"lose: effects {case.effects()}")
    report = case.execute("resume", "first", code=1)
    tasks = report["tasks"]
    require(report["state"] == "blocked"
            and [tasks[t]["state"] for t in ("child", "export", "other", "refund")]
            == ["waiting", "held", "succeeded", "held"], f"lose: resume {report}")
    holds = case.recovery("list")["holds"]
    require(sorted((h["run"], h["task"], h["epoch"], h["reason"], h["state"]) for h in holds)
            == [("first", t, 1, "prior_dispatch_unresolved", "open")
                for t in ("export", "refund")], f"lose: holds {holds}")
    held = case.recovery("inspect", "--run", "first", "--task", "export")
    require(held["decides_invocation"] and held["invocation"]["once"]
            and [(o["name"], o["slice"], o["state"]) for o in held["once_admissions"]]
            == [("wh:orders", "2026-12-01", "admitted")]
            and [(r["name"], r["state"]) for r in held["reservations"]]
            == [("wh:orders", "held")], f"lose: inspect {held}")
    require(case.effects() == lost, f"lose: the resume ran a body: {case.effects()}")
    # export's retry policy has its retry left, yet no second attempt exists.
    require([a[:2] for a in case.attempts("first") if a[0] == "export"] == [("export", 1)],
            f"lose: export retried: {case.attempts('first')}")
    return lost


def bypass(case, lost):
    # 2. A resume, a new run, an edited source and a rerun start nothing.
    attempts = case.attempts("first")
    case.execute("resume", "first", code=1)
    blocked = case.execute("run", "second", code=1)
    require(blocked["state"] == "active"
            and {t: blocked["tasks"][t]["state"] for t in ("export", "other", "refund")}
            == dict.fromkeys(("export", "other", "refund"), "ready"),
            f"bypass: new run {blocked}")
    edited = case.cwd / "edited.py"
    edited.write_text(DAG.replace("return 7", "return 70"), encoding="utf-8")
    case.execute("run", "edited", source=edited, code=1)
    case.flow("rerun the held task", "rerun", case.source, *case.target, "--parent", "first",
              "--from", "export", "--run-id", "rerun", code=2, error="RERUN_UNCERTAIN")
    require(case.attempts("first") == attempts, "bypass: the held run changed")
    require(case.attempts("second") == [] and case.attempts("edited") == [],
            "bypass: a new run dispatched a once body")
    require(case.effects() == lost, f"bypass: effects {case.effects()}")


def resolve(case, lost):
    # 3. Reconcile export with its value; release refund, then repeat it.
    evidence = digest("warehouse rows for 2026-12-01: 7")
    reconciled = case.resolve("export", "reconcile-completion", "--value", "7",
                              "--evidence", evidence)
    require(not reconciled["replayed"]
            and reconciled["resolution"]["action"] == "reconcile_completion"
            and reconciled["after"]["invocation"]["state"] == "succeeded"
            and [o["state"] for o in reconciled["after"]["once_admissions"]] == ["completed"],
            f"resolve: reconcile {reconciled}")
    again = case.resolve("export", "reconcile-completion", "--value", "7",
                         "--evidence", evidence)
    require(again["replayed"] and again["resolution"] == reconciled["resolution"],
            f"resolve: replay {again}")
    case.resolve("export", "reconcile-completion", "--value", "8", "--evidence", evidence,
                 code=2, error="ENGINE_RESOLUTION_REFUSED: conflict")
    released = case.resolve("refund", "release-exclusion", "--evidence",
                            digest("the refund job was stopped"))
    require([r["state"] for r in released["after"]["reservations"]] == ["released"]
            and released["after"]["invocation"]["state"] == "held",
            f"resolve: release {released}")
    report = case.execute("resume", "first", code=1)
    tasks = report["tasks"]
    require(tasks["export"].get("value") == 7 and tasks["child"].get("value") == 8
            and tasks["refund"]["state"] == "held", f"resolve: resume {report}")
    require(case.effects() == {**lost, "child": 1},
            f"resolve: the reconciled export or the released refund ran: {case.effects()}")
    repeat = case.resolve("refund", "authorise-repeat", "--risk", RISK)
    require(repeat["resolution"]["action"] == "authorise_repeat", f"resolve: repeat {repeat}")
    recorded = case.recovery("inspect", "--run", "first", "--task", "refund",
                             "--epoch", "1")["resolutions"]
    require(sorted(r["action"] for r in recorded) == ["authorise_repeat", "release_exclusion"],
            f"resolve: recorded {recorded}")
    report = case.execute("resume", "first")
    require(report["state"] == "succeeded" and report["tasks"]["refund"]["value"] == 2,
            f"resolve: repeated {report}")
    done = {**lost, "child": 1, "refund": 2}
    require(case.effects() == done, f"resolve: effects {case.effects()}")
    require(case.recovery("list")["holds"] == [], "resolve: a hold is left")
    return done


def retained(case, done):
    # 4. Completed admissions stay retained; an unrelated rerun runs.
    blocked = case.execute("resume", "second", code=1)
    require(blocked.get("tasks", {}).get("export", {}).get("state") == "ready",
            f"retained: {blocked}")
    case.flow("rerun a once task", "rerun", case.source, *case.target, "--parent", "first",
              "--from", "export", "--run-id", "again", code=2, error="RERUN_ONCE_ONLY")
    rerun = case.flow("rerun child", "rerun", case.source, *case.target, "--parent", "first",
                      "--from", "child", "--run-id", "child-again")
    report = rerun.get("report", {})
    require(report.get("state") == "succeeded"
            and report.get("tasks", {}).get("child", {}).get("value") == 8
            and report["tasks"]["export"].get("attempts") == 0,
            f"retained: rerun {rerun}")
    require(case.effects() == {**done, "child": 2}, f"retained: effects {case.effects()}")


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
        with tempfile.TemporaryDirectory(prefix="rf-once-") as temp:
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
                case = Case(journey, args.postgres)
                lost = lose(case)
                print(f"{backend} lose: ok", flush=True)
                bypass(case, lost)
                print(f"{backend} bypass: ok", flush=True)
                done = resolve(case, lost)
                print(f"{backend} resolve: ok", flush=True)
                retained(case, done)
                print(f"{backend} retained: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed engine once ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine once ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
