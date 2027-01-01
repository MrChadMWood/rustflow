"""Start an external job and wait for it, from an exact installed wheel.

    python3 -B tests/installed/external_job.py WHEEL [--postgres]

A fresh venv installs only the wheel. The flow is the guide's
``examples/guides/external-job/flows/nightly.py`` (``docs/runbooks/
external-jobs.md``): ``extract`` -> ``transform`` -> ``publish``, where
``transform`` names its job by ``run_context()``'s ``run`` and ``task`` in
an intent checkpoint, submits it on re-entry unless ``lookup`` finds it,
polls it by deferring, and is ``loss_policy="retry_safe"``; the recovery
evaluator ``nightly.lost_start`` decides a lost first dispatch by the same
lookup. Its stand-in remote system journals every acceptance in
``accepted.jsonl`` with no uniqueness constraint. The journey's copy of the
flow file splices one hook into it at each step, which logs the dispatch
(its run, task and attempt) and, when the journey armed it, reports its
process id through a FIFO and blocks on another FIFO until it is killed.
The project file is the guide's, with the journey's SQLite or
(``--postgres``) disposable socket-only PostgreSQL 16.4 backend.

1. Lost acknowledgement: run ``receipt``'s worker (``--lease-ms 1000``) is
   SIGKILLed, with its body, after the remote system accepted the job and
   before the receipt checkpoint committed. A new ``rflow run --target dev
   nightly --run-id receipt`` re-enters ``transform`` from the intent
   checkpoint, finds the job by its key, polls it and succeeds: exactly one
   acceptance, no open hold, and the dispatches log, in order, the intent,
   the lost submission and the lookup that found it, then the polls.
2. Lost first dispatch: run ``start``'s worker is SIGKILLed, with its body,
   inside ``transform``'s first dispatch, before the intent commits. The
   next run command, with the ``tasks`` role only, holds ``transform``
   (``prior_dispatch_unresolved``, exit 4); ``rflow run --target dev``
   offers the hold to the evaluator,
   whose lookup finds no job and resolves it ``established_non_start`` as
   ``evaluator:nightly.lost_start``; the run then succeeds with exactly
   one acceptance under ``start.transform``.
3. (SQLite only) The guide as written: its project directory copied
   unchanged, the commands of its "Run it" section run verbatim (each one
   is checked to appear in the page), and the run, the values and the one
   acceptance are what the page says.

Each wait blocks on a FIFO or a process, never on a time.

The one-second lease of the killed commands can end before a dispatch's
body reaches its first hook, when a store commit takes longer than that (a
busy host). Such a dispatch logs nothing and is recovered as
``docs/runbooks/shared-deployments.md`` and the guide say: a re-entry gets a
new attempt, and a lost first dispatch is held and closed by the evaluator,
whose resolution moves the epoch on. Its attempt number is then missing from
the log; the order of the logged steps is what each case checks.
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
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from guide_examples import shell_commands
from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "external jobs",
    "interpreters": "release",
    "summary": (
        "an external job started from a deferring task in a DAG: the attempt identity "
        "run_context() returns in every run, the intent checkpoint keyed by run and task, "
        "re-entry after a lost acknowledgement under loss_policy retry_safe, and a recovery "
        "evaluator that resolves a lost first dispatch, on SQLite and PostgreSQL; the "
        "lane's SDK reads the identity and runs the evaluator body."
    ),
    "lanes": {
        "external_job": (),
        "postgres-external_job": ("--postgres",),
    },
}

EXAMPLE = ROOT / "examples/guides/external-job"
PAGE = "external-jobs.md"
SCHEMA = "rf_external"
DATABASE = "external"
# The guide's backend line, which the journey's copy replaces.
BACKEND = "    backend: {sqlite: state/deployment.db}\n"
ALLOW = "      allow: [established_non_start]\n"
# The hook, appended to the guide's imports, and where it goes: (anchor,
# the anchor with the hook call before it).
HOOK = '''

def hook(point):
    # Journey only: log the dispatch; when armed, report and block.
    import os as _os
    from pathlib import Path as _Path
    context = run_context()
    marks = _Path(_os.environ["JOURNEY_MARKS"])
    with (marks / "dispatches.jsonl").open("a") as log:
        log.write(json.dumps([context.run, context.task, context.attempt, point]) + "\\n")
    armed = marks / f"arm-{context.run}-{point}"
    if armed.exists():
        armed.unlink()
        with open(marks / "signal", "w") as fifo:
            fifo.write(f"{_os.getpid()}\\n")
        with open(marks / "gate") as fifo:
            fifo.read()
'''
SPLICES = (
    ("from rflow.local import Recovery, defer, recovery, run_context, task\n",
     "from rflow.local import Recovery, defer, recovery, run_context, task\n" + HOOK),
    ('        return defer(delay_ms=1, checkpoint=json.dumps({"key": key}).encode())\n',
     '        hook("intent")\n'
     '        return defer(delay_ms=1, checkpoint=json.dumps({"key": key}).encode())\n'),
    ('        accepted.write(json.dumps({"job": job, "key": key}) + "\\n")\n',
     '        accepted.write(json.dumps({"job": job, "key": key}) + "\\n")\n'
     '    hook("accepted")\n'),
    ('        job = lookup(state["key"]) or submit(state["key"], rows)\n',
     '        hook("found" if lookup(state["key"]) else "submit")\n'
     '        job = lookup(state["key"]) or submit(state["key"], rows)\n'),
    ('    done = result(state["job"])\n',
     '    hook("poll")\n'
     '    done = result(state["job"])\n'),
)


class Case:
    def __init__(self, journey, postgres):
        self.journey = journey
        self.root = journey.root / "external"
        self.project = self.root / "project"
        self.jobs = self.root / "jobs"
        self.marks = self.root / "marks"
        for directory in (self.project / "flows", self.jobs, self.marks):
            directory.mkdir(parents=True)
        for fifo in ("signal", "gate"):
            os.mkfifo(self.marks / fifo, 0o600)
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            backend = f"{{sqlite: {json.dumps(str(self.root / 'deployment.db'))}}}"
        project = (EXAMPLE / "rflow_project.yml").read_text()
        require(project.count(BACKEND) == 1, "the guide's project file names another backend")
        # The evaluator scans every second, not every 30s, so one bounded
        # worker pass sees the hold.
        require(project.count(ALLOW) == 1, "the guide's project file lost the evaluator")
        (self.project / "rflow_project.yml").write_text(
            project.replace(BACKEND, f"    backend: {backend}\n")
            .replace(ALLOW, ALLOW + "      every: 1s\n"))
        flow = (EXAMPLE / "flows/nightly.py").read_text()
        for anchor, spliced in SPLICES:
            require(flow.count(anchor) == 1, f"the guide's flow file lost: {anchor!r}")
            flow = flow.replace(anchor, spliced)
        (self.project / "flows/nightly.py").write_text(flow)
        self.env = {**journey.env, "EXTERNAL_JOBS": str(self.jobs),
                    "JOURNEY_MARKS": str(self.marks)}
        self.started = []
        self.command("deploy init", "deploy", "init", "--target", "dev")
        self.command("run --apply", "run", "--apply", "--target", "dev")

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=self.project, env=self.env, code=code, error=error)

    def json(self, *args, code=0):
        return json.loads(self.command(" ".join(map(str, args[:2])), *args, "--target", "dev",
                                       code=code))

    def accepted(self):
        path = self.jobs / "accepted.jsonl"
        lines = path.read_text().splitlines() if path.exists() else []
        return [json.loads(line)["key"] for line in lines]

    def dispatches(self, run):
        path = self.marks / "dispatches.jsonl"
        entries = map(json.loads, path.read_text().splitlines()) if path.exists() else ()
        return [(task, attempt, point) for logged, task, attempt, point in entries
                if logged == run]

    def lose(self, run, point):
        """Start run ``run``; SIGKILL its engine and body at hook ``point``."""
        (self.marks / f"arm-{run}-{point}").write_text("")
        # Held open for reading and writing: the body's open never blocks,
        # and the read below returns when it writes, or the process exits.
        fifo = os.open(self.marks / "signal", os.O_RDWR | os.O_NONBLOCK)
        cli = subprocess.Popen(
            [self.journey.flow, "run", "--target", "dev", "nightly", "--run-id", run,
             "--lease-ms", "1000"],
            cwd=self.project, env=self.env, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        self.started.append(cli)
        exited = os.pidfd_open(cli.pid)
        try:
            ready = select.poll()
            ready.register(fifo, select.POLLIN)
            ready.register(exited, select.POLLIN)
            if fifo not in dict(ready.poll()):
                require(False, f"{run}: the command exited before {point}: {cli.communicate()}")
            body = int(os.read(fifo, 64).decode().strip())
        finally:
            os.close(fifo)
            os.close(exited)
        # Held before any signal, so the id cannot name another process.
        target = os.pidfd_open(body)
        try:
            kill_engine(self, cli)
            signal.pidfd_send_signal(target, signal.SIGKILL)
            waiting = select.poll()
            waiting.register(target, select.POLLIN)
            waiting.poll()
        finally:
            os.close(target)
        cli.communicate()


def kill_engine(case, cli):
    """SIGKILL only this CLI's native engine, never its live bodies."""
    children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
    pids = children.read_text().split()
    require(len(pids) == 1, f"expected one engine child of rflow: {pids}")
    pid = int(pids[0])
    fd = os.pidfd_open(pid)
    try:
        exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
        require(exe.name == "flow-local" and exe.is_relative_to(case.journey.flow.parents[1]),
                "refusing to signal a process outside the installed engine")
        require(children.read_text().split() == pids, "the engine child changed")
        signal.pidfd_send_signal(fd, signal.SIGKILL)
    finally:
        os.close(fd)
    require(cli.wait() != 0, "the run command survived SIGKILL of its engine")


def succeeded(case, run, key):
    report = case.json("deploy", "inspect", "--run-id", run)
    tasks = report["tasks"]
    require(report["state"] == "succeeded" and tasks["transform"].get("value") == [1, 2, 3]
            and tasks["publish"].get("value") == {"published": 3}, f"{run}: {report}")
    require(case.accepted().count(key) == 1, f"{run}: acceptances {case.accepted()}")
    return report


def lost_receipt(case):
    # 1. Lost between the acceptance and the receipt checkpoint.
    case.lose("receipt", "accepted")
    require(case.accepted() == ["receipt.transform"], f"accepted: {case.accepted()}")
    case.command("run receipt", "run", "--target", "dev", "nightly", "--run-id", "receipt")
    report = succeeded(case, "receipt", "receipt.transform")
    require(case.json("recovery", "list")["holds"] == [], "a hold after re-entry")
    log = case.dispatches("receipt")
    transform = [(attempt, point) for task, attempt, point in log if task == "transform"]
    # One dispatch named the job, a later one submitted it and was lost after
    # the acceptance, a later one re-entered from the intent and found it;
    # then polls, each a later dispatch (attempt numbers a lost dispatch left
    # unlogged are skipped: see the module docstring).
    points = [point for _, point in transform]
    # "accepted" is logged by the submitting dispatch itself.
    dispatched = [attempt for attempt, point in transform if point != "accepted"]
    require(points[:4] == ["intent", "submit", "accepted", "found"]
            and all(point == "poll" for point in points[4:]) and len(transform) > 4
            and transform[1][0] == transform[2][0]
            and all(a < b for a, b in zip(dispatched, dispatched[1:])),
            f"receipt dispatches: {log}")
    require(report["tasks"]["transform"]["attempts"] == transform[-1][0],
            f"receipt attempts: {report['tasks']['transform']}")


def lost_start(case):
    # 2. Lost inside the first dispatch, before the intent commits.
    case.lose("start", "intent")
    # The tasks role only: no evaluator scan yet, so the hold is seen first.
    case.command("run start", "run", "--target", "dev", "nightly", "--run-id", "start",
                 "--role", "tasks", code=4, error="RUN_BLOCKED")
    holds = case.json("recovery", "list")["holds"]
    require([(h["run"], h["task"], h["reason"]) for h in holds]
            == [("start", "transform", "prior_dispatch_unresolved")], f"holds: {holds}")
    require("start.transform" not in case.accepted(), f"accepted: {case.accepted()}")
    # The evaluator's turn: an automation pass offers the hold, and its
    # body's lookup finds no job. Every pass must make progress.
    for _ in range(4):
        if not case.json("recovery", "list")["holds"]:
            break
        # Exit 4 while the hold is open, 0 once the evaluator closed it. The
        # idle exit keeps the worker for the evaluator's next scan.
        subprocess.run([case.journey.flow, "run", "--target", "dev", "--idle-exit", "3"],
                       cwd=case.project,
                       env=case.env, stdin=subprocess.DEVNULL, capture_output=True,
                       check=False)
    else:
        require(False, f"the evaluator left the hold: {case.json('recovery', 'list')}")
    inspected = case.json("recovery", "inspect", "--run", "start", "--task", "transform",
                          "--epoch", holds[0]["epoch"])
    require([(r["action"], r["actor"], r["automatic"]) for r in inspected["resolutions"]]
            == [("established_non_start", "evaluator:nightly.lost_start", True)]
            and inspected["hold"]["state"] == "closed", f"resolutions: {inspected}")
    case.command("run start again", "run", "--target", "dev", "nightly", "--run-id", "start")
    succeeded(case, "start", "start.transform")
    transform = [(attempt, point) for task, attempt, point in case.dispatches("start")
                 if task == "transform"]
    require([point for _, point in transform[:3]] == ["intent", "intent", "submit"]
            and transform[0][0] < transform[1][0] < transform[2][0],
            f"start dispatches: {transform}")


def as_written(journey):
    # 3. The guide's project and commands, unchanged.
    documented = shell_commands(PAGE)
    work = journey.root / "guide" / "warehouse"
    shutil.copytree(EXAMPLE, work)
    env = dict(journey.env)

    def run(line, code=0):
        require(line in documented, f"{PAGE} does not document: {line}")
        result = subprocess.run(["/bin/sh", "-c", line], cwd=work, env=env,
                                capture_output=True, text=True, check=False)
        require(result.returncode == code,
                f"{line}: exit {result.returncode}\n{result.stdout}\n{result.stderr}")
        return result.stdout

    run("mkdir jobs")
    require(f'export EXTERNAL_JOBS="$PWD/jobs"' in documented, f"{PAGE}: no EXTERNAL_JOBS")
    env["EXTERNAL_JOBS"] = str(work / "jobs")
    run("rflow run --apply --target dev nightly --run-id nightly-1")
    report = json.loads(run("rflow deploy inspect --target dev --run-id nightly-1"))
    tasks = report["tasks"]
    require(report["state"] == "succeeded" and tasks["transform"]["value"] == [1, 2, 3]
            and tasks["transform"]["attempts"] == 4
            and tasks["publish"]["value"] == {"published": 3}, f"guide run: {report}")
    page = (ROOT / "docs/runbooks" / PAGE).read_text()
    for shown in ('"value":[1,2,3]', '"value":{"published":3}', "four attempts",
                  "nightly-1.transform"):
        require(shown in page, f"{PAGE} does not show {shown}")
    accepted = [json.loads(line)["key"]
                for line in (work / "jobs/accepted.jsonl").read_text().splitlines()]
    require(accepted == ["nightly-1.transform"], f"guide acceptances: {accepted}")
    # Again: the finished run replays and nothing is submitted.
    run("rflow run --apply --target dev nightly --run-id nightly-1")
    require(len((work / "jobs/accepted.jsonl").read_text().splitlines()) == 1,
            "the replay submitted again")


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        lost_receipt(case)
        # Last: once a run is held, `rflow run --target T` exits 4.
        lost_start(case)
        if not postgres:
            as_written(journey)
    finally:
        for process in case.started:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate()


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
        with tempfile.TemporaryDirectory(prefix="rf-ext-") as temp:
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
        print(f"FAIL installed external job ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed external job ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
