"""Checkpoint deferral on any task of a flow, from an exact installed wheel.

    python3 -B tests/installed/engine_deferred_chains.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey applies a project to a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment. Every task that waits for the external system declares
``deferral="checkpoint_v1"``; the external system is a directory of job
files that only the journey completes, while no worker process is alive.
Through the installed ``rflow``:

1. ``chains`` (the regression of the BI devops feedback, F4): two entities
   by three deferred stages in one flow. Each stage takes its parent's
   value as an input, submits one job on its first dispatch and defers
   with the job id as its checkpoint, then polls by deferring until the
   job is done. ``b3`` also runs ``after`` ``a1``; ``b2`` raises
   ``RetryTask`` once from its continuation and retries under its retry
   policy; ``a3`` records an asset; and ``report`` defers too, after both
   last stages under ``trigger_rule="all_done"``. All six stages are
   members of the named limit ``pool`` (``slots: 2``). Two runs are
   submitted and served by waves of two bounded ``rflow run --target T
   --max-items N`` processes. Between waves no worker is alive and the
   journey completes the outstanding jobs. At most two jobs are
   outstanding at once. Between waves ``rflow limits show pool`` names at
   most two holders, each a ``deferred`` stage (the slot is held across
   the deferral, in no process), and at some point two. Twelve distinct
   jobs are submitted, each with its parent's value. The retry re-enters
   the same job. Each stage succeeds in a later wave than the one that
   submitted its job, and both runs succeed with the chained values.
2. ``rflow rerun --parent`` from ``a2``: ``a1`` is bound, ``a2`` and ``a3``
   start again with no checkpoint and submit one new job each.
3. ``ledger``: a deferring task with an input and a resource; the resource
   opens and closes around each of its two segments.
4. ``days``: the deferring task records a daily partitioned asset; a
   backfill of three days in chunks of two runs two members whose task
   submits one job per member and sees only its keys; the campaign
   completes with all three days consumed.
5. ``losses``: one worker (``--lease-ms 1000``) is SIGKILLed while
   ``early``, a deferring consumer, is inside its first segment and
   ``late`` inside its continuation, both ``loss_policy="retry_safe"``.
   The next ``rflow run --target T --run-id`` re-enters ``late`` from its
   committed checkpoint with the same input on epoch 3, holds ``early``
   (a lost first segment has nothing to re-enter) and exits 4 with
   ``RUN_BLOCKED``; ``rflow recovery list`` names it, and no job was
   submitted twice.

Every wait polls a condition, bounded by the process that can make it true
or by a number of waves that each must make progress.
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
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "deferral in a task graph",
    "interpreters": "release",
    "summary": (
        "checkpoint deferral on any task: the engine's claim, defer and re-entry with pinned "
        "inputs, a named limit's slot held across a deferral, retry and loss policy beside "
        "it, and a deferring partitioned asset in a backfill, on SQLite and PostgreSQL; the "
        "lane's SDK lowers the declarations and its worker passes inputs and the checkpoint "
        "together."
    ),
    "lanes": {
        "engine_deferred_chains": (),
        "postgres-engine_deferred_chains": ("--postgres",),
    },
}

SCHEMA = "rf_deferred"
DATABASE = "deferred"
PROJECT = """\
version: 1
name: deferred
default-target: shared
targets:
  shared:
    backend: {backend}
limits:
  pool:
    slots: 2
    tasks: [chains.a1, chains.a2, chains.a3, chains.b1, chains.b2, chains.b3]
"""
# The external system: a job is a file `ID.json` naming its stage and the
# value the stage received; the journey writes `ID.done` to complete it.
# Each flow file starts with this client.
EXTERNAL = """\
import json
import time
import uuid
from pathlib import Path

from rflow.local import RetryTask, asset, daily, defer, partition_keys, resource, task

JOBS = Path({jobs!r})


def submit(stage, received):
    job = stage + "-" + uuid.uuid4().hex
    (JOBS / (job + ".json")).write_text(json.dumps({{"stage": stage, "received": received}}))
    return job.encode()


def done(checkpoint):
    return (JOBS / (checkpoint.decode() + ".done")).exists()


def stage(name, parent, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=submit(name, parent))
    if not done(checkpoint):
        return defer(delay_ms=1, checkpoint=checkpoint)
    return parent + ">" + name
"""
CHAINS = """\
infer_inputs = True
MARKS = Path({marks!r})


@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def a1(*, checkpoint):
    return stage("a1", "a", checkpoint)


@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def a2(a1, *, checkpoint):
    return stage("a2", a1, checkpoint)


@task(deferral="checkpoint_v1", loss_policy="retry_safe", assets=["ext:chain_a"])
def a3(a2, *, checkpoint):
    return stage("a3", a2, checkpoint)


@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def b1(*, checkpoint):
    return stage("b1", "b", checkpoint)


@task(deferral="checkpoint_v1", retry={{"delay_ms": 1}})
def b2(b1, *, checkpoint):
    value = stage("b2", b1, checkpoint)
    # The first continuation that finds its job done fails once: the retry
    # re-enters the same checkpoint.
    marker = MARKS / ("b2-" + checkpoint.decode()) if checkpoint else None
    if type(value) is str and not marker.exists():
        marker.write_text("failed once")
        raise RetryTask("the external system dropped the reply")
    return value


@task(deferral="checkpoint_v1", loss_policy="retry_safe", after=["a1"])
def b3(b2, *, checkpoint):
    return stage("b3", b2, checkpoint)


@task(deferral="checkpoint_v1", after=["a3", "b3"], trigger_rule="all_done")
def report(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=b"reported")
    return checkpoint.decode()
"""
# A deferring task with a resource (resources and assets do not share a
# plan, so it is a flow of its own).
LEDGER = """\
infer_inputs = True
MARKS = Path({marks!r})


class Ledger:
    def __enter__(self):
        return MARKS / "ledger"

    def __exit__(self, *exc):
        with (MARKS / "ledger").open("a") as ledger:
            ledger.write("closed\\n")


@resource
def ledger():
    return Ledger()


@task
def seed():
    return 3


@task(deferral="checkpoint_v1", resources={{"log": "ledger"}})
def note(seed, log, *, checkpoint):
    with log.open("a") as out:
        out.write(("submit" if checkpoint is None else "finish") + "\\n")
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=str(seed).encode())
    return int(checkpoint) * 2
"""
LOSSES = """\
infer_inputs = True
MARKS = Path({marks!r})


def block(name):
    # Held until the journey has killed the worker; no time budget of its own.
    (MARKS / (name + ".blocked")).write_text("")
    while not (MARKS / "release").exists():
        time.sleep(0.01)
    (MARKS / (name + ".returned")).write_text("")


@task
def seed():
    return 7


@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def early(seed, *, checkpoint):
    submit("early", seed)
    block("early")
    return defer(delay_ms=1, checkpoint=b"never committed")


@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def late(seed, *, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=submit("late", seed))
    if not (MARKS / "late.blocked").exists():
        block("late")
    return seed * 6
"""
DAYS = """\
# {marks}
orders = asset("ext:orders", partitions=daily(), start="2026-11-01")


@task(assets=["ext:orders"], deferral="checkpoint_v1", loss_policy="retry_safe")
def load(*, checkpoint):
    keys = partition_keys(orders)
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=submit("load", keys))
    if not done(checkpoint):
        return defer(delay_ms=1, checkpoint=checkpoint)
    return {{key: len(keys) for key in keys}}


@task(after=["load"], trigger_rule="all_done", deferral="checkpoint_v1")
def notify(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=b"sent")
    return 1
"""
STAGES = ("a1", "a2", "a3", "b1", "b2", "b3")
# A wave that makes no progress fails the journey; this many waves are far
# more than the stages need.
WAVES = 60


class Case:
    def __init__(self, journey, postgres):
        self.journey = journey
        self.root = journey.root / "deferred"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.jobs = self.root / "jobs"
        self.marks = self.root / "marks"
        for directory in (self.jobs, self.marks):
            directory.mkdir()
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            backend = f"{{sqlite: {json.dumps(str(self.root / 'deployment.db'))}}}"
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
        flows = self.project / "flows"
        # Each flow carries its own copy of the external system's client.
        external = EXTERNAL.format(jobs=str(self.jobs))
        for name, text in (("chains", CHAINS), ("losses", LOSSES), ("days", DAYS),
                           ("ledger", LEDGER)):
            (flows / f"{name}.py").write_text(external + "\n\n" + text.format(marks=str(self.marks)))
        self.env = journey.env
        self.started = []
        self.command("deploy init", "deploy", "init", "--target", "shared")
        self.command("run --apply", "run", "--apply", "--target", "shared")

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=self.project, env=self.env, code=code, error=error)

    def json(self, *args, code=0):
        return json.loads(self.command(" ".join(map(str, args[:2])), *args, "--target",
                                       "shared", code=code))

    def start(self, *args):
        process = subprocess.Popen(
            [self.journey.flow, *map(str, args), "--target", "shared"], cwd=self.project,
            env=self.env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, start_new_session=True)
        self.started.append(process)
        return process

    def finish(self, process, codes=(0,)):
        out, err = process.communicate()
        if process.returncode not in codes:
            runs = sorted({line.split()[3] for line in err.decode().splitlines()
                           if line.startswith("rflow: RUN_")})
            reports = [self.inspect(run) for run in runs]
            require(False, f"{process.args[1:3]}: exit {process.returncode}\n{err!r}\n{reports}")
        return out, err

    def inspect(self, run, *extra):
        return self.json("deploy", "inspect", "--run-id", run, *extra)

    def submitted(self):
        """Every job submitted so far: id -> (stage, received, done)."""
        return {path.stem: (*json.loads(path.read_text()).values(),
                            path.with_suffix(".done").exists())
                for path in sorted(self.jobs.glob("*.json"))}

    def outstanding(self):
        return [job for job, (_, _, done) in self.submitted().items() if not done]

    def complete(self):
        """The external system finishes every outstanding job; no worker is alive."""
        for job in self.outstanding():
            (self.jobs / (job + ".done")).write_text("")

    def wave(self, *extra):
        """Two bounded workers at once, each exiting after a few claims."""
        workers = [self.start("run", "--slots", "2", "--max-items", "3", *extra)
                   for _ in range(2)]
        for worker in workers:
            self.finish(worker)

    def states(self, run):
        return {name: task["state"] for name, task in self.inspect(run)["tasks"].items()}


def chains(case):
    # 1. Two runs of two chains of three deferred stages under two slots.
    runs = ("chain-1", "chain-2")
    for run in runs:
        case.json("deploy", "submit", "--flow", "chains", "--run-id", run)
    peak, saw_parked, appeared, succeeded = 0, False, {}, {}
    for wave in range(WAVES):
        before = (len(case.submitted()), {run: case.states(run) for run in runs})
        case.wave()
        outstanding = case.outstanding()
        peak = max(peak, len(outstanding))
        require(len(outstanding) <= 2, f"wave {wave}: {len(outstanding)} jobs outstanding")
        for job in case.submitted():
            appeared.setdefault(job, wave)
        states = {run: case.states(run) for run in runs}
        for run in runs:
            for name in STAGES:
                if states[run][name] == "succeeded":
                    succeeded.setdefault((run, name), wave)
        shown = case.json("limits", "show", "pool")
        holders = shown["holders"]
        require(len(holders) <= 2, f"wave {wave}: limit holders {holders}")
        # Between waves no process runs: a holder is a deferred stage.
        for holder in holders:
            require(states[holder["run"]][holder["task"]] == "deferred",
                    f"wave {wave}: a slot holder is not deferred: {holder} {states}")
        if len(holders) == 2:
            saw_parked = True
        if all(case.inspect(run)["state"] == "succeeded" for run in runs):
            break
        require((len(case.submitted()), states) != before or outstanding,
                f"wave {wave} made no progress: {states}")
        case.complete()
    else:
        require(False, f"the runs did not finish in {WAVES} waves")
    require(peak == 2 and saw_parked,
            f"the limit never held two deferred slots (peak {peak})")
    jobs = case.submitted()
    stages = sorted(stage for stage, _, _ in jobs.values())
    require(stages == sorted(STAGES * 2), f"submissions: {stages}")
    for job, (stage, received, _) in jobs.items():
        expected = {"a1": "a", "b1": "b"}.get(stage)
        parent = {"a2": "a1", "a3": "a2", "b2": "b1", "b3": "b2"}.get(stage)
        if expected is None:
            expected = ">".join(["a" if parent[0] == "a" else "b",
                                 *[f"{parent[0]}{n}" for n in range(1, int(parent[1]) + 1)]])
        require(received == expected, f"{job}: received {received!r}, expected {expected!r}")
    for run in runs:
        report = case.inspect(run)
        require(report["state"] == "succeeded", f"{run}: {report['state']}")
        tasks = report["tasks"]
        values = {name: task.get("value") for name, task in tasks.items()}
        require(values["a2"] == "a>a1>a2" and values["b3"] == "b>b1>b2>b3"
                and values["report"] == "reported", f"{run}: values {values}")
        # a3 records its value as the asset: the JSON string "a>a1>a2>a3".
        materialized = tasks["a3"]["materializations"]["ext:chain_a"]
        require(materialized["size"] == len('"a>a1>a2>a3"'), f"{run}/a3: {materialized}")
        # Each stage deferred at least once (submit, then poll to done).
        for name in STAGES:
            require(tasks[name]["attempts"] >= 2, f"{run}/{name}: {tasks[name]}")
        require(tasks["b2"]["retries_used"] == 1, f"{run}/b2 did not retry: {tasks['b2']}")
    # Each stage succeeded in a later process than the one that submitted.
    for (run, name), wave in succeeded.items():
        first = min(appeared[job] for job, (stage, _, _) in jobs.items() if stage == name)
        require(wave > first, f"{run}/{name} succeeded in the wave that submitted it")


def rerun(case):
    # 2. A linked rerun from a deferring stage starts it without a checkpoint.
    before = set(case.submitted())
    case.command("rerun", "rerun", "flows/chains.py", "--parent", "chain-1", "--run-id",
                 "chain-1-again", "--from", "a2", "--downstream", "--target", "shared",
                 "--slots", "0")
    for wave in range(WAVES):
        case.wave()
        if case.inspect("chain-1-again")["state"] == "succeeded":
            break
        case.complete()
    else:
        require(False, "the rerun did not finish")
    new = sorted(case.submitted()[job][0] for job in set(case.submitted()) - before)
    require(new == ["a2", "a3"], f"the rerun submitted {new}")
    report = case.inspect("chain-1-again")
    tasks = report["tasks"]
    require(tasks["a1"]["attempts"] == 0 and tasks["a2"]["value"] == "a>a1>a2"
            and "ext:chain_a" in tasks["a3"]["materializations"], f"rerun: {tasks}")


def resources(case):
    # A deferring task's resource opens and closes around each segment.
    case.finish(case.start("run", "--run-id", "noted", "ledger"))
    report = case.inspect("noted")
    require(report["state"] == "succeeded" and report["tasks"]["note"]["value"] == 6,
            f"ledger: {report}")
    ledger = (case.marks / "ledger").read_text().split()
    require(ledger == ["submit", "closed", "finish", "closed"], f"resource ledger: {ledger}")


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
    require(cli.wait() != 0, "the worker survived SIGKILL of its engine")


def losses(case):
    # 3. A lost first segment is held; a lost continuation re-enters.
    case.json("deploy", "submit", "--flow", "losses", "--run-id", "lose")
    worker = case.start("worker", "--lease-ms", "1000", "--slots", "3", "--once")
    marks = [case.marks / "early.blocked", case.marks / "late.blocked"]
    try:
        while not all(mark.exists() for mark in marks):
            require(worker.poll() is None, "the worker exited before both bodies blocked")
            time.sleep(0.05)
        kill_engine(case, worker)
    finally:
        (case.marks / "release").write_text("")
        if worker.poll() is None:
            os.killpg(worker.pid, signal.SIGKILL)
        worker.communicate()
    for name in ("early", "late"):
        while not (case.marks / f"{name}.returned").exists():  # the orphan returns once released
            time.sleep(0.01)
    _, err = case.finish(case.start("run", "--run-id", "lose", "losses"), codes=(4,))
    require(b"RUN_BLOCKED" in err, f"run after the loss: {err!r}")
    report = case.inspect("lose")
    tasks = report["tasks"]
    # late: the deferral (epoch 1), the lost continuation (2), its re-entry
    # from the committed checkpoint (3); early: only the lost first segment.
    require(report["state"] == "blocked" and tasks["early"]["state"] == "held"
            and tasks["early"]["attempts"] == 1 and tasks["late"]["value"] == 42
            and tasks["late"]["attempts"] == 3, f"after the loss: {tasks}")
    holds = case.json("recovery", "list")["holds"]
    require([(h["run"], h["task"], h["reason"]) for h in holds]
            == [("lose", "early", "prior_dispatch_unresolved")], f"recovery list: {holds}")
    lost = sorted(case.submitted()[job][:2] for job in case.submitted()
                  if case.submitted()[job][0] in ("early", "late"))
    require(lost == [("early", 7), ("late", 7)], f"loss submissions: {lost}")


def days(case):
    # 4. A deferring partitioned asset task in a backfill.
    before = set(case.submitted())
    case.json("backfills", "create", "days", "--partitions", "2026-11-01..2026-11-03",
              "--chunk", "2", "--name", "deferred-days")
    for wave in range(WAVES):
        case.wave()
        shown = case.json("backfills", "show", "deferred-days")
        if shown["backfill"]["state"] == "completed":
            break
        case.complete()
    else:
        require(False, "the backfill did not complete")
    coverage = shown["coverage"]
    require((shown["backfill"]["consumed"], coverage["requests"], coverage["succeeded"])
            == (3, 2, 2), f"backfill: {coverage}")
    loads = sorted(case.submitted()[job][1] for job in set(case.submitted()) - before)
    require(loads == [["2026-11-01", "2026-11-02"], ["2026-11-03"]], f"load jobs: {loads}")


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        chains(case)
        rerun(case)
        resources(case)
        days(case)
        # Last: once a run is held, `rflow run --target T` exits 4.
        losses(case)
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
        with tempfile.TemporaryDirectory(prefix="rf-dfc-") as temp:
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
        print(f"FAIL installed deferred chains ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed deferred chains ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
