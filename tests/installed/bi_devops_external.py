"""The BI devops external jobs, faults and repairs, from an exact installed wheel.

    python3 -B tests/installed/bi_devops_external.py WHEEL [--postgres]

A standing regression of a user's proof of concept (W13; names synthetic).
A fresh venv installs only the wheel; one project on a SQLite file or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 schema that the
first ``rflow run --target shared --apply`` creates (``create-schema``).
The remote system is a stand-in that journals every acceptance in
``accepted.jsonl``, with no uniqueness check, and completes a job only when
the journey writes its ``.done`` file while no worker process is alive. A
body that must be stopped reports its process id through a FIFO and blocks
on another; nothing waits on a time.

1. ``defer_graph``: a deferring task ``after`` an ordinary one, with a
   consumer of its value; ``defer_parallel``: two deferring roots in one
   flow. Both apply and their runs succeed.
2. ``external``: one flow of two entities by three dependent deferred
   stages, each stage the external-jobs pattern (``docs/runbooks/
   external-jobs.md``): its first dispatch commits an intent keyed by
   ``run_context()``'s run and task, the next submits unless the key is
   found, later ones poll; ``loss_policy="retry_safe"``, all six members of
   a two-slot named limit. Two runs are served by waves of two bounded
   workers: at most two jobs outstanding, every slot holder between waves a
   deferred stage, each stage succeeding in a later wave than its
   submission, values chained. A third run's worker is SIGKILLed, engine
   and body, after the remote system accepted ``x2``'s job and before its
   receipt committed; ``rflow run --target shared remote --run-id ext-3``
   re-enters ``x2``, finds the job by its key and finishes the run. Every
   key is accepted exactly once, across the kill.
3. ``retry``: an upstream task runs once, its consumer raises ``RetryTask``
   once and succeeds on its retry, all in one ``rflow run --target shared
   FLOW``.
4. ``rerun``: a run fails in ``clean``; after the repair ``rflow rerun
   --parent --from clean --downstream`` reuses ``raw`` (it ran once) and
   publishes once, with no manifest.
5. ``kill`` and ``crash``: a task that has submitted to the remote system
   is lost, its whole process group SIGKILLed (``kill``) or only the native
   engine, its body then released (``crash``). ``rflow run --target shared
   FLOW --run-id RUN`` holds it (``prior_dispatch_unresolved``) and exits 4
   ``RUN_BLOCKED``; a plain ``rflow run --target shared`` that touches no
   run exits 4 too (D1), its ``pending`` counting the hold, as does ``rflow
   deploy status``; nothing was submitted twice and the downstream task
   never ran. ``rflow recovery resolve --action reconcile-completion`` with
   the receipt lets the downstream task run once, and ``rflow run`` exits 0.
"""

import hashlib
import json
import os
import select
import signal
import subprocess

from bi_devops_support import IDLE, TARGET, Deployment, kill_engine, main
from local_preview import require

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "bi devops",
    "interpreters": "release",
    "summary": (
        "the user's BI devops external jobs and faults, on SQLite and PostgreSQL: deferral "
        "after a plain task and in parallel roots, two entities by three dependent "
        "deferred stages in one flow under a two-slot limit with no worker alive while the "
        "remote system works, one acceptance per key across a SIGKILL after acceptance, "
        "RetryTask, a selected rerun without a manifest, and a submission lost to a process "
        "group or engine kill held with exit 4 for every later run until it is reconciled; "
        "the lane's SDK runs the deferring bodies and reads run_context()."
    ),
    "lanes": {
        "bi_devops_external": (),
        "postgres-bi_devops_external": ("--postgres",),
    },
}

# The remote system's client and the journey's hook. Every flow file starts
# with it. ``hook(point)``, when the journey armed ``arm-RUN-TASK-POINT``,
# writes the body's pid to the ``signal`` FIFO and blocks reading ``gate``.
REMOTE = '''\
import json
import os
import uuid
from pathlib import Path

from rflow.local import RetryTask, defer, run_context, task

infer_inputs = True
JOBS = Path(os.environ["BI_DEVOPS_JOBS"])
MARKS = Path(os.environ["BI_DEVOPS_AUDIT"])


def journal(name, line):
    fd = os.open(name, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, (json.dumps(line) + "\\n").encode())
    finally:
        os.close(fd)


def hook(point):
    context = run_context()
    journal(MARKS / "dispatches.jsonl", [context.run, context.task, context.attempt, point])
    armed = MARKS / f"arm-{context.run}-{context.task}-{point}"
    if armed.exists():
        armed.unlink()
        with open(MARKS / "signal", "w") as fifo:
            fifo.write(f"{os.getpid()}\\n")
        with open(MARKS / "gate") as fifo:
            fifo.read()


def submit(key, received):
    """Accept a job; a second call under one key starts a second job."""
    job = uuid.uuid4().hex
    (JOBS / f"{job}.json").write_text(json.dumps({"key": key, "received": received}))
    journal(JOBS / "accepted.jsonl", {"job": job, "key": key})
    return job


def lookup(key):
    path = JOBS / "accepted.jsonl"
    lines = path.read_text().splitlines() if path.exists() else []
    found = [entry["job"] for entry in map(json.loads, lines) if entry["key"] == key]
    return found[0] if found else None


def done(job):
    return (JOBS / f"{job}.done").exists() or (JOBS / "autodone").exists()
'''
# 1. Deferral after an ordinary task, and in two parallel roots.
STAGES_FLOW = '''

@task
def begin():
    return 1


@task(after=["begin"], deferral="checkpoint_v1")
def landing(begin, *, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=b"1")
    return begin + int(checkpoint)


@task
def report(landing):
    return landing * 10
'''
PARALLEL_FLOW = "".join(f'''

@task(deferral="checkpoint_v1")
def poll{n}(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=1, checkpoint=b"{n}")
    return int(checkpoint)
''' for n in range(2))
# 2. Two entities by three deferred stages, each one external job.
STAGE = '''

def stage(parent, checkpoint):
    if checkpoint is None:
        # Name the job before anything leaves the process.
        context = run_context()
        hook("intent")
        return defer(delay_ms=1, checkpoint=json.dumps(
            {"key": f"{context.run}.{context.task}"}).encode())
    state = json.loads(checkpoint)
    if "job" not in state:
        found = lookup(state["key"])
        hook("found" if found else "submit")
        state["job"] = found or submit(state["key"], parent)
        hook("accepted")
        return defer(delay_ms=1, checkpoint=json.dumps(state).encode())
    if not done(state["job"]):
        return defer(delay_ms=1, checkpoint=checkpoint)
    return parent + ">" + run_context().task
'''
CHAIN = '''

@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def {e}1(*, checkpoint):
    return stage("{e}", checkpoint)


@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def {e}2({e}1, *, checkpoint):
    return stage({e}1, checkpoint)


@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def {e}3({e}2, *, checkpoint):
    return stage({e}2, checkpoint)
'''
REMOTE_FLOW = STAGE + CHAIN.format(e="x") + CHAIN.format(e="y")
STAGE_NAMES = ("x1", "x2", "x3", "y1", "y2", "y3")
# 3. An explicit retry.
RETRY_FLOW = '''

@task
def upstream():
    journal(MARKS / "upstream", 1)
    return 42


@task(retry={"max_retries": 1, "delay_ms": 1})
def transient(upstream):
    journal(MARKS / "attempts", upstream)
    if len((MARKS / "attempts").read_text().splitlines()) == 1:
        raise RetryTask("the remote system asked for a retry")
    return upstream
'''
# 4. A selected rerun after a repair.
REPAIR_FLOW = '''

@task
def raw():
    journal(MARKS / "raw", 1)
    return 40


@task
def clean(raw):
    if not (MARKS / "repaired").exists():
        raise ValueError("the source rows are not repaired")
    return raw + 2


@task
def catalog(clean):
    journal(MARKS / "published", clean)
    return clean
'''
# 5. A submission whose worker is lost before it returns.
UNCERTAIN_FLOW = '''

@task
def send():
    receipt = submit(run_context().run + ".send", 0)
    hook("accepted")
    return receipt


@task
def publish(send):
    submit(run_context().run + ".publish", send)
    return send
'''
PROJECT = '''\
limits:
  remote-pool:
    slots: 2
    tasks: [remote.x1, remote.x2, remote.x3, remote.y1, remote.y2, remote.y3]
'''
# Waves that each must make progress; far more than the stages need.
WAVES = 60


class Case(Deployment):
    def __init__(self, journey, postgres):
        flows = {name: REMOTE + text for name, text in (
            ("stages", STAGES_FLOW), ("parallel", PARALLEL_FLOW), ("remote", REMOTE_FLOW),
            ("retrying", RETRY_FLOW), ("repair", REPAIR_FLOW), ("uncertain", UNCERTAIN_FLOW))}
        self.jobs = journey.root / "biexternal-jobs"
        self.jobs.mkdir()
        journey.env["BI_DEVOPS_JOBS"] = str(self.jobs)
        super().__init__(journey, postgres, "biexternal", flows, extra=PROJECT)
        for fifo in ("signal", "gate"):
            os.mkfifo(self.audit / fifo, 0o600)

    def accepted(self):
        path = self.jobs / "accepted.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] \
            if path.exists() else []

    def settle(self, draining):
        # The remote system finishes every job, the drain's too, at once.
        autodone = self.jobs / "autodone"
        if draining:
            autodone.write_text("")
        else:
            autodone.unlink()

    def keys(self):
        return [entry["key"] for entry in self.accepted()]

    def outstanding(self):
        return [entry["job"] for entry in self.accepted()
                if not (self.jobs / f"{entry['job']}.done").exists()]

    def complete(self):
        """The remote system finishes every outstanding job; no worker is alive."""
        for job in self.outstanding():
            (self.jobs / f"{job}.done").write_text("")

    def wave(self):
        self.workers(2, "--slots", "2", "--max-items", "3")

    def states(self, run):
        return {name: task["state"] for name, task in self.inspect(run)["tasks"].items()}

    def dispatches(self, run):
        path = self.audit / "dispatches.jsonl"
        entries = map(json.loads, path.read_text().splitlines()) if path.exists() else ()
        return [(task, attempt, point) for logged, task, attempt, point in entries
                if logged == run]

    def lose(self, args, run, task, point, whole_group):
        """Start ``rflow ARGS``; when ``run``'s ``task`` reaches ``point``,
        SIGKILL its native engine, then its body and the command (the host
        is lost), or release the body (only the engine crashed); return once
        the body has exited."""
        (self.audit / f"arm-{run}-{task}-{point}").write_text("")
        fifo = os.open(self.audit / "signal", os.O_RDWR | os.O_NONBLOCK)
        cli = self.start(*args)
        exited = os.pidfd_open(cli.pid)
        try:
            ready = select.poll()
            ready.register(fifo, select.POLLIN)
            ready.register(exited, select.POLLIN)
            if fifo not in dict(ready.poll()):
                require(False, f"{run}: the command exited before {task} {point}: "
                               f"{cli.communicate()}")
            body = int(os.read(fifo, 64).decode().strip())
        finally:
            os.close(fifo)
            os.close(exited)
        target = os.pidfd_open(body)
        try:
            # The engine first, so nothing it sees afterwards is recorded.
            kill_engine(self.journey, cli)
            if whole_group:
                signal.pidfd_send_signal(target, signal.SIGKILL)
                os.killpg(cli.pid, signal.SIGKILL)
            else:
                # The orphaned body returns; nothing it returns is recorded.
                with open(self.audit / "gate", "w"):
                    pass
            waiting = select.poll()
            waiting.register(target, select.POLLIN)
            waiting.poll()
        finally:
            os.close(target)
        cli.communicate()
        require(cli.returncode != 0, f"{run}: the command survived the kill")


def deferral(case):
    case.command("run stages", "run", "--target", TARGET, "stages", "--run-id", "graph")
    report = case.inspect("graph")
    tasks = report["tasks"]
    require(report["state"] == "succeeded" and tasks["landing"]["value"] == 2
            and tasks["landing"]["attempts"] == 2 and tasks["report"]["value"] == 20,
            f"defer_graph: {report}")
    case.command("run parallel", "run", "--target", TARGET, "parallel", "--run-id", "roots")
    report = case.inspect("roots")
    require(report["state"] == "succeeded"
            and [report["tasks"][f"poll{n}"]["value"] for n in range(2)] == [0, 1]
            and all(report["tasks"][f"poll{n}"]["attempts"] == 2 for n in range(2)),
            f"defer_parallel: {report}")


def external(case):
    runs = ("ext-1", "ext-2")
    for run in runs:
        case.submit("remote", run)
    peak, parked, appeared, succeeded = 0, False, {}, {}
    for wave in range(WAVES):
        before = (len(case.accepted()), {run: case.states(run) for run in runs})
        case.wave()
        outstanding = case.outstanding()
        peak = max(peak, len(outstanding))
        require(len(outstanding) <= 2, f"wave {wave}: {len(outstanding)} jobs outstanding")
        for entry in case.accepted():
            appeared.setdefault(entry["key"], wave)
        states = {run: case.states(run) for run in runs}
        for run in runs:
            for name in STAGE_NAMES:
                if states[run][name] == "succeeded":
                    succeeded.setdefault(f"{run}.{name}", wave)
        holders = case.json("limits", "show", "remote-pool")["holders"]
        require(len(holders) <= 2, f"wave {wave}: limit holders {holders}")
        for holder in holders:
            require(states[holder["run"]][holder["task"]] == "deferred",
                    f"wave {wave}: a slot holder is not deferred: {holder}")
        parked = parked or len(holders) == 2
        if all(case.inspect(run)["state"] == "succeeded" for run in runs):
            break
        require((len(case.accepted()), states) != before or outstanding,
                f"wave {wave} made no progress: {states}")
        case.complete()
    else:
        require(False, f"the runs did not finish in {WAVES} waves")
    require(peak == 2 and parked, f"the limit never held two deferred stages (peak {peak})")
    for run in runs:
        tasks = case.inspect(run)["tasks"]
        require(tasks["x3"]["value"] == "x>x1>x2>x3" and tasks["y3"]["value"] == "y>y1>y2>y3",
                f"{run}: {tasks}")
    for key, wave in succeeded.items():
        require(wave > appeared[key], f"{key} succeeded in the wave that submitted it")
    received = {entry["key"]: json.loads((case.jobs / f"{entry['job']}.json").read_text())
                ["received"] for entry in case.accepted()}
    require(received["ext-1.x3"] == "x>x1>x2" and received["ext-2.y1"] == "y",
            f"received: {received}")

    # A kill after x2's acceptance, before its receipt commits. From here
    # the remote system finishes each job by the time it is polled.
    (case.jobs / "autodone").write_text("")
    args = ("run", "--target", TARGET, "remote", "--run-id", "ext-3", "--lease-ms", "1000",
            "--slots", "1")
    case.lose(args, "ext-3", "x2", "accepted", whole_group=True)
    require(case.keys().count("ext-3.x2") == 1, f"accepted: {case.keys()}")
    case.command("run ext-3 again", *args[:6])
    require(case.inspect("ext-3")["state"] == "succeeded", f"ext-3: {case.states('ext-3')}")
    x2 = [(attempt, point) for task, attempt, point in case.dispatches("ext-3") if task == "x2"]
    require(x2[:4] == [(1, "intent"), (2, "submit"), (2, "accepted"), (3, "found")],
            f"ext-3 x2 dispatches: {x2}")
    keys = case.keys()
    expected = sorted(f"{run}.{name}" for run in (*runs, "ext-3") for name in STAGE_NAMES)
    require(sorted(keys) == expected, f"acceptances: {sorted(keys)}")
    require(case.json("recovery", "list")["holds"] == [], "a hold after re-entry")


def retry(case):
    case.command("run retrying", "run", "--target", TARGET, "retrying", "--run-id", "retry")
    report = case.inspect("retry")
    tasks = report["tasks"]
    require(report["state"] == "succeeded" and tasks["transient"]["value"] == 42
            and tasks["transient"]["retries_used"] == 1, f"retry: {report}")
    require((case.audit / "upstream").read_text() == "1\n", "upstream ran more than once")
    require((case.audit / "attempts").read_text() == "42\n42\n", "attempts")


def rerun(case):
    case.command("run repair", "run", "--target", TARGET, "repair", "--run-id", "parent",
                 code=1, error="RUN_FAILED")
    require(not (case.audit / "published").exists(), "published before the repair")
    (case.audit / "repaired").write_text("")
    case.command("rerun", "rerun", "flows/repair.py", "--parent", "parent", "--from", "clean",
                 "--downstream", "--run-id", "child", "--target", TARGET)
    case.run("drain the rerun")
    report = case.inspect("child")
    require(report["state"] == "succeeded" and report["tasks"]["catalog"]["value"] == 42,
            f"rerun: {report}")
    require((case.audit / "raw").read_text() == "1\n", "raw ran again")
    require((case.audit / "published").read_text() == "42\n", "published")


def lost(case, run, whole_group):
    args = ("run", "--target", TARGET, "uncertain", "--run-id", run, "--lease-ms", "1000")
    case.lose(args, run, "send", "accepted", whole_group)
    require(case.keys().count(f"{run}.send") == 1, f"{run}: {case.keys()}")
    _, err = case.command_both(f"run {run} after the loss", *args[:6], code=4,
                               error="RUN_BLOCKED")
    holds = [(h["run"], h["task"], h["reason"]) for h in case.json("recovery", "list")["holds"]]
    require(holds == [(run, "send", "prior_dispatch_unresolved")], f"{run}: holds {holds}")
    # D1: a run that touches none of the held run's work exits 4 as well.
    for attempt in range(2):
        out = case.command(f"plain run {attempt}", "run", "--target", TARGET, code=4,
                           error="RUN_BLOCKED")
        pending = [json.loads(line) for line in out.splitlines() if '"exited"' in line][0]
        require(pending["pending"]["held"] == 1 and pending["pending"]["blocked_runs"] == 1,
                f"{run}: pending {pending['pending']}")
    status = case.json("deploy", "status")
    require(status["pending"]["held"] == 1 and status["pending"]["blocked_runs"] == 1,
            f"{run}: deploy status {status['pending']}")
    require(f"{run}.publish" not in case.keys(), f"{run}: downstream ran")
    [receipt] = [entry["job"] for entry in case.accepted() if entry["key"] == f"{run}.send"]
    [hold] = case.json("recovery", "list")["holds"]
    # The assessment relied on: the remote system's journal line for the key.
    [line] = [line for line in (case.jobs / "accepted.jsonl").read_text().splitlines()
              if json.loads(line)["key"] == f"{run}.send"]
    evidence = "sha256:" + hashlib.sha256(line.encode()).hexdigest()
    case.json("recovery", "resolve", "--run", run, "--task", "send", "--epoch",
              str(hold["epoch"]), "--action", "reconcile-completion",
              "--value", json.dumps(receipt), "--evidence", evidence, "--actor", "journey",
              "--explanation", "the remote system accepted the job under its key")
    drained = case.run(f"after resolving {run}")
    require(drained["pending"] == IDLE, f"{run}: pending {drained['pending']}")
    report = case.inspect(run)
    require(report["state"] == "succeeded" and report["tasks"]["publish"]["value"] == receipt,
            f"{run}: {report}")
    require(case.keys().count(f"{run}.send") == 1 and case.keys().count(f"{run}.publish") == 1,
            f"{run}: {case.keys()}")


def body(journey, postgres):
    case = Case(journey, postgres)
    try:
        for step in (deferral, external, retry, rerun):
            case.step(step)
        lost(case, "kill", whole_group=True)
        lost(case, "crash", whole_group=False)
    finally:
        case.stop_started()


if __name__ == "__main__":
    raise SystemExit(main(__doc__, "BI devops external jobs", body))
