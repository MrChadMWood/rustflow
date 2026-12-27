"""Single-host installed fault boundaries for ordinary tasks.

Lanes (select exactly one, optionally with ``--postgres``):

* ``--cancel-race``: cancellation races the body's return and native acceptance
  on fresh stores. Every task has one defined winner, the cancel acknowledgement
  agrees with the durable state, and a dispatched task is never reported as a
  completed (``cancelled``) cancellation.
* ``--run-cancel-race``: a run-wide ``rflow cancel --run`` races the return and
  acceptance of a running body while an accepted root, a never-started
  dependent and a queued independent task exist. Each task keeps its defined
  per-task winner, never-started tasks never start, and neither the
  acknowledgement nor inspection reports a completed (``cancelled``) run when
  any completion won or a dispatched result is held.
* ``--paused-worker``: SIGSTOP the installed native coordinator while its body
  runs, let its claim expire, continue the run from a second process (default
  Hold, or opted-in retry-safe replacement), then SIGCONT the original. Its old
  result is never accepted and the current outcome is unchanged.
* ``--backend-loss`` (PostgreSQL only): crash or freeze the disposable server
  while a body runs. The worker does not publish, does not report success and
  does not start dependents; after the server returns the original attempt is
  held (or its exact commit is found), never silently repeated.

Process-level fault injection only, on one Linux host.

Plain plans run on the execution engine (stage 2): a dispatched task's
cancellation is acknowledged ``held_for_recovery``, a claim is a 15 s lease
(``attempt.lease_until_ms``) and receipts are ``acceptance`` rows. The
retry-safe paused-worker case declares ``loss_policy`` and so keeps its old
route (``legacy_facets``) and its old tables until stage 5.
"""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep, time_ns

from local_preview import (
    NO_VALUE, ROOT, SENTINELS, check_report, command, pid_owner, require, without_hold_guidance,
)
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

BARRIER = '''\
from os import getcwd, getpid
from pathlib import Path
from time import sleep

from rflow.local import task


def mark(name):
    with Path(name).open("ab") as marker:
        marker.write(b"once\\n")


def gate(name):
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    while not Path("release").exists():
        getcwd()
        sleep(0.002)
'''

RACE = BARRIER + '''

@task
def target():
    mark("target.entered")
    gate("target")
    mark("target.returned")
    return 11


@task(inputs={"value": "target"})
def child(value):
    mark("child.effect")
    return value + 1
'''

# The producer returns a value unique to each execution, so the accepted value
# identifies which execution won.
PAUSED = BARRIER + '''

@task
def a_seed():
    mark("a_seed.effect")
    return False


@task(inputs={{"flag": "a_seed"}}{options})
def producer(flag):
    assert flag is False
    mark("producer.effect")
    count = len(Path("producer.effect").read_bytes().splitlines())
    Path("producer.%d.pid" % count).write_text(str(getpid()), encoding="ascii")
    gate("producer")
    mark("producer.returned")
    return 100 + count


@task(inputs={{"value": "producer"}})
def consumer(value):
    mark("consumer.effect")
    return value


@task(inputs={{"flag": "a_seed"}})
def z_independent(flag):
    mark("z_independent.effect")
    return 42
'''

# Engine lease (DESIGN.md 4.4); the old route's claim was 35 s.
ENGINE_LEASE_MS = 15_000
OLD_LEASE_MS = 35_000
LEASE_MS = OLD_LEASE_MS  # the larger bound, for budgets that must cover both
# Dispatched-task outcomes of the engine, named as the old acknowledgement did.
DISPOSITION = {"held_for_recovery": "held"}
ACCEPTED_ATTEMPT = ("accepted", "complete", "succeeded")


def now_ms():
    return time_ns() // 1_000_000


def lines(path):
    return len(path.read_bytes().splitlines()) if path.exists() else 0


def wait_until(ready, label, owner):
    # No wall-clock deadline: bounded by `owner`, a process this test owns
    # (a Popen), or a callable that returns why its process has ended.
    while not ready():
        if hasattr(owner, "poll"):
            if owner.poll() is not None:
                out, err = owner.communicate()
                raise AssertionError(f"runner exited ({owner.returncode}) before {label}: {err!r}")
        elif reason := owner():
            require(ready(), f"{reason} before {label}")
            return
        sleep(0.005)


def leak_free(label, *streams, sentinels=SENTINELS):
    for stream in streams:
        require(not any(token in stream for token in sentinels), f"{label}: sentinel leaked")


class Store:
    """One fresh store for one journey, on either backend."""

    def __init__(self, backend, cwd, storage, env, facts, snapshot, sentinels):
        self.backend = backend
        self.cwd = cwd
        self.storage = storage
        self.env = env
        self.facts = facts
        self.snapshot = snapshot
        self.sentinels = sentinels

    def invoke(self, label, argv, *, code=0, cwd=None):
        result = subprocess.run(
            argv, cwd=cwd or self.cwd, env=self.env, capture_output=True,
            timeout=150, check=False,
        )
        out = result.stdout.decode("utf-8", errors="replace")
        err = result.stderr.decode("utf-8", errors="replace")
        leak_free(label, out, err, sentinels=self.sentinels)
        codes = code if isinstance(code, tuple) else (code,)
        require(
            result.returncode in codes,
            f"{label}: expected exit {code}, got {result.returncode}\nstdout: {out}\nstderr: {err}",
        )
        return out

    def popen(self, argv):
        return subprocess.Popen(
            argv, cwd=self.cwd, env=self.env, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )


class Sqlite:
    name = "SQLite"

    def __init__(self, root, wheel):
        self.root = root
        self.env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        venv = root / "venv"
        command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, self.env)
        self.env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))
        command(
            "install wheel",
            [venv / "bin/python", "-I", "-m", "pip", "--isolated",
             "--disable-pip-version-check", "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
            root, self.env,
        )
        self.flow = venv / "bin/rflow"

    def store(self, name):
        cwd = self.root / name
        cwd.mkdir()
        db = cwd / "run.sqlite"

        def facts():
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
                conn.execute("BEGIN")
                engine = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'acceptance'"
                ).fetchone() is not None
                # Engine: the lease bound and the successful acceptances; old
                # route (facet plans): the claim deadline and its receipts.
                queries = (
                    ("SELECT task, epoch, state, lease_until_ms FROM attempt ORDER BY task, epoch",
                     "SELECT task, epoch, commit_id FROM acceptance WHERE status = 'succeeded'")
                    if engine else
                    ("SELECT task, epoch, state, deadline FROM attempt ORDER BY task, epoch",
                     "SELECT task, epoch, commit_id FROM accepted")
                )
                attempts = {}
                for task, epoch, state, deadline in conn.execute(queries[0]):
                    attempts.setdefault(task, []).append((epoch, state, deadline))
                receipts = {
                    task: (epoch, commit) for task, epoch, commit in conn.execute(queries[1])
                }
                return attempts, receipts

        def snapshot():
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
                return tuple(conn.iterdump())

        def writable():
            # A stopped coordinator must not be holding the SQLite writer lock.
            with closing(sqlite3.connect(db, timeout=0.2, isolation_level=None)) as conn:
                try:
                    conn.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError:
                    return False
                conn.execute("ROLLBACK")
                return True

        store = Store(self, cwd, ["--db", db], self.env, facts, snapshot, SENTINELS)
        store.quiescent = writable
        return store


class Postgres:
    name = "PostgreSQL"

    def __init__(self, root, wheel, image, *, persistent=False):
        docker = shutil.which("docker")
        require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
        require(
            len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
            "set TMPDIR to a shorter path for Unix sockets",
        )
        self.root = root
        self.journey = Journey(root, Path(docker).resolve())
        self.journey.install(wheel)
        self.flow = self.journey.flow
        self.image = image
        self.persistent = persistent

    def server(self):
        return self.journey.server(self.image, persistent=self.persistent)

    def store(self, name):
        pg = self.journey
        cwd = self.root / name
        cwd.mkdir()
        db = "fault_" + name.replace("-", "_")
        pg.sql("postgres", f"CREATE DATABASE {db}")

        def facts():
            engine = pg.sql(db, "SELECT to_regnamespace('flow_native_v2') IS NOT NULL").strip() == "t"
            if engine:
                raw = json.loads(pg.sql(db, """
                    SELECT json_build_object(
                        'attempts', (SELECT coalesce(jsonb_agg(jsonb_build_array(
                            task, epoch, state, lease_until_ms) ORDER BY task, epoch), '[]')
                            FROM flow_native_v2.attempt),
                        'receipts', (SELECT coalesce(jsonb_agg(jsonb_build_array(
                            task, epoch, commit_id)), '[]')
                            FROM flow_native_v2.acceptance WHERE status = 'succeeded'))
                """))
                attempts = {}
                for task, epoch, state, deadline in raw["attempts"]:
                    attempts.setdefault(task, []).append((epoch, state, deadline))
                return attempts, {task: (epoch, commit) for task, epoch, commit in raw["receipts"]}
            raw = json.loads(pg.sql(db, """
                SELECT json_build_object(
                    'attempts', (SELECT coalesce(jsonb_agg(jsonb_build_array(
                        task, epoch, state, deadline_ms) ORDER BY task, epoch), '[]')
                        FROM flow_native_v1.attempt),
                    'receipts', (SELECT coalesce(jsonb_agg(jsonb_build_array(
                        c.task, a.epoch, c.commit_id)), '[]')
                        FROM flow_native_v1.acceptance c
                        JOIN flow_native_v1.attempt a ON a.id = c.attempt))
            """))
            attempts = {}
            for task, epoch, state, deadline in raw["attempts"]:
                attempts.setdefault(task, []).append((epoch, state, deadline))
            return attempts, {task: (epoch, commit) for task, epoch, commit in raw["receipts"]}

        def quiescent():
            # No other session of this database may be inside a transaction.
            busy = pg.sql(db, (
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                "AND pid <> pg_backend_pid() AND state <> 'idle'"
            )).strip()
            return busy == "0"

        store = Store(
            self, cwd, ["--postgres"], pg.flow_env(db), facts, lambda: pg.snapshot(db),
            pg.sentinels,
        )
        store.quiescent = quiescent
        store.database = db
        store.sql = lambda statement: pg.sql(db, statement)
        return store


def coordinator(proc, flow):
    """The installed rflow CLI's single native child, pinned and checked."""
    children = Path(f"/proc/{proc.pid}/task/{proc.pid}/children")
    pids = children.read_text().split()
    require(len(pids) == 1, "expected one coordinator child of flow")
    pid = int(pids[0])
    fd = os.pidfd_open(pid)
    try:
        exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
        require(
            exe.name == "flow-local" and exe.is_relative_to(flow.parents[1]),
            "refusing to signal a process outside the installed engine",
        )
        require(children.read_text().split() == pids, "coordinator changed")
    except BaseException:
        os.close(fd)
        raise
    return fd


# --- R32-P15: cancellation races completion -------------------------------

# "before": the run settles before cancellation starts (completion must win).
# "after": the cancel acknowledgement is received before the body may return
# (cancellation must win). Numeric offsets start cancel, then release the body
# after that many seconds; negative ones release first.
RACE_OFFSETS = ("before", "after", -0.01, 0.0, 0.03, 0.05, 0.06, 0.065, 0.07, 0.075,
                0.08, 0.085, 0.09, 0.1, 0.12, 0.15, 0.25, 0.5)


def race_once(backend, index, offset):
    store = backend.store(f"race-{index:02d}")
    flow, cwd = backend.flow, store.cwd
    source = cwd / "dag.py"
    source.write_text(RACE, encoding="utf-8")
    run = store.popen([flow, "run", source, *store.storage, "--workers", "1"])
    cancel_argv = [flow, "cancel", "target", *store.storage]
    try:
        wait_until((cwd / "target.entered").exists, "target body entry", run)
        if offset == "before":
            (cwd / "release").touch()
            run_out, run_err = run.communicate(timeout=60)
            ack = store.invoke("cancel after settlement", cancel_argv)
        elif offset == "after":
            ack = store.invoke("cancel before return", cancel_argv)
            require(not (cwd / "target.returned").exists(), "body returned before release")
            (cwd / "release").touch()
            run_out, run_err = run.communicate(timeout=60)
        else:
            if offset < 0:
                (cwd / "release").touch()
                sleep(-offset)
                racer = store.popen(cancel_argv)
            else:
                racer = store.popen(cancel_argv)
                sleep(offset)
                (cwd / "release").touch()
            out, err = racer.communicate(timeout=60)
            leak_free("racing cancel", out.decode(), err.decode(), sentinels=store.sentinels)
            require(racer.returncode == 0, f"racing cancel failed: {err!r}")
            ack = out.decode()
            run_out, run_err = run.communicate(timeout=60)
    finally:
        (cwd / "release").touch()
        if run.poll() is None:
            try:
                run.communicate(timeout=60)
            except subprocess.TimeoutExpired:
                run.kill()
                run.communicate()
    run_out, run_err = run_out.decode(), run_err.decode()
    leak_free("racing run", run_out, run_err, sentinels=store.sentinels)
    ack = json.loads(ack)
    if isinstance(ack, dict):
        ack = without_hold_guidance(ack, int(ack.get("outcome") == "held_for_recovery"))
    require(
        ack.keys() == {"version", "route", "run", "found", "task", "outcome"}
        and ack["version"] == 1 and ack["route"] == "engine" and ack["found"] is True
        and ack["task"] == "target" and isinstance(ack["run"], str),
        f"invalid acknowledgement {ack}",
    )
    winner = DISPOSITION.get(ack["outcome"], ack["outcome"])
    # A dispatched task can never be acknowledged as cancelled before dispatch.
    require(winner in ("held", "already_accepted"), f"dispatched task acknowledged {winner}")
    inspect = [flow, "inspect", *store.storage]
    attempts, receipts = store.facts()
    require(
        [row[0] for row in attempts["target"]] == [1],
        "the race created another target attempt",
    )
    require(lines(cwd / "target.entered") == 1, "target body ran more than once")
    if winner == "already_accepted":
        expected = {"target": ("succeeded", 11), "child": ("succeeded", 12)}
        require(run.returncode == 0, f"accepted run exited {run.returncode}: {run_err}")
        check_report(run_out, expected)
        require(
            receipts.keys() == {"target", "child"} and receipts["target"][0] == 1,
            "accepted winner is missing its epoch-one receipt",
        )
        require(lines(cwd / "child.effect") == 1, "dependent did not run exactly once")
    else:
        expected = {"target": ("held", NO_VALUE), "child": ("blocked", NO_VALUE)}
        # The original runner reports the refused late publication, never success.
        require(run.returncode in (1, 2), f"cancelled run exited {run.returncode}")
        if run_out.strip():
            check_report(run_out, expected)
        require("target" not in receipts, "late result accepted after cancellation won")
        require(not (cwd / "child.effect").exists(), "dependent ran after cancellation won")
        require(
            attempts["target"][0][1] not in ACCEPTED_ATTEMPT,
            "cancelled attempt recorded as accepted",
        )
    reported = check_report(store.invoke("inspect race", inspect, code=(0, 1)), expected)
    retained = store.snapshot()
    repeat = json.loads(store.invoke("repeat cancel", cancel_argv))
    if isinstance(repeat, dict):
        repeat = without_hold_guidance(
            repeat, int(repeat.get("outcome") == "held_for_recovery")
        )
    require(repeat == ack, "repeated cancellation changed the acknowledged winner")
    require(
        check_report(store.invoke("reinspect race", inspect, code=(0, 1)), expected) == reported
        and store.snapshot() == retained,
        "repeated cancellation or inspection changed state",
    )
    return winner


def cancel_race(backend):
    winners = {}
    for index, offset in enumerate(RACE_OFFSETS):
        winner = race_once(backend, index, offset)
        winners[str(offset)] = winner
        if offset == "before":
            require(winner == "already_accepted", "settled task was not already accepted")
        elif offset == "after":
            require(winner == "held", "acknowledged cancellation lost to a later return")
    print(f"cancel-race {backend.name} winners={json.dumps(winners)}", flush=True)


# --- R32-P15: run-wide cancellation intent races completion ---------------

RUN_RACE = BARRIER + '''

@task
def a_done():
    mark("a_done.effect")
    return 1


@task(inputs={"seed": "a_done"})
def target(seed):
    mark("target.effect")
    mark("target.entered")
    gate("target")
    mark("target.returned")
    return 11


@task(inputs={"value": "target"})
def child(value):
    mark("child.effect")
    return value + 1


@task(inputs={"seed": "a_done"})
def z_tail(seed):
    mark("z_tail.effect")
    return 2
'''

RUN_TASKS = ("a_done", "child", "target", "z_tail")
RUN_STATUS = {"already_accepted": "succeeded", "cancelled_before_dispatch": "cancelled",
              "held": "held"}


def run_outcome(tasks):
    """The only truthful run outcome for these per-task winners."""
    values = set(tasks.values())
    if values & {"held", "exclusion_released"}:
        return "unresolved"
    if values == {"cancelled_before_dispatch"}:
        return "cancelled"
    if values == {"already_accepted"}:
        return "already_completed"
    return "partially_completed"


def check_run_ack(text):
    ack = json.loads(text)
    if isinstance(ack, dict) and isinstance(ack.get("tasks"), dict):
        held = list(ack["tasks"].values()).count("held_for_recovery")
        ack = without_hold_guidance(ack, held)
    require(
        isinstance(ack, dict)
        and ack.keys() == {"version", "route", "run", "found", "outcome", "tasks"}
        and ack["version"] == 1 and ack["route"] == "engine" and ack["found"] is True
        and isinstance(ack["run"], str)
        and isinstance(ack["tasks"], dict) and set(ack["tasks"]) == set(RUN_TASKS),
        f"invalid run acknowledgement {ack}",
    )
    tasks = {name: DISPOSITION.get(outcome, outcome) for name, outcome in ack["tasks"].items()}
    require(ack["outcome"] == run_outcome(tasks), f"untruthful run outcome {ack}")
    return {**ack, "tasks": tasks}


def run_race_once(backend, index, offset):
    store = backend.store(f"run-race-{index:02d}")
    flow, cwd = backend.flow, store.cwd
    source = cwd / "dag.py"
    source.write_text(RUN_RACE, encoding="utf-8")
    run = store.popen([flow, "run", source, *store.storage, "--workers", "1"])
    cancel_argv = [flow, "cancel", "--run", *store.storage]
    try:
        wait_until((cwd / "target.entered").exists, "target body entry", run)
        if offset == "before":
            (cwd / "release").touch()
            run_out, run_err = run.communicate(timeout=60)
            ack = store.invoke("run cancel after settlement", cancel_argv)
        elif offset == "after":
            ack = store.invoke("run cancel before return", cancel_argv)
            require(not (cwd / "target.returned").exists(), "body returned before release")
            (cwd / "release").touch()
            run_out, run_err = run.communicate(timeout=60)
        else:
            if offset < 0:
                (cwd / "release").touch()
                sleep(-offset)
                racer = store.popen(cancel_argv)
            else:
                racer = store.popen(cancel_argv)
                sleep(offset)
                (cwd / "release").touch()
            out, err = racer.communicate(timeout=60)
            leak_free("racing run cancel", out.decode(), err.decode(), sentinels=store.sentinels)
            require(racer.returncode == 0, f"racing run cancel failed: {err!r}")
            ack = out.decode()
            run_out, run_err = run.communicate(timeout=60)
    finally:
        (cwd / "release").touch()
        if run.poll() is None:
            try:
                run.communicate(timeout=60)
            except subprocess.TimeoutExpired:
                run.kill()
                run.communicate()
    run_out, run_err = run_out.decode(), run_err.decode()
    leak_free("racing run", run_out, run_err, sentinels=store.sentinels)
    ack = check_run_ack(ack)
    tasks = ack["tasks"]
    require(tasks["a_done"] == "already_accepted", "accepted root lost its completion")
    # A dispatched task is never acknowledged as cancelled before dispatch.
    require(tasks["target"] in ("held", "already_accepted"), f"dispatched target {tasks}")
    # An accepted completion won, so the run is never a completed cancellation.
    require(ack["outcome"] != "cancelled", "run reported as a completed cancellation")
    if offset == "before":
        require(ack["outcome"] == "already_completed", f"settled run reported {ack}")
    elif offset == "after":
        require(tasks["target"] == "held", "acknowledged run cancellation lost to a later return")
    attempts, receipts = store.facts()
    require([row[0] for row in attempts["target"]] == [1], "the race created another target attempt")
    require(lines(cwd / "target.entered") == 1, "target body ran more than once")
    for name, outcome in tasks.items():
        effect = lines(cwd / f"{name}.effect")
        if outcome == "already_accepted":
            require(name in receipts and receipts[name][0] == 1, f"{name}: no accepted receipt")
            require(effect == 1, f"{name}: accepted body did not run exactly once")
        elif outcome == "cancelled_before_dispatch":
            require(name not in attempts and name not in receipts, f"{name}: dispatched after all")
            require(effect == 0, f"{name}: never-started task ran")
        else:
            require(outcome == "held", f"{name}: unexpected run disposition {outcome}")
            require(name not in receipts, f"{name}: late result accepted after cancellation won")
            require(attempts.get(name), f"{name}: held without a dispatch")
            require(all(row[1] not in ACCEPTED_ATTEMPT for row in attempts[name]),
                    f"{name}: held attempt recorded as accepted")
    if tasks["target"] == "held":
        require(tasks["child"] == "cancelled_before_dispatch", "dependent of a held task started")
    # The engine report carries each accepted task's value.
    values = {"a_done": 1, "target": 11, "child": 12, "z_tail": 2}
    expected = {
        name: (RUN_STATUS[outcome], values[name] if outcome == "already_accepted" else NO_VALUE)
        for name, outcome in tasks.items()
    }
    if ack["outcome"] == "already_completed":
        require(run.returncode == 0, f"completed run exited {run.returncode}: {run_err}")
    else:
        # The original runner never reports success once the intent won anywhere.
        require(run.returncode in (1, 2), f"cancelled run exited {run.returncode}")
    # The settled run state follows from the acknowledged winners: a held
    # dispatch keeps the run blocked; otherwise it is cancelled when the
    # intent cancelled a task (even after other completions won, when the
    # acknowledgement is partially_completed) and succeeded when it reached
    # only accepted tasks.
    if "held" in tasks.values():
        settled_state = "blocked"
    elif "cancelled_before_dispatch" in tasks.values():
        settled_state = "cancelled"
    else:
        settled_state = "succeeded"
    if run_out.strip():
        report = json.loads(run_out)
        require(report["route"] == "engine" and report["state"] == settled_state,
                f"run report state {report['state']} disagrees with winners {tasks}")
        for name, row in report["tasks"].items():
            require(not (tasks[name] != "cancelled_before_dispatch" and row["state"] == "cancelled"),
                    f"run report labelled dispatched {name} cancelled")

    inspect = [flow, "inspect", *store.storage]

    def inspected():
        stdout = store.invoke("inspect run cancellation", inspect, code=(0, 1))
        report = json.loads(stdout)
        # The engine report carries the durable run intent and each task's
        # state, and the settled run state above.
        require(report.get("run") == ack["run"] and report["cancel_requested"] is True,
                "inspection disagrees with the acknowledged run intent")
        require(report["state"] == settled_state,
                f"inspected run state {report['state']} disagrees with winners {tasks}")
        check_report(stdout, expected)
        return report

    reported = inspected()
    retained = store.snapshot()
    repeat = check_run_ack(store.invoke("repeat run cancel", cancel_argv))
    require(repeat == ack, "repeated run cancellation changed the acknowledged winners")
    python = Path(flow).parent / "python"
    sdk = json.loads(store.invoke("sdk run cancel", [
        python, "-I", "-c",
        "import json, sys; from rflow.local import cancel_run; "
        "print(json.dumps(cancel_run(*sys.argv[1:2], postgres=sys.argv[1:] == [])))",
        *(store.storage[1:] if store.storage[0] == "--db" else []),
    ]))
    require(check_run_ack(json.dumps(sdk)) == ack,
            "SDK run cancellation disagrees with the CLI acknowledgement")
    single = json.loads(store.invoke("per-task cancel after run", [flow, "cancel", "target", *store.storage]))
    require(DISPOSITION.get(single["outcome"], single["outcome"]) == tasks["target"],
            "per-task and run-wide winners differ")
    require(inspected() == reported and store.snapshot() == retained,
            "repeated cancellation or inspection changed state")
    return tasks["target"], ack["outcome"]


# A session that holds the run row for longer than the server-side lock wait
# limit of an engine command (lock_timeout = 5 s) makes that wait fail.
LOCK_HOLD_S = 8


def run_cancel_outlasts_lock(backend):
    """A run cancellation that meets a busy store is repeated until it decides.

    Another session holds the run row past the command's lock wait limit, so
    the first attempt fails with a busy store whatever the machine's load;
    the command must still return its acknowledgement once the row is free.
    """
    store = backend.store("run-lock")
    flow, cwd = backend.flow, store.cwd
    source = cwd / "dag.py"
    source.write_text(RUN_RACE, encoding="utf-8")
    run = store.popen([flow, "run", source, *store.storage, "--workers", "1"])
    holder = None
    try:
        wait_until((cwd / "target.entered").exists, "target body entry", run)
        holder = subprocess.Popen(
            [*backend.journey.docker, "exec", backend.journey.name, "psql", "-h", "/run/rustflow",
             "-U", "postgres", "-d", store.database, "-XAt", "-v", "ON_ERROR_STOP=1", "-c",
             "SET application_name = 'run-lock-holder'; BEGIN; "
             "SELECT run FROM flow_native_v2.run FOR SHARE; "
             f"SELECT pg_sleep({LOCK_HOLD_S}); COMMIT"],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        wait_until(lambda: store.sql(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'run-lock-holder' "
            "AND query LIKE '%pg_sleep%' AND state = 'active'").strip() == "1",
            "lock holder", holder)
        cancel = store.popen([flow, "cancel", "--run", *store.storage])
        out, err = cancel.communicate(timeout=150)
        leak_free("run cancel behind a lock", out.decode(), err.decode(), sentinels=store.sentinels)
        require(cancel.returncode == 0, f"run cancel behind a lock failed: {err!r}")
        # The holder kept the row for its whole sleep (it was not cancelled),
        # so the exclusive lock the cancellation needs was granted only after
        # its first wait had failed at the server's lock limit.
        require(holder.wait(timeout=60) == 0, f"lock holder failed: {holder.stderr.read()!r}")
        ack = check_run_ack(out.decode())
        require(ack["tasks"]["target"] == "held", f"dispatched target not held: {ack}")
        (cwd / "release").touch()
        run.communicate(timeout=60)
    finally:
        (cwd / "release").touch()
        for proc in (run, holder):
            if proc is not None and proc.poll() is None:
                try:
                    proc.communicate(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.communicate()
    print(f"run-cancel-lock {backend.name} outcome={ack['outcome']}", flush=True)


def run_cancel_race(backend):
    if isinstance(backend, Postgres):
        run_cancel_outlasts_lock(backend)
    winners = {}
    for index, offset in enumerate(RACE_OFFSETS):
        winners[str(offset)] = run_race_once(backend, index, offset)
    seen = {target for target, _ in winners.values()}
    require(seen == {"held", "already_accepted"}, f"both target winners must occur: {winners}")
    print(f"run-cancel-race {backend.name} winners={json.dumps(winners)}", flush=True)


# --- R32-P02: a paused worker loses its claim, then returns ---------------

def paused_worker(backend, *, retry_safe):
    name = "paused-retry-safe" if retry_safe else "paused-hold"
    store = backend.store(name)
    flow, cwd = backend.flow, store.cwd
    source = cwd / "dag.py"
    source.write_text(
        PAUSED.format(options=', loss_policy="retry_safe"' if retry_safe else ""),
        encoding="utf-8",
    )
    args = [source, *store.storage, "--workers", "1"]
    inspect = [flow, "inspect", *store.storage]
    original = store.popen([flow, "run", *args])
    fd = None
    stopped = False
    try:
        wait_until((cwd / "producer.1.pid").exists, "original producer body", original)
        fd = coordinator(original, flow)
        for _ in range(20):
            signal.pidfd_send_signal(fd, signal.SIGSTOP)
            stopped = True
            sleep(0.2)
            if store.quiescent():
                break
            signal.pidfd_send_signal(fd, signal.SIGCONT)
            stopped = False
            sleep(0.3)
        require(stopped, "could not pause the coordinator outside a transaction")
        paused_at = now_ms()
        attempts, receipts = store.facts()
        first = attempts["producer"]
        require(
            len(first) == 1 and first[0][0] == 1 and receipts.keys() == {"a_seed"},
            "unexpected native state before the pause",
        )
        deadline = first[0][2]
        # The retry-safe plan keeps its old route and its 35 s claim.
        lease = OLD_LEASE_MS if retry_safe else ENGINE_LEASE_MS
        require(paused_at < deadline <= paused_at + lease, "no live claim at pause")
        # The claim expires while its owner is stopped; no renewal can happen.
        wait_until(lambda: now_ms() > deadline + 500, "claim expiry while paused", original)
        require(store.facts()[0]["producer"] == first, "a stopped owner renewed its claim")
        if retry_safe:
            # Let any execution return immediately once it is running.
            (cwd / "release").touch()
            expected = {
                "a_seed": ("succeeded", False), "producer": ("succeeded", 102),
                "consumer": ("succeeded", 102), "z_independent": ("succeeded", 42),
            }
            report = store.invoke("replace expired claim", [flow, "resume", *args])
        else:
            expected = {
                "a_seed": ("succeeded", False), "producer": ("held", NO_VALUE),
                "consumer": ("blocked", NO_VALUE), "z_independent": ("succeeded", 42),
            }
            report = store.invoke("hold expired claim", [flow, "resume", *args], code=1)
        check_report(report, expected)
        settled = store.facts()
        if retry_safe:
            require(
                [row[0] for row in settled[0]["producer"]] == [1, 2]
                and settled[1]["producer"][0] == 2,
                "replacement did not accept epoch two",
            )
            require(lines(cwd / "producer.effect") == 2, "replacement did not run once")
        else:
            require("producer" not in settled[1], "held producer has a receipt")
            require(not (cwd / "release").exists(), "fixture released the held body early")
            (cwd / "release").touch()
        retained = store.snapshot()
        # The stale body returns value 101 from the expired epoch while its
        # owner is still stopped. Resuming the owner first would race it: a
        # resumed owner stops a body whose lease has ended.
        wait_until(lambda: (cwd / "producer.returned").exists(), "stale body return",
                   pid_owner(int((cwd / "producer.1.pid").read_text()), "stale body"))
        # The original owner returns holding that result.
        signal.pidfd_send_signal(fd, signal.SIGCONT)
        stopped = False
        out, err = original.communicate(timeout=90)
    finally:
        (cwd / "release").touch()
        if fd is not None:
            if stopped:
                signal.pidfd_send_signal(fd, signal.SIGCONT)
            os.close(fd)
        if original.poll() is None:
            try:
                original.communicate(timeout=60)
            except subprocess.TimeoutExpired:
                original.kill()
                original.communicate()
    out, err = out.decode(), err.decode()
    leak_free("returned owner", out, err, sentinels=store.sentinels)
    require(original.returncode != 0, "returned stale owner reported success")
    if out.strip():
        # Any report is a projection of the current authority, not its own value.
        check_report(out, expected)
    require(
        store.facts() == settled and store.snapshot() == retained,
        "the returned stale owner changed native state",
    )
    final = check_report(store.invoke("inspect after return", inspect, code=(0, 1)), expected)
    effects = {p.stem: lines(p) for p in cwd.glob("*.effect")}
    require(
        effects == {
            "a_seed": 1, "producer": 2 if retry_safe else 1, "z_independent": 1,
            **({"consumer": 1} if retry_safe else {}),
        },
        f"unexpected executions {effects}",
    )
    print(
        f"paused-worker {backend.name} retry_safe={retry_safe} stale_exit={original.returncode} "
        f"stale_diagnostic={err.strip().splitlines()[-1:]!r} "
        f"final={json.dumps({k: v.get('status', v.get('state')) for k, v in final.items()})}",
        flush=True,
    )


# --- R32-P22: the backend becomes unreachable -----------------------------

LOSS = BARRIER + '''

@task
def a_seed():
    mark("a_seed.effect")
    return False


@task(inputs={"flag": "a_seed"})
def producer(flag):
    mark("producer.effect")
    gate("producer")
    mark("producer.returned")
    return 99


@task(inputs={"value": "producer"})
def consumer(value):
    mark("consumer.effect")
    return value


@task(inputs={"flag": "a_seed"})
def z_independent(flag):
    mark("z_independent.effect")
    return 42
'''


def backend_loss(backend, mode):
    pg = backend.journey
    store = backend.store(f"loss-{mode}")
    flow, cwd = backend.flow, store.cwd
    source = cwd / "dag.py"
    source.write_text(LOSS, encoding="utf-8")
    args = [source, *store.storage, "--workers", "1"]
    docker = pg.docker
    run = store.popen([flow, "run", *args])
    down = False
    try:
        wait_until((cwd / "producer.effect").exists, "producer body entry", run)
        before = store.facts()
        require(
            before[1].keys() == {"a_seed"} and before[0]["producer"][0][:2] == (1, "running"),
            "unexpected state before backend loss",
        )
        if mode == "crash":
            pg.command("crash PostgreSQL", [*docker, "kill", pg.name])
        else:
            pg.command("freeze PostgreSQL", [*docker, "pause", pg.name])
        down = True
        lost_at = monotonic()
        if mode == "freeze-return":
            # The body returns while the backend is frozen: completion cannot
            # be acknowledged and must not be reported or built upon.
            (cwd / "release").touch()
        out, err = run.communicate(timeout=120)
        stopped_after = monotonic() - lost_at
    finally:
        if down:
            if mode == "crash":
                pg.command("restart PostgreSQL", [*docker, "start", pg.name])
            else:
                pg.command("thaw PostgreSQL", [*docker, "unpause", pg.name])
            pg.wait_for_server()
        released_early = (cwd / "release").exists()
        (cwd / "release").touch()
        if run.poll() is None:
            run.kill()
            run.communicate()
    out, err = out.decode(), err.decode()
    leak_free("runner during backend loss", out, err, sentinels=store.sentinels)
    require(run.returncode not in (0,), "runner reported success without its backend")
    require(not out.strip(), f"runner published a report without its backend: {out}")
    require(stopped_after < ENGINE_LEASE_MS / 1000 + 30,
            "runner did not stop within its bounded budget")
    require(not (cwd / "consumer.effect").exists(), "dependent started without verified acceptance")
    require(not (cwd / "z_independent.effect").exists(), "new work admitted without the backend")
    if not released_early:
        # The gated body was owned by the lost worker. It must have been stopped
        # rather than left to return a value no one can verify.
        sleep(1.0)
        require(not (cwd / "producer.returned").exists(), "lost worker left its body running")

    attempts, receipts = store.facts()
    require(len(attempts["producer"]) == 1, "backend loss created another producer attempt")
    accepted = "producer" in receipts
    if accepted:
        # Only possible when the frozen server applies an already sent, fence-
        # valid completion after it thaws: the exact original commit, epoch 1.
        require(mode == "freeze-return" and receipts["producer"][0] == 1,
                "producer accepted outside its original commit")
    inspect = [flow, "inspect", *store.storage]
    pending = check_report(store.invoke("inspect after backend return", inspect, code=(0, 1)),
                           {"a_seed": ("succeeded", False),
                            "producer": ("succeeded", 99) if accepted else ("pending", NO_VALUE),
                            "consumer": ("pending", NO_VALUE),
                            "z_independent": ("pending", NO_VALUE)})
    del pending
    # Default Hold: continuing after the backend returns waits out the original
    # claim, then holds it. Independent work proceeds; nothing repeats.
    if accepted:
        expected = {"a_seed": ("succeeded", False), "producer": ("succeeded", 99),
                    "consumer": ("succeeded", 99), "z_independent": ("succeeded", 42)}
        code = 0
    else:
        expected = {"a_seed": ("succeeded", False), "producer": ("held", NO_VALUE),
                    "consumer": ("blocked", NO_VALUE), "z_independent": ("succeeded", 42)}
        code = 1
    check_report(store.invoke("continue after backend return", [flow, "resume", *args], code=code),
                 expected)
    attempts, receipts = store.facts()
    require(
        [row[0] for row in attempts["producer"]] == [1]
        and (("producer" in receipts) == accepted),
        "continuation repeated or published the producer",
    )
    effects = {p.stem: lines(p) for p in cwd.glob("*.effect")}
    require(
        effects == {"a_seed": 1, "producer": 1, "z_independent": 1,
                    **({"consumer": 1} if accepted else {})},
        f"unexpected executions {effects}",
    )
    print(
        f"backend-loss {mode} runner_exit={run.returncode} stopped_after_s={stopped_after:.1f} "
        f"diagnostic={err.strip().splitlines()[-1:]!r} "
        f"accepted_original={accepted} body_returned={(cwd / 'producer.returned').exists()}",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    lane = parser.add_mutually_exclusive_group(required=True)
    lane.add_argument("--cancel-race", action="store_true")
    lane.add_argument("--run-cancel-race", action="store_true")
    lane.add_argument("--paused-worker", action="store_true")
    lane.add_argument("--backend-loss", action="store_true")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default=POSTGRES_IMAGE, help="cached PG16 image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    if args.backend_loss and not args.postgres:
        parser.error("--backend-loss requires --postgres")
    lane = ("cancel race" if args.cancel_race else "run cancel race" if args.run_cancel_race
            else "paused worker" if args.paused_worker else "backend loss")
    label = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-fault-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")

            def lanes(backend):
                if args.cancel_race:
                    cancel_race(backend)
                elif args.run_cancel_race:
                    run_cancel_race(backend)
                elif args.paused_worker:
                    paused_worker(backend, retry_safe=False)
                    paused_worker(backend, retry_safe=True)
                else:
                    for mode in ("crash", "freeze", "freeze-return"):
                        backend_loss(backend, mode)

            if args.postgres:
                backend = Postgres(root, wheel, args.image, persistent=args.backend_loss)
                with backend.server():
                    lanes(backend)
            else:
                lanes(Sqlite(root, wheel))
    except (AssertionError, OSError, sqlite3.Error, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed {lane} ({label}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed {lane} ({label}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
