"""Verify classified ordinary retries across installed processes and stores."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import sleep, time_ns

from local_preview import NO_VALUE, ROOT, WALL_CLOCK_ENV, check_report, command, db_snapshot, require
from postgres_preview import Journey

# Leave time for fresh subprocesses and PostgreSQL snapshots before eligibility.
EARLY_DELAY_MS = 5000
SHORT_DELAY_MS = 250
EXPONENTIAL_DELAY_MS = 2500
EXPONENTIAL_RETRIES = 3

RECOVER_SOURCE = """\
from pathlib import Path

from rflow.local import RetryTask
from rflow.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task
def flag():
    record("flag")
    return False


@task
def empty():
    record("empty")
    return None


@task
def number():
    record("number")
    return %s


@task(inputs={"flag": "flag", "empty": "empty", "number": "number"},
      retry=%r)
def recover(flag, empty, number):
    if flag is not False or empty is not None or type(number) is not int:
        raise AssertionError("wrong predecessor types or values")
    if number != 9223372036854775807:
        raise AssertionError("wrong predecessor integer")
    first = not Path("recover.effect").exists()
    record("recover")
    if %s:
        raise RetryTask()
    return 42
"""
RECOVER = RECOVER_SOURCE % (
    "9223372036854775807",
    {"delay_ms": EARLY_DELAY_MS},
    "first",
)

FAILURE_SOURCE = """\
from pathlib import Path

from rflow.local import RetryTask
from rflow.local import task


@task%s
def exhaust():
    with Path("attempts").open("ab") as effects:
        effects.write(b"attempt\\n")
    raise %s
"""
EXHAUST = FAILURE_SOURCE % (f"(retry={{'delay_ms': {SHORT_DELAY_MS}}})", "RetryTask()")

LOST_SOURCE = """\
import os
from pathlib import Path

from rflow.local import task


@task(retry=%r)
def lost():
    with Path("lost.effect").open("ab") as effect:
        effect.write(b"lost\\n")
        effect.flush()
        os.fsync(effect.fileno())
    os._exit(23)
"""
LOST = LOST_SOURCE % {"delay_ms": SHORT_DELAY_MS}

SDK_RESUME = """\
import json
import sys

from rflow.local import LocalRunIncomplete, resume

source, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
try:
    report = resume(source, workers=1, **backend)
except LocalRunIncomplete as incomplete:
    print(json.dumps(incomplete.report))
    raise SystemExit(1) from None
print(json.dumps(report))
"""


def now_ms():
    return time_ns() // 1_000_000


def wait_until_eligible(deadline, *, max_delay_ms=EARLY_DELAY_MS):
    # The stored timestamp, not the process's exit time, decides eligibility.
    remaining_ms = deadline - now_ms()
    require(remaining_ms <= max_delay_ms, "retry deadline too far in the future")
    sleep((max(0, remaining_ms) + 75) / 1000)
    require(now_ms() >= deadline, "local clock moved before retry deadline")


def pending(stdout, name, accepted, started_at, delay_ms):
    report = json.loads(stdout)
    row = report["tasks"][name]
    deadline = row.pop("eligible_at_ms", None)
    require(
        type(deadline) is int
        and started_at + delay_ms <= deadline <= now_ms() + delay_ms,
        f"{name}: missing or invalid persisted retry deadline",
    )
    check_report(json.dumps(report), {**accepted, name: ("retry_waiting", NO_VALUE)})
    return deadline


def check_recovery(cwd, source, flow, storage, invoke, snapshot):
    run = [flow, "run", source, *storage, "--workers", "2"]
    resume = [flow, "resume", source, *storage, "--workers", "2"]
    sdk = [flow.with_name("python"), "-I", "-c", SDK_RESUME, source, *storage]
    inspect = [flow, "inspect", *storage]
    accepted = {
        "flag": ("succeeded", False),
        "empty": ("succeeded", None),
        "number": ("succeeded", 2**63 - 1),
    }

    def effects(attempts):
        for name in accepted:
            require(
                (cwd / f"{name}.effect").read_text() == f"{name}\n",
                f"{name}: predecessor did not execute exactly once",
            )
        require(
            (cwd / "recover.effect").read_text() == "recover\n" * attempts,
            f"recover: expected exactly {attempts} attempt(s)",
        )
        require(not (cwd / "changed.effect").exists(), "changed task source executed")

    # A run follows its retries to settlement: stop after the four first
    # attempts so the retry stays scheduled across processes.
    started_at = now_ms()
    first = invoke("initial classified failure", [*run, "--max-attempts", "4"], code=1)
    deadline = pending(first, "recover", accepted, started_at, EARLY_DELAY_MS)
    effects(1)
    retained = snapshot()

    def unchanged_pending(label, argv, *, code=0):
        actual = invoke(label, argv, code=code)
        require(
            json.loads(actual) == json.loads(first), f"{label}: pending report changed"
        )
        effects(1)

    # No source or active RustFlow runner is present during inspection.
    source.unlink()
    unchanged_pending("source-free pending inspect", inspect)
    require(snapshot() == retained, "pending inspection wrote to the store")
    source.write_text(RECOVER, encoding="utf-8")
    require(now_ms() < deadline, "initial run and inspection consumed the early window")
    # An executing resume now waits for the retry inside the process; a
    # resume with no slots verifies the exact plan and reports without work.
    unchanged_pending("early verifying resume", [*resume, "--slots", "0"])
    require(now_ms() < deadline, "early verifying resume consumed the early window")

    # Resume may register workers; it must neither run tasks nor move the deadline.
    retained = snapshot()
    wait_until_eligible(deadline)
    # A valid static source edit leaves the graph unchanged. Test the mismatch
    # only after eligibility, when an unpinned retry could otherwise dispatch.
    source.write_text(
        RECOVER.replace('record("recover")', 'record("changed")'), encoding="utf-8"
    )
    invoke("eligible resume with changed source", resume, code=2)
    require(snapshot() == retained, "changed-source refusal changed durable state")
    effects(1)
    source.write_text(RECOVER, encoding="utf-8")

    expected = {**accepted, "recover": ("succeeded", 42)}
    finished = check_report(invoke("eligible SDK resume", sdk), expected)
    effects(2)
    require(
        check_report(invoke("completed inspect", inspect), expected) == finished,
        "completed report did not persist",
    )
    effects(2)


def check_exhaustion(cwd, source, flow, storage, invoke, snapshot):
    started_at = now_ms()
    first = invoke(
        "initial exhaust run", [flow, "run", source, *storage, "--max-attempts", "1"], code=1
    )
    deadline = pending(first, "exhaust", {}, started_at, SHORT_DELAY_MS)
    marker = cwd / "attempts"
    require(marker.read_bytes() == b"attempt\n", "exhaust ran more than once initially")
    wait_until_eligible(deadline)

    resume = [flow, "resume", source, *storage]
    expected = {"exhaust": ("failed", NO_VALUE)}
    failed = check_report(invoke("exhaust the one retry", resume, code=1), expected)
    require(marker.read_bytes() == b"attempt\n" * 2, "expected two classified attempts")
    sleep((SHORT_DELAY_MS + 75) / 1000)
    require(
        check_report(invoke("resume exhausted retry", resume, code=1), expected)
        == failed,
        "a second resume changed the exhausted report",
    )
    retained = snapshot()
    require(
        check_report(
            invoke("exhaustion inspect", [flow, "inspect", *storage]), expected
        )
        == failed,
        "exhausted task still has a retry or did not retain its terminal report",
    )
    require(snapshot() == retained, "exhaustion inspection wrote to the store")
    require(marker.read_bytes() == b"attempt\n" * 2, "exhausted task executed again")


def check_loss(cwd, source, flow, storage, invoke, snapshot):
    stdout = invoke(
        "abrupt opted-in body exit", [flow, "run", source, *storage], code=1
    )
    expected = {"lost": ("failed", NO_VALUE)}
    # On the execution engine a body that exits without a usable reply is a
    # final `child_protocol` failure: never retried, even with a retry policy.
    initial_hold = check_report(stdout, expected)
    require(
        json.loads(stdout)["tasks"]["lost"]["failure_class"] == "child_protocol",
        "an unusable reply must be a child_protocol failure",
    )
    marker = cwd / "lost.effect"
    require(marker.read_bytes() == b"lost\n", "missing effect before abrupt exit")
    # No retry deadline was reported. Wait beyond the policy's delay before
    # reopening the store to check that it is still held, not retryable.
    sleep((SHORT_DELAY_MS + 75) / 1000)
    held = check_report(
        invoke("held resume", [flow, "resume", source, *storage], code=1), expected
    )
    require(held == initial_hold, "resume changed the original hold")
    retained = snapshot()
    require(
        check_report(invoke("held inspect", [flow, "inspect", *storage]), expected)
        == held,
        "opted-in body loss did not stay failed",
    )
    require(snapshot() == retained, "held inspection wrote to the store")
    require(marker.read_bytes() == b"lost\n", "failed task executed again")


def check_terminal_failure(cwd, source, flow, storage, invoke, snapshot):
    expected = {"exhaust": ("failed", NO_VALUE)}
    run = [flow, "run", source, *storage]
    resume = [flow, "resume", source, *storage]
    failed = check_report(invoke("first non-retryable failure", run, code=1), expected)
    sleep((SHORT_DELAY_MS + 75) / 1000)
    require(
        check_report(invoke("non-retryable failure resume", resume, code=1), expected)
        == failed,
        "first failure did not stay terminal after reopening",
    )
    require((cwd / "attempts").read_bytes() == b"attempt\n", "terminal failure retried")
    retained = snapshot()
    require(
        check_report(
            invoke("terminal failure inspect", [flow, "inspect", *storage]),
            expected,
        )
        == failed,
        "terminal failure was not retained",
    )
    require(snapshot() == retained, "terminal failure inspection wrote to the store")


def exponential_policy(delay_ms):
    return {
        "delay_ms": delay_ms,
        "max_retries": EXPONENTIAL_RETRIES,
        "backoff": "exponential",
    }


EXPONENTIAL = RECOVER_SOURCE % (
    'int(Path("number.seed").read_text(encoding="utf-8"))',
    exponential_policy(EXPONENTIAL_DELAY_MS),
    "True",
)


def sqlite_retry_state(db):
    # The public report shows only the current eligibility time. Read the
    # execution engine's pins, receipts and attempt history without patching
    # the store.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        return tuple(
            conn.execute(query).fetchall()
            for query in (
                "SELECT run, revision, task, definition, inputs FROM invocation ORDER BY task",
                "SELECT task, epoch, commit_id, status, outcome FROM acceptance "
                "WHERE task != 'recover' ORDER BY task",
                "SELECT epoch, state, id FROM attempt WHERE task = 'recover' ORDER BY epoch",
                "SELECT epoch, ended_at_ms FROM attempt WHERE task = 'recover' ORDER BY epoch",
            )
        )


def check_exponential(cwd, source, flow, storage, invoke, snapshot):
    _, db = storage
    run = [flow, "run", source, *storage, "--workers", "2"]
    resume = [flow, "resume", source, *storage, "--workers", "2"]
    sdk = [flow.with_name("python"), "-I", "-c", SDK_RESUME, source, *storage]
    inspect = [flow, "inspect", *storage]
    accepted = {
        "flag": ("succeeded", False),
        "empty": ("succeeded", None),
        "number": ("succeeded", 2**63 - 1),
    }

    def effects(attempts):
        expected = {name: f"{name}\n" for name in accepted}
        expected["recover"] = "recover\n" * attempts
        require(
            {path.stem: path.read_text() for path in cwd.glob("*.effect")} == expected,
            f"expected one execution per producer and {attempts} exact-input attempts",
        )

    seed = cwd / "number.seed"
    seed.write_text(str(2**63 - 1), encoding="utf-8")
    started_at = now_ms()
    stdout = invoke("initial exponential failure", [*run, "--max-attempts", "4"], code=1)
    pins, receipts, _, _ = sqlite_retry_state(db)
    require(len(pins) == 4 and len(receipts) == 3, "missing plan or input receipts")
    # A fresh execution of the same numbered producer would now return 7.
    # Retrying must use its original accepted receipt, not execute it again.
    seed.write_text("7", encoding="utf-8")

    previous_attempts, previous_failures = [], []
    for epoch in range(1, EXPONENTIAL_RETRIES + 1):
        delay_ms = EXPONENTIAL_DELAY_MS * 2 ** (epoch - 1)
        deadline = pending(stdout, "recover", accepted, started_at, delay_ms)
        pending_report = json.loads(stdout)
        effects(epoch)
        state = sqlite_retry_state(db)
        actual_pins, actual_receipts, attempts, failures = state
        require(
            (actual_pins, actual_receipts) == (pins, receipts), "retry changed pins"
        )
        require(
            attempts[:-1] == previous_attempts
            and len(attempts) == epoch
            and attempts[-1][:2] == (epoch, "failed"),
            f"epoch {epoch}: missing or changed classified attempts: {attempts}",
        )
        require(
            failures[:-1] == previous_failures
            and len(failures) == epoch
            and failures[-1] == (epoch, deadline - delay_ms),
            f"epoch {epoch}: expected immutable history and {delay_ms}ms chosen delay: {failures}",
        )
        previous_attempts, previous_failures = attempts, failures

        retained = snapshot()
        source.unlink()
        require(
            json.loads(invoke("source-free retry inspect", inspect)) == pending_report,
            f"epoch {epoch}: inspect changed pending eligibility",
        )
        require(snapshot() == retained, "pending inspection wrote to the store")
        source.write_text(EXPONENTIAL, encoding="utf-8")
        require(now_ms() < deadline, f"epoch {epoch}: setup consumed early window")
        reopen = sdk if epoch == EXPONENTIAL_RETRIES else [*resume, "--max-attempts", "1"]
        require(
            json.loads(invoke("early verifying resume", [*resume, "--slots", "0"]))
            == pending_report,
            f"epoch {epoch}: early resume changed pending report",
        )
        require(now_ms() < deadline, f"epoch {epoch}: early resume crossed eligibility")
        require(sqlite_retry_state(db) == state, "early resume changed retry history")
        effects(epoch)

        wait_until_eligible(deadline, max_delay_ms=delay_ms)
        if epoch == 1:
            # Reject changed bytes even with the same graph, policy and task names.
            retained = snapshot()
            source.write_text(
                EXPONENTIAL.replace('record("recover")', 'record("changed")'),
                encoding="utf-8",
            )
            invoke("eligible exponential resume with changed source", resume, code=2)
            require(snapshot() == retained, "changed source modified durable state")
            effects(epoch)
            source.write_text(EXPONENTIAL, encoding="utf-8")

        started_at = now_ms()
        stdout = invoke(f"eligible exponential retry {epoch}", reopen, code=1)

    expected = {**accepted, "recover": ("failed", NO_VALUE)}
    terminal = check_report(stdout, expected)
    effects(EXPONENTIAL_RETRIES + 1)
    state = sqlite_retry_state(db)
    actual_pins, actual_receipts, attempts, failures = state
    require(
        (actual_pins, actual_receipts) == (pins, receipts), "exhaustion changed pins"
    )
    require(
        failures[:-1] == previous_failures
        and attempts[:-1] == previous_attempts
        and len(attempts) == EXPONENTIAL_RETRIES + 1
        and attempts[-1][:2] == (EXPONENTIAL_RETRIES + 1, "failed"),
        "expected one initial attempt plus three retries, with no fourth schedule",
    )
    require(
        check_report(
            invoke("resume after exponential exhaustion", resume, code=1), expected
        )
        == terminal,
        "resume changed terminal report",
    )
    retained = snapshot()
    require(
        check_report(invoke("inspect exhausted retries", inspect), expected)
        == terminal,
        "inspect changed terminal report",
    )
    require(snapshot() == retained, "terminal inspection wrote to the store")
    require(sqlite_retry_state(db) == state, "terminal reopen changed retry history")
    effects(EXPONENTIAL_RETRIES + 1)


CHAIN = """\
from pathlib import Path

from rflow.local import RetryTask
from rflow.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task
def a():
    record("a")
    return {"orders": [{"id": 1, "amount": int(Path("a.seed").read_text(encoding="utf-8"))},
                       {"id": 2, "amount": 5}], "label": "A"}


@task(inputs={"source": "a"}, retry=%r)
def b(source):
    first = not Path("b.effect").exists()
    record("b")
    if first:
        raise RetryTask()
    return {"total": sum(order["amount"] for order in source["orders"]),
            "label": source["label"] + "B"}


@task(inputs={"summary": "b"})
def c(summary):
    if Path("b.effect").read_text(encoding="utf-8") != "b\\nb\\n":
        raise AssertionError("C ran before B's retry")
    record("c")
    return {"report": summary["label"] + ":" + str(summary["total"])}


@task
def d():
    record("d")
    return {"independent": [True, None, 7]}
""" % ({"delay_ms": EARLY_DELAY_MS},)


def check_chain(cwd, source, flow, storage, invoke, snapshot, rows):
    """A -> B -> C plus independent D (S01): B fails with a classified retry
    and the run stops. Resume retries B on A's original receipt, admits C
    only after B accepts, and keeps A's and D's receipts."""
    a_value = {"orders": [{"id": 1, "amount": 30}, {"id": 2, "amount": 5}], "label": "A"}
    d_value = {"independent": [True, None, 7]}
    accepted = {"a": ("succeeded", a_value), "d": ("succeeded", d_value)}
    seed = cwd / "a.seed"
    seed.write_text("30", encoding="utf-8")

    def effects():
        return {path.stem: path.read_text().count("\n") for path in cwd.glob("*.effect")}

    def receipts():
        return {task: (attempt, epoch, commit, outcome) for task, attempt, epoch, commit, outcome
                in rows("SELECT task, attempt, epoch, commit_id, outcome FROM acceptance")}

    def attempts(task):
        return [tuple(row) for row in rows(
            f"SELECT epoch, state FROM attempt WHERE task = '{task}' ORDER BY epoch"
        )]

    run = [flow, "run", source, *storage, "--workers", "2"]
    resume = [flow, "resume", source, *storage, "--workers", "2"]
    inspect = [flow, "inspect", *storage]
    started_at = now_ms()
    # A and D, then B's first attempt: the run stops with B waiting.
    first = invoke("initial chain failure", [*run, "--max-attempts", "3"], code=1)
    deadline = pending(first, "b", {**accepted, "c": ("pending", NO_VALUE)}, started_at,
                       EARLY_DELAY_MS)
    require(effects() == {"a": 1, "d": 1, "b": 1}, f"first run effects: {effects()}")
    original = receipts()
    require(set(original) == {"a", "d"}, f"accepted before resume: {original}")
    require(json.loads(first)["tasks"]["c"]["state"] == "waiting", f"C before B: {first}")
    require(attempts("b") == [(1, "failed")] and attempts("c") == [],
            f"B/C attempts before resume: {attempts('b')} {attempts('c')}")
    # A fresh execution of A would now return 1000: B's retry must use A's receipt.
    seed.write_text("1000", encoding="utf-8")
    retained = snapshot()
    require(json.loads(invoke("pending chain inspect", inspect)) == json.loads(first),
            "pending inspect changed the report")
    require(snapshot() == retained, "pending inspect wrote to the store")
    wait_until_eligible(deadline)

    b_value = {"total": 35, "label": "AB"}
    expected = {**accepted, "b": ("succeeded", b_value), "c": ("succeeded", {"report": "AB:35"})}
    finished = check_report(invoke("resume the chain", resume), expected)
    require(effects() == {"a": 1, "d": 1, "b": 2, "c": 1}, f"resume effects: {effects()}")
    after = receipts()
    require({task: after[task] for task in ("a", "d")} == original,
            f"A/D receipts changed across resume: {original} -> {after}")
    require(attempts("b") == [(1, "failed"), (2, "succeeded")]
            and attempts("c") == [(1, "succeeded")],
            f"B/C attempts after resume: {attempts('b')} {attempts('c')}")

    # C was admitted only after B's retry was accepted.
    [(b_accepted,)] = rows("SELECT accepted_at_ms FROM acceptance WHERE task = 'b'")
    [(c_started,)] = rows("SELECT started_at_ms FROM attempt WHERE task = 'c'")
    require(c_started >= b_accepted, f"C started at {c_started}, before B accepted at {b_accepted}")

    # Exact input lineage, read back through the public ancestry reader: C's
    # accepted attempt read B's accepted retry, which read A's original receipt.
    selector = ["--postgres"] if storage == ["--postgres"] else [storage[1]]
    edges = [{"consumer": "b", "input": "source", "upstream": "a", "upstream_slot": "return"},
             {"consumer": "c", "input": "summary", "upstream": "b", "upstream_slot": "return"}]
    for consumer, chain in (("b", ("a", "b")), ("c", ("a", "b", "c"))):
        reply = json.loads(invoke(
            f"{consumer} supplied ancestry",
            [flow, "catalog", "upstream", *selector, consumer, after[consumer][0]],
        ))
        ancestry = reply["ancestry"]
        nodes = [{"task": task, "attempt": after[task][0], "commit": after[task][2],
                  "outcome": after[task][3], "control_only": []} for task in chain]
        require(reply["route"] == "engine" and ancestry["root"]["task"] == consumer
                and ancestry["edges"] == edges[:len(chain) - 1] and ancestry["nodes"] == nodes,
                f"{consumer} ancestry: {reply}")
    require(check_report(invoke("resume the finished chain", resume), expected) == finished,
            "resuming the finished chain changed its report")
    require(effects() == {"a": 1, "d": 1, "b": 2, "c": 1}, "resume of a finished chain ran a body")
    require(receipts() == after, "resume of a finished chain changed receipts")


DEFAULT_CASES = (
    ("chain", CHAIN, check_chain),
    ("recover", RECOVER, check_recovery),
    ("exhaust", EXHAUST, check_exhaustion),
    ("lost", LOST, check_loss),
    (
        "unclassified",
        EXHAUST.replace("raise RetryTask()", "raise ValueError()"),
        check_terminal_failure,
    ),
)

EXTENDED_CASES = (
    ("exponential", EXPONENTIAL, check_exponential),
    ("without_opt_in", FAILURE_SOURCE % ("", "RetryTask()"), check_terminal_failure),
    ("exponential_loss", LOST_SOURCE % exponential_policy(SHORT_DELAY_MS), check_loss),
)


def check_cases(root, flow, configure, cases=DEFAULT_CASES):
    for name, dag, check in cases:
        cwd = root / name
        cwd.mkdir()
        source = cwd / "dag.py"
        source.write_text(dag, encoding="utf-8")
        storage, invoke, snapshot, rows = configure(cwd)
        if check is check_chain:
            check(cwd, source, flow, storage, invoke, snapshot, rows)
        else:
            check(cwd, source, flow, storage, invoke, snapshot)


def install_sqlite_venv(root, wheel):
    env = {
        "PATH": os.defpath,
        "HOME": str(root),
        "TMPDIR": str(root),
        "LANG": "C.UTF-8",
        **WALL_CLOCK_ENV,
    }
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    bin_dir = venv / "bin"
    env["PATH"] = os.pathsep.join((str(bin_dir), os.defpath))
    command(
        "install wheel",
        [
            bin_dir / "python",
            "-I",
            "-m",
            "pip",
            "--isolated",
            "--disable-pip-version-check",
            "install",
            "--no-index",
            "--find-links", Path(wheel).parent, f"{wheel}[all]",
        ],
        root,
        env,
    )
    return bin_dir / "rflow", env


def check_native_policy_preflight(root, flow, env):
    python = flow.with_name("python")
    native = Path(
        subprocess.check_output(
            [python, "-I", "-c", "from rflow.local import _NATIVE; print(_NATIVE)"],
            env=env,
            text=True,
        ).strip()
    )
    policy = exponential_policy(SHORT_DELAY_MS)
    source = (
        "from pathlib import Path\nfrom rflow.local import task\n"
        f"@task(retry={policy!r})\ndef work():\n"
        "    Path('executed').touch()\n    return True\n"
    )
    # A frame whose retry does not match the source decorator is a malformed
    # request that every route, the execution engine included, refuses before
    # anything is written; the exact frame runs on the engine. An artifact
    # store is a value representation, not a route (stage 3): the exact
    # extended budget runs on the engine with one too.
    malformed = "invalid version-1 DAG request"
    for name, task, error in (
        ("exact", {"retry": policy}, None),
        ("omitted", {}, malformed),
        ("downgraded", {"retry": {"delay_ms": SHORT_DELAY_MS}}, malformed),
        ("artifact", {"retry": policy}, None),
    ):
        cwd = root / f"preflight-{name}"
        cwd.mkdir()
        options = ["--artifact-root", cwd / "cas"] if name == "artifact" else []
        frame = json.dumps({
            "version": 1, "source": source,
            "tasks": [{"name": "work", "inputs": {}, **task}],
            **({"artifacts": True} if options else {}),
        })
        result = subprocess.run(
            [native, "run", "--db", "run.sqlite", "--python", python, "--workers", "1", *options],
            input=frame, cwd=cwd, env=env, text=True, capture_output=True,
            check=False,
        )
        if error is None:
            report = json.loads(result.stdout or "{}")
            require(
                result.returncode == 0 and report.get("route") == "engine"
                and report["tasks"]["work"]["value"] is True,
                f"{name}: expected the engine to run the frame: {result!r}",
            )
            continue
        require(
            result.returncode == 2 and not result.stdout
            and result.stderr == f"flow-local: {error}\n",
            f"{name}: expected native refusal {error!r}: {result!r}",
        )
        require(not list(cwd.iterdir()), f"{name}: refusal left effects")


def check_sqlite(root, wheel, *, extended=False):
    flow, env = install_sqlite_venv(root, wheel)
    if extended:
        check_native_policy_preflight(root, flow, env)

    def configure(cwd):
        db = cwd / "run.sqlite"

        def invoke(label, argv, *, code=0):
            return command(label, argv, cwd, env, code=code)

        def rows(query):
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
                return conn.execute(query).fetchall()

        return ["--db", db], invoke, lambda: db_snapshot(db, ignore_empty_wal=True), rows

    check_cases(root, flow, configure, EXTENDED_CASES if extended else DEFAULT_CASES)


def check_postgres(root, wheel, image):
    docker = shutil.which("docker")
    require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
    require(
        len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
        "set TMPDIR to a shorter path for Unix sockets",
    )
    journey = Journey(root, Path(docker).resolve())
    journey.install(wheel)

    def configure(cwd):
        db = "ordinary_retry_" + cwd.name
        journey.sql("postgres", f"CREATE DATABASE {db}")
        env = journey.flow_env(db)

        def invoke(label, argv, *, code=0):
            return journey.command(label, argv, cwd=cwd, env=env, code=code)

        def rows(query):
            # The same read-only query; each row as JSON, in column order.
            return [tuple(json.loads(line).values()) for line in journey.sql(
                db, f"SET search_path TO flow_native_v2; SELECT row_to_json(q) FROM ({query}) AS q"
            ).splitlines() if line.startswith("{")]

        return ["--postgres"], invoke, lambda: journey.snapshot(db), rows

    with journey.server(image):
        check_cases(root, journey.flow, configure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--postgres", action="store_true", help="use socket-only PG16")
    mode.add_argument(
        "--extended",
        action="store_true",
        help="test three exponential retries (SQLite only)",
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PG16 image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    if args.extended:
        backend += ", extended"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-retry-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel, extended=args.extended)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed ordinary retry ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary retry ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
