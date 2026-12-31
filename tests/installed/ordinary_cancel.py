"""Verify source-free ordinary cancellation against an installed preview wheel."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from time import sleep

from local_preview import (
    NO_VALUE,
    ROOT,
    SENTINELS,
    check_report,
    command,
    db_snapshot,
    require,
)
from ordinary_retry import EARLY_DELAY_MS, now_ms, wait_until_eligible
from postgres_preview import Journey

DAG = """\
from fcntl import LOCK_EX, flock
from os import getcwd
from pathlib import Path
from time import sleep

from rflow.local import task


def record(name):
    with Path(name).open("ab") as marker:
        marker.write(b"once\\n")


def gate(name):
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    while not Path(name + ".release").is_file():
        getcwd()
        sleep(0.01)


@task
def prerequisite():
    record("prerequisite.started")
    gate("prerequisite")
    return 7


@task(inputs={"value": "prerequisite"})
def pre_dispatch(value):
    record("pre_dispatch.effect")
    return value


@task(inputs={"value": "pre_dispatch"})
def pre_dispatch_child(value):
    record("pre_dispatch_child.effect")
    return value


@task
def in_flight():
    # The lock lives exactly as long as this body's process: the test sees
    # the process end by acquiring it.
    with Path("in_flight.alive").open("wb") as alive:
        flock(alive, LOCK_EX)
        record("in_flight.effect")
        gate("in_flight")
        try:
            return 99
        finally:
            record("in_flight.returned")


@task(after=["in_flight"])
def in_flight_child():
    record("in_flight_child.effect")
    return None


@task(inputs={"value": "prerequisite"})
def independent(value):
    if value != 7:
        raise AssertionError("wrong independent input")
    record("independent.effect")
    return False
"""

RETRIES = f"""\
from pathlib import Path

from rflow.local import RetryTask, task


def attempt(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")
    if not Path("ready").exists():
        raise RetryTask()
    return 42


@task(retry={{"delay_ms": {EARLY_DELAY_MS}}})
def scheduled():
    return attempt("scheduled")


@task(retry={{"delay_ms": {EARLY_DELAY_MS}}})
def lost_reply():
    return attempt("lost_reply")
"""

SDK_READ = """\
import json
import sys

from rflow.local import cancel, inspect

task, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
print(json.dumps([cancel(task, **backend), inspect(**backend)]))
"""


# The execution engine's cancel outcome for each old disposition.
OUTCOMES = {"held": "held_for_recovery"}


def check_ack(stdout, name, disposition):
    ack = json.loads(stdout)
    if isinstance(ack, dict) and "route" not in ack:
        # Facet plans that stay on their old route (legacy_facets) keep its
        # exact acknowledgement.
        require(
            ack == {"version": 1, "task": name, "disposition": disposition}
            and type(ack["version"]) is int,
            f"{name}: expected {disposition} acknowledgement: {ack}",
        )
        return
    require(
        isinstance(ack, dict)
        and {key: ack.get(key) for key in ("version", "route", "task", "found", "outcome")}
        == {"version": 1, "route": "engine", "task": name, "found": True,
            "outcome": OUTCOMES.get(disposition, disposition)}
        and type(ack["version"]) is int and isinstance(ack.get("run"), str),
        f"{name}: expected {disposition} acknowledgement: {ack}",
    )


def wait_for(label, ready, runner):
    # No wall-clock deadline: the wait ends when the barrier is reached, or
    # fails when the run had exited and the barrier is still not reached. Once
    # the held body is stopped, the run may settle and exit as soon as the
    # independent task is accepted, so a barrier read after exit still counts.
    while True:
        exited = runner.done()
        if ready():
            return
        if exited:
            runner.result()  # Preserve the runner's sanitized error, if any.
            raise AssertionError(f"run exited at barrier: {label}")
        sleep(0.02)


def body_ended(path):
    # The body's process holds an exclusive lock on `path` from before its
    # first effect until it ends; once the lock can be taken it has ended.
    with path.open("rb") as alive:
        try:
            flock(alive, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            return False
        return True


def check_overlap(cwd, operator, flow, storage, invoke, snapshot):
    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    run = [flow, "run", source, *storage, "--workers", "2"]
    inspect = [flow, "inspect", *storage]

    def cancel(name, disposition):
        check_ack(
            invoke(f"cancel {name}", [flow, "cancel", name, *storage], operator),
            name,
            disposition,
        )

    def check_effects():
        for name in ("prerequisite.started", "in_flight.effect", "independent.effect"):
            require((cwd / name).read_bytes() == b"once\n", f"wrong effects: {name}")
        for name in ("pre_dispatch", "pre_dispatch_child", "in_flight_child"):
            require(not (cwd / f"{name}.effect").exists(), f"{name} executed")
        # The worker killed the held body before its release: it never returns.
        require(not (cwd / "in_flight.returned").exists(), "held body returned")

    expected = {
        "prerequisite": ("succeeded", 7),
        "pre_dispatch": ("cancelled", NO_VALUE),
        "pre_dispatch_child": ("blocked", NO_VALUE),
        "in_flight": ("held", NO_VALUE),
        "in_flight_child": ("blocked", NO_VALUE),
        "independent": ("succeeded", False),
    }
    with ThreadPoolExecutor(max_workers=1) as executor:
        # The held task leaves the run blocked: a completed report, exit 1.
        live = executor.submit(invoke, "overlapping run", run, cwd, code=1)
        try:
            wait_for(
                "both task bodies entered",
                lambda: (cwd / "prerequisite.started").exists()
                and (cwd / "in_flight.effect").exists(),
                live,
            )
            # Neither worker can finish until released. Neither operator command
            # has access to the original source file by path or through cwd.
            source.unlink()
            check_report(
                invoke("before cancellation", inspect, operator),
                dict.fromkeys(expected, ("pending", NO_VALUE)),
            )
            cancel("pre_dispatch", "cancelled_before_dispatch")
            cancel("in_flight", "held")
            # The worker learns of the hold at its next lease renewal and kills
            # the gated body, which can then never reach its return.
            wait_for(
                "held body stopped", lambda: body_ended(cwd / "in_flight.alive"), live
            )
            # The cancelled task's dependent fails at once; the held task's
            # dependent waits while the run is still active.
            during = {
                **expected,
                "prerequisite": ("pending", NO_VALUE),
                "independent": ("pending", NO_VALUE),
                "in_flight_child": ("pending", NO_VALUE),
            }
            check_report(
                invoke("inspect while bodies gated", inspect, operator), during
            )
            (cwd / "prerequisite.release").touch()

            def independent_accepted():
                stdout = invoke("inspect independent progress", inspect, operator)
                if json.loads(stdout)["tasks"]["independent"]["state"] == "succeeded":
                    check_report(stdout, expected)
                    return True
                return False

            wait_for(
                "independent acceptance", independent_accepted, live
            )
            check_effects()
        finally:
            # Release both fixture processes even if an assertion failed.
            (cwd / "prerequisite.release").touch()
            (cwd / "in_flight.release").touch()
        ran = check_report(live.result(), expected)

    check_effects()
    retained = snapshot()
    cancel("independent", "already_accepted")
    ack, reopened = json.loads(
        invoke(
            "SDK accepted cancellation and passive reopen",
            [flow.with_name("python"), "-I", "-c", SDK_READ, "independent", *storage],
            operator,
        )
    )
    check_ack(json.dumps(ack), "independent", "already_accepted")
    require(check_report(json.dumps(reopened), expected) == ran, "SDK report changed")
    unknown = json.loads(invoke(
        "reject unknown task prefix",
        [flow, "cancel", "pre_dispatch_chil", *storage],
        operator,
        code=1,
    ))
    require(
        unknown.get("found") is False and unknown.get("outcome") == "not_found",
        "unknown task received an acknowledgement",
    )
    require(
        check_report(invoke("inspect after runner exit", inspect, operator), expected)
        == ran,
        "passive CLI reopen changed the report",
    )
    require(
        snapshot() == retained,
        "accepted cancel, unknown cancel, or inspect wrote state",
    )
    check_effects()


def check_retry(cwd, operator, flow, storage, invoke, snapshot, env, sentinels):
    source = cwd / "dag.py"
    source.write_text(RETRIES, encoding="utf-8")
    inspect = [flow, "inspect", *storage]
    expected = dict.fromkeys(("scheduled", "lost_reply"), ("held", NO_VALUE))
    started_at = now_ms()
    first = json.loads(
        # Stop after the two first attempts: both retries stay scheduled.
        invoke("schedule retries", [flow, "run", source, *storage, "--max-attempts", "2"],
               cwd, code=1)
    )
    deadlines = [first["tasks"][name].pop("eligible_at_ms", None) for name in expected]
    require(
        all(
            type(value) is int
            and started_at + EARLY_DELAY_MS <= value <= now_ms() + EARLY_DELAY_MS
            for value in deadlines
        ),
        "missing or invalid scheduled retry deadline",
    )
    check_report(
        json.dumps(first), dict.fromkeys(expected, ("retry_waiting", NO_VALUE))
    )

    source.unlink()
    check_ack(
        invoke(
            "cancel scheduled retry", [flow, "cancel", "scheduled", *storage], operator
        ),
        "scheduled",
        "held",
    )
    # Fail only delivery of the reply, not the storage operation. A nonzero exit
    # with no acknowledgement must not be interpreted as a rollback.
    with open("/dev/full", "wb") as sink:
        lost = subprocess.run(
            [flow, "cancel", "lost_reply", *storage],
            cwd=operator,
            env=env,
            stdout=sink,
            stderr=subprocess.PIPE,
            check=False,
        )
    stderr = lost.stderr.decode("utf-8", errors="replace")
    require(
        not any(token in stderr for token in sentinels), "lost reply leaked a sentinel"
    )
    require(
        lost.returncode == 2 and "inspect" in stderr,
        "undeliverable acknowledgement did not direct the operator to inspect",
    )
    require(now_ms() < min(deadlines), "fixture missed the scheduled retry window")
    held = check_report(
        invoke("inspect ambiguous cancellation", inspect, operator), expected
    )

    wait_until_eligible(max(deadlines))
    source.write_text(RETRIES, encoding="utf-8")
    (cwd / "ready").touch()  # Any erroneously rearmed retry would now succeed.
    require(
        check_report(
            invoke(
                "exact resume cannot rearm",
                [flow, "resume", source, *storage],
                cwd,
                code=1,
            ),
            expected,
        )
        == held,
        "exact resume changed the holds",
    )
    source.unlink()
    retained = snapshot()
    require(
        check_report(
            invoke("inspect retained retry holds", inspect, operator), expected
        )
        == held,
        "retry holds did not survive passive reopen",
    )
    require(snapshot() == retained, "passive retry inspection wrote state")
    for name in expected:
        require((cwd / f"{name}.effect").read_bytes() == b"once\n", f"{name} retried")


def check_cases(root, flow, configure):
    operator = root / "operator"
    operator.mkdir()
    for name in ("empty", "overlap", "retry"):
        cwd = root / name
        cwd.mkdir()
        storage, invoke, snapshot, env, sentinels = configure(cwd)
        if name == "empty":
            empty = snapshot()
            stdout = invoke(
                "refuse empty store",
                [flow, "cancel", "scheduled", *storage],
                operator,
                code=2,
            )
            require(not stdout.strip(), "empty store received an acknowledgement")
            require(snapshot() == empty, "cancel created or initialized a store")
        elif name == "overlap":
            check_overlap(cwd, operator, flow, storage, invoke, snapshot)
        else:
            check_retry(cwd, operator, flow, storage, invoke, snapshot, env, sentinels)
        require(not any(operator.iterdir()), "operator command created local files")


def check_sqlite(root, wheel):
    env = {
        "PATH": os.defpath,
        "HOME": str(root),
        "TMPDIR": str(root),
        "LANG": "C.UTF-8",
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

    def configure(cwd):
        db = cwd / "run.sqlite"

        def invoke(label, argv, directory, *, code=0):
            return command(label, argv, directory, env, code=code)

        def snapshot():
            if cwd.name == "empty":
                return tuple(sorted(cwd.iterdir()))
            return db_snapshot(db, ignore_empty_wal=True)

        return ["--db", db], invoke, snapshot, env, SENTINELS

    check_cases(root, bin_dir / "rflow", configure)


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
        db = "ordinary_cancel_" + cwd.name
        journey.sql("postgres", f"CREATE DATABASE {db}")
        env = journey.flow_env(db)

        def invoke(label, argv, directory, *, code=0):
            return journey.command(label, argv, cwd=directory, env=env, code=code)

        return (
            ["--postgres"],
            invoke,
            lambda: journey.snapshot(db),
            env,
            journey.sentinels,
        )

    with journey.server(image):
        check_cases(root, journey.flow, configure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use disposable socket-only PG16"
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
    try:
        with tempfile.TemporaryDirectory(prefix="rf-cancel-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed ordinary cancel ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary cancel ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
