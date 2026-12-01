"""Verify one classified ordinary retry across installed processes and stores."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from time import sleep, time_ns

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require
from postgres_preview import Journey

# Leave time for fresh subprocesses and PostgreSQL snapshots before eligibility.
EARLY_DELAY_MS = 5000
SHORT_DELAY_MS = 250

RECOVER = (
    """\
from pathlib import Path

from flow_sdk.local import RetryTask
from flow_sdk.local import task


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
    return 9223372036854775807


@task(inputs={"flag": "flag", "empty": "empty", "number": "number"},
      retry={"delay_ms": %d})
def recover(flag, empty, number):
    if flag is not False or empty is not None or type(number) is not int:
        raise AssertionError("wrong predecessor types or values")
    if number != 9223372036854775807:
        raise AssertionError("wrong predecessor integer")
    first = not Path("recover.effect").exists()
    record("recover")
    if first:
        raise RetryTask()
    return 42
"""
    % EARLY_DELAY_MS
)

EXHAUST = (
    """\
from pathlib import Path

from flow_sdk.local import RetryTask
from flow_sdk.local import task


@task(retry={"delay_ms": %d})
def exhaust():
    with Path("attempts").open("ab") as effects:
        effects.write(b"attempt\\n")
    raise RetryTask()
"""
    % SHORT_DELAY_MS
)

LOST = (
    """\
import os
from pathlib import Path

from flow_sdk.local import task


@task(retry={"delay_ms": %d})
def lost():
    with Path("lost.effect").open("ab") as effect:
        effect.write(b"lost\\n")
        effect.flush()
        os.fsync(effect.fileno())
    os._exit(23)
"""
    % SHORT_DELAY_MS
)

SDK_RESUME = """\
import json
import sys

from flow_sdk.local import LocalRunIncomplete, resume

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


def wait_until_eligible(deadline):
    # The stored timestamp, not the process's exit time, decides eligibility.
    remaining_ms = deadline - now_ms()
    require(remaining_ms <= EARLY_DELAY_MS, "retry deadline too far in the future")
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

    started_at = now_ms()
    first = invoke("initial classified failure", run, code=1)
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
    unchanged_pending("early CLI resume", resume, code=1)
    require(now_ms() < deadline, "early CLI resume consumed the early window")
    unchanged_pending("early SDK resume", sdk, code=1)
    require(now_ms() < deadline, "early SDK resume did not exit before eligibility")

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
    first = invoke("initial exhaust run", [flow, "run", source, *storage], code=1)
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
        "abrupt opted-in body exit", [flow, "run", source, *storage], code=2
    )
    expected = {"lost": ("held", NO_VALUE)}
    held = check_report(stdout, expected)
    marker = cwd / "lost.effect"
    require(marker.read_bytes() == b"lost\n", "missing effect before abrupt exit")
    # No retry deadline was reported. Wait beyond the policy's delay before
    # reopening the store to check that it is still held, not retryable.
    sleep((SHORT_DELAY_MS + 75) / 1000)
    require(
        check_report(
            invoke("held resume", [flow, "resume", source, *storage], code=1), expected
        )
        == held,
        "resume did not preserve the hold",
    )
    retained = snapshot()
    require(
        check_report(invoke("held inspect", [flow, "inspect", *storage]), expected)
        == held,
        "opted-in body loss did not stay held",
    )
    require(snapshot() == retained, "held inspection wrote to the store")
    require(marker.read_bytes() == b"lost\n", "held task executed again")


def check_unclassified(cwd, source, flow, storage, invoke, snapshot):
    expected = {"exhaust": ("failed", NO_VALUE)}
    run = [flow, "run", source, *storage]
    resume = [flow, "resume", source, *storage]
    failed = check_report(invoke("unclassified first failure", run, code=1), expected)
    sleep((SHORT_DELAY_MS + 75) / 1000)
    require(
        check_report(invoke("unclassified failure resume", resume, code=1), expected)
        == failed,
        "unclassified failure changed after its configured delay",
    )
    require(
        (cwd / "attempts").read_bytes() == b"attempt\n", "unclassified failure retried"
    )
    retained = snapshot()
    require(
        check_report(
            invoke("unclassified failure inspect", [flow, "inspect", *storage]),
            expected,
        )
        == failed,
        "unclassified terminal failure was not retained",
    )
    require(
        snapshot() == retained, "unclassified failure inspection wrote to the store"
    )


def check_cases(root, flow, configure):
    for name, dag, check in (
        ("recover", RECOVER, check_recovery),
        ("exhaust", EXHAUST, check_exhaustion),
        ("lost", LOST, check_loss),
        (
            "unclassified",
            EXHAUST.replace("raise RetryTask()", "raise ValueError()"),
            check_unclassified,
        ),
    ):
        cwd = root / name
        cwd.mkdir()
        source = cwd / "dag.py"
        source.write_text(dag, encoding="utf-8")
        storage, invoke, snapshot = configure(cwd)
        check(cwd, source, flow, storage, invoke, snapshot)


def install_sqlite_venv(root, wheel):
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
            wheel,
        ],
        root,
        env,
    )
    return bin_dir / "flow", env


def check_sqlite(root, wheel):
    flow, env = install_sqlite_venv(root, wheel)

    def configure(cwd):
        db = cwd / "run.sqlite"

        def invoke(label, argv, *, code=0):
            return command(label, argv, cwd, env, code=code)

        return ["--db", db], invoke, lambda: db_snapshot(db, ignore_empty_wal=True)

    check_cases(root, flow, configure)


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

        return ["--postgres"], invoke, lambda: journey.snapshot(db)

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
        with tempfile.TemporaryDirectory(prefix="rf-retry-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed ordinary retry ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary retry ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
