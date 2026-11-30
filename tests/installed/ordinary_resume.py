"""Resume the pending frontier of an installed ordinary DAG after runner loss."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, sleep

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require
from postgres_preview import Journey

DAG = """\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


@task
def a_flag():
    record("a_flag")
    return False


@task
def a_empty():
    record("a_empty")
    return None


@task
def a_number():
    record("a_number")
    return 9223372036854775807


@task
def a_failed():
    record("a_failed")
    raise ValueError("ordinary failure")


@task(after=["a_flag", "a_empty", "a_number"])
def b_held():
    record("b_held")
    deadline = monotonic() + 20
    while not Path("release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)
    record("late_return")
    return 99


@task(inputs={"value": "b_held"})
def c_child(value):
    record("c_child")
    return value


@task(after=["c_child"])
def c_grandchild():
    record("c_grandchild")


@task(after=["a_failed"])
def c_failed_child():
    record("c_failed_child")


@task(inputs={"flag": "a_flag", "empty": "a_empty", "number": "a_number"})
def z_consumer(flag, empty, number):
    record("z_consumer")
    if flag is not False or empty is not None or type(number) is not int:
        raise AssertionError("incorrect predecessor types")
    if number != 9223372036854775807:
        raise AssertionError("incorrect predecessor value")
    return 42


@task
def z_unrelated():
    record("z_unrelated")
    return 73
"""


def wait_for(marker, runner=None):
    deadline = monotonic() + 8
    while monotonic() < deadline:
        if runner is not None:
            require(runner.poll() is None, "runner exited before the barrier")
        if marker.is_file() and marker.read_bytes() == b"once\n":
            return
        sleep(0.02)
    raise AssertionError(f"missing or repeated barrier marker: {marker.name}")


def lose_runner(run, cwd, env, flow, hold):
    # The a_* roots and b_held sort before both z_* tasks in the native ready
    # frontier. With one worker, the live barrier keeps all later work queued.
    release = cwd / "release"
    with subprocess.Popen(
        run, cwd=cwd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    ) as cli:
        try:
            wait_for(cwd / "b_held.effect", cli)
            hold()

            # Kill only this installed CLI's native engine, not the Python
            # wrapper or the live body. Pin the PID before checking its image.
            children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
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
                signal.pidfd_send_signal(fd, signal.SIGKILL)
            finally:
                os.close(fd)
            require(
                cli.wait(timeout=8) == 137, "native coordinator did not die by SIGKILL"
            )
        finally:
            # The held body may still execute even though acceptance is fenced.
            release.touch()
            try:
                cli.wait(timeout=35)
            except subprocess.TimeoutExpired:
                cli.kill()
                raise

    wait_for(cwd / "late_return.effect")


def check_resume(root, flow, storage, env, invoke, snapshot):
    cwd = root / "work"
    operator = root / "operator"
    cwd.mkdir()
    operator.mkdir()
    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    run = [flow, "run", source, *storage, "--workers", "1"]
    resume = [flow, "resume", source, *storage, "--workers", "1"]
    inspect = [flow, "inspect", *storage]

    def hold():
        ack = json.loads(
            invoke("fence live task", [flow, "cancel", "b_held", *storage], operator)
        )
        require(
            ack == {"version": 1, "task": "b_held", "disposition": "held"}
            and type(ack["version"]) is int,
            "expected a confirmed in-flight hold",
        )
        require(
            not (cwd / "late_return.effect").exists(), "body passed the closed gate"
        )

    accepted = {
        "a_flag": ("succeeded", False),
        "a_empty": ("succeeded", None),
        "a_number": ("succeeded", 2**63 - 1),
        "a_failed": ("failed", NO_VALUE),
    }
    completed = {
        "z_consumer": ("succeeded", 42),
        "z_unrelated": ("succeeded", 73),
    }
    retained = {
        **accepted,
        "b_held": ("held", NO_VALUE),
        "c_child": ("blocked", NO_VALUE),
        "c_grandchild": ("blocked", NO_VALUE),
        "c_failed_child": ("blocked", NO_VALUE),
        **dict.fromkeys(completed, ("pending", NO_VALUE)),
    }
    first_effects = {*accepted, "b_held", "late_return"}

    def check_effects(names):
        actual = {file.stem: file.read_bytes() for file in cwd.glob("*.effect")}
        require(
            actual == dict.fromkeys(names, b"once\n"),
            "unexpected or repeated task effects",
        )

    plan = json.loads(invoke("plan ordinary DAG", [flow, "plan", source], cwd))
    require(
        {entry["name"] for entry in plan["tasks"]} == retained.keys()
        and all("retry" not in entry for entry in plan["tasks"]),
        "fixture must declare the complete graph without a retry policy",
    )
    lose_runner(run, cwd, env, flow, hold)
    check_effects(first_effects)
    source.unlink()
    before = snapshot()
    pending = check_report(
        invoke("source-free inspect after exit", inspect, operator), retained
    )
    require(snapshot() == before, "inspection changed the store")

    # Keep declarations identical while changing runnable code. The pending
    # frontier is already eligible, so drift must be refused before any writes.
    source.write_text(
        DAG.replace('record("z_consumer")', 'record("changed")'), encoding="utf-8"
    )
    require(
        json.loads(invoke("plan changed source", [flow, "plan", source], cwd)) == plan,
        "fixture source edit unexpectedly changed the static plan",
    )
    reply = invoke("refuse changed-source resume", resume, cwd, code=2)
    require(not reply.strip(), "changed source unexpectedly returned a report")
    require(snapshot() == before, "changed-source refusal mutated the store")
    check_effects(first_effects)

    source.write_text(DAG, encoding="utf-8")
    expected = {**retained, **completed}
    finished = check_report(
        invoke("resume the ordinary frontier", resume, cwd, code=1), expected
    )
    require(
        all(
            finished[name] == pending[name]
            for name in retained.keys() - completed.keys()
        ),
        "resume changed previously accepted, held, or blocked task rows",
    )
    check_effects(first_effects | completed.keys())
    require(
        check_report(invoke("repeated resume", resume, cwd, code=1), expected)
        == finished,
        "repeated resume changed the report",
    )
    source.unlink()
    after = snapshot()
    require(
        check_report(invoke("final source-free inspect", inspect, operator), expected)
        == finished,
        "resumed report did not persist",
    )
    require(snapshot() == after, "final inspection changed the store")
    require(not any(operator.iterdir()), "operator commands created local files")
    check_effects(first_effects | completed.keys())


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
            wheel,
        ],
        root,
        env,
    )
    db = root / "run.sqlite"

    def invoke(label, argv, cwd, *, code=0):
        return command(label, argv, cwd, env, code=code)

    check_resume(
        root,
        bin_dir / "flow",
        ["--db", db],
        env,
        invoke,
        lambda: db_snapshot(db, ignore_empty_wal=True),
    )


def check_postgres(root, wheel, image):
    docker = shutil.which("docker")
    require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
    require(
        len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
        "set TMPDIR to a shorter path for Unix sockets",
    )
    journey = Journey(root, Path(docker).resolve())
    journey.install(wheel)
    db = "ordinary_resume"
    env = journey.flow_env(db)

    def invoke(label, argv, cwd, *, code=0):
        return journey.command(label, argv, cwd=cwd, env=env, code=code)

    with journey.server(image):
        journey.sql("postgres", f"CREATE DATABASE {db}")
        check_resume(
            root,
            journey.flow,
            ["--postgres"],
            env,
            invoke,
            lambda: journey.snapshot(db),
        )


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
        with tempfile.TemporaryDirectory(prefix="rf-resume-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed ordinary resume ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary resume ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
