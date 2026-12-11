"""Verify ambiguous ordinary body loss across installed CLI processes."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require

DAG = """\
import fcntl
import os
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


@task
def lost():
    with Path("lost.effect").open("ab") as effect:
        fcntl.flock(effect, fcntl.LOCK_EX)
        effect.write(b"lost\\n")
        effect.flush()
        os.fsync(effect.fileno())
        # Skip Python cleanup and the worker's result protocol. The kernel
        # releases the lock when this process exits.
        os._exit(23)


@task(inputs={"value": "lost"})
def dependent(value):
    Path("dependent.effect").touch()
    return value


@task
def z_independent():
    # No scheduler edge. Synchronize only the fixture, so this task cannot
    # complete before the lost child releases its effect file at process exit.
    deadline = monotonic() + 15
    while monotonic() < deadline:
        try:
            with Path("lost.effect").open("rb") as effect:
                fcntl.flock(effect, fcntl.LOCK_SH | fcntl.LOCK_NB)
                if effect.read() == b"lost\\n":
                    break
        except (FileNotFoundError, BlockingIOError):
            pass
        sleep(0.01)
    else:
        raise RuntimeError("lost child did not exit after its effect")
    with Path("independent.effect").open("ab") as effect:
        effect.write(b"independent\\n")
    return 42
"""


def check_effects(cwd):
    require((cwd / "lost.effect").read_bytes() == b"lost\n", "wrong lost effects")
    require(
        (cwd / "independent.effect").read_bytes() == b"independent\n",
        "wrong independent effects",
    )
    require(not (cwd / "dependent.effect").exists(), "dependent task executed")


def check_hold(root, flow, storage, invoke, snapshot, *, postgres=False):
    cwd = root / "ordinary-hold"
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    # On PostgreSQL, leave the independent task unclaimed at loss so the test
    # measures resume of queued work, rather than assuming an interrupted
    # peer's attempt is safe to repeat.
    workers = "1" if postgres else "2"
    run = [flow, "run", source, *storage, "--workers", workers]
    expected = {
        "lost": ("held", NO_VALUE),
        "dependent": ("blocked", NO_VALUE),
        "z_independent": ("succeeded", 42),
    }
    lost = invoke("lost body run", run, cwd, code=2)
    if postgres:
        # The renewable PostgreSQL owner retires on unknown completion.
        # Inspection cannot reclaim its lease or turn uncertainty into a verdict.
        require(not lost.strip(), "uncertain exchange returned a result report")
        before = snapshot()
        pending = json.loads(invoke("inspect pending loss", [flow, "inspect", *storage], cwd))
        require(
            pending["tasks"]["lost"] == {"status": "pending"}
            and pending["tasks"]["dependent"] == {"status": "pending"}
            and pending["tasks"]["z_independent"] == {"status": "pending"},
            "inspection did not preserve the pending loss frontier",
        )
        require(snapshot() == before, "pre-expiry inspection changed durable state")
        require((cwd / "lost.effect").read_bytes() == b"lost\n", "wrong lost effects")
        require(not (cwd / "independent.effect").exists(), "independent task ran before resume")
        ran = check_report(
            invoke(
                "resume after lease expiry",
                [flow, "resume", source, *storage, "--workers", "2"],
                cwd,
                code=1,
            ),
            expected,
        )
    else:
        ran = check_report(lost, expected)
    check_effects(cwd)
    retained = snapshot()

    # Valid source is still available: this must refuse the existing run.
    invoke("same store rerun", run, cwd, code=2)
    check_effects(cwd)
    require(snapshot() == retained, "rerun changed durable run state")

    # The runner exited and the DAG file is gone. Inspect from a new process
    # in a different working directory without giving it any source path.
    source.unlink()
    report = invoke("source-free inspect", [flow, "inspect", *storage], root)
    require(check_report(report, expected) == ran, "inspect differs from run report")
    require(snapshot() == retained, "inspect changed durable run state")
    check_effects(cwd)


def check_sqlite(root, wheel):
    env = {
        "PATH": os.defpath,
        "HOME": str(root),
        "TMPDIR": str(root),
        "LANG": "C.UTF-8",
    }
    venv = root / "venv"
    command("create fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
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

    check_hold(
        root,
        bin_dir / "flow",
        ["--db", db],
        invoke,
        lambda: db_snapshot(db, ignore_empty_wal=True),
    )


def check_postgres(root, wheel, image):
    # This optional path uses the G2 installed journey's disposable server and
    # redacted diagnostics. Never accept an external DSN or database name.
    from postgres_preview import Journey

    docker = shutil.which("docker")
    require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
    require(
        len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
        "set TMPDIR to a shorter path for Unix sockets",
    )
    journey = Journey(root, Path(docker).resolve())
    journey.install(wheel)
    with journey.server(image):
        db = "ordinary_hold"
        journey.sql("postgres", f"CREATE DATABASE {db}")
        env = journey.flow_env(db)

        def invoke(label, argv, cwd, *, code=0):
            return journey.command(label, argv, cwd=cwd, env=env, code=code)

        check_hold(
            root, journey.flow, ["--postgres"], invoke, lambda: journey.snapshot(db),
            postgres=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="preview wheel outside this checkout")
    parser.add_argument(
        "--postgres",
        action="store_true",
        help="use a disposable socket-only PG16 server",
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached Docker image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-hold-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel)
    except (
        AssertionError,
        OSError,
        ImportError,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary hold ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary hold ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
