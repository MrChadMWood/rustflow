"""Verify ambiguous ordinary body loss across installed CLI processes."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import sleep

from local_preview import (
    NO_VALUE,
    ROOT,
    check_report,
    command,
    db_snapshot,
    require,
    without_hold_guidance,
)

DAG = """\
import fcntl
import os
from pathlib import Path
from time import sleep

from rflow.local import task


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
    # No wall-clock bound: the lost child exits right after its effect, and
    # getcwd() fails once the test has removed this work directory.
    while True:
        try:
            with Path("lost.effect").open("rb") as effect:
                fcntl.flock(effect, fcntl.LOCK_SH | fcntl.LOCK_NB)
                if effect.read() == b"lost\\n":
                    break
        except (FileNotFoundError, BlockingIOError):
            pass
        os.getcwd()
        sleep(0.01)
    with Path("independent.effect").open("ab") as effect:
        effect.write(b"independent\\n")
    return 42
"""


HELD_DAG = """\
from os import getcwd
from pathlib import Path
from time import sleep

from rflow.local import task


@task
def lost():
    with Path("lost.effect").open("ab") as effect:
        effect.write(b"lost\\n")
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    while not Path("release").exists():
        getcwd()
        sleep(0.01)
    return 5


@task(inputs={"value": "lost"})
def dependent(value):
    with Path("dependent.effect").open("ab") as effect:
        effect.write(b"dependent\\n")
    return value + 1


@task
def z_independent():
    with Path("independent.effect").open("ab") as effect:
        effect.write(b"independent\\n")
    return 42
"""
ACTOR = "installed-operator"
EXPLANATION = "Reviewed the body: it wrote its effect once and will not finish, so abandon it."


def check_effects(cwd, lost=1, dependent=0):
    require((cwd / "lost.effect").read_bytes() == b"lost\n" * lost, "wrong lost effects")
    require(
        (cwd / "independent.effect").read_bytes() == b"independent\n",
        "wrong independent effects",
    )
    if dependent:
        require(
            (cwd / "dependent.effect").read_bytes() == b"dependent\n" * dependent,
            "wrong dependent effects",
        )
    else:
        require(not (cwd / "dependent.effect").exists(), "dependent task executed")


def check_exit(root, flow, storage, invoke, snapshot):
    """A body that exits without the result protocol: on the execution
    engine that is the attempt's final `child_protocol` failure (no hold
    without a once-only effect), its dependant is `upstream_failed` and the
    independent task still finishes. Nothing repeats the lost body."""
    cwd = root / "ordinary-hold"
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    RUN = "lost-exit"
    run = [flow, "run", source, *storage, "--workers", "2", "--run-id", RUN]
    expected = {
        "lost": ("failed", NO_VALUE),
        "dependent": ("blocked", NO_VALUE),
        "z_independent": ("succeeded", 42),
    }
    ran = check_report(invoke("lost body run", run, cwd, code=1), expected)
    require(
        ran["lost"].get("failure_class") == "child_protocol",
        "lost body was not a child protocol failure",
    )
    check_effects(cwd)
    retained = snapshot()

    # Valid source is still available: the same run id replays the settled
    # run and resume finds no work. Neither repeats an effect nor writes.
    replay = check_report(invoke("same store run replay", run, cwd, code=1), expected)
    require(replay == ran, "run replay differs from the first report")
    resume = [flow, "resume", source, *storage, "--run-id", RUN]
    require(
        check_report(invoke("settled resume", resume, cwd, code=1), expected) == ran,
        "settled resume differs from the first report",
    )
    check_effects(cwd)
    require(snapshot() == retained, "replay or resume changed durable run state")

    # The runner exited and the DAG file is gone. Inspect from a new process
    # in a different working directory without giving it any source path.
    source.unlink()
    inspect = [flow, "inspect", *storage, "--run-id", RUN]
    report = invoke("source-free inspect", inspect, root)
    require(check_report(report, expected) == ran, "inspect differs from run report")
    require(snapshot() == retained, "inspect changed durable run state")
    check_effects(cwd)


def wait_for(path, live):
    # No wall-clock deadline: bounded by the live run, which must write `path`.
    while True:
        if path.exists():
            return
        if live.done():
            live.result()
            raise AssertionError(f"run exited before {path.name}")
        sleep(0.02)


def check_held(root, flow, storage, invoke, snapshot):
    """A body whose effects may have happened when it was cancelled is held:
    nothing repeats it until one recorded resolution, and every refused or
    passive command leaves the deployment unchanged."""
    cwd = root / "held-body"
    cwd.mkdir()
    operator = root / "held-operator"
    operator.mkdir()
    source = cwd / "dag.py"
    source.write_text(HELD_DAG, encoding="utf-8")
    RUN = "held-body"
    run = [flow, "run", source, *storage, "--workers", "2", "--run-id", RUN]
    expected = {
        "lost": ("held", NO_VALUE),
        "dependent": ("blocked", NO_VALUE),
        "z_independent": ("succeeded", 42),
    }
    with ThreadPoolExecutor(max_workers=1) as executor:
        live = executor.submit(invoke, "held body run", run, cwd, code=1)
        try:
            wait_for(cwd / "lost.effect", live)
            ack = json.loads(invoke(
                "cancel live body",
                [flow, "cancel", "lost", *storage, "--run-id", RUN],
                operator,
            ))
            require(
                without_hold_guidance(ack, 1)
                == {"version": 1, "route": "engine", "run": RUN, "task": "lost",
                        "found": True, "outcome": "held_for_recovery"},
                f"unexpected cancel acknowledgement: {ack}",
            )
        finally:
            (cwd / "release").touch()
        ran = check_report(live.result(), expected)
    check_effects(cwd)
    retained = snapshot()

    # Neither resume nor a linked rerun repeats the held body.
    resume = [flow, "resume", source, *storage, "--run-id", RUN]
    require(
        check_report(invoke("blocked resume", resume, cwd, code=1), expected) == ran,
        "blocked resume changed the held report",
    )
    refusal = invoke(
        "rerun of held parent",
        [flow, "rerun", source, *storage, "--parent", RUN, "--run-id", "again",
         "--from", "lost"],
        cwd,
        code=2,
        error="RERUN_UNCERTAIN",
    )
    require(refusal == "", "refused rerun printed a reply")
    check_effects(cwd)
    require(snapshot() == retained, "resume or refused rerun changed durable state")

    source.unlink()
    inspect = [flow, "inspect", *storage, "--run-id", RUN]
    require(
        check_report(invoke("source-free inspect", inspect, operator), expected) == ran,
        "inspect differs from run report",
    )
    holds = json.loads(
        invoke("list holds", [flow, "recovery", "list", *storage], operator)
    )["holds"]
    require(
        len(holds) == 1 and holds[0]["run"] == RUN and holds[0]["task"] == "lost"
        and holds[0]["state"] == "open",
        f"unexpected holds: {holds}",
    )
    epoch = holds[0]["epoch"]
    target = ["--run", RUN, "--task", "lost"]
    held = json.loads(
        invoke("inspect hold", [flow, "recovery", "inspect", *storage, *target], operator)
    )
    require(
        held["found"] is True and held["hold"]["epoch"] == epoch
        and held["invocation"]["state"] == "held" and held["resolutions"] == [],
        "held invocation inspection differs",
    )
    resolve = [flow, "recovery", "resolve", *storage, *target, "--actor", ACTOR,
               "--explanation", EXPLANATION]
    risk = ["--risk", "possible_overlap_and_duplicate_effects"]
    invoke(
        "stale epoch resolution",
        [*resolve, "--epoch", str(epoch + 1), "--action", "abandon"],
        operator,
        code=2,
        error="ENGINE_RESOLUTION_REFUSED",
    )
    invoke(
        "repeat without acknowledged risk",
        [*resolve, "--epoch", str(epoch), "--action", "authorise-repeat"],
        operator,
        code=2,
        error="give --risk possible_overlap_and_duplicate_effects",
    )
    # The operator's cancellation stands: a repeat of a cancelled body
    # contradicts it.
    invoke(
        "repeat of a cancelled body",
        [*resolve, "--epoch", str(epoch), "--action", "authorise-repeat", *risk],
        operator,
        code=2,
        error="ENGINE_RESOLUTION_REFUSED",
    )
    check_effects(cwd)
    require(snapshot() == retained, "a refused resolution or a read wrote state")

    # One recorded resolution settles the hold; a replay records nothing new.
    abandon = [*resolve, "--epoch", str(epoch), "--action", "abandon"]
    resolved = json.loads(invoke("abandon held body", abandon, operator))
    require(
        resolved["replayed"] is False
        and resolved["resolution"]["actor"] == ACTOR
        and resolved["resolution"]["explanation"] == EXPLANATION
        and resolved["after"]["invocation"]["state"] == "cancelled",
        "resolution did not settle the hold",
    )
    settled = snapshot()
    replayed = json.loads(invoke("replay resolution", abandon, operator))
    require(
        replayed["replayed"] is True
        and replayed["resolution"] == resolved["resolution"],
        "resolution replay differs",
    )
    require(snapshot() == settled, "resolution replay wrote state")
    # The cancellation reaches the dependant when a worker loop next
    # propagates it; until then the dependant still waits.
    final = {**expected, "lost": ("cancelled", NO_VALUE)}
    after = check_report(
        invoke("inspect after resolution", inspect, operator),
        {**final, "dependent": ("pending", NO_VALUE)},
    )
    require(after["z_independent"] == ran["z_independent"], "accepted task changed")
    require(
        json.loads(invoke("list after resolution", [flow, "recovery", "list", *storage],
                          operator))["holds"] == [],
        "resolved hold is still listed",
    )
    source.write_text(HELD_DAG, encoding="utf-8")
    finished = check_report(invoke("resume after resolution", resume, cwd, code=1), final)
    require(finished["dependent"]["state"] == "upstream_failed", "dependant not settled")
    settled = snapshot()
    require(
        check_report(invoke("settled resume", resume, cwd, code=1), final) == finished,
        "second resume changed the run",
    )
    require(snapshot() == settled, "settled resume wrote state")
    check_effects(cwd)


def check_hold(root, flow, storage, invoke, snapshot):
    check_exit(root, flow, storage, invoke, snapshot)
    check_held(root, flow, storage, invoke, snapshot)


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
            "--find-links", Path(wheel).parent, f"{wheel}[all]",
        ],
        root,
        env,
    )
    db = root / "run.sqlite"

    def invoke(label, argv, cwd, *, code=0, error=None):
        return command(label, argv, cwd, env, code=code, error=error)

    check_hold(
        root,
        bin_dir / "rflow",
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

        def invoke(label, argv, cwd, *, code=0, error=None):
            return journey.command(
                label, argv, cwd=cwd, env=env, code=code, error=error
            )

        check_hold(
            root, journey.flow, ["--postgres"], invoke, lambda: journey.snapshot(db)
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
