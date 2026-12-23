"""Resume installed ordinary Python and scalar YAML DAGs after runner loss."""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path
from time import sleep

from local_preview import NO_VALUE, ROOT, bodies_in, check_report, db_snapshot, require
from postgres_preview import Journey

DAG = """\
from os import getcwd
from pathlib import Path
from time import sleep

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
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    while not Path("release").is_file():
        getcwd()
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

YAML = """\
# Résumé fixture
schema_version: 1
dag_id: ordinary_resume
producers:
  a_flag: {callable: tasks.a_flag}
  a_empty: {callable: tasks.a_empty}
  a_number: {callable: tasks.a_number}
  a_failed: {callable: tasks.a_failed}
  b_held:
    callable: tasks.b_held
    after: [a_flag, a_empty, a_number]
  c_child:
    callable: tasks.c_child
    inputs:
      value: {task: b_held, output: result}
  c_grandchild: {callable: tasks.c_grandchild, after: [c_child]}
  c_failed_child: {callable: tasks.c_failed_child, after: [a_failed]}
  z_consumer:
    callable: tasks.z_consumer
    inputs:
      flag: {task: a_flag, output: result}
      empty: {task: a_empty, output: result}
      number: {task: a_number, output: result}
  z_unrelated: {callable: tasks.z_unrelated}
"""

SDK_RESUME = """\
import json
import sys
from pathlib import Path
from flow_sdk import local

if sys.prefix == sys.base_prefix or not Path(local.__file__).resolve().is_relative_to(sys.prefix):
    raise RuntimeError("SDK did not import from the acceptance venv")
source, manifest, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
try:
    report = local.resume(source, yaml=manifest, workers=1, **backend)
except local.LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(exc.returncode)
except local.LocalCommandError as exc:
    if not str(exc).startswith("ENGINE_RESUME_MISMATCH"):
        raise
    sys.exit(2)
else:
    print(json.dumps(report))
"""


def wait_for(marker, runner=None, log=None):
    """Wait for one barrier marker, bounded by the process that must write it.

    There is no wall-clock deadline. The wait ends when the marker holds one
    entry, or fails when it is repeated or invalid, or when its owner has
    ended: `runner` (a live CLI that must still be running at the barrier) or,
    without one, the last task body whose working directory is the marker's.
    """
    owner = None if runner is not None else bodies_in(marker.parent)
    while True:
        if runner is not None and runner.poll() is not None:
            detail = log.read_text(errors="replace")[-4000:] if log is not None else ""
            raise AssertionError(
                f"runner exited before the barrier (status {runner.returncode}): {detail}"
            )
        data = marker.read_bytes() if marker.is_file() else b""
        if data == b"once\n":
            return
        require(b"once\n".startswith(data), f"repeated or invalid barrier marker: {marker.name}")
        if owner is not None and (reason := owner()):
            data = marker.read_bytes() if marker.is_file() else b""
            require(data == b"once\n", f"{reason} before barrier marker {marker.name}")
            return
        sleep(0.02)


def lose_runner(run, cwd, env, flow, hold, *, held_task="b_held", started=None):
    # With one worker, the live barrier keeps all later work queued.
    # `started(cli)` runs once the runner is launched, before the barrier.
    release = cwd / "release"
    log = cwd / "lost-runner.stderr"
    with log.open("wb") as stderr, subprocess.Popen(
        run, cwd=cwd, env=env, stdout=subprocess.DEVNULL, stderr=stderr
    ) as cli:
        try:
            if started is not None:
                started(cli)
            wait_for(cwd / f"{held_task}.effect", cli, log)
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
            require(cli.wait() == 137, "native coordinator did not die by SIGKILL")
        finally:
            # The held body may still execute even though acceptance is fenced.
            release.touch()
            try:
                cli.wait(timeout=35)
            except subprocess.TimeoutExpired:
                cli.kill()
                raise

    wait_for(cwd / "late_return.effect")


def check_resume(root, flow, storage, env, invoke, snapshot, *, route):
    root.mkdir()
    cwd = root / "work"
    operator = root / "operator"
    cwd.mkdir()
    operator.mkdir()
    source = cwd / "dag.py"
    yaml_args, plan_args = [], []
    original = DAG.encode()
    manifest = cwd / "dag.yaml"
    if route != "python":
        unadorned = "\n".join(
            line for line in DAG.splitlines()
            if not line.startswith(("@task", "from flow_sdk.local import task"))
        )
        original = ("# Implémentation\r\n" + unadorned.replace("\n", "\r\n")).encode()
        manifest_bytes = YAML.rstrip("\n").replace("\n", "\r\n").encode()
        manifest.write_bytes(manifest_bytes)
        yaml_args, plan_args = ["--yaml", manifest], ["--json"]
    source.write_bytes(original)
    run = [flow, "run", source, *yaml_args, *storage, "--workers", "1"]
    resume = [flow, "resume", source, *yaml_args, *storage, "--workers", "1"]
    continuation = (
        [flow.with_name("python"), "-I", "-c", SDK_RESUME, source, manifest, *storage]
        if route == "yaml_sdk" else resume
    )
    inspect = [flow, "inspect", *storage]

    def hold():
        ack = json.loads(
            invoke("fence live task", [flow, "cancel", "b_held", *storage], operator)
        )
        require(
            {key: ack.get(key) for key in ("version", "route", "task", "found", "outcome")}
            == {"version": 1, "route": "engine", "task": "b_held", "found": True,
                "outcome": "held_for_recovery"},
            "expected a confirmed in-flight hold",
        )
        require(
            not (cwd / "late_return.effect").exists(), "body passed the closed gate"
        )

    # The engine claims in readiness order: the root z_unrelated is ready
    # before b_held and runs in the first leg; z_consumer waits behind it.
    accepted = {
        "a_flag": ("succeeded", False),
        "a_empty": ("succeeded", None),
        "a_number": ("succeeded", 2**63 - 1),
        "a_failed": ("failed", NO_VALUE),
        "z_unrelated": ("succeeded", 73),
    }
    completed = {
        "z_consumer": ("succeeded", 42),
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
            f"unexpected or repeated task effects: {sorted(actual)} not {sorted(names)}",
        )

    plan_command = [flow, "plan", source, *yaml_args, *plan_args]
    plan = json.loads(invoke("plan ordinary DAG", plan_command, cwd))
    require(
        {entry["name"] for entry in plan["tasks"]} == retained.keys()
        and all("retry" not in entry for entry in plan["tasks"]),
        "fixture must declare the complete graph without a retry policy",
    )
    lose_runner(run, cwd, env, flow, hold)
    check_effects(first_effects)
    source.unlink()
    if yaml_args:
        manifest.unlink()
    before = snapshot()
    pending = check_report(
        invoke("source-free inspect after exit", inspect, operator), retained
    )
    require(snapshot() == before, "inspection changed the store")

    def refuse(label, argv, diagnostic=None):
        reply = invoke(label, argv, cwd, code=2, error=diagnostic)
        require(not reply.strip(), f"{label}: refusal returned a report")
        require(snapshot() == before, f"{label}: refusal mutated the store")
        check_effects(first_effects)

    # The pending consumer is eligible. Change just one input at a time
    # while keeping declarations identical, reaching the native exact check.
    if yaml_args:
        manifest.write_bytes(manifest_bytes)
    changed_python = original.replace(b'record("z_consumer")', b'record("changed")')
    changes = [(source, original, changed_python)]
    if yaml_args:
        changes.append((manifest, manifest_bytes, manifest_bytes + b"\r\n# same graph"))
    for path, exact, changed in changes:
        require(changed != exact, f"{path.name}: fixture mutation did not apply")
        path.write_bytes(changed)
        require(
            json.loads(invoke("plan changed source", plan_command, cwd)) == plan,
            f"{path.name}: fixture edit unexpectedly changed the static plan",
        )
        refuse(f"refuse changed {path.name}", resume, "ENGINE_RESUME_MISMATCH")
        if route == "yaml_sdk":
            refuse(f"SDK refuses changed {path.name}", continuation)
        path.write_bytes(exact)

    if yaml_args:
        manifest.write_bytes(manifest_bytes + b"\r\ngroups: {batch: [z_consumer]}")
        refuse("refuse unsupported manifest", resume, "YAML_UNKNOWN_FIELD")
        manifest.write_bytes(manifest_bytes)

    expected = {**retained, **completed}
    finished = check_report(
        invoke("resume the ordinary frontier", continuation, cwd, code=1), expected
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
    if yaml_args:
        manifest.unlink()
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
    journey = Journey(root, None)
    journey.install(wheel)

    def invoke(label, argv, cwd, **kwargs):
        return journey.command(label, argv, cwd=cwd, **kwargs)

    for route in ("python", "yaml_cli", "yaml_sdk"):
        db = root / f"{route}.sqlite"
        check_resume(
            root / route, journey.flow, ["--db", db], journey.env, invoke,
            lambda: db_snapshot(db, ignore_empty_wal=True), route=route,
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
    with journey.server(image):
        for route in ("python", "yaml_cli", "yaml_sdk"):
            db = f"ordinary_resume_{route}"
            journey.sql("postgres", f"CREATE DATABASE {db}")
            env = journey.flow_env(db)

            def invoke(label, argv, cwd, **kwargs):
                return journey.command(label, argv, cwd=cwd, env=env, **kwargs)

            check_resume(
                root / route, journey.flow, ["--postgres"], env, invoke,
                lambda: journey.snapshot(db), route=route,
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
