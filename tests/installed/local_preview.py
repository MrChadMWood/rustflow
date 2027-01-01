"""Run the G1 public journey against a composed wheel, not source imports."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, sleep

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().with_name("fixtures")
# Never retained or echoed: task stdout, stderr and the two credential-shaped
# parts of a fixture's exception text (a password value and a 40-character
# key). The exception's plain part may be retained only as the redacted
# attempt failure message; see failure_retention.py.
SENTINELS = (
    "G1_SENTINEL_STDOUT_4B5B14",
    "G1_SENTINEL_STDERR_08CDC7",
    "G1_SENTINEL_EXCEPTION_81C2E9",
    "G1KEY7c4e9a2f1b8d6e3a5c0f9b2d4e7a1c8f3b6",
)
NO_VALUE = object()
# The static declaration check's whole-process bound (five seconds plus one
# second per 128 KiB) only stops a hung checker. No installed journey has it
# as its subject, so the shared journey environments raise it on the wall
# clock like the other incidental limits, and a loaded host cannot fail a
# journey with STATIC_CHECK_DEADLINE before its oracle is reached.
WALL_CLOCK_ENV = {"RUSTFLOW_STATIC_CHECK_MS": "300000"}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def without_hold_guidance(ack, held):
    """Check a cancel acknowledgement's `next` guidance and return the rest.

    A cancellation that leaves `held` dispatched tasks held adds `next`, which
    names how to record a decision for each hold; otherwise it has no `next`.
    """
    ack = dict(ack)
    guidance = ack.pop("next", None)
    if held:
        require(
            isinstance(guidance, str)
            and guidance.startswith(
                f"{held} dispatched task(s) of run {ack.get('run')} are held for recovery"
            )
            and "`rflow recovery resolve`" in guidance
            and "`rflow recovery list`" in guidance,
            f"hold left without resolution guidance: {guidance!r}",
        )
    else:
        require(guidance is None, f"guidance without a hold: {guidance!r}")
    return ack


def _ended(owner):
    """Why `owner` can no longer make a condition true, or None while it can."""
    if hasattr(owner, "poll"):  # subprocess.Popen
        code = owner.poll()
        return None if code is None else f"process {owner.args!r} exited with status {code}"
    if hasattr(owner, "done"):  # concurrent.futures.Future
        if not owner.done():
            return None
        owner.result()  # Preserve the command's own diagnostics if it failed.
        return "the command finished"
    return owner() or None


def wait_until(ready, label, *owners, poll=0.02):
    """Return the first truthy `ready()`; there is no wall-clock deadline.

    A loaded host only makes the wait longer. The wait fails as soon as no
    owner can still make the condition true: a Popen that has exited, a Future
    that is done, or a callable that returns the reason it has ended. `ready`
    may raise to report a repeated or invalid marker. Every caller names at
    least one owner, so the wait is bounded by a process the test owns.
    """
    require(owners, f"{label}: an owned wait needs an owner")
    while True:
        value = ready()
        if value:
            return value
        for owner in owners:
            reason = _ended(owner)
            if reason:
                # The condition may have become true just before the owner ended.
                value = ready()
                if value:
                    return value
                raise AssertionError(f"{reason} before {label}")
        sleep(poll)


def wait_past(probe, label, seconds, poll=0.04):
    """Return the first truthy `probe()` for a state that a fixed instant brings.

    For example a lease that ends at a recorded time. `seconds` bounds when that
    instant has certainly passed, not how fast this host runs: the wait fails
    only on a probe that began after the bound, however long each probe took.
    """
    bound = monotonic() + seconds
    while True:
        late = monotonic() >= bound
        value = probe()
        if value:
            return value
        require(not late, f"{label}: not reached {seconds} s after the wait began")
        sleep(poll)


def pid_owner(pid, name):
    """An owner for one process that is not this test's child: it has ended
    once the process is gone or a zombie."""

    def ended():
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
        except OSError:
            return f"{name} (pid {pid}) exited"
        return f"{name} (pid {pid}) exited" if stat.rsplit(") ", 1)[1][0] in "ZX" else None

    return ended


def bodies_in(directory):
    """An owner for task bodies that outlive their runner: it has ended once
    no process of this user has its working directory under `directory`."""
    directory = Path(directory).resolve()

    def ended():
        for proc in Path("/proc").iterdir():
            if not proc.name.isdigit():
                continue
            try:
                cwd = Path(os.readlink(proc / "cwd"))
            except OSError:
                continue
            if cwd == directory or cwd.is_relative_to(directory):
                return None
        return f"no task body is left in {directory}"

    return ended


def command(label, args, cwd, env, *, code=0, error=None):
    result = subprocess.run(
        args, cwd=cwd, env=env, capture_output=True, check=False
    )
    stdout = result.stdout.decode("utf-8", errors="replace")
    stderr = result.stderr.decode("utf-8", errors="replace")
    # Check before including output in diagnostics, so this runner cannot echo a leak.
    require(
        not any(token in stdout or token in stderr for token in SENTINELS),
        f"{label}: task output or exception text leaked into command output",
    )
    require(
        result.returncode == code,
        f"{label}: expected exit {code}, got {result.returncode}\nstdout: {stdout}\nstderr: {stderr}",
    )
    if error is not None:
        require(error in stderr, f"{label}: unexpected refusal diagnostic: {stderr}")
    return stdout


# The PreviewStore route `status` words and the execution engine `state` each one names.
# `blocked` is an upstream failure, or (behind a hold, which settles nothing)
# a task still waiting in a blocked run; `pending` is any unsettled state.
ENGINE_STATES = {
    "succeeded": {"succeeded"},
    "failed": {"failed"},
    "blocked": {"upstream_failed", "waiting"},
    "pending": {"waiting", "ready", "running"},
    "retry_waiting": {"retry_wait"},
    "held": {"held"},
    "cancelled": {"cancelled"},
}
ENGINE_REPORT = {
    "version", "route", "run", "revision", "created_at_ms", "task_count", "sealed",
    "cancel_requested", "context", "state", "counts", "tasks",
}
ENGINE_ROW = {
    "state", "attempts", "retries_used", "trigger_rule", "failure", "failure_class",
    "failure_message", "cancel_requested", "value", "eligible_at_ms", "outputs",
    "materializations",
}
ENGINE_OUTPUT = {"codec_contract", "digest", "representation", "size", "store"}


def check_engine_report(report, expected):
    """Check an execution engine run report against PreviewStore expectations."""
    require(
        set(report) == ENGINE_REPORT and report["version"] == 1
        and report["route"] == "engine" and report["sealed"] is True
        and report["task_count"] == len(report["tasks"]),
        "invalid engine report shape",
    )
    tasks = report["tasks"]
    require(
        isinstance(tasks, dict) and tasks.keys() == expected.keys(),
        "unexpected task names",
    )
    for name, (status, value) in expected.items():
        row = tasks[name]
        allowed = ENGINE_STATES[status]
        # A task waiting behind a hold is blocked: nothing settles a hold.
        if status == "blocked" and row.get("state") == "waiting":
            allowed = allowed if "held" in report["counts"] else set()
        require(
            isinstance(row, dict) and row.get("state") in allowed and row.keys() <= ENGINE_ROW,
            f"{name}: expected {status} (engine {sorted(allowed)}), got {row}",
        )
        # Each accepted output slot's stored metadata (never the bytes).
        require(
            all(type(slot) is str and type(meta) is dict and {"codec_contract", "digest",
                "representation", "size"} <= meta.keys() <= ENGINE_OUTPUT
                for slot, meta in row.get("outputs", {}).items()),
            f"{name}: invalid output metadata",
        )
        if value is NO_VALUE:
            require("value" not in row, f"{name}: unexpected accepted value")
        else:
            require("value" in row, f"{name}: missing accepted value")
            actual = row["value"]
            require(
                type(actual) is type(value) and actual == value,
                f"{name}: wrong value or scalar type",
            )
    return tasks


def check_report(stdout, expected):
    report = json.loads(stdout)
    if isinstance(report, dict) and report.get("route") == "engine":
        return check_engine_report(report, expected)
    require(
        isinstance(report, dict) and set(report) == {"version", "tasks"},
        "invalid report shape",
    )
    require(
        type(report["version"]) is int and report["version"] == 1,
        "invalid report version",
    )
    tasks = report["tasks"]
    require(
        isinstance(tasks, dict) and tasks.keys() == expected.keys(),
        "unexpected task names",
    )
    for name, (status, value) in expected.items():
        row = tasks[name]
        require(
            isinstance(row, dict)
            and row.get("status") == status
            and row.keys() <= {"status", "value", "worker"},
            f"{name}: expected status {status} and a valid report row",
        )
        if value is NO_VALUE:
            require("value" not in row, f"{name}: unexpected accepted value")
        else:
            require("value" in row, f"{name}: missing accepted value")
            actual = row["value"]
            require(
                type(actual) is type(value) and actual == value,
                f"{name}: wrong value or scalar type",
            )
        if "worker" in row:
            require(isinstance(row["worker"], str), f"{name}: invalid worker identity")
    return tasks


def case(root, fixture):
    directory = root / fixture.stem
    directory.mkdir()
    source = directory / "dag.py"
    shutil.copyfile(fixture, source)
    return directory, source, directory / "run.sqlite"


def db_snapshot(db, *, ignore_empty_wal=False):
    # Compare durable file contents, not rebuildable WAL shared-memory bookkeeping.
    contents = db.read_bytes()
    require(contents.startswith(b"SQLite format 3\0"), "not a SQLite database")
    snapshot = {db.name: contents}
    for suffix in ("-wal", "-journal"):
        sidecar = db.with_name(db.name + suffix)
        if sidecar.exists():
            data = sidecar.read_bytes()
            # A read-only SQLite open can leave a zero-byte WAL file solely
            # for locking. Any WAL bytes or rollback journal still count.
            if data or suffix != "-wal" or not ignore_empty_wal:
                snapshot[sidecar.name] = data
    leaked = sorted(
        f"sentinel {index} in {name}"
        for index, token in enumerate(SENTINELS)
        for name, data in snapshot.items() if token.encode() in data
    )
    require(not leaked, f"task output or exception text leaked into durable run files: {leaked}")
    return snapshot


def check_overlap(root, flow, env):
    cwd, source, db = case(root, FIXTURES / "overlap.py")
    expected = {
        "flag": ("succeeded", False),
        "empty": ("succeeded", None),
        "combine": ("succeeded", 42),
    }
    run = [flow, "run", source, "--db", db, "--workers", "2"]
    stdout = command("two-worker run", run, cwd, env)
    tasks = check_report(stdout, expected)
    require(
        all((cwd / f"{name}.entered").is_file() for name in ("flag", "empty")),
        "missing rendezvous markers",
    )
    if "worker" in tasks["flag"] and "worker" in tasks["empty"]:
        require(
            tasks["flag"]["worker"] != tasks["empty"]["worker"],
            "overlap reported the same worker twice",
        )

    initial_db = db_snapshot(db, ignore_empty_wal=True)
    source.unlink()
    stdout = command("source-free inspect", [flow, "inspect", "--db", db], root, env)
    check_report(stdout, expected)
    require(
        db_snapshot(db, ignore_empty_wal=True) == initial_db,
        "inspect changed durable database bytes",
    )


def check_failure(root, flow, env):
    cwd, source, db = case(root, FIXTURES / "failure.py")
    run = [flow, "run", source, "--db", db]
    expected = {
        "upstream": ("succeeded", 7),
        "fails": ("failed", NO_VALUE),
        "blocked": ("blocked", NO_VALUE),
        "independent": ("succeeded", -9),
    }
    first = command("failing run", run, cwd, env, code=1)
    check_report(first, expected)
    first_run = json.loads(first)["run"]
    effects = cwd / "effects.txt"
    initial_effects = effects.read_bytes()
    require(
        sorted(initial_effects.splitlines()) == [b"fails:7", b"independent"],
        "wrong task executions",
    )
    require(not (cwd / "blocked.effect").exists(), "blocked task ran")

    # The run command has exited. Inspect from a fresh process without the DAG file.
    durable_db = db_snapshot(db, ignore_empty_wal=True)
    source.unlink()
    stdout = command("failed-run inspect", [flow, "inspect", "--db", db], cwd, env)
    check_report(stdout, expected)
    require(
        db_snapshot(db, ignore_empty_wal=True) == durable_db,
        "inspect changed durable database bytes",
    )
    require(effects.read_bytes() == initial_effects, "inspect executed a task body")
    require(not (cwd / "blocked.effect").exists(), "inspect executed the blocked task")
    check_failure_retention(flow, ["--db", db], cwd, env, db)
    shutil.copyfile(FIXTURES / "failure.py", source)

    # A deployment holds any number of runs: running the same plan
    # again in the same database submits a second run, executes its bodies
    # once more and leaves the first run's report unchanged.
    second = command("same database second run", run, cwd, env, code=1)
    check_report(second, expected)
    require(json.loads(second)["run"] != first_run, "the second run reused the first run")
    require(
        sorted(effects.read_bytes().splitlines())
        == sorted([b"fails:7", b"independent"] * 2),
        "the second run did not execute each runnable body once",
    )
    require(not (cwd / "blocked.effect").exists(), "the second run executed the blocked task")
    durable_db = db_snapshot(db, ignore_empty_wal=True)
    source.unlink()
    # The old command form no longer chooses among several runs.
    command("ambiguous inspect", [flow, "inspect", "--db", db], cwd, env, code=2,
            error="ENGINE_RUN_REQUIRED")
    stdout = command("first-run inspect",
                     [flow, "inspect", "--run-id", first_run, "--db", db], cwd, env)
    require(json.loads(stdout) == json.loads(first), "the second run changed the first run")
    require(
        db_snapshot(db, ignore_empty_wal=True) == durable_db,
        "inspect changed durable database bytes",
    )


def check_failure_retention(flow, storage, cwd, env, db):
    # The exception survives only as the redacted attempt failure message.
    from failure_retention import (
        check_attempt_failures, check_sqlite_retention, failure_message,
    )

    before = db_snapshot(db, ignore_empty_wal=True)
    attempts = command("attempt inspect", [flow, "inspect", "--attempts", *storage], cwd, env)
    check_attempt_failures(attempts, {"fails": "Error"})
    require(
        check_sqlite_retention(db, {failure_message("Error")}) == 1,
        "the failure message was not retained exactly once",
    )
    require(
        db_snapshot(db, ignore_empty_wal=True) == before, "attempt inspection wrote to the run"
    )


def check_unsupported(root, flow, env):
    cwd, source, db = case(root, FIXTURES / "unsupported.py")
    run = [flow, "run", source, "--db", db]
    command("unsupported protected declaration", run, cwd, env, code=2)
    require(not list(cwd.glob("run.sqlite*")), "unsupported path touched database")
    require(not list(cwd.glob("*.effect")), "unsupported path ran a task body")


def check_sdk(root, python, env):
    cwd, source, db = case(root, ROOT / "examples/local_preview/scalars.py")
    invocation = """\
import json
import sys
from pathlib import Path

import rflow.local as local
from rflow.local import inspect, run, task

if sys.prefix == sys.base_prefix or not Path(local.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()):
    raise RuntimeError("SDK did not import from the acceptance venv")
if not callable(task):
    raise RuntimeError("SDK did not export task")
source, db = sys.argv[1:]
print(json.dumps(run(source, db=db, workers=1) if source else inspect(db=db)))
"""
    expected = {
        "disabled": ("succeeded", False),
        "empty": ("succeeded", None),
        "total": ("succeeded", 42),
    }
    sdk = [python, "-I", "-c", invocation]
    check_report(command("SDK run", [*sdk, source, db], cwd, env), expected)
    source.unlink()
    check_report(command("SDK inspect", [*sdk, "", db], cwd, env), expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="preview wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rustflow-installed-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            # Do not inherit source/package/binary overrides or user pip configuration.
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
                **WALL_CLOCK_ENV,
            }
            venv = root / "venv"
            create = [sys.executable, "-I", "-m", "venv", venv]
            command("create fresh venv", create, root, env)
            bin_dir = venv / "bin"
            env["PATH"] = os.pathsep.join((str(bin_dir), os.defpath))
            python = bin_dir / "python"
            flow = bin_dir / "rflow"
            pip = [
                python,
                "-I",
                "-m",
                "pip",
                "--isolated",
                "--disable-pip-version-check",
            ]
            command("install wheel", [*pip, "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"], root, env)
            expected_version = f"RustFlow {wheel.name.split('-', 2)[1]}\n"
            for flag in ("--version", "version"):
                require(
                    command(f"installed flow {flag}", [flow, flag], root, env) == expected_version,
                    "installed CLI version does not match the wheel",
                )
            help_text = command("installed rflow help", [flow, "--help"], root, env)
            require(
                {"run", "inspect"} <= set(re.findall(r"\w+", help_text)),
                "missing commands",
            )
            options = {"run": ("--db", "--workers"), "inspect": ("--db",)}
            for name, flags in options.items():
                help_text = command(
                    f"flow {name} help", [flow, name, "--help"], root, env
                )
                require(
                    all(flag in help_text for flag in flags), f"missing {name} flags"
                )

            check_overlap(root, flow, env)
            check_failure(root, flow, env)
            check_unsupported(root, flow, env)
            check_sdk(root, python, env)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed local preview: {error}", file=sys.stderr)
        return 1

    print(f"PASS installed local preview: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
