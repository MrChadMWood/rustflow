"""Verify static plans and required-success control edges in an installed wheel."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from contextlib import contextmanager, nullcontext
from pathlib import Path

from local_preview import NO_VALUE, ROOT, check_report, db_snapshot, require
from ordinary_retry import now_ms, pending, wait_until_eligible
from postgres_preview import DSN, Journey

DELAY_MS = 4000
SOURCE_SENTINEL = "G2C_PRIVATE_BODY_729E"
PATH_SENTINEL = "G2C_PRIVATE_PATH_23D5"

DAG = f'''\
"""{SOURCE_SENTINEL}"""
from pathlib import Path
from flow_sdk.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(after=["seed", "control_task"], inputs={{"param": "data_task"}})
def finish(param):
    record("finish")
    if not Path("control_succeeded.effect").is_file() or param != 42:
        raise AssertionError("join ran before its predecessors succeeded")
    return param


@task(after=["seed"], retry={{"delay_ms": {DELAY_MS}}})
def control_task():
    record("control_task")
    if not Path("seed.effect").is_file():
        raise AssertionError("control branch ran before seed")
    if not Path("ready").is_file():
        raise RetryTask()
    record("control_succeeded")
    return False


@task(inputs={{"value": "seed"}}, after=["seed"])
def data_task(value):
    record("data_task")
    if type(value) is not int or value != 41:
        raise AssertionError("wrong data input")
    return value + 1


@task
def seed():
    record("seed")
    return 41


@task
def independent():
    record("independent")
    return -9


@task(after=["finish"])
def publish():
    record("publish")
    if not Path("finish.effect").is_file():
        raise AssertionError("descendant ran before join")
    return None
'''

PLAN = {
    "version": 1,
    "tasks": [
        {
            "name": "control_task",
            "inputs": {},
            "after": ["seed"],
            "retry": {"delay_ms": DELAY_MS},
        },
        {"name": "data_task", "inputs": {"value": "seed"}, "after": ["seed"]},
        {
            "name": "finish",
            "inputs": {"param": "data_task"},
            "after": ["control_task", "seed"],
        },
        {"name": "independent", "inputs": {}},
        {"name": "publish", "inputs": {}, "after": ["finish"]},
        {"name": "seed", "inputs": {}},
    ],
}

SDK_PLAN = """\
import json
import sys
from flow_sdk.local import plan

print(json.dumps(plan(sys.argv[1])))
"""

# Linux CPython recognizes this Windows-only standard-library module name at
# preflight but has no implementation. Add a probe only to the fresh test venv:
# importing the DAG then leaves evidence even when no task body would run.
IMPORT_PROBE = "import winsound\n"
PREDECESSORS = {
    "data_task": ("succeeded", 42),
    "independent": ("succeeded", -9),
    "seed": ("succeeded", 41),
}


def case(journey, name):
    """A run directory and its source file in a private source directory.

    The sentinel names the directory, not the file: an execution-engine plan
    carries its code bundle, whose module name is the file stem by design,
    but never the local path of the source."""
    cwd = journey.root / name
    (cwd / PATH_SENTINEL).mkdir(parents=True)
    return cwd, cwd / PATH_SENTINEL / "tasks.py"


def untouched_source(cwd, source, *others):
    """Only the source (in its directory) and `others` are in `cwd`."""
    return (set(cwd.iterdir()) == {source.parent, *others}
            and list(source.parent.iterdir()) == [source])


def with_import_probe(source):
    # Preserve the module docstring in its valid first-statement position.
    docstring, _, rest = source.partition("\n")
    return docstring + "\n" + IMPORT_PROBE + rest


def storage_for(journey, cwd, postgres):
    if postgres:
        db = "control_dag_" + cwd.name
        journey.sql("postgres", f"CREATE DATABASE {db}")
        return ["--postgres"], journey.flow_env(db), lambda: journey.snapshot(db)

    db = cwd / "run.sqlite"

    def snapshot():
        if not db.exists():
            require(not list(cwd.glob("run.sqlite*")), "unexpected SQLite sidecar")
            return None
        return db_snapshot(db, ignore_empty_wal=True)

    return ["--db", db], journey.env, snapshot


@contextmanager
def native_probe(site_packages):
    # Hide the bundled binary and detect even a swallowed attempt to launch it.
    native = site_packages / "flow_sdk/_bin/flow-local"
    saved = native.with_name("flow-local.saved")
    native.rename(saved)
    try:
        native.write_text(
            '#!/bin/sh\nprintf "native called\\n" > native.effect\nexit 9\n'
        )
        native.chmod(0o700)
        yield
    finally:
        saved.replace(native)


def check_plan(journey, site_packages):
    cwd, source = case(journey, "plan")
    source.write_text(with_import_probe(DAG), encoding="utf-8")
    with native_probe(site_packages):
        # Run before PG starts, with server settings that cannot be used.
        env = {**journey.env, DSN: "host=/nonexistent/rustflow-control-socket"}
        for label, argv in (
            ("CLI", [journey.flow, "plan", source]),
            ("SDK", [journey.flow.with_name("python"), "-I", "-c", SDK_PLAN, source]),
        ):
            stdout = journey.command(f"{label} static plan", argv, cwd=cwd, env=env)
            plan = json.loads(stdout)
            require(
                plan == PLAN and type(plan["version"]) is int,
                f"{label}: unexpected plan",
            )
            require(untouched_source(cwd, source), f"{label}: plan caused an effect")


def check_preflight(journey, postgres):
    cwd, source = case(journey, "preflight")
    storage, env, snapshot = storage_for(journey, cwd, postgres)
    untouched = snapshot()
    for label, invalid in (
        # finish consumes publish, which waits for finish on a control edge.
        (
            "mixed cycle",
            DAG.replace('inputs={"param": "data_task"}', 'inputs={"param": "publish"}'),
        ),
        (
            "missing control predecessor",
            DAG.replace('after=["finish"]', 'after=["missing"]'),
        ),
        ("relative import", DAG + "from . import helpers\n"),
    ):
        require(invalid != DAG, f"{label}: fixture mutation did not apply")
        source.write_text(with_import_probe(invalid), encoding="utf-8")
        for argv in (["plan", source], ["run", source, *storage]):
            journey.command(
                f"{label} {argv[0]}", [journey.flow, *argv], cwd=cwd, env=env, code=2
            )
            require(
                untouched_source(cwd, source), f"{label}: preflight caused an effect"
            )
            require(
                snapshot() == untouched,
                f"{label}: preflight initialized or changed the store",
            )


# Module-level code other than imports and functions: a constant, a helper
# built at import time and an effect. Planning reads it without running it;
# each attempt imports the module in a fresh interpreter, so it runs once per
# attempt.
MODULE_SCOPE = """
ANSWER = 41
OFFSET = {"value": ANSWER + 1}
record("module")


@task(inputs={"value": "seed"})
def uses_scope(value):
    return OFFSET["value"] + value - ANSWER
"""


def check_module_scope(journey, postgres):
    cwd, source = case(journey, "module_scope")
    source.write_text(DAG + MODULE_SCOPE, encoding="utf-8")
    storage, env, _ = storage_for(journey, cwd, postgres)
    (cwd / "ready").touch()
    planned = json.loads(journey.command(
        "module scope plan", [journey.flow, "plan", source], cwd=cwd, env=env,
    ))
    require(
        planned == {**PLAN, "tasks": sorted(
            PLAN["tasks"] + [{"name": "uses_scope", "inputs": {"value": "seed"}}],
            key=lambda row: row["name"],
        )},
        "module scope: unexpected plan",
    )
    require(not (cwd / "module.effect").exists(), "module scope: planning ran module code")
    report = json.loads(journey.command(
        "module scope run", [journey.flow, "run", source, *storage, "--workers", "2"],
        cwd=cwd, env=env,
    ))
    tasks = report["tasks"]
    require(report["state"] == "succeeded", f"module scope: run {report['state']}")
    require(tasks["uses_scope"]["value"] == 42, "module scope: wrong helper value")
    attempts = sum(entry["attempts"] for entry in tasks.values())
    require(
        (cwd / "module.effect").read_text() == "module\n" * attempts,
        "module scope: module code did not run once per attempt",
    )


def check_effects(cwd, attempts, *, succeeded=False):
    expected = {name: 1 for name in PREDECESSORS}
    expected["control_task"] = attempts
    if succeeded:
        expected.update(control_succeeded=1, finish=1, publish=1)
    actual = {path.stem: path.read_text() for path in cwd.glob("*.effect")}
    require(
        actual == {name: f"{name}\n" * count for name, count in expected.items()},
        "unexpected task effects or repeat execution",
    )


def check_retry(journey, postgres, *, succeed):
    cwd, source = case(journey, "recover" if succeed else "exhaust")
    source.write_text(DAG, encoding="utf-8")
    storage, env, snapshot = storage_for(journey, cwd, postgres)

    def invoke(label, action, *args, code=0):
        return journey.command(
            label, [journey.flow, action, *args], cwd=cwd, env=env, code=code
        )

    pending_tasks = {
        **PREDECESSORS,
        "finish": ("pending", NO_VALUE),
        "publish": ("pending", NO_VALUE),
    }
    started = now_ms()
    # A run follows its retries to settlement; stop after the four first
    # attempts so the retry stays scheduled across processes.
    first = invoke(
        "initial mixed DAG", "run", source, *storage, "--workers", "2",
        "--max-attempts", "4", code=1,
    )
    deadline = pending(first, "control_task", pending_tasks, started, DELAY_MS)
    check_effects(cwd, 1)
    retained = snapshot()

    source.unlink()
    require(
        json.loads(invoke("pending reopen", "inspect", *storage)) == json.loads(first),
        "pending report changed",
    )
    require(snapshot() == retained, "pending inspection changed durable state")
    wait_until_eligible(deadline)

    if succeed:
        (cwd / "ready").touch()
        # This changes only one control edge, not the source path, function
        # signature, retry policy, or data bindings. Verify it is a valid plan.
        source.write_text(
            DAG.replace('after=["seed", "control_task"]', 'after=["seed"]'),
            encoding="utf-8",
        )
        changed = json.loads(invoke("valid changed plan", "plan", source))
        expected = {
            **PLAN,
            "tasks": [
                {**row, "after": ["seed"]} if row["name"] == "finish" else row
                for row in PLAN["tasks"]
            ],
        }
        require(
            changed == expected, "control-edge edit did not produce the expected plan"
        )
        invoke(
            "eligible resume with changed control edge",
            "resume",
            source,
            *storage,
            code=2,
        )
        require(snapshot() == retained, "changed-edge refusal changed durable state")
        check_effects(cwd, 1)

    source.write_text(DAG, encoding="utf-8")
    if succeed:
        expected = {
            **PREDECESSORS,
            "control_task": ("succeeded", False),
            "finish": ("succeeded", 42),
            "publish": ("succeeded", None),
        }
    else:
        # A second classified failure is terminal. If the required edge was
        # lost on reopen, the join could run even after the failure was accepted.
        expected = {
            **PREDECESSORS,
            "control_task": ("failed", NO_VALUE),
            "finish": ("blocked", NO_VALUE),
            "publish": ("blocked", NO_VALUE),
        }
    resumed = invoke(
        "exact-source resume",
        "resume",
        source,
        *storage,
        "--workers",
        "2",
        code=0 if succeed else 1,
    )
    check_report(resumed, expected)
    check_effects(cwd, 2, succeeded=succeed)

    retained = snapshot()
    source.unlink()
    reopened = invoke("completed reopen", "inspect", *storage)
    require(
        json.loads(reopened) == json.loads(resumed), "resumed report did not persist"
    )
    require(snapshot() == retained, "final inspection changed durable state")
    check_effects(cwd, 2, succeeded=succeed)


def install_import_probe(journey):
    python = journey.flow.with_name("python")
    site_packages = Path(
        journey.command(
            "locate installed packages",
            [
                python,
                "-I",
                "-c",
                "import sysconfig; print(sysconfig.get_path('purelib'))",
            ],
        ).strip()
    ).resolve()
    require(
        site_packages.is_relative_to(journey.root / "venv"),
        "SDK is not in the fresh venv",
    )
    probe = site_packages / "winsound.py"
    with probe.open("x", encoding="utf-8") as stream:
        stream.write('from pathlib import Path\nPath("import.effect").touch()\n')
    cwd, _ = case(journey, "probe_check")
    journey.command(
        "verify module import probe", [python, "-I", "-c", IMPORT_PROBE], cwd=cwd
    )
    require((cwd / "import.effect").is_file(), "module import probe did not fire")
    return site_packages


def check_installed(root, wheel, postgres, image):
    docker = shutil.which("docker") if postgres else None
    if postgres:
        require(
            docker is not None, "Docker with a cached PostgreSQL 16 image is required"
        )
        require(
            len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
            "set TMPDIR to a shorter path for Unix sockets",
        )
    # The Docker executable is never called by the SQLite path.
    journey = Journey(root, docker)
    journey.install(wheel)
    journey.sentinels += (SOURCE_SENTINEL, PATH_SENTINEL)
    site_packages = install_import_probe(journey)

    check_plan(journey, site_packages)
    with journey.server(image) if postgres else nullcontext():
        check_preflight(journey, postgres)
        check_module_scope(journey, postgres)
        check_retry(journey, postgres, succeed=True)
        check_retry(journey, postgres, succeed=False)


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
        with tempfile.TemporaryDirectory(prefix="rf-control-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            check_installed(root, wheel, args.postgres, args.image)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed control DAG ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed control DAG ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
