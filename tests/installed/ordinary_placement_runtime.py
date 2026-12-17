"""Explain runtime, definition and configuration mismatches with two real runtimes.

Installed ordinary placement on SQLite or private PostgreSQL 16 (WP06) with two
worker environments that genuinely differ: slot ``py313`` launches task code
with a CPython 3.13 virtual environment holding the exact wheel's files, and
slot ``py314`` uses the installed CPython 3.14 environment. ``load`` pins
Python 3.14; ``py313`` declares exact support that omits ``report``'s
revision; ``py314`` excludes ``extract``.

- Prospective ``flow explain`` answers task-to-worker and worker-to-task with
  ``interpreter_mismatch`` (runtime), ``unsupported_revision`` (definition) and
  ``explicitly_excluded`` (configuration) from the launcher's measurements.
- The run retains each incarnation's measured runtime once; ``extract`` runs
  on CPython 3.13 and ``load``/``report`` on 3.14 only.
- Retained ``discover-placement`` (both directions, CLI and SDK) and
  ``inspect-placement`` explain the same mismatches from the store.
- A pin no online runtime satisfies is refused before any store write.
"""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

from local_preview import ROOT, require
from ordinary_placement import Case, discover, explain_command, measured_runtime
from ordinary_rerun import install
from postgres_preview import Journey

SOURCE = b'''\
"""Installed runtime-pin fixture."""

import sys
from pathlib import Path

from flow_sdk.local import task


def release():
    return f"{sys.version_info[0]}.{sys.version_info[1]}"


def minor():
    return sys.version_info[1]


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(release() + "\\n")


@task
def extract():
    record("extract")
    return minor()


@task(inputs={"value": "extract"})
def load(value):
    record("load")
    return value * 100 + minor()


@task(inputs={"value": "load"})
def report(value):
    record("report")
    return value
'''
TASKS = ("extract", "load", "report")
STALE = "sha256:" + "0" * 64


def py313_environment(root, wheel, python313, env):
    """A CPython 3.13 venv holding the exact wheel's importable files.

    The wheel is tagged for CPython 3.14, so pip refuses it here; its Python
    package and dist metadata are copied unchanged (no scripts or data), which
    is all a worker interpreter imports.
    """
    venv = root / "py313"
    subprocess.run([python313, "-I", "-m", "venv", "--without-pip", venv], cwd=root, env=env,
                   check=True, capture_output=True, timeout=120)
    python = venv / "bin/python"
    site = Path(subprocess.run(
        [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
        cwd=root, env=env, check=True, capture_output=True, text=True, timeout=30,
    ).stdout.strip())
    require(site.is_relative_to(venv), "3.13 site-packages must stay within its venv")
    with zipfile.ZipFile(wheel) as archive:
        members = [name for name in archive.namelist() if ".data/" not in name.split("/", 1)[0] + "/"]
        require(any(name.startswith("flow_sdk/") for name in members), "wheel lacks flow_sdk")
        archive.extractall(site, members)
    return python


def fresh(case):
    case.exact = SOURCE
    case.source.write_bytes(SOURCE)
    return case


def policy(py313, plan=None, *, pin="3.14"):
    profiles = {
        "py313": {"python": str(py313)},
        "py314": {"exclude": {"tasks": ["extract"]}},
    }
    if plan is not None:
        # Exact definition support that pins a different revision for report.
        profiles["py313"]["supported"] = {"extract": plan, "load": plan, "report": STALE}
    return {"runtime": {"load": {"python": pin}}, "profiles": profiles}


def rows(report):
    return [(row["task"], row["worker"], row["compatible"], row["reasons"]) for row in report["matches"]]


def check_prospective(case, py313, mismatch):
    case.set_policy(policy(py313))
    report = json.loads(case.run("explain task load", explain_command(case, "task", "load"), timeout=60))
    plan = report["plan_revision"]
    require(rows(report) == [
        ("load", "py313", False, [mismatch]),
        ("load", "py314", True, []),
    ], f"task-to-worker runtime explanation: {report}")
    case.set_policy(policy(py313, plan))
    by_313 = json.loads(case.run("explain worker py313", explain_command(case, "worker", "py313"),
                                 timeout=60))
    require(rows(by_313) == [
        ("extract", "py313", True, []),
        ("load", "py313", False, [mismatch]),
        ("report", "py313", False, [{"code": "unsupported_revision"}]),
    ], f"worker-to-task explanation for py313: {by_313}")
    by_314 = json.loads(case.run("explain worker py314", explain_command(case, "worker", "py314"),
                                 timeout=60))
    require(rows(by_314) == [
        ("extract", "py314", False, [{"code": "explicitly_excluded"}]),
        ("load", "py314", True, []),
        ("report", "py314", True, []),
    ], f"worker-to-task explanation for py314: {by_314}")
    return plan


def check_unsatisfiable_pin(case, py313, observed):
    before = case.snapshot()
    case.set_policy(policy(py313, pin="3.12"))
    result = subprocess.run(case.cli("run"), cwd=case.cwd, env=case.env, capture_output=True,
                            text=True, timeout=60, check=False)
    require(result.returncode == 2 and not result.stdout.strip()
            and "impossible configuration: no compatible profile for load" in result.stderr,
            f"unsatisfiable pin was not refused: {result.returncode}\n{result.stdout}\n{result.stderr}")
    require(case.snapshot() == before, "refused pin changed or created the store")
    explained = json.loads(case.run("explain unsatisfiable pin", explain_command(case, "task", "load"),
                                    timeout=60))
    require(rows(explained) == [
        ("load", slot, False, [{"code": "interpreter_mismatch", "required": "3.12",
                                "observed": observed[slot]["python"]}])
        for slot in ("py313", "py314")
    ], f"unsatisfiable pin explanation: {explained}")


def sdk_worker_discovery(case, worker):
    script = (
        "import json, sys; from flow_sdk.local import discover_worker_placement as d; "
        "backend = {'postgres': True} if sys.argv[2] == '--postgres' else {'db': sys.argv[2]}; "
        "print(json.dumps(d(sys.argv[1], **backend)))"
    )
    return json.loads(case.run(
        "SDK worker discovery",
        [case.journey.flow.with_name("python"), "-I", "-c", script, worker,
         "--postgres" if case.pg else str(case.db)],
    ))


def worker_discovery(case, worker):
    return json.loads(case.run(
        f"discover tasks for worker {worker}",
        [case.journey.flow, "discover-placement", "--worker", worker, *case.storage],
    ))


def inspect(case, run, revision, task, worker, *extra):
    return json.loads(case.run(
        f"inspect {task} for {worker}",
        [case.journey.flow, "inspect-placement", run, revision, task, worker, *case.storage, *extra],
    ))


def check_runtimes(case, py313):
    backend = "PostgreSQL" if case.pg else "SQLite"
    fresh(case)
    observed = {"py313": measured_runtime(case, py313), "py314": measured_runtime(case)}
    require(observed["py313"]["python"].startswith("3.13.")
            and observed["py314"]["python"].startswith("3.14.")
            and observed["py313"]["sdk"] == observed["py314"]["sdk"],
            f"worker environments do not differ only in runtime: {observed}")
    mismatch = {"code": "interpreter_mismatch", "required": "3.14",
                "observed": observed["py313"]["python"]}
    check_unsatisfiable_pin(case, py313, observed)
    plan = check_prospective(case, py313, mismatch)

    output = json.loads(case.run("pinned run", case.cli("run"), timeout=90))
    # Scalar values: extract's minor release, then load's appended to it.
    require(output["tasks"]["extract"]["value"] == 13
            and output["tasks"]["load"]["value"] == 1314
            and output["tasks"]["report"]["value"] == 1314,
            f"tasks did not run on their eligible runtimes: {output}")
    effects = {task: (case.cwd / f"{task}.effect").read_text(encoding="utf-8") for task in TASKS}
    require(effects == {"extract": "3.13\n", "load": "3.14\n", "report": "3.14\n"},
            f"task bodies ran on the wrong interpreter or more than once: {effects}")
    attempts = {row[0]: row for row in case.attempts()}
    state = "complete" if case.pg else "accepted"
    require(
        attempts.keys() == set(TASKS) and attempts["extract"][3:] == ("py313", 1, 1, state)
        and attempts["load"][3:] == ("py314", 1, 1, state)
        and attempts["report"][3:] == ("py314", 1, 1, state),
        f"pinned work was admitted to the wrong slot: {attempts}",
    )
    retained = {slot: json.loads(runtime) for slot, runtime in case.rows(
        f"SELECT logical_id, runtime FROM {case.schema}worker ORDER BY logical_id")}
    require(retained == observed, f"registration did not retain the measured runtimes: {retained}")

    # Retained task-to-worker.
    load = json.loads(discover(case, "load"))
    current = {w["worker_slot"]: w["worker_incarnation"] for w in load["current_workers"]}
    explained = {w["worker_incarnation"]: (w["compatible"], w["reasons"], w["runtime"])
                 for w in load["registered_workers"]}
    require(
        explained == {
            current["py313"]: (False, [mismatch], observed["py313"]),
            current["py314"]: (True, [], observed["py314"]),
        } and load["compatible_registered_workers"] == [current["py314"]],
        f"retained task discovery did not explain the runtime mismatch: {load}",
    )
    extract = json.loads(discover(case, "extract"))
    require({w["worker_incarnation"]: (w["compatible"], w["reasons"])
             for w in extract["registered_workers"]} == {
        current["py313"]: (True, []),
        current["py314"]: (False, [{"code": "explicitly_excluded"}]),
    }, f"retained configuration mismatch: {extract}")

    # Retained worker-to-task, both incarnations.
    for slot, expected in (
        ("py313", {"extract": (True, []), "load": (False, [mismatch]),
                   "report": (False, [{"code": "unsupported_revision"}])}),
        ("py314", {"extract": (False, [{"code": "explicitly_excluded"}]), "load": (True, []),
                   "report": (True, [])}),
    ):
        by_worker = worker_discovery(case, current[slot])
        found = {row["invocation"]["task"]: (row["compatible"], row["reasons"])
                 for row in by_worker["tasks"]}
        require(by_worker["accepted"] is True and by_worker["worker_slot"] == slot
                and found == expected,
                f"retained worker discovery for {slot}: {by_worker}")
        require(sdk_worker_discovery(case, current[slot]) == by_worker,
                "SDK worker discovery disagreed with the CLI")

    run, revision = load["invocation"]["run"], load["invocation"]["revision"]
    denied = inspect(case, run, revision, "load", current["py313"])
    require(denied["policy"] == {"status": "compatible"}
            and denied["runtime"] == {"status": "mismatch", "required": {"python": "3.14"},
                                      "reasons": [mismatch]}
            and denied["observed_runtime"] == observed["py313"],
            f"inspect did not explain the runtime mismatch: {denied}")
    admitted = inspect(case, run, revision, "load", current["py314"], "--attempt-epoch", "1")
    require(admitted["policy"] == {"status": "compatible"}
            and admitted["runtime"] == {"status": "match", "required": {"python": "3.14"}}
            and admitted["observed_runtime"] == observed["py314"],
            f"inspect did not confirm the admitted runtime: {admitted}")
    unpinned = inspect(case, run, revision, "report", current["py313"])
    require(unpinned["runtime"] == {"status": "not_required"}
            and unpinned["policy"]["status"] == "denied",
            f"inspect of a definition mismatch: {unpinned}")
    print(f"Runtime, definition and configuration mismatches explained ({backend}): "
          f"py313={observed['py313']['python']} py314={observed['py314']['python']}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--python313", type=Path, required=True,
                        help="a CPython 3.13 interpreter for the second worker environment")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython" or sys.version_info[:2] != (3, 14):
        parser.error("use a Linux CPython 3.14 interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    if not args.python313.is_absolute() or not args.python313.is_file():
        parser.error("--python313 must be an absolute interpreter path")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-runtime-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve() if docker else None)
            install(root, wheel, journey.env)
            py313 = py313_environment(root, wheel, args.python313, journey.env)
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "use a shorter TMPDIR")
                with journey.server(args.image) as version:
                    backend = f"PostgreSQL {version}"
                    check_runtimes(Case(journey, "runtime_pins", True), py313)
            else:
                check_runtimes(Case(journey, "runtime_pins", False), py313)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed runtime placement ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed runtime placement ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
