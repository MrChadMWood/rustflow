"""Verify live and retained launch diagnostics and relocated SQLite resume.

`--lifecycle` extends the same relocated-install journey with variable-duration
tasks, Python objects, a long task beyond the fixed lease and
the largest accepted graph (see ordinary_environment_lifecycle.py).
"""

import argparse
import json
import platform
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, check_report, command, db_snapshot, require
from ordinary_rerun import check_effects
from ordinary_retry import (
    EARLY_DELAY_MS,
    RECOVER,
    SDK_RESUME,
    install_sqlite_venv,
    now_ms,
    pending,
    wait_until_eligible,
)

DISTRIBUTION = "rflow"
HOST_SENTINEL = "rf-private-host-13c816.invalid"
ENV_SENTINEL = "rf-private-value-07e382"

SDK_ENVIRONMENT = """\
import json
import sys
from rflow.local import LocalCommandError, environment

try:
    report = environment(db=sys.argv[1]) if len(sys.argv) == 2 else environment()
except LocalCommandError as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""

UNTRACKED_SOURCE = """\
from rflow.local import COMPLETED_EMPTY, task

@task(assets=["namespace:key"])
def producer():
    return COMPLETED_EMPTY
"""

# Install a temporary startup observer in the private venv for both the real
# console script and isolated SDK process. Record attempts even if caught inside
# the command. No tracing tool or permission to change the real hostname needed.
AUDIT_PROBE = """\
import os
import sys

with open(LOG, "a", encoding="utf-8") as log:
    log.write("ready\\n")

def observe(event, args):
    forbidden = event in {
        "sqlite3.connect", "subprocess.Popen", "os.system", "os.exec", "os.posix_spawn"
    }
    if event in {"open", "exec"}:
        path = args[0] if event == "open" else args[0].co_filename
        if isinstance(path, (str, bytes)):
            name = os.path.basename(os.fsdecode(path))
            forbidden = name == "dag.py" or name.startswith("run.sqlite")
    if forbidden:
        with open(LOG, "a", encoding="utf-8") as log:
            log.write(event + "\\n")

sys.addaudithook(observe)
"""


def diagnostic_command(label, argv, cwd, env, *, code=0, private=()):
    result = subprocess.run(
        argv, cwd=cwd, env=env, capture_output=True, text=True
    )
    require(
        not any(
            token in result.stdout or token in result.stderr
            for token in (HOST_SENTINEL, ENV_SENTINEL, *private)
        ),
        f"{label}: diagnostics leaked a private sentinel",
    )
    require(
        result.returncode == code, f"{label}: expected exit {code}, got {result.returncode}"
    )
    return result.stdout


def check_environment_report(label, stdout, expected):
    report = json.loads(stdout)
    require(
        report == expected and type(report["version"]) is int,
        f"{label}: unexpected v1 diagnostic fields or values",
    )


def check_diagnostics(flow, env, cwd, *, distinguish=False):
    python = flow.with_name("python")
    site_dir, metadata_path, version = json.loads(
        command(
            "locate installed distribution",
            [
                python,
                "-I",
                "-c",
                "import importlib.metadata as m, json, sys, sysconfig; "
                "d = m.distribution(sys.argv[1]); "
                "p = next(p for p in d.files if p.name == 'METADATA' "
                "and p.parent.suffix == '.dist-info'); "
                "print(json.dumps([sysconfig.get_path('purelib'), "
                "str(d.locate_file(p)), d.version]))",
                DISTRIBUTION,
            ],
            cwd,
            env,
        )
    )
    site = Path(site_dir).resolve()
    venv = flow.parent.parent
    require(site.is_relative_to(venv), "probe must stay within the private venv")
    if distinguish:
        # Modify only the second installation's diagnostic metadata. Leave the
        # installed package, interpreter, and native executable byte-identical.
        path = Path(metadata_path).resolve()
        require(path.is_relative_to(site), "metadata must stay within the private venv")
        changed = "999999+relocated"
        contents = path.read_bytes()
        header = f"\nVersion: {version}\n".encode()
        require(
            contents.count(header) == 1 and changed != version, "ambiguous version header"
        )
        path.write_bytes(contents.replace(header, f"\nVersion: {changed}\n".encode(), 1))
        version = changed
    expected = {
        "version": 1,
        "python": {
            "implementation": platform.python_implementation(),
            "version": platform.python_version(),
        },
        "platform": {"system": platform.system(), "machine": platform.machine()},
        "distribution": {"name": DISTRIBUTION, "version": version},
    }
    probe, startup = site / "_rf_environment_probe.py", site / "_rf_environment_probe.pth"
    log = venv.parent / "audit.log"
    probe.write_text(f"LOG = {str(log)!r}\n" + AUDIT_PROBE, encoding="utf-8")
    startup.write_text("import _rf_environment_probe\n", encoding="utf-8")
    diag_env = {
        **env,
        "HOSTNAME": HOST_SENTINEL,
        "PYTHONDONTWRITEBYTECODE": "1",
        "RUSTFLOW_POSTGRES_DSN": ENV_SENTINEL,
        "VIRTUAL_ENV": str(venv),
    }
    private = (str(cwd), str(venv.parent))
    before = {path.name: path.read_bytes() for path in cwd.iterdir()}
    try:
        for label, argv, code in (
            ("rflow environment", [flow, "environment"], 0),
            ("local.environment()", [python, "-IB", "-c", SDK_ENVIRONMENT], 0),
            ("refuse PostgreSQL selector", [flow, "environment", "--postgres"], 2),
        ):
            log.unlink(missing_ok=True)
            stdout = diagnostic_command(
                label, argv, cwd, diag_env, code=code, private=private
            )
            require(
                log.read_text() == "ready\n",
                f"{label}: unexpected source access, DB access or process startup",
            )
            if code == 0:
                check_environment_report(label, stdout, expected)
            else:
                require(not stdout.strip(), f"{label}: refusal returned a diagnostic report")
            require(
                {path.name: path.read_bytes() for path in cwd.iterdir()} == before,
                f"{label}: diagnostics changed the working directory",
            )
    finally:
        startup.unlink()
        probe.unlink()
    return expected


def check_retained(context, flow, env, db, *, expected=None):
    cwd = db.parent
    python = flow.with_name("python")
    before = db_snapshot(db, ignore_empty_wal=True) if db.exists() else None
    code = 2 if expected is None else 0
    private = (str(cwd), str(flow.parent.parent.parent)) if code == 0 else ()
    diag_env = {**env, "HOSTNAME": HOST_SENTINEL, "RUSTFLOW_POSTGRES_DSN": ENV_SENTINEL}
    for surface, argv in (
        ("rflow environment --db", [flow, "environment", "--db", db]),
        ("local.environment(db=...)", [python, "-IB", "-c", SDK_ENVIRONMENT, db]),
    ):
        label = f"{context}: {surface}"
        stdout = diagnostic_command(label, argv, cwd, diag_env, code=code, private=private)
        if expected is None:
            require(not stdout.strip(), f"{label}: refusal returned a diagnostic report")
        else:
            check_environment_report(label, stdout, expected)
        if before is None:
            require(not list(cwd.glob(db.name + "*")), f"{label}: created a missing store")
        else:
            require(
                db_snapshot(db, ignore_empty_wal=True) == before,
                f"{label}: diagnostic read changed durable SQLite contents",
            )


def facts(db):
    # Execution-engine tables: the deployment, the one run and its accepted
    # successes, read as an oracle without writing.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        namespace, incarnation = con.execute(
            "SELECT namespace, incarnation FROM deployment"
        ).fetchone()
        [(run, revision)] = con.execute("SELECT run, revision FROM run")
        receipts = {
            name: {"commit": commit, "outcome": outcome}
            for name, commit, outcome in con.execute(
                "SELECT task, commit_id, outcome FROM acceptance WHERE status = 'succeeded'"
            )
        }
    return {"namespace": namespace, "incarnation": incarnation}, run, revision, receipts


def check_untracked_materialization(root, flow, env):
    cwd = root / "untracked"
    cwd.mkdir()
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    source.write_text(UNTRACKED_SOURCE, encoding="utf-8")
    report = json.loads(
        command(
            "materialize without launch diagnostics",
            [flow, "materialize", source, "--db", db],
            cwd,
            env,
        )
    )
    producer = report["tasks"]["producer"]
    require(
        producer["state"] == "succeeded"
        and producer["materializations"]["namespace:key"]["coverage"] == "empty",
        f"untracked control did not record empty coverage: {report}",
    )
    source.unlink()
    check_retained("untracked materialization", flow, env, db)


def check_journey(root, wheel):
    first, second, cwd = (root / name for name in ("first-install", "new-install", "work"))
    for directory in (first, second, cwd):
        directory.mkdir()
    flow_a, env_a = install_sqlite_venv(first, wheel)
    flow_b, env_b = install_sqlite_venv(second, wheel)
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    initial_environment = check_diagnostics(flow_a, env_a, cwd)
    check_retained("missing database", flow_a, env_a, db)

    source.write_text(RECOVER, encoding="utf-8")
    storage = ["--db", db]
    accepted = {
        "flag": ("succeeded", False),
        "empty": ("succeeded", None),
        "number": ("succeeded", 2**63 - 1),
    }
    effects = dict.fromkeys((*accepted, "recover"), 1)
    started = now_ms()
    # The engine follows a retry in-process: stop after the four first
    # attempts so the retry stays scheduled for the relocated resume.
    baseline = command(
        "initial run", [flow_a, "run", source, *storage, "--max-attempts", "4"],
        cwd, env_a, code=1,
    )
    deadline = pending(baseline, "recover", accepted, started, EARLY_DELAY_MS)
    check_effects(cwd, effects)
    namespace, run, revision, receipts = facts(db)
    require(receipts.keys() == accepted.keys(), "missing baseline acceptance receipts")
    # An execution-engine deployment retains no launch environment report:
    # the retained diagnostic is refused (exit 2) and reads nothing.
    check_retained("fresh run", flow_a, env_a, db)

    # The old executable paths are no longer usable. Keep all DAG and SQLite
    # paths fixed to isolate the change in installation path.
    first.rename(root / "retired-install")
    require(
        check_diagnostics(flow_b, env_b, cwd, distinguish=True) != initial_environment,
        "replacement venv must have a distinguishable live diagnostic",
    )
    retained = db_snapshot(db, ignore_empty_wal=True)
    wait_until_eligible(deadline)
    original_plan = command("plan original source", [flow_b, "plan", source], cwd, env_b)
    source.write_text(
        RECOVER.replace('record("recover")', 'record("changed")'), encoding="utf-8"
    )
    require(
        json.loads(command("plan edited source", [flow_b, "plan", source], cwd, env_b))
        == json.loads(original_plan),
        "source edit changed the static plan instead of just its bytes",
    )
    refused = command(
        "refuse changed-source resume",
        [flow_b, "resume", source, *storage],
        cwd,
        env_b,
        code=2,
    )
    require(not refused.strip(), "changed-source resume returned a task report")
    require(
        db_snapshot(db, ignore_empty_wal=True) == retained,
        "changed-source resume wrote to SQLite",
    )
    check_effects(cwd, effects)

    source.write_text(RECOVER, encoding="utf-8")
    expected = {**accepted, "recover": ("succeeded", 42)}
    resume = [flow_b.with_name("python"), "-I", "-c", SDK_RESUME, source, *storage]
    finished = check_report(command("resume in new venv", resume, cwd, env_b), expected)
    latest_namespace, latest_run, latest_revision, latest_receipts = facts(db)
    require(
        (latest_namespace, latest_run, latest_revision) == (namespace, run, revision)
        and latest_receipts.keys() == expected.keys()
        and all(latest_receipts.get(name) == receipt for name, receipt in receipts.items()),
        "resume replaced a run identity or a committed predecessor result",
    )
    source.unlink()
    check_retained("source-free after retry", flow_b, env_b, db)
    inspect = [flow_b, "inspect", *storage]
    require(
        check_report(command("source-free inspect", inspect, cwd, env_b), expected)
        == finished,
        "resumed report did not persist",
    )
    check_effects(cwd, {**effects, "recover": 2})
    check_untracked_materialization(root, flow_b, env_b)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--lifecycle", action="store_true",
                        help="run the variable-duration, object, budget and graph-size journey")
    parser.add_argument("--postgres", action="store_true",
                        help="with --lifecycle: the large graph on socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-environment-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.lifecycle and args.postgres:
                from ordinary_environment_lifecycle import run_postgres

                server, measured = run_postgres(root, wheel, args.image)
                versions = {"postgresql": server}
            elif args.lifecycle:
                from ordinary_environment_lifecycle import run

                versions, measured = run(root, wheel)
            else:
                check_journey(root, wheel)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed environment: {error}", file=sys.stderr)
        return 1

    if args.lifecycle:
        print("measured: " + json.dumps(measured, sort_keys=True), flush=True)
        backend = ("socket-only PostgreSQL" if args.postgres
                   else "local SQLite, separate venvs at different paths")
        print("tested versions (this run only): " + json.dumps(versions, sort_keys=True)
              + f"; one host, {backend}", flush=True)
        print("support direction (not a test result): CPython 3.11+ and PostgreSQL 16+",
              flush=True)
        suffix = " (PostgreSQL)" if args.postgres else ""
        print(f"PASS installed environment lifecycle{suffix}: {wheel}")
        return 0
    print(f"PASS installed environment: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
