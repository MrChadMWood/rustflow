"""Verify source-free diagnostics and relocated SQLite resume from an installed wheel."""

import argparse
import json
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, check_report, command, db_snapshot, require
from ordinary_rerun import check_effects, facts
from ordinary_retry import (
    EARLY_DELAY_MS,
    RECOVER,
    SDK_RESUME,
    install_sqlite_venv,
    now_ms,
    pending,
    wait_until_eligible,
)

DISTRIBUTION = "rustflow-local-preview"
HOST_SENTINEL = "rf-private-host-13c816.invalid"
ENV_SENTINEL = "rf-private-value-07e382"

SDK_ENVIRONMENT = """\
import json
from flow_sdk.local import environment

print(json.dumps(environment()))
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


def check_diagnostics(flow, env, cwd):
    python = flow.with_name("python")
    site_dir, version = json.loads(
        command(
            "locate installed distribution",
            [
                python,
                "-I",
                "-c",
                "import importlib.metadata as m, json, sys, sysconfig; "
                "print(json.dumps([sysconfig.get_path('purelib'), m.version(sys.argv[1])]))",
                DISTRIBUTION,
            ],
            cwd,
            env,
        )
    )
    site = Path(site_dir).resolve()
    venv = flow.parent.parent
    require(site.is_relative_to(venv), "probe must stay within the private venv")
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
    sentinels = (HOST_SENTINEL, ENV_SENTINEL, str(cwd), str(venv.parent))
    before = {path.name: path.read_bytes() for path in cwd.iterdir()}
    try:
        for label, argv in (
            ("flow environment", [flow, "environment"]),
            ("local.environment()", [python, "-IB", "-c", SDK_ENVIRONMENT]),
        ):
            log.unlink(missing_ok=True)
            result = subprocess.run(
                argv, cwd=cwd, env=diag_env, capture_output=True, text=True, timeout=30
            )
            require(
                not any(token in result.stdout or token in result.stderr for token in sentinels),
                f"{label}: diagnostics leaked a private sentinel",
            )
            require(result.returncode == 0, f"{label}: exit {result.returncode}")
            require(
                log.read_text() == "ready\n",
                f"{label}: unexpected source access, DB access or process startup",
            )
            report = json.loads(result.stdout)
            require(
                report == expected and type(report["version"]) is int,
                f"{label}: unexpected v1 diagnostic fields or values",
            )
            require(
                {path.name: path.read_bytes() for path in cwd.iterdir()} == before,
                f"{label}: diagnostics changed the working directory",
            )
    finally:
        startup.unlink()
        probe.unlink()
    return expected


def check_journey(root, wheel):
    first, second, cwd = (root / name for name in ("first-install", "new-install", "work"))
    for directory in (first, second, cwd):
        directory.mkdir()
    flow_a, env_a = install_sqlite_venv(first, wheel)
    flow_b, env_b = install_sqlite_venv(second, wheel)
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    initial_environment = check_diagnostics(flow_a, env_a, cwd)

    source.write_text(RECOVER, encoding="utf-8")
    storage = ["--db", db]
    accepted = {
        "flag": ("succeeded", False),
        "empty": ("succeeded", None),
        "number": ("succeeded", 2**63 - 1),
    }
    effects = dict.fromkeys((*accepted, "recover"), 1)
    started = now_ms()
    baseline = command(
        "initial run", [flow_a, "run", source, *storage], cwd, env_a, code=1
    )
    deadline = pending(baseline, "recover", accepted, started, EARLY_DELAY_MS)
    check_effects(cwd, effects)
    namespace, run, revision, receipts = facts(db)
    require(receipts.keys() == accepted.keys(), "missing baseline acceptance receipts")

    # The old executable paths are no longer usable. Keep all DAG and SQLite
    # paths fixed to isolate the change in installation path.
    first.rename(root / "retired-install")
    require(
        check_diagnostics(flow_b, env_b, cwd) == initial_environment,
        "the diagnostic changed after reinstalling the same wheel",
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
        and all(latest_receipts.get(name) == receipt for name, receipt in receipts.items()),
        "resume replaced a run identity or a committed predecessor result",
    )
    source.unlink()
    inspect = [flow_b, "inspect", *storage]
    require(
        check_report(command("source-free inspect", inspect, cwd, env_b), expected)
        == finished,
        "resumed report did not persist",
    )
    check_effects(cwd, {**effects, "recover": 2})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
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
            check_journey(root, wheel)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed environment: {error}", file=sys.stderr)
        return 1

    print(f"PASS installed environment: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
