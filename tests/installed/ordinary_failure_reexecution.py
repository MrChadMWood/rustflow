"""Exercise project case C end to end with an exact installed wheel.

One clean venv runs a branching artifact-enabled DAG whose interior task
fails, then resumes it, loses and restores an accepted stored value, repairs
the failed body, re-executes a changed input contract with its dependants
(and recomputes it as a new run), and re-executes from arbitrary nodes with
all downstream tasks, selected tasks only and required upstream completion.
The plan runs on the execution engine: each re-execution is a linked run
(`flow rerun SOURCE --parent RUN --from TASK`) in the parent's deployment.
The same story runs on SQLite or (with --postgres) a disposable socket-only
PostgreSQL 16 server.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, require
from ordinary_rerun import (
    EngineStore, check_decision, check_effects, check_linked_facts, install,
)

DAG = b'''\
"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task
def extract():
    record("extract")
    return b"rows=4\\n" * 3000


@task(inputs={"raw": "extract"})
def clean(raw):
    record("clean")
    if not Path("source-fixed").exists():
        raise ValueError("interior task fails until its external source is fixed")
    return len(raw)


@task(inputs={"n": "clean"})
def report(n):
    record("report")
    return n * 10


@task(inputs={"raw": "extract"})
def audit(raw):
    record("audit")
    return len(raw) + 100


@task(inputs={"r": "report", "a": "audit"})
def publish(r, a):
    record("publish")
    return r + a


@task
def side():
    record("side")
    return False
'''
# Above the engine's inline limit: the producer's value is a store object.
PAYLOAD = b"rows=4\n" * 3000
FAILED_BODY = b'''\
    if not Path("source-fixed").exists():
        raise ValueError("interior task fails until its external source is fixed")
    return len(raw)
'''
FIXED_BODY = b"""\
    assert raw == b"rows=4\\n" * 3000, "repair must receive the exact retained bytes"
    return len(raw) - 1
"""
# The incompatible fix also needs `side`: a changed input contract.
OLD_HEADER = b'@task(inputs={"raw": "extract"})\ndef clean(raw):'
NEW_HEADER = b'@task(inputs={"raw": "extract", "flag": "side"})\ndef clean(raw, flag):'
INCOMPATIBLE_BODY = b"""\
    assert flag is False
    return len(raw) - 1
"""


def replace_once(data, old, new):
    require(data.count(old) == 1, f"fixture edit is not unique: {old!r}")
    return data.replace(old, new, 1)


PARENT = "parent"


class Store:
    """The run's execution-engine deployment, on SQLite or PostgreSQL."""

    def __init__(self, cwd, flow, env, journey=None):
        self.cwd, self.flow = cwd, flow
        self.engine = EngineStore(cwd, env, postgres=journey, name="c_case",
                                  path=cwd / "original.sqlite")
        self.name = "PostgreSQL" if journey else "SQLite"
        self.storage = self.engine.storage

    def invoke(self, label, argv, *, code=0, error=None):
        return self.engine.invoke(label, argv, code=code, error=error)

    def snapshot(self):
        return self.engine.snapshot()

    def facts(self, run):
        return self.engine.facts(run)


def task_rows(report, expected, artifact=None):
    """Compare engine states and exact scalar values; the producer's value
    is a store object (`ARTIFACT`), the same one unless it is recomputed."""
    require(report.get("route") == "engine", "not an engine report")
    tasks = report["tasks"]
    require(tasks.keys() == expected.keys(), f"unexpected tasks: {sorted(tasks)}")
    for name, (state, value) in expected.items():
        row = tasks[name]
        require(row["state"] == state, f"{name}: expected {state}, got {row}")
        if value is ARTIFACT:
            output = row["outputs"]["return"]
            require("value" not in row and output["representation"] == "external",
                    f"{name}: expected an accepted artifact")
            if artifact is not None:
                require(output == artifact, f"{name}: changed artifact")
        elif value is None:
            require("value" not in row or state == "succeeded" and row["value"] is None,
                    f"{name}: expected {state} without value")
        else:
            require(row.get("value") == value and type(row["value"]) is type(value),
                    f"{name}: expected {state} {value!r}, got {row!r}")


ARTIFACT = object()


def check_reexecution(backend, cas, root):
    cwd, flow = backend.cwd, backend.flow
    source, imports = cwd / "dag.py", cwd / "source-imports"
    source.write_bytes(DAG)
    fixed, incompatible = cwd / "fixed.py", cwd / "incompatible.py"
    fixed.write_bytes(replace_once(DAG, FAILED_BODY, FIXED_BODY))
    incompatible.write_bytes(
        replace_once(replace_once(DAG, OLD_HEADER, NEW_HEADER), FAILED_BODY, INCOMPATIBLE_BODY)
    )
    artifacts = ["--artifact-root", cas]
    size = len(PAYLOAD)

    def rerun(seeds, *flags, src=source):
        return [
            flow, "rerun", src, *backend.storage, "--parent", PARENT,
            *(part for task in seeds for part in ("--from", task)), *flags, *artifacts,
        ]

    # 1. A branching DAG with one failed interior task.
    run = [flow, "run", source, *backend.storage, "--workers", "2", *artifacts,
           "--run-id", PARENT]
    original = json.loads(backend.invoke("original failed interior task", run, code=1))
    task_rows(original, {
        "extract": ("succeeded", ARTIFACT),
        "clean": ("failed", None),
        "report": ("upstream_failed", None),
        "audit": ("succeeded", size + 100),
        "publish": ("upstream_failed", None),
        "side": ("succeeded", False),
    })
    artifact = original["tasks"]["extract"]["outputs"]["return"]
    digest = artifact["digest"].removeprefix("sha256:")
    blob = cas / "sha256" / digest[:2] / digest[2:]
    stored = blob.read_bytes()
    require(hashlib.sha256(stored).hexdigest() == digest and artifact["store"].startswith("local-"),
            "accepted value bytes are not in the store at their content address")
    effects = dict.fromkeys(("extract", "clean", "audit", "side"), 1)
    check_effects(cwd, effects)
    identity, revision, receipts, _ = backend.facts(PARENT)
    require(receipts.keys() == {"extract", "audit", "side"}, "wrong parent successes")

    # 2. Resume keeps every valid success and does not silently retry the failure.
    resumed = json.loads(backend.invoke(
        "resume without rerunning successes",
        [flow, "resume", source, *backend.storage, *artifacts, "--run-id", PARENT],
        code=1,
    ))
    require(resumed["tasks"] == original["tasks"], "resume changed the retained outcome")
    check_effects(cwd, effects)
    retained = backend.snapshot()
    probe = {"imports": imports.read_bytes()}
    require(probe["imports"], "import probe did not observe the original execution")

    def quiet(label, argv, *, error):
        """A refusal returns no report, writes nothing and runs no source."""
        for mode in (["--dry-run"], ["--run-id", "refused"]):
            require(not backend.invoke(label, [*argv, *mode], code=2, error=error),
                    f"{label}: refusal returned a report")
        require(backend.snapshot() == retained, f"{label}: the deployment changed")
        require(imports.read_bytes() == probe["imports"], f"{label}: source executed")
        check_effects(cwd, effects)

    def execute(label, argv, decided, expected, *, artifact=artifact):
        """`decided` maps each re-executed task to its reason; every other
        task with a retained success is bound to the parent's receipt."""
        nonlocal retained
        actions = {task: ("run", reason) for task, reason in decided.items()}
        actions.update({task: ("bind", "reused") for task in receipts if task not in decided})
        actions.update({task: ("skip", "not_selected") for task in original["tasks"]
                        if task not in actions})
        dry = check_decision(json.loads(backend.invoke(f"{label} dry-run", [*argv, "--dry-run"])),
                             revision, receipts, actions, parent=PARENT)
        require(backend.snapshot() == retained, f"{label}: dry-run wrote")
        require(imports.read_bytes() == probe["imports"], f"{label}: dry-run ran source")
        check_effects(cwd, effects)
        executed = json.loads(backend.invoke(label, [*argv, "--run-id", label, "--slots", "2"]))
        require(executed["dry_run"] is False and executed["decision"] == dry,
                f"{label}: execution left its plan")
        require(imports.read_bytes() != probe["imports"], f"{label}: source not executed")
        probe["imports"] = imports.read_bytes()
        bound = {task: ("succeeded", ARTIFACT if task == "extract" else original["tasks"][task]
                        .get("value")) for task, (action, _) in actions.items() if action == "bind"}
        skipped = {task: ("skipped", None) for task, (action, _) in actions.items()
                   if action == "skip"}
        task_rows(executed["report"], {**expected, **bound, **skipped}, artifact)
        for task in decided:
            effects[task] = effects.get(task, 0) + 1
        check_effects(cwd, effects)
        linked_revision, _ = check_linked_facts(
            backend.engine, label, identity, revision, receipts, list(decided),
            [task for task, (action, _) in actions.items() if action == "bind"], parent=PARENT,
        )
        require(linked_revision is not None, f"{label}: no linked revision")
        require(backend.facts(PARENT)[2] == receipts, f"{label}: parent changed")
        retained = backend.snapshot()
        return executed["report"]

    reports = {}
    downstream = {"clean": "selected", "report": "downstream", "publish": "downstream"}
    ready = {"clean": ("succeeded", size), "report": ("succeeded", size * 10),
             "publish": ("succeeded", size * 11 + 100)}

    # 3. A missing output value blocks reuse; it never silently reruns the producer.
    backup = root / "extract.backup"
    shutil.copyfile(blob, backup)
    blob.unlink()
    for label, argv in (
        ("missing value for downstream", rerun(["clean"], "--downstream")),
        ("missing value for selected sibling", rerun(["audit"])),
    ):
        quiet(label, argv, error="RERUN_MISSING_PREREQUISITE")
    inspected = json.loads(backend.invoke(
        "inspect without the value", [flow, "inspect", *backend.storage, "--run-id", PARENT]
    ))
    require(inspected == original, "metadata inspection depends on value bytes")

    # 4. Restore exactly the accepted bytes, without code or history changes.
    ack = json.loads(backend.invoke(
        "restore accepted value",
        [flow, "artifact-restore", "extract", backup, *backend.storage, *artifacts,
         "--run-id", PARENT],
    ))
    require(ack["route"] == "engine" and ack["run"] == PARENT and ack["task"] == "extract"
            and ack["found"] == "missing", f"bad ack {ack}")
    require(blob.read_bytes() == stored, "restore did not reinstate exact bytes")
    require(backend.snapshot() == retained, "artifact restore changed history")

    # 5. A code fix repairs the failed body and reuses unchanged results: the
    # edited source is the linked run's plan.
    reports["repair"] = execute(
        "repair", rerun(["clean"], "--downstream", src=fixed), downstream,
        {"clean": ("succeeded", size - 1), "report": ("succeeded", (size - 1) * 10),
         "publish": ("succeeded", (size - 1) * 10 + size + 100)},
    )

    # 6. A changed input contract re-executes the changed task and its
    # dependants (never reusing results under the old contract); `side`
    # keeps its receipt. It also recomputes as a new run in a new deployment.
    reports["contract"] = execute(
        "contract", rerun(["clean"], "--downstream", src=incompatible), downstream,
        {"clean": ("succeeded", size - 1), "report": ("succeeded", (size - 1) * 10),
         "publish": ("succeeded", (size - 1) * 10 + size + 100)},
    )
    fresh = EngineStore(cwd, backend.engine.env, postgres=backend.engine.postgres,
                        name="c_contract", path=cwd / "contract.sqlite")
    before_fresh = imports.read_bytes()
    recomputed = json.loads(fresh.invoke(
        "recompute changed contract as a new run",
        [flow, "run", incompatible, *fresh.storage, "--workers", "2", *artifacts],
    ))
    task_rows(recomputed, {
        "extract": ("succeeded", ARTIFACT), "clean": ("succeeded", size - 1),
        "report": ("succeeded", (size - 1) * 10), "audit": ("succeeded", size + 100),
        "publish": ("succeeded", (size - 1) * 10 + size + 100), "side": ("succeeded", False),
    }, artifact)
    for task in recomputed["tasks"]:
        effects[task] = effects.get(task, 0) + 1
    check_effects(cwd, effects)
    require(fresh.facts(recomputed["run"])[0]["incarnation"] != identity["incarnation"],
            "new run reused the original deployment")
    probe["imports"] = imports.read_bytes()
    require(probe["imports"] != before_fresh, "new run did not execute its source")

    # 7. From the failed node with all downstream tasks, after the external fix.
    (cwd / "source-fixed").touch()
    reports["downstream"] = execute(
        "downstream", rerun(["clean"], "--downstream"), downstream, ready,
    )

    # 8. Selected tasks only: downstream consumers are not executed.
    quiet("selected consumer without its failed producer", rerun(["report"]),
          error="RERUN_MISSING_PREREQUISITE")
    reports["selected"] = execute(
        "selected", rerun(["clean"]), {"clean": "selected"}, {"clean": ("succeeded", size)},
    )

    # 9. Required upstream completion from the final join.
    reports["upstream"] = execute(
        "upstream", rerun(["publish"], "--upstream"),
        {"clean": "upstream", "report": "upstream", "publish": "selected"}, ready,
    )

    # 10. An arbitrary succeeded interior node with all downstream tasks needs
    # required upstream completion for the failed branch.
    quiet("arbitrary node downstream without upstream", rerun(["audit"], "--downstream"),
          error="RERUN_MISSING_PREREQUISITE")
    reports["arbitrary"] = execute(
        "arbitrary", rerun(["audit"], "--downstream", "--upstream"),
        {"audit": "selected", "clean": "upstream", "report": "upstream",
         "publish": "downstream"},
        {"audit": ("succeeded", size + 100), **ready},
    )

    # 11. Without a backup, explicitly recompute the producer and its descendants.
    blob.unlink()
    reports["recompute"] = execute(
        "recompute", rerun(["extract"], "--downstream"),
        {"extract": "selected", "audit": "downstream", "clean": "downstream",
         "report": "downstream", "publish": "downstream"},
        {"extract": ("succeeded", ARTIFACT), "audit": ("succeeded", size + 100), **ready},
    )
    require(blob.read_bytes() == stored, "recomputed producer did not store its bytes")

    # 12. Every run stays inspectable without source, repair files or store.
    for path in (source, fixed, incompatible):
        path.unlink()
    shutil.rmtree(cas)
    settled = imports.read_bytes()
    require(
        json.loads(backend.invoke(
            "source-free parent inspect",
            [flow, "inspect", *backend.storage, "--run-id", PARENT],
        )) == original,
        "parent history changed",
    )
    for label, report in reports.items():
        require(
            json.loads(backend.invoke(
                f"source-free {label} inspect",
                [flow, "inspect", *backend.storage, "--run-id", label],
            )) == report,
            f"{label}: retained linked report changed",
        )
    require(backend.snapshot() == retained, "inspect changed the deployment")
    require(imports.read_bytes() == settled, "inspection imported source")
    check_effects(cwd, effects)
    return sorted(reports)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use PostgreSQL 16")
    parser.add_argument("--image", default="postgres:16.4", help="cached Docker image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    label = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-case-c-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            cwd = root / "work"
            cwd.mkdir()
            cas = cwd / "cas"
            cas.mkdir(mode=0o700)
            if args.postgres:
                from postgres_preview import Journey

                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                journey = Journey(root, Path(docker).resolve())
                install(root, wheel, journey.env)  # Includes the import probe.
                with journey.server(args.image) as version:
                    label = f"PostgreSQL {version}"
                    steps = check_reexecution(Store(cwd, journey.flow, journey.env, journey),
                                              cas, root)
            else:
                env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root),
                       "LANG": "C.UTF-8"}
                flow, _python = install(root, wheel, env)
                steps = check_reexecution(Store(cwd, flow, env), cas, root)
    except (
        AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"FAIL installed failure and selective re-execution ({label}): {error}",
              file=sys.stderr)
        return 1
    print(f"PASS installed failure and selective re-execution ({label}; "
          f"revisions {', '.join(steps)}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
