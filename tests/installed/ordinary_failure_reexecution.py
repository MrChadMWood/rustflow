"""Exercise project case C end to end with an exact installed wheel.

One clean venv runs a branching artifact-enabled DAG whose interior task
fails, then resumes it, loses and restores an accepted output artifact, repairs
the failed body, refuses an incompatible contract change before dispatch and
recomputes it as a new run, and re-executes from arbitrary nodes with all
downstream tasks, selected tasks only and required upstream completion. The
same story runs on SQLite or (with --postgres) a disposable socket-only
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

from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import check_effects, facts as sqlite_facts, install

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
    return b"rows=4\\n"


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
PAYLOAD = b"rows=4\n"
FAILED_BODY = b'''\
    if not Path("source-fixed").exists():
        raise ValueError("interior task fails until its external source is fixed")
    return len(raw)
'''
FIXED_BODY = b"""\
    assert raw == b"rows=4\\n", "repair must receive the exact retained bytes"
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


def postgres_facts(journey, db):
    identity = json.loads(journey.sql(
        db,
        "SELECT json_build_object('namespace', namespace, 'incarnation', incarnation) "
        "FROM flow_native_v1.deployment",
    ))
    [(run, revision)] = [
        json.loads(line) for line in journey.sql(
            db,
            "SELECT json_build_array(run, revision) FROM "
            "(SELECT DISTINCT run, revision FROM flow_native_v1.invocation) AS runs",
        ).splitlines()
    ]
    receipts = dict(
        json.loads(line) for line in journey.sql(
            db,
            "SELECT json_build_array(task, json_build_object('commit', commit_id, "
            "'outcome', outcome)) FROM flow_native_v1.acceptance WHERE succeeded",
        ).splitlines()
    )
    return identity, run, revision, receipts


class Sqlite:
    name = "SQLite"

    def __init__(self, cwd, flow, env):
        self.cwd, self.flow, self.env = cwd, flow, env
        self.parent = cwd / "original.sqlite"

    def store(self, db):
        return ["--db", db]

    def target(self, label):
        return self.cwd / f"{label}.sqlite"

    def parent_source(self):
        return ["--from-db", self.parent]

    def target_args(self, target):
        return ["--db", target]

    def invoke(self, label, argv, *, db=None, code=0, error=None):
        return command(label, argv, self.cwd, self.env, code=code, error=error)

    def snapshot(self, db):
        return db_snapshot(db, ignore_empty_wal=True)

    def facts(self, db):
        return sqlite_facts(db)

    def untouched(self, target):
        require(
            not list(self.cwd.glob(f"{target.name}*")), f"refusal touched {target.name}"
        )


class Postgres:
    name = "PostgreSQL"

    def __init__(self, cwd, journey):
        self.cwd, self.journey, self.flow = cwd, journey, journey.flow
        self.parent = "c_parent"
        self.journey.sql("postgres", f"CREATE DATABASE {self.parent}")
        self.empty = None

    def store(self, db):
        return ["--postgres"]

    def target(self, label):
        db = f"c_{label.replace('-', '_')}"
        self.journey.sql("postgres", f"CREATE DATABASE {db}")
        if self.empty is None:
            self.empty = self.journey.snapshot(db)
        return db

    def parent_source(self):
        return ["--postgres"]

    def target_args(self, target):
        return ["--target-database", target]

    def invoke(self, label, argv, *, db=None, code=0, error=None):
        return self.journey.command(
            label, argv, cwd=self.cwd, env=self.journey.flow_env(db or self.parent),
            code=code, error=error,
        )

    def snapshot(self, db):
        return self.journey.snapshot(db)

    def facts(self, db):
        return postgres_facts(self.journey, db)

    def untouched(self, target):
        require(self.journey.snapshot(target) == self.empty, f"refusal touched {target}")


def task_rows(report, expected, artifact_ref=None):
    """Compare statuses and exact scalar values; the producer carries an artifact."""
    tasks = report["tasks"]
    require(tasks.keys() == expected.keys(), f"unexpected tasks: {sorted(tasks)}")
    for name, (status, value) in expected.items():
        row = {key: item for key, item in tasks[name].items() if key != "worker"}
        if value is ARTIFACT:
            require(
                row.keys() == {"status", "artifact"} and row["status"] == status,
                f"{name}: expected an accepted artifact",
            )
            if artifact_ref is not None:
                require(row["artifact"] == artifact_ref, f"{name}: changed artifact ref")
        elif value is None and status != "succeeded":
            require(row == {"status": status}, f"{name}: expected {status} without value")
        else:
            require(
                row == {"status": status, "value": value}
                and type(row["value"]) is type(value),
                f"{name}: expected {status} {value!r}, got {row!r}",
            )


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
    parent = backend.parent

    def rerun(tasks, *flags, src=source):
        return [
            flow, "rerun", src, *backend.parent_source(),
            *(part for task in tasks for part in ("--task", task)), *flags, *artifacts,
        ]

    # 1. A branching DAG with one failed interior task.
    run = [flow, "run", source, *backend.store(parent), "--workers", "2", *artifacts]
    original = json.loads(backend.invoke("original failed interior task", run, code=1))
    task_rows(original, {
        "extract": ("succeeded", ARTIFACT),
        "clean": ("failed", None),
        "report": ("blocked", None),
        "audit": ("succeeded", 107),
        "publish": ("blocked", None),
        "side": ("succeeded", False),
    })
    ref = original["tasks"]["extract"]["artifact"]
    require(
        ref["blob_digest"] == "sha256:" + hashlib.sha256(PAYLOAD).hexdigest()
        and ref["byte_count"] == str(len(PAYLOAD)),
        "producer artifact does not describe the exact returned bytes",
    )
    blob = cas / ref["workspace_id"] / f"blob-{hashlib.sha256(PAYLOAD).hexdigest()}"
    require(blob.read_bytes() == PAYLOAD, "accepted artifact bytes are not in the CAS")
    effects = dict.fromkeys(("extract", "clean", "audit", "side"), 1)
    check_effects(cwd, effects)
    identity, run_id, revision, receipts = backend.facts(parent)
    require(receipts.keys() == {"extract", "audit", "side"}, "wrong parent successes")

    # 2. Resume keeps every valid success and does not silently retry the failure.
    resumed = json.loads(backend.invoke(
        "resume without rerunning successes",
        [flow, "resume", source, *backend.store(parent), "--workers", "2", *artifacts],
        code=1,
    ))
    require(resumed["tasks"] == original["tasks"], "resume changed the retained outcome")
    check_effects(cwd, effects)
    retained = backend.snapshot(parent)
    probe = {"imports": imports.read_bytes()}
    require(probe["imports"], "import probe did not observe the original execution")

    def quiet(label, argv, target, *, error):
        """A refusal returns no report, leaves history intact and runs no source."""
        require(
            not backend.invoke(label, [*argv, "--dry-run"], code=2, error=error),
            f"{label}: dry-run refusal returned a report",
        )
        require(
            not backend.invoke(
                label, [*argv, *backend.target_args(target)], code=2, error=error
            ),
            f"{label}: execution refusal returned a report",
        )
        backend.untouched(target)
        require(backend.snapshot(parent) == retained, f"{label}: parent changed")
        require(imports.read_bytes() == probe["imports"], f"{label}: source executed")
        check_effects(cwd, effects)

    def execute(label, argv, selected, reused, expected, *, recomputed=None, repair=None):
        target = backend.target(label)
        dry = json.loads(backend.invoke(f"{label} dry-run", [*argv, "--dry-run"]))
        lineage = dry["rerun"]
        expected_lineage = {
            "parent": identity,
            "parent_revision": revision,
            "revision": lineage.get("revision"),
            "selected": selected,
            "reused": {
                consumer: {producer: receipts[producer] for producer in producers}
                for consumer, producers in reused.items()
            },
        }
        if recomputed is not None:
            expected_lineage["recomputed"] = {
                task: {**receipts[task], "artifact": ref} for task in recomputed
            }
        if repair is not None:
            expected_lineage["repair"] = {
                "task": repair[0],
                "source_digest": "sha256:" + hashlib.sha256(repair[1]).hexdigest(),
            }
        require(
            dry == {"version": 1, "rerun": expected_lineage}
            and isinstance(lineage["revision"], str)
            and lineage["revision"] != revision,
            f"{label}: unexpected plan {dry}",
        )
        backend.untouched(target)
        require(imports.read_bytes() == probe["imports"], f"{label}: dry-run ran source")
        check_effects(cwd, effects)
        # PostgreSQL reads the parent through the DSN and names the target.
        executed = json.loads(backend.invoke(
            label, [*argv, *backend.target_args(target), "--workers", "2"]
        ))
        require(executed.pop("rerun") == lineage, f"{label}: execution left its plan")
        require(imports.read_bytes() != probe["imports"], f"{label}: source not executed")
        probe["imports"] = imports.read_bytes()
        task_rows(executed, expected, ref)
        for task in selected:
            effects[task] = effects.get(task, 0) + 1
        check_effects(cwd, effects)
        target_identity, target_run, target_revision, target_receipts = backend.facts(
            target
        )
        require(
            target_run == run_id
            and target_revision == lineage["revision"]
            and target_identity["namespace"] == identity["namespace"]
            and target_identity["incarnation"] != identity["incarnation"]
            and target_receipts.keys() == set(selected),
            f"{label}: not a fresh linked revision with exactly the selected receipts",
        )
        require(backend.snapshot(parent) == retained, f"{label}: parent changed")
        return target, {**executed, "rerun": lineage}

    reports = {}
    downstream = ["clean", "report", "publish"]
    reuse = {"clean": ["extract"], "publish": ["audit"]}
    ready = {"clean": ("succeeded", 7), "report": ("succeeded", 70),
             "publish": ("succeeded", 177)}

    # 3. A missing output artifact blocks reuse; it never silently reruns the producer.
    backup = root / "extract.backup"
    shutil.copyfile(blob, backup)
    blob.unlink()
    refused = backend.target("refused-missing")
    for label, argv in (
        ("missing artifact for downstream", rerun(["clean"], "--include-downstream")),
        ("missing artifact for selected sibling", rerun(["audit"])),
    ):
        quiet(label, argv, refused, error="verified bytes")
    inspected = json.loads(backend.invoke(
        "inspect without the artifact", [flow, "inspect", *backend.store(parent)]
    ))
    require(inspected == original, "metadata inspection depends on artifact bytes")

    # 4. Restore exactly the accepted bytes, without code or history changes.
    ack = json.loads(backend.invoke(
        "restore accepted artifact",
        [flow, "artifact-restore", "extract", backup, *backend.store(parent), *artifacts],
    ))
    require(ack == {"version": 1, "task": "extract", "artifact": ref}, f"bad ack {ack}")
    require(blob.read_bytes() == PAYLOAD, "restore did not reinstate exact bytes")
    require(backend.snapshot(parent) == retained, "artifact restore changed history")

    # 5. A compatible code fix repairs the failed body and reuses unchanged results.
    reports["repair"] = execute(
        "repair",
        rerun(["clean"], "--include-downstream", "--repair-task", "clean",
              "--repair-source", fixed),
        downstream, reuse,
        {"clean": ("succeeded", 6), "report": ("succeeded", 60),
         "publish": ("succeeded", 167)},
        repair=("clean", fixed.read_bytes()),
    )

    # 6. An incompatible input contract is refused before dispatch with its reason,
    # then recomputed as a new run instead of reusing results under the old contract.
    quiet(
        "incompatible input contract",
        rerun(["clean"], "--include-downstream", "--repair-task", "clean",
              "--repair-source", incompatible),
        backend.target("refused-contract"),
        error="changes a task declaration or input/output contract",
    )
    fresh = backend.target("contract")
    before_fresh = imports.read_bytes()
    recomputed = json.loads(backend.invoke(
        "recompute changed contract as a new run",
        [flow, "run", incompatible, *backend.store(fresh), "--workers", "2", *artifacts],
        db=fresh,
    ))
    task_rows(recomputed, {
        "extract": ("succeeded", ARTIFACT), "clean": ("succeeded", 6),
        "report": ("succeeded", 60), "audit": ("succeeded", 107),
        "publish": ("succeeded", 167), "side": ("succeeded", False),
    })
    for task in recomputed["tasks"]:
        effects[task] = effects.get(task, 0) + 1
    check_effects(cwd, effects)
    fresh_identity = backend.facts(fresh)[0]
    require(
        fresh_identity["incarnation"] != identity["incarnation"],
        "new run reused the original deployment",
    )
    probe["imports"] = imports.read_bytes()
    require(probe["imports"] != before_fresh, "new run did not execute its source")

    # 7. From the failed node with all downstream tasks, after the external fix.
    (cwd / "source-fixed").touch()
    reports["downstream"] = execute(
        "downstream", rerun(["clean"], "--include-downstream"), downstream, reuse, ready
    )

    # 8. Selected tasks only: downstream consumers are not executed.
    quiet(
        "selected consumer without its failed producer", rerun(["report"]),
        backend.target("refused-selected"),
        error="omitted prerequisite clean lacks exact retained success",
    )
    reports["selected"] = execute(
        "selected", rerun(["clean"]), ["clean"], {"clean": ["extract"]},
        {"clean": ("succeeded", 7)},
    )

    # 9. Required upstream completion from the final join.
    reports["upstream"] = execute(
        "upstream", rerun(["publish"], "--include-upstream"), downstream, reuse, ready
    )

    # 10. An arbitrary succeeded interior node with all downstream tasks needs
    # required upstream completion for the failed branch.
    quiet(
        "arbitrary node downstream without upstream",
        rerun(["audit"], "--include-downstream"), backend.target("refused-arbitrary"),
        error="omitted prerequisite report lacks exact retained success",
    )
    reports["arbitrary"] = execute(
        "arbitrary",
        rerun(["audit"], "--include-downstream", "--include-upstream"),
        ["audit", "clean", "report", "publish"],
        {"audit": ["extract"], "clean": ["extract"]},
        {"audit": ("succeeded", 107), **ready},
    )

    # 11. Without a backup, explicitly recompute the producer and its descendants.
    blob.unlink()
    reports["recompute"] = execute(
        "recompute",
        rerun(["extract"], "--include-downstream"),
        ["extract", "audit", "clean", "report", "publish"], {},
        {"extract": ("succeeded", ARTIFACT), "audit": ("succeeded", 107), **ready},
        recomputed=["extract"],
    )
    require(blob.read_bytes() == PAYLOAD, "recomputed producer did not store its bytes")

    # 12. Every revision stays inspectable without source, repair files or CAS.
    for path in (source, fixed, incompatible):
        path.unlink()
    shutil.rmtree(cas)
    settled = imports.read_bytes()
    require(
        json.loads(backend.invoke(
            "source-free parent inspect", [flow, "inspect", *backend.store(parent)]
        )) == original,
        "parent history changed",
    )
    require(backend.snapshot(parent) == retained, "inspect changed the parent")
    for label, (target, report) in reports.items():
        require(
            json.loads(backend.invoke(
                f"source-free {label} inspect", [flow, "inspect", *backend.store(target)],
                db=target,
            )) == report,
            f"{label}: retained target report changed",
        )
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
                    steps = check_reexecution(Postgres(cwd, journey), cas, root)
            else:
                env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root),
                       "LANG": "C.UTF-8"}
                flow, _python = install(root, wheel, env)
                steps = check_reexecution(Sqlite(cwd, flow, env), cas, root)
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
