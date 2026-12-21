"""Exercise installed inactive ordinary and linked-artifact recovery on SQLite/PG16."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, command, require
from ordinary_artifact_recompute import check_artifact
from ordinary_cancel import check_ack
from ordinary_postgres_artifact import check_effects
from ordinary_postgres_rerun import facts as pg_facts
from ordinary_repair import snapshot as sqlite_snapshot
from ordinary_rerun import EngineStore, check_plan, facts as sqlite_facts, install
from ordinary_resume import lose_runner, wait_for
from postgres_preview import Journey

DAG = FIXTURES / "local_recovery.py"
PAYLOAD = bytes(range(256)) * 8
PENDING = ("pending", NO_VALUE)
HELD = ("held", NO_VALUE)
ACCEPTED = ("succeeded", False)
CONSUMED = ("succeeded", 42)


def copy_postgres(journey, source, target):
    # No external DSN, TCP listener, shared database, pg_dump --create, or
    # overwriting a target. Both halves must succeed on the disposable socket.
    journey.command(
        "offline dump and load into dedicated PostgreSQL database",
        [
            *journey.docker,
            "exec",
            journey.name,
            "sh",
            "-ec",
            "dump=$(mktemp); trap 'rm -f \"$dump\"' EXIT; "
            "pg_dump -h /run/rustflow -U postgres -Fc --no-owner --no-acl "
            '-f "$dump" "$1"; '
            "pg_restore -h /run/rustflow -U postgres --no-owner --no-acl "
            '--exit-on-error --single-transaction -d "$2" "$dump"',
            "sh",
            source,
            target,
        ],
        timeout=30,
    )


class Case:
    def __init__(self, root, flow, env, pg, *, linked):
        name = "linked" if linked else "ordinary"
        self.cwd = root / name
        self.cwd.mkdir()
        self.flow, self.env, self.pg = flow, env, pg
        self.dag = self.cwd / "dag.py"
        self.dag.write_bytes(DAG.read_bytes())
        self.imports = self.cwd / "source-imports"
        self.source, self.target, self.parent = (
            f"{name}_{suffix}" if pg else self.cwd / f"{suffix}.sqlite"
            for suffix in ("source", "target", "parent")
        )
        self.artifact = []
        self.cas = self.cwd / "cas"
        self.linked = linked
        if linked:
            self.cas.mkdir(mode=0o700)
            self.artifact = ["--artifact-root", self.cas]
            (self.cwd / "artifact-mode").touch()
            (self.cwd / "producer-input").write_bytes(PAYLOAD)
        if pg:
            databases = [self.source, self.target]
            if linked:
                databases.append(self.parent)
            for db in databases:
                pg.sql("postgres", f"CREATE DATABASE {db}")

    def storage(self, db):
        return ["--postgres"] if self.pg else ["--db", db]

    def env_for(self, db):
        return self.pg.flow_env(db) if self.pg else self.env

    def invoke(self, label, argv, db, *, code=0, error=None):
        env = self.env_for(db)
        if self.pg:
            return self.pg.command(
                label, argv, cwd=self.cwd, env=env, code=code, error=error
            )
        return command(label, argv, self.cwd, env, code=code, error=error)

    def snapshot(self, db):
        if self.pg:
            return self.pg.snapshot(db)
        # Retain the raw-file secret check, but compare schema and rows. After
        # runner loss, closing the last writer can checkpoint the existing WAL
        # even when the command's transaction was refused and wrote nothing.
        sqlite_snapshot(db)
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
            with conn:
                conn.execute("BEGIN")
                return tuple(conn.iterdump())

    def facts(self, db):
        return pg_facts(self.pg, db) if self.pg else sqlite_facts(db)

    def recovery(self, verb, db, previous=None, *extra, code=0):
        args = [self.flow, f"recovery-{verb}", *self.storage(db)]
        if previous is not None:
            args.extend(("--expect-incarnation", previous))
        if verb in {"copy", "validate", "activate"}:
            args.extend(self.artifact)
        out = self.invoke(f"recovery-{verb} ({db})", [*args, *extra], db, code=code)
        if code:
            require(not out.strip(), f"refused recovery-{verb} returned a report")
            return None
        report = json.loads(out)
        require(
            set(report) == {"version", "namespace", "incarnation", "active"}
            and type(report["version"]) is int
            and report["version"] == 1
            and type(report["active"]) is bool
            and all(
                type(report[key]) is str and report[key]
                for key in ("namespace", "incarnation")
            ),
            f"malformed recovery report: {report!r}",
        )
        return report

    @contextmanager
    def isolate(self):
        # The recovered target may not depend on a reachable old database (or,
        # for linked runs, its original parent). Enforce this server-side in PG.
        if not self.pg:
            yield
            return
        names = (self.source, self.parent) if self.linked else (self.source,)
        closed = []
        try:
            for name in names:
                self.pg.sql(
                    "postgres", f"ALTER DATABASE {name} WITH ALLOW_CONNECTIONS false"
                )
                closed.append(name)
            yield
        finally:
            for name in closed:
                self.pg.sql(
                    "postgres", f"ALTER DATABASE {name} WITH ALLOW_CONNECTIONS true"
                )

    def inspect(self, db):
        args = [self.flow, "inspect", *self.storage(db)]
        return json.loads(self.invoke("read retained history", args, db))

    def resume(self, db, *, code):
        verb = "resume-linked" if self.linked else "resume"
        args = [self.flow, verb, self.dag, *self.storage(db), *self.artifact]
        out = self.invoke(verb, args, db, code=code)
        if code == 2:
            require(not out.strip(), f"refused {verb} returned a report")
            return None
        return json.loads(out)


def seed(case):
    cwd, source, parent, flow = case.cwd, case.source, case.parent, case.flow
    one_worker = ["--workers", "1"]
    effects = {"a_accepted": 1, "producer": 1, "x_hold": 1}
    expected = {"a_accepted": ACCEPTED, "x_hold": HELD, "z_consumer": PENDING}
    launch_db, lineage, retained = source, None, None
    if case.linked:
        run = [
            flow,
            "run",
            case.dag,
            *case.storage(parent),
            *case.artifact,
            *one_worker,
        ]
        report = json.loads(case.invoke("accept parent artifact", run, parent))
        ref, relative = check_artifact(
            report,
            PAYLOAD,
            {**expected, "x_hold": ("succeeded", None), "z_consumer": CONSUMED},
        )
        blob = case.cas / relative
        require(blob.read_bytes() == PAYLOAD, "wrong on-disk accepted artifact")
        (cwd / "producer-input").unlink()  # Linked recovery cannot recompute the input.
        identity, _, revision, receipts = case.facts(parent)
        parent_before = case.snapshot(parent)
        selected = sorted(expected)
        rerun = [
            flow,
            "rerun",
            case.dag,
            *case.artifact,
            *one_worker,
            *(arg for task in selected for arg in ("--task", task)),
        ]
        origin, dest = (
            (["--postgres"], ["--target-database", source])
            if case.pg
            else (["--from-db", parent], ["--db", source])
        )
        rerun.extend(origin)
        dry = json.loads(
            case.invoke("plan linked artifact run", [*rerun, "--dry-run"], parent)
        )
        lineage = check_plan(
            dry,
            identity,
            revision,
            selected,
            {"z_consumer": {"producer": receipts["producer"]}},
        )
        launch_db, launch = parent, [*rerun, *dest]
        effects.update(a_accepted=2, z_consumer=1)
        retained = blob, ref, parent_before
    else:
        launch = [flow, "run", case.dag, *case.storage(source), *one_worker]
        expected["producer"] = ("succeeded", 9)

    def cancel():
        args = [flow, "cancel", "x_hold", *case.storage(source)]
        check_ack(case.invoke("fence live body", args, source), "x_hold", "held")
        require(
            not (cwd / "late_return.effect").exists(), "fixture released the body early"
        )

    (cwd / "hold-mode").touch()
    lose_runner(launch, cwd, case.env_for(launch_db), flow, cancel, held_task="x_hold")
    if case.linked:
        require(
            case.snapshot(parent) == retained[2], "linked launch mutated its parent"
        )
    effects["late_return"] = 1
    check_effects(cwd, effects)
    require(case.imports.read_bytes(), "source execution probe did not fire")
    return expected, lineage, effects, retained


def check_journey(case):
    expected, lineage, effects, retained = seed(case)
    source, target = case.source, case.target

    def check_history(report, states):
        tasks = report.copy()
        require(tasks.pop("rerun", None) == lineage, "linked provenance changed")
        check_report(json.dumps(tasks), states)

    original = case.inspect(source)
    check_history(original, expected)
    identity, run, revision, receipts = case.facts(source)
    require(
        receipts.keys()
        == ({"a_accepted"} if case.linked else {"a_accepted", "producer"}),
        "interruption did not retain exact accepted receipts",
    )
    old = identity["incarnation"]
    active = {"version": 1, **identity, "active": True}
    inactive = {**active, "active": False}
    before = case.snapshot(source)
    require(case.recovery("status", source) == active, "wrong source identity")
    if not case.pg:
        case.recovery("copy", source, old, "--target-db", target, code=2)
        require(not list(target.parent.glob(f"{target.name}*")), "copied active source")
    # A well-formed but different identity must not deactivate the source.
    different = old[:-1] + ("0" if old[-1] != "0" else "1")
    case.recovery("deactivate", source, different, code=2)
    require(case.snapshot(source) == before, "wrong expectation changed the source")
    require(case.recovery("deactivate", source, old) == inactive, "source still active")
    require(case.recovery("status", source) == inactive, "deactivation was not durable")
    source_before = case.snapshot(source)
    imported = case.imports.read_bytes()

    def no_dispatch():
        require(case.imports.read_bytes() == imported, "preflight imported task source")
        check_effects(case.cwd, effects)

    case.resume(source, code=2)  # Exact source and all retained bytes are available.
    no_dispatch()
    require(
        case.snapshot(source) == source_before, "inactive resume mutated the source"
    )

    exact = case.dag.read_bytes()
    case.dag.unlink()  # Metadata recovery never requires or imports author code.
    if case.pg:
        copy_postgres(case.pg, case.source, case.target)
        case.pg.crash_and_reopen()
    else:
        require(
            case.recovery("copy", source, old, "--target-db", target) == inactive,
            "SQLite did not report inactive copy identity",
        )
    require(case.recovery("status", target) == inactive, "copy was not inactive")
    require(case.inspect(target) == original, "copy changed held or accepted history")
    require(
        case.facts(target) == (identity, run, revision, receipts),
        "copy changed receipt pins",
    )
    target_before = case.snapshot(target)

    def unchanged():
        require(
            case.snapshot(target) == target_before, "inactive preflight mutated target"
        )
        require(
            case.snapshot(source) == source_before, "recovery mutated inactive source"
        )
        no_dispatch()

    # Refuse an otherwise exact dispatch on the inactive copy, independently
    # of artifact availability, malformed source, or missing metadata.
    case.dag.write_bytes(exact)
    case.resume(target, code=2)
    case.dag.unlink()
    unchanged()
    require(
        case.recovery("validate", target, old) == inactive,
        "validation activated target",
    )
    case.recovery("activate", target, different, code=2)
    unchanged()

    if retained:
        blob, ref, parent_before = retained
        backup = case.cwd / "offline-backup.bin"
        backup.write_bytes(blob.read_bytes())
        populated = set(case.cas.rglob("*"))
        blob.unlink()
        for data in (None, b"\xff" + PAYLOAD[1:]):
            if data is not None:
                blob.write_bytes(data)
                blob.chmod(0o400)  # Valid length/mode; the digest must actually match.
            for verb in ("validate", "activate"):
                case.recovery(verb, target, old, code=2)
                unchanged()
                require(
                    case.recovery("status", target) == inactive,
                    "invalid artifact activated copy",
                )
                require(
                    set(case.cas.rglob("*"))
                    == (populated if data is not None else populated - {blob})
                    and (data is None or blob.read_bytes() == data),
                    "recovery rewrote the missing/corrupt CAS entry",
                )
            if not case.pg:
                rejected = case.cwd / "invalid-copy.sqlite"
                case.recovery("copy", source, old, "--target-db", rejected, code=2)
                require(
                    not list(case.cwd.glob(f"{rejected.name}*")),
                    "invalid copy published",
                )
                unchanged()
        # Restore from the accepted producer on the original parent, not by
        # recomputing it or silently changing the linked artifact pin.
        blob.unlink()
        args = [
            case.flow,
            "artifact-restore",
            "producer",
            backup,
            *case.storage(case.parent),
            *case.artifact,
        ]
        restored = json.loads(
            case.invoke("restore exact retained bytes", args, case.parent)
        )
        require(
            restored == {"version": 1, "task": "producer", "artifact": ref},
            "wrong restoration receipt",
        )
        require(
            blob.read_bytes() == PAYLOAD and set(case.cas.rglob("*")) == populated,
            "restore did not replace only the exact accepted bytes",
        )
        backup.unlink()
        require(
            case.snapshot(case.parent) == parent_before,
            "restore changed parent metadata",
        )
        unchanged()

    with case.isolate():
        require(
            case.recovery("validate", target, old) == inactive, "copy failed validation"
        )
        new = case.recovery("activate", target, old)
        require(
            new["active"]
            and new["namespace"] == identity["namespace"]
            and new["incarnation"]
            not in {old, lineage["parent"]["incarnation"] if lineage else old},
            "activation did not create a fresh incarnation in the same namespace",
        )
        require(case.recovery("status", target) == new, "activation was not durable")
        require(case.inspect(target) == original, "activation changed retained history")
        current, target_run, target_revision, pinned = case.facts(target)
        require(
            current == {key: new[key] for key in identity}
            and (target_run, target_revision, pinned) == (run, revision, receipts),
            "activation rewrote run, revision, or accepted receipts",
        )
        after_activation = case.snapshot(target)
        case.recovery("activate", target, old, code=2)
        # A fresh incarnation is not permission to continue different source.
        case.dag.write_bytes(exact + b"\n# not the retained source\n")
        case.resume(target, code=2)
        require(
            case.snapshot(target) == after_activation, "refused restart mutated target"
        )
        no_dispatch()

        case.dag.write_bytes(exact)
        finished = case.resume(
            target, code=1
        )  # Pending consumer succeeds; hold stays held.
        check_history(finished, {**expected, "z_consumer": CONSUMED})
        require(
            {
                key: value
                for key, value in finished["tasks"].items()
                if key != "z_consumer"
            }
            == {
                key: value
                for key, value in original["tasks"].items()
                if key != "z_consumer"
            },
            "exact restart replaced accepted or held task evidence",
        )
        final_receipts = case.facts(target)[3]
        require(
            final_receipts.keys() == receipts.keys() | {"z_consumer"}
            and all(final_receipts[key] == value for key, value in receipts.items()),
            "exact restart changed pre-recovery receipts",
        )
        effects["z_consumer"] = effects.get("z_consumer", 0) + 1
        check_effects(case.cwd, effects)
        require(
            case.inspect(target) == finished,
            "reopened target lost accepted continuation",
        )

    require(
        case.recovery("status", source) == inactive,
        "target activation reactivated source",
    )
    case.resume(source, code=2)
    require(case.snapshot(source) == source_before, "old source changed after cutover")
    require(
        case.inspect(source) == original, "old source history changed after cutover"
    )
    if retained:
        require(
            case.snapshot(case.parent) == parent_before, "restart wrote linked parent"
        )
        require(blob.read_bytes() == PAYLOAD, "restart changed retained bytes")
    check_effects(case.cwd, effects)


def probe_live_source_authority(case, probe, deployment, attempt, *, db=None,
                                 test="activated_copy_refuses_live_source_authority",
                                 marker="Live source authority refused on active target:"):
    fence = {
        "deployment": {
            "namespace": deployment["namespace"],
            "incarnation": deployment["incarnation"],
        },
        "invocation": {key: attempt[key] for key in ("run", "revision", "task")},
        "worker_incarnation": attempt["worker"],
        "attempt": attempt["id"],
        "epoch": attempt["epoch"],
    }
    output = case.pg.command(
        "native live-source authority refusal on the activated target",
        [probe, "--ignored", "--exact", "--nocapture", test],
        env={
            **case.pg.env,
            "RUSTFLOW_TEST_P21_TARGET":
                case.env_for(case.target if db is None else db)["RUSTFLOW_POSTGRES_DSN"],
            "RUSTFLOW_TEST_POSTGRES_SOCKET": str(case.pg.socket_file),
            "RUSTFLOW_TEST_P21_LIVE_FENCE": json.dumps(fence),
        },
        timeout=10,
    )
    require(marker in output, f"native probe {test} did not run")
    print(output, end="", flush=True)


# A plain plan runs on the execution engine: its deployment is restored with
# `flow restore status|deactivate|copy|validate|activate` and its run
# continues with `flow resume --run-id`. The linked case keeps an artifact
# root, which stays on its old route with the `recovery-*` verbs above.
RUN = "recovery"
STATUS = {"version", "route", "namespace", "incarnation", "active"}
VALIDATION = STATUS | {
    "runs", "invocations", "bindings", "open_holds", "cutoffs", "problems", "recovered",
}


def without_counters(snapshot):
    return tuple(line for line in snapshot if not line.startswith("SELECT pg_catalog.setval("))


def engine_store(case, db):
    return EngineStore(case.cwd, case.env_for(db), postgres=case.pg, name=db, path=db,
                       create=False)


def engine_facts(case, db):
    identity, revision, receipts, bindings = engine_store(case, db).facts(RUN)
    require(not bindings, "an unlinked run has bindings")
    return identity, revision, receipts


def restore(case, verb, db, expect=None, *extra, code=0, error=None):
    args = [case.flow, "restore", verb, *case.storage(db)]
    if expect is not None:
        args.extend(("--expect-incarnation", expect))
    out = case.invoke(f"restore {verb} ({db})", [*args, *extra], db, code=code, error=error)
    if code == 2:
        require(not out.strip(), f"refused restore {verb} returned a report")
        return None
    report = json.loads(out)
    require(
        set(report) == (STATUS if verb in {"status", "deactivate", "copy"} else VALIDATION)
        and report["version"] == 1 and report["route"] == "engine"
        and type(report["active"]) is bool
        and all(type(report[key]) is str and report[key] for key in ("namespace", "incarnation")),
        f"malformed restore report: {report!r}",
    )
    return report


def status_of(report):
    return {key: report[key] for key in STATUS}


def engine_inspect(case, db):
    args = [case.flow, "inspect", *case.storage(db), "--run-id", RUN]
    return json.loads(case.invoke("read retained history", args, db))


def engine_resume(case, db, *, code, error=None):
    args = [case.flow, "resume", case.dag, *case.storage(db), "--run-id", RUN]
    out = case.invoke("resume", args, db, code=code, error=error)
    if code == 2:
        require(not out.strip(), "refused resume returned a report")
        return None
    return json.loads(out)


def engine_seed(case):
    cwd, source, flow = case.cwd, case.source, case.flow
    effects = {"a_accepted": 1, "producer": 1, "x_hold": 1}
    expected = {
        "a_accepted": ACCEPTED, "producer": ("succeeded", 9),
        "x_hold": HELD, "z_consumer": PENDING,
    }
    launch = [flow, "run", case.dag, *case.storage(source), "--workers", "1", "--run-id", RUN]

    def cancel():
        args = [flow, "cancel", "x_hold", *case.storage(source), "--run-id", RUN]
        check_ack(case.invoke("fence live body", args, source), "x_hold", "held")
        require(
            not (cwd / "late_return.effect").exists(), "fixture released the body early"
        )

    (cwd / "hold-mode").touch()
    lose_runner(launch, cwd, case.env_for(source), flow, cancel, held_task="x_hold")
    effects["late_return"] = 1
    check_effects(cwd, effects)
    require(case.imports.read_bytes(), "source execution probe did not fire")
    return expected, effects


def check_engine_journey(case):
    expected, effects = engine_seed(case)
    source, target = case.source, case.target
    original = engine_inspect(case, source)
    check_report(json.dumps(original), expected)
    identity, revision, receipts = engine_facts(case, source)
    require(
        receipts.keys() == {"a_accepted", "producer"},
        "interruption did not retain exact accepted receipts",
    )
    old = identity["incarnation"]
    active = {"version": 1, "route": "engine", **identity, "active": True}
    inactive = {**active, "active": False}
    before = case.snapshot(source)
    require(restore(case, "status", source) == active, "wrong source identity")
    if not case.pg:
        restore(case, "copy", source, old, "--target-db", target, code=2)
        require(not list(target.parent.glob(f"{target.name}*")), "copied active source")
    # A well-formed but different identity must not deactivate the source.
    different = old[:-1] + ("0" if old[-1] != "0" else "1")
    restore(case, "deactivate", source, different, code=2, error="ENGINE_RESTORE_INCARNATION")
    require(case.snapshot(source) == before, "wrong expectation changed the source")
    require(restore(case, "deactivate", source, old) == inactive, "source still active")
    require(restore(case, "status", source) == inactive, "deactivation was not durable")
    source_before = case.snapshot(source)
    imported = case.imports.read_bytes()

    def no_dispatch():
        require(case.imports.read_bytes() == imported, "preflight imported task source")
        check_effects(case.cwd, effects)

    engine_resume(case, source, code=2)  # Exact source and all retained bytes are available.
    no_dispatch()
    require(case.snapshot(source) == source_before, "inactive resume mutated the source")

    exact = case.dag.read_bytes()
    case.dag.unlink()  # Metadata recovery never requires or imports author code.
    if case.pg:
        copy_postgres(case.pg, case.source, case.target)
        case.pg.crash_and_reopen()
        # Crash recovery advances sequence counters past their prefetch
        # without writing rows; the source must not differ otherwise.
        reopened = case.snapshot(source)
        require(
            without_counters(reopened) == without_counters(source_before),
            "crash recovery changed the inactive source",
        )
        source_before = reopened
    else:
        require(
            restore(case, "copy", source, old, "--target-db", target) == inactive,
            "SQLite did not report inactive copy identity",
        )
    require(restore(case, "status", target) == inactive, "copy was not inactive")
    require(engine_inspect(case, target) == original, "copy changed held or accepted history")
    require(
        engine_facts(case, target) == (identity, revision, receipts),
        "copy changed receipt pins",
    )
    target_before = case.snapshot(target)

    def unchanged():
        require(case.snapshot(target) == target_before, "inactive preflight mutated target")
        require(case.snapshot(source) == source_before, "recovery mutated inactive source")
        no_dispatch()

    # Refuse an otherwise exact dispatch on the inactive copy.
    case.dag.write_bytes(exact)
    engine_resume(case, target, code=2)
    case.dag.unlink()
    unchanged()
    validated = restore(case, "validate", target, old)
    require(
        status_of(validated) == inactive and validated["problems"] == []
        and validated["cutoffs"] == [] and validated["open_holds"] == 1,
        f"validation of the copy differs: {validated}",
    )
    restore(case, "activate", target, different, code=2, error="ENGINE_RESTORE_INCARNATION")
    unchanged()

    with case.isolate():
        new = restore(case, "activate", target, old)
        require(
            new["active"] and new["namespace"] == identity["namespace"]
            and new["incarnation"] != old and new["recovered"] == [],
            "activation did not create a fresh incarnation in the same namespace",
        )
        require(restore(case, "status", target) == status_of(new), "activation was not durable")
        require(engine_inspect(case, target) == original, "activation changed retained history")
        current, target_revision, pinned = engine_facts(case, target)
        require(
            current == {key: new[key] for key in identity}
            and (target_revision, pinned) == (revision, receipts),
            "activation rewrote the revision or accepted receipts",
        )
        after_activation = case.snapshot(target)
        restore(case, "activate", target, old, code=2)
        # A fresh incarnation is not permission to continue different source.
        case.dag.write_bytes(exact + b"\n# not the retained source\n")
        engine_resume(case, target, code=2, error="ENGINE_RESUME_MISMATCH")
        require(case.snapshot(target) == after_activation, "refused restart mutated target")
        no_dispatch()

        case.dag.write_bytes(exact)
        finished = engine_resume(case, target, code=1)  # The consumer succeeds; the hold stays.
        check_report(json.dumps(finished), {**expected, "z_consumer": CONSUMED})
        require(
            {key: value for key, value in finished["tasks"].items() if key != "z_consumer"}
            == {key: value for key, value in original["tasks"].items() if key != "z_consumer"},
            "exact restart replaced accepted or held task evidence",
        )
        final_receipts = engine_facts(case, target)[2]
        require(
            final_receipts.keys() == receipts.keys() | {"z_consumer"}
            and all(final_receipts[key] == value for key, value in receipts.items()),
            "exact restart changed pre-recovery receipts",
        )
        effects["z_consumer"] = 1
        check_effects(case.cwd, effects)
        require(engine_inspect(case, target) == finished, "reopened target lost continuation")

    require(restore(case, "status", source) == inactive, "target activation reactivated source")
    engine_resume(case, source, code=2)
    require(case.snapshot(source) == source_before, "old source changed after cutover")
    require(engine_inspect(case, source) == original, "old source history changed after cutover")
    check_effects(case.cwd, effects)


def engine_attempt(case, db):
    """The x_hold attempt row, read without writing."""
    rows = engine_store(case, db).rows(
        "id, run, task, epoch, worker_incarnation, deployment_incarnation, state",
        "attempt", "task = ?", "x_hold",
    )
    require(len(rows) == 1, "expected one x_hold attempt")
    keys = ("id", "run", "task", "epoch", "worker_incarnation", "deployment_incarnation",
            "state")
    return dict(zip(keys, rows[0]))


def check_engine_live_source(case):
    """The original runner (a separate installed process) is admitted when
    its deployment is deactivated: deactivation fences it, so it stops with
    its body and never reports a result. The copy settles the attempt the
    runner held as a durable hold, and nothing changes either deployment."""
    source, target, cwd = case.source, case.target, case.cwd
    release = cwd / "release"
    (cwd / "hold-mode").touch()
    launch = [case.flow, "run", case.dag, *case.storage(source), "--workers", "1",
              "--run-id", RUN]
    exact = case.dag.read_bytes()
    effects = {"a_accepted": 1, "producer": 1, "x_hold": 1}
    with subprocess.Popen(
        launch, cwd=cwd, env=case.env_for(source),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as incumbent:
        try:
            wait_for(cwd / "x_hold.effect", incumbent)
            active = restore(case, "status", source)
            old = active["incarnation"]
            inactive = {**active, "active": False}
            require(active["active"], "the original deployment was not active")
            live = engine_attempt(case, source)
            require(live["state"] == "running", f"the original attempt was not live: {live}")
            if not case.pg:
                # A live source cannot be copied; deactivation is the fence.
                restore(case, "copy", source, old, "--target-db", target, code=2)
            require(restore(case, "deactivate", source, old) == inactive,
                    "deactivation did not fence the admitted source")
            # The runner's next write meets the fence: it stops, and its
            # body with it, before the barrier releases.
            stdout, stderr = incumbent.communicate(timeout=30)
        finally:
            release.touch()
            if incumbent.poll() is None:
                incumbent.kill()
                incumbent.communicate()
    require(incumbent.returncode == 2 and not stdout.strip()
            and "the deployment is not active" in stderr,
            f"the fenced runner did not stop: {incumbent.returncode} {stderr}")
    original = engine_inspect(case, source)
    # The admitted attempt stays running in the inactive source; activating
    # the copy turns it into a durable hold.
    check_report(json.dumps(original), {
        "a_accepted": ACCEPTED, "producer": ("succeeded", 9),
        "x_hold": PENDING, "z_consumer": PENDING,
    })
    require(engine_attempt(case, source) == live, "deactivation changed the attempt")
    original_facts = engine_facts(case, source)
    source_before = case.snapshot(source)
    case.dag.unlink()  # Metadata recovery never requires or imports author code.
    if case.pg:
        copy_postgres(case.pg, source, target)
    else:
        require(restore(case, "copy", source, old, "--target-db", target) == inactive,
                "the copy was not inactive under the original incarnation")
    require(restore(case, "status", target) == inactive, "copy reported authority")
    require(engine_inspect(case, target) == original
            and engine_facts(case, target) == original_facts,
            "copy changed retained history or receipts")
    copied = case.snapshot(target)
    imported = case.imports.read_bytes()
    case.dag.write_bytes(exact)
    engine_resume(case, target, code=2)  # Separate old-incarnation process.
    case.dag.unlink()
    require(case.imports.read_bytes() == imported, "refused node imported task source")
    require(case.snapshot(target) == copied, "refused node changed the copy")
    check_effects(cwd, effects)
    validated = restore(case, "validate", target, old)
    require(status_of(validated) == inactive and validated["problems"] == [],
            "copy failed validation")
    new = restore(case, "activate", target, old)
    require(new["active"] and new["namespace"] == active["namespace"]
            and new["incarnation"] != old, "activation reused the original incarnation")
    require(
        [(row["run"], row["task"]) for row in new["recovered"]] == [(RUN, "x_hold")],
        f"activation did not settle the in-flight attempt: {new['recovered']}",
    )
    activated_report = engine_inspect(case, target)
    check_report(json.dumps(activated_report), {
        "a_accepted": ACCEPTED, "producer": ("succeeded", 9),
        "x_hold": HELD, "z_consumer": PENDING,
    })
    require({k: v for k, v in activated_report["tasks"].items() if k != "x_hold"}
            == {k: v for k, v in original["tasks"].items() if k != "x_hold"},
            "activation changed retained history")
    held = engine_attempt(case, target)
    require({k: v for k, v in held.items() if k != "state"}
            == {k: v for k, v in live.items() if k != "state"}
            and held["state"] != "running",
            "activation did not settle the original attempt in place")
    restore(case, "activate", target, old, code=2)
    activated = case.snapshot(target)
    require(not (cwd / "late_return.effect").exists(), "the fenced body returned")
    require(case.snapshot(source) == source_before and case.snapshot(target) == activated,
            "the fenced runner changed source or activated copy metadata")
    case.dag.write_bytes(exact)
    continued = engine_resume(case, target, code=1)
    check_report(json.dumps(continued), {
        "a_accepted": ACCEPTED, "producer": ("succeeded", 9),
        "x_hold": HELD, "z_consumer": CONSUMED,
    })
    receipts = original_facts[2]
    final = engine_facts(case, target)[2]
    require(final.keys() == receipts.keys() | {"z_consumer"}
            and all(final[task] == receipt for task, receipt in receipts.items()),
            "target changed original receipts or accepted the held attempt")
    require(engine_attempt(case, target) == held,
            "continuation accepted or replaced the original attempt")
    require(case.snapshot(source) == source_before, "continuation changed the source")
    check_effects(cwd, {**effects, "z_consumer": 1})


def reload_in_place(journey, name):
    # A backup taken while the source is active and its runner is admitted.
    # The control database is then lost and the backup is loaded under the
    # same name, so surviving nodes' configuration reaches the restored copy.
    journey.command(
        "live backup, database loss and in-place reload",
        [
            *journey.docker, "exec", journey.name, "sh", "-ec",
            "dump=$(mktemp); trap 'rm -f \"$dump\"' EXIT; "
            "pg_dump -h /run/rustflow -U postgres -Fc --no-owner --no-acl -f \"$dump\" \"$1\"; "
            "psql -h /run/rustflow -U postgres -XAtq -v ON_ERROR_STOP=1 -d postgres "
            "-c \"DROP DATABASE $1 WITH (FORCE)\" -c \"CREATE DATABASE $1\"; "
            "pg_restore -h /run/rustflow -U postgres --no-owner --no-acl "
            "--exit-on-error --single-transaction -d \"$1\" \"$dump\"",
            "sh", name,
        ],
        timeout=30,
    )


def check_live_backup_restore(case, probe):
    # R32-P21/R32-I: restore a backup of an ACTIVE database while the original
    # runner survives. The reload must come up inactive without operator
    # staging, refuse the surviving runner and old-incarnation processes,
    # require explicit fencing and validation, and activate only under a
    # fresh incarnation that the survivor cannot present.
    db, cwd = case.source, case.cwd
    release = cwd / "release"

    def attempt_row():
        return json.loads(case.pg.sql(db, """
            SELECT to_jsonb(a) FROM flow_native_v1.attempt a WHERE task = 'x_hold'
        """))

    (cwd / "hold-mode").touch()
    launch = [case.flow, "run", case.dag, "--postgres", "--workers", "1"]
    exact = case.dag.read_bytes()
    with subprocess.Popen(
        launch, cwd=cwd, env=case.env_for(db),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as incumbent:
        try:
            wait_for(cwd / "x_hold.effect", incumbent)
            active = case.recovery("status", db)
            old = active["incarnation"]
            require(active["active"], "the original deployment was not active")
            live = attempt_row()
            require(live["state"] == "active", "the original attempt was not live")
            original_report = case.inspect(db)
            original_facts = case.facts(db)
            reload_in_place(case.pg, db)
            inactive = {**active, "active": False}
            require(case.recovery("status", db) == inactive,
                    "the reloaded live backup did not come up inactive")
            require(attempt_row() == live, "reload changed the copied live attempt")
            require(case.inspect(db) == original_report and case.facts(db) == original_facts,
                    "reload changed retained history or receipts")
            reloaded = case.snapshot(db)
            imported = case.imports.read_bytes()
            effects = {"a_accepted": 1, "producer": 1, "x_hold": 1}
            check_effects(cwd, effects)
            # A separate old-configuration node process against the restore.
            case.resume(db, code=2)
            if probe:
                probe_live_source_authority(
                    case, probe, active, live, db=db,
                    test="restored_live_backup_refuses_original_authority",
                    marker="Live backup authority refused on inactive restore:")
            require(case.snapshot(db) == reloaded, "stale authority changed the restore")
            require(case.imports.read_bytes() == imported, "refused node imported task source")
            check_effects(cwd, effects)
            # Validation and activation need explicit fencing of the copied flag.
            case.recovery("validate", db, old, code=2)
            case.recovery("activate", db, old, code=2)
            require(case.snapshot(db) == reloaded, "refused recovery changed the restore")
            require(case.recovery("deactivate", db, old) == inactive,
                    "fencing the restore changed its identity")
            held = {**live, "state": "held"}
            require(attempt_row() == held, "fencing did not hold the copied live attempt")
            case.dag.unlink()  # Recovery never loads author code.
            require(case.recovery("validate", db, old) == inactive, "restore failed validation")
            new = case.recovery("activate", db, old)
            require(new["active"] and new["namespace"] == active["namespace"]
                    and new["incarnation"] != old, "activation reused the original incarnation")
            require(case.recovery("status", db) == new, "activation was not durable")
            require(attempt_row() == held, "activation changed the original attempt")
            case.recovery("activate", db, old, code=2)
            activated = case.snapshot(db)
            if probe:
                probe_live_source_authority(case, probe, active, live, db=db)
            require(case.snapshot(db) == activated, "stale authority changed the activated restore")
        finally:
            release.touch()
            try:
                stdout, stderr = incumbent.communicate(timeout=12)
            except subprocess.TimeoutExpired:
                incumbent.kill()
                incumbent.communicate()
                raise
        require(incumbent.returncode != 0,
                f"surviving runner unexpectedly succeeded: {stdout}\n{stderr}")

    require(case.snapshot(db) == activated,
            "the surviving runner changed the activated restore")
    case.dag.write_bytes(exact)
    continued = case.resume(db, code=1)
    check_report(json.dumps(continued), {
        "a_accepted": ACCEPTED, "producer": ("succeeded", 9),
        "x_hold": HELD, "z_consumer": CONSUMED,
    })
    receipts = original_facts[3]
    final = case.facts(db)[3]
    require(final.keys() == receipts.keys() | {"z_consumer"}
            and all(final[task] == receipt for task, receipt in receipts.items()),
            "the activated restore changed original receipts or accepted the held attempt")
    require(attempt_row() == held, "continuation changed the held attempt")
    late = 1 if (cwd / "late_return.effect").exists() else 0
    check_effects(cwd, {"a_accepted": 1, "producer": 1, "x_hold": 1,
                        "z_consumer": 1, **({"late_return": 1} if late else {})})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use disposable socket-only PG16"
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached image for --postgres"
    )
    parser.add_argument("--live-source", action="store_true",
                        help="keep the source runner alive during restore")
    parser.add_argument("--live-backup", action="store_true",
                        help="reload a backup of the active PostgreSQL source in place "
                             "while its runner survives")
    parser.add_argument("--stale-fence-probe", type=Path,
                        help="exact-cut local_preview_postgres test executable for "
                             "--live-backup")
    args = parser.parse_args()
    if args.live_backup and not args.postgres:
        parser.error("--live-backup requires --postgres")
    if args.stale_fence_probe and not args.postgres:
        parser.error("--stale-fence-probe requires --postgres")
    if args.live_source and args.live_backup:
        parser.error("choose one of --live-source and --live-backup")
    if args.stale_fence_probe and not args.live_backup:
        # The probe presents a recovery-* deployment fence. An engine run is
        # fenced by deactivation itself: the journey checks that its runner
        # stops with the refusal and writes nothing.
        parser.error("--stale-fence-probe requires --live-backup")
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        probe = args.stale_fence_probe.resolve(strict=True) if args.stale_fence_probe else None
        with tempfile.TemporaryDirectory(prefix="rf-recovery-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(
                    docker is not None,
                    "Docker with a cached PostgreSQL 16 image is required",
                )
                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                pg = Journey(root, Path(docker).resolve())
                flow, _ = install(root, wheel, pg.env)
                # Only the ordinary/linked regression crashes and starts the
                # server again. The live cutover keeps one server running.
                live = args.live_source or args.live_backup
                with pg.server(args.image, persistent=not live) as version:
                    if args.live_backup:
                        check_live_backup_restore(
                            Case(root, flow, pg.env, pg, linked=False), probe
                        )
                    elif args.live_source:
                        check_engine_live_source(Case(root, flow, pg.env, pg, linked=False))
                    else:
                        check_engine_journey(Case(root, flow, pg.env, pg, linked=False))
                        check_journey(Case(root, flow, pg.env, pg, linked=True))
                backend = f"PostgreSQL {version}"
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
                flow, _ = install(root, wheel, env)
                if args.live_source:
                    check_engine_live_source(Case(root, flow, env, None, linked=False))
                else:
                    check_engine_journey(Case(root, flow, env, None, linked=False))
                    check_journey(Case(root, flow, env, None, linked=True))
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary recovery ({backend}): {error}", file=sys.stderr)
        return 1
    lane = (" live source" if args.live_source
            else " live backup" if args.live_backup else "")
    print(f"PASS installed ordinary recovery{lane} ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
