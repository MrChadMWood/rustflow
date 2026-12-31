"""Qualify installed mixed-output materialization on SQLite or socket-only PG16.4."""

import hashlib
import json
import re
import select
import socket
import sqlite3
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from time import sleep

from local_preview import SENTINELS, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart
from ordinary_multi_materialization import content_id, slots
from ordinary_rerun import check_effects
from ordinary_scalar_materialization import run_installed
from postgres_preview import socket_directory

A, B = KEYS = ("ns:a", "ns:b")
DECLARATION = f"@task(assets={list(KEYS)!r})"
SOURCE = f'''\
"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from rflow.local import COMPLETED_EMPTY, task


{DECLARATION}
def producer():
    if Path("observe-postgres").exists():
        Path("producer-entered").touch()
        # Held until the test has checked, never for a fixed time;
        # os.getcwd() raises once the test removed its directory.
        while not Path("claim-checked").exists():
            os.getcwd()
            time.sleep(0.02)
    if Path("observe").exists():
        with closing(sqlite3.connect("file:run.sqlite?mode=ro", uri=True)) as con:
            assert not con.execute("SELECT commit_id FROM accepted").fetchall()
            assert not con.execute("SELECT commit_id FROM outcome_outbox").fetchall()
            Path("live-scope").write_text(json.dumps({{
                "writes": con.execute("SELECT run, revision, task, kind, name, slice FROM declared_write ORDER BY name").fetchall(),
                "reservation": con.execute("SELECT run, revision, task, epoch, generation, released FROM write_reservation").fetchall(),
                "attempt": con.execute("SELECT run, revision, task, epoch, id, worker, deadline, state FROM attempt").fetchall(),
            }}))
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"producer\\n")
        effect.flush()
        os.fsync(effect.fileno())
    BODY
'''

# Fail the SQL statement that would publish the outbox, after the CAS write.
# This modifies only a disposable fault-injection database, never the ordinary cases.
ROLLBACK = """\
with closing(sqlite3.connect("run.sqlite")) as con:
        con.execute("CREATE TRIGGER journey_rollback BEFORE INSERT ON outcome_outbox "
                    "BEGIN SELECT RAISE(ABORT, 'journey rollback'); END")
        con.commit()
    """
POSTGRES_ROLLBACK = """\
CREATE FUNCTION flow_native_v1.journey_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'journey rollback';
END;
$$;
CREATE TRIGGER journey_rollback BEFORE INSERT ON flow_native_v1.outcome_outbox
    FOR EACH ROW EXECUTE FUNCTION flow_native_v1.journey_rollback();
"""

SDK = """\
import json
import sys

from rflow.local import (
    LocalCommandError, LocalRunIncomplete, inspect_materialization, materialize,
)

verb, target, db, raw = sys.argv[1:]
options = json.loads(raw)
try:
    if verb == "materialize":
        report = materialize(target, db or None, **options)
    else:
        assert verb == "inspect"
        report = inspect_materialization(target, db or None, **options)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(exc.returncode)
except (LocalCommandError, ValueError) as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""


def check_mixed_report(report, key, status, empty):
    evidence = report.get("mixed_outputs")
    expected = {"version": 1, "task": "producer", "asset": key, "status": status}
    if status == "succeeded":
        expected["mixed_outputs"] = evidence
        require(
            isinstance(evidence, dict)
            and evidence.keys() == {"materialized", "completed_empty"}
            and evidence["materialized"].keys() == set(KEYS) - {empty}
            and evidence["completed_empty"].keys() == {empty},
            "wrong mixed batch roles",
        )
        [materialized] = evidence["materialized"].values()
        require(
            materialized.keys() == {"id", "commit", "artifact"}, "wrong materialization"
        )
        require(
            evidence["completed_empty"][empty] == {"commit": materialized["commit"]}
            and isinstance(materialized["commit"], str)
            and materialized["commit"],
            "empty key has artifact evidence or a different commit",
        )
    require(
        report == expected and type(report["version"]) is int, "wrong report envelope"
    )
    return evidence


def native_rows(db, pg, fields, table, order=""):
    if pg:
        output = pg.sql(
            db, f"SELECT json_build_array({fields}) FROM flow_native_v1.{table} {order}"
        )
        return [tuple(json.loads(line)) for line in output.splitlines()]
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return con.execute(f"SELECT {fields} FROM {table} {order}").fetchall()


def scope(rows, pg):
    return {
        "writes": [
            list(row)
            for row in rows(
                "run, revision, task, kind, name, slice",
                "declared_write",
                "ORDER BY name",
            )
        ],
        "reservation": [
            list(row)
            for row in rows(
                f"run, revision, task, epoch, generation, released{'::int' if pg else ''}",
                "write_reservation",
            )
        ],
        "attempt": [
            list(row)
            for row in rows(
                f"run, revision, task, epoch, id, worker, {'deadline_ms' if pg else 'deadline'}, state",
                "attempt",
            )
        ],
    }


def publication(rows, pg):
    receipts = rows(
        "run, revision, task, attempt, commit_id, succeeded::int, convert_from(bundle, 'UTF8')"
        if pg
        else "run, revision, task, epoch, commit_id, succeeded, bundle",
        "acceptance" if pg else "accepted",
    )
    return receipts, rows(
        f"commit_id, pending{'::int' if pg else ''}", "outcome_outbox"
    )


def check_native(db, pg, live, status, batch, empty, *, fault_installed=True):
    # Rebuild exact public asset/coordinate/binding identities independently.
    def rows(fields, table, order=""):
        return native_rows(db, pg, fields, table, order)

    [(run, revision, task, epoch, count, required, state)] = rows(
        "run, revision, task, epoch, scope_count, required_outputs, state", "invocation"
    )
    identity = (run, revision, task, epoch)
    require(
        run == "local-materialization-v1"
        and task == "producer"
        and epoch == 1
        and count == 2,
        "wrong invocation or scope count",
    )
    pinned = {}
    for key, (asset, coordinate) in slots(KEYS).items():
        pinned[key] = {
            "asset": asset,
            "coordinate": coordinate,
            "binding": content_id(
                "asset_binding",
                {
                    "preview": run,
                    "coordinate": coordinate,
                    "revision": revision,
                    "task": task,
                },
            ),
        }
    require(
        json.loads(required)
        == {
            "slots": sorted(pinned.values(), key=lambda row: row["coordinate"]),
            "empty_coordinate": pinned[empty]["coordinate"],
        },
        "wrong required output slots or completed-empty role pin",
    )
    retained = scope(rows, pg)
    writes = sorted(
        [*identity[:3], "asset", slot["asset"], ""] for slot in pinned.values()
    )
    require(retained["writes"] == writes, "expected exactly two whole-asset writes")
    [[a_run, a_rev, a_task, a_epoch, attempt, worker, deadline, attempt_state]] = (
        retained["attempt"]
    )
    require(
        (a_run, a_rev, a_task, a_epoch) == identity and deadline > 0,
        "wrong exact attempt",
    )
    require(
        retained["reservation"] == [[*identity, 1, int(status == "succeeded")]],
        "wrong scope release",
    )
    [live_attempt] = live["attempt"]
    live_deadline = live_attempt[6]
    # Both stores renew the lease during materialization. The attempt and
    # reservation must stay exact even when the acknowledged deadline moves.
    require(
        0 < live_deadline <= deadline,
        "the retained attempt lost or shortened its live lease",
    )
    require(
        live
        == {
            "writes": writes,
            "reservation": [[*identity, 1, 0]],
            "attempt": [
                [*identity, attempt, worker, live_deadline, "active" if pg else "dispatch"]
            ],
        },
        "claim was not reserved before effects or the exact claim changed",
    )
    receipts, outbox = publication(rows, pg)
    if status in ("held", "rollback"):
        require(not receipts and not outbox, f"{status}: accepted partial evidence")
        if status == "held":
            require(
                state in ("held", "cancel_held") and attempt_state == "held",
                "worker loss did not durably hold the exact reservation",
            )
        elif pg:
            require(
                (state, attempt_state) in (("active", "active"), ("held", "held")),
                "rollback completed or split the claim",
            )
            require(
                pg.sql(
                    db,
                    "SELECT tgname FROM pg_trigger WHERE tgrelid = "
                    "'flow_native_v1.outcome_outbox'::regclass AND tgname = 'journey_rollback'",
                ).strip()
                == "journey_rollback",
                "PostgreSQL rollback trigger was not installed",
            )
        else:
            require(
                rows("name", "sqlite_schema", "WHERE name='journey_rollback'")
                == ([("journey_rollback",)] if fault_installed else []),
                "unexpected SQLite rollback trigger state",
            )
        return
    commit = f"local:{attempt}"
    [(r_run, r_rev, r_task, fence, actual, succeeded, raw)] = receipts
    terminal_state = "complete" if pg else "accepted"
    require(
        (r_run, r_rev, r_task, fence, actual)
        == (*identity[:3], attempt if pg else epoch, commit)
        and outbox == [(commit, 1)]
        and state == attempt_state == terminal_state,
        "expected one accepted attempt and one pending outbox entry",
    )
    if status == "failed":
        require(
            succeeded == 0 and raw is None, "failed attempt retained output evidence"
        )
        return
    [(workspace,)] = rows("namespace", "deployment")
    outputs = []
    for key, slot in pinned.items():
        coordinate = slot["coordinate"]
        row = {"coordinate": coordinate, "binding": slot["binding"]}
        if key == empty:
            row["kind"] = "completed_empty"
        else:
            record = batch["materialized"][key]
            digest = hashlib.sha256(
                f"rustflow/native-materialization/v1\0{workspace}\0{commit}\0{coordinate}".encode()
            ).hexdigest()
            require(
                record["id"] == f"materialization:sha256:{digest}"
                and record["commit"] == commit
                and record["artifact"]["workspace_id"] == workspace,
                "materialization is not bound to the exact commit and coordinate",
            )
            row.update(kind="materialized", artifact=record["artifact"])
        outputs.append(row)
    require(
        succeeded == 1
        and json.loads(raw)
        == {
            "format": "result-bundle-v1",
            "workspace": workspace,
            "status": "SUCCEEDED",
            "returned": None,
            "checks": [],
            "outputs": sorted(outputs, key=lambda row: row["coordinate"]),
        },
        "receipt did not accept exactly the two mixed outputs",
    )
    return workspace


def check_artifact(cas, payload, workspace=None, artifact=None):
    [blob] = list(cas.glob("*/blob-*"))
    digest = hashlib.sha256(payload).hexdigest()
    require(
        blob.name == f"blob-{digest}" and blob.read_bytes() == payload,
        "wrong CAS bytes",
    )
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", blob.parent.name),
        "wrong CAS workspace",
    )
    if artifact is not None:
        require(
            blob.parent.name == workspace
            and artifact
            == {
                "format": "artifact-ref-v1",
                "backend": "local",
                "workspace_id": workspace,
                "blob_digest": f"sha256:{digest}",
                "byte_count": str(len(payload)),
            },
            "wrong local artifact reference",
        )


def observe_postgres(pg, db, cwd, invoke, *, rollback):
    def rows(fields, table, order=""):
        return native_rows(db, pg, fields, table, order)

    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(invoke)
        try:
            while not (cwd / "producer-entered").exists():  # bounded by the command
                if running.done():
                    running.result()
                    raise AssertionError(
                        "command completed before exposing a live claim"
                    )
                sleep(0.02)
            require(
                not (cwd / "producer.effect").exists()
                and publication(rows, pg) == ([], []),
                "effect or publication preceded claim observation",
            )
            live = scope(rows, pg)
            if rollback:
                pg.sql(db, POSTGRES_ROLLBACK)
        finally:
            (cwd / "claim-checked").touch()
        return running.result(), live


def check_journey(root, flow, python, env, pg=None):
    if pg:
        require(
            pg.sql("postgres", "SHOW server_version_num").strip() == "160004",
            "expected PostgreSQL 16.4",
        )
    operator = root / "operator"
    operator.mkdir()
    driver = root / "sdk.py"
    driver.write_text(SDK, encoding="utf-8")
    sdk = [python, "-I", driver]
    module = command(
        "locate installed engine",
        [python, "-I", "-c", "from rflow import local; print(local.__file__)"],
        operator,
        env,
    ).strip()
    native = Path(module).with_name("_bin") / "flow-local"
    require(native.is_file(), "missing installed native engine")

    def case(label, body, *, fixture=SOURCE):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        if pg:
            db = label.replace("-", "_") + "_case"
            pg.sql("postgres", f"CREATE DATABASE {db}")
        source.write_text(fixture.replace("BODY", body), encoding="utf-8")
        cas.mkdir(mode=0o700)
        return cwd, source, db, cas

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def invoke(label, argv, cwd, db, *, code=0, settings=None):
        if pg:
            return pg.command(
                label,
                argv,
                cwd=cwd,
                env=settings or pg.flow_env(db),
                code=code,
            )
        return command(label, argv, cwd, settings or env, code=code)

    def cli(source, db, cas, empty=A):
        return [
            flow,
            "materialize",
            source,
            *backend(db),
            "--artifact-root",
            cas,
            "--empty-asset",
            empty,
        ]

    def sdk_run(source, db, **options):
        return sdk_args("materialize", source, db, **options)

    def sdk_args(verb, target, db, **options):
        if pg:
            options.setdefault("postgres", True)
        return [*sdk, verb, target, "" if pg else db, json.dumps(options)]

    def wire(source, empty):
        return {
            "version": 1,
            "source": source.read_text(encoding="utf-8"),
            "artifacts": True,
            "empty_asset": empty,
            "tasks": [{"name": "producer", "inputs": {}, "assets": list(KEYS)}],
        }

    def native_run(label, args, plan, cwd, db, *, code, settings=None):
        result = subprocess.run(
            [native, "materialize", *args, "--python", python, "--workers", "1"],
            cwd=cwd,
            env=settings or (pg.flow_env(db) if pg else env),
            input=json.dumps(plan),
            text=True,
            capture_output=True,
            check=False,
        )
        require(
            not any(
                token in result.stdout or token in result.stderr
                for token in (pg.sentinels if pg else SENTINELS)
            ),
            f"{label}: task output leaked",
        )
        require(
            result.returncode == code,
            f"{label}: expected {code}, got {result.returncode}: {result.stderr}",
        )
        return result.stdout

    def inspect(db, key, *, via_sdk=False, code=0):
        argv = (
            sdk_args("inspect", key, db)
            if via_sdk
            else [flow, "inspect-materialization", key, *backend(db)]
        )
        return invoke(f"inspect {key}", argv, operator, db, code=code)

    mixed = f"return {{{B!r}: b'x' * 2048, {A!r}: COMPLETED_EMPTY}}"
    modes = {
        "cli": (mixed, A, b"x" * 2048, "succeeded"),
        "sdk": (f"return {{{A!r}: b'', {B!r}: COMPLETED_EMPTY}}", B, b"", "succeeded"),
        "native": (mixed, A, b"x" * 2048, "succeeded"),
        "rollback": (("" if pg else ROLLBACK) + mixed, A, b"x" * 2048, "rollback"),
        "loss": ("os._exit(23)", A, None, "held"),
    }
    for name, value in {
        "missing-empty": f"{{{B!r}: b'x'}}",
        "missing-bytes": f"{{{A!r}: COMPLETED_EMPTY}}",
        "extra": f"{{{B!r}: b'x', {A!r}: COMPLETED_EMPTY, 'ns:c': b''}}",
        "swapped": f"{{{A!r}: b'x', {B!r}: COMPLETED_EMPTY}}",
        "all-empty": f"{{{A!r}: COMPLETED_EMPTY, {B!r}: COMPLETED_EMPTY}}",
        "all-bytes": f"{{{A!r}: b'', {B!r}: b'x'}}",
        "none-at-empty": f"{{{A!r}: None, {B!r}: b'x'}}",
        "wrong-bytes-type": f"{{{A!r}: COMPLETED_EMPTY, {B!r}: bytearray(b'x')}}",
        "oversize": f"{{{A!r}: COMPLETED_EMPTY, {B!r}: b'x' * 2049}}",
        "wrong-container": f"[({A!r}, COMPLETED_EMPTY), ({B!r}, b'x')]",
        "bare-empty": "COMPLETED_EMPTY",
        "bare-none": "None",
    }.items():
        modes[name] = (f"return {value}", A, None, "failed")
    modes["exception"] = (
        'raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")',
        A,
        None,
        "failed",
    )

    for label, (body, empty, payload, status) in modes.items():
        cwd, source, db, cas = case(label, body)
        (cwd / ("observe-postgres" if pg else "observe")).touch()
        opts = {"artifact_root": str(cas), "empty_asset": empty}
        code = {"succeeded": 0, "failed": 1}.get(status, 2)
        argv = (
            sdk_run(source, db, **opts)
            if label in ("sdk", "none-at-empty")
            else cli(source, db, cas, empty)
        )

        def run():
            if label == "native":
                return native_run(
                    label,
                    [*backend(db), "--artifact-root", cas],
                    wire(source, empty),
                    cwd,
                    db,
                    code=code,
                )
            return invoke(label, argv, cwd, db, code=code)

        if pg:
            stdout, live = observe_postgres(
                pg, db, cwd, run, rollback=status == "rollback"
            )
        else:
            stdout = run()
            live = json.loads((cwd / "live-scope").read_text(encoding="utf-8"))
        report = json.loads(stdout) if code < 2 else None
        require(
            code < 2 or not stdout,
            f"{label}: uncertain command emitted a completion report",
        )
        batch = (
            check_mixed_report(report, A, status, empty) if report is not None else None
        )
        workspace = check_native(db, pg, live, status, batch, empty)
        check_effects(cwd, {"producer": 1})
        if status == "succeeded":
            check_artifact(
                cas,
                payload,
                workspace,
                next(iter(batch["materialized"].values()))["artifact"],
            )
        elif status == "rollback":
            check_artifact(
                cas, payload
            )  # An orphan is not an accepted materialization.
        else:
            require(
                not list(cas.glob("*/blob-*")), f"{label}: wrote a sibling artifact"
            )
        before = snapshot(db)

        def cas_contents():
            return {
                path.relative_to(cas): None if path.is_dir() else path.read_bytes()
                for path in cas.rglob("*")
            }

        files = cas_contents()
        imports = (cwd / "source-imports").read_bytes()
        for repeat in (
            argv,
            [flow, "resume", source, *backend(db)],
            [flow, "recovery-status", *backend(db)],
            [flow, "rerun", source, *backend(db), "--task", "producer", "--dry-run"],
            [flow, "cancel", "producer", *backend(db)],
        ):
            require(
                not invoke(f"{label}: refuse continuation", repeat, cwd, db, code=2),
                "unsupported continuation emitted a report",
            )
        require(
            files == cas_contents(),
            f"{label}: refusal changed CAS contents",
        )
        source.unlink()
        cas.rename(cwd / "offline-cas")
        if status == "succeeded":
            copy = root / "restore-copy"
            copy.write_bytes(payload)
            cas.mkdir(mode=0o700)
            require(
                not invoke(
                    "mixed artifact restore refused",
                    [
                        flow,
                        "artifact-restore",
                        "producer",
                        copy,
                        *backend(db),
                        "--artifact-root",
                        cas,
                    ],
                    operator,
                    db,
                    code=2,
                )
                and not list(cas.iterdir()),
                "restore published a report or changed the virgin CAS",
            )
            cas.rmdir()
            copy.unlink()
        require(snapshot(db) == before, f"{label}: refusal changed storage")
        if not pg and status == "rollback":
            # While the fault trigger is installed, the database does not have
            # the canonical schema required by passive inspection. Remove only
            # the fixture trigger before checking the retained attempt.
            for via_sdk in (False, True):
                require(
                    not inspect(db, A, via_sdk=via_sdk, code=2),
                    "inspection reported a fault-injection schema",
                )
            require(snapshot(db) == before, "schema refusal changed storage")
            with closing(sqlite3.connect(db)) as fixture:
                fixture.execute("DROP TRIGGER journey_rollback")
                fixture.commit()
            check_native(db, pg, live, status, batch, empty, fault_installed=False)
            before = snapshot(db)
        if pg:
            if label in ("cli", "sdk", "loss", "rollback"):
                pg.crash_and_reopen()
                reopened = snapshot(db)
                check_postgres_restart(before, reopened)
                before = reopened
            pg.sql(
                "postgres",
                f"ALTER DATABASE {db} SET default_transaction_read_only = on",
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "expected read-only inspection sessions",
            )
        else:
            db.chmod(0o400)
        for key in KEYS:
            for via_sdk in (False, True):
                retained = json.loads(inspect(db, key, via_sdk=via_sdk))
                expected_status = status
                if status == "rollback":
                    expected_status = retained["status"]
                    require(
                        expected_status in ("in_flight", "held"),
                        "rollback became terminal",
                    )
                check_mixed_report(retained, key, expected_status, empty)
                if report is None:
                    report = retained
                require(
                    retained == {**report, "asset": key},
                    f"{label}: inspection changed the batch",
                )
        for via_sdk in (False, True):
            require(
                not inspect(db, "ns:unknown", via_sdk=via_sdk, code=2),
                "undeclared asset returned a batch",
            )
        require(
            snapshot(db) == before,
            f"{label}: reader changed storage",
        )
        require(
            imports
            and (cwd / "source-imports").read_bytes() == imports
            and not cas.exists()
            and not list(operator.iterdir()),
            "inspection ran source or touched CAS",
        )
        check_effects(cwd, {"producer": 1})

    def untouched(cwd, source, cas, db, before):
        require(
            set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
            "preflight ran source, initialized storage or left other effects",
        )
        if pg:
            require(snapshot(db) == before, "preflight initialized PostgreSQL storage")

    cwd, source, db, cas = case("preflight", mixed)
    before = snapshot(db) if pg else None
    base = cli(source, db, cas)
    for argv in (
        [*base, "--asset", A],
        [*base, "--asset", A, "--asset", B],
        [*base, "--completed-empty"],
        [*base, "--empty-asset", B],
        [*base, "--dry-run"],
        [*base, "--workers", "2"],
        cli(source, db, cas, "ns:foreign"),
        cli(source, db, cas, "not-a-key"),
        [flow, "materialize", source, *backend(db), "--empty-asset", A],
        sdk_run(source, db, artifact_root=str(cas), empty_asset=True),
        sdk_run(source, db, artifact_root=str(cas), empty_asset=A, assets=list(KEYS)),
        sdk_run(
            source, db, artifact_root=str(cas), empty_asset=A, completed_empty=True
        ),
    ):
        require(
            not invoke("unsupported mixed options", argv, cwd, db, code=2),
            "preflight emitted a report",
        )
        untouched(cwd, source, cas, db, before)

    plan = wire(source, A)
    native_args = [*backend(db), "--artifact-root", cas]
    for patch in (
        {"empty_asset": True},
        {"empty_asset": "ns:foreign"},
        {"artifacts": False},
        {"completed_empty": True},
        {"requested_asset": A},
        {"requested_assets": list(KEYS)},
        {"repair_source": plan["source"]},
        {"tasks": [{**plan["tasks"][0], "assets": [A, "ns:other"]}]},
        {"tasks": [{**plan["tasks"][0], "assets": [A, B, "ns:c"]}]},
        {"tasks": [{**plan["tasks"][0], "subsettable": True}]},
    ):
        require(
            not native_run(
                f"native preflight {patch}",
                native_args,
                {**plan, **patch},
                cwd,
                db,
                code=2,
            ),
            "unsupported native plan emitted a report",
        )
        untouched(cwd, source, cas, db, before)

    # Invalid options/plans must fail before even opening the private socket.
    if pg:
        trap_dir = socket_directory(pg, "trap-")
        with socket.socket(socket.AF_UNIX) as trap:
            trap.bind(str(trap_dir / ".s.PGSQL.5432"))
            trap.listen()
            address = str(trap_dir).replace("\\", "\\\\").replace("'", "\\'")
            settings = pg.flow_env(db, address=f"host='{address}'")
            for argv in (
                [*base, "--asset", A],
                sdk_run(
                    source, db, artifact_root=str(cas), empty_asset=A, assets=list(KEYS)
                ),
            ):
                require(
                    not invoke(
                        "mixed selection preflight",
                        argv,
                        cwd,
                        db,
                        code=2,
                        settings=settings,
                    ),
                    "preflight emitted a report",
                )
            require(
                not native_run(
                    "native mixed selection preflight",
                    native_args,
                    {**plan, "requested_asset": A},
                    cwd,
                    db,
                    code=2,
                    settings=settings,
                ),
                "native preflight emitted a report",
            )
            require(
                not select.select([trap], [], [], 0)[0],
                "refused mixed route attempted a PostgreSQL connection",
            )
        untouched(cwd, source, cas, db, before)

    seed = "\n\n@task\ndef seed():\n    return None\n"
    for label, fixture in {
        "one-asset": SOURCE.replace(DECLARATION, f"@task(assets={[A]!r})"),
        "three-assets": SOURCE.replace(
            DECLARATION, f"@task(assets={[A, B, 'ns:c']!r})"
        ),
        "extra-task": SOURCE + seed,
        "control-edge": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', after=["seed"])'
        )
        + seed,
        "input-edge": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', inputs={"value": "seed"})'
        ).replace("def producer():", "def producer(value):")
        + seed,
        "retry": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', retry={"delay_ms": 1})'
        ),
        "subsettable": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ", subsettable=True)"
        ).replace("def producer():", "def producer(requested_asset):"),
    }.items():
        cwd, source, db, cas = case(label, mixed, fixture=fixture)
        before = snapshot(db) if pg else None
        preview = (
            [flow, "materialize", source, "--dry-run", "--asset", A]
            if label == "subsettable"
            else [flow, "plan", source]
        )
        command(f"static plan {label}", preview, cwd, env)
        for argv in (
            cli(source, db, cas),
            sdk_run(source, db, artifact_root=str(cas), empty_asset=A),
        ):
            require(
                not invoke(f"unsupported {label}", argv, cwd, db, code=2),
                "unsupported plan emitted a report",
            )
            untouched(cwd, source, cas, db, before)

    # Do not reinterpret None, the standalone marker, or an ordinary byte batch.
    # `rflow run` records the declared assets on the execution engine, so a
    # two-asset task returning None fails there and records neither asset.
    cwd, source, db, _ = case("ordinary-none", "return None")
    report = json.loads(
        invoke("ordinary None", [flow, "run", source, *backend(db)], cwd, db, code=1)
    )
    failed = report["tasks"]["producer"]
    require(
        report["route"] == "engine" and failed["state"] == "failed"
        and failed["failure_class"] == "output_codec"
        and "returns its asset keys" in failed["failure_message"]
        and not failed.get("materializations"),
        f"ordinary None was not refused as a missing asset result: {failed}",
    )
    require(
        json.loads(inspect(db, A, code=1))["materialization"] is None,
        "ordinary None produced asset evidence",
    )
    check_effects(cwd, {"producer": 1})
    cwd, source, db, cas = case(
        "standalone-empty",
        "return COMPLETED_EMPTY",
        fixture=SOURCE.replace(DECLARATION, f"@task(assets={[A]!r})"),
    )
    legacy = json.loads(
        invoke(
            "standalone empty",
            [flow, "materialize", source, *backend(db), "--completed-empty"],
            cwd,
            db,
        )
    )
    require(
        set(legacy) == {"version", "task", "asset", "status", "completed_empty"}
        and legacy["status"] == "succeeded"
        and legacy["completed_empty"].keys() == {"commit"}
        and not list(cas.iterdir())
        and json.loads(inspect(db, A)) == legacy,
        "standalone empty did not retain its distinct contract",
    )
    check_effects(cwd, {"producer": 1})
    cwd, source, db, cas = case("ordinary-bytes", f"return {{{A!r}: b'', {B!r}: b'x'}}")
    legacy = json.loads(
        invoke(
            "ordinary batch",
            [flow, "materialize", source, *backend(db), "--artifact-root", cas],
            cwd,
            db,
        )
    )
    require(
        set(legacy) == {"version", "task", "asset", "status", "materializations"}
        and legacy["status"] == "succeeded"
        and legacy["materializations"].keys() == set(KEYS)
        and legacy["materializations"][A]["artifact"]["byte_count"] == "0"
        and len(list(cas.glob("*/blob-*"))) == 2
        and json.loads(inspect(db, B)) == {**legacy, "asset": B},
        "ordinary byte batch did not retain both materializations",
    )
    check_effects(cwd, {"producer": 1})


def main():
    return run_installed(
        check_journey, __doc__, "ordinary mixed materialization", "rf-mixed-"
    )


if __name__ == "__main__":
    raise SystemExit(main())
