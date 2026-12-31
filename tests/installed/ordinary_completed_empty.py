"""Verify installed completed-empty coverage on SQLite or socket-only PostgreSQL 16.4."""

import argparse
import hashlib
import json
import os
import select
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from time import sleep

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require
from ordinary_materialization import ASSET, check_postgres_restart, engine_rows, receipts
from ordinary_rerun import check_effects, install
from postgres_preview import DSN, Journey

DECLARATION = f'@task(assets=["{ASSET}"])'
SOURCE = '''\
"""Installed selected-rerun fixture: import probe 86d71120."""

import os
import sqlite3
from contextlib import closing
from pathlib import Path

from rflow.local import task, COMPLETED_EMPTY


@task(assets=["namespace:key"])
def producer():
    if Path("check-live-scope").exists():
        # Observe, never write, the native state before the body effect.
        with closing(sqlite3.connect("file:run.sqlite?mode=ro", uri=True)) as con:
            assert con.execute("SELECT released FROM write_reservation").fetchall() == [(0,)]
            assert con.execute("SELECT kind, slice FROM declared_write").fetchall() == [("asset", "")]
            assert not con.execute("SELECT commit_id FROM accepted").fetchall()
            assert not con.execute("SELECT commit_id FROM outcome_outbox").fetchall()
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"producer\\n")
        effect.flush()
        os.fsync(effect.fileno())
    return COMPLETED_EMPTY
'''

# Gate the child before its effect so the parent, not the body, can inspect
# the live PostgreSQL claim using the private administrative endpoint.
POSTGRES_SOURCE = (
    SOURCE[: SOURCE.index('    if Path("check-live-scope")')]
    + """\
    if Path("check-live-scope").exists():
        from time import sleep

        # Held until the test has checked, never for a fixed time;
        # os.getcwd() raises once the test removed its directory.
        Path("live-ready").touch()
        while not Path("live-checked").exists():
            os.getcwd()
            sleep(0.01)
"""
    + SOURCE[SOURCE.index('    with Path("producer.effect")') :]
)

SDK = """\
import json
import sys

from rflow.local import (
    LocalCommandError, LocalRunIncomplete, inspect_materialization, materialize,
)

verb, source_or_asset, db, *options = sys.argv[1:]
backend = {"postgres": True} if db == "--postgres" else {"db": db or None}
try:
    if verb == "materialize":
        result = materialize(source_or_asset, completed_empty=True, **backend,
                             **(json.loads(options[0]) if options else {}))
    else:
        assert verb == "inspect"
        result = inspect_materialization(source_or_asset, **backend)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(exc.returncode)
except ValueError as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
except LocalCommandError as exc:
    print(exc, file=sys.stderr)
    sys.exit(2 if not options else 3)  # Invalid SDK options must refuse before native.
print(json.dumps(result))
"""


def content_id(domain, payload):
    # All identity strings in this fixture are ASCII. Thus sorting by the
    # native UTF-16 order is equivalent to sorting Python strings.
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    name = domain.encode()
    framed = b"localflow\0\0\1" + len(name).to_bytes(2, "big") + name
    return (
        f"{domain}:sha256:"
        + hashlib.sha256(framed + len(body).to_bytes(8, "big") + body).hexdigest()
    )


def report_shape(report, status):
    expected = {"version": 1, "task": "producer", "asset": ASSET, "status": status}
    commit = None
    if status == "succeeded":
        evidence = report["completed_empty"]
        require(evidence.keys() == {"commit"}, "wrong completed-empty evidence fields")
        commit = evidence["commit"]
        require(isinstance(commit, str) and commit, "missing accepted commit identity")
        expected["completed_empty"] = {"commit": commit}
    require(report == expected and type(report["version"]) is int, "wrong empty report")
    return commit


def check_slot(outputs, revision):
    namespace, path = ASSET.split(":")
    key = content_id("asset_key", {"namespace": namespace, "path": path.split("/")})
    coordinate = content_id(
        "asset_coordinate",
        {
            "asset_key_id": key,
            "scope": {
                "name": ["local_preview"],
                "account_scope": "local",
                "resource_scope": "preview",
            },
            "partition": None,
        },
    )
    binding = content_id(
        "asset_binding",
        {
            "preview": "local-materialization-v1",
            "coordinate": coordinate,
            "revision": revision,
            "task": "producer",
        },
    )
    [slot] = json.loads(outputs)
    require(
        slot == {"asset": key, "coordinate": coordinate, "binding": binding},
        "wrong required asset or unpartitioned coordinate",
    )
    return slot


def check_bundle(bundle, workspace, slot):
    require(
        json.loads(bundle)
        == {
            "format": "result-bundle-v1",
            "workspace": workspace,
            "status": "SUCCEEDED",
            "returned": None,
            "outputs": [
                {
                    "kind": "completed_empty",
                    "coordinate": slot["coordinate"],
                    "binding": slot["binding"],
                }
            ],
            "checks": [],
        },
        "receipt did not accept exactly completed-empty coverage",
    )


def check_native(db, status, commit):
    """Read only: join the reported commit and coverage to the exact write scope."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        [(run, revision, task, epoch, count, outputs)] = con.execute(
            "SELECT run, revision, task, epoch, scope_count, required_outputs FROM invocation"
        )
        identity = (run, revision, task, epoch)
        require(task == "producer" and epoch == count == 1, "wrong scoped invocation")
        slot = check_slot(outputs, revision)
        require(
            con.execute(
                "SELECT run, revision, task, kind, name, slice FROM declared_write"
            ).fetchall()
            == [(*identity[:3], "asset", slot["asset"], "")],
            "wrong declared write scope",
        )
        require(
            con.execute(
                "SELECT run, revision, task, epoch, generation, released FROM write_reservation"
            ).fetchall()
            == [(*identity, 1, int(status == "succeeded"))],
            "wrong reserved scope or release state",
        )
        accepted = con.execute(
            "SELECT run, revision, task, epoch, commit_id, succeeded, bundle FROM accepted"
        ).fetchall()
        outbox = con.execute("SELECT commit_id, pending FROM outcome_outbox").fetchall()
        if status == "held":
            require(
                not accepted and not outbox, "worker loss created a terminal outcome"
            )
            return
        [(a_run, a_rev, a_task, a_epoch, stored_commit, succeeded, bundle)] = accepted
        require(
            (a_run, a_rev, a_task, a_epoch) == identity, "receipt for another attempt"
        )
        require(outbox == [(stored_commit, 1)], "missing exact pending outbox entry")
        if status == "failed":
            require(succeeded == 0 and bundle is None, "failure retained coverage")
            return
        [(workspace,)] = con.execute("SELECT namespace FROM deployment")
        require(succeeded == 1 and stored_commit == commit, "wrong accepted receipt")
        check_bundle(bundle, workspace, slot)


def check_postgres_rows(pg, db, status, commit=None):
    """Observe the exact claim and receipt from a separate SQL connection."""

    def rows(table, fields):
        result = pg.sql(
            db, f"SELECT json_build_array({fields}) FROM flow_native_v1.{table}"
        )
        return [tuple(json.loads(row)) for row in result.splitlines()]

    [(run, revision, task, epoch, count, outputs, state)] = rows(
        "invocation", "run, revision, task, epoch, scope_count, required_outputs, state"
    )
    identity = (run, revision, task, epoch)
    expected_state = status if status in ("active", "held") else "complete"
    require(
        run == "local-materialization-v1"
        and task == "producer"
        and epoch == count == 1
        and state == expected_state,
        f"wrong invocation for {status}",
    )
    slot = check_slot(outputs, revision)
    require(
        rows("declared_write", "run, revision, task, kind, name, slice")
        == [(*identity[:3], "asset", slot["asset"], "")],
        "wrong declared PostgreSQL write scope",
    )
    require(
        rows("write_reservation", "run, revision, task, epoch, generation, released")
        == [(*identity, 1, status == "succeeded")],
        "wrong PostgreSQL reservation or release state",
    )
    [
        (a_run, a_rev, a_task, a_epoch, attempt, worker, deadline, attempt_state, live)
    ] = rows(
        "attempt",
        "run, revision, task, epoch, id, worker, deadline_ms, state, "
        "deadline_ms > extract(epoch from clock_timestamp()) * 1000",
    )
    require(
        (a_run, a_rev, a_task, a_epoch) == identity and attempt_state == expected_state,
        f"wrong exact attempt state for {status}",
    )
    accepted = rows(
        "acceptance",
        "run, revision, task, attempt, commit_id, succeeded, "
        "convert_from(bundle, 'UTF8'), bundled, captured, consumption",
    )
    outbox = rows("outcome_outbox", "commit_id, pending")
    if status in ("active", "held"):
        require(live, f"{status} check ran after the claim deadline")
        require(
            not accepted and not outbox, f"{status} claim acquired terminal evidence"
        )
    else:
        [
            (
                a_run,
                a_rev,
                a_task,
                accepted_attempt,
                stored,
                succeeded,
                bundle,
                bundled,
                captured,
                consumption,
            )
        ] = accepted
        require(
            (a_run, a_rev, a_task) == identity[:3]
            and accepted_attempt == attempt
            and stored == f"local:{attempt}"
            and not captured
            and consumption is None,
            "receipt did not identify the exact attempt or had unrelated evidence",
        )
        require(
            outbox == [(stored, True)], "missing exact pending PostgreSQL outbox entry"
        )
        if status == "failed":
            require(
                not succeeded and not bundled and bundle is None,
                "failure retained coverage",
            )
        else:
            [(workspace,)] = rows("deployment", "namespace")
            require(
                succeeded and bundled and stored == commit, "wrong PostgreSQL receipt"
            )
            check_bundle(bundle, workspace, slot)
    return (*identity, attempt, worker, deadline)


def observe_claim(invoke, label, argv, cwd, db, pg, code):
    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(invoke, label, argv, cwd, db=db, code=code)
        try:
            while not (cwd / "live-ready").exists():  # bounded by the command
                if running.done():
                    running.result()  # Preserve diagnostics if the command refused early.
                    raise AssertionError(
                        f"{label}: completed before exposing a live claim"
                    )
                sleep(0.01)
            require(
                not (cwd / "producer.effect").exists(), "effect preceded observation"
            )
            claim = check_postgres_rows(pg, db, "active")
        finally:
            (cwd / "live-checked").touch()
        return running.result(), claim


def check_postgres_preflight(pg, db, cwd, source, cas, python, sdk, flow, empty):
    def untouched():
        require(pg.snapshot(db) == empty, "preflight initialized PostgreSQL state")
        require(
            set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
            "preflight imported source or wrote files",
        )

    def refuse_settings(label, env):
        for route in (
            [flow, "materialize", source, "--postgres", "--completed-empty"],
            [*sdk, "materialize", source, "--postgres"],
            [flow, "inspect-materialization", ASSET, "--postgres"],
            [*sdk, "inspect", ASSET, "--postgres"],
        ):
            require(
                not pg.command(label, route, cwd=cwd, env=env, code=2),
                f"{label}: unexpected report",
            )
            untouched()

    refuse_settings("missing PostgreSQL setting", pg.env)
    env = pg.flow_env(db)
    refuse_settings("malformed PostgreSQL setting", {**env, DSN: env[DSN] + " user='"})
    # Even a reachable loopback port is not a trusted Unix-socket route.
    with socket.socket() as trap:
        trap.bind(("127.0.0.1", 0))
        trap.listen()
        refuse_settings(
            "TCP route",
            pg.flow_env(db, address=f"host=127.0.0.1 port={trap.getsockname()[1]}"),
        )
        require(not select.select([trap], [], [], 0)[0], "refused TCP route connected")

    # Bypass the public planner to exercise native validation on a valid
    # endpoint. Reuse the installed module path, not a source-tree binary.
    module = pg.command(
        "locate installed engine",
        [python, "-I", "-c", "from rflow import local; print(local.__file__)"],
    ).strip()
    native = Path(module).with_name("_bin") / "flow-local"
    require(native.is_file(), "installed native engine not found")
    task = {"name": "producer", "inputs": {}, "assets": [ASSET]}
    plan = {
        "version": 1,
        "source": source.read_text(encoding="utf-8"),
        "tasks": [task],
        "completed_empty": True,
    }
    for label, wire in {
        "malformed JSON": "{",
        "wrong completion tag": json.dumps({**plan, "completed_empty": "true"}),
        "output batch": json.dumps(
            {**plan, "tasks": [{**task, "assets": [ASSET, "ns:b"]}]}
        ),
        "untrusted declaration": json.dumps(
            {**plan, "tasks": [{**task, "assets": ["namespace:other"]}]}
        ),
        "artifact route": json.dumps({**plan, "artifacts": True}),
        "selected route": json.dumps({**plan, "requested_asset": ASSET}),
    }.items():
        result = subprocess.run(
            [native, "materialize", "--postgres", "--python", python, "--workers", "1"],
            input=wire,
            text=True,
            capture_output=True,
            cwd=cwd,
            env=env,
            check=False,
        )
        require(
            not any(
                token in result.stdout or token in result.stderr
                for token in pg.sentinels
            ),
            f"{label}: native planner leaked a sentinel",
        )
        require(
            result.returncode == 2 and not result.stdout, f"native accepted {label}"
        )
        untouched()


def check_journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "empty_sdk.py"
    driver.write_text(SDK, encoding="utf-8")
    sdk = [python, "-I", driver]

    fixture = POSTGRES_SOURCE if pg else SOURCE

    def database(label, path):
        if pg:
            # Only literal test labels contribute to database names.
            db = "empty_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
            return db
        return path

    def case(label, text=fixture):
        cwd = root / label
        cwd.mkdir()
        source = cwd / "dag.py"
        source.write_text(text, encoding="utf-8")
        return cwd, source, database(label, cwd / "run.sqlite")

    def invoke(label, argv, cwd=operator, *, db=None, code=0):
        if pg:
            settings = pg.flow_env(db) if db else pg.env
            return pg.command(label, argv, cwd=cwd, env=settings, code=code)
        return command(label, argv, cwd, env, code=code)

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def sdk_backend(db):
        return "--postgres" if pg else db

    def empty_cli(source, db):
        return [flow, "local", "materialize", source, *backend(db), "--completed-empty"]

    def inspect_cli(db, asset=ASSET):
        return [flow, "inspect-materialization", asset, *backend(db)]

    def refused(label, argv, cwd=operator, *, db=None):
        require(
            not invoke(label, argv, cwd, db=db, code=2), f"{label}: unexpected report"
        )

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def read_only(db):
        if pg:
            pg.sql(
                "postgres",
                f"ALTER DATABASE {db} SET default_transaction_read_only = on",
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "not read-only",
            )
        else:
            db.chmod(0o400)

    missing = database("missing", operator / "missing.sqlite")
    if pg:
        empty = snapshot(missing)
        read_only(missing)
    refused("inspect uninitialized DB", inspect_cli(missing), db=missing)
    if pg:
        require(snapshot(missing) == empty, "inspection initialized an empty database")
    require(set(operator.iterdir()) == {driver}, "inspection created a missing DB")

    returns = {
        "cli": "return COMPLETED_EMPTY",
        "sdk": "return COMPLETED_EMPTY",
        "none": "return None",
        "zero-bytes": "return b''",
        "exception": 'raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")',
        "loss": "os._exit(23)",
    }
    retained = []
    for label, body in returns.items():
        cwd, source, db = case(label, fixture.replace("return COMPLETED_EMPTY", body))
        probe = cwd / "check-live-scope"
        if label in ("cli", "sdk"):
            probe.touch()
            status, code = "succeeded", 0
        elif label == "loss":
            status, code = "held", 2
        else:
            status, code = "failed", 1
        argv = (
            [*sdk, "materialize", source, sdk_backend(db)]
            if label in ("sdk", "none")
            else empty_cli(source, db)
        )
        if pg and (probe.exists() or label == "loss"):
            probe.touch(exist_ok=True)
            stdout, live = observe_claim(invoke, label, argv, cwd, db, pg, code)
        else:
            stdout = invoke(label, argv, cwd, db=db, code=code)
            live = None
        check_effects(cwd, {"producer": 1})
        if label == "loss":
            require(not stdout, "loss reported a completed execution")
            run_report = None
            if pg:
                # Check immediately, before even a reader could promote an expired claim.
                require(
                    check_postgres_rows(pg, db, "held") == live,
                    "loss changed claim identity",
                )
        else:
            run_report = json.loads(stdout)
        before = snapshot(db)
        report = json.loads(invoke(f"inspect {label}", inspect_cli(db), db=db))
        commit = report_shape(report, status)
        require(
            run_report is None or report == run_report, "execution/inspection mismatch"
        )
        if pg:
            if status != "held":
                terminal = check_postgres_rows(pg, db, status, commit)
                require(
                    live is None or terminal == live, "receipt replaced the live claim"
                )
        else:
            check_native(db, status, commit)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe the body module")

        refused(f"repeat {label}", argv, cwd, db=db)
        refused(f"resume {label}", [flow, "resume", source, *backend(db)], cwd, db=db)
        refused(f"recover {label}", [flow, "recovery-status", *backend(db)], db=db)
        require(snapshot(db) == before, "refusal changed durable state")
        source.unlink()
        retained.append((cwd, db, report, before, imports))

    if pg:
        pg.crash_and_reopen()

    for cwd, db, report, before, imports in retained:
        if pg:
            after = snapshot(db)
            check_postgres_restart(before, after)
            before = after
        read_only(db)
        for reader in (inspect_cli(db), [*sdk, "inspect", ASSET, sdk_backend(db)]):
            require(
                json.loads(invoke("source-free inspect", reader, db=db)) == report,
                "offline inspection changed retained evidence",
            )
        refused("unknown asset", inspect_cli(db, "namespace:unknown"), db=db)
        require(snapshot(db) == before, "inspection changed durable state")
        require(
            (cwd / "source-imports").read_bytes() == imports, "source was reimported"
        )
        check_effects(cwd, {"producer": 1})
        expected_files = {cwd / "source-imports", cwd / "producer.effect"}
        sqlite_sidecars = set()
        if not pg:
            expected_files.add(db)
            sqlite_sidecars = {
                db.with_suffix(".sqlite-wal"),
                db.with_suffix(".sqlite-shm"),
            }
        probe = cwd / "check-live-scope"
        if probe.exists():
            expected_files.add(probe)
            if pg:
                expected_files.update({cwd / "live-ready", cwd / "live-checked"})
        require(
            set(cwd.iterdir()) - sqlite_sidecars == expected_files,
            "unexpected artifact or other file in empty mode",
        )

    cwd, source, db = case("preflight")
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    expected_files = {source, cas}
    empty = snapshot(db) if pg else None
    mixed_db = cwd / "mixed.sqlite"
    for argv in (
        [
            flow,
            "local",
            "materialize",
            source,
            "--postgres",
            "--db",
            mixed_db,
            "--completed-empty",
        ],
        [*empty_cli(source, db), "--artifact-root", cas],
        [*empty_cli(source, db), "--asset", ASSET],
        [*empty_cli(source, db), "--asset", ASSET, "--asset", "namespace:other"],
        [*empty_cli(source, db), "--dry-run", "--asset", ASSET],
        [*empty_cli(source, db), "--workers", "2"],
        [*sdk, "materialize", source, mixed_db, '{"postgres":true}'],
        [
            *sdk,
            "materialize",
            source,
            sdk_backend(db),
            json.dumps({"artifact_root": str(cas)}),
        ],
        [*sdk, "materialize", source, sdk_backend(db), json.dumps({"asset": ASSET})],
    ):
        refused("unsupported empty-mode options", argv, cwd, db=db)
        require(
            set(cwd.iterdir()) == expected_files and not list(cas.iterdir()),
            "option refusal imported source or changed storage",
        )
    if pg:
        require(snapshot(db) == empty, "option refusal changed PostgreSQL state")
        check_postgres_preflight(pg, db, cwd, source, cas, python, sdk, flow, empty)
        pg.sql(db, "CREATE TABLE public.unrelated (value integer)")
        occupied = snapshot(db)
        refused("foreign database", empty_cli(source, db), cwd, db=db)
        require(
            snapshot(db) == occupied
            and set(cwd.iterdir()) == expected_files
            and not list(cas.iterdir()),
            "foreign database refusal had side effects",
        )

    seed = "\n\n@task\ndef seed():\n    return None\n"
    unsupported = {
        "no-asset": fixture.replace(DECLARATION, "@task"),
        "two-assets": fixture.replace(
            DECLARATION, f'@task(assets=["{ASSET}", "namespace:other"])'
        ),
        "extra-task": fixture + seed,
        "retry": fixture.replace(
            DECLARATION, DECLARATION[:-1] + ', retry={"delay_ms": 1})'
        ),
        "control-edge": fixture.replace(
            DECLARATION, DECLARATION[:-1] + ', after=["seed"])'
        )
        + seed,
        "input-edge": fixture.replace(
            DECLARATION, DECLARATION[:-1] + ', inputs={"value": "seed"})'
        ).replace("def producer():", "def producer(value):")
        + seed,
        "subsettable": fixture.replace(
            DECLARATION,
            f'@task(assets=["{ASSET}", "namespace:other"], subsettable=True)',
        ).replace("def producer():", "def producer(requested_asset):"),
    }
    for label, text in unsupported.items():
        cwd, source, db = case(label, text)
        preview = (
            [flow, "materialize", source, "--dry-run", "--asset", ASSET]
            if label == "subsettable"
            else [flow, "plan", source]
        )
        invoke(f"static plan {label}", preview, cwd)
        empty = snapshot(db) if pg else None
        refused(label, empty_cli(source, db), cwd, db=db)
        refused(
            f"SDK {label}", [*sdk, "materialize", source, sdk_backend(db)], cwd, db=db
        )
        if label == "subsettable":
            refused(
                "select a real subset",
                [*empty_cli(source, db), "--asset", ASSET],
                cwd,
                db=db,
            )
        if pg:
            require(snapshot(db) == empty, f"{label}: changed PostgreSQL state")
        require(set(cwd.iterdir()) == {source}, f"{label}: source or DB side effects")

    # Reuse the same explicit asset declaration: without this completion
    # contract None is an ordinary value, which `rflow run` records as the
    # asset on the execution engine, and zero bytes are materializable.
    cwd, source, db = case(
        "ordinary-null", fixture.replace("return COMPLETED_EMPTY", "return None")
    )
    tasks = check_report(
        invoke("ordinary None", [flow, "run", source, *backend(db)], cwd, db=db),
        {"producer": ("succeeded", NO_VALUE)},
    )
    recorded = tasks["producer"]["materializations"][ASSET]
    evidence = json.loads(invoke("ordinary None evidence", inspect_cli(db), db=db))
    require(
        recorded["coverage"] == "value" and evidence["route"] == "engine"
        and evidence["materialization"]["digest"] == recorded["digest"],
        f"the ordinary run did not record None as the asset: {evidence}",
    )
    # The engine store keeps the plan's source, so its rows are compared.
    before = engine_rows(db, pg)
    refused(
        "ordinary DB cannot acquire empty coverage", empty_cli(source, db), cwd, db=db
    )
    require(engine_rows(db, pg) == before, "occupied ordinary DB changed")
    check_effects(cwd, {"producer": 1})

    cwd, source, db = case(
        "materialized-zero-bytes",
        fixture.replace("return COMPLETED_EMPTY", "return b''"),
    )
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    report = json.loads(
        invoke(
            "materialize zero bytes",
            [flow, "materialize", source, *backend(db), "--artifact-root", cas],
            cwd,
            db=db,
        )
    )
    require(
        report.keys() == {"version", "task", "asset", "status", "materialization"}
        and report["status"] == "succeeded",
        "zero-byte artifact conflated with empty coverage",
    )
    ref = report["materialization"]["artifact"]
    digest = hashlib.sha256(b"").hexdigest()
    require(
        ref["blob_digest"] == f"sha256:{digest}"
        and ref["byte_count"] == "0"
        and (cas / ref["workspace_id"] / f"blob-{digest}").read_bytes() == b"",
        "materialized empty-byte artifact not retained",
    )
    [(_, _, succeeded, bundle, pending)] = receipts(db, pg)
    [output] = bundle["outputs"]
    require(
        succeeded == pending == 1
        and output["kind"] == "materialized"
        and output["artifact"] == ref,
        "zero bytes did not retain ordinary materialized coverage",
    )
    require(
        json.loads(invoke("inspect materialized bytes", inspect_cli(db), db=db))
        == report,
        "materialized evidence did not survive reopen",
    )
    check_effects(cwd, {"producer": 1})
    require(set(operator.iterdir()) == {driver}, "inspection created operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use a disposable PG16.4 server"
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    storage = "PostgreSQL 16.4" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-completed-empty-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            if args.postgres:
                docker = shutil.which("docker")
                require(
                    docker is not None,
                    "Docker with a cached PostgreSQL 16.4 image is required",
                )
                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                pg = Journey(root, Path(docker).resolve())
                flow, python = install(root, wheel, pg.env)
                with pg.server(args.image, persistent=True) as version:
                    require(version == "160004", "expected PostgreSQL 16.4")
                    check_journey(root, flow, python, pg.env, pg)
            else:
                flow, python = install(root, wheel, env)
                check_journey(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        ValueError,
    ) as exc:
        print(
            f"FAIL installed ordinary completed-empty ({storage}): {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed ordinary completed-empty ({storage}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
