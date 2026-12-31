"""Verify installed ordinary materialization on SQLite or socket-only PostgreSQL 16."""

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

ASSET = "namespace:key"
PAYLOAD = bytes(range(256)) * 8  # Every octet, exactly at the 2048-byte limit.


def postgres_expected_failure(pg, label, argv, cwd, db):
    """Capture the original attempt's frontier only on the known no-report exit."""
    markers = {
        "cli-bytes-root": (
            "a_left.effect", "a_left_checked.effect", "z_right.effect",
            "z_right_checked.effect", "producer.effect", "follower.effect",
        ),
        "cli-mapping": ("requested-assets",),
    }[label]
    started = monotonic()
    try:
        return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=1)
    except AssertionError as error:
        if str(error).startswith(
            f"{label}: expected exit 1, got 2\nstdout: \n"
            "stderr: rflow: local engine exited with status 2; "
            "no usable materialization report; outcome unknown,"
        ):
            elapsed_ms = round((monotonic() - started) * 1000)
            # The same disposable DB is still online. Query only fixed fixture
            # task names, states, epochs and receipt/outbox/reservation flags.
            # Never log raw DB errors, IDs, result data, or marker contents.
            evidence = {"command_elapsed_ms": elapsed_ms, "db": "unavailable"}
            try:
                evidence["markers"] = {
                    name: (cwd / name).is_file() for name in ("source-imports", *markers)
                }
                evidence["db"] = json.loads(pg.admin(
                    db, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                    "-c", "BEGIN READ ONLY",
                    "-c", """
                    SELECT COALESCE(json_agg(json_build_object(
                        'task', i.task, 'epoch', i.epoch,
                        'invocation', i.state, 'attempt', t.state,
                        'accepted_success', a.succeeded, 'outbox_pending', o.pending,
                        'reservation_released', r.released
                    ) ORDER BY i.task), '[]'::json)
                    FROM flow_native_v1.invocation i
                    LEFT JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
                    LEFT JOIN flow_native_v1.acceptance a
                        ON (a.run, a.revision, a.task, a.attempt) =
                           (i.run, i.revision, i.task, t.id)
                    LEFT JOIN flow_native_v1.outcome_outbox o USING (commit_id)
                    LEFT JOIN flow_native_v1.write_reservation r
                        ON (r.run, r.revision, r.task, r.epoch) =
                           (i.run, i.revision, i.task, i.epoch)
                    WHERE i.task IN ('a_left', 'z_right', 'producer', 'follower')
                    """,
                ))
            except (AssertionError, OSError, ValueError):
                pass  # Keep the original assertion and unknown disposition.
            print(f"{label}: no-report evidence {json.dumps(evidence)}", file=sys.stderr)
        raise


def check_artifact(ref, cas):
    workspace = ref["workspace_id"]
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    require(
        isinstance(workspace, str)
        and re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and ref
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(PAYLOAD)),
        },
        "incorrect local artifact reference or raw data in report",
    )
    blob = cas / workspace / f"blob-{digest}"
    require(blob.read_bytes() == PAYLOAD, "CAS did not persist the exact bytes")
    require(list(cas.glob("*/blob-*")) == [blob], "unexpected CAS blobs")


def receipts(db, pg=None):
    # Supplement the public report with a read-only oracle over native acceptance.
    # Never synthesize claims or inject a failure into the installed database.
    if pg:
        rows = pg.sql(
            db,
            "SELECT json_build_array(a.task, a.commit_id, a.succeeded, "
            "COALESCE(convert_from(a.bundle, 'UTF8')::json, '{}'::json), o.pending) "
            "FROM flow_native_v1.acceptance a "
            "FULL JOIN flow_native_v1.outcome_outbox o USING (commit_id)",
        )
        return [tuple(json.loads(row)) for row in rows.splitlines()]
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return [
            (task, commit, succeeded, json.loads(bundle) if bundle else {}, pending)
            for task, commit, succeeded, bundle, pending in con.execute(
                "SELECT a.task, a.commit_id, a.succeeded, a.bundle, o.pending "
                "FROM accepted a LEFT JOIN outcome_outbox o USING (commit_id)"
            )
        ]


def engine_rows(db, pg=None):
    """The execution-engine store's run, attempt and acceptance row counts."""
    tables = ("run", "attempt", "acceptance")
    if pg:
        return [int(pg.sql(db, f"SELECT count(*) FROM flow_native_v2.{table}")) for table in tables]
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return [con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in tables]


def check_report(report, status, *, published=False):
    expected = {"version": 1, "task": "producer", "asset": ASSET, "status": status}
    fields = {key: value for key, value in report.items() if key != "materialization"}
    require(
        fields == expected and type(report["version"]) is int,
        "wrong materialization report",
    )
    require(("materialization" in report) == published, "incorrect publication status")


def check_postgres_restart(before, after):
    # WAL recovery may advance a sequence past values prelogged for allocation.
    # Its high-water mark may advance, but no durable row or schema may change.
    sequence = re.compile(
        r"SELECT pg_catalog\.setval\('flow_native_v1\.write_reservation_generation_seq', "
        r"([1-9][0-9]*), true\);"
    )

    def split(snapshot):
        matches = [
            (index, match)
            for index, line in enumerate(snapshot)
            if (match := sequence.fullmatch(line))
        ]
        require(len(matches) == 1, "expected exactly one used reservation sequence")
        index, match = matches[0]
        return snapshot[:index] + snapshot[index + 1 :], int(match[1])

    old_rows, old_generation = split(before)
    new_rows, new_generation = split(after)
    require(
        new_generation >= old_generation, "restart moved reservation sequence backward"
    )
    require(new_rows == old_rows, "PostgreSQL restart changed durable schema or rows")


def check_journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    sdk_driver = operator / "sdk.py"
    sdk_driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", sdk_driver]
    exact = (FIXTURES / "materialization.py").read_text(encoding="utf-8")

    def database(name, path):
        if pg:
            # Names come only from the literal case labels below.
            db = "materialization_" + name.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
            return db
        return path

    def case(name, text=exact):
        cwd = root / name
        cwd.mkdir()
        source, cas = cwd / "dag.py", cwd / "cas"
        source.write_text(text, encoding="utf-8")
        cas.mkdir(mode=0o700)
        return cwd, source, database(name, cwd / "run.sqlite"), cas

    def invoke(label, argv, db, cwd=operator, *, code=0):
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def materialize(source, db, cas, *, via_sdk=False):
        if via_sdk:
            return [*sdk, "materialize", source, "--postgres" if pg else db, cas]
        return [flow, "materialize", source, *backend(db), "--artifact-root", cas]

    def inspect(db, *, asset=ASSET, via_sdk=False):
        if via_sdk:
            return [*sdk, "inspect-materialization", asset, "--postgres" if pg else db]
        return [flow, "inspect-materialization", asset, *backend(db)]

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def enforce_read_only(db):
        if pg:
            pg.sql(
                "postgres",
                f"ALTER DATABASE {db} SET default_transaction_read_only = on",
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "not read-only",
            )

    def unchanged(db, before, label):
        require(snapshot(db) == before, f"{label}: changed durable DB")

    def no_evidence(db, *, asset=ASSET, via_sdk=False):
        out = invoke(
            "inspect absent evidence",
            inspect(db, asset=asset, via_sdk=via_sdk),
            db,
            code=2,
        )
        require(not out, "absent evidence reported a materialization")

    def refused(label, argv, db, cwd):
        require(not invoke(label, argv, db, cwd, code=2), f"{label}: unexpected report")

    # An empty PG database exists but has never had a RustFlow schema initialized.
    missing = database("missing", operator / "missing.sqlite")
    if pg:
        empty = snapshot(missing)
        enforce_read_only(missing)
    no_evidence(missing)
    if pg:
        no_evidence(missing, via_sdk=True)
        unchanged(missing, empty, "empty database inspection")
    require(
        set(operator.iterdir()) == {sdk_driver},
        "inspection of missing DB created files",
    )

    # The same declaration run by `rflow run` records its asset on the
    # execution engine: declaring an asset is what records it.
    cwd, source, db, cas = case("ordinary")
    ordinary = json.loads(
        invoke(
            "ordinary bytes run",
            [
                flow,
                "run",
                source,
                *backend(db),
                "--artifact-root",
                cas,
            ],
            db,
            cwd,
        )
    )
    row = ordinary["tasks"]["producer"]
    recorded = row.get("materializations", {}).get(ASSET, {})
    require(
        ordinary["route"] == "engine"
        and row["state"] == "succeeded"
        and recorded.get("coverage") == "value",
        f"the ordinary run did not record its declared asset: {row}",
    )
    engine_row = json.loads(invoke("engine evidence", inspect(db), db))
    require(
        engine_row["route"] == "engine"
        and engine_row["materialization"]["digest"] == recorded["digest"],
        f"inspect-materialization does not read the recorded asset: {engine_row}",
    )
    # The engine store keeps the plan's source, which spells the sentinel
    # literals, so this database is compared by its accepted rows instead.
    before = engine_rows(db, pg)
    imports = (cwd / "source-imports").read_bytes()
    require(imports, "import probe did not observe ordinary execution")
    new_root = cwd / "unused-cas"
    new_root.mkdir(mode=0o700)
    refused("occupied ordinary database", materialize(source, db, new_root), db, cwd)
    require(
        not list(new_root.iterdir()),
        "occupied ordinary database initialized artifact root",
    )
    require(engine_rows(db, pg) == before, "the refused materialize changed the engine store")
    require(
        (cwd / "source-imports").read_bytes() == imports,
        "ordinary refusal imported source",
    )
    check_effects(cwd, {"producer": 1})

    if pg:
        cwd, source, db, cas = case("foreign-table")
        pg.sql(db, "CREATE TABLE public.unrelated (value integer)")
        before = snapshot(db)
        refused("occupied non-RustFlow database", materialize(source, db, cas), db, cwd)
        require(
            not list(cas.iterdir()), "occupied non-RustFlow database initialized CAS"
        )
        require(set(cwd.iterdir()) == {source, cas}, "occupied refusal executed source")
        unchanged(db, before, "occupied non-RustFlow database")

    identities = []
    for name, via_sdk in (("explicit-cli", False), ("explicit-sdk", True)):
        cwd, source, db, cas = case(name)
        argv = materialize(source, db, cas, via_sdk=via_sdk)
        report = json.loads(invoke(name, argv, db, cwd))
        check_report(report, "succeeded", published=True)
        evidence = report["materialization"]
        require(
            evidence.keys() == {"id", "commit", "artifact"}, "wrong evidence fields"
        )
        check_artifact(evidence["artifact"], cas)
        [(task, commit, succeeded, bundle, pending)] = receipts(db, pg)
        require(
            task == "producer"
            and commit == evidence["commit"]
            and succeeded == 1
            and pending == 1,
            "report must identify the accepted native receipt and pending outbox entry",
        )
        [output] = bundle["outputs"]
        require(
            output["kind"] == "materialized"
            and output["artifact"] == evidence["artifact"],
            "receipt does not bind the reported artifact as materialized output",
        )
        identity = hashlib.sha256(
            f"rustflow/native-materialization/v1\0{bundle['workspace']}\0{commit}\0{output['coordinate']}".encode(
                "utf-8"
            )
        ).hexdigest()
        require(
            evidence["id"] == f"materialization:sha256:{identity}",
            "wrong materialization ID",
        )
        identities.append(evidence["id"])

        before = snapshot(db)
        no_evidence(db, asset="namespace:unknown", via_sdk=via_sdk)
        require(
            json.loads(invoke("inspect online evidence", inspect(db), db)) == report,
            "online report differs",
        )
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe source execution")
        refused(
            "ordinary resume on materialization database",
            [flow, "resume", source, *backend(db), "--artifact-root", cas],
            db,
            cwd,
        )
        refused(
            "ordinary recovery on materialization database",
            [flow, "recovery-status", *backend(db)],
            db,
            cwd,
        )
        unchanged(db, before, "unsupported ordinary continuation and restore")
        new_root = cwd / "unused-cas"
        new_root.mkdir(mode=0o700)
        refused(
            "occupied database",
            materialize(source, db, new_root, via_sdk=via_sdk),
            db,
            cwd,
        )
        require(
            not list(new_root.iterdir()), "occupied database initialized artifact root"
        )
        unchanged(db, before, "occupied refusal")
        check_artifact(evidence["artifact"], cas)
        check_effects(cwd, {"producer": 1})

        if pg and via_sdk:
            pg.crash_and_reopen()
            after = snapshot(db)
            check_postgres_restart(before, after)
            before = after
            check_artifact(evidence["artifact"], cas)

        # Both readers must retain exact accepted metadata without source or
        # available bytes. They are not artifact dereference or repair commands.
        source.unlink()
        cas.rename(cwd / "offline-cas")
        enforce_read_only(db)
        for read_sdk in (False, True):
            persisted = json.loads(
                invoke("source-free inspection", inspect(db, via_sdk=read_sdk), db)
            )
            require(persisted == report, "offline inspection changed accepted evidence")
            unchanged(db, before, "source-free inspection")
        require(not cas.exists(), "inspection recreated CAS")
        require(
            (cwd / "source-imports").read_bytes() == imports,
            "inspection/refusal imported source",
        )
        check_effects(cwd, {"producer": 1})
    require(
        len(set(identities)) == 2, "identical bytes collapsed two distinct publications"
    )
    require(
        set(operator.iterdir()) == {sdk_driver}, "inspection created operator files"
    )

    for mode, status, code in (
        ("wrong-type", "failed", 1),
        ("oversize", "failed", 1),
        ("exception", "failed", 1),
        ("loss", "held", 2),
    ):
        cwd, source, db, cas = case(mode)
        (cwd / mode).touch()
        argv = materialize(source, db, cas, via_sdk=mode == "wrong-type")
        stdout = invoke(mode, argv, db, cwd, code=code)
        if mode == "loss":
            require(not stdout, "lost execution returned a completion report")
        else:
            check_report(json.loads(stdout), status)
        check_effects(cwd, {"producer": 1})
        require(not list(cas.glob("*/blob-*")), f"{mode}: installed an unexpected blob")
        outcomes = receipts(db, pg)
        if mode == "loss":
            require(
                not outcomes,
                "uncertain execution accepted a terminal receipt or outbox entry",
            )
        else:
            [(task, _, succeeded, bundle, pending)] = outcomes
            require(
                task == "producer"
                and succeeded == 0
                and pending == 1
                and not bundle.get("outputs"),
                f"{mode}: wrong failure receipt/outbox or unexpected output evidence",
            )
        before = snapshot(db)
        source.unlink()
        cas.rename(cwd / "offline-cas")
        enforce_read_only(db)
        for via_sdk in (False, True):
            persisted = json.loads(
                invoke(f"inspect {mode}", inspect(db, via_sdk=via_sdk), db)
            )
            check_report(persisted, status)
            if mode != "loss":
                require(
                    persisted == json.loads(stdout),
                    f"{mode}: evidence changed across reopen",
                )
            unchanged(db, before, mode)
        require(not cas.exists(), f"{mode}: inspection recreated CAS")
        check_effects(cwd, {"producer": 1})

    declaration = f'@task(assets=["{ASSET}"])'
    upstream = '\n\n@task\ndef seed():\n    Path("seed.effect").touch()\n    return 3\n'

    def with_option(option):
        return exact.replace(declaration, declaration[:-1] + ", " + option + ")")

    unsupported = {
        "no-output": exact.replace(declaration, "@task"),
        "many-outputs": exact.replace(
            f'["{ASSET}"]', repr([ASSET, *(f"namespace:key{i}" for i in range(4))])
        ),
        "retry": with_option('retry={"delay_ms": 1}'),
        "multiple-tasks": exact + upstream,
        "two-prerequisites": with_option('after=["seed", "other"]')
        + upstream
        + '\n\n@task\ndef other():\n    Path("other.effect").touch()\n    return None\n',
        "mixed-input-and-control": with_option(
            'inputs={"arg": "seed"}, after=["seed"]'
        ).replace("def producer():", "def producer(arg):")
        + upstream,
    }
    def check_refusal(label, argv, cwd, source, db, cas):
        before = snapshot(db) if pg else None
        refused(label, argv, db, cwd)
        require(
            set(cwd.iterdir()) == {source, cas},
            f"{label}: created DB, imported or executed source",
        )
        require(not list(cas.iterdir()), f"{label}: initialized artifact root")
        if pg:
            unchanged(db, before, label)

    for label, source_text in unsupported.items():
        cwd, source, db, cas = case(label, source_text)
        # Verify these are real ordinary plans, not accidentally invalid sources.
        invoke(f"plan {label}", [flow, "plan", source], db, cwd)
        check_refusal(label, materialize(source, db, cas), cwd, source, db, cas)
    cwd, source, db, cas = case("relative-root")
    check_refusal(
        "relative artifact root",
        materialize(source, db, Path("cas")),
        cwd,
        source,
        db,
        cas,
    )
    if pg:
        check_refusal(
            "SDK relative artifact root",
            materialize(source, db, Path("cas"), via_sdk=True),
            cwd,
            source,
            db,
            cas,
        )
        cwd, source, db, cas = case("unsupported-options")
        for flags in (
            ["--db", cwd / "unwanted.sqlite"],
            ["--workers", "2"],
        ):
            check_refusal(
                f"unsupported option {flags[0]}",
                [*materialize(source, db, cas), *flags],
                cwd,
                source,
                db,
                cas,
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use disposable socket-only PG16"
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
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-materialize-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(
                    docker is not None,
                    "Docker with a cached PostgreSQL 16 image is required",
                )
                pg = Journey(root, Path(docker).resolve())
                require(
                    len(os.fsencode(pg.socket / ".s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                flow, python = install(root, wheel, pg.env)
                with pg.server(args.image, persistent=True) as version:
                    backend = f"PostgreSQL {version}"
                    check_journey(root, flow, python, pg.env, pg)
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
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
            f"FAIL installed ordinary materialization ({backend}): {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed ordinary materialization ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
