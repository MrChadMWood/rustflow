"""Verify installed gated materialization on SQLite or socket-only PostgreSQL 16."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, check_report, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart
from ordinary_materialization_dag import PAYLOADS, check_producer, check_receipts
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

VALUES = {"z_prepare": False, "middle": None, "leaf": 42}
GATE = 'after=["z_prepare"]'
ASSETS = 'assets=["ns:d", "ns:b", "ns:c", "ns:a"]'


def check_graph_report(report, names, success):
    require(
        report.keys() == {"version", "producer", "downstream"}
        and type(report["version"]) is int
        and report["version"] == 1,
        "wrong graph report envelope",
    )
    downstream = report["downstream"]
    expected = {
        name: {"status": "succeeded", "value": VALUES[name]}
        if success
        else {"status": "failed" if name == "z_prepare" else "blocked"}
        for name in names
    }
    require(downstream == expected, "wrong prerequisite or descendant report")
    if success:
        for name in names:
            require(
                type(downstream[name]["value"]) is type(VALUES[name]),
                f"{name}: lost scalar type",
            )


def check_native(db, assets, names, mode, pg):
    success = mode in {"batch", "single"}
    terminal = dict.fromkeys((*names, "producer"), "succeeded") if success else {}
    if mode == "failure":
        terminal["z_prepare"] = "failed"
    receipt = check_receipts(db, terminal, "z_prepare" if mode == "loss" else None, pg)
    # A read-only oracle, never substitute SQL mutations for the public path.
    if pg:

        def rows(statement):
            return [json.loads(row) for row in pg.sql(db, statement).splitlines()]

        invocations = rows(
            "SELECT json_build_array(task, predecessors, scope_count, epoch) "
            "FROM flow_native_v1.invocation"
        )
        reservations = rows(
            "SELECT json_build_array(task, epoch, released::int) "
            "FROM flow_native_v1.write_reservation"
        )
        # Even a rolled-back nextval would mark this fresh sequence as called.
        generations = rows(
            "SELECT json_build_array(last_value, is_called) "
            "FROM flow_native_v1.write_reservation_generation_seq"
        )
        require(generations == [[1, success]], "unexpected write generation allocation")
    else:
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            invocations = [
                (task, json.loads(parents), scopes, epoch)
                for task, parents, scopes, epoch in con.execute(
                    "SELECT task, predecessors, scope_count, epoch FROM invocation"
                )
            ]
            reservations = [
                list(row)
                for row in con.execute(
                    "SELECT task, epoch, released FROM write_reservation"
                )
            ]
            require(
                con.execute("SELECT highwater FROM write_generation").fetchall()
                == [(int(success),)],
                "unexpected write generation allocation",
            )
    edges = {"z_prepare": [], "producer": ["z_prepare"]}
    if mode != "single":
        edges.update(middle=["producer"], leaf=["middle"])
    require(
        {task: (parents, scopes, epoch) for task, parents, scopes, epoch in invocations}
        == {
            name: (
                parents,
                len(assets) if name == "producer" else 0,
                int(name in terminal or name == "z_prepare"),
            )
            for name, parents in edges.items()
        }
        and len(invocations) == len(edges),
        "wrong submitted graph, scope cardinality or attempt epoch",
    )
    require(
        reservations == ([["producer", 1, 1]] if success else []),
        "wrong whole-batch reservation; unready producer must never reserve",
    )
    return receipt


def journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", driver]
    source_text = (FIXTURES / "gated_materialization.py").read_text(encoding="utf-8")
    middle = '@task(after=["producer"])\ndef middle():'
    short = source_text[: source_text.index(middle)].replace(ASSETS, 'assets=["ns:a"]')

    def case(label, text, mode=None):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = cwd / "dag.py", cwd / "run.sqlite", cwd / "cas"
        source.write_text(text, encoding="utf-8")
        cas.mkdir(mode=0o700)
        if mode is not None:
            (cwd / "mode").write_text(mode, encoding="ascii")
        if pg:
            db = "gated_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
            if mode is not None:
                reader = [
                    *map(str, pg.docker),
                    "exec",
                    pg.name,
                    "psql",
                    "-h",
                    "/run/rustflow",
                    "-U",
                    "postgres",
                    "-d",
                    db,
                    "-q1XAt",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-c",
                    "SET TRANSACTION READ ONLY",
                ]
                (cwd / "postgres-reader.json").write_text(
                    json.dumps(reader), encoding="utf-8"
                )
        return cwd, source, db, cas

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def materialize(source, db, cas, via_sdk):
        if via_sdk:
            return [*sdk, "materialize", source, "--postgres" if pg else db, cas]
        return [flow, "materialize", source, *backend(db), "--artifact-root", cas]

    def inspect(db, asset, via_sdk=False):
        if via_sdk:
            return [*sdk, "inspect-materialization", asset, "--postgres" if pg else db]
        return [flow, "inspect-materialization", asset, *backend(db)]

    def invoke(label, argv, db, cwd=operator, *, code=0):
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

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
                "read-only inspection precondition not met",
            )

    cwd, source, db, _ = case("ordinary", source_text, "ordinary")
    check_report(
        invoke("ordinary run", [flow, "run", source, *backend(db)], db, cwd),
        {
            name: ("succeeded", value)
            for name, value in {"producer": 7, **VALUES}.items()
        },
    )
    check_effects(cwd, dict.fromkeys(("producer", "gate_checked", *VALUES), 1))
    before = snapshot(db)
    enforce_read_only(db)
    require(
        not invoke("ordinary inspection", inspect(db, "ns:a"), db, code=2),
        "ordinary scalar run published materialization evidence",
    )
    require(
        snapshot(db) == before,
        "ordinary inspection changed DB",
    )

    for via_sdk in (False, True):
        route = "sdk" if via_sdk else "cli"
        for mode, code in (("batch", 0), ("single", 0), ("failure", 1), ("loss", 2)):
            label = f"{route}-{mode}"
            cwd, source, db, cas = case(
                label, short if mode == "single" else source_text, mode
            )
            names = ("z_prepare",) if mode == "single" else tuple(VALUES)
            assets = {"ns:a": PAYLOADS["ns:a"]} if mode == "single" else PAYLOADS
            success = code == 0
            stdout = invoke(
                label, materialize(source, db, cas, via_sdk), db, cwd, code=code
            )
            receipt = check_native(db, assets, names, mode, pg)
            effects = dict.fromkeys(("z_prepare", "gate_checked"), 1)
            if success:
                effects.update(dict.fromkeys(("producer", *names), 1))
            check_effects(cwd, effects)
            if mode == "loss":
                require(
                    not stdout, "prerequisite loss returned an authoritative report"
                )
                producer = {
                    "version": 1,
                    "task": "producer",
                    "asset": "ns:a",
                    "status": "pending",
                }
            else:
                report = json.loads(stdout)
                check_graph_report(report, names, success)
                producer = report["producer"]
            check_producer(
                producer, cas, assets, "succeeded" if success else "pending", receipt
            )

            before = snapshot(db)
            imports = (cwd / "source-imports").read_bytes()
            require(imports, "import probe did not observe execution")
            if mode == "loss" and not via_sdk:
                for verb, args in (
                    ("resume", [source, "--artifact-root", cas]),
                    ("recovery-status", []),
                ):
                    require(
                        not invoke(
                            verb, [flow, verb, *args, *backend(db)], db, cwd, code=2
                        ),
                        f"{verb}: accepted an excluded materialization lifecycle",
                    )
                other_cas = cwd / "unused-cas"
                other_cas.mkdir(mode=0o700)
                require(
                    not invoke(
                        "no rerun",
                        materialize(source, db, other_cas, via_sdk),
                        db,
                        cwd,
                        code=2,
                    ),
                    "materialize retried an occupied graph",
                )
                require(
                    not list(other_cas.iterdir()), "refusal initialized a second CAS"
                )
                require(snapshot(db) == before, "excluded lifecycle changed DB")
            if pg and mode == "single" and not via_sdk:
                for verb, args in (
                    ("resume-linked", []),
                    ("rerun", ["--task", "producer", "--dry-run"]),
                ):
                    require(
                        not invoke(
                            verb,
                            [
                                flow,
                                verb,
                                source,
                                *backend(db),
                                "--artifact-root",
                                cas,
                                *args,
                            ],
                            db,
                            cwd,
                            code=2,
                        ),
                        f"{verb}: accepted an excluded materialization lifecycle",
                    )

                # The accepted bytes and correct original CAS are available,
                # but the original slot is missing. Refusal must not be an
                # artifact collision or a missing/corrupt backup.
                [blob] = cas.glob("*/blob-*")
                backup = cwd / "exact-asset.bin"
                blob.rename(backup)
                require(
                    not invoke(
                        "artifact-restore",
                        [
                            flow,
                            "artifact-restore",
                            "producer",
                            backup,
                            *backend(db),
                            "--artifact-root",
                            cas,
                        ],
                        db,
                        cwd,
                        code=2,
                    ),
                    "artifact-restore accepted required materialization",
                )
                require(not list(cas.glob("*/blob-*")), "refused restore wrote a blob")
                backup.rename(blob)
                check_producer(producer, cas, assets, "succeeded", receipt)
                require(snapshot(db) == before, "excluded lifecycle changed DB")
            source.unlink()
            cas.rename(cwd / "offline-cas")
            if pg and not via_sdk and mode != "single":
                pg.crash_and_reopen()
                after = snapshot(db)
                if success:
                    check_postgres_restart(before, after)
                else:
                    # No allocation means no prelogged sequence values to skip.
                    require(after == before, f"{label}: crash changed durable state")
                before = after
            enforce_read_only(db)
            for key in assets:
                for reader in (False, True):
                    persisted = json.loads(invoke(label, inspect(db, key, reader), db))
                    require(
                        persisted == {**producer, "asset": key},
                        f"{label}/{key}: changed evidence",
                    )
            require(
                not invoke(label, inspect(db, "ns:unknown"), db, code=2),
                f"{label}: undeclared key got evidence",
            )
            require(snapshot(db) == before, f"{label}: changed DB")
            require(not cas.exists(), f"{label}: inspection recreated CAS")
            require(
                (cwd / "source-imports").read_bytes() == imports,
                f"{label}: extra import",
            )
            check_effects(cwd, effects)

    other = '\n\n@task\ndef other():\n    mark("other")\n    return 1\n'
    unsupported = {
        "extra-root": short + other,
        "multiple-prerequisites": short.replace(GATE, 'after=["z_prepare", "other"]')
        + other,
        "bypass": source_text.replace(middle, f"@task({GATE})\ndef middle():"),
        "indirect-prerequisite": short.replace(GATE, 'after=["other"]')
        + other.replace("@task\n", f"@task({GATE})\n"),
        "two-producers": source_text.replace(
            middle, '@task(after=["producer"], assets=["ns:e"])\ndef middle():'
        ),
        "mixed-gate-edge": short.replace(
            GATE, f'{GATE}, inputs={{"value": "z_prepare"}}'
        ).replace("def producer():", "def producer(value):"),
        "descendant-data-edge": source_text.replace(
            middle, '@task(inputs={"value": "producer"})\ndef middle(value):'
        ),
        "retry": short.replace(
            "@task\ndef z_prepare", '@task(retry={"delay_ms": 1})\ndef z_prepare'
        ),
        "five-tasks": source_text + other.replace("@task\n", '@task(after=["leaf"])\n'),
        "five-assets": source_text.replace('"ns:d",', '"ns:e", "ns:d",', 1),
    }
    for label, variant in unsupported.items():
        cwd, source, db, cas = case(label, variant)
        before = snapshot(db) if pg else None
        invoke(f"plan {label}", [flow, "plan", source], db, cwd)
        for via_sdk in (False, True):
            require(
                not invoke(
                    label, materialize(source, db, cas, via_sdk), db, cwd, code=2
                ),
                f"{label}: refusal returned a report",
            )
            require(
                set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
                f"{label}: refusal initialized state or executed source",
            )
            if pg:
                require(
                    snapshot(db) == before, f"{label}: refusal initialized PostgreSQL"
                )

    require(set(operator.iterdir()) == {driver}, "inspection created operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use socket-only PG16")
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL 16" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-gated-") as temp:
            root = Path(temp).resolve()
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
                    journey(root, flow, python, pg.env, pg)
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
                flow, python = install(root, wheel, env)
                journey(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(
            f"FAIL installed gated materialization ({backend}): {exc}", file=sys.stderr
        )
        return 1
    print(f"PASS installed gated materialization ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
