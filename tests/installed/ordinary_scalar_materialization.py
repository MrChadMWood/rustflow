"""Verify installed scalar-input materialization on SQLite or socket-only PG16."""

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

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart, receipts
from ordinary_materialization_dag import check_producer, check_receipts
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

INPUT = 'inputs={"sample": "z_prepare"}'
MIDDLE = '@task(after=["producer"])\ndef middle():'
LEAF = '@task(after=["middle"])\ndef leaf():'
PENDING = {"version": 1, "task": "producer", "asset": "ns:a", "status": "pending"}
FOLLOWERS = {"middle": False, "leaf": None}


def write_postgres_reader(cwd, pg, db):
    # This trusted fixture gets a disposable, independent read-only session,
    # not the engine DSN or any credentials.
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
    (cwd / "postgres-reader.json").write_text(json.dumps(reader), encoding="utf-8")


def check_native(db, followers, code, pg):
    success = code == 0
    edges = {"z_prepare": [], "producer": ["z_prepare"]}
    edges.update(
        {name: ["producer" if name == "middle" else "middle"] for name in followers}
    )
    terminal = dict.fromkeys(edges, "succeeded") if success else {}
    if code == 1:
        terminal["z_prepare"] = "failed"
    producer = check_receipts(db, terminal, "z_prepare" if code == 2 else None, pg)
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
        # A rolled-back nextval would still mark the fresh sequence as called.
        generation = rows(
            "SELECT json_build_array(last_value, is_called) "
            "FROM flow_native_v1.write_reservation_generation_seq"
        )
        require(generation == [[1, success]], "unexpected write generation allocation")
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
    require(
        len(invocations) == len(edges)
        and {
            task: (parents, scopes, epoch)
            for task, parents, scopes, epoch in invocations
        }
        == {
            task: (
                parents,
                int(task == "producer"),
                int(success or task == "z_prepare"),
            )
            for task, parents in edges.items()
        },
        "wrong submitted graph, output scope or attempt epoch",
    )
    require(
        reservations == ([["producer", 1, 1]] if success else []),
        "unexpected write reservation or missing producer release",
    )
    return producer


def check_graph(stdout, values, terminal):
    report = json.loads(stdout)
    require(
        report.keys() == {"version", "producer", "downstream"}
        and type(report["version"]) is int
        and report["version"] == 1,
        "wrong graph report envelope",
    )
    rows = report["downstream"]
    require(rows.keys() == values.keys(), "wrong set of ordinary tasks in report")
    for name, value in values.items():
        row = rows[name]
        status = terminal.get(name, "blocked")
        if status == "succeeded":
            require(
                row == {"status": status, "value": value}
                and type(row["value"]) is type(value),
                f"{name}: lost scalar in graph report",
            )
        else:
            require(row == {"status": status}, f"{name}: wrong incomplete graph status")
    return report["producer"]


def journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", driver]
    text = (FIXTURES / "scalar_materialization.py").read_text(encoding="utf-8")
    short = text[: text.index(MIDDLE)]
    one_follower = text[: text.index(LEAF)]

    def case(label, source_text):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        source.write_text(source_text, encoding="utf-8")
        cas.mkdir(mode=0o700)
        if pg:
            db = "scalar_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
        return cwd, source, db, cas

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def materialize(route, source, db, cas):
        if route == "sdk":
            return [*sdk, "materialize", source, "--postgres" if pg else db, cas]
        return [flow, "materialize", source, *backend(db), "--artifact-root", cas]

    def inspect(route, db, asset):
        if route == "sdk":
            return [*sdk, "inspect-materialization", asset, "--postgres" if pg else db]
        return [flow, "inspect-materialization", asset, *backend(db)]

    def invoke(label, argv, db, cwd, *, code=0):
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    cases = (
        ("none", None, short, (), 0),
        ("false", False, one_follower, ("middle",), 0),
        ("i64-min", -(2**63), text, tuple(FOLLOWERS), 0),
        ("i64-max", 2**63 - 1, text, tuple(FOLLOWERS), 0),
        ("failed-root", "raise", text, tuple(FOLLOWERS), 1),
        ("lost-root", "lose", text, tuple(FOLLOWERS), 2),
    )
    for route in ("cli", "sdk"):
        for name, value, source_text, followers, code in cases:
            label = f"{route}-{name}"
            cwd, source, db, cas = case(label, source_text)
            (cwd / "seed.json").write_text(json.dumps(value), encoding="ascii")
            if pg:
                write_postgres_reader(cwd, pg, db)
            stdout = invoke(
                label, materialize(route, source, db, cas), db, cwd, code=code
            )
            receipt = check_native(db, followers, code, pg)
            values = {
                "z_prepare": value,
                **{name: FOLLOWERS[name] for name in followers},
            }
            effects = dict.fromkeys(("z_prepare", "root_checked"), 1)
            payload = b""
            if code == 0:
                effects.update(dict.fromkeys(("producer", *followers), 1))
                [root_commit] = [
                    commit
                    for task, commit, _, _, _ in receipts(db, pg)
                    if task == "z_prepare"
                ]
                payload = json.dumps([root_commit, type(value).__name__, value]).encode(
                    "ascii"
                )
            check_effects(cwd, effects)
            if code == 2:
                require(
                    not stdout, f"{label}: root loss returned an authoritative report"
                )
                producer = PENDING
            else:
                terminal = (
                    dict.fromkeys(values, "succeeded")
                    if code == 0
                    else {"z_prepare": "failed"}
                )
                producer = check_graph(stdout, values, terminal)
            check_producer(
                producer,
                cas,
                {"ns:a": payload},
                "succeeded" if code == 0 else "pending",
                receipt,
            )

            # Inspection must reopen the same evidence with neither code nor CAS available.
            before = snapshot(db)
            imports = (cwd / "source-imports").read_bytes()
            require(imports, f"{label}: import probe did not observe execution")
            source.unlink()
            cas.rename(cwd / "offline-cas")
            if pg:
                # Crash/reopen once per outcome class; other cases still use
                # fresh inspection processes with source and CAS unavailable.
                if route == "cli" and (name == "false" or code != 0):
                    pg.crash_and_reopen()
                    reopened = snapshot(db)
                    if code == 0:
                        check_postgres_restart(before, reopened)
                    else:
                        # An unused reservation sequence must stay unchanged.
                        require(
                            reopened == before, f"{label}: crash changed durable state"
                        )
                    before = reopened
                pg.sql(
                    "postgres",
                    f"ALTER DATABASE {db} SET default_transaction_read_only = on",
                )
                require(
                    pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                    f"{label}: read-only inspection precondition not met",
                )
            for reader in ("cli", "sdk"):
                persisted = invoke(label, inspect(reader, db, "ns:a"), db, operator)
                require(json.loads(persisted) == producer, f"{label}: changed evidence")
                require(
                    not invoke(
                        label, inspect(reader, db, "ns:missing"), db, operator, code=2
                    ),
                    f"{label}: returned evidence for an undeclared asset",
                )
            require(snapshot(db) == before, f"{label}: mutated DB")
            require(not cas.exists(), f"{label}: recreated CAS")
            require(
                (cwd / "source-imports").read_bytes() == imports,
                f"{label}: extra import",
            )
            check_effects(cwd, effects)

    other = "\n\n@task\ndef other():\n    mark('other')\n    return 1\n"
    unsupported = {
        "mixed-edges": short.replace(INPUT, f'{INPUT}, after=["z_prepare"]'),
        "nonroot-input": short.replace(
            "@task\ndef z_prepare", '@task(after=["other"])\ndef z_prepare'
        )
        + other,
        "unrelated-root": short + other,
        "bypass": text.replace(MIDDLE, '@task(after=["z_prepare"])\ndef middle():'),
        "follower-data-edge": text.replace(
            MIDDLE, '@task(inputs={"ignored": "producer"})\ndef middle(ignored):'
        ),
        "second-producer": text.replace(
            MIDDLE, '@task(after=["producer"], assets=["ns:b"])\ndef middle():'
        ),
        "root-retry": short.replace(
            "@task\ndef z_prepare", '@task(retry={"delay_ms": 1})\ndef z_prepare'
        ),
        "three-followers": text + other.replace("@task\n", '@task(after=["leaf"])\n'),
    }
    if pg:
        unsupported["two-inputs"] = (short + other).replace(
            INPUT, 'inputs={"sample": "z_prepare", "extra": "other"}'
        ).replace("def producer(sample):", "def producer(sample, extra):")

    for label, variant in unsupported.items():
        cwd, source, db, cas = case(label, variant)
        before = snapshot(db) if pg else None
        invoke(f"plan {label}", [flow, "plan", source], db, cwd)
        for route in ("cli", "sdk"):
            attempt = f"{route}-{label}"
            require(
                not invoke(
                    attempt, materialize(route, source, db, cas), db, cwd, code=2
                ),
                f"{attempt}: refusal returned a report",
            )
            require(
                set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
                f"{attempt}: initialized state or executed source",
            )
            if pg:
                require(snapshot(db) == before, f"{attempt}: initialized PostgreSQL")
    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


def run_installed(check, description, title, prefix):
    parser = argparse.ArgumentParser(description=description)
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
        with tempfile.TemporaryDirectory(prefix=prefix) as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(
                    docker is not None, "Docker with a cached PG16 image is required"
                )
                pg = Journey(root, Path(docker).resolve())
                require(
                    len(os.fsencode(pg.socket / ".s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                flow, python = install(root, wheel, pg.env)
                with pg.server(args.image, persistent=True) as version:
                    backend = f"PostgreSQL {version}"
                    check(root, flow, python, pg.env, pg)
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
                flow, python = install(root, wheel, env)
                check(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(f"FAIL installed {title} ({backend}): {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed {title} ({backend}): {wheel}")
    return 0


def main():
    return run_installed(journey, __doc__, "scalar materialization", "rf-scalar-")


if __name__ == "__main__":
    raise SystemExit(main())
