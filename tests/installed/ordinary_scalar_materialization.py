"""Verify installed SQLite materialization with one committed scalar input."""

import argparse
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_materialization import receipts
from ordinary_materialization_dag import check_producer, check_receipts
from ordinary_rerun import check_effects, install

ASSETS = 'assets=["ns:a"]'
INPUT = 'inputs={"sample": "z_prepare"}'
MIDDLE = '@task(after=["producer"])\ndef middle():'
LEAF = '@task(after=["middle"])\ndef leaf():'
PENDING = {"version": 1, "task": "producer", "asset": "ns:a", "status": "pending"}
FOLLOWERS = {"middle": False, "leaf": None}


def check_native(db, followers, code):
    success = code == 0
    edges = {"z_prepare": [], "producer": ["z_prepare"]}
    edges.update(
        {name: ["producer" if name == "middle" else "middle"] for name in followers}
    )
    terminal = dict.fromkeys(edges, "succeeded") if success else {}
    if code == 1:
        terminal["z_prepare"] = "failed"
    producer = check_receipts(db, terminal, "z_prepare" if code == 2 else None, None)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        rows = con.execute(
            "SELECT task, predecessors, scope_count, epoch FROM invocation"
        ).fetchall()
        require(
            len(rows) == len(edges)
            and {
                task: (json.loads(parents), scopes, epoch)
                for task, parents, scopes, epoch in rows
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
            con.execute(
                "SELECT task, epoch, released FROM write_reservation"
            ).fetchall()
            == ([("producer", 1, 1)] if success else []),
            "unexpected write reservation or missing producer release",
        )
        require(
            con.execute("SELECT highwater FROM write_generation").fetchall()
            == [(int(success),)],
            "unexpected write generation allocation",
        )
    return producer


def check_graph(stdout, values, code):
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
        if code == 0:
            require(
                row == {"status": "succeeded", "value": value}
                and type(row["value"]) is type(value),
                f"{name}: lost scalar in graph report",
            )
        else:
            require(
                row == {"status": "failed" if name == "z_prepare" else "blocked"},
                f"{name}: wrong incomplete graph status",
            )
    return report["producer"]


def journey(root, flow, python, env):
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
        return cwd, source, db, cas

    def materialize(route, source, db, cas):
        if route == "sdk":
            return [*sdk, "materialize", source, db, cas]
        backend = ["--postgres"] if db == "--postgres" else ["--db", db]
        return [flow, "materialize", source, *backend, "--artifact-root", cas]

    def inspect(route, db, asset):
        if route == "sdk":
            return [*sdk, "inspect-materialization", asset, db]
        return [flow, "inspect-materialization", asset, "--db", db]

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
            stdout = command(
                label, materialize(route, source, db, cas), cwd, env, code=code
            )
            receipt = check_native(db, followers, code)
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
                    for task, commit, _, _, _ in receipts(db)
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
                producer = check_graph(stdout, values, code)
            check_producer(
                producer,
                cas,
                {"ns:a": payload},
                "succeeded" if code == 0 else "pending",
                receipt,
            )

            # Inspection must reopen the same evidence with neither code nor CAS available.
            before = db_snapshot(db, ignore_empty_wal=True)
            imports = (cwd / "source-imports").read_bytes()
            require(imports, f"{label}: import probe did not observe execution")
            source.unlink()
            cas.rename(cwd / "offline-cas")
            for reader in ("cli", "sdk"):
                persisted = command(label, inspect(reader, db, "ns:a"), operator, env)
                require(json.loads(persisted) == producer, f"{label}: changed evidence")
                require(
                    not command(
                        label, inspect(reader, db, "ns:missing"), operator, env, code=2
                    ),
                    f"{label}: returned evidence for an undeclared asset",
                )
            require(
                db_snapshot(db, ignore_empty_wal=True) == before, f"{label}: mutated DB"
            )
            require(not cas.exists(), f"{label}: recreated CAS")
            require(
                (cwd / "source-imports").read_bytes() == imports,
                f"{label}: extra import",
            )
            check_effects(cwd, effects)

    other = "\n\n@task\ndef other():\n    mark('other')\n    return 1\n"
    unsupported = {
        "multiple-assets": short.replace(ASSETS, 'assets=["ns:a", "ns:b"]'),
        "two-inputs": (short + other)
        .replace(INPUT, 'inputs={"sample": "z_prepare", "extra": "other"}')
        .replace("def producer(sample):", "def producer(sample, extra):"),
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

    def check_refused(label, variant, postgres_env=None):
        cwd, source, db, cas = case(label, variant)
        command(f"plan {label}", [flow, "plan", source], cwd, env)
        for route in ("cli", "sdk"):
            require(
                not command(
                    f"{route}-{label}",
                    materialize(
                        route, source, "--postgres" if postgres_env else db, cas
                    ),
                    cwd,
                    postgres_env or env,
                    code=2,
                ),
                f"{route}-{label}: refusal returned a report",
            )
            require(
                set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
                f"{route}-{label}: initialized state or executed source",
            )

    for label, variant in unsupported.items():
        check_refused(label, variant)

    # Use a valid local DSN with a private listening socket. Refusal must be
    # before opening a database connection, not a missing-DSN/server refusal.
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(str(root / ".s.PGSQL.5432"))
        server.listen()
        server.setblocking(False)
        host = str(root).replace("\\", "\\\\").replace("'", "\\'")
        pg_env = {
            **env,
            "RUSTFLOW_POSTGRES_DSN": f"host='{host}' dbname=preview user=preview",
        }
        check_refused("postgres", text, pg_env)
        try:
            client, _ = server.accept()
        except BlockingIOError:
            pass
        else:
            client.close()
            raise AssertionError(
                "scalar materialization attempted a PostgreSQL connection"
            )
    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-scalar-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / ".s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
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
        print(f"FAIL installed scalar materialization: {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed scalar materialization: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
