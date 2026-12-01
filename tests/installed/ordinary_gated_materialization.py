"""Verify gated materialization using an installed wheel and a fresh SQLite store."""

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

from local_preview import FIXTURES, ROOT, check_report, command, db_snapshot, require
from ordinary_materialization_dag import PAYLOADS, check_producer, check_receipts
from ordinary_rerun import check_effects, install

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


def check_native(db, assets, names, mode):
    success = mode in {"batch", "single"}
    terminal = dict.fromkeys((*names, "producer"), "succeeded") if success else {}
    if mode == "failure":
        terminal["z_prepare"] = "failed"
    receipt = check_receipts(
        db, terminal, "z_prepare" if mode == "loss" else None, None
    )
    # A read-only oracle, never substitute SQL mutations for the public path.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        edges = {"z_prepare": [], "producer": ["z_prepare"]}
        if mode != "single":
            edges.update(middle=["producer"], leaf=["middle"])
        rows = con.execute(
            "SELECT task, predecessors, scope_count, epoch FROM invocation"
        ).fetchall()
        require(
            {
                task: (json.loads(parents), scopes, epoch)
                for task, parents, scopes, epoch in rows
            }
            == {
                name: (
                    parents,
                    len(assets) if name == "producer" else 0,
                    int(name in terminal or name == "z_prepare"),
                )
                for name, parents in edges.items()
            }
            and len(rows) == len(edges),
            "wrong submitted graph, scope cardinality or attempt epoch",
        )
        reservations = con.execute(
            "SELECT task, epoch, released FROM write_reservation"
        ).fetchall()
        require(
            reservations == ([("producer", 1, 1)] if success else []),
            "wrong whole-batch reservation; unready producer must never reserve",
        )
        require(
            con.execute("SELECT highwater FROM write_generation").fetchall()
            == [(int(success),)],
            "unexpected write generation allocation",
        )
    return receipt


def postgres_preflight(root, cwd, flow, sdk, source, cas, env):
    # A syntactically valid socket-only PostgreSQL endpoint with no server.
    # The listening socket makes a premature connection observable without
    # invoking PostgreSQL, relying on an error message, or using the network.
    endpoint = root / ".s.PGSQL.5432"
    require(len(os.fsencode(endpoint)) < 108, "use a shorter TMPDIR for Unix sockets")
    host = str(root).replace("\\", "\\\\").replace("'", "\\'")
    pg_env = {
        **env,
        "RUSTFLOW_POSTGRES_DSN": f"host='{host}' user=local dbname=preflight",
    }
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(endpoint))
        listener.listen()
        listener.setblocking(False)
        for argv in (
            [flow, "materialize", source, "--postgres", "--artifact-root", cas],
            [*sdk, "materialize", source, "--postgres", cas],
        ):
            require(
                not command("PostgreSQL preflight", argv, cwd, pg_env, code=2),
                "PostgreSQL refusal returned a report",
            )
            try:
                peer, _ = listener.accept()
            except BlockingIOError:
                pass
            else:
                peer.close()
                raise AssertionError("gated graph reached PostgreSQL before refusal")
            require(
                set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
                "PostgreSQL preflight initialized local state or executed source",
            )


def journey(root, flow, python, env):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", driver]
    source_text = (FIXTURES / "gated_materialization.py").read_text(encoding="utf-8")
    middle = '@task(after=["producer"])\ndef middle():'
    short = source_text[: source_text.index(middle)].replace(ASSETS, 'assets=["ns:a"]')

    def case(label, text):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = cwd / "dag.py", cwd / "run.sqlite", cwd / "cas"
        source.write_text(text, encoding="utf-8")
        cas.mkdir(mode=0o700)
        return cwd, source, db, cas

    def materialize(source, db, cas, via_sdk):
        if via_sdk:
            return [*sdk, "materialize", source, db, cas]
        return [flow, "materialize", source, "--db", db, "--artifact-root", cas]

    def inspect(db, asset, via_sdk=False):
        if via_sdk:
            return [*sdk, "inspect-materialization", asset, db]
        return [flow, "inspect-materialization", asset, "--db", db]

    cwd, source, db, cas = case("ordinary", source_text)
    (cwd / "mode").write_text("ordinary", encoding="ascii")
    check_report(
        command("ordinary run", [flow, "run", source, "--db", db], cwd, env),
        {
            name: ("succeeded", value)
            for name, value in {"producer": 7, **VALUES}.items()
        },
    )
    check_effects(cwd, dict.fromkeys(("producer", "gate_checked", *VALUES), 1))
    before = db_snapshot(db, ignore_empty_wal=True)
    require(
        not command("ordinary inspection", inspect(db, "ns:a"), operator, env, code=2),
        "ordinary scalar run published materialization evidence",
    )
    require(
        db_snapshot(db, ignore_empty_wal=True) == before,
        "ordinary inspection changed DB",
    )

    for via_sdk in (False, True):
        route = "sdk" if via_sdk else "cli"
        for mode, code in (("batch", 0), ("single", 0), ("failure", 1), ("loss", 2)):
            label = f"{route}-{mode}"
            cwd, source, db, cas = case(
                label, short if mode == "single" else source_text
            )
            (cwd / "mode").write_text(mode, encoding="ascii")
            names = ("z_prepare",) if mode == "single" else tuple(VALUES)
            assets = {"ns:a": PAYLOADS["ns:a"]} if mode == "single" else PAYLOADS
            success = code == 0
            stdout = command(
                label, materialize(source, db, cas, via_sdk), cwd, env, code=code
            )
            receipt = check_native(db, assets, names, mode)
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

            before = db_snapshot(db, ignore_empty_wal=True)
            imports = (cwd / "source-imports").read_bytes()
            require(imports, "import probe did not observe execution")
            if mode == "loss" and not via_sdk:
                for verb, args in (
                    ("resume", [source, "--artifact-root", cas]),
                    ("recovery-status", []),
                ):
                    require(
                        not command(
                            verb, [flow, verb, *args, "--db", db], cwd, env, code=2
                        ),
                        f"{verb}: accepted an excluded materialization lifecycle",
                    )
                other_cas = cwd / "unused-cas"
                other_cas.mkdir(mode=0o700)
                require(
                    not command(
                        "no rerun",
                        materialize(source, db, other_cas, via_sdk),
                        cwd,
                        env,
                        code=2,
                    ),
                    "materialize retried an occupied graph",
                )
                require(
                    not list(other_cas.iterdir()), "refusal initialized a second CAS"
                )
            source.unlink()
            cas.rename(cwd / "offline-cas")
            for key in assets:
                for reader in (False, True):
                    persisted = json.loads(
                        command(label, inspect(db, key, reader), operator, env)
                    )
                    require(
                        persisted == {**producer, "asset": key},
                        f"{label}/{key}: changed evidence",
                    )
            require(
                not command(label, inspect(db, "ns:unknown"), operator, env, code=2),
                f"{label}: undeclared key got evidence",
            )
            require(
                db_snapshot(db, ignore_empty_wal=True) == before, f"{label}: changed DB"
            )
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
        "gate-data-edge": short.replace(GATE, 'inputs={"value": "z_prepare"}').replace(
            "def producer():", "def producer(value):"
        ),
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
        command(f"plan {label}", [flow, "plan", source], cwd, env)
        for via_sdk in (False, True):
            require(
                not command(
                    label, materialize(source, db, cas, via_sdk), cwd, env, code=2
                ),
                f"{label}: refusal returned a report",
            )
            require(
                set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
                f"{label}: refusal initialized state or executed source",
            )

    cwd, source, _, cas = case("postgres-preflight", source_text)
    postgres_preflight(root, cwd, flow, sdk, source, cas, env)
    require(set(operator.iterdir()) == {driver}, "inspection created operator files")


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
        with tempfile.TemporaryDirectory(prefix="rf-gated-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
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
        print(f"FAIL installed gated materialization: {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed gated materialization: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
