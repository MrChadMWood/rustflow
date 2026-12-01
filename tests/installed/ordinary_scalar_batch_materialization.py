"""Qualify installed scalar-input batch materialization on SQLite or local PG16."""

import json
import sqlite3
from contextlib import closing

from local_preview import FIXTURES, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart, receipts
from ordinary_materialization_dag import check_producer, check_receipts
from ordinary_multi_materialization import content_id, slots
from ordinary_rerun import check_effects
from ordinary_scalar_materialization import (
    FOLLOWERS,
    LEAF,
    MIDDLE,
    check_graph,
    run_installed,
    write_postgres_reader,
)

DECLARATION = '["ns:d", "ns:c", "ns:b", "ns:a"]'
PREREQUISITE = "z_prepare"


def check_native(db, pg, keys, followers, terminal, lost):
    producer = check_receipts(db, terminal, lost, pg)
    prefix = "flow_native_v1." if pg else ""

    def rows(fields, table):
        if pg:
            return [
                tuple(json.loads(row))
                for row in pg.sql(
                    db, f"SELECT json_build_array({fields}) FROM {prefix}{table}"
                ).splitlines()
            ]
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            return con.execute(f"SELECT {fields} FROM {table}").fetchall()

    claimed = set(terminal) | ({lost} if lost else set())
    reserved = "producer" in claimed
    declarations = slots(keys)
    require(
        set(rows("task, kind, name, slice", "declared_write"))
        == {("producer", "asset", asset, "") for asset, _ in declarations.values()},
        "declared scopes did not cover exactly the whole batch",
    )
    edges = {PREREQUISITE: [], "producer": [PREREQUISITE]}
    edges.update(
        {name: ["producer" if name == "middle" else "middle"] for name in followers}
    )
    fields = "task, predecessors, scope_count, epoch, revision, required_outputs"
    if pg:
        invocations = rows(
            f"{fields}, m.assets",
            f"invocation LEFT JOIN {prefix}preview_materialization_v1 m "
            "USING (run, revision, task)",
        )
    else:
        invocations = [
            (
                task,
                json.loads(parents),
                scopes,
                epoch,
                revision,
                contract,
                json.loads(assets) if assets is not None else None,
            )
            for task, parents, scopes, epoch, revision, contract, assets in rows(
                f"{fields}, preview_materialization_assets", "invocation"
            )
        ]
    require(
        len(invocations) == len(edges)
        and {task: parents for task, parents, *_ in invocations} == edges,
        "incorrect submitted graph",
    )
    for task, _, scope_count, epoch, revision, contract, assets in invocations:
        require(epoch == int(task in claimed), f"{task}: incorrect claim epoch")
        if task != "producer":
            require(
                scope_count == 0 and contract is None and assets is None,
                f"{task}: ordinary task declared output authority",
            )
            continue
        expected = [
            {
                "asset": asset,
                "coordinate": coordinate,
                "binding": content_id(
                    "asset_binding",
                    {
                        "preview": "local-materialization-v1",
                        "coordinate": coordinate,
                        "revision": revision,
                        "task": task,
                    },
                ),
            }
            for asset, coordinate in declarations.values()
        ]
        require(
            scope_count == len(keys)
            and assets == sorted(keys)
            and json.loads(contract)
            == sorted(expected, key=lambda row: row["coordinate"]),
            "wrong pinned output contract",
        )
        if producer:
            by_slot = {row["coordinate"]: row["binding"] for row in expected}
            require(
                {row["coordinate"]: row["binding"] for row in producer[1]["outputs"]}
                == by_slot,
                "accepted bundle did not cover the pinned slot bindings",
            )
    require(
        rows(
            f"task, generation, epoch, released{'::int' if pg else ''}",
            "write_reservation",
        )
        == ([("producer", 1, 1, int(producer is not None))] if reserved else []),
        "incorrect sole producer reservation or release",
    )
    generation = (
        rows("last_value, is_called", "write_reservation_generation_seq")
        if pg
        else rows("highwater", "write_generation")
    )
    require(
        generation == ([(1, reserved)] if pg else [(int(reserved),)]),
        "unexpected allocation of a write generation (including rolled-back PostgreSQL allocations)",
    )
    return producer


def journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", driver]
    text = (FIXTURES / "scalar_batch_materialization.py").read_text(encoding="utf-8")

    def invoke(label, route, verb, target, db, cwd=operator, *, cas=None, code=0):
        if route == "sdk":
            argv = [*sdk, verb, target, "--postgres" if pg else db]
            if cas is not None:
                argv.append(cas)
        else:
            argv = [flow, verb, target, *(["--postgres"] if pg else ["--db", db])]
            if cas is not None:
                argv.extend(["--artifact-root", cas])
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    cases = (
        ("null", None, 2, 0),
        ("false", False, 3, 1),
        ("min", -(2**63), 4, 2),
        ("max", 2**63 - 1, 4, 2),
        ("missing", False, 4, 2),
        ("extra", False, 4, 2),
        ("wrong-value", False, 4, 2),
        ("oversize", False, 4, 2),
        ("producer-failed", False, 4, 2),
        ("root-failed", "raise", 4, 2),
        ("root-lost", "lose", 4, 2),
    )
    for route in ("cli", "sdk"):
        for name, value, count, follower_count in cases:
            label = f"{route}-{name}"
            keys = tuple(f"ns:{key}" for key in "dcba"[-count:])
            followers = dict(list(FOLLOWERS.items())[:follower_count])
            source_text = text.replace(DECLARATION, json.dumps(keys))
            if follower_count < 2:
                source_text = source_text.split(
                    MIDDLE if follower_count == 0 else LEAF
                )[0]
            cwd = root / label
            cwd.mkdir()
            source, db, cas = (cwd / part for part in ("dag.py", "run.sqlite", "cas"))
            source.write_text(source_text, encoding="utf-8")
            cas.mkdir(mode=0o700)
            (cwd / "seed.json").write_text(json.dumps(value), encoding="ascii")
            (cwd / "case.json").write_text(json.dumps([name, keys]), encoding="ascii")
            if pg:
                db = "scalar_batch_" + label.replace("-", "_")
                pg.sql("postgres", f"CREATE DATABASE {db}")
                write_postgres_reader(cwd, pg, db)

            ordinary = {PREREQUISITE: value, **followers}
            status = "pending" if name.startswith("root-") else "failed"
            lost = PREREQUISITE if name == "root-lost" else None
            effects = {PREREQUISITE: 1, "root_checked": 1}
            if name in ("null", "false", "min", "max"):
                status = "succeeded"
                terminal = dict.fromkeys((*ordinary, "producer"), "succeeded")
                effects.update(dict.fromkeys(("producer_checked", *followers), 1))
            elif status == "failed":
                terminal = {PREREQUISITE: "succeeded", "producer": "failed"}
                effects["producer_checked"] = 1
            else:
                terminal = {} if lost else {PREREQUISITE: "failed"}
            code = 2 if lost else int(status != "succeeded")
            stdout = invoke(
                label, route, "materialize", source, db, cwd, cas=cas, code=code
            )
            check_effects(cwd, effects)
            receipt = check_native(db, pg, keys, followers, terminal, lost)
            if lost:
                require(
                    not stdout,
                    f"{label}: lost prerequisite returned a completion report",
                )
                report = {
                    "version": 1,
                    "task": "producer",
                    "asset": min(keys),
                    "status": status,
                }
            else:
                report = check_graph(stdout, ordinary, terminal)

            payloads = dict.fromkeys(keys, b"")
            if status == "succeeded":
                [commit] = [
                    commit
                    for task, commit, *_ in receipts(db, pg)
                    if task == PREREQUISITE
                ]
                for index, key in enumerate(keys):
                    encoded = json.dumps(
                        [key, commit, type(value).__name__, value]
                    ).encode("ascii")
                    size = 2048 - 512 * (len(keys) - 1) if index == 0 else 512
                    payloads[key] = encoded + bytes([index]) * (size - len(encoded))
                for key, (_, coordinate) in slots(keys).items():
                    output = next(
                        row
                        for row in receipt[1]["outputs"]
                        if row["coordinate"] == coordinate
                    )
                    require(
                        report["materializations"][key]["artifact"]
                        == output["artifact"],
                        f"{label}/{key}: reported the wrong coordinate's artifact",
                    )
            check_producer(report, cas, payloads, status, receipt)

            before = snapshot(db)
            imports = (cwd / "source-imports").read_bytes()
            require(imports, f"{label}: import probe did not observe execution")
            source.unlink()
            cas.rename(cwd / "offline-cas")
            if pg:
                if route == "cli" and name in (
                    "min",
                    "oversize",
                    "root-failed",
                    "root-lost",
                ):
                    pg.crash_and_reopen()
                    reopened = snapshot(db)
                    if "producer" in terminal:
                        check_postgres_restart(before, reopened)
                    else:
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
                    "not read-only",
                )
            for reader in ("cli", "sdk"):
                for key in keys:
                    persisted = invoke(
                        label, reader, "inspect-materialization", key, db
                    )
                    require(
                        json.loads(persisted) == {**report, "asset": key},
                        f"{label}/{key}: reopened sibling evidence changed",
                    )
                require(
                    not invoke(
                        label, reader, "inspect-materialization", "ns:extra", db, code=2
                    ),
                    f"{label}: returned evidence for an undeclared key",
                )
            require(
                snapshot(db) == before, f"{label}: inspection modified durable state"
            )
            require(not cas.exists(), f"{label}: inspection recreated the CAS")
            require(
                (cwd / "source-imports").read_bytes() == imports,
                f"{label}: extra import",
            )
            check_effects(cwd, effects)
    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


if __name__ == "__main__":
    raise SystemExit(
        run_installed(journey, __doc__, "scalar batch materialization", "rf-scbatch-")
    )
