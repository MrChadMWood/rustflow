"""Verify installed materialization from two exact scalar inputs on SQLite or PG16."""

import json
import sqlite3
from contextlib import closing

from local_preview import FIXTURES, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart, postgres_expected_failure, receipts
from ordinary_materialization_dag import check_producer, check_receipts
from ordinary_multi_materialization import content_id, slots
from ordinary_rerun import check_effects
from ordinary_scalar_materialization import (
    check_graph,
    run_installed,
    write_postgres_reader,
)

ROOTS = ("a_left", "z_right")
INPUTS = 'inputs={"z_input": "a_left", "a_input": "z_right"}'
DECLARATION = '["ns:d", "ns:c", "ns:b", "ns:a"]'
FOLLOWER = '@task(after=["producer", "a_left"])'


def check_native(db, pg, keys, edges, terminal, lost, values):
    publication = check_receipts(db, terminal, lost, pg)
    claimed = set(terminal) | ({lost} if lost else set())
    producer_claimed = "producer" in claimed

    def rows(fields, table):
        if pg:
            return [
                tuple(json.loads(row))
                for row in pg.sql(
                    db, f"SELECT json_build_array({fields}) FROM flow_native_v1.{table}"
                ).splitlines()
            ]
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            return con.execute(f"SELECT {fields} FROM {table}").fetchall()

    invocations = rows(
        "task, predecessors, scope_count, epoch, revision, required_outputs",
        "invocation",
    )
    require(len(invocations) == len(edges), "wrong number of invocations")
    declarations = slots(keys)
    require(
        set(rows("task, kind, name, slice", "declared_write"))
        == {("producer", "asset", asset, "") for asset, _ in declarations.values()},
        "wrong declared write scopes",
    )
    for task, parents, scopes, epoch, revision, contract in invocations:
        require(
            (parents if pg else json.loads(parents)) == edges[task],
            f"{task}: wrong dependencies",
        )
        require(epoch == int(task in claimed), f"{task}: wrong claim epoch")
        if task != "producer":
            require(scopes == 0 and contract is None, f"{task}: has write authority")
            continue
        pinned = json.loads(contract)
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
            scopes == len(keys)
            and pinned == sorted(expected, key=lambda row: row["coordinate"]),
            "producer did not pin precisely its required output bindings",
        )
    require(
        rows(
            f"task, generation, epoch, released{'::int' if pg else ''}",
            "write_reservation",
        )
        == (
            [("producer", 1, 1, int(publication is not None))]
            if producer_claimed
            else []
        ),
        "unexpected producer reservation or release",
    )
    require(
        rows("last_value, is_called", "write_reservation_generation_seq")
        == [(1, producer_claimed)]
        if pg
        else rows("highwater", "write_generation") == [(int(producer_claimed),)],
        "unexpected write generation allocation (even if rolled back)",
    )

    commits = {}
    for name, commit, ok, bundle, _ in receipts(db, pg):
        commits[name] = commit
        if not ok:
            require(bundle == {}, f"{name}: failed task stored a success bundle")
            continue
        require(bundle["status"] == "SUCCEEDED" and bundle["checks"] == [], name)
        if name == "producer":
            require(
                bundle["returned"] is None, "producer also published a return value"
            )
            require(
                {row["coordinate"]: row["binding"] for row in bundle["outputs"]}
                == {row["coordinate"]: row["binding"] for row in pinned},
                "producer did not accept the exact pinned output slots",
            )
            continue
        value = values[name]
        returned = bundle["returned"]
        expected = {"kind": "null"}
        if value is not None:
            expected = {
                "kind": {bool: "bool", int: "integer"}[type(value)],
                "value": value,
            }
            require(
                type(returned["value"]) is type(value), f"{name}: wrong scalar type"
            )
        require(
            returned == expected and bundle["outputs"] == [], f"{name}: wrong bundle"
        )
    require(len(set(commits.values())) == len(commits), "tasks shared a commit ID")
    return publication, commits


def check_payloads(keys, values, commits):
    bound = [
        [commits[name], type(values[name]).__name__, values[name]] for name in ROOTS
    ]
    payloads = {}
    for index, key in enumerate(keys):
        header = json.dumps([key, *bound]).encode("ascii")
        size = 2048 - 512 * (len(keys) - 1) if index == 0 else 512
        payloads[key] = header + bytes([index]) * (size - len(header))
    return payloads


def journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", driver]
    text = (FIXTURES / "two_scalar_materialization.py").read_text(encoding="utf-8")
    short = text.split(FOLLOWER)[0]

    def case(label, variant):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        source.write_text(variant, encoding="utf-8")
        cas.mkdir(mode=0o700)
        if pg:
            db = "two_scalar_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
        return cwd, source, db, cas

    def invoke(label, argv, db, cwd, *, code=0):
        if pg:
            if label == "cli-bytes-root" and code == 1:
                return postgres_expected_failure(pg, label, argv, cwd, db)
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def materialization(label, route, verb, target, db, cwd, *, cas=None, code=0):
        if route == "sdk":
            argv = [*sdk, verb, target, "--postgres" if pg else db]
            if cas is not None:
                argv.append(cas)
        else:
            argv = [flow, verb, target, *(["--postgres"] if pg else ["--db", db])]
            if cas is not None:
                argv.extend(["--artifact-root", cas])
        return invoke(label, argv, db, cwd, code=code)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    cases = (
        # name, bound values, asset count, follower style, producer status, lost root
        ("one", False, None, 1, None, "succeeded", None),
        ("two", -(2**63), False, 2, "direct", "succeeded", None),
        ("three", None, 2**63 - 1, 3, None, "succeeded", None),
        ("four", 2**63 - 1, -(2**63), 4, "join", "succeeded", None),
        ("missing-output", False, None, 4, "join", "failed", None),
        ("oversize-output", None, False, 4, "direct", "failed", None),
        ("failed-root", "raise", False, 4, "join", "pending", None),
        ("bytes-root", "bytes", None, 4, "direct", "pending", None),
        ("lost-root", False, "lose", 4, "join", "pending", "z_right"),
    )
    for route in ("cli", "sdk"):
        for name, left, right, count, follower, status, lost in cases:
            label = f"{route}-{name}"
            keys = tuple(f"ns:{key}" for key in "dcba"[-count:])
            variant = text if follower else short
            if follower == "direct":
                variant = variant.replace(FOLLOWER, '@task(after=["producer"])')
            cwd, source, db, cas = case(
                label, variant.replace(DECLARATION, json.dumps(keys))
            )
            if pg:
                write_postgres_reader(cwd, pg, db)
            (cwd / "case.json").write_text(json.dumps([name, keys]), encoding="ascii")
            values = dict(zip(ROOTS, (left, right), strict=True))
            for task, value in values.items():
                (cwd / f"{task}.json").write_text(json.dumps(value), encoding="ascii")
            edges = {"a_left": [], "z_right": [], "producer": list(ROOTS)}
            if follower:
                values["follower"] = False
                edges["follower"] = (
                    ["a_left", "producer"] if follower == "join" else ["producer"]
                )
            terminal = dict.fromkeys(ROOTS, "succeeded")
            if lost:
                del terminal[lost]
            elif status == "pending":
                terminal["a_left"] = "failed"
            else:
                terminal["producer"] = status
                if status == "succeeded" and follower:
                    terminal["follower"] = "succeeded"

            code = 2 if lost else int(status != "succeeded")
            stdout = materialization(
                label, route, "materialize", source, db, cwd, cas=cas, code=code
            )
            effects = dict.fromkeys((*ROOTS, *(name + "_checked" for name in ROOTS)), 1)
            if "producer" in terminal:
                effects.update(producer=1, bindings_checked=1)
            if "follower" in terminal:
                effects["follower"] = 1
            check_effects(cwd, effects)
            publication, commits = check_native(
                db, pg, keys, edges, terminal, lost, values
            )
            if lost:
                require(not stdout, f"{label}: returned a report on worker loss")
                producer = {
                    "version": 1,
                    "task": "producer",
                    "asset": "ns:a",
                    "status": "pending",
                }
            else:
                producer = check_graph(stdout, values, terminal)
            payloads = dict.fromkeys(keys, b"")
            if publication:
                payloads = check_payloads(keys, values, commits)
                reports = (
                    {"ns:a": producer["materialization"]}
                    if count == 1
                    else producer["materializations"]
                )
                by_slot = {
                    row["coordinate"]: row["artifact"]
                    for row in publication[1]["outputs"]
                }
                for key, (_, coordinate) in slots(keys).items():
                    require(
                        reports[key]["artifact"] == by_slot[coordinate],
                        f"{key}: wrong output artifact",
                    )
            check_producer(producer, cas, payloads, status, publication)

            before = snapshot(db)
            imports = (cwd / "source-imports").read_bytes()
            require(imports, f"{label}: missed source execution")
            source.unlink()
            cas.rename(cwd / "offline-cas")
            if pg:
                if route == "cli" and name in {
                    "four",
                    "oversize-output",
                    "failed-root",
                    "bytes-root",
                    "lost-root",
                }:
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
                    f"{label}: read-only inspection precondition not met",
                )
            for reader in ("cli", "sdk"):
                for key in keys:
                    result = materialization(
                        label, reader, "inspect-materialization", key, db, operator
                    )
                    reopened = json.loads(result)
                    require(
                        type(reopened["version"]) is int
                        and reopened == {**producer, "asset": key},
                        f"{key}: changed passive evidence",
                    )
                require(
                    not materialization(
                        label,
                        reader,
                        "inspect-materialization",
                        "ns:extra",
                        db,
                        operator,
                        code=2,
                    ),
                    "inspection reported an undeclared output",
                )
            require(
                snapshot(db) == before,
                f"{label}: inspection mutated durable state",
            )
            require(not cas.exists(), "inspection recreated the CAS")
            require(
                (cwd / "source-imports").read_bytes() == imports,
                "inspection imported source",
            )
            check_effects(cwd, effects)

    third = "\n\n@task\ndef third():\n    mark('third')\n    return 1\n"
    alias = short.replace('\n\n@task\ndef z_right():\n    return root("z_right")\n', "")
    refusals = {
        "aliased-inputs": alias.replace('"a_input": "z_right"', '"a_input": "a_left"'),
        "three-inputs": (short + third)
        .replace(INPUTS, INPUTS[:-1] + ', "extra": "third"}')
        .replace(
            "def producer(z_input, a_input):", "def producer(z_input, a_input, extra):"
        ),
        "mixed-edges": (short + third).replace(INPUTS, f'{INPUTS}, after=["third"]'),
        "non-root-input": short.replace(
            "@task\ndef z_right", '@task(after=["a_left"])\ndef z_right'
        ),
        "bypass-follower": text.replace(FOLLOWER, '@task(after=["a_left", "z_right"])'),
        "data-follower": text.replace(
            f"{FOLLOWER}\ndef follower():",
            '@task(inputs={"value": "a_left"}, after=["producer"])\ndef follower(value):',
        ),
        "second-follower": text
        + third.replace("@task\n", '@task(after=["follower"])\n'),
        "second-producer": text.replace(
            FOLLOWER, '@task(after=["producer"], assets=["ns:e"])'
        ),
        "root-retry": short.replace(
            "@task\ndef a_left", '@task(retry={"delay_ms": 1})\ndef a_left'
        ),
        "too-many-assets": short.replace(DECLARATION, DECLARATION[:-1] + ', "ns:e"]'),
        "unrelated-root": short + third,
    }
    for label, variant in refusals.items():
        cwd, source, db, cas = case(label, variant)
        before = snapshot(db) if pg else None
        invoke(f"plan {label}", [flow, "plan", source], db, cwd)
        for route in ("cli", "sdk"):
            require(
                not materialization(
                    f"{route}/{label}",
                    route,
                    "materialize",
                    source,
                    db,
                    cwd,
                    cas=cas,
                    code=2,
                ),
                f"{route}/{label}: returned evidence",
            )
            require(
                set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
                f"{route}/{label}: preflight created state or imported source",
            )
            if pg:
                require(
                    snapshot(db) == before,
                    f"{route}/{label}: preflight initialized PostgreSQL",
                )
    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


if __name__ == "__main__":
    raise SystemExit(
        run_installed(journey, __doc__, "two-scalar materialization", "rf-two-scalar-")
    )
