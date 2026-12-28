"""Exercise installed single-key and selected-pair subsets on SQLite/PG16 (R32-S05)."""

import argparse
import hashlib
import json
import os
import re
import select
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, SENTINELS, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart, postgres_expected_failure, receipts
from ordinary_multi_materialization import (
    FIRST,
    check_artifacts,
    check_native as check_batch_native,
    check_report as check_batch_report,
    content_id,
    slots,
)
from ordinary_rerun import check_effects, install
from postgres_preview import DSN, Journey

DECLARATION = '@task(assets=["ns:b", "ns:a"], subsettable=True)'
PAIR_DECLARATION = '@task(assets=["ns:c", "ns:b", "ns:a"], subsettable=True)'
TWO = ["ns:a", "ns:b"]
THREE = ["ns:a", "ns:b", "ns:c"]
FOUR = ["ns:a", "ns:b", "ns:c", "ns:d"]
PAIR = ["ns:c", "ns:a"]  # Unsorted on input, with an unrequested sibling in between.
UNKNOWN = "ns:unknown"


def selected(requested):
    return sorted(original_order(requested))


def original_order(requested):
    return [requested] if isinstance(requested, str) else requested or []


def call_log(requested):
    line = requested if isinstance(requested, str) else json.dumps(selected(requested))
    return (line + "\n").encode("ascii")


def check_report(report, asset, declared, requested, status):
    keys = selected(requested)
    evidence = "materializations" if len(keys) == 2 else "materialization"
    fields = {key: value for key, value in report.items() if key != evidence}
    require(
        type(report["version"]) is int
        and fields
        == {
            "version": 1,
            "task": "producer",
            "asset": asset,
            "status": status,
            "selection": {"declared_assets": declared, "requested_assets": keys},
        },
        f"{status}/{asset}: incorrect subset report envelope or selection",
    )
    require(
        (evidence in report) == (status == "succeeded"),
        f"{status}/{asset}: incorrect publication evidence",
    )


def check_native(db, cas, requested, report, pg=None):
    # Inspect only; the installed engine must create the invocation and all evidence.
    keys = selected(requested)
    expected_slots = slots(keys)
    expected_scopes = sorted(
        ("asset", asset, "") for asset, _ in expected_slots.values()
    )
    status = report["status"]
    succeeded = status == "succeeded"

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

    [(task, revision, count, required, epoch)] = rows(
        "task, revision, scope_count, required_outputs, epoch", "invocation"
    )
    require(
        (task, count, epoch) == ("producer", len(keys), 1), "wrong subset invocation"
    )
    if pg:
        [(stored_task, stored_revision, selection, outputs)] = rows(
            "task, revision, plan, assets", "preview_materialization_v1"
        )
        require(
            (stored_task, stored_revision, outputs) == (task, revision, keys)
            and json.loads(selection) == report["selection"],
            "PostgreSQL did not pin the standalone selection and exact output",
        )
    else:
        [(selection,)] = rows("preview_materialization_assets", "invocation")
        require(
            json.loads(selection) == report["selection"]
            and not rows("singleton", "preview_materialization_dag"),
            "native invocation did not pin the standalone subset selection",
        )
    requirements = {
        key: {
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
        for key, (asset, coordinate) in expected_slots.items()
    }
    require(
        json.loads(required)
        == sorted(requirements.values(), key=lambda row: row["coordinate"]),
        "native invocation did not require exactly the selected outputs",
    )
    require(
        sorted(rows("task, kind, name, slice", "declared_write"))
        == sorted((task, "asset", asset, "") for asset, _ in expected_slots.values()),
        "write authority included an unrequested asset",
    )
    [(attempt, attempt_task, attempt_epoch)] = rows("id, task, epoch", "attempt")
    require((attempt_task, attempt_epoch) == (task, 1), "wrong subset attempt")
    require(
        rows("task, epoch, generation, released", "write_reservation")
        == [(task, 1, 1, succeeded)],
        "expected one reservation with no early release",
    )
    if pg:
        require(
            sorted(rows("kind, name", "write_anchor"))
            == [(kind, name) for kind, name, _ in expected_scopes],
            "PostgreSQL did not anchor exactly the selected write scopes",
        )
        require(
            sorted(
                rows(
                    "kind, name, slice",
                    "write_reservation JOIN flow_native_v1.declared_write "
                    "USING (run, revision, task) "
                    "JOIN flow_native_v1.write_anchor USING (kind, name)",
                )
            )
            == expected_scopes,
            "PostgreSQL reservation did not bind exactly the selected write scopes",
        )
    else:
        require(
            sorted(
                rows(
                    "kind, name, slice",
                    "write_reservation JOIN declared_write USING (run, revision, task)",
                )
            )
            == expected_scopes,
            "SQLite reservation did not bind exactly the selected write scopes",
        )
        require(
            rows("highwater", "write_generation") == [(1,)],
            "an unexpected write generation was allocated",
        )
    outbox = rows("commit_id, pending", "outcome_outbox")
    retained = receipts(db, pg)
    if status == "held":
        require(
            not retained
            and not outbox
            and (cas is None or not list(cas.glob("*/blob-*"))),
            "lost worker published a receipt, event or blob",
        )
        return
    [(receipt_task, commit, ok, bundle, pending)] = retained
    require(
        (receipt_task, commit, ok, pending)
        == (task, f"local:{attempt}", succeeded, True)
        and outbox == [(commit, True)],
        "wrong native subset receipt",
    )
    if pg and len(keys) == 2:
        # xmin is the transaction creating each current row version. In these
        # disposable databases nothing drains the outbox or edits the receipt.
        require(
            rows(
                "a.xmin = o.xmin, a.xmin = r.xmin",
                "acceptance a JOIN flow_native_v1.outcome_outbox o USING (commit_id) "
                "JOIN flow_native_v1.write_reservation r USING (run, revision, task)",
            )
            == [(True, succeeded)],
            "pair receipt, outbox, or reservation release used a separate transaction",
        )
    if not succeeded:
        require(
            not bundle and (cas is None or not list(cas.glob("*/blob-*"))),
            "failure published output",
        )
        return

    workspace = bundle["workspace"]
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace), "invalid workspace"
    )
    evidence, outputs, blobs = {}, [], set()
    for key, slot in requirements.items():
        size = 2048 // len(keys)
        payload = (key.encode("ascii") + bytes(range(256)) * 8)[:size]
        digest = hashlib.sha256(payload).hexdigest()
        artifact = {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(payload)),
        }
        coordinate = slot["coordinate"]
        identity = hashlib.sha256(
            f"rustflow/native-materialization/v1\0{workspace}\0{commit}\0{coordinate}".encode()
        ).hexdigest()
        evidence[key] = {
            "id": f"materialization:sha256:{identity}",
            "commit": commit,
            "artifact": artifact,
        }
        outputs.append(
            {
                "binding": slot["binding"],
                "coordinate": coordinate,
                "kind": "materialized",
                "artifact": artifact,
            }
        )
        if cas is not None:
            blob = cas / workspace / f"blob-{digest}"
            require(blob.read_bytes() == payload, f"{key}: incorrect persisted bytes")
            blobs.add(blob)
    require(
        (
            report["materializations"]
            if len(keys) == 2
            else {keys[0]: report["materialization"]}
        )
        == evidence,
        "subset evidence did not bind exactly the selected coordinates and receipt",
    )
    require(
        bundle["status"] == "SUCCEEDED"
        and bundle["returned"] is None
        and bundle["checks"] == []
        and bundle["outputs"] == sorted(outputs, key=lambda row: row["coordinate"]),
        "native bundle did not publish exactly the selected outputs",
    )
    require(
        cas is None or set(cas.glob("*/blob-*")) == blobs,
        "CAS did not contain solely the selected output's exact bytes",
    )


def journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    shutil.copyfile(FIXTURES / "subset_materialization_sdk.py", driver)
    sdk = [python, "-I", driver]
    subset = (FIXTURES / "subset_materialization.py").read_text(encoding="utf-8")
    pair = (FIXTURES / "subset_pair_materialization.py").read_text(encoding="utf-8")
    all_required = (FIXTURES / "multi_materialization.py").read_text(encoding="utf-8")
    fresh = {}

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def create_db(name):
        db = "subset_" + name.replace("-", "_")
        pg.sql("postgres", f"CREATE DATABASE {db}")
        fresh[db] = snapshot(db)
        return db

    def case(name, definition=subset):
        cwd = root / name
        cwd.mkdir()
        source, cas = cwd / "dag.py", cwd / "cas"
        source.write_text(definition, encoding="utf-8")
        return cwd, source, create_db(name) if pg else cwd / "run.sqlite", cas

    def invoke(label, argv, cwd, db, *, code=0):
        if pg:
            if label == "cli-mapping" and code == 1:
                return postgres_expected_failure(pg, label, argv, cwd, db)
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def backend_args(db):
        return ["--postgres"] if pg else ["--db", db]

    def asset_flags(assets):
        return [part for key in original_order(assets) for part in ("--asset", key)]

    def materialize(route, source, backend, cas, assets):
        if route == "sdk":
            return [
                *sdk,
                "materialize",
                source,
                backend,
                cas,
                *original_order(assets),
            ]
        backend = [backend] if backend == "--postgres" else ["--db", backend]
        return [
            flow,
            "materialize",
            source,
            *backend,
            "--artifact-root",
            cas,
            *asset_flags(assets),
        ]

    def preview(route, source, assets):
        if route == "sdk":
            return [*sdk, "preview", source, *original_order(assets)]
        return [flow, "materialize", source, *asset_flags(assets), "--dry-run"]

    def inspect(route, db, asset):
        if route == "sdk":
            return [*sdk, "inspect-materialization", asset, "--postgres" if pg else db]
        return [flow, "inspect-materialization", asset, *backend_args(db)]

    def untouched(cwd, source, db, cas=None):
        expected = {source} if cas is None else {source, cas}
        require(
            set(cwd.iterdir()) == expected and (cas is None or not list(cas.iterdir())),
            f"{cwd.name}: static/preflight operation created state or imported source",
        )
        if pg:
            require(
                snapshot(db) == fresh[db], f"{cwd.name}: preflight changed database"
            )

    cases = [
        ("cli", TWO, "ns:b", "exact"),
        ("sdk", FOUR, "ns:c", "exact"),
        ("sdk", TWO, "ns:b", "bytearray"),
        ("cli", TWO, "ns:b", "mapping"),
        ("cli", TWO, "ns:b", "oversize"),
        ("sdk", TWO, "ns:b", "exception"),
    ]
    if pg:
        cases.extend([("sdk", FOUR, "ns:d", "loss"), ("cli", THREE, PAIR, "loss")])
    cases.extend(
        [("cli", THREE, PAIR, "exact"), ("sdk", FOUR, ["ns:d", "ns:a"], "exact")]
    )
    cases.extend(
        (route, FOUR, PAIR, mode)
        for route, mode in (
            ("cli", "partial"),
            ("sdk", "extra"),
            ("cli", "wrong-key"),
            ("sdk", "wrong-value"),
            ("cli", "wrong-container"),
            ("sdk", "oversize"),
            ("cli", "exception"),
        )
    )
    for route, keys, requested, mode in cases:
        requested_keys = selected(requested)
        first = requested_keys[0]
        paired = len(requested_keys) == 2
        name = f"{'pair-' if paired else ''}{route}-{mode}"
        fixture, declaration = (pair, THREE) if paired else (subset, TWO)
        definition = fixture.replace(
            json.dumps(declaration[::-1]), json.dumps(keys[::-1])
        )
        cwd, source, db, cas = case(name, definition)
        if mode == "exact":
            plan = json.loads(invoke(name, preview(route, source, requested), cwd, db))
            require(
                type(plan["version"]) is int
                and plan
                == {
                    "version": 1,
                    "task": "producer",
                    "declared_assets": keys,
                    "requested_assets": requested_keys,
                    "impacted_assets": requested_keys,
                },
                f"{name}: wrong subset preview",
            )
            require(
                not invoke(
                    name,
                    preview(route, source, [first, UNKNOWN] if paired else UNKNOWN),
                    cwd,
                    db,
                    code=2,
                ),
                f"{name}: preview reported an unknown key",
            )
            untouched(cwd, source, db)
        cas.mkdir(mode=0o700)
        (cwd / "mode").write_text(mode, encoding="ascii")
        status = {"exact": "succeeded", "loss": "held"}.get(mode, "failed")
        success = status == "succeeded"
        stdout = invoke(
            name,
            materialize(route, source, "--postgres" if pg else db, cas, requested),
            cwd,
            db,
            code={"succeeded": 0, "failed": 1, "held": 2}[status],
        )
        if status == "held":
            require(not stdout, "lost worker emitted an execution report")
            # No execution evidence to compare against; define only the passive
            # report expected from the retained selected claim.
            report = {
                "version": 1,
                "task": "producer",
                "asset": first,
                "status": "held",
                "selection": {
                    "declared_assets": keys,
                    "requested_assets": requested_keys,
                },
            }
        else:
            report = json.loads(stdout)
            check_report(report, first, keys, requested, status)
        calls = cwd / "requested-assets"
        recorded = calls.read_bytes() if calls.is_file() else None
        if recorded is None and status == "held":
            # Exit 2 is every engine refusal, not only the lost body. Classify
            # a refusal before the body from the retained store state first.
            check_native(db, cas, requested, report, pg)
        require(
            recorded == call_log(requested),
            f"{name}: expected the body to record the exact selection once;"
            f" recorded {recorded!r}",
        )
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe execution")
        check_native(db, cas, requested, report, pg)

        before = snapshot(db)
        if route == "cli" and success:
            target = create_db(f"{name}-rerun-target") if pg else cwd / "rerun.sqlite"
            rerun_backend = (
                ["--postgres", "--target-database", target]
                if pg
                else ["--from-db", db, "--db", target]
            )
            for verb, refusal in (
                (
                    "resume",
                    [flow, "resume", source, *backend_args(db), "--artifact-root", cas],
                ),
                (
                    "rerun",
                    [
                        flow,
                        "rerun",
                        source,
                        *rerun_backend,
                        "--asset",
                        first,
                        "--artifact-root",
                        cas,
                    ],
                ),
            ):
                require(
                    not invoke(verb, refusal, cwd, db, code=2),
                    f"{verb}: returned a report",
                )
            require(
                snapshot(target) == fresh[target]
                if pg
                else not list(cwd.glob("rerun.sqlite*")),
                "rerun initialized a target",
            )
            require(
                snapshot(db) == before,
                "continuation or rerun changed the subset database",
            )
            require(
                (cwd / "source-imports").read_bytes() == imports
                and calls.read_bytes() == call_log(requested),
                "continuation or rerun imported source or reran the worker",
            )
        source.unlink()
        cas.rename(cwd / "offline-cas")
        if route == "cli" and success:
            record = (
                report["materializations"][first]
                if paired
                else report["materialization"]
            )
            artifact = record["artifact"]
            copy = (
                cwd
                / "offline-cas"
                / artifact["workspace_id"]
                / ("blob-" + artifact["blob_digest"].removeprefix("sha256:"))
            )
            cas.mkdir(mode=0o700)
            require(
                not invoke(
                    "artifact-restore",
                    [
                        flow,
                        "artifact-restore",
                        "producer",
                        copy,
                        *backend_args(db),
                        "--artifact-root",
                        cas,
                    ],
                    cwd,
                    db,
                    code=2,
                )
                and not list(cas.iterdir()),
                "artifact restore wrote subset publication state",
            )
            cas.rmdir()
        if pg or paired:
            # Even crash recovery and its checks must work with no source or bytes.
            shutil.rmtree(cwd / "offline-cas")
        if pg and (paired or success or status == "held"):
            pg.crash_and_reopen()
            after = snapshot(db)
            check_postgres_restart(before, after)
            before = after
            check_native(db, None, requested, report, pg)
        if pg:
            pg.sql(
                "postgres",
                f"ALTER DATABASE {db} SET default_transaction_read_only = on",
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "inspection did not start with a read-only connection default",
            )
        for reader in ("cli", "sdk"):
            for asset in keys:
                retained = json.loads(
                    invoke(name, inspect(reader, db, asset), operator, db)
                )
                if asset in requested_keys:
                    check_report(retained, asset, keys, requested, status)
                    require(
                        retained == {**report, "asset": asset},
                        f"{name}: incorrect retained selected report",
                    )
                else:
                    check_report(retained, asset, keys, requested, "unrequested")
            require(
                not invoke(name, inspect(reader, db, UNKNOWN), operator, db, code=2),
                "inspection reported an unknown key",
            )
        require(
            snapshot(db) == before,
            "inspection changed durable state",
        )
        require(
            not source.exists()
            and not cas.exists()
            and (not (pg or paired) or not (cwd / "offline-cas").exists()),
            "inspection recreated source or CAS",
        )
        require(
            (cwd / "source-imports").read_bytes() == imports
            and calls.read_bytes() == call_log(requested),
            "inspection imported source or reran the worker",
        )

    # Selecting a non-subsettable key is useful as a static preview, but it
    # cannot turn an all-required execution into a one-output execution.
    for route, mode in (("sdk", "exact"), ("cli", "partial")):
        cwd, source, db, cas = case(f"batch-{mode}", all_required)
        plan = json.loads(invoke(mode, preview(route, source, "ns:b"), cwd, db))
        require(
            type(plan["version"]) is int
            and plan
            == {
                "version": 1,
                "task": "producer",
                "declared_assets": TWO,
                "requested_assets": ["ns:b"],
                "impacted_assets": TWO,
            },
            "non-subsettable preview did not expose all sibling impacts",
        )
        untouched(cwd, source, db)
        cas.mkdir(mode=0o700)
        (cwd / "mode").write_text(mode, encoding="ascii")
        success = mode == "exact"
        report = json.loads(
            invoke(
                mode,
                materialize(route, source, "--postgres" if pg else db, cas, None),
                cwd,
                db,
                code=0 if success else 1,
            )
        )
        status = "succeeded" if success else "failed"
        check_batch_report(report, FIRST, status)
        batch = report.get("materializations")
        if success:
            check_artifacts(batch, cas)
        else:
            require(not list(cas.glob("*/blob-*")), "a partial batch wrote CAS blobs")
        check_batch_native(db, pg, status, batch)
        check_effects(cwd, {"producer": 1})

    check_preflight(
        python,
        env,
        case,
        materialize,
        preview,
        untouched,
        subset,
        pair,
        all_required,
        invoke,
        pg,
    )
    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


def check_preflight(
    python,
    env,
    case,
    materialize,
    preview,
    untouched,
    subset,
    pair,
    all_required,
    invoke,
    pg,
):
    extra = '\n\n@task\ndef extra():\n    Path("extra.effect").touch()\n    return 1\n'
    follower = extra.replace("@task\n", '@task(after=["producer"])\n')

    def option(text):
        return subset.replace(DECLARATION, DECLARATION[:-1] + f", {text})")

    with_input = (option('inputs={"value": "extra"}') + extra).replace(
        "def producer(requested_asset):", "def producer(requested_asset, value):"
    )
    with_after = option('after=["extra"]') + extra

    def pair_option(text):
        return pair.replace(PAIR_DECLARATION, PAIR_DECLARATION[:-1] + f", {text})")

    pair_input = (pair_option('inputs={"value": "extra"}') + extra).replace(
        "def producer(requested_assets):", "def producer(requested_assets, value):"
    )
    pair_after = pair_option('after=["extra"]') + extra
    pair_no_capability = pair.replace(", subsettable=True", "").replace(
        "def producer(requested_assets):", "def producer():"
    )
    pair_all_selected = pair.replace(json.dumps(THREE[::-1]), json.dumps(PAIR))

    def check_pair_preflight():
        selection_refusals = {
            "duplicate": (pair, ["ns:a", "ns:a"]),
            "unknown": (pair, ["ns:a", UNKNOWN]),
            "three-requested": (pair, THREE),
            "all-selected": (pair_all_selected, PAIR),
            "no-capability": (pair_no_capability, PAIR),
            "singular-param": (
                pair.replace(
                    "def producer(requested_assets):", "def producer(requested_asset):"
                ),
                PAIR,
            ),
            "extra-param": (
                pair.replace(
                    "def producer(requested_assets):",
                    "def producer(requested_assets, other):",
                ),
                PAIR,
            ),
        }
        pair_refusals = {
            **selection_refusals,
            "missing-selection": (pair, None),
            "singular-selection": (pair, "ns:a"),
            "inputs": (pair_input, PAIR),
            "after": (pair_after, PAIR),
            "follower": (pair + follower, PAIR),
            "extra-task": (pair + extra, PAIR),
            "retry": (pair_option('retry={"delay_ms": 1}'), PAIR),
            "too-many-declared": (
                pair.replace(json.dumps(THREE[::-1]), json.dumps(FOUR + ["ns:e"])),
                PAIR,
            ),
            "partition": (pair_option('partitions=["day"]'), PAIR),
            "checks": (pair_option('checks=["healthy"]'), PAIR),
            "logical-version": (pair_option('logical_version="v1"'), PAIR),
            "protected-operation": (pair_option("once_only=True"), PAIR),
        }
        for label, (definition, requested) in pair_refusals.items():
            name = f"pair-{label}"
            cwd, source, db, cas = case(name, definition)
            cas.mkdir(mode=0o700)
            for route in ("cli", "sdk"):
                if label in selection_refusals:
                    require(
                        not invoke(
                            name, preview(route, source, requested), cwd, db, code=2
                        ),
                        f"{route}/{name}: returned a preview",
                    )
                    untouched(cwd, source, db, cas)
                require(
                    not invoke(
                        name,
                        materialize(
                            route, source, "--postgres" if pg else db, cas, requested
                        ),
                        cwd,
                        db,
                        code=2,
                    ),
                    f"{route}/{name}: returned an execution report",
                )
                untouched(cwd, source, db, cas)

        cwd, source, db, _ = case("pair-distributed-artifacts", pair)
        for route in ("cli", "sdk"):
            require(
                not invoke(
                    route,
                    materialize(
                        route,
                        source,
                        "--postgres" if pg else db,
                        "s3://unused.example/subset",
                        PAIR,
                    ),
                    cwd,
                    db,
                    code=2,
                ),
                "pair accepted a distributed artifact root",
            )
            untouched(cwd, source, db)

    check_pair_preflight()

    refusals = {
        "missing-selection": (subset, None),
        "unknown-selection": (subset, UNKNOWN),
        "no-capability": (all_required, "ns:b"),
        "inputs": (with_input, "ns:b"),
        "after": (with_after, "ns:b"),
        "follower": (subset + follower, "ns:b"),
        "extra-task": (subset + extra, "ns:b"),
        "retry": (option('retry={"delay_ms": 1}'), "ns:b"),
        "only-one-asset": (subset.replace('["ns:b", "ns:a"]', '["ns:b"]'), "ns:b"),
        "too-many-assets": (
            subset.replace('["ns:b", "ns:a"]', json.dumps(FOUR + ["ns:e"])),
            "ns:b",
        ),
        "missing-parameter": (
            subset.replace("def producer(requested_asset):", "def producer():"),
            "ns:b",
        ),
        "partition": (option('partitions=["day"]'), "ns:b"),
        "checks": (option('checks=["healthy"]'), "ns:b"),
        "logical-version": (option('logical_version="v1"'), "ns:b"),
        "protected-operation": (option("once_only=True"), "ns:b"),
    }
    for label, (definition, requested) in refusals.items():
        cwd, source, db, cas = case(label, definition)
        cas.mkdir(mode=0o700)
        for route in ("cli", "sdk"):
            require(
                not invoke(
                    label,
                    materialize(
                        route, source, "--postgres" if pg else db, cas, requested
                    ),
                    cwd,
                    db,
                    code=2,
                ),
                f"{route}/{label}: returned an execution report",
            )
            untouched(cwd, source, db, cas)

    cwd, source, db, _ = case("distributed-artifacts")
    for route in ("cli", "sdk"):
        require(
            not invoke(
                route,
                materialize(
                    route,
                    source,
                    "--postgres" if pg else db,
                    "s3://unused.example/subset",
                    "ns:b",
                ),
                cwd,
                db,
                code=2,
            ),
            "subset accepted a distributed artifact root",
        )
        untouched(cwd, source, db)

    require(DSN not in env, "PostgreSQL DSN must not be configured")
    absent_endpoint = [("postgres-no-endpoint", subset + follower, "ns:b")]
    if pg:
        absent_endpoint.append(("postgres-pair-no-endpoint", pair + follower, PAIR))
    for name, definition, requested in absent_endpoint:
        cwd, source, db, cas = case(name, definition)
        cas.mkdir(mode=0o700)
        for route in ("cli", "sdk"):
            result = subprocess.run(
                materialize(route, source, "--postgres", cas, requested),
                cwd=cwd,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            require(
                result.returncode == 2
                and not result.stdout
                and "subsettable" in result.stderr.lower()
                and "exactly one" in result.stderr.lower(),
                f"{route}/{name}: did not refuse the graph before endpoint lookup",
            )
            untouched(cwd, source, db, cas)

    if pg:
        cwd, source, db, cas = case("postgres-tcp-endpoint")
        cas.mkdir(mode=0o700)
        # The shape is supported; a listening loopback trap must never see a
        # connection despite the otherwise usable local artifact root and source.
        with socket.socket() as trap:
            trap.bind(("127.0.0.1", 0))
            trap.listen(2)
            tcp = pg.flow_env(
                db, address=f"host=127.0.0.1 port={trap.getsockname()[1]}"
            )
            for route in ("cli", "sdk"):
                require(
                    not pg.command(
                        f"{route}: refuse TCP for supported subset",
                        materialize(route, source, "--postgres", cas, "ns:b"),
                        cwd=cwd,
                        env=tcp,
                        code=2,
                        timeout=10,
                    )
                    and not select.select([trap], [], [], 0)[0],
                    "invalid endpoint produced a report or attempted TCP",
                )
                untouched(cwd, source, db, cas)

    # Bypass Python planning without forging any database state. A successful
    # direct request is the control for all subsequent wire mutations.
    native = (
        Path(
            command(
                "locate installed binary",
                [
                    python,
                    "-I",
                    "-c",
                    "from rflow import local; print(local.__file__)",
                ],
                cwd,
                env,
            ).strip()
        ).with_name("_bin")
        / "flow-local"
    )
    require(native.is_file(), "did not locate the installed native engine")
    producer = {"name": "producer", "inputs": {}, "assets": TWO, "subsettable": True}
    extra_task = {"name": "extra", "inputs": {}}
    frame = {
        "version": 1,
        "source": subset,
        "tasks": [producer],
        "artifacts": True,
        "requested_asset": "ns:b",
    }

    def invoke_native(wire, cwd, backend, cas, selected_env=env):
        result = subprocess.run(
            [
                native,
                "materialize",
                *backend,
                "--artifact-root",
                cas,
                "--python",
                python,
                "--workers",
                "1",
            ],
            input=json.dumps(wire),
            cwd=cwd,
            env=selected_env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        require(
            not any(
                token in result.stdout or token in result.stderr
                for token in (pg.sentinels if pg else SENTINELS)
            ),
            "native execution leaked a sentinel",
        )
        return result

    def connected_native(wire, cwd, db, cas):
        if pg:
            return invoke_native(wire, cwd, ["--postgres"], cas, pg.flow_env(db))
        return invoke_native(wire, cwd, ["--db", db], cas)

    cwd, source, db, cas = case("native-valid")
    cas.mkdir(mode=0o700)
    (cwd / "mode").write_text("exact", encoding="ascii")
    result = connected_native(frame, cwd, db, cas)
    require(result.returncode == 0, f"native control failed: {result.stderr}")
    report = json.loads(result.stdout)
    check_report(report, "ns:b", TWO, "ns:b", "succeeded")
    check_native(db, cas, "ns:b", report, pg)
    require(
        (cwd / "requested-assets").read_bytes() == b"ns:b\n",
        "native control ran wrong key",
    )

    wire_refusals = {
        "missing": {
            key: value for key, value in frame.items() if key != "requested_asset"
        },
        "unknown": {**frame, "requested_asset": UNKNOWN},
        "multiple-keys": {**frame, "requested_asset": TWO},
        "no-capability": {
            **frame,
            "source": all_required,
            "tasks": [{"name": "producer", "assets": TWO, "inputs": {}}],
        },
        "undeclared-in-source": {**frame, "source": all_required},
        "inputs": {
            **frame,
            "source": with_input,
            "tasks": [{**producer, "inputs": {"value": "extra"}}, extra_task],
        },
        "after": {
            **frame,
            "source": with_after,
            "tasks": [{**producer, "after": ["extra"]}, extra_task],
        },
        "follower": {
            **frame,
            "source": subset + follower,
            "tasks": [producer, {**extra_task, "after": ["producer"]}],
        },
        "extra-task": {
            **frame,
            "source": subset + extra,
            "tasks": [producer, extra_task],
        },
        "retry": {
            **frame,
            "source": option('retry={"delay_ms": 1}'),
            "tasks": [{**producer, "retry": {"delay_ms": 1}}],
        },
        "repair-source": {**frame, "repair_source": subset},
        "no-artifacts": {**frame, "artifacts": False},
    }
    for label, wire in wire_refusals.items():
        cwd, source, db, cas = case(f"native-{label}", wire["source"])
        cas.mkdir(mode=0o700)
        result = connected_native(wire, cwd, db, cas)
        require(
            result.returncode == 2 and not result.stdout, f"native accepted {label}"
        )
        untouched(cwd, source, db, cas)

    pair_producer = {**producer, "assets": THREE}
    pair_frame = {
        "version": 1,
        "source": pair,
        "tasks": [pair_producer],
        "artifacts": True,
        "requested_assets": selected(PAIR),
    }
    cwd, source, db, cas = case("native-pair-control", pair)
    cas.mkdir(mode=0o700)
    (cwd / "mode").write_text("exact", encoding="ascii")
    result = connected_native(pair_frame, cwd, db, cas)
    require(result.returncode == 0, f"native pair control failed: {result.stderr}")
    report = json.loads(result.stdout)
    check_report(report, min(PAIR), THREE, PAIR, "succeeded")
    check_native(db, cas, PAIR, report, pg)
    require(
        (cwd / "requested-assets").read_bytes() == call_log(PAIR),
        "native pair control did not deliver the sorted pair once",
    )

    def check_native_pair_preflight():
        bad_pairs = {
            "missing": {
                key: value
                for key, value in pair_frame.items()
                if key != "requested_assets"
            },
            "one-key": {**pair_frame, "requested_assets": ["ns:a"]},
            "three-keys": {**pair_frame, "requested_assets": THREE},
            "duplicate": {**pair_frame, "requested_assets": ["ns:a", "ns:a"]},
            "unknown": {**pair_frame, "requested_assets": ["ns:a", UNKNOWN]},
            "unsorted": {**pair_frame, "requested_assets": PAIR},
            "both-fields": {**pair_frame, "requested_asset": "ns:a"},
            "all-selected": {
                **pair_frame,
                "source": pair_all_selected,
                "tasks": [{**pair_producer, "assets": selected(PAIR)}],
            },
            "no-capability": {
                **pair_frame,
                "source": pair_no_capability,
                "tasks": [{"name": "producer", "assets": THREE, "inputs": {}}],
            },
            "undeclared-in-source": {**pair_frame, "source": pair_no_capability},
            "inputs": {
                **pair_frame,
                "source": pair_input,
                "tasks": [{**pair_producer, "inputs": {"value": "extra"}}, extra_task],
            },
            "after": {
                **pair_frame,
                "source": pair_after,
                "tasks": [{**pair_producer, "after": ["extra"]}, extra_task],
            },
            "follower": {
                **pair_frame,
                "source": pair + follower,
                "tasks": [pair_producer, {**extra_task, "after": ["producer"]}],
            },
            "retry": {
                **pair_frame,
                "source": pair_option('retry={"delay_ms": 1}'),
                "tasks": [{**pair_producer, "retry": {"delay_ms": 1}}],
            },
            "repair-source": {**pair_frame, "repair_source": pair},
            "no-artifacts": {**pair_frame, "artifacts": False},
        }
        for label, wire in bad_pairs.items():
            cwd, source, db, cas = case(f"native-pair-{label}", wire["source"])
            cas.mkdir(mode=0o700)
            result = connected_native(wire, cwd, db, cas)
            require(
                result.returncode == 2 and not result.stdout,
                f"native pair accepted {label}",
            )
            untouched(cwd, source, db, cas)

    check_native_pair_preflight()

    # Supported native shapes must reach endpoint resolution; the graph
    # diagnostic must differ so a missing DSN cannot mask a graph regression.
    batch = wire_refusals["no-capability"].copy()
    del batch["requested_asset"]
    absent_endpoint = [
        ("native-postgres-no-endpoint", wire_refusals["follower"], (batch, frame))
    ]
    if pg:
        absent_endpoint.append(
            (
                "native-pair-postgres-no-endpoint",
                {
                    **pair_frame,
                    "source": pair + follower,
                    "tasks": [pair_producer, {**extra_task, "after": ["producer"]}],
                },
                (pair_frame,),
            )
        )
    for name, graph, controls in absent_endpoint:
        cwd, source, db, cas = case(name, graph["source"])
        cas.mkdir(mode=0o700)
        result = invoke_native(graph, cwd, ["--postgres"], cas)
        require(
            result.returncode == 2 and not result.stdout and result.stderr,
            f"{name}: native accepted an unsupported subset graph",
        )
        untouched(cwd, source, db, cas)
        for wire in controls:
            control = invoke_native(wire, cwd, ["--postgres"], cas)
            require(
                control.returncode == 2
                and not control.stdout
                and "postgresql" in control.stderr.lower()
                and result.stderr != control.stderr,
                f"{name}: graph refusal was indistinguishable from missing endpoint",
            )
            untouched(cwd, source, db, cas)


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
        with tempfile.TemporaryDirectory(prefix="rf-subsetmat-") as tmp:
            root = Path(tmp).resolve()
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
            f"FAIL installed ordinary subset materialization ({backend}): {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed ordinary subset materialization ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
