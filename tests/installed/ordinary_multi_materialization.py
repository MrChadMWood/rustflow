"""Qualify atomic installed multi-output materialization on SQLite or PostgreSQL 16."""

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import struct
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

PAYLOADS = {
    "ns:a": bytes(range(256)) * 4,
    "ns:b": bytes(range(255, -1, -1)) * 4,
}
FIRST = min(PAYLOADS)
STAGING_ERROR = (
    "materialization output staging failed in the local artifact store; no batch was accepted; "
    "the producer may have effects, inspect materialization before taking further action"
)
UNKNOWN_ERROR = "no usable materialization report; outcome unknown"


def check_report(report, asset, status):
    fields = {key: value for key, value in report.items() if key != "materializations"}
    require(
        fields == {"version": 1, "task": "producer", "asset": asset, "status": status}
        and type(report["version"]) is int,
        f"{status}/{asset}: incorrect report envelope",
    )
    if status != "succeeded":
        require("materializations" not in report, "non-success published a batch")
        return
    batch = report["materializations"]
    require(batch.keys() == PAYLOADS.keys(), "incorrect batch keys")
    for record in batch.values():
        require(record.keys() == {"id", "commit", "artifact"}, "wrong evidence fields")
    commits = {record["commit"] for record in batch.values()}
    ids = {record["id"] for record in batch.values()}
    require(len(commits) == 1 and all(commits), "batch did not use one commit")
    require(len(ids) == len(PAYLOADS), "batch reused a materialization ID")


def check_staging_observation(db, report, observed):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        rows = con.execute("SELECT attempt, kind FROM preview_cas_staging_observation").fetchall()
        if not observed:
            require(not rows and "staging_observation" not in report, "invented staging observation")
            return
        [(namespace, incarnation)] = con.execute(
            "SELECT namespace, incarnation FROM deployment"
        ).fetchall()
        [(attempt, run, revision, task, epoch, deployment, worker)] = con.execute(
            "SELECT id, run, revision, task, epoch, deployment, worker FROM attempt"
        ).fetchall()
    kind = "cas_staging_install_error"
    require(deployment == incarnation and rows == [(attempt, kind)], "wrong staging observation pin")
    require(
        report.pop("staging_observation", None) == {
            "kind": kind,
            "fence": {
                "deployment": {"namespace": namespace, "incarnation": incarnation},
                "invocation": {"run": run, "revision": revision, "task": task},
                "worker_incarnation": worker,
                "attempt": attempt,
                "epoch": epoch,
            },
        },
        "inspection did not expose the exact original fence",
    )


def check_artifacts(batch, cas):
    blobs = set()
    for key, payload in PAYLOADS.items():
        reference = batch[key]["artifact"]
        workspace = reference["workspace_id"]
        digest = hashlib.sha256(payload).hexdigest()
        require(
            re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
            and reference
            == {
                "format": "artifact-ref-v1",
                "backend": "local",
                "workspace_id": workspace,
                "blob_digest": f"sha256:{digest}",
                "byte_count": str(len(payload)),
            },
            f"{key}: wrong local artifact reference",
        )
        blob = cas / workspace / f"blob-{digest}"
        require(blob.read_bytes() == payload, f"{key}: incorrect persisted bytes")
        blobs.add(blob)
    require(set(cas.glob("*/blob-*")) == blobs, "unexpected CAS blobs")


def content_id(domain, payload):
    # For these ASCII-only vectors, sorted compact JSON is the canonical body.
    domain_bytes = domain.encode("ascii")
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("ascii")
    framed = (
        b"localflow\0"
        + struct.pack(">HH", 1, len(domain_bytes))
        + domain_bytes
        + struct.pack(">Q", len(body))
        + body
    )
    return f"{domain}:sha256:{hashlib.sha256(framed).hexdigest()}"


def slots(assets=PAYLOADS):
    expected = {}
    for key in assets:
        namespace, path = key.split(":")
        asset = content_id("asset_key", {"namespace": namespace, "path": [path]})
        coordinate = content_id(
            "asset_coordinate",
            {
                "asset_key_id": asset,
                "scope": {
                    "name": ["local_preview"],
                    "account_scope": "local",
                    "resource_scope": "preview",
                },
                "partition": None,
            },
        )
        expected[key] = (asset, coordinate)
    return expected


def check_native(db, pg, status, batch=None):
    # Read-only oracles; public commands alone create the claim and receipts.
    prefix = "flow_native_v1." if pg else ""

    def rows(fields, tables):
        if pg:
            return [
                tuple(json.loads(row))
                for row in pg.sql(
                    db, f"SELECT json_build_array({fields}) FROM {tables}"
                ).splitlines()
            ]
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            return con.execute(f"SELECT {fields} FROM {tables}").fetchall()

    expected_slots = slots()
    require(
        set(rows("task, kind, name, slice", f"{prefix}declared_write"))
        == {("producer", "asset", asset, "") for asset, _ in expected_slots.values()},
        "write declaration did not include exactly both whole assets",
    )
    [(task, revision, contract, scope_count)] = rows(
        "task, revision, required_outputs, scope_count", f"{prefix}invocation"
    )
    require(task == "producer" and scope_count == len(PAYLOADS), "wrong invocation")
    required = {}
    for key, (asset, coordinate) in expected_slots.items():
        required[key] = {
            "asset": asset,
            "coordinate": coordinate,
            "binding": content_id(
                "asset_binding",
                {
                    "preview": "local-materialization-v1",
                    "coordinate": coordinate,
                    "revision": revision,
                    "task": "producer",
                },
            ),
        }
    require(
        json.loads(contract)
        == sorted(required.values(), key=lambda row: row["coordinate"]),
        "invocation did not pin the exact output slots",
    )
    [(attempt, attempt_task, epoch)] = rows("id, task, epoch", f"{prefix}attempt")
    require(attempt_task == "producer" and epoch == 1, "expected one producer attempt")
    require(
        rows("task, epoch, released", f"{prefix}write_reservation")
        == [("producer", 1, status == "succeeded")],
        "wrong whole-batch reservation or premature release",
    )
    receipts = rows(
        "commit_id, task, succeeded, convert_from(bundle, 'UTF8')"
        if pg
        else "commit_id, task, succeeded, bundle",
        f"{prefix}{'acceptance' if pg else 'accepted'}",
    )
    outbox = rows("commit_id, pending", f"{prefix}outcome_outbox")
    if status in ("held", "in_flight"):
        require(not receipts and not outbox, "incomplete write accepted a receipt or event")
        return
    [(commit, task, succeeded, raw_bundle)] = receipts
    require(
        commit == f"local:{attempt}"
        and task == "producer"
        and succeeded == (status == "succeeded")
        and outbox == [(commit, True)],
        "expected one native attempt receipt and one pending event on the same commit",
    )
    if not succeeded:
        require(raw_bundle is None, "failed producer accepted a bundle")
        return
    bundle = json.loads(raw_bundle)
    expected_outputs = []
    for key, record in batch.items():
        coordinate = required[key]["coordinate"]
        require(
            record["commit"] == commit, f"{key}: report commit differs from receipt"
        )
        identity = hashlib.sha256(
            f"rustflow/native-materialization/v1\0{bundle['workspace']}\0{commit}\0{coordinate}".encode()
        ).hexdigest()
        require(
            record["id"] == f"materialization:sha256:{identity}", f"{key}: wrong ID"
        )
        require(
            record["artifact"]["workspace_id"] == bundle["workspace"], "wrong workspace"
        )
        expected_outputs.append(
            {
                "binding": required[key]["binding"],
                "coordinate": coordinate,
                "kind": "materialized",
                "artifact": record["artifact"],
            }
        )
    require(
        bundle["status"] == "SUCCEEDED"
        and bundle["returned"] is None
        and bundle["checks"] == []
        and bundle["outputs"]
        == sorted(expected_outputs, key=lambda row: row["coordinate"]),
        "native receipt did not bind exactly both reported references to their slots",
    )


def check_journey(root, flow, env, pg=None):
    operator = root / "operator"
    operator.mkdir()

    def invoke(label, args, db, cwd=operator, *, code=0, error=None):
        backend = ["--postgres"] if pg else ["--db", db]
        argv = [flow, *args, *backend]
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code, error=error)
        return command(label, argv, cwd, env, code=code, error=error)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    for mode in (
        "exact",
        "ordinary",
        "missing",
        "partial",
        "extra",
        "wrong-container",
        "wrong-key",
        "wrong-value",
        "oversize",
        "exception",
        "external-exception",
        "loss",
        "second-install-refused",
    ):
        cwd = root / mode
        cwd.mkdir()
        source, cas = cwd / "dag.py", cwd / "cas"
        shutil.copyfile(FIXTURES / "multi_materialization.py", source)
        cas.mkdir(mode=0o700)
        (cwd / "mode").write_text(mode, encoding="ascii")
        db = cwd / "run.sqlite"
        if pg:
            db = "multi_materialization_" + mode.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")

        if mode == "ordinary":
            # `rflow run` of the declaration records both assets on the
            # execution engine (declaring an asset is what records it).
            report = json.loads(invoke(mode, ["run", source], db, cwd))
            result = report["tasks"]["producer"]
            recorded = result.get("materializations", {})
            require(
                report["route"] == "engine" and result["state"] == "succeeded"
                and recorded.keys() == PAYLOADS.keys(),
                f"the ordinary run did not record both declared assets: {result}",
            )
            for key in PAYLOADS:
                found = json.loads(invoke(mode, ["inspect-materialization", key], db))
                require(
                    found["route"] == "engine"
                    and found["materialization"]["digest"] == recorded[key]["digest"],
                    f"{key}: inspect-materialization does not read the recorded asset: {found}",
                )
            check_effects(cwd, {"producer": 1})
            continue

        status = {
            "exact": "succeeded",
            "loss": "held",
            "second-install-refused": "in_flight",
        }.get(mode, "failed")
        code = {"succeeded": 0, "failed": 1, "held": 2, "in_flight": 2}[status]
        diagnostic = {
            "loss": UNKNOWN_ERROR,
            "second-install-refused": STAGING_ERROR,
        }.get(mode)
        stdout = invoke(
            mode, ["materialize", source, "--artifact-root", cas], db, cwd,
            code=code, error=diagnostic,
        )
        if code == 2:
            require(
                not stdout, "incomplete write returned an authoritative completion report"
            )
            report = None
        else:
            report = json.loads(stdout)
            check_report(report, FIRST, status)
        batch = report["materializations"] if status == "succeeded" else None
        check_effects(cwd, {"producer": 1})
        if batch:
            check_artifacts(batch, cas)
        elif mode == "second-install-refused":
            [workspace] = cas.iterdir()
            first, second = (
                workspace / f"blob-{hashlib.sha256(payload).hexdigest()}"
                for payload in PAYLOADS.values()
            )
            require(
                set(workspace.iterdir()) == {first, second}
                and first.read_bytes() == PAYLOADS[FIRST]
                and second.is_dir()
                and not list(second.iterdir()),
                "expected only the first staged blob and the untouched obstruction",
            )
            before = snapshot(db)
            require(
                not invoke(
                    mode, ["materialize", source, "--artifact-root", cas], db, cwd,
                    code=2, error=UNKNOWN_ERROR,
                )
                and snapshot(db) == before,
                "a second materialize changed the original native attempt",
            )
        else:
            require(not list(cas.glob("*/blob-*")), f"{mode}: wrote a sibling blob")
        marker = cwd / "external-a"
        expected_external = (
            PAYLOADS[FIRST] if mode in ("external-exception", "loss") else None
        )
        require(
            (marker.read_bytes() if marker.exists() else None) == expected_external,
            f"{mode}: wrong external side-effect evidence",
        )
        check_native(db, pg, status, batch)
        before = snapshot(db)
        if pg and batch:
            pg.crash_and_reopen()
            after = snapshot(db)
            check_postgres_restart(before, after)
            before = after
            check_artifacts(batch, cas)

        # The reader cannot load the producer or dereference any artifact. The
        # CLI calls open the retained store afresh for each independently queried key.
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "expected import probe to observe source execution")
        source.unlink()
        cas.rename(cwd / "offline-cas")
        if pg:
            pg.sql(
                "postgres",
                f"ALTER DATABASE {db} SET default_transaction_read_only = on",
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "not read-only",
            )
        for key in PAYLOADS:
            persisted = json.loads(invoke(mode, ["inspect-materialization", key], db))
            if not pg:
                check_staging_observation(db, persisted, mode == "second-install-refused")
            check_report(persisted, key, status)
            if report is not None:
                require(
                    persisted == {**report, "asset": key},
                    f"{mode}/{key}: reopened batch differs from run report",
                )
        require(
            not invoke(mode, ["inspect-materialization", "ns:extra"], db, code=2),
            "undeclared asset produced an inspection report",
        )
        require(snapshot(db) == before, f"{mode}: inspection changed durable DB")
        require(
            not cas.exists() and not list(operator.iterdir()),
            "inspection created files",
        )
        require(
            (cwd / "source-imports").read_bytes() == imports,
            "inspection imported source",
        )
        require(
            (marker.read_bytes() if marker.exists() else None) == expected_external,
            "inspection changed external evidence",
        )
        check_effects(cwd, {"producer": 1})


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
        with tempfile.TemporaryDirectory(prefix="rf-multimat-") as tmp:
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
                flow, _ = install(root, wheel, pg.env)
                with pg.server(args.image, persistent=True) as version:
                    backend = f"PostgreSQL {version}"
                    check_journey(root, flow, pg.env, pg)
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
                flow, _ = install(root, wheel, env)
                check_journey(root, flow, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        ValueError,
    ) as exc:
        print(
            f"FAIL installed ordinary multi-materialization ({backend}): {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed ordinary multi-materialization ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
