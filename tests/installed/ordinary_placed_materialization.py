"""Qualify placed installed multi-output materialization on SQLite or PostgreSQL 16.

One non-subsettable producer declaring two assets is one executable unit. With
a configured placement, an incompatible online slot offers the native claim and
is refused with its explanation and no attempt; one eligible slot claims the
whole invocation and native acceptance publishes both outputs atomically.
"""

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
from ordinary_multi_materialization import (
    FIRST,
    PAYLOADS,
    STAGING_ERROR,
    check_artifacts,
    check_native,
    check_report,
    check_staging_observation,
)
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

ARTIFACT = "artifact:managed"
POLICY = {
    "requires": {"producer": ["write"]},
    "profiles": {
        # Withholding object access removes the derived artifact capability.
        "archive": {"capabilities": [], "object_access": []},
        "writer": {"capabilities": ["write"]},
        "spare": {"online": False, "capabilities": ["write"]},
    },
}
ARCHIVE_REASONS = [
    {"code": "missing_capability", "capability": "write"},
    {"code": "missing_capability", "capability": ARTIFACT},
]


def expected_workers():
    return [
        ("archive", True, False, ARCHIVE_REASONS, False),
        ("writer", True, True, [], True),
        ("spare", False, True, [], False),
    ]


def check_placement(placed):
    require(
        placed.keys() == {"placement_revision", "invocation", "workers"}
        and placed["placement_revision"] == 1
        and placed["invocation"]["run"] == "local-materialization-v1"
        and placed["invocation"]["task"] == "producer",
        f"wrong placement envelope: {placed}",
    )
    actual = []
    for row in placed["workers"]:
        require(
            ("worker_incarnation" in row) == row["online"],
            f"{row['worker']}: wrong incarnation presence",
        )
        actual.append(
            (
                row["worker"],
                row["online"],
                row["compatible"],
                sorted(row["reasons"], key=json.dumps),
                row["admitted"],
            )
        )
    expected = [
        (worker, online, compatible, sorted(reasons, key=json.dumps), admitted)
        for worker, online, compatible, reasons, admitted in expected_workers()
    ]
    require(actual == expected, f"wrong placement explanation: {placed['workers']}")
    return {
        row["worker"]: row["worker_incarnation"]
        for row in placed["workers"]
        if row["online"]
    }


def rows(db, pg, fields, tables):
    if pg:
        return [
            tuple(json.loads(row))
            for row in pg.sql(
                db, f"SELECT json_build_array({fields}) FROM {tables}"
            ).splitlines()
        ]
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return con.execute(f"SELECT {fields} FROM {tables}").fetchall()


def check_native_placement(db, pg, incarnations):
    prefix = "flow_native_v1." if pg else ""
    [(attempt_revision, slot, worker)] = rows(
        db,
        pg,
        "a.placement_revision, w.logical_id, a.worker",
        f"{prefix}attempt a JOIN {prefix}worker w ON w.incarnation = a.worker",
    )
    require(
        attempt_revision == 1 and slot == "writer" and worker == incarnations["writer"],
        "the producer attempt was not admitted to the eligible slot under revision 1",
    )
    require(
        sorted(rows(db, pg, "logical_id, incarnation", f"{prefix}worker"))
        == sorted(incarnations.items()),
        "unexpected registered worker slots",
    )
    [(policies,)] = rows(db, pg, "count(*)", f"{prefix}placement_policy")
    [(bound,)] = rows(db, pg, "count(*)", f"{prefix}invocation WHERE placement IS NOT NULL")
    require(policies == 1 and bound == 1, "expected one policy and one bound producer")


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

    def fresh(db):
        if pg:
            return pg.sql(db, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip() == "t"
        return not db.exists()

    for mode, policy in (
        ("exact", POLICY),
        ("partial", POLICY),
        ("second-install-refused", POLICY),
        ("impossible", {**POLICY, "requires": {"producer": ["write", "gpu"]}}),
        (
            "offline",
            {
                **POLICY,
                "profiles": {
                    **POLICY["profiles"],
                    "writer": {"capabilities": []},
                },
            },
        ),
        ("retained", {**POLICY, "retain_offline": True}),
        ("selected", POLICY),
    ):
        cwd = root / mode
        cwd.mkdir()
        source, cas = cwd / "dag.py", cwd / "cas"
        shutil.copyfile(FIXTURES / "multi_materialization.py", source)
        cas.mkdir(mode=0o700)
        (cwd / "mode").write_text(
            "exact" if mode in ("impossible", "offline", "retained", "selected") else mode,
            encoding="ascii",
        )
        placement = cwd / "placement.json"
        placement.write_text(json.dumps(policy), encoding="utf-8")
        db = cwd / "run.sqlite"
        if pg:
            db = "placed_materialization_" + mode.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
        args = ["materialize", source, "--artifact-root", cas, "--placement", placement]

        if mode in ("impossible", "offline", "retained", "selected"):
            error = {
                "impossible": "impossible configuration: no compatible profile for producer",
                "offline": "offline capacity: no online compatible profile for producer",
                "retained": "materialize placement does not support retain_offline",
                "selected": "invalid command arguments",
            }[mode]
            extra = ["--asset", FIRST] if mode == "selected" else []
            require(
                not invoke(mode, [*args, *extra], db, cwd, code=2, error=error),
                f"{mode}: refusal returned a report",
            )
            require(fresh(db), f"{mode}: refusal changed the store")
            require(not list(cas.iterdir()), f"{mode}: refusal touched the artifact store")
            check_effects(cwd, {})
            continue

        status = {"exact": "succeeded", "partial": "failed"}.get(mode, "in_flight")
        code = {"succeeded": 0, "failed": 1, "in_flight": 2}[status]
        stdout = invoke(
            mode, args, db, cwd, code=code,
            error=STAGING_ERROR if status == "in_flight" else None,
        )
        check_effects(cwd, {"producer": 1})
        report = None
        if code == 2:
            require(not stdout, "incomplete write returned an authoritative report")
            [(slot,)] = rows(
                db,
                pg,
                "w.logical_id",
                ("flow_native_v1." if pg else "")
                + "attempt a JOIN "
                + ("flow_native_v1." if pg else "")
                + "worker w ON w.incarnation = a.worker",
            )
            require(slot == "writer", "staged attempt ran on the wrong slot")
            incarnations = dict(
                rows(db, pg, "logical_id, incarnation",
                     ("flow_native_v1." if pg else "") + "worker")
            )
        else:
            report = json.loads(stdout)
            incarnations = check_placement(report.pop("placement"))
            check_report(report, FIRST, status)
        batch = report["materializations"] if status == "succeeded" else None
        if batch:
            check_artifacts(batch, cas)
        elif mode == "partial":
            require(not list(cas.glob("*/blob-*")), "partial bundle published a blob")
        check_native(db, pg, status, batch)
        check_native_placement(db, pg, incarnations)
        before = snapshot(db)

        # Passive reads need neither source nor artifacts and change nothing.
        source.unlink()
        cas.rename(cwd / "offline-cas")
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
        if not pg:
            [(run, revision, task)] = rows(db, pg, "run, revision, task", "invocation")
            selector = [run, revision, task]
            denied = json.loads(
                invoke(mode, ["inspect-placement", *selector, incarnations["archive"]], db)
            )
            require(
                denied["policy"]["status"] == "denied"
                and denied["policy"]["code"] == "incompatible"
                and sorted(denied["policy"]["reasons"], key=json.dumps)
                == sorted(ARCHIVE_REASONS, key=json.dumps)
                and denied["worker_slot"] == "archive"
                and denied["placement_revision"] == 1,
                f"retained policy did not explain the ineligible slot: {denied}",
            )
            admitted = json.loads(
                invoke(
                    mode,
                    ["inspect-placement", *selector, incarnations["writer"],
                     "--attempt-epoch", "1"],
                    db,
                )
            )
            require(
                admitted["policy"] == {"status": "compatible"}
                and admitted["worker_slot"] == "writer"
                and admitted["attempt_epoch"] == 1,
                f"retained policy did not admit the eligible slot: {admitted}",
            )
        require(snapshot(db) == before, f"{mode}: passive reads changed the store")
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
        with tempfile.TemporaryDirectory(prefix="rf-placedmat-") as tmp:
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
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(
            f"FAIL installed placed multi-materialization ({backend}): {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed placed multi-materialization ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
