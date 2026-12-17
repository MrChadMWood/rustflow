"""Qualify the installed one-retry staging lifecycle on SQLite or PostgreSQL 16.

A standalone two-asset producer pins ``retry={"delay_ms": 300}``. Public
``flow materialize`` alone creates every claim and receipt; the native tables
are read only as oracles.

* transient: the first attempt's second CAS install fails; after the delay a
  new attempt and fence runs the producer again, renews beyond one 35-second
  lease and publishes the whole batch under the original reservation.
* placed-transient: the same retry under a configured placement is claimed
  again by the one admitted slot under placement revision 1.
* persistent: both attempts fail to stage; the spent budget leaves the second
  attempt in flight with the staging diagnostic and no publication.
* invalid: a definitive invalid bundle fails once without retry.
* lease-loss: the runner is stopped past its lease; the original fence then
  tries to publish a valid batch, is refused, and the attempt is held without
  spending the retry.
"""

import argparse
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_multi_materialization import (
    PAYLOADS,
    STAGING_ERROR,
    check_artifacts,
    check_report,
)
from ordinary_placed_materialization import POLICY, check_placement
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

DELAY_MS = 300
LEASE_S = 35
FIRST = min(PAYLOADS)
MODES = ("transient", "placed-transient", "persistent", "invalid", "lease-loss")


def native(db, pg):
    """Read-only oracle of attempts, retry audit, reservation and receipts."""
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

    attempts = sorted(
        rows("epoch, id, worker, placement_revision", f"{prefix}attempt")
    )
    if pg:
        audit = sorted(
            (epoch, eligible - recorded)
            for epoch, recorded, eligible in rows(
                "epoch, retry_recorded_ms, retry_eligible_ms",
                f"{prefix}attempt WHERE state = 'retry_scheduled'",
            )
        )
        observed = []
    else:
        audit = sorted(
            (epoch, eligible - failed)
            for epoch, failed, eligible in rows(
                "epoch, failed_at_ms, eligible_at_ms", "preview_retry_failure"
            )
        )
        observed = sorted(
            row[0] for row in rows("attempt", "preview_cas_staging_observation")
        )
    reservations = rows("task, epoch, released", f"{prefix}write_reservation")
    receipts = rows(
        "commit_id, succeeded", f"{prefix}{'acceptance' if pg else 'accepted'}"
    )
    [(delay,)] = rows("ordinary_retry_delay_ms" if pg else "retry_delay_ms",
                      f"{prefix}invocation")
    require(delay == DELAY_MS, "the invocation did not pin the declared retry delay")
    return attempts, audit, observed, reservations, receipts


def check_journey(root, flow, env, pg=None):
    operator = root / "operator"
    operator.mkdir()

    def invoke_env(db):
        return pg.flow_env(db) if pg else env

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def invoke(label, args, db, cwd=operator, *, code=0, error=None, timeout=120):
        argv = [flow, *args, *backend(db)]
        if pg:
            return pg.command(
                label, argv, cwd=cwd, env=invoke_env(db), code=code, error=error,
                timeout=timeout,
            )
        require(timeout == 120, "SQLite commands use the shared runner budget")
        return command(label, argv, cwd, env, code=code, error=error)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def inspect(mode, db, status):
        for key in PAYLOADS:
            report = json.loads(invoke(mode, ["inspect-materialization", key], db))
            report.pop("staging_observation", None)
            check_report(report, key, status)

    for mode in MODES:
        cwd = root / mode
        cwd.mkdir()
        source, cas = cwd / "dag.py", cwd / "cas"
        shutil.copyfile(FIXTURES / "staging_retry_materialization.py", source)
        cas.mkdir(mode=0o700)
        (cwd / "mode").write_text(mode, encoding="ascii")
        db = cwd / "run.sqlite"
        if pg:
            db = "staging_retry_" + mode.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
        args = ["materialize", source, "--artifact-root", cas]
        if mode == "placed-transient":
            placement = cwd / "placement.json"
            placement.write_text(json.dumps(POLICY), encoding="utf-8")
            args += ["--placement", placement]
        workspace_blobs = lambda: sorted(  # noqa: E731
            path.name for path in cas.glob("*/blob-*") if path.is_file()
        )

        if mode in ("transient", "placed-transient"):
            started = time.monotonic()
            report = json.loads(invoke(mode, args, db, cwd))
            elapsed = time.monotonic() - started
            incarnations = (
                check_placement(report.pop("placement")) if mode != "transient" else None
            )
            check_report(report, FIRST, "succeeded")
            check_artifacts(report["materializations"], cas)
            check_effects(cwd, {"producer": 2})
            require(
                mode != "transient" or elapsed > LEASE_S,
                "the retried attempt did not outlive one lease",
            )
            attempts, audit, observed, reservations, receipts = native(db, pg)
            require(
                [epoch for epoch, *_ in attempts] == [1, 2]
                and attempts[0][1] != attempts[1][1]
                and attempts[0][2] == attempts[1][2],
                f"expected two attempts with new fences on one worker: {attempts}",
            )
            require(
                [row[3] for row in attempts]
                == ([1, 1] if incarnations else [None, None])
                and (not incarnations or attempts[1][2] == incarnations["writer"]),
                f"the retry left the admitted placement: {attempts}",
            )
            require(audit == [(1, DELAY_MS)], f"wrong retained retry audit: {audit}")
            require(pg or observed == [attempts[0][1]], "staging observation not retained")
            require(
                reservations == [("producer", 1, True)],
                f"retry did not keep and release the one original reservation: {reservations}",
            )
            commit = f"local:{attempts[1][1]}"
            require(
                receipts == [(commit, True)]
                and {row["commit"] for row in report["materializations"].values()}
                == {commit},
                "the batch was not published once by the retried fence",
            )
            before = snapshot(db)
            inspect(mode, db, "succeeded")
            require(snapshot(db) == before, "inspection changed the store")
            invoke(mode, args, db, cwd, code=2)
            require(snapshot(db) == before, "a second materialize changed the store")
            continue

        if mode == "persistent":
            require(
                not invoke(mode, args, db, cwd,
                           code=2, error=STAGING_ERROR),
                "a staging failure returned a completion report",
            )
            check_effects(cwd, {"producer": 2})
            [blob] = workspace_blobs()
            require(
                blob == f"blob-{hashlib.sha256(PAYLOADS[FIRST]).hexdigest()}",
                "expected only the first output's blob",
            )
            attempts, audit, observed, reservations, receipts = native(db, pg)
            require([epoch for epoch, *_ in attempts] == [1, 2], f"{attempts}")
            require(audit == [(1, DELAY_MS)], f"a spent budget retried again: {audit}")
            require(
                pg or observed == sorted(row[1] for row in attempts),
                "both staging errors were not observed on their own fences",
            )
            require(
                reservations == [("producer", 1, False)] and not receipts,
                "a failed retry released scope or accepted an outcome",
            )
            inspect(mode, db, "in_flight")
            continue

        if mode == "invalid":
            report = json.loads(
                invoke(mode, args, db, cwd, code=1)
            )
            check_report(report, FIRST, "failed")
            check_effects(cwd, {"producer": 1})
            require(not workspace_blobs(), "an invalid bundle staged bytes")
            attempts, audit, observed, reservations, receipts = native(db, pg)
            require(
                len(attempts) == 1 and not audit and not observed,
                "a definitive failure spent the staging retry",
            )
            # A failed receipt retains the whole-batch reservation, as without retry.
            require(
                reservations == [("producer", 1, False)]
                and receipts == [(f"local:{attempts[0][1]}", False)],
                "a definitive failure was not accepted once",
            )
            inspect(mode, db, "failed")
            continue

        assert mode == "lease-loss"
        pid_file, go = cwd / "runner.pid", cwd / "go"
        process = subprocess.Popen(
            [flow, *args, *backend(db)], cwd=cwd, env=invoke_env(db),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 60
            while not pid_file.exists():
                require(process.poll() is None, "runner exited before the producer ran")
                require(time.monotonic() < deadline, "producer did not start")
                time.sleep(0.05)
            runner = int(pid_file.read_text(encoding="ascii"))
            require(
                Path(f"/proc/{runner}/exe").resolve().name == "flow-local",
                "the producer's parent is not the installed native runner",
            )
            os.kill(runner, signal.SIGSTOP)
            try:
                time.sleep(LEASE_S + 3)
            finally:
                os.kill(runner, signal.SIGCONT)
            go.write_text("", encoding="ascii")
            stdout, _ = process.communicate(timeout=120)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
        require(process.returncode == 2 and not stdout,
                f"lost lease did not stop without a report: {process.returncode}")
        check_effects(cwd, {"producer": 1})
        attempts, audit, observed, reservations, receipts = native(db, pg)
        require(
            len(attempts) == 1 and not audit and not observed,
            "a lost lease spent the staging retry",
        )
        require(
            reservations == [("producer", 1, False)] and not receipts,
            "the fenced original attempt published after losing its lease",
        )
        inspect(mode, db, "held")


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
        with tempfile.TemporaryDirectory(prefix="rf-stagingretry-") as tmp:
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
            f"FAIL installed materialization staging retry ({backend}): {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed materialization staging retry ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
