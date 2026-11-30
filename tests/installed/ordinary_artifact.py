"""Verify bounded ordinary artifacts against an installed SQLite preview wheel."""

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require
from ordinary_rerun import check_effects, check_plan, facts, install

PAYLOAD = bytes(range(256)) * 8  # All octet values, at the exact 2048-byte limit.

DAG = """\
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as marker:
        marker.write(name + "\\n")


@task
def producer():
    record("producer")
    return Path("producer-input").read_bytes()


@task
def flag():
    return False


@task
def nothing():
    return None


@task(inputs={"data": "producer", "flag_value": "flag", "empty_value": "nothing"})
def consumer(data, flag_value, empty_value):
    record("consumer")
    if type(data) is not bytes or data != bytes(range(256)) * 8:
        raise ValueError("consumer did not receive the exact bytes")
    if flag_value is not False or empty_value is not None:
        raise ValueError("consumer did not receive the exact scalars")
    record("verified")
    if not Path("ready").exists():
        raise ValueError("fixture failure before the external marker")
    return len(data)
"""

SDK = """\
import json
import sys

from flow_sdk.local import LocalCommandError, LocalRunIncomplete, inspect, rerun, run

verb, *args = sys.argv[1:]
try:
    if verb == "inspect":
        report = inspect(args[0])
    elif verb == "run":
        source, db, root = args
        report = run(source, db, workers=2, artifact_root=root)
    elif verb == "rerun":
        source, parent, db, root = args
        report = rerun(source, parent, ["consumer"], db, artifact_root=root)
    else:
        assert verb == "postgres"
        source, root = args
        try:
            run(source, postgres=True, artifact_root=root)
        except (ValueError, LocalCommandError) as exc:
            diagnostic = str(exc).lower()
            if "artifact" not in diagnostic or not (
                "sqlite" in diagnostic or "postgres" in diagnostic
            ):
                raise
            sys.exit(2)
        raise AssertionError("PostgreSQL accepted local artifact opt-in")
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(1)
print(json.dumps(report))
"""

SCALARS = {"flag": ("succeeded", False), "nothing": ("succeeded", None)}


def check_original(report):
    # Reuse the strict scalar/status checks on the rest of the report.
    tasks = report["tasks"].copy()
    row = tasks.pop("producer")
    require(
        row.keys() - {"worker"} == {"status", "artifact"}
        and row["status"] == "succeeded"
        and ("worker" not in row or isinstance(row["worker"], str)),
        "producer must report a succeeded artifact, not an inline value",
    )
    ref = row["artifact"]
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    workspace = ref["workspace_id"]
    require(
        isinstance(workspace, str)
        and re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and ref
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(PAYLOAD)),
        },
        f"invalid local ArtifactRef: {ref!r}",
    )
    check_report(
        json.dumps({**report, "tasks": tasks}),
        {**SCALARS, "consumer": ("failed", NO_VALUE)},
    )
    return Path(workspace) / f"blob-{digest}"


def check_journey(cwd, flow, python, env):
    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    payload = cwd / "producer-input"
    payload.write_bytes(PAYLOAD)
    parent = cwd / "parent.sqlite"
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    sdk = [python, "-I", "-c", SDK]

    def invoke(label, argv, *, code=0):
        return command(label, argv, cwd, env, code=code)

    original = json.loads(
        invoke("SDK opt-in run", [*sdk, "run", source, parent, cas], code=1)
    )
    blob = cas / check_original(original)
    require(blob.read_bytes() == PAYLOAD, "CAS did not persist the exact bytes")
    effects = {"producer": 1, "consumer": 1, "verified": 1}
    check_effects(cwd, effects)
    retained = db_snapshot(parent, ignore_empty_wal=True)
    identity, _, revision, receipts = facts(parent)
    require(receipts.keys() == {"producer", *SCALARS}, "incorrect parent successes")
    reused = {"consumer": receipts}

    # Change inputs external to the unchanged DAG. Recomputing the producer
    # would now return different bytes; the repaired consumer can succeed.
    payload.write_bytes(b"different bytes on producer re-execution")
    (cwd / "ready").touch()
    select = [flow, "rerun", source, "--from-db", parent, "--task", "consumer"]
    target = cwd / "target.sqlite"
    cli_rerun = [*select, "--db", target]
    with_root = [*cli_rerun, "--artifact-root", cas]

    def refuse(label, argv):
        require(not invoke(label, argv, code=2), f"{label} returned a report")
        require(not list(cwd.glob(f"{target.name}*")), f"{label} created a target")
        check_effects(cwd, effects)
        require(
            db_snapshot(parent, ignore_empty_wal=True) == retained,
            f"{label} changed the parent",
        )

    refuse("retained artifact without opt-in", cli_rerun)
    wrong_root = cwd / "other-cas"
    wrong_root.mkdir(mode=0o700)
    refuse(
        "retained artifact in incompatible root",
        [*cli_rerun, "--artifact-root", wrong_root],
    )
    saved = cwd / "saved-blob"
    blob.rename(saved)
    try:
        refuse("missing retained artifact", with_root)
        # Keep size and permissions valid so checked content, not just metadata,
        # is required to catch this corruption.
        blob.write_bytes(bytes([PAYLOAD[0] ^ 1]) + PAYLOAD[1:])
        blob.chmod(0o400)
        refuse("corrupt retained artifact", with_root)
    finally:
        saved.replace(blob)

    plan = json.loads(
        invoke("CLI artifact dry-run", [*select, "--dry-run", "--artifact-root", cas])
    )
    lineage = check_plan(plan, identity, revision, ["consumer"], reused)
    require(not list(cwd.glob(f"{target.name}*")), "dry-run created a target")
    check_effects(cwd, effects)
    sdk_target = cwd / "sdk-target.sqlite"
    reports = {parent: original}
    for db, argv in (
        (target, with_root),
        (sdk_target, [*sdk, "rerun", source, parent, sdk_target, cas]),
    ):
        report = json.loads(invoke(f"selected rerun to {db.name}", argv))
        reports[db] = report.copy()
        require(
            report.pop("rerun") == lineage, "rerun did not bind exact parent receipts"
        )
        check_report(json.dumps(report), {"consumer": ("succeeded", len(PAYLOAD))})
        effects["consumer"] += 1
        effects["verified"] += 1
        check_effects(cwd, effects)
        require(blob.read_bytes() == PAYLOAD, "rerun changed the accepted artifact")

    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained, "rerun changed parent"
    )
    blob.rename(saved)
    try:
        report = invoke(
            "resume without a pending byte consumer",
            [flow, "resume", source, "--db", parent, "--artifact-root", cas],
            code=1,
        )
        require(json.loads(report) == original, "missing terminal bytes changed resume")
        check_effects(cwd, effects)
    finally:
        saved.replace(blob)
    saved_dbs = {db: db_snapshot(db, ignore_empty_wal=True) for db in reports}
    source.unlink()
    cas.rename(cwd / "unavailable-cas")
    for db, report in reports.items():
        for argv in ([flow, "inspect", "--db", db], [*sdk, "inspect", db]):
            require(
                json.loads(invoke("passive inspect with CAS unavailable", argv))
                == report,
                f"passive inspect altered the report for {db.name}",
            )
        require(
            db_snapshot(db, ignore_empty_wal=True) == saved_dbs[db],
            f"inspect changed {db.name}",
        )
    require(not cas.exists(), "inspect recreated the unavailable CAS")
    check_effects(cwd, effects)


def check_bounds(cwd, flow, python, env):
    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    payload = cwd / "producer-input"
    payload.write_bytes(PAYLOAD)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    cli = [flow, "run", source]
    # No PostgreSQL server or DSN is needed: the SDK must refuse the combination
    # specifically, not report a missing DSN or attempt to run the body.
    require(
        not command(
            "CLI PostgreSQL artifact opt-in refused",
            [*cli, "--postgres", "--artifact-root", cas],
            cwd,
            env,
            code=2,
        ),
        "CLI PostgreSQL opt-in returned a report",
    )
    command(
        "SDK PostgreSQL artifact opt-in refused",
        [python, "-I", "-c", SDK, "postgres", source, cas],
        cwd,
        env,
        code=2,
    )
    check_effects(cwd, {})
    require(not list(cas.iterdir()), "PostgreSQL opt-in modified the CAS")

    expected = {
        **SCALARS,
        "producer": ("failed", NO_VALUE),
        "consumer": ("blocked", NO_VALUE),
    }
    check_report(
        command(
            "bytes without opt-in", [*cli, "--db", cwd / "off.sqlite"], cwd, env, code=1
        ),
        expected,
    )
    payload.write_bytes(PAYLOAD + b"x")
    check_report(
        command(
            "oversized bytes with opt-in",
            [*cli, "--db", cwd / "over.sqlite", "--artifact-root", cas],
            cwd,
            env,
            code=1,
        ),
        expected,
    )
    check_effects(cwd, {"producer": 2})
    require(not list(cas.glob("*/blob-*")), "oversized return installed a CAS blob")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-artifact-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            for check in (check_journey, check_bounds):
                cwd = root / check.__name__
                cwd.mkdir()
                check(cwd, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary artifact (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary artifact (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
