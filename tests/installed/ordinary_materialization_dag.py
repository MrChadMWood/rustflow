"""Verify the installed materialization DAG on SQLite or socket-only PostgreSQL 16."""

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart, receipts
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

PAYLOADS = {
    "ns:a": bytes(range(256)) * 2,
    **{f"ns:{c}": c.encode() * 512 for c in "bcd"},
}
VALUES = {"a_branch": False, "z_sibling": None, "join": 42}
DECLARATION = '@task(assets=["ns:d", "ns:b", "ns:c", "ns:a"])'
SINGLE_DECLARATION = '@task(assets=["ns:a"])'
BRANCH = '@task(after=["producer"])\ndef a_branch():'


def check_producer(report, cas, assets, status, receipt):
    fields = {"version": 1, "task": "producer", "asset": "ns:a", "status": status}
    require(type(report["version"]) is int, "wrong producer report version type")
    if status != "succeeded":
        require(report == fields, "non-success reported publication evidence")
        require(not list(cas.glob("*/blob-*")), "non-success wrote a blob")
        return

    evidence_key = "materialization" if len(assets) == 1 else "materializations"
    require(
        report.keys() == fields.keys() | {evidence_key}, "wrong producer report fields"
    )
    require({k: report[k] for k in fields} == fields, "wrong producer report envelope")
    batch = report[evidence_key]
    if len(assets) == 1:
        batch = {"ns:a": batch}
    require(batch.keys() == assets.keys(), "wrong publication keys")
    commit, bundle = receipt
    blobs = set()
    reported_outputs = []
    for key, payload in assets.items():
        record = batch[key]
        require(record.keys() == {"id", "commit", "artifact"}, "wrong evidence fields")
        require(record["commit"] == commit, f"{key}: wrong receipt commit")
        digest = hashlib.sha256(payload).hexdigest()
        workspace = bundle["workspace"]
        ref = record["artifact"]
        require(
            ref
            == {
                "format": "artifact-ref-v1",
                "backend": "local",
                "workspace_id": workspace,
                "blob_digest": f"sha256:{digest}",
                "byte_count": str(len(payload)),
            },
            f"{key}: incorrect artifact reference",
        )
        [output] = [row for row in bundle["outputs"] if row["artifact"] == ref]
        require(output["kind"] == "materialized", f"{key}: wrong native output kind")
        reported_outputs.append(output)
        material = f"{workspace}\0{commit}\0{output['coordinate']}"
        identity = hashlib.sha256(
            f"rustflow/native-materialization/v1\0{material}".encode()
        )
        require(
            record["id"] == f"materialization:sha256:{identity.hexdigest()}",
            f"{key}: wrong publication ID",
        )
        blob = cas / workspace / f"blob-{digest}"
        require(blob.read_bytes() == payload, f"{key}: incorrect CAS bytes")
        blobs.add(blob)
    require(
        len(bundle["outputs"]) == len(reported_outputs), "extra native output evidence"
    )
    require(set(cas.glob("*/blob-*")) == blobs, "unexpected CAS blobs")


def check_downstream(report, statuses):
    require(
        report.keys() == {"version", "producer", "downstream"}
        and type(report["version"]) is int
        and report["version"] == 1,
        "wrong DAG report envelope",
    )
    downstream = report["downstream"]
    require(downstream.keys() == statuses.keys(), "wrong set of downstream tasks")
    for task, status in statuses.items():
        row = downstream[task]
        fields = {"status", "value"} if status == "succeeded" else {"status"}
        require(
            row.keys() == fields and row["status"] == status, f"{task}: wrong outcome"
        )
        if status == "succeeded":
            value = VALUES[task]
            require(
                type(row["value"]) is type(value) and row["value"] == value,
                f"{task}: lost scalar",
            )


def check_receipts(db, expected, lost, pg):
    rows = receipts(db, pg)
    require(
        {task: "succeeded" if ok else "failed" for task, _, ok, _, _ in rows}
        == expected
        and len(rows) == len(expected),
        "native receipts disagree with expected terminal tasks",
    )
    producer = None
    for task, commit, ok, bundle, pending in rows:
        require(pending == 1, f"{task}: receipt does not have a pending outbox row")
        if task == "producer" and ok:
            producer = (commit, bundle)
        elif not ok:
            require(bundle == {}, f"{task}: failed receipt retained a semantic bundle")
        else:
            require(not bundle.get("outputs"), f"{task}: unexpected published assets")

    if pg:
        attempts = [
            tuple(json.loads(row))
            for row in pg.sql(
                db, "SELECT json_build_array(task, epoch) FROM flow_native_v1.attempt"
            ).splitlines()
        ]
        events = set(
            pg.sql(db, "SELECT commit_id FROM flow_native_v1.outcome_outbox").splitlines()
        )
    else:
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            attempts = con.execute("SELECT task, epoch FROM attempt").fetchall()
            events = {
                commit for (commit,) in con.execute("SELECT commit_id FROM outcome_outbox")
            }
    expected_attempts = set(expected) | ({lost} if lost else set())
    require(
        sorted(attempts) == sorted((task, 1) for task in expected_attempts),
        "unexpected dispatch, missing attempt, or attempted retry",
    )
    require(events == {commit for _, commit, _, _, _ in rows}, "extra outcome event")
    return producer


def journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", driver]
    text = (FIXTURES / "materialization_dag.py").read_text(encoding="utf-8")
    short = text[: text.index('\n\n@task(after=["producer"])\ndef z_sibling():')]
    short = short.replace(DECLARATION, SINGLE_DECLARATION)

    def case(label, source_text, mode=None):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = cwd / "dag.py", cwd / "run.sqlite", cwd / "cas"
        source.write_text(source_text, encoding="utf-8")
        cas.mkdir(mode=0o700)
        if mode is not None:
            (cwd / "mode").write_text(mode, encoding="ascii")
        if pg:
            db = "materialization_dag_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
            if mode not in (None, "ordinary"):
                # The task environment is cleared by the engine. Give the fixture
                # only the disposable test reader's argv, not the engine DSN.
                reader = [
                    *map(str, pg.docker),
                    "exec", pg.name, "psql",
                    "-h", "/run/rustflow", "-U", "postgres", "-d", db,
                    "-q1XAt", "-v", "ON_ERROR_STOP=1",
                    "-c", "SET TRANSACTION READ ONLY",
                ]
                (cwd / "postgres-reader.json").write_text(
                    json.dumps(reader), encoding="utf-8"
                )
        return cwd, source, db, cas

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def materialize(source, db, cas, *, via_sdk=False):
        if via_sdk:
            return [*sdk, "materialize", source, "--postgres" if pg else db, cas]
        return [flow, "materialize", source, *backend(db), "--artifact-root", cas]

    def inspect(db, asset, *, via_sdk=False):
        if via_sdk:
            return [*sdk, "inspect-materialization", asset, "--postgres" if pg else db]
        return [flow, "inspect-materialization", asset, *backend(db)]

    def invoke(label, argv, db, cwd=operator, *, code=0):
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def enforce_read_only(db):
        if pg:
            pg.sql(
                "postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on"
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "not read-only",
            )

    # `rflow run` of the same declaration records all four assets on the
    # execution engine (declaring an asset is what records it).
    cwd, source, db, cas = case("ordinary", text, "ordinary")
    ordinary = invoke(
        "ordinary run",
        [flow, "run", source, *backend(db), "--artifact-root", cas],
        db,
        cwd,
    )
    check_report(
        ordinary,
        {"producer": ("succeeded", NO_VALUE), **{
            task: ("succeeded", value) for task, value in VALUES.items()
        }},
    )
    recorded = json.loads(ordinary)["tasks"]["producer"]["materializations"]
    require(sorted(recorded) == sorted(PAYLOADS), f"ordinary run recorded {sorted(recorded)}")
    check_effects(cwd, dict.fromkeys(("producer", *VALUES), 1))
    evidence = json.loads(invoke("ordinary evidence", inspect(db, "ns:a"), db))
    require(
        evidence["route"] == "engine"
        and evidence["materialization"]["digest"] == recorded["ns:a"]["digest"],
        f"inspect-materialization does not read the recorded asset: {evidence}",
    )

    for mode, via_sdk, code, producer_status, lost, fault in (
        ("exact", False, 0, "succeeded", None, None),
        ("single", True, 0, "succeeded", None, None),
        ("invalid-batch", False, 1, "failed", None, "invalid"),
        ("producer-raises", True, 1, "failed", None, "raised"),
        ("branch-raises", True, 1, "succeeded", None, "raised"),
        ("branch-bytes", False, 1, "succeeded", None, "nonscalar"),
        ("producer-loss", False, 2, "held", "producer", "lost"),
        ("single-branch-loss", True, 2, "succeeded", "a_branch", "lost"),
    ):
        single = mode.startswith("single")
        cwd, source, db, cas = case(mode, short if single else text, mode)
        assets = {"ns:a": PAYLOADS["ns:a"]} if single else PAYLOADS
        tasks = ("a_branch",) if single else tuple(VALUES)
        downstream = dict.fromkeys(
            tasks, "succeeded" if producer_status == "succeeded" else "blocked"
        )
        if mode in {"branch-raises", "branch-bytes"}:
            downstream.update(a_branch="failed", join="blocked")
        terminal = {"producer": producer_status} if lost != "producer" else {}
        terminal.update(
            (task, status)
            for task, status in downstream.items()
            if status != "blocked" and task != lost
        )

        stdout = invoke(
            mode, materialize(source, db, cas, via_sdk=via_sdk), db, cwd, code=code
        )
        if lost:
            require(not stdout, f"{mode}: uncertain execution returned a report")
        else:
            report = json.loads(stdout)
            check_downstream(report, downstream)
        receipt = check_receipts(db, terminal, lost, pg)
        effects = dict.fromkeys(terminal, 1)
        if mode in {"exact", "producer-raises", "branch-raises", "branch-bytes"}:
            effects["candidate_ready"] = 1
        for marker in filter(None, (lost, fault)):
            effects[marker] = 1
        check_effects(cwd, effects)
        # Reconstruct the producer view from public inspection when there was
        # no authoritative DAG report (even if the producer itself succeeded).
        producer = (
            json.loads(invoke(mode, inspect(db, "ns:a"), db))
            if lost
            else report["producer"]
        )
        check_producer(producer, cas, assets, producer_status, receipt)

        before = snapshot(db)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe execution")
        if mode in {"exact", "producer-loss", "single-branch-loss"}:
            for label, argv in (
                (
                    "ordinary resume",
                    [flow, "resume", source, *backend(db), "--artifact-root", cas],
                ),
                ("ordinary recovery", [flow, "recovery-status", *backend(db)]),
            ):
                require(
                    not invoke(f"{mode}: {label}", argv, db, cwd, code=2),
                    f"{mode}: {label} accepted a materialization DAG",
                )
            require(
                snapshot(db) == before,
                f"{mode}: excluded lifecycle changed the database",
            )
        if mode == "single-branch-loss":
            retry_root = cwd / "unused-cas"
            retry_root.mkdir(mode=0o700)
            require(
                not invoke(
                    "occupied materialization",
                    materialize(source, db, retry_root),
                    db,
                    cwd,
                    code=2,
                ),
                "occupied materialization returned a report",
            )
            require(not list(retry_root.iterdir()), "refusal initialized a second CAS")
            require(
                snapshot(db) == before, "occupied materialization changed the database"
            )
        source.unlink()
        cas.rename(cwd / "offline-cas")
        if pg and (lost or mode == "branch-raises"):
            pg.crash_and_reopen()
            after = snapshot(db)
            check_postgres_restart(before, after)
            before = after
        enforce_read_only(db)
        for key in assets:
            for read_sdk in (False, True):
                persisted = json.loads(
                    invoke(mode, inspect(db, key, via_sdk=read_sdk), db)
                )
                require(
                    persisted == {**producer, "asset": key},
                    f"{mode}/{key}: changed evidence",
                )
        require(
            not invoke(mode, inspect(db, "ns:unknown"), db, code=2),
            "undeclared key got evidence",
        )
        require(
            snapshot(db) == before,
            f"{mode}: inspection changed DB",
        )
        require(not cas.exists(), "inspection recreated CAS")
        require(
            (cwd / "source-imports").read_bytes() == imports,
            "inspection imported source",
        )
        check_effects(cwd, effects)

    if not pg:
        # This would yield the same valid batch as the successful control
        # before raising, but generator tasks are rejected during planning.
        marker = '    if current == "producer-raises":'
        require(text.count(marker) == 1, "generator probe did not locate producer")
        generator = text.replace(marker, "    yield candidate\n" + marker)
        cwd, source, db, cas = case("generator", generator, "producer-raises")
        result = subprocess.run(
            materialize(source, db, cas, via_sdk=True),
            cwd=cwd,
            env=env,
            capture_output=True,
        )
        require(
            result.returncode == 2
            and not result.stdout
            and re.fullmatch(
                rb"line \d+: generator tasks are unsupported\n", result.stderr
            ),
            "generator was not refused by the installed SDK planner",
        )
        require(
            set(cwd.iterdir()) == {source, cas, cwd / "mode"} and not list(cas.iterdir()),
            "generator refusal created state or executed task source",
        )

    independently_runnable = (
        '\n\n@task\ndef other():\n    mark("other")\n    return 1\n'
    )
    unsupported = {
        "independent": short + independently_runnable,
        "two-upstream": short.replace(
            SINGLE_DECLARATION, '@task(assets=["ns:a"], after=["other"])'
        )
        + independently_runnable.replace("@task", '@task(after=["seed"])')
        + '\n\n@task\ndef seed():\n    mark("seed")\n    return None\n',
        "two-producers": text.replace(
            BRANCH, '@task(after=["producer"], assets=["ns:e"])\ndef a_branch():'
        ),
        "data-edge": text.replace(
            BRANCH, '@task(inputs={"value": "producer"})\ndef a_branch(value):'
        ),
        "retry": text.replace(
            BRANCH, '@task(after=["producer"], retry={"delay_ms": 1})\ndef a_branch():'
        ),
        "five-tasks": text
        + independently_runnable.replace("@task", '@task(after=["join"])'),
        "five-assets": text.replace('"ns:d",', '"ns:e", "ns:d",'),
    }
    for label, variant in unsupported.items():
        cwd, source, db, cas = case(label, variant)
        if pg:
            before = snapshot(db)
        # A data input from a task that records several assets is refused
        # by the plan itself; every other variant is a valid plan.
        invoke(f"plan {label}", [flow, "plan", source], db, cwd,
               code=2 if label == "data-edge" else 0)
        for via_sdk in ((False, True) if pg else (False,)):
            require(
                not invoke(
                    label, materialize(source, db, cas, via_sdk=via_sdk), db, cwd, code=2
                ),
                f"{label}: unexpected report",
            )
        require(
            set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
            f"{label}: refusal had effects",
        )
        if pg:
            require(snapshot(db) == before, f"{label}: refusal initialized PostgreSQL")
    require(set(operator.iterdir()) == {driver}, "inspection created operator files")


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
        with tempfile.TemporaryDirectory(prefix="rf-matdag-") as temp:
            root = Path(temp).resolve()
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
        ValueError,
    ) as exc:
        print(f"FAIL installed ordinary materialization DAG ({backend}): {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary materialization DAG ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
