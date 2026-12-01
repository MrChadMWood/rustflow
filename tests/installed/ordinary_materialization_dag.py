"""Verify the installed SQLite materialization DAG via flow and the public SDK."""

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, check_report, command, db_snapshot, require
from ordinary_materialization import receipts
from ordinary_rerun import check_effects, install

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


def check_receipts(db, expected, lost):
    rows = receipts(db)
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
        else:
            require(not bundle.get("outputs"), f"{task}: unexpected published assets")

    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        attempts = con.execute("SELECT task, epoch FROM attempt").fetchall()
        expected_attempts = set(expected) | ({lost} if lost else set())
        require(
            sorted(attempts) == sorted((task, 1) for task in expected_attempts),
            "unexpected dispatch, missing attempt, or attempted retry",
        )
        events = con.execute("SELECT commit_id FROM outcome_outbox").fetchall()
        require(
            set(events) == {(commit,) for _, commit, _, _, _ in rows},
            "extra outcome event",
        )
    return producer


def journey(root, flow, python, env):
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
        return cwd, source, db, cas

    def materialize(source, db, cas, *, via_sdk=False, pg=False):
        if via_sdk:
            return [*sdk, "materialize", source, "--postgres" if pg else db, cas]
        backend = ["--postgres"] if pg else ["--db", db]
        return [flow, "materialize", source, *backend, "--artifact-root", cas]

    def inspect(db, asset, *, via_sdk=False):
        if via_sdk:
            return [*sdk, "inspect-materialization", asset, db]
        return [flow, "inspect-materialization", asset, "--db", db]

    def invoke(label, argv, cwd=operator, *, code=0):
        return command(label, argv, cwd, env, code=code)

    cwd, source, db, cas = case("ordinary", text, "ordinary")
    check_report(
        invoke(
            "ordinary run",
            [flow, "run", source, "--db", db, "--artifact-root", cas],
            cwd,
        ),
        {
            task: ("succeeded", value)
            for task, value in {"producer": False, **VALUES}.items()
        },
    )
    check_effects(cwd, dict.fromkeys(("producer", *VALUES), 1))
    before = db_snapshot(db, ignore_empty_wal=True)
    require(
        not invoke("ordinary evidence absent", inspect(db, "ns:a"), code=2),
        "ordinary run published assets",
    )
    require(
        db_snapshot(db, ignore_empty_wal=True) == before,
        "ordinary inspection modified DB",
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
            mode, materialize(source, db, cas, via_sdk=via_sdk), cwd, code=code
        )
        if lost:
            require(not stdout, f"{mode}: uncertain execution returned a report")
        else:
            report = json.loads(stdout)
            check_downstream(report, downstream)
        receipt = check_receipts(db, terminal, lost)
        effects = dict.fromkeys(terminal, 1)
        for marker in filter(None, (lost, fault)):
            effects[marker] = 1
        check_effects(cwd, effects)
        # Reconstruct the producer view from public inspection when there was
        # no authoritative DAG report (even if the producer itself succeeded).
        producer = (
            json.loads(invoke(mode, inspect(db, "ns:a")))
            if lost
            else report["producer"]
        )
        check_producer(producer, cas, assets, producer_status, receipt)

        before = db_snapshot(db, ignore_empty_wal=True)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe execution")
        if mode in {"exact", "producer-loss", "single-branch-loss"}:
            for label, argv in (
                (
                    "ordinary resume",
                    [flow, "resume", source, "--db", db, "--artifact-root", cas],
                ),
                ("ordinary recovery", [flow, "recovery-status", "--db", db]),
            ):
                require(
                    not invoke(f"{mode}: {label}", argv, cwd, code=2),
                    f"{mode}: {label} accepted a materialization DAG",
                )
            require(
                db_snapshot(db, ignore_empty_wal=True) == before,
                f"{mode}: excluded lifecycle changed the database",
            )
        if mode == "single-branch-loss":
            retry_root = cwd / "unused-cas"
            retry_root.mkdir(mode=0o700)
            require(
                not invoke(
                    "occupied materialization",
                    materialize(source, db, retry_root),
                    cwd,
                    code=2,
                ),
                "occupied materialization returned a report",
            )
            require(not list(retry_root.iterdir()), "refusal initialized a second CAS")
        source.unlink()
        cas.rename(cwd / "offline-cas")
        for key in assets:
            for read_sdk in (False, True):
                persisted = json.loads(invoke(mode, inspect(db, key, via_sdk=read_sdk)))
                require(
                    persisted == {**producer, "asset": key},
                    f"{mode}/{key}: changed evidence",
                )
        require(
            not invoke(mode, inspect(db, "ns:unknown"), code=2),
            "undeclared key got evidence",
        )
        require(
            db_snapshot(db, ignore_empty_wal=True) == before,
            f"{mode}: inspection changed DB",
        )
        require(not cas.exists(), "inspection recreated CAS")
        require(
            (cwd / "source-imports").read_bytes() == imports,
            "inspection imported source",
        )
        check_effects(cwd, effects)

    independently_runnable = (
        '\n\n@task\ndef other():\n    mark("other")\n    return 1\n'
    )
    unsupported = {
        "independent": short + independently_runnable,
        "upstream": short.replace(
            SINGLE_DECLARATION, '@task(assets=["ns:a"], after=["other"])'
        )
        + independently_runnable,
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
        invoke(f"plan {label}", [flow, "plan", source], cwd)
        require(
            not invoke(label, materialize(source, db, cas), cwd, code=2),
            f"{label}: unexpected report",
        )
        require(
            set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
            f"{label}: refusal had effects",
        )

    # No PostgreSQL daemon is necessary: this DAG must be refused as a plan,
    # not because a connection to the well-formed private socket DSN failed.
    cwd, source, db, cas = case("postgres-refusal", text)
    pg_env = {**env, "RUSTFLOW_POSTGRES_DSN": f"host={cwd} dbname=unused user=unused"}
    for via_sdk in (False, True):
        result = subprocess.run(
            materialize(source, db, cas, pg=True, via_sdk=via_sdk),
            cwd=cwd,
            env=pg_env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        diagnostic = result.stderr.lower()
        require(
            result.returncode == 2
            and not result.stdout
            and "requires sqlite" in diagnostic
            and ("dag" in diagnostic or "multi-task" in diagnostic),
            f"PostgreSQL DAG had no explicit refusal (exit {result.returncode})",
        )
    require(
        set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
        "PostgreSQL refusal had effects",
    )
    require(set(operator.iterdir()) == {driver}, "inspection created operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-matdag-") as temp:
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
        print(f"FAIL installed ordinary materialization DAG: {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary materialization DAG: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
