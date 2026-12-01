"""Verify explicit ordinary materialization against an installed SQLite wheel."""

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_rerun import check_effects, install

ASSET = "namespace:key"
PAYLOAD = bytes(range(256)) * 8  # Every octet, exactly at the 2048-byte limit.


def check_artifact(ref, cas):
    workspace = ref["workspace_id"]
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    require(
        isinstance(workspace, str) and re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and ref == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(PAYLOAD)),
        },
        "incorrect local artifact reference or raw data in report",
    )
    blob = cas / workspace / f"blob-{digest}"
    require(blob.read_bytes() == PAYLOAD, "CAS did not persist the exact bytes")
    require(list(cas.glob("*/blob-*")) == [blob], "unexpected CAS blobs")


def receipts(db):
    # Supplement the public report with a read-only oracle over native acceptance.
    # Never synthesize claims or inject a failure into the installed database.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return [
            (task, commit, succeeded, json.loads(bundle) if bundle else {}, pending)
            for task, commit, succeeded, bundle, pending in con.execute(
                "SELECT a.task, a.commit_id, a.succeeded, a.bundle, o.pending "
                "FROM accepted a LEFT JOIN outcome_outbox o USING (commit_id)"
            )
        ]


def check_report(report, status, *, published=False):
    expected = {"version": 1, "task": "producer", "asset": ASSET, "status": status}
    fields = {key: value for key, value in report.items() if key != "materialization"}
    require(
        fields == expected and type(report["version"]) is int,
        "wrong materialization report",
    )
    require(("materialization" in report) == published, "incorrect publication status")


def check_journey(root, flow, python, env):
    operator = root / "operator"
    operator.mkdir()
    sdk_driver = operator / "sdk.py"
    sdk_driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", sdk_driver]
    exact = (FIXTURES / "materialization.py").read_text(encoding="utf-8")

    def case(name, text=exact):
        cwd = root / name
        cwd.mkdir()
        source, db, cas = cwd / "dag.py", cwd / "run.sqlite", cwd / "cas"
        source.write_text(text, encoding="utf-8")
        cas.mkdir(mode=0o700)
        return cwd, source, db, cas

    def invoke(label, argv, cwd=operator, *, code=0):
        return command(label, argv, cwd, env, code=code)

    def materialize(source, db, cas):
        return [flow, "materialize", source, "--db", db, "--artifact-root", cas]

    def inspect(db, *, asset=ASSET, via_sdk=False):
        if via_sdk:
            return [*sdk, "inspect-materialization", asset, db]
        return [flow, "inspect-materialization", asset, "--db", db]

    def unchanged(db, before, label):
        require(db_snapshot(db, ignore_empty_wal=True) == before, f"{label}: changed durable DB")

    def no_evidence(db, *, asset=ASSET, via_sdk=False):
        out = invoke("inspect absent evidence", inspect(db, asset=asset, via_sdk=via_sdk), code=2)
        require(not out, "absent evidence reported a materialization")

    def refused(label, argv, cwd):
        require(not invoke(label, argv, cwd, code=2), f"{label}: unexpected report")

    missing = operator / "missing.sqlite"
    no_evidence(missing)
    require(set(operator.iterdir()) == {sdk_driver}, "inspection of missing DB created files")

    # The same declaration with the same bytes and CAS opt-in succeeds as an
    # ordinary run, but a returned ArtifactRef alone does not publish an asset.
    cwd, source, db, cas = case("ordinary")
    ordinary = json.loads(invoke("ordinary bytes run", [
        flow, "run", source, "--db", db, "--artifact-root", cas,
    ], cwd))
    row = ordinary["tasks"]["producer"]
    require(row["status"] == "succeeded" and "value" not in row, "ordinary artifact did not succeed")
    check_artifact(row["artifact"], cas)
    [(_, _, succeeded, bundle, _)] = receipts(db)
    require(succeeded == 1 and bundle["outputs"] == [], "ordinary run published an asset")
    before = db_snapshot(db, ignore_empty_wal=True)
    no_evidence(db)
    new_root = cwd / "unused-cas"
    new_root.mkdir(mode=0o700)
    refused("occupied ordinary database", materialize(source, db, new_root), cwd)
    require(not list(new_root.iterdir()), "occupied ordinary database initialized artifact root")
    unchanged(db, before, "ordinary evidence inspection")
    check_effects(cwd, {"producer": 1})

    identities = []
    for name, via_sdk in (("explicit-cli", False), ("explicit-sdk", True)):
        cwd, source, db, cas = case(name)
        argv = [*sdk, "materialize", source, db, cas] if via_sdk else materialize(source, db, cas)
        report = json.loads(invoke(name, argv, cwd))
        check_report(report, "succeeded", published=True)
        evidence = report["materialization"]
        require(evidence.keys() == {"id", "commit", "artifact"}, "wrong evidence fields")
        check_artifact(evidence["artifact"], cas)
        [(task, commit, succeeded, bundle, pending)] = receipts(db)
        require(
            task == "producer" and commit == evidence["commit"]
            and succeeded == 1 and pending == 1,
            "report must identify the accepted native receipt and pending outbox entry",
        )
        [output] = bundle["outputs"]
        require(
            output["kind"] == "materialized" and output["artifact"] == evidence["artifact"],
            "receipt does not bind the reported artifact as materialized output",
        )
        identity = hashlib.sha256(
            f"rustflow/native-materialization/v1\0{bundle['workspace']}\0{commit}\0{output['coordinate']}"
            .encode("utf-8")
        ).hexdigest()
        require(evidence["id"] == f"materialization:sha256:{identity}", "wrong materialization ID")
        identities.append(evidence["id"])

        before = db_snapshot(db, ignore_empty_wal=True)
        no_evidence(db, asset="namespace:unknown", via_sdk=via_sdk)
        require(
            json.loads(invoke("inspect online evidence", inspect(db))) == report,
            "online report differs",
        )
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe source execution")
        new_root = cwd / "unused-cas"
        new_root.mkdir(mode=0o700)
        refused("occupied database", materialize(source, db, new_root), cwd)
        require(not list(new_root.iterdir()), "occupied database initialized artifact root")
        unchanged(db, before, "occupied refusal")
        check_artifact(evidence["artifact"], cas)
        check_effects(cwd, {"producer": 1})

        # Both readers must retain exact accepted metadata without source or
        # available bytes. They are not artifact dereference or repair commands.
        source.unlink()
        cas.rename(cwd / "offline-cas")
        for read_sdk in (False, True):
            persisted = json.loads(invoke("source-free inspection", inspect(db, via_sdk=read_sdk)))
            require(persisted == report, "offline inspection changed accepted evidence")
            unchanged(db, before, "source-free inspection")
        require(not cas.exists(), "inspection recreated CAS")
        require(
            (cwd / "source-imports").read_bytes() == imports,
            "inspection/refusal imported source",
        )
        check_effects(cwd, {"producer": 1})
    require(len(set(identities)) == 2, "identical bytes collapsed two distinct publications")
    require(set(operator.iterdir()) == {sdk_driver}, "inspection created operator files")

    for mode, status, code in (
        ("wrong-type", "failed", 1),
        ("oversize", "failed", 1),
        ("exception", "failed", 1),
        ("loss", "held", 2),
    ):
        cwd, source, db, cas = case(mode)
        (cwd / mode).touch()
        argv = (
            [*sdk, "materialize", source, db, cas]
            if mode == "wrong-type" else materialize(source, db, cas)
        )
        stdout = invoke(mode, argv, cwd, code=code)
        if mode == "loss":
            require(not stdout, "lost execution returned a completion report")
        else:
            check_report(json.loads(stdout), status)
        check_effects(cwd, {"producer": 1})
        require(not list(cas.glob("*/blob-*")), f"{mode}: installed an unexpected blob")
        outcomes = receipts(db)
        if mode == "loss":
            require(not outcomes, "uncertain execution accepted a terminal receipt")
        else:
            [(task, _, succeeded, bundle, _)] = outcomes
            require(
                task == "producer" and succeeded == 0 and not bundle.get("outputs"),
                f"{mode}: wrong failure receipt or unexpected output evidence",
            )
        before = db_snapshot(db, ignore_empty_wal=True)
        source.unlink()
        for via_sdk in (False, True):
            persisted = json.loads(invoke(f"inspect {mode}", inspect(db, via_sdk=via_sdk)))
            check_report(persisted, status)
            if mode != "loss":
                require(persisted == json.loads(stdout), f"{mode}: evidence changed across reopen")
            unchanged(db, before, mode)
        check_effects(cwd, {"producer": 1})

    declaration = f'@task(assets=["{ASSET}"])'
    upstream = '\n\n@task\ndef seed():\n    Path("seed.effect").touch()\n    return 3\n'

    def with_option(option):
        return exact.replace(declaration, declaration[:-1] + ", " + option + ")")

    unsupported = {
        "no-output": exact.replace(declaration, "@task"),
        "many-outputs": exact.replace(f'["{ASSET}"]', f'["{ASSET}", "namespace:other"]'),
        "retry": with_option('retry={"delay_ms": 1}'),
        "multiple-tasks": exact + upstream,
        "control-edge": with_option('after=["seed"]') + upstream,
        "input": with_option('inputs={"arg": "seed"}').replace(
            "def producer():", "def producer(arg):"
        ) + upstream,
    }
    for label, source_text in unsupported.items():
        cwd, source, db, cas = case(label, source_text)
        # Verify these are real ordinary plans, not accidentally invalid sources.
        invoke(f"plan {label}", [flow, "plan", source], cwd)
        refused(label, materialize(source, db, cas), cwd)
        require(
            set(cwd.iterdir()) == {source, cas}, f"{label}: created DB, imported or executed source"
        )
        require(not list(cas.iterdir()), f"{label}: initialized artifact root")
    cwd, source, db, cas = case("relative-root")
    refused("relative artifact root", materialize(source, db, Path("cas")), cwd)
    require(set(cwd.iterdir()) == {source, cas}, "relative root refusal initialized execution")
    require(not list(cas.iterdir()), "relative root refusal initialized artifact root")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-materialize-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            flow, python = install(root, wheel, env)
            check_journey(root, flow, python, env)
    except (AssertionError, KeyError, OSError, sqlite3.Error, subprocess.TimeoutExpired, ValueError) as exc:
        print(f"FAIL installed ordinary materialization (SQLite): {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary materialization (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
