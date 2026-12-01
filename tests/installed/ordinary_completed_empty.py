"""Verify explicit completed-empty asset coverage using an installed SQLite wheel."""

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

from local_preview import ROOT, check_report, command, db_snapshot, require
from ordinary_materialization import ASSET, receipts
from ordinary_rerun import check_effects, install

DECLARATION = f'@task(assets=["{ASSET}"])'
SOURCE = '''\
"""Installed selected-rerun fixture: import probe 86d71120."""

import os
import sqlite3
from contextlib import closing
from pathlib import Path

from flow_sdk.local import task, COMPLETED_EMPTY


@task(assets=["namespace:key"])
def producer():
    if Path("check-live-scope").exists():
        # Observe, never write, the native state before the body effect.
        with closing(sqlite3.connect("file:run.sqlite?mode=ro", uri=True)) as con:
            assert con.execute("SELECT released FROM write_reservation").fetchall() == [(0,)]
            assert con.execute("SELECT kind, slice FROM declared_write").fetchall() == [("asset", "")]
            assert not con.execute("SELECT commit_id FROM accepted").fetchall()
            assert not con.execute("SELECT commit_id FROM outcome_outbox").fetchall()
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"producer\\n")
        effect.flush()
        os.fsync(effect.fileno())
    return COMPLETED_EMPTY
'''

SDK = """\
import json
import sys

from flow_sdk.local import (
    LocalCommandError, LocalRunIncomplete, inspect_materialization, materialize,
)

verb, source_or_asset, db, *options = sys.argv[1:]
try:
    if verb == "materialize":
        result = materialize(source_or_asset, db or None, completed_empty=True,
                             **(json.loads(options[0]) if options else {}))
    else:
        assert verb == "inspect"
        result = inspect_materialization(source_or_asset, db)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(exc.returncode)
except ValueError as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
except LocalCommandError as exc:
    print(exc, file=sys.stderr)
    sys.exit(2 if not options else 3)  # Invalid SDK options must refuse before native.
print(json.dumps(result))
"""


def content_id(domain, payload):
    # All identity strings in this fixture are ASCII. Thus sorting by the
    # native UTF-16 order is equivalent to sorting Python strings.
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    name = domain.encode()
    framed = b"localflow\0\0\1" + len(name).to_bytes(2, "big") + name
    return (
        f"{domain}:sha256:"
        + hashlib.sha256(framed + len(body).to_bytes(8, "big") + body).hexdigest()
    )


def report_shape(report, status):
    expected = {"version": 1, "task": "producer", "asset": ASSET, "status": status}
    commit = None
    if status == "succeeded":
        evidence = report["completed_empty"]
        require(evidence.keys() == {"commit"}, "wrong completed-empty evidence fields")
        commit = evidence["commit"]
        require(isinstance(commit, str) and commit, "missing accepted commit identity")
        expected["completed_empty"] = {"commit": commit}
    require(report == expected and type(report["version"]) is int, "wrong empty report")
    return commit


def check_native(db, status, commit):
    """Read only: join the reported commit and coverage to the exact write scope."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        [(run, revision, task, epoch, count, outputs)] = con.execute(
            "SELECT run, revision, task, epoch, scope_count, required_outputs FROM invocation"
        )
        identity = (run, revision, task, epoch)
        require(task == "producer" and epoch == count == 1, "wrong scoped invocation")
        namespace, path = ASSET.split(":")
        key = content_id("asset_key", {"namespace": namespace, "path": path.split("/")})
        coordinate = content_id(
            "asset_coordinate",
            {
                "asset_key_id": key,
                "scope": {
                    "name": ["local_preview"],
                    "account_scope": "local",
                    "resource_scope": "preview",
                },
                "partition": None,
            },
        )
        [slot] = json.loads(outputs)
        require(
            slot == {"asset": key, "coordinate": coordinate, "binding": slot["binding"]}
            and re.fullmatch(r"asset_binding:sha256:[0-9a-f]{64}", slot["binding"]),
            "wrong required asset or unpartitioned coordinate",
        )
        require(
            con.execute(
                "SELECT run, revision, task, kind, name, slice FROM declared_write"
            ).fetchall()
            == [(*identity[:3], "asset", key, "")],
            "wrong declared write scope",
        )
        require(
            con.execute(
                "SELECT run, revision, task, epoch, generation, released FROM write_reservation"
            ).fetchall()
            == [(*identity, 1, int(status == "succeeded"))],
            "wrong reserved scope or release state",
        )
        accepted = con.execute(
            "SELECT run, revision, task, epoch, commit_id, succeeded, bundle FROM accepted"
        ).fetchall()
        outbox = con.execute("SELECT commit_id, pending FROM outcome_outbox").fetchall()
        if status == "held":
            require(
                not accepted and not outbox, "worker loss created a terminal outcome"
            )
            return
        [(a_run, a_rev, a_task, a_epoch, stored_commit, succeeded, bundle)] = accepted
        require(
            (a_run, a_rev, a_task, a_epoch) == identity, "receipt for another attempt"
        )
        require(outbox == [(stored_commit, 1)], "missing exact pending outbox entry")
        if status == "failed":
            require(succeeded == 0 and bundle is None, "failure retained coverage")
            return
        [(workspace,)] = con.execute("SELECT namespace FROM deployment")
        require(succeeded == 1 and stored_commit == commit, "wrong accepted receipt")
        require(
            json.loads(bundle)
            == {
                "format": "result-bundle-v1",
                "workspace": workspace,
                "status": "SUCCEEDED",
                "returned": None,
                "outputs": [
                    {
                        "kind": "completed_empty",
                        "coordinate": coordinate,
                        "binding": slot["binding"],
                    }
                ],
                "checks": [],
            },
            "receipt did not accept exactly completed-empty coverage",
        )


def check_journey(root, flow, python, env):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "empty_sdk.py"
    driver.write_text(SDK, encoding="utf-8")
    sdk = [python, "-I", driver]

    def case(label, text=SOURCE):
        cwd = root / label
        cwd.mkdir()
        source = cwd / "dag.py"
        source.write_text(text, encoding="utf-8")
        return cwd, source, cwd / "run.sqlite"

    def invoke(label, argv, cwd=operator, *, code=0):
        return command(label, argv, cwd, env, code=code)

    def empty_cli(source, db):
        return [flow, "local", "materialize", source, "--db", db, "--completed-empty"]

    def inspect_cli(db, asset=ASSET):
        return [flow, "inspect-materialization", asset, "--db", db]

    def refused(label, argv, cwd=operator):
        require(not invoke(label, argv, cwd, code=2), f"{label}: unexpected report")

    def snapshot(db):
        return db_snapshot(db, ignore_empty_wal=True)

    missing = operator / "missing.sqlite"
    refused("inspect missing DB", inspect_cli(missing))
    require(set(operator.iterdir()) == {driver}, "inspection created a missing DB")

    returns = {
        "cli": "return COMPLETED_EMPTY",
        "sdk": "return COMPLETED_EMPTY",
        "none": "return None",
        "zero-bytes": "return b''",
        "exception": 'raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")',
        "loss": "os._exit(23)",
    }
    for label, body in returns.items():
        cwd, source, db = case(label, SOURCE.replace("return COMPLETED_EMPTY", body))
        probe = cwd / "check-live-scope"
        if label in ("cli", "sdk"):
            probe.touch()
            status, code = "succeeded", 0
        elif label == "loss":
            status, code = "held", 2
        else:
            status, code = "failed", 1
        argv = (
            [*sdk, "materialize", source, db]
            if label in ("sdk", "none")
            else empty_cli(source, db)
        )
        stdout = invoke(label, argv, cwd, code=code)
        check_effects(cwd, {"producer": 1})
        if label == "loss":
            require(not stdout, "loss reported a completed execution")
            run_report = None
        else:
            run_report = json.loads(stdout)
        report = json.loads(invoke(f"inspect {label}", inspect_cli(db)))
        commit = report_shape(report, status)
        require(
            run_report is None or report == run_report, "execution/inspection mismatch"
        )
        before = snapshot(db)
        check_native(db, status, commit)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe the body module")

        refused(f"repeat {label}", argv, cwd)
        refused(f"resume {label}", [flow, "resume", source, "--db", db], cwd)
        refused(f"recover {label}", [flow, "recovery-status", "--db", db])
        require(snapshot(db) == before, "refusal changed durable state")
        source.unlink()
        db.chmod(0o400)
        for reader in (inspect_cli(db), [*sdk, "inspect", ASSET, db]):
            require(
                json.loads(invoke("source-free inspect", reader)) == report,
                "offline inspection changed retained evidence",
            )
        refused("unknown asset", inspect_cli(db, "namespace:unknown"))
        require(snapshot(db) == before, "inspection changed durable state")
        require(
            (cwd / "source-imports").read_bytes() == imports, "source was reimported"
        )
        check_effects(cwd, {"producer": 1})
        expected_files = {db, cwd / "source-imports", cwd / "producer.effect"}
        if probe.exists():
            expected_files.add(probe)
        require(
            set(cwd.iterdir())
            - {db.with_suffix(".sqlite-wal"), db.with_suffix(".sqlite-shm")}
            == expected_files,
            "unexpected artifact or other file in empty mode",
        )

    cwd, source, db = case("preflight")
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    expected_files = {source, cas}
    for argv in (
        [flow, "local", "materialize", source, "--postgres", "--completed-empty"],
        [*empty_cli(source, db), "--artifact-root", cas],
        [*empty_cli(source, db), "--asset", ASSET],
        [*empty_cli(source, db), "--asset", ASSET, "--asset", "namespace:other"],
        [*empty_cli(source, db), "--dry-run", "--asset", ASSET],
        [*empty_cli(source, db), "--placement", cwd / "placement.json"],
        [*empty_cli(source, db), "--workers", "2"],
        [*sdk, "materialize", source, "", '{"postgres":true}'],
        [*sdk, "materialize", source, db, json.dumps({"artifact_root": str(cas)})],
        [*sdk, "materialize", source, db, json.dumps({"asset": ASSET})],
    ):
        refused("unsupported empty-mode options", argv, cwd)
        require(
            set(cwd.iterdir()) == expected_files and not list(cas.iterdir()),
            "option refusal imported source or changed storage",
        )

    seed = "\n\n@task\ndef seed():\n    return None\n"
    unsupported = {
        "no-asset": SOURCE.replace(DECLARATION, "@task"),
        "two-assets": SOURCE.replace(
            DECLARATION, f'@task(assets=["{ASSET}", "namespace:other"])'
        ),
        "extra-task": SOURCE + seed,
        "retry": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', retry={"delay_ms": 1})'
        ),
        "control-edge": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', after=["seed"])'
        )
        + seed,
        "input-edge": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', inputs={"value": "seed"})'
        ).replace("def producer():", "def producer(value):")
        + seed,
        "subsettable": SOURCE.replace(
            DECLARATION,
            f'@task(assets=["{ASSET}", "namespace:other"], subsettable=True)',
        ).replace("def producer():", "def producer(requested_asset):"),
    }
    for label, text in unsupported.items():
        cwd, source, db = case(label, text)
        preview = (
            [flow, "materialize", source, "--dry-run", "--asset", ASSET]
            if label == "subsettable"
            else [flow, "plan", source]
        )
        invoke(f"static plan {label}", preview, cwd)
        refused(label, empty_cli(source, db), cwd)
        if label == "subsettable":
            refused(
                "select a real subset", [*empty_cli(source, db), "--asset", ASSET], cwd
            )
        require(set(cwd.iterdir()) == {source}, f"{label}: source or DB side effects")

    # Reuse the same explicit asset declaration: without this completion
    # contract None is an ordinary value, and zero bytes are materializable.
    cwd, source, db = case(
        "ordinary-null", SOURCE.replace("return COMPLETED_EMPTY", "return None")
    )
    check_report(
        invoke("ordinary None", [flow, "run", source, "--db", db], cwd),
        {"producer": ("succeeded", None)},
    )
    refused("ordinary None has no asset evidence", inspect_cli(db))
    before = snapshot(db)
    refused("ordinary DB cannot acquire empty coverage", empty_cli(source, db), cwd)
    require(snapshot(db) == before, "occupied ordinary DB changed")
    check_effects(cwd, {"producer": 1})

    cwd, source, db = case(
        "materialized-zero-bytes",
        SOURCE.replace("return COMPLETED_EMPTY", "return b''"),
    )
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    report = json.loads(
        invoke(
            "materialize zero bytes",
            [flow, "materialize", source, "--db", db, "--artifact-root", cas],
            cwd,
        )
    )
    require(
        report.keys() == {"version", "task", "asset", "status", "materialization"}
        and report["status"] == "succeeded",
        "zero-byte artifact conflated with empty coverage",
    )
    ref = report["materialization"]["artifact"]
    digest = hashlib.sha256(b"").hexdigest()
    require(
        ref["blob_digest"] == f"sha256:{digest}"
        and ref["byte_count"] == "0"
        and (cas / ref["workspace_id"] / f"blob-{digest}").read_bytes() == b"",
        "materialized empty-byte artifact not retained",
    )
    [(_, _, succeeded, bundle, pending)] = receipts(db)
    [output] = bundle["outputs"]
    require(
        succeeded == pending == 1
        and output["kind"] == "materialized"
        and output["artifact"] == ref,
        "zero bytes did not retain ordinary materialized coverage",
    )
    require(
        json.loads(invoke("inspect materialized bytes", inspect_cli(db))) == report,
        "materialized evidence did not survive reopen",
    )
    check_effects(cwd, {"producer": 1})
    require(set(operator.iterdir()) == {driver}, "inspection created operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-completed-empty-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            check_journey(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(
            f"FAIL installed ordinary completed-empty (SQLite): {exc}", file=sys.stderr
        )
        return 1
    print(f"PASS installed ordinary completed-empty (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
