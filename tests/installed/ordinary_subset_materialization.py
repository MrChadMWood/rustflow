"""Exercise installed single-key subset materialization on SQLite (R32-S05)."""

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

from local_preview import FIXTURES, ROOT, SENTINELS, command, db_snapshot, require
from ordinary_materialization import receipts
from ordinary_multi_materialization import (
    FIRST,
    check_artifacts,
    check_native as check_batch_native,
    check_report as check_batch_report,
    content_id,
    slots,
)
from ordinary_rerun import check_effects, install

DECLARATION = '@task(assets=["ns:b", "ns:a"], subsettable=True)'
TWO = ["ns:a", "ns:b"]
FOUR = ["ns:a", "ns:b", "ns:c", "ns:d"]
UNKNOWN = "ns:unknown"


def check_report(report, asset, declared, requested, status):
    fields = {key: value for key, value in report.items() if key != "materialization"}
    require(
        type(report["version"]) is int
        and fields
        == {
            "version": 1,
            "task": "producer",
            "asset": asset,
            "status": status,
            "selection": {"declared_assets": declared, "requested_assets": [requested]},
        },
        f"{status}/{asset}: incorrect subset report envelope or selection",
    )
    require(
        ("materialization" in report) == (status == "succeeded"),
        f"{status}/{asset}: incorrect publication evidence",
    )


def check_native(db, cas, requested, report):
    # Inspect only; the installed engine must create the invocation and all evidence.
    asset, coordinate = slots([requested])[requested]
    succeeded = report["status"] == "succeeded"
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        [(task, revision, count, required, epoch, selection)] = con.execute(
            "SELECT task, revision, scope_count, required_outputs, epoch, "
            "preview_materialization_assets FROM invocation"
        )
        require((task, count, epoch) == ("producer", 1, 1), "wrong subset invocation")
        require(
            json.loads(selection) == report["selection"]
            and not list(
                con.execute("SELECT singleton FROM preview_materialization_dag")
            ),
            "native invocation did not pin the standalone subset selection",
        )
        binding = content_id(
            "asset_binding",
            {
                "preview": "local-materialization-v1",
                "coordinate": coordinate,
                "revision": revision,
                "task": task,
            },
        )
        require(
            json.loads(required)
            == [{"asset": asset, "coordinate": coordinate, "binding": binding}],
            "native invocation did not require exactly the selected output",
        )
        require(
            list(con.execute("SELECT task, kind, name, slice FROM declared_write"))
            == [(task, "asset", asset, "")],
            "write authority included an unrequested asset",
        )
        [(attempt, attempt_task, attempt_epoch)] = con.execute(
            "SELECT id, task, epoch FROM attempt"
        )
        require((attempt_task, attempt_epoch) == (task, 1), "wrong subset attempt")
        require(
            list(
                con.execute(
                    "SELECT task, epoch, generation, released FROM write_reservation"
                )
            )
            == [(task, 1, 1, int(succeeded))]
            and list(con.execute("SELECT highwater FROM write_generation")) == [(1,)],
            "expected one reservation with no sibling generation or early release",
        )
        require(
            list(con.execute("SELECT commit_id, pending FROM outcome_outbox"))
            == [(f"local:{attempt}", 1)],
            "expected one native outcome event",
        )
    [(receipt_task, commit, ok, bundle, pending)] = receipts(db)
    require(
        (receipt_task, commit, ok, pending)
        == (task, f"local:{attempt}", int(succeeded), 1),
        "wrong native subset receipt",
    )
    if not succeeded:
        require(
            not bundle and not list(cas.glob("*/blob-*")), "failure published output"
        )
        return

    key = requested.encode("ascii")
    payload = key + (bytes(range(256)) * 8)[: 2048 - len(key)]
    digest = hashlib.sha256(payload).hexdigest()
    workspace = bundle["workspace"]
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace), "invalid workspace"
    )
    artifact = {
        "format": "artifact-ref-v1",
        "backend": "local",
        "workspace_id": workspace,
        "blob_digest": f"sha256:{digest}",
        "byte_count": str(len(payload)),
    }
    identity = hashlib.sha256(
        f"rustflow/native-materialization/v1\0{workspace}\0{commit}\0{coordinate}".encode()
    ).hexdigest()
    require(
        report["materialization"]
        == {
            "id": f"materialization:sha256:{identity}",
            "commit": commit,
            "artifact": artifact,
        },
        "subset evidence did not bind the selected coordinate and exact receipt",
    )
    require(
        bundle["status"] == "SUCCEEDED"
        and bundle["returned"] is None
        and bundle["checks"] == []
        and bundle["outputs"]
        == [
            {
                "binding": binding,
                "coordinate": coordinate,
                "kind": "materialized",
                "artifact": artifact,
            }
        ],
        "native bundle did not publish exactly the selected output",
    )
    blob = cas / workspace / f"blob-{digest}"
    require(
        list(cas.glob("*/blob-*")) == [blob] and blob.read_bytes() == payload,
        "CAS did not contain solely the selected output's exact bytes",
    )


def journey(root, flow, python, env):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    shutil.copyfile(FIXTURES / "subset_materialization_sdk.py", driver)
    sdk = [python, "-I", driver]
    subset = (FIXTURES / "subset_materialization.py").read_text(encoding="utf-8")
    all_required = (FIXTURES / "multi_materialization.py").read_text(encoding="utf-8")

    def case(name, definition=subset):
        cwd = root / name
        cwd.mkdir()
        source, db, cas = cwd / "dag.py", cwd / "run.sqlite", cwd / "cas"
        source.write_text(definition, encoding="utf-8")
        return cwd, source, db, cas

    def materialize(route, source, backend, cas, asset):
        if route == "sdk":
            return [
                *sdk,
                "materialize",
                source,
                backend,
                cas,
                *([] if asset is None else [asset]),
            ]
        backend = [backend] if backend == "--postgres" else ["--db", backend]
        selection = [] if asset is None else ["--asset", asset]
        return [
            flow,
            "materialize",
            source,
            *backend,
            "--artifact-root",
            cas,
            *selection,
        ]

    def preview(route, source, asset):
        if route == "sdk":
            return [*sdk, "preview", source, asset]
        return [flow, "materialize", source, "--asset", asset, "--dry-run"]

    def inspect(route, db, asset):
        if route == "sdk":
            return [*sdk, "inspect-materialization", asset, db]
        return [flow, "inspect-materialization", asset, "--db", db]

    def untouched(cwd, source, cas=None):
        expected = {source} if cas is None else {source, cas}
        require(
            set(cwd.iterdir()) == expected and (cas is None or not list(cas.iterdir())),
            f"{cwd.name}: static/preflight operation created state or imported source",
        )

    for route, keys, requested, mode in (
        ("cli", TWO, "ns:b", "exact"),
        ("sdk", FOUR, "ns:c", "exact"),
        ("sdk", TWO, "ns:b", "bytearray"),
        ("cli", TWO, "ns:b", "mapping"),
        ("cli", TWO, "ns:b", "oversize"),
        ("sdk", TWO, "ns:b", "exception"),
    ):
        name = f"{route}-{mode}"
        definition = subset.replace('["ns:b", "ns:a"]', json.dumps(keys[::-1]))
        cwd, source, db, cas = case(name, definition)
        if mode == "exact":
            plan = json.loads(
                command(name, preview(route, source, requested), cwd, env)
            )
            require(
                type(plan["version"]) is int
                and plan
                == {
                    "version": 1,
                    "task": "producer",
                    "declared_assets": keys,
                    "requested_assets": [requested],
                    "impacted_assets": [requested],
                },
                f"{name}: wrong subset preview",
            )
            require(
                not command(name, preview(route, source, UNKNOWN), cwd, env, code=2),
                f"{name}: preview reported an unknown key",
            )
            untouched(cwd, source)
        cas.mkdir(mode=0o700)
        (cwd / "mode").write_text(mode, encoding="ascii")
        success = mode == "exact"
        report = json.loads(
            command(
                name,
                materialize(route, source, db, cas, requested),
                cwd,
                env,
                code=0 if success else 1,
            )
        )
        check_report(
            report, requested, keys, requested, "succeeded" if success else "failed"
        )
        calls = cwd / "requested-assets"
        require(
            calls.read_bytes() == f"{requested}\n".encode(),
            "wrong body argument or call count",
        )
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "import probe did not observe execution")
        check_native(db, cas, requested, report)

        before = db_snapshot(db, ignore_empty_wal=True)
        if route == "cli" and success:
            target = cwd / "rerun.sqlite"
            for verb, refusal in (
                (
                    "resume",
                    [flow, "resume", source, "--db", db, "--artifact-root", cas],
                ),
                (
                    "rerun",
                    [
                        flow,
                        "rerun",
                        source,
                        "--from-db",
                        db,
                        "--db",
                        target,
                        "--asset",
                        requested,
                        "--artifact-root",
                        cas,
                    ],
                ),
            ):
                require(
                    not command(verb, refusal, cwd, env, code=2),
                    f"{verb}: returned a report",
                )
            require(not list(cwd.glob("rerun.sqlite*")), "rerun initialized a target")
            require(
                db_snapshot(db, ignore_empty_wal=True) == before,
                "continuation or rerun changed the subset database",
            )
        source.unlink()
        cas.rename(cwd / "offline-cas")
        if route == "cli" and success:
            artifact = report["materialization"]["artifact"]
            copy = (
                cwd
                / "offline-cas"
                / artifact["workspace_id"]
                / ("blob-" + artifact["blob_digest"].removeprefix("sha256:"))
            )
            cas.mkdir(mode=0o700)
            require(
                not command(
                    "artifact-restore",
                    [
                        flow,
                        "artifact-restore",
                        "producer",
                        copy,
                        "--db",
                        db,
                        "--artifact-root",
                        cas,
                    ],
                    cwd,
                    env,
                    code=2,
                )
                and not list(cas.iterdir()),
                "artifact restore wrote subset publication state",
            )
            cas.rmdir()
        for reader in ("cli", "sdk"):
            for asset in keys:
                retained = json.loads(
                    command(name, inspect(reader, db, asset), operator, env)
                )
                if asset == requested:
                    require(
                        retained == report,
                        "retained selected report differs from execution",
                    )
                else:
                    check_report(retained, asset, keys, requested, "unrequested")
            require(
                not command(name, inspect(reader, db, UNKNOWN), operator, env, code=2),
                "inspection reported an unknown key",
            )
        require(
            db_snapshot(db, ignore_empty_wal=True) == before,
            "inspection changed durable state",
        )
        require(
            not source.exists() and not cas.exists(),
            "inspection recreated source or CAS",
        )
        require(
            (cwd / "source-imports").read_bytes() == imports
            and calls.read_bytes() == f"{requested}\n".encode(),
            "inspection imported source or reran the worker",
        )

    check_preflight(
        flow, python, env, case, materialize, untouched, subset, all_required
    )

    # Selecting a non-subsettable key is useful as a static preview, but it
    # cannot turn an all-required execution into a one-output execution.
    for route, mode in (("sdk", "exact"), ("cli", "partial")):
        cwd, source, db, cas = case(f"batch-{mode}", all_required)
        plan = json.loads(command(mode, preview(route, source, "ns:b"), cwd, env))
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
        untouched(cwd, source)
        cas.mkdir(mode=0o700)
        (cwd / "mode").write_text(mode, encoding="ascii")
        success = mode == "exact"
        report = json.loads(
            command(
                mode,
                materialize(route, source, db, cas, None),
                cwd,
                env,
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
        check_batch_native(db, None, status, batch)
        check_effects(cwd, {"producer": 1})

    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


def check_preflight(
    flow, python, env, case, materialize, untouched, subset, all_required
):
    extra = '\n\n@task\ndef extra():\n    Path("extra.effect").touch()\n    return 1\n'
    follower = extra.replace("@task\n", '@task(after=["producer"])\n')

    def option(text):
        return subset.replace(DECLARATION, DECLARATION[:-1] + f", {text})")

    with_input = (option('inputs={"value": "extra"}') + extra).replace(
        "def producer(requested_asset):", "def producer(requested_asset, value):"
    )
    with_after = option('after=["extra"]') + extra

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
                not command(
                    label,
                    materialize(route, source, db, cas, requested),
                    cwd,
                    env,
                    code=2,
                ),
                f"{route}/{label}: returned an execution report",
            )
            untouched(cwd, source, cas)

    cwd, source, db, _ = case("distributed-artifacts")
    for route in ("cli", "sdk"):
        require(
            not command(
                route,
                materialize(route, source, db, "s3://unused.example/subset", "ns:b"),
                cwd,
                env,
                code=2,
            ),
            "subset accepted a distributed artifact root",
        )
        untouched(cwd, source)

    cwd, source, db, cas = case("postgres-no-endpoint")
    cas.mkdir(mode=0o700)
    require("RUSTFLOW_POSTGRES_DSN" not in env, "PostgreSQL DSN must not be configured")
    for route in ("cli", "sdk"):
        result = subprocess.run(
            materialize(route, source, "--postgres", cas, "ns:b"),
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
            and any(word in result.stderr.lower() for word in ("sqlite", "subset")),
            f"{route}: did not refuse the subset backend before endpoint lookup",
        )
        untouched(cwd, source, cas)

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
                    "from flow_sdk import local; print(local.__file__)",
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

    def invoke_native(wire, cwd, backend, cas):
        return subprocess.run(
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
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )

    cwd, source, db, cas = case("native-valid")
    cas.mkdir(mode=0o700)
    (cwd / "mode").write_text("exact", encoding="ascii")
    result = invoke_native(frame, cwd, ["--db", db], cas)
    require(
        not any(
            token in result.stdout or token in result.stderr for token in SENTINELS
        ),
        "native execution leaked task output",
    )
    require(result.returncode == 0, f"native control failed: {result.stderr}")
    report = json.loads(result.stdout)
    check_report(report, "ns:b", TWO, "ns:b", "succeeded")
    check_native(db, cas, "ns:b", report)
    require(
        (cwd / "requested-assets").read_bytes() == b"ns:b\n",
        "native control ran wrong key",
    )

    wire_refusals = {
        "missing": {
            key: value for key, value in frame.items() if key != "requested_asset"
        },
        "unknown": {**frame, "requested_asset": UNKNOWN},
        "wrong-type": {**frame, "requested_asset": ["ns:b"]},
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
        "placement": {
            **frame,
            "placement": {"profiles": {"worker": {"capabilities": []}}},
        },
        "repair-source": {**frame, "repair_source": subset},
        "no-artifacts": {**frame, "artifacts": False},
    }
    for label, wire in wire_refusals.items():
        cwd, source, db, cas = case(f"native-{label}", wire["source"])
        cas.mkdir(mode=0o700)
        result = invoke_native(wire, cwd, ["--db", db], cas)
        require(
            result.returncode == 2 and not result.stdout, f"native accepted {label}"
        )
        untouched(cwd, source, cas)

    cwd, source, _, cas = case("native-postgres-no-endpoint")
    cas.mkdir(mode=0o700)
    result = invoke_native(frame, cwd, ["--postgres"], cas)
    require(
        result.returncode == 2 and not result.stdout and result.stderr,
        "native accepted a PostgreSQL subset request",
    )
    # The ordinary all-required native route still reaches endpoint resolution
    # with otherwise valid inputs. A missing endpoint must not mask subset refusal.
    batch = wire_refusals["no-capability"].copy()
    del batch["requested_asset"]
    control = invoke_native(batch, cwd, ["--postgres"], cas)
    require(
        control.returncode == 2
        and not control.stdout
        and "postgresql" in control.stderr.lower()
        and result.stderr != control.stderr,
        "native PostgreSQL subset refusal was indistinguishable from missing endpoint",
    )
    untouched(cwd, source, cas)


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
        with tempfile.TemporaryDirectory(prefix="rf-subsetmat-") as tmp:
            root = Path(tmp).resolve()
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
        print(f"FAIL installed ordinary subset materialization: {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary subset materialization (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
