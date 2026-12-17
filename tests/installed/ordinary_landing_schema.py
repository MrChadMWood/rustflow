"""Verify the exact stock orders landing schema from an offline-installed wheel."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from incremental_capture import Capture, canonical, digest
from local_preview import ROOT, require
from ordinary_capture_declaration import COLUMNS, ROW, STREAM, private_file
from ordinary_rerun import install

V2 = [*COLUMNS, ["currency", "nullable-string"]]
ENCODING = "rustflow/stock-orders-json-row-shape/v1"
FIELDS = [
    {"name": name, "type": kind, "present_in_all_rows": True}
    for name, kind in (("order", "string"), ("quantity", "integer"), ("seq", "integer"))
]


def journey(root, wheel, env):
    flow, _ = install(root, wheel, env)

    def setup(name):
        capture = Capture(root, flow, env, name, STREAM)
        init = capture.invoke("init")
        return capture, {key: init[key] for key in ("namespace", "incarnation")}

    def operands(name, deployment, columns, rows, *, revision=0, coverage="batch"):
        raw = canonical({
            "stream": STREAM, "columns": columns,
            "sealed_through": revision + 1, "changes": rows,
        })
        snapshot = private_file(root / f"{name}-snapshot.json", raw)
        plan = private_file(root / f"{name}-plan.json", canonical({
            "version": 1, "deployment": deployment, "expected_revision": revision,
            "after": revision, "through": revision + 1, "coverage": coverage,
            "schema": digest(canonical(["fixture-order-columns-v1", columns])),
            "snapshot_sha256": digest(raw),
        }))
        return plan, snapshot

    def poll(capture, name, deployment, columns, rows, **interval):
        plan, snapshot = operands(name, deployment, columns, rows, **interval)
        receipt = capture.invoke("ordinary-poll", "--plan", plan, "--snapshot", snapshot)
        snapshot.unlink()
        return plan, receipt

    def inspect(capture, plan, receipt, *, materialization=None, code=0):
        if materialization is None:
            [materialization] = receipt["materializations"]
        return capture.invoke(
            "ordinary-receipt", "--plan", plan, "--landing-schema",
            "--commit", receipt["commit"], "--materialization", materialization, code=code,
        )

    def cas_files(capture):
        cas = capture.workspace / "cas"
        return {path.relative_to(cas): path.read_bytes()
                for path in cas.rglob("*") if path.is_file()}

    def state(capture):
        return capture.snapshot(), cas_files(capture)

    v1, deployment_v1 = setup("v1")
    plan_v1, receipt_v1 = poll(v1, "v1", deployment_v1, COLUMNS, [ROW])
    v2, deployment_v2 = setup("v2")
    plan_v2, receipt_v2 = poll(v2, "v2", deployment_v2, V2, [ROW])
    different, deployment_different = setup("different")
    different_plan, different_receipt = poll(
        different, "different", deployment_different, V2, [dict(ROW, quantity=91)],
    )
    correction_plan, correction = poll(
        v2, "correction", deployment_v2, V2, [dict(ROW, seq=2, currency="USD")], revision=1,
    )
    empty_plan, empty = poll(v2, "empty", deployment_v2, V2, [ROW], revision=2, coverage="empty")
    require(empty["materializations"] == [], "empty fixture manufactured a landing")
    before_v1, before_v2 = state(v1), state(v2)

    first, second, changed = (
        inspect(v1, plan_v1, receipt_v1),
        inspect(v2, plan_v2, receipt_v2),
        inspect(v2, correction_plan, correction),
    )
    for report, receipt in ((first, receipt_v1), (second, receipt_v2), (changed, correction)):
        require(report["landing"]["materialization"] == receipt["materializations"][0],
                "landing observation is not tied to the requested materialization")
        require({key: value for key, value in report.items() if key != "landing"} == receipt,
                "landing inspection changed the underlying receipt")
    require(first["schema"] != second["schema"], "v1 and v2 source schemas collapsed")
    require(first["landing"]["artifact"]["blob_digest"] == second["landing"]["artifact"]["blob_digest"],
            "the same row and interval did not produce byte-identical landings")
    shape = first["landing"]["schema"]
    expected_shape = {
        "encoding": ENCODING, "fields": FIELDS,
        "digest": digest(json.dumps([ENCODING, FIELDS], separators=(",", ":")).encode()),
    }
    require(canonical(shape) == canonical(second["landing"]["schema"]) and shape == expected_shape,
             "landing shape followed the source declaration instead of the verified encoding")
    different_landing = inspect(different, different_plan, different_receipt)["landing"]
    require(different_landing["artifact"]["blob_digest"] != second["landing"]["artifact"]["blob_digest"]
            and different_landing["schema"] == shape,
            "changed row values did not preserve the same observed landing shape")
    changed_shape = changed["landing"]["schema"]
    require(changed["schema"] == second["schema"] and changed_shape["digest"] != shape["digest"]
            and changed_shape["fields"] == [
                {"name": "currency", "type": "string", "present_in_all_rows": True}, *FIELDS,
            ], "actual currency encoding did not change the landing shape independently")

    inspect(v2, plan_v1, receipt_v2, code=2)
    inspect(v2, plan_v2, receipt_v1, code=2)
    inspect(v2, plan_v2, dict(receipt_v2, commit=correction["commit"]), code=2)
    inspect(v2, correction_plan, dict(correction, materializations=receipt_v2["materializations"]), code=2)
    inspect(v2, empty_plan, empty, materialization=receipt_v2["materializations"][0], code=2)
    v1.invoke("ordinary-receipt", "--plan", plan_v1, "--landing-schema",
              "--commit", receipt_v1["commit"], code=2)
    require(state(v1) == before_v1 and state(v2) == before_v2, "landing reads mutated SQLite or CAS")

    generic, deployment_generic = setup("generic")
    plan_generic, snapshot = operands("generic", deployment_generic, COLUMNS, [ROW])
    snapshot.unlink()
    batch = private_file(root / "generic-batch.json", json.dumps([ROW], separators=(",", ":")).encode())
    head_v1 = v1.invoke("checkpoint", STREAM)
    other = generic.invoke(
        "record", STREAM, "--expect-revision", "0", "--cursor", head_v1["cursor"],
        "--window", receipt_v1["window"], "--schema", receipt_v1["schema"], "--batch", batch,
    )
    before_generic = state(generic)
    inspect(generic, plan_generic, other, code=2)
    inspect(generic, plan_generic, dict(other, commit=receipt_v1["commit"]), code=2)
    require(state(generic) == before_generic, "refusing a non-ordinary record changed state")

    cas = v1.workspace / "cas"
    offline = root / "offline-cas"
    cas.rename(offline)
    require(v1.invoke("ordinary-receipt", "--plan", plan_v1) == receipt_v1,
            "plain receipt depended on the source or CAS")
    inspect(v1, plan_v1, receipt_v1, code=2)
    require(not cas.exists(), "landing read recreated the CAS")
    offline.rename(cas)
    digest_hex = first["landing"]["artifact"]["blob_digest"].removeprefix("sha256:")
    [blob] = list(cas.rglob(f"blob-{digest_hex}"))
    backup = root / "blob"
    blob.rename(backup)
    inspect(v1, plan_v1, receipt_v1, code=2)
    require(not blob.exists(), "landing read replaced a missing blob")
    backup.rename(blob)
    blob.chmod(0o600)
    valid = blob.read_bytes()
    corrupted = valid.replace(b"A-17", b"A-99")
    require(valid != corrupted, "corruption fixture did not alter the blob")
    blob.write_bytes(corrupted)
    blob.chmod(0o400)
    inspect(v1, plan_v1, receipt_v1, code=2)
    require(v1.invoke("ordinary-receipt", "--plan", plan_v1) == receipt_v1
            and blob.read_bytes() == corrupted and v1.snapshot() == before_v1[0],
            "refusing unreadable or corrupt bytes changed evidence")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-landing-schema-") as temp:
            root = Path(temp).resolve()
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            journey(root, wheel, env)
    except (AssertionError, KeyError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed stock landing schema (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed stock landing schema (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
