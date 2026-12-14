"""Verify an installed Python capture declaration and original receipt after restart."""

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from incremental_capture import Capture, batch_pin, canonical, digest
from local_preview import ROOT, command, require
from ordinary_rerun import install

DECLARATION = b"""\
from flow_sdk.capture import orders_snapshot
from flow_sdk.local import task

@task
def extract_orders():
    return orders_snapshot()
"""
STREAM = "sample-orders-v1"
COLUMNS = [["seq", "uint64"], ["order", "string"], ["quantity", "uint32"]]
SCHEMA = digest(canonical(["fixture-order-columns-v1", COLUMNS]))
ROW = {"seq": 1, "order": "A-17", "quantity": 2}


def private_file(path, contents):
    path.write_bytes(contents)
    path.chmod(0o600)
    return path


def journey(root, wheel, env):
    flow, _ = install(root, wheel, env)
    capture = Capture(root, flow, env, "capture", STREAM)
    deployment = capture.invoke("init")
    deployment = {field: deployment[field] for field in ("namespace", "incarnation")}
    declaration = private_file(root / "extract.py", DECLARATION)
    changed = private_file(root / "changed.py", DECLARATION + b"\n# Changed definition.\n")
    scalar = private_file(
        root / "scalar.py",
        b"from flow_sdk.local import task\n@task\ndef extract_orders():\n    return False\n",
    )
    marker = root / "imported"
    impure = private_file(
        root / "impure.py",
        f"from pathlib import Path\nPath({str(marker)!r}).touch()\n".encode() + DECLARATION,
    )
    reader = digest(b"declared exact orders reader")

    def operands(revision, coverage, *, contents=None):
        sealed = canonical({
            "stream": STREAM, "sealed_through": revision + 1,
            "columns": COLUMNS, "changes": [ROW],
        })
        snapshot = private_file(
            root / f"sealed-{revision}.json", sealed if contents is None else contents,
        )
        plan = {
            "version": 2, "deployment": deployment, "expected_revision": revision,
            "after": revision, "through": revision + 1, "snapshot_sha256": digest(sealed),
            "schema": SCHEMA, "coverage": coverage, "declaration_sha256": digest(DECLARATION),
        }
        plan_path = private_file(root / f"plan-{revision}.json", canonical(plan))
        return plan, plan_path, snapshot

    def poll(plan, snapshot, path=None, *, code=0):
        args = ["--plan", plan, "--snapshot", snapshot]
        if path is not None:
            args.extend(("--declaration", path))
        return capture.invoke("ordinary-poll", *args, code=code)

    _, first_plan, first_snapshot = operands(0, "batch")
    unissued = capture.snapshot()
    ordinary = command("ordinary scalar succeeds on its own route", [
        flow, "run", scalar, "--db", root / "ordinary.sqlite",
    ], root, env)
    require(ordinary, "ordinary run did not succeed")
    for path in (None, scalar, impure, changed):
        poll(first_plan, first_snapshot, path, code=2)
    require(not marker.exists(), "capture declaration was executed while being checked")
    require(capture.snapshot() == unissued, "refused declarations changed source state")

    # Lose the first command's acknowledgement. Only the read of the original
    # accepted operation in the restarted installation may resolve it.
    process = subprocess.run([
        flow, "capture", "ordinary-poll", capture.workspace, "--plan", first_plan,
        "--snapshot", first_snapshot, "--declaration", declaration,
    ], cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=120, check=False)
    require(process.returncode == 0, f"ordinary capture did not accept: {process.stderr!r}")
    first_snapshot.unlink()
    declaration.unlink()
    cas = capture.workspace / "cas"
    offline_cas = root / "offline-cas"
    cas.rename(offline_cas)

    restart = root / "restart"
    restart.mkdir()
    restarted, _ = install(restart, wheel, env)
    capture.flow = restarted
    settled = capture.snapshot()
    first = capture.invoke("ordinary-receipt", "--plan", first_plan)
    fence = first["receipt"]["completion"]["fence"]
    require(first["status"] == "accepted" and first["revision"] == 1 and fence["epoch"] == 1,
            f"missing original receipt: {first}")
    require(fence["deployment"] == deployment, "restart changed deployment identity")
    require(poll(first_plan, first_snapshot) == first, "source-free retry changed the report")
    poll(first_plan, first_snapshot, changed, code=2)
    require(capture.snapshot() == settled, "restart changed durable capture state")
    offline_cas.rename(cas)
    capture.fetch(1, first["commit"], first["materializations"][0],
                  expected_bytes=b'[{"seq":1,"order":"A-17","quantity":2}]')

    private_file(declaration, DECLARATION)
    checkpoint_pin = f"{SCHEMA}={reader}"
    previous = capture.pending(1, checkpoint_pin)
    require(previous["batches"] == [batch_pin(first, reader)], "wrong exact accepted input")
    _, second_plan, second_snapshot = operands(1, "empty")
    empty = poll(second_plan, second_snapshot, declaration)
    require(empty["revision"] == 2 and empty["materializations"] == [], "wrong empty acceptance")
    require(capture.pending(2, checkpoint_pin)["batches"] == previous["batches"],
            "the empty Python capture dropped prior backlog")
    require(capture.invoke("ordinary-receipt", "--plan", first_plan) == first,
            "the newer cut changed the original receipt")

    plan, third_plan, third_snapshot = operands(2, "empty", contents=b"substituted")
    poll(third_plan, third_snapshot, declaration, code=2)
    require(capture.invoke("ordinary-receipt", "--plan", third_plan)["status"] == "held",
            "a failed claimed source read did not retain the hold")
    held = capture.snapshot()
    poll(third_plan, third_snapshot, declaration, code=2)
    plan["declaration_sha256"] = digest(changed.read_bytes())
    replacement = private_file(root / "replacement.json", canonical(plan))
    poll(replacement, third_snapshot, changed, code=2)
    del plan["declaration_sha256"]
    plan["version"] = 1
    private_file(replacement, canonical(plan))
    poll(replacement, third_snapshot, code=2)
    require(capture.snapshot() == held, "reissue touched the held original occurrence")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-python-capture-") as temp:
            root = Path(temp).resolve()
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            journey(root, wheel, env)
    except (AssertionError, KeyError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed ordinary Python capture (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary Python capture (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
