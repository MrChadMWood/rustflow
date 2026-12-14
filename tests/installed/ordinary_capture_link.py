"""Exercise an owner-issued capture as a retained ordinary SQLite DAG input."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from incremental_capture import Capture, canonical, digest
from local_preview import ROOT, command, require
from ordinary_capture_declaration import COLUMNS, DECLARATION, ROW, SCHEMA, STREAM, private_file
from ordinary_rerun import install

GRAPH = b"""\
from pathlib import Path
from flow_sdk.local import task

@task(output_codec={"id": "json", "max_bytes": 4096})
def captured():
    raise RuntimeError("requires linked capture input")

@task(inputs={"rows": captured}, output_codec="json")
def transform(rows):
    with Path("transform.effect").open("a") as file:
        file.write("ran\\n")
    return sum(row["quantity"] for row in rows)

@task(inputs={"rows": captured, "total": transform})
def consume(rows, total):
    assert rows == [{"seq": 1, "order": "A-17", "quantity": 2}]
    with Path("consume.effect").open("a") as file:
        file.write("ran\\n")
    return total + len(rows)

@task
def unrelated():
    return False
"""


def journey(root, wheel, env):
    flow, _ = install(root, wheel, env)
    capture = Capture(root, flow, env, "producer", STREAM)
    deployment = capture.invoke("init")
    deployment = {key: deployment[key] for key in ("namespace", "incarnation")}
    declaration = private_file(root / "extract.py", DECLARATION)
    graph = private_file(root / "consumer.py", GRAPH)
    target = root / "consumer.sqlite"
    artifacts = root / "consumer-cas"
    artifacts.mkdir(mode=0o700)

    def accept(revision, coverage):
        raw = canonical({
            "stream": STREAM, "columns": COLUMNS, "sealed_through": revision + 1,
            "changes": [ROW],
        })
        snapshot = private_file(root / f"sealed-{revision}.json", raw)
        plan = private_file(root / f"plan-{revision}.json", canonical({
            "version": 2, "deployment": deployment, "expected_revision": revision,
            "after": revision, "through": revision + 1, "schema": SCHEMA,
            "coverage": coverage, "snapshot_sha256": digest(raw),
            "declaration_sha256": digest(DECLARATION),
        }))
        report = capture.invoke("ordinary-poll", "--plan", plan, "--snapshot", snapshot,
                                "--declaration", declaration)
        snapshot.unlink()
        return plan, report

    plan, landed = accept(0, "batch")
    empty_plan, empty = accept(1, "empty")
    require(empty["materializations"] == [], "empty poll manufactured a landing")
    [materialization] = landed["materializations"]

    def invoke(label, args, *, code=0):
        raw = command(label, [flow, *args], root, env, code=code)
        return json.loads(raw) if raw else None

    def start(owner_plan, member, *, code):
        return invoke("start capture-linked ordinary DAG", [
            "capture", "run-linked", capture.workspace, graph, "--plan", owner_plan,
            "--materialization", member, "--producer", "captured", "--db", target,
            "--artifact-root", artifacts, "--max-attempts", "1",
        ], code=code)

    producer_before = capture.snapshot()
    start(empty_plan, materialization, code=2)
    start(plan, f"materialization:{digest(b'other landing')}", code=2)
    require(not target.exists() and not list(artifacts.iterdir()),
            "an empty or crossed pin changed target state")
    declaration.unlink()
    stopped = start(plan, materialization, code=1)
    require(stopped["tasks"]["transform"]["status"] == "succeeded"
            and stopped["tasks"]["consume"]["status"] == "pending"
            and "captured" not in stopped["tasks"], f"wrong stopped graph: {stopped}")
    require(capture.snapshot() == producer_before, "consumer launched or changed the source")
    lineage = stopped["rerun"]
    original = landed["receipt"]["completion"]
    reused = {"commit": original["commit"], "outcome": original["outcome"]}
    require(lineage["parent"] == deployment
            and all(lineage["reused"][name]["captured"] == reused for name in ("transform", "consume")),
            "the graph did not retain the original capture as its exact DATA input")
    [parent_ref] = lineage["retained_objects"].values()
    require(parent_ref["workspace_id"] == deployment["namespace"], "wrong original artifact origin")

    start(plan, materialization, code=2)
    capture.workspace.rename(root / "offline-producer")
    require(invoke("stopped graph inspection", ["inspect", "--db", target]) == stopped,
            "stopped inspection depended on the source workspace")
    target_input = next(artifacts.glob(f"*/blob-{parent_ref['blob_digest'].removeprefix('sha256:')}"))
    backup = root / "offline-input"
    target_input.rename(backup)
    resume = ["resume-linked", graph, "--db", target, "--artifact-root", artifacts]
    invoke("resume refuses missing exact input", resume, code=2)
    require(not (root / "consume.effect").exists(), "missing captured input ran the consumer")
    backup.rename(target_input)
    finished = invoke("resume from retained capture", resume)
    require(finished["tasks"]["consume"]["value"] == 3, f"incorrect output: {finished}")
    require(finished["rerun"] == lineage, "resume altered the retained capture link")
    for name in ("transform", "consume"):
        require((root / f"{name}.effect").read_text() == "ran\n", f"{name} repeated")
    graph.unlink()
    artifacts.rename(root / "offline-cas")
    return flow, target, landed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-capture-link-") as temp:
            root = Path(temp).resolve()
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            journey(root, wheel, env)
    except (AssertionError, KeyError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed capture-linked DAG (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed capture-linked DAG (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
