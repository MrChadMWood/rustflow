"""Verify explicit SQLite artifact recomputation against an exact installed wheel."""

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

from local_preview import (
    FIXTURES,
    NO_VALUE,
    ROOT,
    check_report,
    command,
    db_snapshot,
    require,
)
from ordinary_rerun import check_effects, check_plan, facts, install

OLD = b"\x00\xffold"
NEW = b"\x00\xfenew!"
SELECTED = ["producer", "consumer"]


def check_artifact(report, payload, expected, *, workspace=None):
    tasks = report["tasks"].copy()
    producer = tasks.pop("producer")
    require(
        producer.keys() - {"worker"} == {"status", "artifact"}
        and producer["status"] == "succeeded"
        and ("worker" not in producer or isinstance(producer["worker"], str)),
        "producer did not accept an artifact",
    )
    ref = producer["artifact"]
    digest = hashlib.sha256(payload).hexdigest()
    actual_workspace = ref["workspace_id"]
    require(
        isinstance(actual_workspace, str)
        and re.fullmatch(r"workspace:r128:[0-9a-f]{32}", actual_workspace)
        and (workspace is None or actual_workspace == workspace)
        and ref
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": actual_workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(payload)),
        },
        f"wrong artifact ref: {ref!r}",
    )
    check_report(json.dumps({**report, "tasks": tasks}), expected)
    return ref, Path(actual_workspace) / f"blob-{digest}"


def check_journey(root, flow, env, *, held=False):
    cwd = root / ("held" if held else "recompute")
    cwd.mkdir()
    source, parent, target = (
        cwd / name for name in ("dag.py", "parent.sqlite", "target.sqlite")
    )
    source.write_bytes((FIXTURES / "artifact_recompute.py").read_bytes())
    producer_input = cwd / "producer-input"
    producer_input.write_bytes(OLD)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)

    def invoke(label, argv, *, code=0):
        return command(label, argv, cwd, env, code=code)

    run = [flow, "run", source, "--db", parent, "--artifact-root", cas]
    if held:
        lose = cwd / "lose-consumer"
        lose.touch()
        invoke("lose consumer after its effect", run, code=2)
        original = json.loads(
            invoke("inspect held run", [flow, "inspect", "--db", parent])
        )
        lose.unlink()  # A mistaken rerun could now succeed.
        consumer = ("held", NO_VALUE)
    else:
        original = json.loads(invoke("accept the original artifact", run))
        consumer = ("succeeded", int.from_bytes(b"\x01" + OLD, "big"))
    old_ref, old_rel = check_artifact(
        original, OLD, {"consumer": consumer, "gate": ("succeeded", False)}
    )
    old_blob = cas / old_rel
    require(old_blob.read_bytes() == OLD, "wrong bytes in the original CAS object")
    parent_facts = facts(parent)
    identity, run_id, revision, receipts = parent_facts
    accepted = {"producer", "gate"} if held else {"producer", "gate", "consumer"}
    require(receipts.keys() == accepted, "unexpected original receipts")
    retained = db_snapshot(parent, ignore_empty_wal=True)
    effects = dict.fromkeys(("producer", "consumer", "gate"), 1)
    check_effects(cwd, effects)
    imports = cwd / "source-imports"
    before = imports.read_bytes()
    require(before, "source import probe missed the original execution")

    producer_input.write_bytes(NEW)
    old_blob.unlink()  # No backup; only the old metadata and receipt survive.
    cas_entries = set(cas.rglob("*"))

    def unchanged_parent(label):
        require(
            facts(parent) == parent_facts,
            f"{label} changed the parent receipts or identity",
        )
        require(
            db_snapshot(parent, ignore_empty_wal=True) == retained,
            f"{label} wrote to the parent",
        )

    def no_dispatch(label):
        require(not list(cwd.glob(f"{target.name}*")), f"{label} created a target")
        require(imports.read_bytes() == before, f"{label} imported source")
        require(set(cas.rglob("*")) == cas_entries, f"{label} changed CAS entries")
        unchanged_parent(label)
        check_effects(cwd, effects)

    def select(tasks):
        return [
            flow,
            "rerun",
            source,
            "--from-db",
            parent,
            "--artifact-root",
            cas,
            *(arg for name in tasks for arg in ("--task", name)),
        ]

    def refuse(label, tasks, *options):
        for mode in (["--dry-run"], ["--db", target]):
            require(
                not invoke(label, [*select(tasks), *options, *mode], code=2),
                f"{label} returned a report",
            )
            no_dispatch(label)

    if held:
        refuse("selected held consumer cannot be repeated", SELECTED)
        return
    refuse("consumer alone cannot reuse missing bytes", ["consumer"])
    refuse(
        "upstream completion cannot repeat an accepted producer",
        ["consumer"],
        "--include-upstream",
    )

    dry = json.loads(
        invoke("preview explicit recomputation", [*select(SELECTED), "--dry-run"])
    )
    lineage = dry["rerun"].copy()
    recomputed = {"producer": {**receipts["producer"], "artifact": old_ref}}
    require(
        lineage.pop("recomputed", None) == recomputed,
        f"dry-run did not pin the original producer receipt and artifact: {dry!r}",
    )
    check_plan(
        {**dry, "rerun": lineage},
        identity,
        revision,
        SELECTED,
        {"consumer": {"gate": receipts["gate"]}},
    )
    no_dispatch("recomputation dry-run")

    executed = json.loads(
        invoke("execute explicit recomputation", [*select(SELECTED), "--db", target])
    )
    tasks_report = executed.copy()
    require(
        tasks_report.pop("rerun") == dry["rerun"],
        "execution changed the dry-run lineage",
    )
    new_ref, new_rel = check_artifact(
        tasks_report,
        NEW,
        {"consumer": ("succeeded", int.from_bytes(b"\x01" + NEW, "big"))},
        workspace=old_ref["workspace_id"],
    )
    new_blob = cas / new_rel
    require(
        new_ref != old_ref and new_blob.read_bytes() == NEW,
        "wrong recomputed CAS object",
    )
    require(
        set(cas.rglob("*")) == cas_entries | {new_blob},
        "recomputation wrote other CAS entries",
    )
    effects.update(producer=2, consumer=2)
    check_effects(cwd, effects)
    target_id, target_run, target_revision, new_receipts = facts(target)
    require(
        target_id["namespace"] == identity["namespace"]
        and target_id["incarnation"] != identity["incarnation"]
        and target_run == run_id
        and target_revision == lineage["revision"],
        "recomputation did not create a fresh linked revision",
    )
    require(
        new_receipts.keys() == set(SELECTED)
        and all(
            new_receipts["producer"][pin] != receipts["producer"][pin]
            for pin in ("commit", "outcome")
        ),
        "target did not accept a fresh producer receipt and consumer result",
    )
    unchanged_parent("recomputation")

    target_snapshot = db_snapshot(target, ignore_empty_wal=True)
    source.unlink()
    producer_input.unlink()
    cas.rename(cwd / "unavailable-cas")
    for db, expected in ((parent, original), (target, executed)):
        inspected = invoke(
            "source-free and CAS-free inspect", [flow, "inspect", "--db", db]
        )
        require(
            json.loads(inspected) == expected,
            f"passive inspect changed accepted history for {db.name}",
        )
    require(not cas.exists(), "passive inspect recreated the CAS")
    require(
        db_snapshot(target, ignore_empty_wal=True) == target_snapshot,
        "inspect wrote to the target",
    )
    unchanged_parent("passive inspect")
    check_effects(cwd, effects)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-artifact-recompute-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, _ = install(root, wheel, env)
            check_journey(root, flow, env, held=True)
            check_journey(root, flow, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(
            f"FAIL installed ordinary artifact recomputation (SQLite): {error}",
            file=sys.stderr,
        )
        return 1

    print(f"PASS installed ordinary artifact recomputation (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
