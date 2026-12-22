"""Verify explicit engine value recomputation against an exact installed wheel.

`check_artifact` keeps the old route's artifact reference contract for the
lanes that still read one.
"""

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
    require,
)
from ordinary_rerun import (
    PARENT, EngineStore, check_decision, check_effects, check_engine_run, check_linked_facts,
    engine_rerun, install,
)

OLD = b"\x00\xffold"
NEW = b"\x00\xfenew!"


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


# The engine stores values above its inline limit as store objects: give the
# fixture's producer a value that is one, and keep the consumer's result an
# exact scalar of its leading bytes.
ENGINE_OLD = OLD + bytes(20000)
ENGINE_NEW = NEW + bytes(20000)


def engine_source():
    exact = (FIXTURES / "artifact_recompute.py").read_text(encoding="utf-8")
    edits = (("len(data) > 6", "len(data) <= 16384"),
             ('b"\\x01" + data,', 'b"\\x01" + data[:6],'))
    for old, new in edits:
        require(exact.count(old) == 1, f"fixture lost {old!r}")
        exact = exact.replace(old, new)
    return exact


def consumed(payload):
    return int.from_bytes(b"\x01" + payload[:6], "big")


def check_journey(root, flow, env, *, lost=False):
    """Recompute a producer whose only copy is gone. The engine's linked
    rerun selects the producer and its consumer in the parent's deployment;
    the old `--from-db` form names that command instead of writing a new
    database."""
    cwd = root / ("lost" if lost else "recompute")
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(engine_source(), encoding="utf-8")
    producer_input = cwd / "producer-input"
    producer_input.write_bytes(ENGINE_OLD)
    store = EngineStore(cwd, env)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)

    def invoke(label, argv, *, code=0, error=None):
        return command(label, argv, cwd, env, code=code, error=error)

    run = [flow, "run", source, *store.storage, "--artifact-root", cas, "--run-id", PARENT]
    if lost:
        lose = cwd / "lose-consumer"
        lose.touch()
        original = json.loads(invoke("lose consumer after its effect", run, code=1))
        lose.unlink()  # A rerun can now succeed.
        consumer = ("failed", NO_VALUE)
    else:
        original = json.loads(invoke("accept the original value", run))
        consumer = ("succeeded", consumed(ENGINE_OLD))
    check_engine_run(original, {
        "producer": ("succeeded", NO_VALUE), "gate": ("succeeded", False), "consumer": consumer,
    })
    if lost:
        # A worker that exits without a result is a settled failure, not an
        # undecided outcome: the engine admits re-executing it.
        require(original["tasks"]["consumer"]["failure_class"] == "child_protocol",
                f"lost consumer was not a classified failure: {original}")
    output = original["tasks"]["producer"]["outputs"]["return"]
    require(output["representation"] == "external", "producer value is not a store object")
    digest = output["digest"].removeprefix("sha256:")
    old_blob = cas / "sha256" / digest[:2] / digest[2:]
    require(old_blob.is_file(), "the producer's store object is missing")
    identity, revision, receipts, _ = store.facts(PARENT)
    accepted = {"producer", "gate"} if lost else {"producer", "gate", "consumer"}
    require(receipts.keys() == accepted, "unexpected original receipts")
    effects = dict.fromkeys(("producer", "consumer", "gate"), 1)
    check_effects(cwd, effects)
    imports = cwd / "source-imports"
    before = imports.read_bytes()
    require(before, "source import probe missed the original execution")

    producer_input.write_bytes(ENGINE_NEW)
    old_blob.unlink()  # No backup; only the accepted metadata survives.
    cas_entries = set(cas.rglob("*"))
    retained = store.snapshot()

    def no_dispatch(label):
        require(store.snapshot() == retained, f"{label} wrote the deployment")
        require(imports.read_bytes() == before, f"{label} imported source")
        require(set(cas.rglob("*")) == cas_entries, f"{label} changed store entries")
        check_effects(cwd, effects)

    def linked(*seeds, flags=()):
        return [*engine_rerun(flow, source, store, *seeds, flags=flags),
                "--artifact-root", cas]

    for mode in (["--dry-run"], ["--run-id", "refused"]):
        require(
            not invoke("consumer alone cannot reuse missing bytes",
                       [*linked("consumer"), *mode], code=2,
                       error="RERUN_MISSING_PREREQUISITE"),
            "missing bytes refusal returned a report",
        )
        no_dispatch("missing bytes refusal")
    target = cwd / "target.sqlite"
    old_form = [flow, "rerun", source, "--from-db", store.db, "--artifact-root", cas,
                "--task", "producer", "--task", "consumer"]
    for mode in (["--dry-run"], ["--db", target]):
        require(
            not invoke("old recompute form names the linked command", [*old_form, *mode],
                       code=2, error=f"--parent {PARENT} --from producer --from consumer"),
            "old recompute form returned a report",
        )
        require(not list(cwd.glob(f"{target.name}*")), "old form created a target")
        no_dispatch("old recompute form")

    actions = {"producer": ("run", "selected"), "consumer": ("run", "selected"),
               "gate": ("bind", "reused")}
    dry = check_decision(
        json.loads(invoke("preview explicit recomputation",
                          [*linked("producer", "consumer"), "--dry-run"])),
        revision, receipts, actions,
    )
    # Upstream expansion re-executes a predecessor whose bytes are gone.
    upstream = check_decision(
        json.loads(invoke("preview upstream recomputation",
                          [*linked("consumer", flags=["--upstream"]), "--dry-run"])),
        revision, receipts, {**actions, "producer": ("run", "upstream")},
    )
    require(upstream["counts"] == dry["counts"], "upstream expansion chose other tasks")
    no_dispatch("recomputation dry-run")

    reply = json.loads(invoke("execute explicit recomputation",
                              [*linked("producer", "consumer"), "--run-id", "target"]))
    require(reply["dry_run"] is False and reply["decision"] == dry,
            "execution took another decision than its plan")
    executed = check_engine_run(reply["report"], {
        "producer": ("succeeded", NO_VALUE), "gate": ("succeeded", False),
        "consumer": ("succeeded", consumed(ENGINE_NEW)),
    })
    new = executed["tasks"]["producer"]["outputs"]["return"]
    new_digest = new["digest"].removeprefix("sha256:")
    new_blob = cas / "sha256" / new_digest[:2] / new_digest[2:]
    require(
        new["digest"] != output["digest"] and new["store"] == output["store"]
        and new_blob.is_file() and not old_blob.exists(),
        "wrong recomputed store object",
    )
    require(set(cas.rglob("*")) - cas_entries <= {new_blob, new_blob.parent},
            "recomputation wrote other store entries")
    effects.update(producer=2, consumer=2)
    check_effects(cwd, effects)
    _, fresh = check_linked_facts(store, "target", identity, revision, receipts,
                                  ["producer", "consumer"], ["gate"])
    require(
        all(fresh["producer"][pin] != receipts["producer"][pin] for pin in ("commit", "outcome")),
        "target did not accept a fresh producer receipt",
    )
    require(store.facts(PARENT)[2] == receipts, "recomputation changed the parent")

    after = store.snapshot()
    source.unlink()
    producer_input.unlink()
    cas.rename(cwd / "unavailable-cas")
    for run_id, expected in ((PARENT, original), ("target", executed)):
        inspected = invoke("source-free and store-free inspect",
                           [flow, "inspect", *store.storage, "--run-id", run_id])
        require(json.loads(inspected) == expected,
                f"passive inspect changed accepted history for {run_id}")
    require(not cas.exists(), "passive inspect recreated the store")
    require(store.snapshot() == after, "inspect wrote the deployment")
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
            check_journey(root, flow, env, lost=True)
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
