"""Qualify stored task values on an installed wheel and socket-only PG16.

A plain value plan with an artifact root runs on the execution engine: a
value above its inline limit is a store object in that root. A missing or
corrupt object never runs its consumer: a resume leaves it waiting with
input_unavailable, and a linked rerun that would reuse it is refused before
it writes. `rflow artifact-restore` (and the SDK) accepts only an exact copy:
it writes a missing object, replaces a corrupt one and leaves an intact one,
without source, dispatch or a database write. Linked reruns of the gate and
consumer reuse the producer's receipt; an explicit recomputation installs
new bytes in a linked run. Source-free, store-free, read-only inspection
returns every run's report.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, require
from ordinary_rerun import (
    PARENT, EngineStore, check_decision, check_engine_run, engine_rerun, install,
)
from postgres_preview import Journey

OLD = bytes(range(256)) * 80  # A store object, every octet value.
NEW = OLD[::-1]
DAG = FIXTURES / "postgres_artifact.py"
CONSUMER = "z_consumer"
READY = ("ready", NO_VALUE)


def check_effects(cwd, counts):
    actual = {path.stem: path.read_bytes() for path in cwd.glob("*.effect")}
    require(
        actual == {name: b"once\n" * count for name, count in counts.items()},
        f"unexpected task effects: {actual}",
    )


def stored(cas, report, task="producer"):
    """The task's store object, which must exist under the root."""
    output = report["tasks"][task]["outputs"]["return"]
    require(output["representation"] == "external" and output["store"].startswith("local-"),
            f"{task} value is not a store object: {output}")
    digest = output["digest"].removeprefix("sha256:")
    return output, cas / "sha256" / digest[:2] / digest[2:]


def check_journey(journey):
    cwd = journey.root / "work"
    cwd.mkdir()
    source, imports, cas = (cwd / name for name in ("dag.py", "source-imports", "cas"))
    cas.mkdir(mode=0o700)
    exact_source = DAG.read_bytes()
    source.write_bytes(exact_source)
    producer_input = cwd / "producer-input"
    producer_input.write_bytes(OLD)
    sdk_file = cwd / "sdk.py"
    shutil.copyfile(FIXTURES / "postgres_artifact_sdk.py", sdk_file)
    sdk = [journey.flow.with_name("python"), "-I", sdk_file]
    store = EngineStore(cwd, journey.env, postgres=journey, name="artifact_deployment")
    flow = journey.flow
    opt = [*store.storage, "--artifact-root", cas]

    def invoke(label, argv, *, code=0, error=None):
        return store.invoke(label, argv, code=code, error=error)

    def refused(label, argv, error):
        require(not invoke(label, argv, code=2, error=error).strip(), f"{label}: report")

    def resume(run, *, code=0):
        return json.loads(invoke(f"resume {run}", [flow, "resume", source, *opt, "--run-id", run,
                                                   "--workers", "2"], code=code))

    def inspect(run):
        return json.loads(invoke(f"inspect {run}", [flow, "inspect", *store.storage,
                                                    "--run-id", run]))

    def select(*tasks, flags=()):
        return [*engine_rerun(flow, source, store, *tasks, flags=flags), "--artifact-root", cas]

    # Two attempts with one worker: the gate and the producer, the roots.
    original = json.loads(invoke("bounded original run", [
        flow, "run", source, *opt, "--run-id", PARENT, "--workers", "1", "--max-attempts", "2",
    ], code=1))
    check_engine_run(original, {
        "gate": ("succeeded", False), "producer": ("succeeded", NO_VALUE), CONSUMER: READY,
    })
    output, blob = stored(cas, original)
    require(output["size"] > len(OLD) and blob.is_file(), "producer did not persist its object")
    exact = blob.read_bytes()
    require(hashlib.sha256(exact).hexdigest() == output["digest"].removeprefix("sha256:"),
            "the store object is not the accepted encoded value")
    effects = {"gate_ok": 1, "producer": 1}
    check_effects(cwd, effects)
    identity, revision, receipts, _ = store.facts(PARENT)
    require(receipts.keys() == {"gate", "producer"}, "wrong original receipts")
    imported = imports.read_bytes()
    require(imported, "import probe missed original source execution")
    producer_input.unlink()  # Any implicit recomputation must fail.

    def unchanged(snapshot, label):
        require(store.snapshot() == snapshot, f"{label}: changed the deployment")
        require(imports.read_bytes() == imported, f"{label}: imported task source")
        check_effects(cwd, effects)

    backup = journey.root / "external backup.bin"
    backup.write_bytes(exact)
    wrong = journey.root / "wrong-backup.bin"
    wrong.write_bytes(bytes([exact[0] ^ 1]) + exact[1:])
    populated = set(cas.rglob("*"))
    absent = populated - {blob}

    def substitute_corrupt_copy():
        blob.write_bytes(wrong.read_bytes())
        blob.chmod(0o400)  # Identical length and valid mode: must check the digest.

    blob.unlink()
    for condition in ("missing", "corrupt"):
        if condition == "corrupt":
            substitute_corrupt_copy()
        # The consumer is not entered: it waits for its input's bytes.
        waiting = resume(PARENT, code=1)
        consumer = waiting["tasks"][CONSUMER]
        require(waiting["state"] == "blocked" and consumer["state"] == "ready"
                and consumer.get("failure_class") == "input_unavailable"
                and consumer["input_unavailable"][0]["commit"] == receipts["producer"]["commit"],
                f"{condition} input did not hold the consumer: {consumer}")
        retained = store.snapshot()
        unchanged(retained, condition)
        for mode in (["--dry-run"], ["--run-id", f"refused_{condition}"]):
            refused(f"{condition} selected input", [*select(CONSUMER), *mode],
                    "RERUN_MISSING_PREREQUISITE")
            unchanged(retained, condition)
        require(
            set(cas.rglob("*")) == (absent if condition == "missing" else populated)
            and (condition == "missing" or blob.read_bytes() == wrong.read_bytes()),
            "preflight changed the store",
        )

    def restore(file):
        return [flow, "artifact-restore", "producer", file, *opt, "--run-id", PARENT]

    def restored(label, argv, found):
        reply = json.loads(invoke(label, argv))
        require(reply == {"version": 1, "route": "engine", "run": PARENT, "task": "producer",
                          "slot": "return", "found": found, "output": output},
                f"{label}: wrong restore report: {reply}")
        require(blob.read_bytes() == exact and set(cas.rglob("*")) == populated,
                "restore did not fill only the exact accepted object")
        unchanged(retained, label)

    source.unlink()  # No DAG source, producer input, or worker dispatch during restore.
    occupied = blob.stat()
    refused("same-length wrong backup cannot replace a corrupt object", restore(wrong),
            "ENGINE_ARTIFACT_RESTORE_MISMATCH")
    after = blob.stat()
    require((after.st_ino, after.st_mode, after.st_mtime_ns)
            == (occupied.st_ino, occupied.st_mode, occupied.st_mtime_ns)
            and set(cas.rglob("*")) == populated, "a refused restore changed the corrupt object")
    unchanged(retained, "wrong backup refusal")
    restored("exact backup replaces a corrupt object", restore(backup), "corrupt")
    restored("an intact object is left as it is", restore(backup), "intact")
    blob.unlink()
    refused("same-length wrong backup cannot fill a missing object", restore(wrong),
            "ENGINE_ARTIFACT_RESTORE_MISMATCH")
    require(set(cas.rglob("*")) == absent, "wrong backup changed the store")
    restored("source-free SDK restore", [*sdk, "restore", backup, cas, PARENT], "missing")
    source.write_bytes(exact_source)

    finished = resume(PARENT)
    consumed = ("succeeded", OLD[0])
    check_engine_run(finished, {"gate": ("succeeded", False), "producer": ("succeeded", NO_VALUE),
                                CONSUMER: consumed})
    workers = dict(store.rows("task, worker_incarnation", "attempt", "run = ?", PARENT))
    require(finished["tasks"]["producer"] == original["tasks"]["producer"]
            and workers[CONSUMER] != workers["producer"]
            and store.facts(PARENT)[2]["producer"] == receipts["producer"],
            "resume did not use the original receipt on an independent worker")
    effects[CONSUMER] = 1
    check_effects(cwd, effects)

    # Rerun the gate and the consumer: the producer is bound by receipt.
    actions = {"gate": ("run", "selected"), CONSUMER: ("run", "selected"),
               "producer": ("bind", "reused")}
    selected = select("gate", CONSUMER)
    dry = check_decision(json.loads(invoke("preview retained value reuse", [*selected, "--dry-run"])),
                         revision, receipts, actions)
    invoke("submit the linked run", [*selected, "--run-id", "linked", "--slots", "0"])
    blob.unlink()
    held = resume("linked", code=1)
    require(held["tasks"]["gate"]["state"] == "succeeded"
            and held["tasks"][CONSUMER].get("failure_class") == "input_unavailable",
            f"a missing bound value did not hold the linked consumer: {held['tasks']}")
    effects["gate_ok"] += 1
    check_effects(cwd, effects)
    restored_linked = json.loads(invoke("restore the bound value for the linked run", [
        flow, "artifact-restore", "producer", backup, *opt, "--run-id", "linked"]))
    require(restored_linked["found"] == "missing" and restored_linked["output"] == output
            and blob.read_bytes() == exact, "the bound value was not restored")
    linked_finished = resume("linked")
    check_engine_run(linked_finished, {
        "gate": ("succeeded", False), "producer": ("succeeded", NO_VALUE), CONSUMER: consumed,
    })
    effects[CONSUMER] += 1
    check_effects(cwd, effects)
    require(inspect(PARENT) == finished and blob.read_bytes() == exact,
            "the linked run changed the parent or its value")
    require(dry["counts"] == json.loads(invoke("repeat preview", [*selected, "--dry-run"]))
            ["decision"]["counts"], "a settled linked run changed the parent's decision")

    # Without its bytes the consumer cannot rerun alone; recompute the
    # producer explicitly, or by upstream expansion.
    backup.unlink()
    blob.unlink()
    producer_input.write_bytes(NEW)
    (cwd / "expect-new").touch()
    retained, imported = store.snapshot(), imports.read_bytes()
    refused("consumer alone cannot reuse missing bytes", [*select(CONSUMER), "--dry-run"],
            "RERUN_MISSING_PREREQUISITE")
    unchanged(retained, "missing bytes refusal")
    explicit = select("producer", CONSUMER)
    recompute = {**actions, "producer": ("run", "selected"), "gate": ("bind", "reused")}
    dry = json.loads(invoke("preview explicit recomputation", [*explicit, "--dry-run"]))
    check_decision(dry, revision, receipts, recompute)
    require(json.loads(invoke("SDK recomputation preview",
                              [*sdk, "dry-run", source, cas, PARENT, "producer", CONSUMER])) == dry,
            "SDK preview did not take the same decision")
    upstream = check_decision(
        json.loads(invoke("preview upstream recomputation",
                          [*select(CONSUMER, flags=["--upstream"]), "--dry-run"])),
        revision, receipts, {**recompute, "producer": ("run", "upstream")})
    require(upstream["counts"] == dry["decision"]["counts"], "upstream expansion chose other tasks")
    unchanged(retained, "recomputation preview")
    require(set(cas.rglob("*")) == absent, "recomputation preflight changed the store")

    reply = json.loads(invoke("explicitly recompute producer", [*explicit, "--run-id", "recomputed"]))
    require(reply["dry_run"] is False and reply["decision"] == dry["decision"],
            "recomputation changed the preview decision")
    result = check_engine_run(reply["report"], {
        "gate": ("succeeded", False), "producer": ("succeeded", NO_VALUE),
        CONSUMER: ("succeeded", NEW[0]),
    })
    new_output, new_blob = stored(cas, result)
    require(new_output["digest"] != output["digest"] and new_output["store"] == output["store"]
            and new_blob.is_file()
            and set(cas.rglob("*")) - absent <= {new_blob, new_blob.parent},
            "recomputation did not install only the new exact bytes")
    _, new_revision, new_receipts, _ = store.facts("recomputed")
    require(new_revision == revision
            and new_receipts["producer"]["commit"] != receipts["producer"]["commit"]
            and new_receipts["producer"]["outcome"] != receipts["producer"]["outcome"],
            "the recomputed run lacks a fresh producer receipt")
    effects["producer"] += 1
    effects[CONSUMER] += 1
    check_effects(cwd, effects)
    require(inspect(PARENT) == finished, "recomputation changed the parent")

    source.unlink()
    cas.rename(cwd / "unavailable-cas")
    before = store.snapshot()
    imported = imports.read_bytes()
    journey.sql("postgres", f"ALTER DATABASE {store.db} SET default_transaction_read_only = on")
    for run, expected in ((PARENT, finished), ("linked", linked_finished),
                          ("recomputed", reply["report"])):
        for argv in ([flow, "inspect", *store.storage, "--run-id", run], [*sdk, "inspect", run]):
            actual = json.loads(invoke("source-free and store-free inspect", argv))
            require(actual == expected, f"inspect changed the retained report of {run}")
    unchanged(before, "passive inspection")
    require(not cas.exists(), "inspect recreated the unavailable artifact root")


def check_bounds(journey):
    """The old route's 2 KiB artifact limit is not an engine limit: a
    2049-byte value is accepted inline, in the deployment, with no store
    object."""
    cwd = journey.root / "bounds"
    cwd.mkdir()
    source, cas = cwd / "dag.py", cwd / "cas"
    shutil.copyfile(DAG, source)
    cas.mkdir(mode=0o700)
    (cwd / "producer-input").write_bytes(bytes(range(256)) * 8 + b"x")
    store = EngineStore(cwd, journey.env, postgres=journey, name="artifact_inline")
    report = json.loads(store.invoke("a 2049-byte return", [
        journey.flow, "run", source, *store.storage, "--artifact-root", cas, "--run-id", "bounds",
    ], code=1))
    check_engine_run(report, {"gate": ("succeeded", False), "producer": ("succeeded", NO_VALUE),
                              CONSUMER: ("failed", NO_VALUE)})
    output = report["tasks"]["producer"]["outputs"]["return"]
    require(output["representation"] == "inline" and "store" not in output,
            f"a small value left the deployment: {output}")
    require(report["tasks"][CONSUMER]["failure_class"] == "task", "consumer did not fail its check")
    check_effects(cwd, {"gate_ok": 1, "producer": 1, CONSUMER: 1})
    require(not list(cas.glob("sha256/*/*")), "an inline value installed a store object")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PostgreSQL 16 Docker image"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-artifact-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            journey = Journey(root, Path(docker).resolve())
            install(
                root, wheel, journey.env
            )  # Includes the passive source-import probe.
            with journey.server(args.image) as version:
                check_bounds(journey)
                check_journey(journey)
    except (
        AssertionError,
        KeyError,
        OSError,
        ValueError,
        subprocess.TimeoutExpired,
    ) as error:
        print(
            f"FAIL installed ordinary artifact (PostgreSQL): {error}", file=sys.stderr
        )
        return 1
    print(f"PASS installed ordinary artifact (PostgreSQL {version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
