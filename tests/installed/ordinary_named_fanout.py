"""Installed SQLite two-slot producer with two independent scalar consumers.

`check` runs on the execution engine: each consumer reads only the slot it
selects, a slot whose bytes are missing or corrupt blocks only its own
consumer (the sibling settles), putting the bytes back and resuming
finishes it, and an engine rerun of one consumer binds the producer's
retained pair.
"""

import argparse
import json
import os
from pathlib import Path
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_outputs import SDK_EXECUTE, authoring_sources
from ordinary_rerun import EngineStore, check_effects, install

LEFT = """
def a_left(label):
    record("a_left")
    assert label is False
    return 17
"""
LEFT_DECORATOR = '\n@task(inputs={"label": {"task": "producer", "output": "left"}})\n'
LEFT_YAML = """\
  a_left:
    callable: tasks.a_left
    inputs:
      label: {task: producer, output: left}
"""
def fanout_sources(*, mixed):
    implementation, decorated, manifest = authoring_sources(mixed=mixed)
    return implementation + LEFT, decorated + LEFT_DECORATOR + LEFT.lstrip(), manifest + LEFT_YAML


STORED = """
from pathlib import Path


def record(task):
    with Path(task + ".effect").open("a") as log:
        log.write(task + "\\n")


def producer():
    record("producer")
    if Path("mode").read_text() == "missing":
        return {"left": False}
    pad = "p" * 20000  # Above the inline limit: each slot is one store object.
    return {"left": {"flag": False, "pad": pad}, "right": {"numbers": [19, 23], "pad": pad}}


def a_left(label):
    record("a_left")
    assert label["flag"] is False
    return 17


def consumer(value):
    record("consumer")
    return sum(value["numbers"])
"""


def stored_sources(*, mixed):
    """A fanout whose two slots are above the inline limit (store objects)."""
    right = "pickle" if mixed else "json"
    decorated = ("from flow_sdk.local import task\n" + STORED).replace(
        "def producer(", f'@task(outputs={{"left": "json", "right": "{right}"}})\ndef producer(',
    ).replace(
        "def a_left(", '@task(inputs={"label": {"task": "producer", "output": "left"}})\ndef a_left(',
    ).replace(
        "def consumer(", '@task(inputs={"value": {"task": "producer", "output": "right"}})\ndef consumer(',
    )
    manifest = f"""\
schema_version: 1
dag_id: named_fanout
producers:
  producer:
    callable: tasks.producer
    outputs:
      left: {{codec: json}}
      right: {{codec: {right}}}
  a_left:
    callable: tasks.a_left
    inputs:
      label: {{task: producer, output: left}}
  consumer:
    callable: tasks.consumer
    inputs:
      value: {{task: producer, output: right}}
"""
    return STORED, decorated, manifest


def blob(cas, output):
    hex_digest = output["digest"].removeprefix("sha256:")
    return cas / "sha256" / hex_digest[:2] / hex_digest[2:]


def check(root, flow, python, env, *, yaml, mode, mixed=False):
    root.mkdir()
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    source, manifest, db = (root / name for name in ("tasks.py", "dag.yaml", "run.sqlite"))
    stored = mode in ("missing", "corrupt")
    implementation, decorated, manifest_text = (
        stored_sources(mixed=mixed) if stored else fanout_sources(mixed=mixed))
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    authoring = [source, "--yaml", manifest] if yaml else [source]
    (root / "mode").write_text("missing" if mode == "producer-failure" else "ok", encoding="utf-8")
    trust = ["--trust-codecs"] if mixed else []
    db_args = ["--db", db]
    store = [*db_args, "--artifact-root", cas, *trust]
    engine = EngineStore(root, env, path=db)

    def invoke(label, argv, *, code=0, error=None):
        raw = command(label, argv, root, env, code=code, error=error)
        if code == 2:
            require(not raw, f"{label} emitted a report on refusal")
            return None
        return json.loads(raw)

    def acceptances():
        return sorted(engine.rows("run, task, status, commit_id", "acceptance"))

    if mode == "fresh":
        tasks = invoke("uninterrupted two-worker fanout", [flow, "run", *authoring, *store,
                                                           "--workers", "2"])["tasks"]
        require(tasks["a_left"]["value"] == 17 and tasks["consumer"]["value"] == 42
                and tasks["producer"]["outputs"].keys() == {"left", "right"},
                "ordinary run did not finish both independent branches")
        check_effects(root, {"producer": 1, "a_left": 1, "consumer": 1})
        return

    initial = invoke("producer-only run", [flow, "run", *authoring, *store, "--max-attempts", "1",
                                           "--run-id", "parent"], code=1)
    [original_producer] = acceptances()
    check_effects(root, {"producer": 1})
    tasks = initial["tasks"]
    if mode == "producer-failure":
        require(tasks["producer"]["state"] == "failed" and "outputs" not in tasks["producer"]
                and original_producer[2] == "failed"
                and tasks["a_left"]["state"] == tasks["consumer"]["state"] == "upstream_failed",
                "failed producer granted result authority or unblocked a consumer")
        return
    require(tasks["a_left"]["state"] == tasks["consumer"]["state"] == "ready"
            and tasks["a_left"]["attempts"] == tasks["consumer"]["attempts"] == 0,
            "consumer dispatched early")
    producer = tasks["producer"]
    require(original_producer[2] == "succeeded"
            and sorted(engine.rows("slot", "output", "commit_id = ?", original_producer[3]))
            == [("left",), ("right",)], "producer lacks one complete pair")
    (root / "mode").unlink()  # An accidental producer repeat now also fails.
    before = db_snapshot(db, ignore_empty_wal=True)
    inspect = [flow, "inspect", *db_args]
    resume = [flow, "resume", *authoring, *store]

    if mode == "ok":
        first = manifest if yaml else source
        authored = first.read_text(encoding="utf-8")
        old_slot = "output: left" if yaml else '"output": "left"'
        old_limit = "max_bytes: 8" if yaml else '"max_bytes": 8'
        for changed in (
            authored.replace(old_slot, old_slot.replace("left", "right")),
            authored.replace(old_limit, old_limit.replace("8", "9")),
        ):
            require(changed != authored, "fixture no longer changes the named pin")
            first.write_text(changed, encoding="utf-8")
            invoke("refuse changed binding or codec", resume, code=2, error="ENGINE_RESUME_MISMATCH")
        first.write_text(authored, encoding="utf-8")
        require(db_snapshot(db, ignore_empty_wal=True) == before, "plan drift changed engine history")
        check_effects(root, {"producer": 1})
        sdk = [python, "-I", "-c", SDK_EXECUTE, "resume", "trust" if mixed else "plain",
               source, db, cas]
        if yaml:
            sdk.append(manifest)
        final = invoke("SDK resume both consumers", sdk)
        require(final["tasks"]["a_left"]["value"] == 17, "wrong left scalar result")
    else:
        left = blob(cas, producer["outputs"]["left"])
        data = left.read_bytes()
        left.unlink()
        if mode == "corrupt":
            left.write_bytes(bytes([data[0] ^ 1]) + data[1:])
            left.chmod(0o400)
        # A bad left slot blocks only its own consumer; the sibling settles.
        blocked = invoke(f"settle one bad slot without stranding sibling ({mode})", resume, code=1)
        entry = blocked["tasks"]["a_left"]
        require(blocked["state"] == "blocked" and entry["state"] == "ready" and "value" not in entry
                and [(row["slot"], row["fault"]) for row in entry["input_unavailable"]]
                == [("left", mode)], f"bad slot did not block its consumer: {blocked}")
        require(blocked["tasks"]["consumer"]["value"] == 42, "the sibling was stranded")
        check_effects(root, {"producer": 1, "consumer": 1})
        left.unlink(missing_ok=True)
        left.write_bytes(data)
        final = invoke("resume after the slot's bytes are back", resume)
        require(final["tasks"]["a_left"]["value"] == 17
                and final["tasks"]["consumer"] == blocked["tasks"]["consumer"],
                "restored slot did not finish its consumer")

    require(final["tasks"]["producer"] == producer and final["tasks"]["consumer"]["value"] == 42,
            "valid consumer lost its original producer or exact input")
    settled = acceptances()
    require([row[1:3] for row in settled if row[2] == "succeeded"]
            == [("a_left", "succeeded"), ("consumer", "succeeded"), ("producer", "succeeded")]
            and original_producer in settled and len({row[3] for row in settled}) == len(settled),
            f"consumer receipts were conflated or the producer repeated: {settled}")
    edges = sorted(engine.rows("task, predecessor, slot, parameter", "edge", "run = ?", "parent"))
    require(edges == [("a_left", "producer", "left", "label"), ("consumer", "producer", "right", "value")],
            f"a consumer did not pin its exact port: {edges}")
    effects = {"producer": 1, "consumer": 1, "a_left": 1}
    require(invoke("exact settled resume", resume) == final and acceptances() == settled,
            "resume changed a settled receipt")
    check_effects(root, effects)

    if stored and not yaml:
        # An engine rerun of one consumer binds the producer's retained
        # pair. Binding a receipt binds all of its outputs, so each must be
        # intact: with the sibling slot's bytes offline it refuses.
        rerun = [flow, "rerun", source, *store, "--parent", "parent", "--from", "a_left"]
        right = blob(cas, producer["outputs"]["right"])
        offline_right = root / "offline-right"
        right.rename(offline_right)
        try:
            unchanged = db_snapshot(db, ignore_empty_wal=True)
            invoke("rerun refuses a producer with a missing slot", [*rerun, "--dry-run"], code=2,
                   error="RERUN_MISSING_PREREQUISITE")
            require(db_snapshot(db, ignore_empty_wal=True) == unchanged, "a refused rerun wrote")
        finally:
            offline_right.rename(right)
        dry = invoke("plan a rerun of the left consumer", [*rerun, "--dry-run"])["decision"]
        actions = {task["task"]: (task["action"], task.get("commit")) for task in dry["tasks"]}
        receipts = {row[1]: row[3] for row in settled}
        require(actions == {"a_left": ("run", None), "consumer": ("bind", receipts["consumer"]),
                            "producer": ("bind", receipts["producer"])},
                f"rerun did not bind the retained pair: {dry}")
        linked = invoke("rerun only the left consumer", [*rerun, "--run-id", "target"])
        require(linked["decision"] == dry, "the rerun took another decision than its plan")
        report = linked["report"]
        require(report["tasks"]["a_left"]["value"] == 17
                and report["tasks"]["producer"]["outputs"] == producer["outputs"],
                f"rerun lost the selected slot: {report}")
        effects["a_left"] = 2
        check_effects(root, effects)
        require([row for row in acceptances() if row[0] == "parent"] == settled,
                "the rerun changed the parent's receipts")

    if stored:
        # A settled deployment is copied passively and the copy's external
        # values verify against the store before it may be activated.
        status = invoke("read the deployment authority", [flow, "restore", "status", *db_args])
        expect = ["--expect-incarnation", status["incarnation"]]
        invoke("deactivate the settled fanout", [flow, "restore", "deactivate", *db_args, *expect])
        copy = root / "copy.sqlite"
        invoke("copy the inactive fanout", [flow, "restore", "copy", *db_args, "--target-db", copy,
                                            *expect])
        left = blob(cas, producer["outputs"]["left"])
        data = left.read_bytes()
        left.unlink()
        damaged = invoke("validate refuses a copy with a missing slot",
                         [flow, "restore", "validate", "--db", copy, *expect, "--artifact-root", cas],
                         code=1)
        require(damaged["problems"], f"a missing slot validated: {damaged}")
        left.write_bytes(data)
        clean = invoke("validate the copy against its store",
                       [flow, "restore", "validate", "--db", copy, *expect, "--artifact-root", cas])
        require(not clean["problems"], f"intact copy did not validate: {clean}")
        require(invoke("inspect the copy", [flow, "inspect", "--db", copy, "--run-id", "parent"])
                == final, "the copy lost the fanout results")

    source.unlink()
    if yaml:
        manifest.unlink()
    cas.rename(root / "offline-cas")
    require(invoke("source- and CAS-free fanout inspect", [*inspect, "--run-id", "parent"]) == final,
            "inspection needed source or lost the fanout report")
    check_effects(root, effects)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-fanout-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        for mixed in (False, True):
            for yaml in (False, True):
                for mode in ("fresh", "ok", "missing", "corrupt", "producer-failure"):
                    check(root / f"{mixed}-{'yaml' if yaml else 'python'}-{mode}",
                          flow, python, env, yaml=yaml, mode=mode, mixed=mixed)
    print(f"PASS installed SQLite Python/YAML named fanout and slot repair: {wheel}")


if __name__ == "__main__":
    main()
