"""Installed SQLite two-slot producer with two independent scalar consumers.

`check` runs on the execution engine: each consumer reads only the slot it
selects, a slot whose bytes are missing or corrupt blocks only its own
consumer (the sibling settles), putting the bytes back and resuming
finishes it, and an engine rerun of one consumer binds the producer's
retained pair. `legacy_check` and its passive-recovery helpers are the old
named route's journey (artifact-restore, recovery-*, catalog ancestry),
which no plain named plan reaches now; the catalog browser test still
imports them.
"""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_linked_json import corrupt
from ordinary_named_outputs import SDK_EXECUTE, authoring_sources, native
from ordinary_named_recovery import history
from recovery_support import mutate_copy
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
SDK_INSPECT = "import json, sys; from flow_sdk.local import inspect; print(json.dumps(inspect(sys.argv[1])))"

SDK_SLOT_RESTORE = """\
import json
import sys
from flow_sdk.local import restore_artifact

backup, cas, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
print(json.dumps(restore_artifact("producer", backup, artifact_root=cas, slot="left", **backend)))
"""

def fanout_sources(*, mixed):
    implementation, decorated, manifest = authoring_sources(mixed=mixed)
    return implementation + LEFT, decorated + LEFT_DECORATOR + LEFT.lstrip(), manifest + LEFT_YAML


def check_passive_linked_consumer(root, flow, authoring, target, cas, selected, report,
                                  target_incarnation, invoke, inspect_copy=None):
    copy = root / "passive-linked.sqlite"
    expected = ["--expect-incarnation", target_incarnation]
    storage = ["--artifact-root", cas]

    def recover(verb, db, *args, code=0):
        return invoke(verb, [flow, f"recovery-{verb}", "--db", db, *args], code=code)

    def retained(db):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
            tables = ("preview_rerun_link", "deployment_history", "invocation",
                      "attempt", "accepted", "outcome_outbox", "worker")
            return {table: reader.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                    for table in tables}

    active = recover("status", target)
    require(active["active"] and active["incarnation"] == target_incarnation,
            "expected original target authority")
    inactive = {**active, "active": False}
    evidence = retained(target)
    require(len(evidence["accepted"]) == 1, "target does not have one exact receipt")
    recover("validate", target, *expected, *storage, code=2)
    require(recover("deactivate", target, *expected) == inactive
            and retained(target) == evidence, "deactivation changed linked evidence")
    require(recover("copy", target, *expected, *storage, "--target-db", copy) == inactive,
            "passive named copy lost original target authority")
    require(history(copy) == history(target), "copy changed manifest or retained history")
    before = history(copy)
    recover("validate", copy, "--expect-incarnation", report["rerun"]["parent"]["incarnation"],
            *storage, code=2)
    recover("validate", copy, *expected, code=2)
    exact = selected.read_bytes()
    corrupt(selected, exact)
    wrong = selected.read_bytes()
    rejected = root / "rejected-linked.sqlite"
    recover("copy", target, *expected, *storage, "--target-db", rejected, code=2)
    recover("validate", copy, *expected, *storage, code=2)
    require(not rejected.exists() and selected.read_bytes() == wrong,
            "corrupt occupied object was changed or allowed publication")
    selected.unlink()
    recover("copy", target, *expected, *storage, "--target-db", rejected, code=2)
    require(not rejected.exists(), "copy was published with missing selected bytes")
    recover("validate", copy, *expected, *storage, code=2)
    selected.write_bytes(exact)
    selected.chmod(0o400)
    require(recover("validate", copy, *expected, *storage) == inactive,
            "exact selected bytes did not validate")
    recover("activate", copy, *expected, *storage, code=2)
    invoke("refuse linked resume on passive copy",
           [flow, "resume-linked", *authoring, "--db", copy, *storage], code=2)

    offline = root / "passive-cas-offline"
    cas.rename(offline)
    try:
        require(recover("status", copy) == inactive
                and invoke("inspect verified copy with CAS offline",
                           [flow, "inspect", "--db", copy]) == report,
                "offline copy inspection lost the exact target or original producer")
        if inspect_copy:
            offline_target = target.with_name("offline-target.sqlite")
            source_paths = [Path(path) for path in authoring if path != "--yaml"]
            parked = [(target, offline_target), *((path, path.with_suffix(".offline")) for path in source_paths)]
            for path, moved in parked:
                path.rename(moved)
            try:
                inspect_copy(copy)
            finally:
                for path, moved in reversed(parked):
                    moved.rename(path)
    finally:
        offline.rename(cas)
    require(history(copy) == before and retained(target) == evidence,
            "passive validation or reads changed linked evidence")

    if "--yaml" in authoring:
        return
    _, encoded = evidence["preview_rerun_link"][0]
    crossed = json.loads(encoded)
    crossed["named_input"]["failed_consumer"]["fence"]["deployment"]["incarnation"] = target_incarnation
    wrong_plan = json.dumps(crossed, separators=(",", ":")).encode()
    marker = "sha256:" + hashlib.sha256(wrong_plan).hexdigest()
    drop_outcome = "DELETE FROM outcome_outbox; DELETE FROM accepted; "
    faults = {
        "crossed": f"UPDATE deployment SET preview_rerun_digest = '{marker}'",
        "bundle": "UPDATE accepted SET bundle = x'00'",
        "pending": drop_outcome + "DELETE FROM attempt; UPDATE invocation SET state = 'ready', epoch = 0",
        "held": drop_outcome + "UPDATE attempt SET state = 'held'; UPDATE invocation SET state = 'held'",
    }
    for fault, sql in faults.items():
        damaged = root / f"named-link-{fault}.sqlite"
        with (closing(sqlite3.connect(copy.as_uri() + "?mode=ro", uri=True)) as reader,
              closing(sqlite3.connect(damaged)) as writer):
            reader.backup(writer)
            if fault == "crossed":
                # Corrupt only the same-sized proof bytes in a throwaway
                # copy. Preserve the schema and its immutable-link trigger.
                with writer.blobopen("preview_rerun_link", "plan", 1) as plan:
                    plan.write(wrong_plan)
            writer.executescript(sql)
        damaged.chmod(0o600)
        damaged_before = history(damaged)
        recover("status", damaged, code=2)
        recover("validate", damaged, *expected, *storage, code=2)
        require(history(damaged) == damaged_before, f"refusing {fault} changed the copy")


def check_linked_recovery(root, flow, python, authoring, db, cas, producer, backup_bytes, invoke,
                          inspect_linked, inactive_linked):
    parent_before = db_snapshot(db, ignore_empty_wal=True)
    failed, sibling, upstream = native(db)
    selected = producer["named_outputs"]["left"]
    target = root / "linked.sqlite"
    choose = [flow, "rerun", *authoring, "--from-db", db, "--artifact-root", cas]
    execute = [*choose, "--db", target]
    invoke("refuse named rerun before byte repair", [*execute, "--task", "a_left"], code=2)
    require(not target.exists(), "missing retained bytes created a target")

    backup = root / "left-backup"
    backup.write_bytes(backup_bytes)
    repaired = invoke("repair after definitive input-read failure",
                      [flow, "artifact-restore", "producer", backup, "--slot", "left",
                       "--db", db, "--artifact-root", cas])
    require(repaired["object"] == selected, "repair selected a different artifact")
    for selection in (
        ["--task", "consumer"],
        ["--task", "producer"],
        ["--task", "a_left", "--task", "consumer"],
        ["--task", "a_left", "--include-upstream"],
    ):
        invoke("refuse unsupported named selection", [*execute, *selection], code=2)
        require(not target.exists(), "unsupported selection created a target")

    # Only the selected slot's bytes are required. The complete named bundle
    # still authenticates this slot and supplies the original producer digest.
    other = producer["named_outputs"]["right"]["artifact"]
    other_path = cas / other["workspace_id"] / ("blob-" + other["blob_digest"].removeprefix("sha256:"))
    other_path.rename(root / "offline-right")
    dry = invoke("plan exact named input", [*choose, "--task", "a_left", "--dry-run"])["rerun"]
    report = invoke("rerun only the failed named consumer", [*execute, "--task", "a_left"])
    require(report["rerun"] == dry and list(report["tasks"]) == ["a_left"]
            and report["tasks"]["a_left"]["value"] == 17, "wrong selected target outcome")
    source_link = json.loads(failed[-1])
    producer_completion = source_link["producer"]["completion"]
    require(dry["reused"] == {"a_left": {"producer": {
        "commit": upstream[1], "outcome": producer_completion["outcome"],
    }}} and dry["retained_objects"] == {"producer": selected["artifact"]}
            and dry["objects"] == {"outputs": {"producer": selected["codec"]}}
            and dry["named_input"] == {"parameter": "label", "slot": "left", "original_failure": {
                "commit": failed[1], "outcome": source_link["consumer"]["outcome"],
            }}, "linked report lost the producer or original failed receipt")
    child, = native(target)
    require(child[1] not in {failed[1], sibling[1], upstream[1]} and child[2:] == (1, 0, None),
            "target did not accept a fresh ordinary scalar attempt")
    check_effects(root, {"producer": 1, "consumer": 1, "a_left": 1})
    offline_parent = root / "offline-parent.sqlite"
    db.rename(offline_parent)
    linked_resume = [flow, "resume-linked", *authoring, "--db", target, "--artifact-root", cas]
    require(invoke("resume exact target with parent offline", linked_resume) == report,
            "linked resume lost the target outcome or provenance")
    require(native(target) == [child], "exact resume changed the target receipt")
    target_before = db_snapshot(target, ignore_empty_wal=True)
    first = authoring[-1]
    authored = first.read_text(encoding="utf-8")
    slot = "output: left" if len(authoring) > 1 else '"output": "left"'
    size = "max_bytes: 8" if len(authoring) > 1 else '"max_bytes": 8'
    for old, new in ((slot, slot.replace("left", "right")), (size, size.replace("8", "9"))):
        require(old in authored, "fixture no longer changes the named pin")
        first.write_text(authored.replace(old, new), encoding="utf-8")
        invoke("refuse drift with parent offline", linked_resume, code=2)
    first.write_text(authored, encoding="utf-8")
    cas.rename(root / "offline-linked-cas")
    try:
        require(invoke("inspect exact target with parent and CAS offline",
                       [flow, "inspect", "--db", target]) == report, "offline report lost the slot proof")
        require(invoke("SDK validates the offline named lineage report",
                       [python, "-I", "-c", SDK_INSPECT, target]) == report,
                "SDK lost linked named provenance")
        attempt = child[1].removeprefix("local:")
        trace = invoke("trace exact linked named slot offline",
                       [flow, "catalog", "upstream", target, "a_left", attempt])["ancestry"]
        require(trace["edges"] == [{"consumer": "a_left", "input": "label", "upstream": "producer",
                                    "upstream_scope": "retained-parent", "upstream_slot": "left"}]
                 and [row["commit"] for row in trace["nodes"]] == [child[1]]
                 and [row["commit"] for row in trace["parent"]["nodes"]] == [upstream[1]],
                 "linked ancestry conflated the parent and target or lost the selected slot")
        if inspect_linked and not inactive_linked:
            inspect_linked(target, trace, producer_completion, source_link["consumer"])
    finally:
        (root / "offline-linked-cas").rename(cas)
    try:
        require(db_snapshot(target, ignore_empty_wal=True) == target_before,
                "rerun or exact resume changed settled history")
        if inspect_linked is None or inactive_linked:
            selected_ref = selected["artifact"]
            selected_blob = cas / selected_ref["workspace_id"] / ("blob-" + selected_ref["blob_digest"].removeprefix("sha256:"))
            def inspect_copy(copy):
                inspect_linked(copy, trace, producer_completion, source_link["consumer"])

            check_passive_linked_consumer(root, flow, authoring, target, cas, selected_blob,
                                          report, trace["deployment"]["incarnation"], invoke,
                                          inspect_copy if inspect_linked else None)
    finally:
        offline_parent.rename(db)
        (root / "offline-right").rename(other_path)
    require(db_snapshot(db, ignore_empty_wal=True) == parent_before,
            "rerun or passive recovery changed the original history")


def legacy_check(root, flow, python, env, *, yaml, mode, mixed=False, inspect_linked=None,
                 inactive_linked=False):
    root.mkdir()
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    source, manifest, db = (root / name for name in ("tasks.py", "dag.yaml", "run.sqlite"))
    implementation, decorated, manifest_text = fanout_sources(mixed=mixed)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    authoring = [source, "--yaml", manifest] if yaml else [source]
    (root / "mode").write_text("missing" if mode == "producer-failure" else "ok", encoding="utf-8")
    db_args = ["--db", db]
    store = [*db_args, "--artifact-root", cas]

    def invoke(label, argv, *, code=0):
        raw = command(label, argv, root, env, code=code)
        if code == 2:
            require(not raw, f"{label} emitted a report on refusal")
            return None
        return json.loads(raw)

    if mode == "fresh":
        tasks = invoke("uninterrupted two-worker fanout", [flow, "run", *authoring, *store,
                                                           "--workers", "2"])["tasks"]
        require(tasks["a_left"]["value"] == 17 and tasks["consumer"]["value"] == 42
                and tasks["producer"]["named_outputs"].keys() == {"left", "right"},
                "ordinary run did not finish both independent branches")
        check_effects(root, {"producer": 1, "a_left": 1, "consumer": 1})
        return

    initial = invoke("producer-only run", [flow, "run", *authoring, *store, "--max-attempts", "1"], code=1)
    original_producer, = native(db)
    check_effects(root, {"producer": 1})
    tasks = initial["tasks"]
    if mode == "producer-failure":
        require(tasks["producer"]["status"] == "failed" and "named_outputs" not in tasks["producer"]
                and original_producer[2:] == (0, 0, None)
                and tasks["a_left"] == tasks["consumer"] == {"status": "blocked"},
                "failed producer granted result authority or unblocked a consumer")
        return
    require(tasks["a_left"] == tasks["consumer"] == {"status": "pending"}, "consumer dispatched early")
    producer = tasks["producer"]
    require(original_producer[2:] == (1, 1, None), "producer lacks a complete bundle receipt")
    (root / "mode").unlink()
    before = db_snapshot(db, ignore_empty_wal=True)
    inspect = [flow, "inspect", *db_args]
    resume = [flow, "resume", *authoring, *store]
    first = manifest if yaml else source
    authored = first.read_text(encoding="utf-8")
    old_slot = "output: left" if yaml else '"output": "left"'
    old_limit = "max_bytes: 8" if yaml else '"max_bytes": 8'
    for changed in (
        authored.replace(old_slot, old_slot.replace("left", "right")),
        authored.replace(old_limit, old_limit.replace("8", "9")),
    ):
        first.write_text(changed, encoding="utf-8")
        invoke("refuse changed binding or codec", resume, code=2)
    first.write_text(authored, encoding="utf-8")
    require(db_snapshot(db, ignore_empty_wal=True) == before, "plan drift changed native history")
    check_effects(root, {"producer": 1})

    if mode == "ok":
        crossed = root / "crossed.sqlite"
        mutate_copy(db, crossed, """UPDATE deployment SET ordinary_input_bindings = CAST(
            replace(CAST(ordinary_input_bindings AS TEXT), '"slot":"left"', '"slot":"right"') AS BLOB)""",
            trigger="ordinary_input_bindings_immutable")
        crossed.chmod(0o600)
        crossed_before = db_snapshot(crossed, ignore_empty_wal=True)
        invoke("refuse crossed sealed pin", [flow, "resume", *authoring, "--db", crossed,
                                             "--artifact-root", cas], code=2)
        require(db_snapshot(crossed, ignore_empty_wal=True) == crossed_before,
                "crossed proof admitted a worker")
        selected = producer["named_outputs"]["left"]
        ref = selected["artifact"]
        digest = ref["blob_digest"].removeprefix("sha256:")
        blob = cas / ref["workspace_id"] / ("blob-" + digest)
        backup = root / "left-backup"
        blob.rename(backup)
        repaired = invoke("repair a slot of the retained fanout",
                          [flow, "artifact-restore", "producer", backup, "--slot", "left", *store])
        require(repaired["object"] == selected and db_snapshot(db, ignore_empty_wal=True) == before,
                "slot repair changed fanout receipt history")
        sdk = [python, "-I", "-c", SDK_EXECUTE, "resume", source, db, cas]
        if yaml:
            sdk.append(manifest)
        final = invoke("SDK resume both consumers", sdk)
    else:
        ref = producer["named_outputs"]["left"]["artifact"]
        digest = ref["blob_digest"].removeprefix("sha256:")
        blob = cas / ref["workspace_id"] / ("blob-" + digest)
        data = blob.read_bytes()
        blob.unlink()
        if mode == "corrupt":
            blob.write_bytes(bytes([data[0] ^ 1]) + data[1:])
            blob.chmod(0o400)
        # With one worker, the invalid a_left claim precedes consumer.
        final = invoke(f"settle one bad slot without stranding sibling ({mode})", resume, code=1)
        failure = final["tasks"]["a_left"]
        require(failure["status"] == "failed" and failure["stage"] == "input_read"
                and "value" not in failure, "bad slot received consumer success authority")
        if mode == "missing" and not mixed:
            check_linked_recovery(root, flow, python, authoring, db, cas, producer, data, invoke,
                                  inspect_linked, inactive_linked)

    require(final["tasks"]["producer"] == producer and final["tasks"]["consumer"]["value"] == 42,
            "valid consumer lost its original producer or exact input")
    if mode == "ok":
        require(final["tasks"]["a_left"]["value"] == 17, "wrong left scalar result")
    outcomes = native(db)
    left, right, retained = outcomes
    require(retained == original_producer and left[2:4] == (int(mode == "ok"), 0) and right[2:4] == (1, 0)
            and len({left[1], right[1], retained[1]}) == 3, "consumer receipts were conflated or producer repeated")
    links = {}
    for receipt, slot, parameter in ((left, "left", "label"), (right, "right", "value")):
        link = json.loads(receipt[-1])
        links[slot] = link
        require(link["producer"]["completion"]["commit"] == original_producer[1]
                and link["consumer"]["commit"] == receipt[1]
                and link["reference"] == producer["named_outputs"][slot]["artifact"]
                and link["parameter"] == parameter, "consumer receipt did not pin its exact port")
    require(links["left"]["producer"] == links["right"]["producer"], "the consumers pinned different producers")
    effects = {"producer": 1, "consumer": 1}
    if mode == "ok" or (mode == "missing" and not mixed):
        effects["a_left"] = 1
    require(invoke("exact settled resume", resume, code=0 if mode == "ok" else 1) == final
            and native(db) == outcomes, "resume changed a settled receipt")
    check_effects(root, effects)

    source.unlink()
    if yaml:
        manifest.unlink()
    offline_cas = root / "offline-cas"
    cas.rename(offline_cas)
    require(invoke("source- and CAS-free fanout inspect", inspect) == final,
            "inspection needed source or lost the fanout report")
    for slot, task, parameter in (("left", "a_left", "label"), ("right", "consumer", "value")):
        attempt = links[slot]["consumer"]["fence"]["attempt"]
        args = [flow, "catalog", "upstream", db, task, attempt]
        if slot == "left" and mode != "ok":
            invoke("failed branch has no success ancestry", args, code=2)
            continue
        trace = invoke("exact offline consumer ancestry", args)["ancestry"]
        require(trace["edges"] == [{"consumer": task, "input": parameter, "upstream": "producer",
                                    "upstream_slot": slot}]
                and [row["commit"] for row in trace["nodes"]] == [links[slot]["consumer"]["commit"], retained[1]],
                "sibling leaked into exact ancestry or original slot evidence was lost")

    if mode == "ok":
        offline_cas.rename(cas)
        authority = invoke("read recovery authority", [flow, "recovery-status", *db_args])
        expect = ["--expect-incarnation", authority["incarnation"]]
        invoke("deactivate settled fanout", [flow, "recovery-deactivate", *db_args, *expect])
        target = root / "retained.sqlite"
        invoke("copy both receipts and slots", [flow, "recovery-copy", *store, *expect, "--target-db", target])
        invoke("verify inactive fanout", [flow, "recovery-validate", "--db", target, *expect, "--artifact-root", cas])
        require(history(target) == history(db), "passive copy changed receipt history")
        cas.rename(offline_cas)
        require(invoke("inspect stopped copy", [flow, "inspect", "--db", target]) == final,
                "passive copy lost fanout results")
    else:
        invoke("incomplete fanout has no passive copy proof", [flow, "recovery-status", *db_args], code=2)
    check_effects(root, effects)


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
