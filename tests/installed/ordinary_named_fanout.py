"""Installed SQLite two-slot producer with two independent scalar consumers."""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_cancel import SDK_READ, check_ack
from ordinary_linked_json import corrupt
from ordinary_named_outputs import SDK_EXECUTE, authoring_sources, native
from ordinary_named_recovery import history
from ordinary_placed_json_recovery import mutate_copy
from ordinary_placed_json_cancel import read_cut
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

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

SDK_PLACEMENT = """\
import json
from pathlib import Path
import sys
from flow_sdk.local import LocalCommandError, LocalRunIncomplete, run, resume

action, source, db, cas, policy, *yaml = sys.argv[1:]
storage = {"postgres": True} if db == "--postgres" else {"db": db}
try:
    report = {"run": run, "resume": resume}[action](
        source, artifact_root=cas, **storage,
        placement=json.loads(Path(policy).read_bytes()),
        yaml=yaml[0] if yaml else None,
    )
except LocalRunIncomplete as error:
    print(json.dumps(error.report))
    sys.exit(1)
except (ValueError, LocalCommandError) as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""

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
                       [flow, "catalog", "ordinary-upstream", target, "a_left", attempt])["ancestry"]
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


def check(root, flow, python, env, *, yaml, mode, mixed=False, inspect_linked=None, inactive_linked=False):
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

    def refuse_placement(action):
        policy = {
            "groups": {"left": {"tasks": ["a_left"]}},
            "group_routes": {"left": ["left"]},
            "requires": {"a_left": ["decode"]},
            "profiles": {
                "online": {"exclude": {"tasks": ["a_left"]}},
                "left": {"capabilities": ["decode"], "online": action == "resume"},
            },
        }
        if action == "run":
            policy["retain_offline"] = True
        else:
            policy["expected_revision"] = 1
        config = root / "placement.json"
        config.write_text(json.dumps(policy), encoding="utf-8")
        before = db_snapshot(db, ignore_empty_wal=True) if db.exists() else None
        invoke(f"refuse named placement {action}",
               [flow, action, *authoring, *store, "--placement", config], code=2)
        invoke(f"SDK refuses named placement {action}",
               [python, "-I", "-c", SDK_PLACEMENT, action,
                source, db, cas, config, *([manifest] if yaml else [])], code=2)
        after = db_snapshot(db, ignore_empty_wal=True) if db.exists() else None
        require(after == before, "refused placement initialized or changed the named run")

    if mode == "fresh":
        tasks = invoke("uninterrupted two-worker fanout", [flow, "run", *authoring, *store,
                                                           "--workers", "2"])["tasks"]
        require(tasks["a_left"]["value"] == 17 and tasks["consumer"]["value"] == 42
                and tasks["producer"]["named_outputs"].keys() == {"left", "right"},
                "ordinary run did not finish both independent branches")
        check_effects(root, {"producer": 1, "a_left": 1, "consumer": 1})
        return

    if mode == "ok" and mixed:
        refuse_placement("run")
        check_effects(root, {})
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
    if mode == "ok" and not mixed:
        refuse_placement("resume")
        require(native(db) == [original_producer], "refused placement changed producer receipt")
        check_effects(root, {"producer": 1})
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
        args = [flow, "catalog", "ordinary-upstream", db, task, attempt]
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


def check_placed_passive(root, flow, python, env, db, cas, authoring, config, report, *, faults, inspect_copy=None):
    def invoke(verb, database, *args, code=0):
        raw = command(verb, [flow, verb, "--db", database, *args], root, env, code=code)
        if code == 2:
            require(not raw, f"{verb} returned a report on refusal")
            return None
        return json.loads(raw)

    active = invoke("recovery-status", db)
    inactive = {**active, "active": False}
    storage = ["--artifact-root", cas]
    expect = ["--expect-incarnation", active["incarnation"]]
    target = root / "placed-passive.sqlite"
    invoke("recovery-copy", db, *expect, *storage, "--target-db", target, code=2)
    require(not target.exists(), "copy published from active source")
    require(invoke("recovery-deactivate", db, *expect) == inactive, "wrong deactivated identity")
    original = history(db)
    outputs = report["tasks"]["producer"]["named_outputs"]
    for output in outputs.values():
        ref = output["artifact"]
        blob = cas / ref["workspace_id"] / ("blob-" + ref["blob_digest"].removeprefix("sha256:"))
        saved = blob.with_name("saved-" + blob.name)
        blob.rename(saved)
        try:
            invoke("recovery-copy", db, *expect, *storage, "--target-db", target, code=2)
            exact = saved.read_bytes()
            blob.write_bytes(bytes([exact[0] ^ 1]) + exact[1:])
            blob.chmod(0o400)
            invoke("recovery-copy", db, *expect, *storage, "--target-db", target, code=2)
            require(not target.exists(), "bad slot published a copy")
        finally:
            saved.replace(blob)
    require(invoke("recovery-copy", db, *expect, *storage, "--target-db", target) == inactive,
            "copy did not retain original inactive authority")
    require(history(target) == original, "copy changed receipts, registrations or admissions")
    invoke("recovery-validate", target, *expect, code=2)
    invoke("recovery-validate", target, "--expect-incarnation", "stale", *storage, code=2)
    require(invoke("recovery-validate", target, *expect, *storage) == inactive,
            "exact named bytes and history did not validate")
    # This copy stays passive: deliberate activation under a fresh incarnation
    # is exercised by ordinary_restore_activation.py. A stale pin never activates.
    invoke("recovery-activate", target, "--expect-incarnation", "stale", *storage, code=2)
    require(history(target) == original, "refused activation changed the copy")
    config_data = json.loads(config.read_bytes())
    config.write_text(json.dumps(config_data | {"expected_revision": report["placement_revision"]}))
    command("refuse inactive placed named resume",
            [flow, "resume", *authoring, "--db", target, *storage, "--placement", config],
            root, env, code=2)
    command("refuse inactive linked resume",
            [flow, "resume-linked", *authoring, "--db", target, *storage], root, env, code=2)

    for path in [*filter(lambda arg: isinstance(arg, Path), authoring), config, cas]:
        path.rename(path.with_name(path.name + ".offline"))
    offline_db = db.with_suffix(".offline")
    db.rename(offline_db)
    try:
        require(invoke("recovery-status", target) == inactive
                and invoke("inspect", target) == report, "source/CAS-free inspection changed the report")
        sdk = command("SDK inspect verified placed named copy",
                      [python, "-I", "-c", SDK_INSPECT, target], root, env)
        if report["tasks"].get("a_left", {}).get("status") == "cancelled":
            for name in ("a_left", "consumer"):
                Journey(root, None).command(
                    "refuse cancellation on the inactive copy", [flow, "cancel", name, "--db", target],
                    cwd=root, env=env, code=2, error="could not confirm local preview cancellation",
                )
        if inspect_copy:
            inspect_copy(target)
    finally:
        offline_db.rename(db)
    require(json.loads(sdk) == report and history(target) == history(db) == original,
            "passive reads or refused mutation changed the exact history")
    cas.with_name(cas.name + ".offline").rename(cas)

    if faults:
        remove = """DELETE FROM outcome_outbox WHERE commit_id IN
            (SELECT commit_id FROM accepted WHERE task = 'a_left');
            DELETE FROM accepted WHERE task = 'a_left'; """
        mutations = [
            ("wrong-admission", "UPDATE attempt SET placement_revision = 2 WHERE task = 'producer'"),
            ("bad-bundle", "UPDATE accepted SET bundle = x'00' WHERE task = 'producer'"),
        ]
        cross_edge = "UPDATE invocation SET inputs = (SELECT inputs FROM invocation WHERE task = 'consumer') WHERE task = 'a_left'"
        if report["tasks"]["a_left"]["status"] == "cancelled":
            mutations.extend([
                ("crossed-slot", cross_edge),
                ("dispatched", "UPDATE invocation SET state = 'ready', epoch = 1 WHERE task = 'a_left'"),
                ("nonzero-cancellation", "UPDATE invocation SET epoch = 1 WHERE task = 'a_left'"),
            ])
        else:
            mutations.extend([
                ("crossed-slot", "UPDATE accepted SET named_input = (SELECT named_input FROM accepted "
                 "WHERE task = 'consumer') WHERE task = 'a_left'"),
                ("held", remove + "UPDATE attempt SET state = 'held' WHERE task = 'a_left'; "
                 "UPDATE invocation SET state = 'held' WHERE task = 'a_left'"),
                ("cancelled-with-attempt", "UPDATE invocation SET state = 'cancelled', epoch = 0 WHERE task = 'a_left'"),
            ])
        for name, sql in mutations:
            damaged = root / (name + ".sqlite")
            if name == "held":
                with (closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as reader,
                      closing(sqlite3.connect(damaged)) as copy):
                    reader.backup(copy)
                    copy.execute("PRAGMA journal_mode=WAL")
                    copy.executescript(sql)
            else:
                mutate_copy(target, damaged, sql)
            before = history(damaged)
            invoke("recovery-validate", damaged, *expect, *storage, code=2)
            invoke("inspect", damaged, code=2)
            absent = root / (name + "-copy.sqlite")
            invoke("recovery-copy", damaged, *expect, *storage, "--target-db", absent, code=2)
            require(not absent.exists() and history(damaged) == before, "damaged history was changed or copied")


def repair_placed_slot(root, flow, python, env, storage, cas, paths, outputs, backup, snapshot,
                       *, sdk_first, writable_env=None):
    artifact = outputs["left"]["artifact"]
    selected = cas / artifact["workspace_id"] / ("blob-" + artifact["blob_digest"].removeprefix("sha256:"))
    sibling = outputs["right"]["artifact"]
    sibling_blob = cas / sibling["workspace_id"] / ("blob-" + sibling["blob_digest"].removeprefix("sha256:"))
    exact = backup.read_bytes()
    wrong = root / "wrong-digest.backup"
    wrong.write_bytes(bytes([exact[0] ^ 1]) + exact[1:])
    crossed = root / "sibling.backup"
    before = snapshot()
    runner = Journey(root, None)

    def cli(file=backup, slot="left", task="producer"):
        selector = ["--slot", slot] if slot else []
        return [flow, "artifact-restore", task, file, *storage, "--artifact-root", cas, *selector]

    def refuse(label, args, selected_env=env):
        require(not runner.command(label, args, cwd=root, env=selected_env, code=2),
                f"{label} returned an acknowledgement")

    sdk = [python, "-I", "-c", SDK_SLOT_RESTORE, backup, cas, *storage]
    for path in paths:
        path.rename(path.with_name(path.name + ".offline"))
    try:
        if selected.exists():
            corrupt = (selected.stat().st_ino, selected.read_bytes())
            refuse("occupied corrupt CAS object", cli())
            require((selected.stat().st_ino, selected.read_bytes()) == corrupt,
                    "restore modified the occupied object")
            selected.unlink()
        require(not sibling_blob.exists(), "fixture must keep the sibling object offline")
        untouched = set(cas.rglob("*"))
        refuse("no named slot", cli(slot=None))
        refuse("unknown slot", cli(slot="unknown"))
        refuse("non-producer task", cli(task="consumer"))
        refuse("wrong bytes at exact length", cli(wrong))
        refuse("sibling bytes for selected slot", cli(crossed))
        refuse("selected bytes for sibling slot", cli(slot="right"))
        if writable_env is not None:
            require(json.loads(runner.command("writable role can inspect", [flow, "inspect", *storage],
                                              cwd=root, env=writable_env))["tasks"]["producer"]["named_outputs"]
                    == outputs, "writable role refusal fixture could not read the producer")
            refuse("writable PostgreSQL reader", cli(), writable_env)
        cas.chmod(0o755)
        try:
            refuse("unsafe CAS root", cli())
        finally:
            cas.chmod(0o700)
        require(set(cas.rglob("*")) == untouched and snapshot() == before,
                "refused repair modified CAS or SQL")

        expected = {"version": 1, "task": "producer", "slot": "left", "object": outputs["left"]}
        first, repeat = (sdk, cli()) if sdk_first else (cli(), sdk)
        for args in (first, repeat):
            baseline = selected.stat().st_ino if selected.exists() else None
            result = runner.command("restore exact configured slot", args, cwd=root, env=env)
            require(json.loads(result) == expected and selected.read_bytes() == exact,
                    "repair did not return or install the pinned object")
            require(baseline is None or selected.stat().st_ino == baseline,
                    "repeat replaced the exact CAS object")
        require(set(cas.rglob("*")) == untouched | {selected} and snapshot() == before,
                "repair changed the sibling slot, placement, receipt or attempt history")
    finally:
        for path in paths:
            path.with_name(path.name + ".offline").rename(path)


def check_placed(root, flow, python, env, *, yaml, damage, inspect_placed=None, inspect_copy=None):
    root.mkdir()
    source, manifest, db, config, cas = (root / name for name in (
        "tasks.py", "dag.yaml", "run.sqlite", "placement.json", "cas",
    ))
    cas.mkdir(mode=0o700)
    implementation, decorated, manifest_text = fanout_sources(mixed=False)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    (root / "mode").write_text("ok", encoding="utf-8")
    authoring = [source, "--yaml", manifest] if yaml else [source]
    storage = ["--db", db, "--artifact-root", cas]
    discover = [flow, "discover-placement", "a_left", "--db", db]
    inspect = [flow, "inspect", "--db", db]
    policy = {
        "groups": {"left": {"tasks": ["a_left"]}},
        "group_routes": {"left": ["reader"]},
        "requires": {"a_left": ["decode"]},
        "profiles": {
            "writer": {"exclude": {"tasks": ["a_left"]}},
            "reader": {"online": False, "capabilities": ["decode"], "allow": {"tasks": ["a_left"]}},
        },
        "retain_offline": True,
    }

    def invoke(label, argv, code=0):
        result = command(label, argv, root, env, code=code)
        if code == 2:
            require(not result, f"{label}: refusal returned a report")
            return None
        return json.loads(result)

    def execute(action, config_data, *, sdk=False, code=0):
        config.write_text(json.dumps(config_data), encoding="utf-8")
        args = (
            [python, "-I", "-c", SDK_PLACEMENT, action,
             source, db, cas, config, *([manifest] if yaml else [])]
            if sdk else [flow, action, *authoring, *storage, "--placement", config]
        )
        return invoke(f"configured named {action}", args, code)

    impossible = policy | {"requires": {"a_left": ["secret"]}}
    execute("run", impossible, code=2)
    if not damage:
        authored = manifest if yaml else source
        original = authored.read_text(encoding="utf-8")
        slot = "output: left" if yaml else '"output": "left"'
        require(slot in original, "fixture did not find the selected left slot")
        authored.write_text(original.replace(slot, slot.replace("left", "right")), encoding="utf-8")
        execute("run", policy, code=2)
        authored.write_text(original, encoding="utf-8")
    require(not db.exists() and not list(cas.iterdir()), "invalid placement created a target")
    check_effects(root, {})
    initial = execute("run", policy, sdk=yaml, code=1)
    require(initial["placement_revision"] == 1
            and initial["tasks"]["a_left"] == {"status": "pending"}
            and initial["tasks"]["consumer"]["value"] == 42,
            "offline branch interfered with accepted online work")
    before = history(db)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
        (incarnation,) = reader.execute("SELECT incarnation FROM deployment").fetchone()
    # A never-dispatched consumer is a recoverable cut (see
    # ordinary_restore_activation.py); reading its status changes nothing.
    status = invoke("recovery status with offline pending consumer",
                    [flow, "recovery-status", "--db", db], 0)
    require(status["incarnation"] == incarnation and status["active"] and history(db) == before,
            "status of the pending named cut changed authority or history")
    original_receipts = native(db)
    require([row[0] for row in original_receipts] == ["consumer", "producer"],
            "offline consumer obtained a receipt")
    check_effects(root, {"producer": 1, "consumer": 1})
    named = initial["tasks"]["producer"]["named_outputs"]
    require(named.keys() == {"left", "right"}, "producer lost named output evidence")
    selected = named["left"]["artifact"]

    files = [source, config, cas, *([manifest] if yaml else [])]
    for path in files:
        path.rename(path.with_suffix(".offline"))
    try:
        require(invoke("inspect stopped named placement", inspect) == initial,
                "inspection changed the original named report")
        pending = invoke("discover offline named consumer", discover)
        require(pending["placement_revision"] == 1 and pending["attempts"] == []
                and pending["compatible_registered_workers"] == []
                and pending["offline_profiles"] == [
                    {"worker_slot": "reader", "compatible": True, "reasons": []},
                ], "offline declaration acquired dispatch authority")
    finally:
        for path in files:
            path.with_suffix(".offline").rename(path)

    replacement = {
        key: value for key, value in policy.items() if key != "retain_offline"
    } | {
        "expected_revision": 1,
        "profiles": policy["profiles"] | {
            "reader": policy["profiles"]["reader"] | {"online": True},
        },
    }
    execute("resume", replacement | {"expected_revision": 2}, code=2)
    execute("resume", replacement | {"requires": {}}, code=2)
    execute("resume", replacement | {
        "profiles": replacement["profiles"] | {
            "reader": replacement["profiles"]["reader"] | {"capabilities": []},
        },
    }, code=2)
    original_source = source.read_bytes()
    source.write_bytes(original_source + b"\n# different exact source\n")
    execute("resume", replacement, code=2)
    source.write_bytes(original_source)
    invoke("refuse unconfigured resume of placed named graph",
           [flow, "resume", *authoring, *storage], 2)
    require(history(db) == before and native(db) == original_receipts,
            "refused replacement changed admitted work")

    blob = cas / selected["workspace_id"] / ("blob-" + selected["blob_digest"].removeprefix("sha256:"))
    exact = blob.read_bytes()
    require(exact == b"false", "fixture left slot should be the exact JSON false")
    sibling = named["right"]["artifact"]
    # Replacement must not read the already-settled sibling's bytes.
    sibling_blob = cas / sibling["workspace_id"] / (
        "blob-" + sibling["blob_digest"].removeprefix("sha256:")
    )
    sibling_bytes = sibling_blob.read_bytes()
    sibling_blob.unlink()
    backup = root / "left.backup"
    backup.write_bytes(exact)
    (root / "sibling.backup").write_bytes(sibling_bytes)
    blob.unlink()
    if damage == "corrupt":
        blob.write_bytes(b"true ")
        blob.chmod(0o400)

    def repair():
        repair_placed_slot(root, flow, python, env, ["--db", db], cas,
                           [path for path in files if path != cas], named, backup,
                           lambda: history(db), sdk_first=yaml)

    if not damage:
        repair()
        require(invoke("inspect after pending slot repair", inspect) == initial
                and invoke("discover after pending slot repair", discover) == pending,
                "repair changed placement or dispatched pending work")
        check_effects(root, {"producer": 1, "consumer": 1})
    final = execute("resume", replacement, sdk=not yaml, code=1 if damage else 0)
    require(final["placement_revision"] == 2
            and all(final["tasks"][task] == initial["tasks"][task]
                    for task in ("producer", "consumer")), "replacement changed retained results")
    if damage:
        require(final["tasks"]["a_left"]["stage"] == "input_read", "bad selected bytes ran the body")
    else:
        require(final["tasks"]["a_left"]["value"] == 17, "consumer did not receive selected slot")
    check_effects(root, {"producer": 1, "consumer": 1} | ({} if damage else {"a_left": 1}))
    settled = native(db)
    require(settled[1:] == original_receipts
            and json.loads(settled[0][-1])["reference"] == selected,
            "replacement lost original receipts or selected slot")
    [attempt] = invoke("discover admitted named consumer", discover)["attempts"]
    require(attempt["attempt_epoch"] == 1 and attempt["placement_revision"] == 2
            and attempt["worker_slot"] == "reader", "consumer lacked exact replacement admission")
    if damage:
        repair()
        require(invoke("inspect after terminal slot repair", inspect) == final,
                "repair changed the terminal input_read failure")
        replay = execute("resume", replacement | {"expected_revision": 2}, code=1)
        require(replay["tasks"] == final["tasks"] and native(db) == settled,
                "replacement requeued an accepted named failure")
        check_effects(root, {"producer": 1, "consumer": 1})
        target = root / "linked.sqlite"
        invoke("refuse linked rerun from a placed named graph",
               [flow, "rerun", *authoring, "--from-db", db, "--artifact-root", cas,
                "--db", target, "--task", "a_left"], 2)
        require(not target.exists(), "refused linked rerun created a target")
        invoke("failed named graph has no passive authority",
               [flow, "recovery-status", "--db", db], 2)
    else:
        sibling_blob.write_bytes(sibling_bytes)
        sibling_blob.chmod(0o400)
        if inspect_placed is None:
            check_placed_passive(root, flow, python, env, db, cas, authoring, config, final,
                                 faults=not yaml and inspect_copy is None, inspect_copy=inspect_copy)
        else:
            for path in files:
                path.rename(path.with_name(path.name + ".offline"))
            inspect_placed(db)


def check_preferred_named_fallback(root, flow, env, *, scenario):
    """Use the existing stock configured fanout without any task-source edits."""
    root.mkdir()
    source, db, config, cas = (root / name for name in ("tasks.py", "run.sqlite", "placement.json", "cas"))
    cas.mkdir(mode=0o700)
    _, decorated, _ = fanout_sources(mixed=False)
    source.write_text(decorated, encoding="utf-8")
    (root / "mode").write_text("ok", encoding="utf-8")
    revising = scenario == "offline-policy-update"
    waiting = scenario == "epoch-zero" or revising
    ranked = scenario == "eligible-preferred"
    preferred = {"eligible-preferred": "replacement", "hard-ineligible": "writer"}.get(scenario, "reader")
    policy = {
        "groups": {"left": {"tasks": ["a_left"]}},
        "group_routes": {"left": ["writer", "reader", "replacement"]},
        "requires": {"a_left": ["decode"]},
        "prefer": {"a_left": preferred},
        "profiles": {
            "writer": {"capabilities": ["decode"]} if ranked else {},
            "reader": {"online": False, "capabilities": ["decode"], "allow": {"tasks": ["a_left"]}},
            "replacement": {"online": not waiting, "capabilities": ["decode"], "allow": {"tasks": ["a_left"]}},
        },
    }
    if revising:
        policy["group_routes"]["left"] = ["writer", "reader"]
        policy["profiles"]["replacement"]["capabilities"] = []
        policy["prefer"]["a_left"] = "writer"

    def emit(label, **facts):
        print(json.dumps({"scenario": scenario, "cut": label, **facts}, sort_keys=True), flush=True)

    def invoke(verb, *args, code=0, error=None):
        raw = command(f"{scenario}: {verb}", [flow, verb, *args, "--db", db], root, env,
                      code=code, error=error)
        if code == 2:
            require(not raw, "refused placement returned a report")
            return None
        return json.loads(raw)

    def execute(verb, candidate, *, code=0, error=None):
        emit(verb, policy=candidate, expected_exit=code,
             source_sha256=hashlib.sha256(source.read_bytes()).hexdigest())
        config.write_text(json.dumps(candidate), encoding="utf-8")
        return invoke(verb, source, "--artifact-root", cas, "--placement", config, code=code, error=error)

    def read_cut(label, report, *, revision, left_revision):
        require(report["placement_revision"] == revision, "wrong placement policy head")
        producer = report["tasks"]["producer"]
        named = producer["named_outputs"]
        require(producer["status"] == "succeeded" and named.keys() == {"left", "right"},
                "producer did not accept the compound JSON slots")
        blobs = {}
        for slot, exact, limit in (("left", b"false", 8), ("right", b'{"numbers":[19,23]}', 48)):
            output = named[slot]
            ref = output["artifact"]
            digest = ref["blob_digest"].removeprefix("sha256:")
            blob = cas / ref["workspace_id"] / ("blob-" + digest)
            data = blob.read_bytes()
            require(output["codec"] == {"id": "json", "version": 1, "max_bytes": limit}
                    and data == exact and ref["byte_count"] == str(len(data))
                    and hashlib.sha256(data).hexdigest() == digest,
                    f"{slot} object does not match its accepted reference")
            blobs[slot] = (blob.stat().st_ino, data)

        # Public discovery supplies the accepted policy; stopped read-only
        # SQLite joins each exact receipt to the original native fence.
        found = invoke("discover-placement", "a_left")
        current = {w["worker_slot"]: w["worker_incarnation"] for w in found["current_workers"]}
        slots = {"writer", "replacement"} if left_revision else {"writer"}
        offline = {"reader"} if left_revision else {"reader", "replacement"}
        compatible = slots if ranked else slots - {"writer"}
        offline_reasons = dict.fromkeys(offline, [])
        if revising:
            if revision == 1:
                offline_reasons["replacement"] = [
                    {"code": "slot_mismatch"}, {"code": "missing_capability", "capability": "decode"},
                ]
            else:
                offline_reasons["reader"] = [{"code": "slot_mismatch"}]
        require(found["placement_revision"] == revision and current.keys() == slots
                and set(found["compatible_registered_workers"]) == {current[slot] for slot in compatible}
                and {p["worker_slot"]: (p["compatible"], p["reasons"]) for p in found["offline_profiles"]}
                == {slot: (not reasons, reasons) for slot, reasons in offline_reasons.items()},
                f"wrong hard eligibility or offline registration: {found}")
        identity = found["invocation"]
        writer = invoke("inspect-placement", identity["run"], identity["revision"], "a_left", current["writer"])
        writer_policy = {"status": "compatible"} if ranked else {
            "status": "denied", "code": "incompatible",
            "reasons": [{"code": "missing_capability", "capability": "decode"}],
        }
        require(writer["policy"] == writer_policy, f"wrong hard policy for the writer: {writer}")

        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
            reader.row_factory = sqlite3.Row
            rows = {
                table: {row["task"]: dict(row) for row in reader.execute(f"SELECT * FROM {table}")}
                for table in ("invocation", "attempt", "accepted")
            }
            epochs = dict(reader.execute("SELECT task, epoch FROM invocation"))
            claim_counts = dict(reader.execute("SELECT task, count(*) FROM attempt GROUP BY task"))
            workers = dict(reader.execute("SELECT incarnation, logical_id FROM worker"))
        expected = {"producer": ("writer", 1), "consumer": ("writer", 1)}
        if left_revision:
            expected["a_left"] = ("replacement", left_revision)
        require(epochs == {"producer": 1, "consumer": 1, "a_left": int(bool(left_revision))}
                and claim_counts == dict.fromkeys(expected, 1) and rows["accepted"].keys() == expected.keys()
                and set(workers.values()) == slots, "unexpected native claim, registration, epoch or receipt")
        check_effects(root, dict.fromkeys(expected, 1))

        completions = {}
        for task, (slot, admitted) in expected.items():
            attempt, receipt = rows["attempt"][task], rows["accepted"][task]
            require(attempt["epoch"] == receipt["epoch"] == 1 and attempt["placement_revision"] == admitted
                    and workers[attempt["worker"]] == slot and attempt["state"] == "accepted"
                    and (admitted != revision or attempt["worker"] == current[slot])
                    and attempt["deployment"] == found["deployment"]["incarnation"]
                    and receipt["succeeded"] == 1 and receipt["commit_id"] == "local:" + attempt["id"],
                    f"{task} did not keep its exact native admission and acceptance")
            completions[task] = {
                "commit": receipt["commit_id"], "outcome": receipt["digest"], "status": "Succeeded",
                "fence": {
                    "attempt": attempt["id"], "epoch": 1, "worker_incarnation": attempt["worker"],
                    "invocation": {"run": attempt["run"], "revision": attempt["revision"], "task": task},
                    "deployment": found["deployment"],
                },
            }
        require(rows["accepted"]["producer"]["named_bundle"] == 1, "producer receipt is not a named bundle")
        links = {}
        for task, slot, parameter, value in (("a_left", "left", "label", 17), ("consumer", "right", "value", 42)):
            if task not in expected:
                require(report["tasks"][task] == {"status": "pending"} and found["attempts"] == [],
                        "the consumer did not stay pending and unclaimed without eligible online workers")
                continue
            result = report["tasks"][task]
            link = links[slot] = json.loads(rows["accepted"][task]["named_input"])
            require(result["status"] == "succeeded" and result["value"] == value
                    and link["port"]["kind"] == "named_output" and link["port"]["name"] == slot
                    and link["parameter"] == parameter and link["reference"] == named[slot]["artifact"]
                    and link["producer"] == {"completion": completions["producer"]}
                    and link["consumer"] == completions[task],
                    f"{task} receipt lost its exact {slot} slot or fence: {link}")
        if left_revision:
            fence = completions["a_left"]["fence"]
            require(found["attempts"] == [{
                "attempt": fence["attempt"], "attempt_epoch": 1, "placement_revision": left_revision,
                "worker_slot": "replacement", "worker_incarnation": fence["worker_incarnation"],
            }], "discovery did not report the only exact left admission")

        emit(label, report=report, epochs=epochs, discovery=found, writer_policy=writer["policy"],
             workers=workers, completions=completions, named_input_links=links,
             attempt_placements={task: rows["attempt"][task]["placement_revision"] for task in expected},
             bundle_sha256={task: hashlib.sha256(row["bundle"]).hexdigest()
                            for task, row in rows["accepted"].items()},
             slot_inodes={slot: ino for slot, (ino, _) in blobs.items()})
        return rows, blobs, found

    if waiting:
        execute("run", policy, code=2, error="offline capacity")
        require(not db.exists() and not list(cas.iterdir()), "offline refusal created a target")
        check_effects(root, {})
    initial = execute("run", policy | ({"retain_offline": True} if waiting else {}), code=int(waiting))
    before, original_blobs, discovery = read_cut("original", initial, revision=1, left_revision=0 if waiting else 1)

    def verify_originals(report, cut, *, previous_discovery):
        rows, blobs, found = cut
        require(found["invocation"] == discovery["invocation"] and found["definition"] == discovery["definition"]
                and blobs == original_blobs, "replacement changed the invocation or named CAS objects")
        require({w["worker_incarnation"] for w in found["current_workers"]}.isdisjoint(
            w["worker_incarnation"] for w in previous_discovery["current_workers"]
        ), "replacement reused an earlier worker incarnation")
        for task in before["accepted"]:
            require(report["tasks"][task] == initial["tasks"][task]
                    and all(rows[table][task] == before[table][task] for table in before),
                    f"replacement rewrote the original {task} invocation, attempt or receipt")

    def refuse(candidate, error, *, queued_report, queued_discovery):
        durable = history(db)
        artifacts = {path: (path.stat().st_ino, path.read_bytes()) for path in cas.rglob("blob-*")}
        execute("resume", candidate, code=2, error=error)
        require(history(db) == durable
                and invoke("inspect") == queued_report
                and invoke("discover-placement", "a_left") == queued_discovery
                and {path: (path.stat().st_ino, path.read_bytes()) for path in cas.rglob("blob-*")} == artifacts,
                "refused proposal changed the policy, registrations, history, or objects")
        check_effects(root, {"producer": 1, "consumer": 1})
        emit("refusal-verified", diagnostic=error)

    previous = discovery
    if revising:
        routed = policy | {
            "expected_revision": 1,
            "group_routes": {"left": ["writer", "replacement"]},
            "profiles": policy["profiles"] | {
                "replacement": policy["profiles"]["replacement"] | {"capabilities": ["decode"]},
            },
        }
        refuse(routed, "offline capacity", queued_report=initial, queued_discovery=discovery)
        queued = execute("resume", routed | {"retain_offline": True}, code=1)
        queued_cut = read_cut("offline-policy-revision", queued, revision=2, left_revision=0)
        verify_originals(queued, queued_cut, previous_discovery=discovery)
        previous = queued_cut[2]
        retained = routed | {"retain_offline": True, "expected_revision": 2}
        refuse(retained | {"expected_revision": 1}, "could not confirm placement activation",
               queued_report=queued, queued_discovery=previous)
        refuse(retained | {"profiles": policy["profiles"]}, "impossible configuration",
               queued_report=queued, queued_discovery=previous)
        refuse(retained | {
            "requires": {"a_left": ["audit", "decode"]},
            "profiles": routed["profiles"] | {
                "replacement": routed["profiles"]["replacement"] | {"capabilities": ["audit", "decode"]},
            },
        }, "could not confirm placement activation", queued_report=queued, queued_discovery=previous)
        policy = routed

    # Reuse the exact source and artifact root; hard eligibility is evaluated
    # before preferences, including the preference for the online writer.
    replacement = policy | {
        "expected_revision": previous["placement_revision"],
        "profiles": policy["profiles"] | {
            "replacement": policy["profiles"]["replacement"] | {"online": True},
        },
    }
    if revising:
        # The settled sibling's bytes must not be read by the waiting task.
        right = initial["tasks"]["producer"]["named_outputs"]["right"]["artifact"]
        blob = cas / right["workspace_id"] / ("blob-" + right["blob_digest"].removeprefix("sha256:"))
        parked = root / "settled-sibling-blob"
        blob.rename(parked)
        try:
            final = execute("resume", replacement)
            require(not blob.exists(), "replacement recreated the sibling's object")
        finally:
            parked.rename(blob)
    else:
        final = execute("resume", replacement)
    revision = previous["placement_revision"] + 1
    final_cut = read_cut("replacement", final, revision=revision, left_revision=revision if waiting else 1)
    verify_originals(final, final_cut, previous_discovery=previous)
    emit("verified", original_fences_and_receipts_unchanged=True, original_slot_artifacts_unchanged=True)


def check_placed_named_cancel(root, flow, python, env, *, yaml, postgres=None, passive=None, inspect_copy=None):
    root.mkdir()
    source, manifest, config, cas = (root / name for name in (
        "tasks.py", "dag.yaml", "placement.json", "cas",
    ))
    db = root / "cancel.sqlite"
    storage = ["--db", db]
    if postgres:
        db = f"named_cancel_{'yaml' if yaml else 'python'}"
        postgres.sql("postgres", f"CREATE DATABASE {db}")
        env = postgres.flow_env(db)
        storage = ["--postgres"]
    cas.mkdir(mode=0o700)
    implementation, decorated, manifest_text = fanout_sources(mixed=False)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    (root / "mode").write_text("ok", encoding="utf-8")
    authoring = [source, "--yaml", manifest] if yaml else [source]
    # Python retains an already-accepted sibling; YAML leaves that sibling
    # ready for the replacement to exercise independent progress after cancel.
    offline = ["a_left", "consumer"] if yaml else ["a_left"]
    policy = {
        "retain_offline": True,
        "profiles": {
            "writer": {"exclude": {"tasks": offline}},
            "reader": {"online": False, "allow": {"tasks": offline}},
        },
    }

    runner = postgres or Journey(root, None)

    def invoke(label, argv, *, code=0, error=None, selected_env=env):
        return runner.command(label, argv, cwd=root, env=selected_env, code=code, error=error)

    def execute(action, specification, code=1):
        config.write_text(json.dumps(specification), encoding="utf-8")
        raw = invoke(action, [flow, action, *authoring, *storage, "--artifact-root", cas,
                              "--placement", config], code=code)
        return json.loads(raw) if code != 2 else raw

    def cut():
        return read_cut(postgres, db, bool(postgres))

    def inspect():
        return json.loads(invoke("inspect placed named graph", [flow, "inspect", *storage]))

    def cancel(*, sdk, expected):
        if sdk:
            ack, observed = json.loads(invoke(
                "SDK cancel and inspect offline named consumer",
                [python, "-I", "-c", SDK_READ, "a_left", *storage],
            ))
            require(observed == expected, "SDK inspection changed unrelated named results")
            raw = json.dumps(ack)
        else:
            raw = invoke("cancel offline named consumer", [flow, "cancel", "a_left", *storage])
        check_ack(raw, "a_left", "cancelled_before_dispatch")
        require(inspect() == expected, "cancel or its replay changed unrelated named results")

    initial = execute("run", policy)
    require(initial["placement_revision"] == 1
            and initial["tasks"]["a_left"] == {"status": "pending"}
            and initial["tasks"]["consumer"]["status"] == ("pending" if yaml else "succeeded"),
            "wrong initial named cancellation fixture")
    original = cut()
    expected_receipts = {"producer"} if yaml else {"producer", "consumer"}
    require(set(original["receipts"]) == set(original["attempts"]) == expected_receipts,
            "pending consumer acquired an attempt or receipt")
    exact_bytes = {
        path: path.read_bytes() for path in cas.rglob("blob-*")
    }
    require(len(exact_bytes) == 2, "expected both producer slots")
    files = [source, config, cas, *([manifest] if yaml else [])]
    for path in files:
        path.rename(path.with_name(path.name + ".offline"))
    pending = json.loads(invoke(
        "discover offline named consumer", [flow, "discover-placement", "a_left", *storage],
    ))
    require(pending["attempts"] == [] and pending["compatible_registered_workers"] == []
            and pending["offline_profiles"] == [
                {"worker_slot": "reader", "compatible": True, "reasons": []},
            ], "target was not compatible and intentionally offline")
    for wrong in ("left", "A_left"):
        require(not invoke("refuse a slot or a crossed task name", [flow, "cancel", wrong, *storage],
                           code=2, error="no matching task"), "bad selector returned an acknowledgement")
    require(cut() == original, "bad selector changed the original run")

    wrong_edge = "SET inputs = (SELECT inputs FROM {schema}invocation WHERE task = 'consumer') WHERE task = 'a_left'"
    if postgres:
        schema = "flow_native_v1."
        # A database copy is not the physically bound active incarnation, so
        # cancel refuses it before reading any task, crossed or not.
        crossed = db + "_crossed"
        postgres.sql("postgres", f"CREATE DATABASE {crossed} TEMPLATE {db}")
        postgres.sql(crossed, f"UPDATE {schema}invocation " + wrong_edge.format(schema=schema))
        crossed_state = postgres.snapshot(crossed)
        require(not invoke("refuse cancel on an inactive copy", [flow, "cancel", "a_left", *storage],
                           selected_env=postgres.flow_env(crossed), code=2,
                           error="native store failed"),
                "inactive copy returned an acknowledgement")
        require(postgres.snapshot(crossed) == crossed_state, "refusal changed the inactive copy")
        # Cross the input in the active database itself so cancel reaches the
        # native crossed-input refusal, then restore the exact original row.
        live_state = postgres.snapshot(db)
        original_inputs = postgres.sql(
            db, f"SELECT encode(convert_to(inputs, 'UTF8'), 'hex') FROM {schema}invocation "
                "WHERE task = 'a_left'").strip()
        require(original_inputs, "missing original named input")
        postgres.sql(db, f"UPDATE {schema}invocation " + wrong_edge.format(schema=schema))
        crossed_state = postgres.snapshot(db)
        require(crossed_state != live_state, "crossed input was not applied")
        require(not invoke("refuse crossed named input", [flow, "cancel", "a_left", *storage],
                           code=2, error="could not confirm local preview cancellation"),
                "crossed input returned an acknowledgement")
        require(postgres.snapshot(db) == crossed_state, "refusal changed crossed history")
        postgres.sql(db, f"UPDATE {schema}invocation SET inputs = convert_from("
                         f"decode('{original_inputs}', 'hex'), 'UTF8') WHERE task = 'a_left'")
        # The UPDATE moves the row physically; compare the dump as a set of lines.
        require(sorted(postgres.snapshot(db)) == sorted(live_state),
                "original named input was not restored")
    else:
        crossed = root / "crossed.sqlite"
        mutate_copy(db, crossed, "UPDATE invocation " + wrong_edge.format(schema=""))
        crossed_state = history(crossed)
        require(not invoke("refuse crossed named input", [flow, "cancel", "a_left", "--db", crossed],
                           code=2, error="could not confirm local preview cancellation"),
                "crossed input returned an acknowledgement")
        require(history(crossed) == crossed_state, "refusal changed crossed history")

    cancelled = {**initial, "tasks": {**initial["tasks"], "a_left": {"status": "cancelled"}}}
    retained = {**original, "states": {**original["states"], "a_left": ["cancelled", 0]}}
    cancel(sdk=yaml, expected=cancelled)
    cancel(sdk=not yaml, expected=cancelled)
    require(cut() == retained, "epoch-zero cancellation changed a fence or receipt")
    if yaml:
        # A never-dispatched sibling beside an epoch-zero cancellation is a
        # recoverable cut; reading its status changes nothing.
        status = json.loads(invoke("recovery status with pending sibling", [flow, "recovery-status", *storage]))
        require(status["active"] and cut() == retained, "status of the pending cut changed it")
    for path in files:
        path.with_name(path.name + ".offline").rename(path)
    replacement = {
        "expected_revision": 1,
        "profiles": {**policy["profiles"], "reader": {**policy["profiles"]["reader"], "online": True}},
    }
    finished = execute("resume", replacement)
    require(finished == {**cancelled, "placement_revision": 2, "tasks": {
        **cancelled["tasks"], "consumer": finished["tasks"]["consumer"],
    }} and finished["tasks"]["consumer"]["value"] == 42, "replacement changed the cancelled graph")
    final = cut()
    require(final["states"]["a_left"] == ["cancelled", 0]
            and set(final["attempts"]) == set(final["receipts"]) == {"producer", "consumer"}
            and final["count"] == 2, "cancelled consumer was admitted or received a receipt")
    for task in expected_receipts:
        require(final["receipts"][task] == retained["receipts"][task]
                and final["attempts"][task] == retained["attempts"][task],
                "replacement changed an original receipt or admission")
    if yaml:
        require(final["attempts"]["consumer"][-2:] == ["reader", 2],
                "independent sibling did not accept under replacement")
    current = json.loads(invoke(
        "discover compatible cancelled consumer", [flow, "discover-placement", "a_left", *storage],
    ))
    require(current["compatible_registered_workers"] and current["attempts"] == [],
            "replacement did not distinguish compatible policy from cancelled work")
    require(not execute("resume", replacement, code=2) and cut() == final,
            "stale replacement changed the cancelled graph")
    replay = execute("resume", replacement | {"expected_revision": 2})
    require(replay == {**finished, "placement_revision": 3}
            and cut() == {**final, "head": 3}, "exact resume rearmed cancelled named work")
    require({path: path.read_bytes() for path in exact_bytes} == exact_bytes,
            "cancellation or resume changed accepted slot bytes")
    if passive:
        passive(db, root, cas, authoring, replay, config, faults=yaml and inspect_copy is None,
                inspect_copy=inspect_copy)
    else:
        check_placed_passive(root, flow, python, env, db, cas, authoring, config, replay,
                             faults=yaml and inspect_copy is None, inspect_copy=inspect_copy)
    check_effects(root, {"producer": 1, "consumer": 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--eligible-fallback", action="store_true", help="only run configured named JSON preference cases")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-fanout-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        if args.eligible_fallback:
            for scenario in ("eligible-preferred", "hard-ineligible", "offline-preferred", "epoch-zero",
                             "offline-policy-update"):
                check_preferred_named_fallback(root / scenario, flow, env, scenario=scenario)
            print(f"PASS installed SQLite configured named JSON eligible fallback and exact replacement: {wheel}")
            return
        for mixed in (False, True):
            for yaml in (False, True):
                for mode in ("fresh", "ok", "missing", "corrupt", "producer-failure"):
                    check(root / f"{mixed}-{'yaml' if yaml else 'python'}-{mode}",
                          flow, python, env, yaml=yaml, mode=mode, mixed=mixed)
        for yaml in (False, True):
            for damage in (None, "missing", "corrupt"):
                check_placed(root / f"placed-{yaml}-{damage}", flow, python, env,
                             yaml=yaml, damage=damage)
            check_placed_named_cancel(root / f"cancel-{yaml}", flow, python, env, yaml=yaml)
        pair = root / "placed-pair"
        pair.mkdir()
        _, decorated, _ = authoring_sources(mixed=False)
        (pair / "tasks.py").write_text(decorated, encoding="utf-8")
        (pair / "mode").write_text("ok", encoding="utf-8")
        pair_policy = pair / "placement.json"
        pair_policy.write_text('{"profiles":{"reader":{}}}', encoding="utf-8")
        (pair / "cas").mkdir(mode=0o700)
        report = json.loads(command(
            "placed named pair",
            [flow, "run", "tasks.py", "--db", "run.sqlite",
             "--artifact-root", pair / "cas", "--placement", "placement.json"],
            pair, env,
        ))
        require(report["placement_revision"] == 1 and report["tasks"]["consumer"]["value"] == 42,
                "placed named pair did not use its selected slot")
        check_placed_passive(pair, flow, python, env, pair / "run.sqlite", pair / "cas",
                            [pair / "tasks.py"], pair_policy, report, faults=False)
    print(f"PASS installed SQLite Python/YAML named fanout, slot repair, cancellation, and passive recovery: {wheel}")


if __name__ == "__main__":
    main()
