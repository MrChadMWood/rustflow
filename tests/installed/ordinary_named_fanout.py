"""Installed SQLite two-slot producer with two independent scalar consumers."""

import argparse
import json
import os
from pathlib import Path
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_outputs import SDK_EXECUTE, authoring_sources, native
from ordinary_named_recovery import history
from ordinary_placed_json_recovery import mutate_copy
from ordinary_rerun import check_effects, install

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


def check(root, flow, python, env, *, yaml, mode, mixed=False):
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
            settled = db_snapshot(db, ignore_empty_wal=True)
            backup = root / "left-backup"
            backup.write_bytes(data)
            repaired = invoke("repair after definitive input-read failure",
                              [flow, "artifact-restore", "producer", backup, "--slot", "left", *store])
            require(repaired["object"] == producer["named_outputs"]["left"],
                    "repair selected a different artifact")
            target = root / "unsupported-linked.sqlite"
            invoke("refuse named-slot linked rerun", [flow, "rerun", *authoring, "--from-db", db,
                                                      "--db", target, "--task", "a_left",
                                                      "--artifact-root", cas], code=2)
            require(not target.exists() and db_snapshot(db, ignore_empty_wal=True) == settled,
                    "unsupported rerun created a target or changed accepted attempts")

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
    if mode == "ok":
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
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
    print(f"PASS installed ordinary Python and YAML named-slot fanout: {wheel}")


if __name__ == "__main__":
    main()
