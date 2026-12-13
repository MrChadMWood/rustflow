"""Repair accepted named output bytes using the installed SQLite CLI and SDK."""

import argparse
import json
import os
from pathlib import Path
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_outputs import authoring_sources, native
from ordinary_named_recovery import history
from ordinary_rerun import check_effects, install

SDK = """\
import json
import sys
from flow_sdk.local import restore_artifact
backup, db, cas, slot = sys.argv[1:]
print(json.dumps(restore_artifact("producer", backup, db, artifact_root=cas, slot=slot)))
"""


def check(root, flow, python, env, *, yaml, mixed=False):
    root.mkdir()
    source, manifest = root / "tasks.py", root / "dag.yaml"
    db, target, cas = root / "run.sqlite", root / "retained.sqlite", root / "cas"
    cas.mkdir(mode=0o700)
    implementation, decorated, manifest_text = authoring_sources(mixed=mixed)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    paths = (source, manifest) if yaml else (source,)
    authoring = [source, "--yaml", manifest] if yaml else [source]
    files = {path: path.read_bytes() for path in paths}
    mode = root / "mode"
    mode.write_text("ok", encoding="utf-8")
    db_args = ["--db", db]
    storage = [*db_args, "--artifact-root", cas]

    def invoke(label, argv, *, code=0):
        raw = command(label, argv, root, env, code=code)
        if code == 2:
            require(not raw, f"{label} emitted a report on refusal")
            return None
        return json.loads(raw)

    initial = invoke("accept producer only", [flow, "run", *authoring, *storage, "--max-attempts", "1"],
                     code=1)
    producer = initial["tasks"]["producer"]
    outputs = producer["named_outputs"]
    require(initial["tasks"]["consumer"] == {"status": "pending"}, "consumer was already admitted")
    producer_receipt, = native(db)
    original = db_snapshot(db, ignore_empty_wal=True)
    mode.unlink()

    objects = {}
    backups = {}
    for slot, result in outputs.items():
        artifact = result["artifact"]
        digest = artifact["blob_digest"].removeprefix("sha256:")
        objects[slot] = cas / artifact["workspace_id"] / ("blob-" + digest)
        backups[slot] = root / f"{slot}.backup"
        backups[slot].write_bytes(objects[slot].read_bytes())
        objects[slot].unlink()

    resume = [flow, "resume", *authoring, *storage]
    invoke("selected input missing before repair", resume, code=2)
    for path in files:
        path.unlink()

    def cli(backup, slot=None, *, task="producer"):
        selector = ["--slot", slot] if slot is not None else []
        return [flow, "artifact-restore", task, backup, *storage, *selector]

    def sdk(slot):
        return [python, "-I", "-c", SDK, backups[slot], db, cas, slot]

    def report(slot):
        return {"version": 1, "task": "producer", "slot": slot, "object": outputs[slot]}

    def refuse(label, argv):
        entries = {path.relative_to(cas): path.read_bytes()
                   for path in cas.rglob("*") if path.is_file()}
        invoke(label, argv, code=2)
        require({path.relative_to(cas): path.read_bytes()
                 for path in cas.rglob("*") if path.is_file()} == entries,
                f"{label} changed the CAS")
        require(db_snapshot(db, ignore_empty_wal=True) == original, f"{label} changed native history")
        check_effects(root, {"producer": 1})

    right = objects["right"]
    good = backups["right"].read_bytes()
    corrupt = bytes([good[0] ^ 1]) + good[1:]
    wrong = root / "same-size-wrong-backup"
    wrong.write_bytes(corrupt)
    refuse("missing selector", cli(backups["right"]))
    refuse("unknown slot", cli(backups["right"], "unknown"))
    refuse("non-producing task", cli(backups["right"], "right", task="consumer"))
    refuse("sibling backup for selected slot", cli(backups["left"], "right"))
    refuse("wrong digest at exact length", cli(wrong, "right"))
    refuse("unsupported PostgreSQL selector",
           [flow, "artifact-restore", "producer", backups["right"], "--postgres", "--slot", "right",
            "--artifact-root", cas])
    right.write_bytes(corrupt)
    right.chmod(0o400)
    occupied_inode = right.stat().st_ino
    refuse("corrupt occupied slot is not replaced", cli(backups["right"], "right"))
    require(right.stat().st_ino == occupied_inode, "refusal replaced an occupied object")
    right.unlink()

    require(invoke("repair selected slot without source", cli(backups["right"], "right")) == report("right"),
            "CLI did not acknowledge the exact selected slot")
    right_inode = right.stat().st_ino
    require(invoke("idempotent SDK repair", sdk("right")) == report("right")
            and right.stat().st_ino == right_inode and right.read_bytes() == good,
            "exact repeat replaced the accepted CAS entry")
    require(not objects["left"].exists(), "repair populated an unrelated slot")
    require(db_snapshot(db, ignore_empty_wal=True) == original, "repair changed native history")
    check_effects(root, {"producer": 1})

    for path, raw in files.items():
        path.write_bytes(raw)
    completed = invoke("exact resume after selected repair", resume)
    require(completed["tasks"]["producer"] == producer and completed["tasks"]["consumer"]["value"] == 42,
            "resume lost the original producer result or selected input")
    consumer_receipt, accepted_producer = native(db)
    link = json.loads(consumer_receipt[-1])
    require(accepted_producer == producer_receipt
            and link["producer"]["completion"]["commit"] == producer_receipt[1]
            and link["reference"] == outputs["right"]["artifact"],
            "resume changed the producer receipt or bound a different artifact")
    check_effects(root, {"producer": 1, "consumer": 1})
    for path in files:
        path.unlink()

    status = invoke("read recovery status", [flow, "recovery-status", *db_args])
    expect = ["--expect-incarnation", status["incarnation"]]
    inactive = {**status, "active": False}
    require(invoke("deactivate the settled pair", [flow, "recovery-deactivate", *db_args, *expect]) == inactive,
            "source was not fenced")
    retained = db_snapshot(db, ignore_empty_wal=True)
    copy = [flow, "recovery-copy", *storage, *expect, "--target-db", target]
    invoke("passive copy requires the unselected bytes", copy, code=2)
    require(not list(root.glob(target.name + "*")), "copy published an incomplete pair")
    require(invoke("SDK repair unselected slot of inactive pair", sdk("left")) == report("left")
            and objects["left"].read_bytes() == backups["left"].read_bytes(),
            "SDK did not restore the exact unselected bytes")
    require(right.stat().st_ino == right_inode and right.read_bytes() == good,
            "unselected repair changed the selected object")
    require(db_snapshot(db, ignore_empty_wal=True) == retained, "repair changed inactive native history")
    require(invoke("copy the repaired pair", copy) == inactive and history(db) == history(target),
            "passive copy did not retain the original inactive history")
    validate = [flow, "recovery-validate", "--db", target, "--artifact-root", cas, *expect]
    require(invoke("validate repaired passive copy", validate) == inactive,
            "passive copy did not verify both original objects")
    require(invoke("inspect copied receipts", [flow, "inspect", "--db", target]) == completed
            and native(target) == [consumer_receipt, producer_receipt],
            "passive copy lost the original receipts")
    check_effects(root, {"producer": 1, "consumer": 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-slot-repair-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        for mixed in (False, True):
            for yaml in (False, True):
                check(root / f"{mixed}-{yaml}", flow, python, env, yaml=yaml, mixed=mixed)
    print(f"PASS installed ordinary Python and YAML named slot repair: {wheel}")


if __name__ == "__main__":
    main()
