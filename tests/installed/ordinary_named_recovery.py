"""Passive SQLite recovery of the installed Python and YAML named pair."""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_outputs import DAG, MANIFEST, SOURCE
from ordinary_placed_json_recovery import mutate_copy
from ordinary_rerun import check_effects, install


def history(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as reader:
        return tuple(reader.iterdump())


def check(root, flow, env, *, yaml):
    root.mkdir()
    source, manifest = root / "tasks.py", root / "dag.yaml"
    source.write_text(SOURCE if yaml else DAG, encoding="utf-8")
    if yaml:
        manifest.write_text(MANIFEST, encoding="utf-8")
    authoring = [source, "--yaml", manifest] if yaml else [source]
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    artifact_args = ["--artifact-root", cas]
    original, target = root / "run.sqlite", root / "retained.sqlite"
    mode = root / "mode"

    def invoke(action, *args, code=0):
        raw = command(action, [flow, action, *args], root, env, code=code)
        if code == 2:
            require(not raw, f"{action} exposed a report on refusal")
            return None
        return json.loads(raw)

    mode.write_text("ok", encoding="utf-8")
    original_args = ["--db", original]
    completed = invoke("run", *authoring, *original_args, *artifact_args)
    producer = completed["tasks"]["producer"]
    require(completed["tasks"]["consumer"]["value"] == 42, "consumer did not use the selected slot")
    active = invoke("recovery-status", *original_args)
    expect = ["--expect-incarnation", active["incarnation"]]
    inactive = {**active, "active": False}

    def refuse_copy(db, *cas_args):
        before = db_snapshot(db, ignore_empty_wal=True)
        invoke("recovery-copy", "--db", db, "--target-db", target, *expect, *cas_args, code=2)
        require(not list(root.glob(target.name + "*")), "refusal published a destination or sidecar")
        require(db_snapshot(db, ignore_empty_wal=True) == before, "copy refusal changed source history")

    refuse_copy(original, *artifact_args)
    require(invoke("recovery-deactivate", *original_args, *expect) == inactive,
            "closed named pair was not deactivated")
    retained = history(original)
    refuse_copy(original)

    # Cross a retained consumer-to-producer slot without disturbing the two
    # accepted objects. Cross the immutable plan separately on a test copy.
    for name, sql, trigger in (
        ("crossed-receipt",
         """UPDATE accepted SET named_input = CAST(replace(CAST(named_input AS TEXT),
                '"right"', '"left"') AS BLOB) WHERE task = 'consumer'""", None),
        ("crossed-plan",
         """UPDATE deployment SET ordinary_input_bindings = CAST(
                replace(CAST(ordinary_input_bindings AS TEXT), '"right"', '"left"') AS BLOB)""",
         "ordinary_input_bindings_immutable"),
        ("missing-stock-plan",
         "UPDATE deployment SET ordinary_input_bindings = NULL, ordinary_inputs_sealed = 0",
         "ordinary_input_bindings_immutable"),
    ):
        crossed = root / (name + ".sqlite")
        mutate_copy(original, crossed, sql, trigger=trigger)
        refuse_copy(crossed, *artifact_args)
        invoke("recovery-validate", "--db", crossed, *expect, *artifact_args, code=2)

    blobs = {}
    for slot, result in producer["named_outputs"].items():
        ref = result["artifact"]
        digest = ref["blob_digest"].removeprefix("sha256:")
        path = cas / ref["workspace_id"] / ("blob-" + digest)
        data = path.read_bytes()
        require(hashlib.sha256(data).hexdigest() == digest, f"wrong original {slot} object")
        blobs[slot] = (path, data)
    for slot, (path, data) in blobs.items():
        backup = root / "object-backup"
        path.rename(backup)
        try:
            refuse_copy(original, *artifact_args)
            path.write_bytes(bytes([data[0] ^ 1]) + data[1:])
            path.chmod(0o400)
            refuse_copy(original, *artifact_args)
            path.unlink()
            sibling = next(value for name, (_, value) in blobs.items() if name != slot)
            path.write_bytes(sibling)
            path.chmod(0o400)
            refuse_copy(original, *artifact_args)
        finally:
            backup.replace(path)

    # A failed run cannot be deactivated by this route; inject an inactive
    # snapshot to ensure the copy proof independently rejects it. A pending
    # never-dispatched consumer is a recoverable cut, restored and activated by
    # ordinary_restore_activation.py.
    for name, value, options in (
        ("failed", "missing", []),
    ):
        unsettled = root / (name + ".sqlite")
        mode.write_text(value, encoding="utf-8")
        run = invoke("run", *authoring, "--db", unsettled, *artifact_args, *options, code=1)
        require(run["tasks"]["consumer"]["status"] == "blocked",
                f"fixture did not reach {name} state")
        with closing(sqlite3.connect(unsettled.as_uri() + "?mode=ro", uri=True)) as reader:
            (incarnation,) = reader.execute("SELECT incarnation FROM deployment").fetchone()
        inactive_unsettled = root / (name + "-inactive.sqlite")
        before = db_snapshot(unsettled, ignore_empty_wal=True)
        invoke("recovery-deactivate", "--db", unsettled, "--expect-incarnation", incarnation, code=2)
        require(db_snapshot(unsettled, ignore_empty_wal=True) == before,
                "unsettled deactivation changed history")
        mutate_copy(unsettled, inactive_unsettled, "UPDATE deployment SET active = 0")
        before = db_snapshot(inactive_unsettled, ignore_empty_wal=True)
        invoke("recovery-copy", "--db", inactive_unsettled, "--target-db", target,
               "--expect-incarnation", incarnation, *artifact_args, code=2)
        require(not list(root.glob(target.name + "*")), "unsettled copy published a target")
        require(db_snapshot(inactive_unsettled, ignore_empty_wal=True) == before,
                "unsettled copy changed history")
    check_effects(root, {"producer": 2, "consumer": 1})
    mode.unlink()

    # The source files are absent during copy and validation, and the CAS is
    # also absent during inspection. Reintroduce the files only to test resume.
    authoring_paths = (source, manifest) if yaml else (source,)
    files = {path: path.read_bytes() for path in authoring_paths}
    for path in files:
        path.unlink()
    require(invoke("recovery-copy", *original_args, "--target-db", target, *expect, *artifact_args) == inactive,
            "copy failed to preserve the inactive incarnation")
    target_args = ["--db", target]
    require(history(original) == retained == history(target), "copy changed native history")
    require(invoke("recovery-validate", *target_args, *expect, *artifact_args) == inactive,
            "copied history or bytes failed validation")
    # An unselected slot is still part of the successful accepted bundle.
    left = blobs["left"][0]
    left.rename(root / "object-backup")
    invoke("recovery-validate", *target_args, *expect, *artifact_args, code=2)
    (root / "object-backup").replace(left)
    cas.rename(root / "offline-cas")
    require(invoke("inspect", *target_args) == completed
            and invoke("recovery-status", *target_args) == inactive,
            "passive inspection required CAS or changed published results")
    (root / "offline-cas").rename(cas)

    for path, raw in files.items():
        path.write_bytes(raw)
    # Both stay passive here; ordinary_restore_activation.py covers deliberate
    # activation under a fresh incarnation. A stale pin never activates.
    for args in (original_args, target_args):
        invoke("recovery-activate", *args, "--expect-incarnation", "stale", *artifact_args, code=2)
        invoke("resume", *authoring, *args, *artifact_args, code=2)
    require(history(original) == retained == history(target), "passive operations changed history")
    check_effects(root, {"producer": 2, "consumer": 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-recovery-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, _ = install(root, wheel, env)
        check(root / "python", flow, env, yaml=False)
        check(root / "yaml", flow, env, yaml=True)
    print(f"PASS installed ordinary Python and YAML named passive recovery: {wheel}")


if __name__ == "__main__":
    main()
