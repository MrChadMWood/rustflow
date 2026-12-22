"""Repair stored named output bytes of an engine run using the installed SQLite CLI and SDK.

Each slot above the engine's inline limit is its own store object. A missing
selected slot blocks its consumer (`input_unavailable`); `flow
artifact-restore TASK FILE --slot SLOT` puts back an exact copy of that one
object without the source, and the next `resume` verifies it and continues.
A passive copy made with `flow restore copy` validates only when every slot
of every accepted output is present, and the same command repairs the
unselected slot it names.
"""

import argparse
import json
import os
from pathlib import Path
import tempfile

from local_preview import ROOT, command, require
from ordinary_named_outputs import authoring_sources
from ordinary_rerun import EngineStore, check_effects, install

SDK = """\
import json
import sys
from flow_sdk.local import restore_artifact
backup, db, cas, slot = sys.argv[1:]
print(json.dumps(restore_artifact("producer", backup, db, artifact_root=cas, slot=slot)))
"""

OK_RETURN = 'return {"left": False, "right": '


def stored_sources(*, mixed):
    """The named pair with both slots above the inline limit."""
    source, dag, manifest = authoring_sources(mixed=mixed)

    def pad(text):
        for budget in ('"max_bytes": 8}', '"max_bytes": 48}'):
            require(text.count(budget) <= 1, f"fixture changed {budget}")
            text = text.replace(budget, '"max_bytes": 65536}')
        line = text.rsplit(OK_RETURN, 1)[1].split("\n", 1)[0]
        value = line[:-1]
        if mixed:
            # The pickled tuple gains a long member in its return and its check.
            require(value.endswith(")") and text.count(value) == 2, "fixture changed its value")
            text = text.replace(value, value[:-1] + ', "r" * 20000)')
        else:
            require(value.endswith("}") and text.count(value) == 1, "fixture changed its value")
            text = text.replace(value, value[:-1] + ', "pad": "r" * 20000}')
        head, tail = text.rsplit(OK_RETURN, 1)
        return head + 'return {"left": "l" * 20000, "right": ' + tail

    for budget in ("max_bytes: 8}", "max_bytes: 48}"):
        require(manifest.count(budget) == 1, f"manifest changed {budget}")
        manifest = manifest.replace(budget, "max_bytes: 65536}")
    return pad(source), pad(dag), manifest


def blob(cas, output):
    digest = output["digest"].removeprefix("sha256:")
    return cas / "sha256" / digest[:2] / digest[2:]


def check(root, flow, python, env, *, yaml, mixed=False):
    root.mkdir()
    source, manifest = root / "tasks.py", root / "dag.yaml"
    db, target, cas = root / "run.sqlite", root / "retained.sqlite", root / "cas"
    cas.mkdir(mode=0o700)
    implementation, decorated, manifest_text = stored_sources(mixed=mixed)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    paths = (source, manifest) if yaml else (source,)
    authoring = [source, "--yaml", manifest] if yaml else [source]
    files = {path: path.read_bytes() for path in paths}
    mode = root / "mode"
    mode.write_text("ok", encoding="utf-8")
    store = EngineStore(root, env, path=db)
    trust = ["--trust-codecs"] if mixed else []
    db_args = ["--db", db]
    storage = [*db_args, "--artifact-root", cas]

    def invoke(label, argv, *, code=0, error=None):
        raw = command(label, argv, root, env, code=code, error=error)
        if code == 2:
            require(not raw, f"{label} emitted a report on refusal")
            return None
        return json.loads(raw)

    initial = invoke("accept producer only",
                     [flow, "run", *authoring, *storage, *trust, "--run-id", "parent",
                      "--max-attempts", "1"], code=1)
    producer = initial["tasks"]["producer"]
    outputs = producer["outputs"]
    require(outputs.keys() == {"left", "right"}
            and all(info["representation"] == "external" for info in outputs.values()),
            f"named slots are not store objects: {outputs}")
    require(initial["tasks"]["consumer"]["state"] == "ready", "consumer was already admitted")
    receipts = store.facts("parent")[2]
    mode.unlink()  # An accidental producer repeat now fails.

    objects = {slot: blob(cas, info) for slot, info in outputs.items()}
    backups = {}
    for slot, path in objects.items():
        backups[slot] = root / f"{slot}.backup"
        backups[slot].write_bytes(path.read_bytes())
        path.unlink()

    resume = [flow, "resume", *authoring, *storage, *trust, "--run-id", "parent"]
    blocked = invoke("selected input missing before repair", resume, code=1)
    require(blocked["state"] == "blocked"
            and blocked["tasks"]["consumer"]["input_unavailable"] == [
                {"commit": receipts["producer"]["commit"], "fault": "missing", "slot": "right"}],
            f"consumer did not wait for its missing slot: {blocked['tasks']['consumer']}")
    original = store.snapshot()
    for path in files:
        path.unlink()

    def cli(backup, slot=None, *, task="producer"):
        selector = ["--slot", slot] if slot is not None else []
        return [flow, "artifact-restore", task, backup, *storage, *selector]

    def sdk(slot, db=db):
        return [python, "-I", "-c", SDK, backups[slot], db, cas, slot]

    def report(slot, found):
        return {"version": 1, "route": "engine", "run": "parent", "task": "producer",
                "slot": slot, "found": found, "output": outputs[slot]}

    def entries():
        return {path.relative_to(cas): path.read_bytes()
                for path in cas.rglob("*") if path.is_file()}

    def refuse(label, argv, error):
        before = entries()
        invoke(label, argv, code=2, error=error)
        require(entries() == before, f"{label} changed the store")
        require(store.snapshot() == original, f"{label} changed the deployment")
        check_effects(root, {"producer": 1})

    right = objects["right"]
    good = backups["right"].read_bytes()
    corrupt = bytes([good[0] ^ 1]) + good[1:]
    wrong = root / "same-size-wrong-backup"
    wrong.write_bytes(corrupt)
    refuse("missing selector", cli(backups["right"]), "name one with --slot")
    refuse("unknown slot", cli(backups["right"], "unknown"), "ENGINE_ARTIFACT_RESTORE_SLOT")
    refuse("non-producing task", cli(backups["right"], "right", task="consumer"),
           "ENGINE_ARTIFACT_RESTORE_NOT_ACCEPTED")
    refuse("sibling backup for selected slot", cli(backups["left"], "right"),
           "ENGINE_ARTIFACT_RESTORE_MISMATCH")
    refuse("wrong digest at exact length", cli(wrong, "right"), "ENGINE_ARTIFACT_RESTORE_MISMATCH")

    # An occupied object that no longer verifies is replaced atomically.
    right.parent.mkdir(exist_ok=True)
    right.write_bytes(corrupt)
    right.chmod(0o400)
    require(invoke("repair a corrupt selected slot without source", cli(backups["right"], "right"))
            == report("right", "corrupt") and right.read_bytes() == good,
            "CLI did not put back the exact selected slot")
    right_inode = right.stat().st_ino
    require(invoke("idempotent SDK repair", sdk("right")) == report("right", "intact")
            and right.stat().st_ino == right_inode and right.read_bytes() == good,
            "exact repeat replaced the accepted store object")
    require(not objects["left"].exists(), "repair populated an unrelated slot")
    require(store.snapshot() == original, "repair changed the deployment")
    check_effects(root, {"producer": 1})

    for path, raw in files.items():
        path.write_bytes(raw)
    completed = invoke("exact resume after selected repair", resume)
    require(completed["tasks"]["producer"] == producer and completed["tasks"]["consumer"]["value"] == 42,
            "resume lost the original producer result or selected input")
    require(store.facts("parent")[2]["producer"] == receipts["producer"],
            "resume changed the producer receipt")
    check_effects(root, {"producer": 1, "consumer": 1})
    for path in files:
        path.unlink()

    status = invoke("read the deployment authority", [flow, "restore", "status", *db_args])
    expect = ["--expect-incarnation", status["incarnation"]]
    inactive = {**status, "active": False}
    require(invoke("deactivate the settled pair", [flow, "restore", "deactivate", *db_args, *expect])
            == inactive, "source was not fenced")
    retained = store.snapshot()
    invoke("copy the inactive pair",
           [flow, "restore", "copy", *db_args, "--target-db", target, *expect])
    validate = [flow, "restore", "validate", "--db", target, *expect, "--artifact-root", cas]
    damaged = invoke("validate refuses a copy with the unselected slot missing", validate, code=1)
    require(damaged["problems"], f"a missing unselected slot validated: {damaged}")
    require(invoke("SDK repair unselected slot from the inactive copy", sdk("left", target))
            == report("left", "missing")
            and objects["left"].read_bytes() == backups["left"].read_bytes(),
            "SDK did not restore the exact unselected bytes")
    require(right.stat().st_ino == right_inode and right.read_bytes() == good,
            "unselected repair changed the selected object")
    require(store.snapshot() == retained, "repair changed inactive history")
    clean = invoke("validate repaired passive copy", validate)
    require(not clean["problems"], f"repaired copy did not validate: {clean}")
    require(invoke("inspect copied receipts", [flow, "inspect", "--db", target, "--run-id", "parent"])
            == completed, "passive copy lost the original receipts")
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
    raise SystemExit(main())
