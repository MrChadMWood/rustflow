"""Passive SQLite restore of the installed Python and YAML named pair.

A named pair with an artifact root is an execution-engine plan: its
deployment is checked, deactivated, copied and validated with `flow restore
status|deactivate|copy|validate`, and validation verifies every accepted
slot's stored bytes (the selected one and its unselected sibling) in the
given store. The older `recovery-*` verbs refuse an engine deployment and
name the `flow restore` command instead. ordinary_restore_activation.py
covers deliberate activation under a fresh incarnation.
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
from ordinary_rerun import check_effects, install

# Each slot's value is above the engine's 16 KiB inline limit, so both are
# content-addressed store objects of the run's artifact root.
SOURCE = """\
from pathlib import Path


def record(task):
    with Path(task + ".effect").open("a") as log:
        log.write(task + "\\n")


def producer():
    record("producer")
    pad = "p" * 20000
    if Path("mode").read_text() == "missing":
        return {"left": {"pad": pad, "side": "left"}}
    return {"left": {"pad": pad, "side": "left"}, "right": {"pad": pad, "numbers": [19, 23]}}


def consumer(value):
    record("consumer")
    return sum(value["numbers"])
"""

DAG = ("from flow_sdk.local import task\n" + SOURCE).replace(
    "def producer(",
    '@task(outputs={"left": {"id": "json", "max_bytes": 65536},'
    ' "right": {"id": "json", "max_bytes": 65536}})\ndef producer(',
).replace(
    "def consumer(",
    '@task(inputs={"value": {"task": producer, "output": "right"}})\ndef consumer(',
)

MANIFEST = """\
schema_version: 1
dag_id: named_pair
producers:
  producer:
    callable: tasks.producer
    outputs:
      left: {codec: {id: json, max_bytes: 65536}}
      right: {codec: {id: json, version: 1, max_bytes: 65536}}
  consumer:
    callable: tasks.consumer
    inputs:
      value: {task: producer, output: right}
"""

STATUS = {"version", "route", "namespace", "incarnation", "active"}


def history(path):
    # Schema and rows; a copy may write the schema's indexes in another order.
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as reader:
        return tuple(sorted(reader.iterdump()))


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

    def invoke(action, *args, code=0, error=None):
        raw = command(action, [flow, *action.split(), *args], root, env, code=code, error=error)
        if code == 2:
            require(not raw, f"{action} exposed a report on refusal")
            return None
        return json.loads(raw)

    def restore(verb, *args, code=0, error=None):
        report = invoke(f"restore {verb}", *args, code=code, error=error)
        if report is not None:
            require(report["version"] == 1 and report["route"] == "engine"
                    and type(report["active"]) is bool, f"malformed restore report: {report}")
        return report

    def status_of(report):
        return {key: report[key] for key in STATUS}

    def validate(db, *args, problems=()):
        report = restore("validate", "--db", db, *expect, *args, code=1 if problems else 0)
        require(status_of(report) == inactive and report["cutoffs"] == [],
                f"validation changed the deployment: {report}")
        found = report["problems"]
        require(len(found) == len(problems)
                and all(task in problem for task, problem in zip(problems, found)),
                f"validation found {found}, expected problems of {list(problems)}")
        return report

    mode.write_text("ok", encoding="utf-8")
    original_args = ["--db", original]
    completed = invoke("run", *authoring, *original_args, *artifact_args)
    producer = completed["tasks"]["producer"]
    require(completed["tasks"]["consumer"]["value"] == 42, "consumer did not use the selected slot")
    active = restore("status", *original_args)
    require(active.keys() == STATUS and active["active"], f"wrong source status: {active}")
    expect = ["--expect-incarnation", active["incarnation"]]
    inactive = {**active, "active": False}
    # The older recovery verbs do not open an engine deployment; each names
    # its `flow restore` command and writes nothing.
    before = db_snapshot(original, ignore_empty_wal=True)
    for verb, extra in (("status", []), ("deactivate", expect),
                        ("copy", ["--target-db", target, *expect]),
                        ("validate", [*expect, *artifact_args])):
        invoke(f"recovery-{verb}", *original_args, *extra, code=2,
               error=f"ENGINE_RECOVERY_FORM: {original} is an execution-engine deployment")
    require(db_snapshot(original, ignore_empty_wal=True) == before
            and not list(root.glob(target.name + "*")), "an older recovery verb wrote")

    def refuse_copy(db):
        before = db_snapshot(db, ignore_empty_wal=True)
        restore("copy", "--db", db, "--target-db", target, *expect, code=2,
                error="ENGINE_RESTORE_COPY")
        require(not list(root.glob(target.name + "*")), "refusal published a destination or sidecar")
        require(db_snapshot(db, ignore_empty_wal=True) == before, "copy refusal changed source history")

    refuse_copy(original)  # An active deployment is never copied.
    require(restore("deactivate", *original_args, *expect) == inactive,
            "closed named pair was not deactivated")
    retained = history(original)
    # Without a store every external value counts as damaged.
    validate(original, problems=("producer",))

    blobs = {}
    for slot, result in producer["outputs"].items():
        require(result["representation"] == "external" and result["store"].startswith("local-"),
                f"{slot} is not a store object: {result}")
        digest = result["digest"].removeprefix("sha256:")
        path = cas / "sha256" / digest[:2] / digest[2:]
        data = path.read_bytes()
        require(hashlib.sha256(data).hexdigest() == digest, f"wrong original {slot} object")
        blobs[slot] = (path, data)
    require(blobs.keys() == {"left", "right"}, "the pair did not store both slots")
    for slot, (path, data) in blobs.items():
        backup = root / "object-backup"
        path.rename(backup)
        try:
            # Missing, corrupt (same length) and a sibling's valid bytes are
            # each damage of the accepted producer; activation refuses them.
            sibling = next(value for name, (_, value) in blobs.items() if name != slot)
            for damage in (None, bytes([data[0] ^ 1]) + data[1:], sibling):
                if damage is not None:
                    path.write_bytes(damage)
                    path.chmod(0o400)
                validate(original, *artifact_args, problems=("producer",))
                restore("activate", *original_args, *expect, *artifact_args, code=2,
                        error="RESTORE_REFERENCE")
                require(history(original) == retained, "refused activation changed history")
                if damage is not None:
                    path.unlink()
        finally:
            backup.replace(path)
    validate(original, *artifact_args)

    # A failed run is a settled cut: its deployment deactivates, copies and
    # validates like any other (nothing references the missing slot).
    unsettled = root / "failed.sqlite"
    mode.write_text("missing", encoding="utf-8")
    run = invoke("run", *authoring, "--db", unsettled, *artifact_args, code=1)
    require(run["tasks"]["producer"]["state"] == "failed"
            and run["tasks"]["consumer"]["state"] in {"skipped", "upstream_failed"},
            f"fixture did not reach the failed state: {run['tasks']}")
    failed = restore("status", "--db", unsettled)
    failed_expect = ["--expect-incarnation", failed["incarnation"]]
    require(restore("deactivate", "--db", unsettled, *failed_expect)
            == {**failed, "active": False}, "failed run was not deactivated")
    copied = root / "failed-copy.sqlite"
    require(status_of(restore("copy", "--db", unsettled, "--target-db", copied, *failed_expect))
            == {**failed, "active": False}, "failed copy changed identity")
    report = restore("validate", "--db", copied, *failed_expect, *artifact_args)
    require(report["problems"] == [] and history(copied) == history(unsettled),
            f"failed copy did not validate: {report}")
    check_effects(root, {"producer": 2, "consumer": 1})
    mode.unlink()

    # The source files are absent during copy and validation, and the CAS is
    # also absent during inspection. Reintroduce the files only to test resume.
    authoring_paths = (source, manifest) if yaml else (source,)
    files = {path: path.read_bytes() for path in authoring_paths}
    for path in files:
        path.unlink()
    require(restore("copy", *original_args, "--target-db", target, *expect) == inactive,
            "copy failed to preserve the inactive incarnation")
    target_args = ["--db", target]
    require(history(original) == retained == history(target), "copy changed native history")
    validate(target, *artifact_args)
    # An unselected slot is still part of the successful accepted outcome.
    left = blobs["left"][0]
    left.rename(root / "object-backup")
    validate(target, *artifact_args, problems=("producer",))
    (root / "object-backup").replace(left)
    cas.rename(root / "offline-cas")
    require(invoke("inspect", *target_args) == completed
            and restore("status", *target_args) == inactive,
            "passive inspection required CAS or changed published results")
    (root / "offline-cas").rename(cas)

    for path, raw in files.items():
        path.write_bytes(raw)
    # Both stay passive here. A stale pin never activates. The run is
    # settled, so resuming it on an inactive deployment dispatches and
    # writes nothing and only reports its retained outcome.
    for args in (original_args, target_args):
        restore("activate", *args, "--expect-incarnation", "stale", *artifact_args, code=2,
                error="ENGINE_RESTORE_INCARNATION")
        require(invoke("resume", *authoring, *args, *artifact_args) == completed,
                "a settled inactive resume changed the outcome")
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
    print(f"PASS installed ordinary Python and YAML named passive restore: {wheel}")


if __name__ == "__main__":
    main()
