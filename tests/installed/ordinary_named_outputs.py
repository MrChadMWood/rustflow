"""Installed stock SQLite named return pair, exact continuation and refusal."""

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

DAG = """\
from pathlib import Path
from flow_sdk.local import task

def record(task):
    with Path(task + ".effect").open("a") as log:
        log.write(task + "\\n")

@task(outputs={"left": {"id": "json", "max_bytes": 8},
               "right": {"id": "json", "max_bytes": 48}})
def producer():
    record("producer")
    mode = Path("mode").read_text()
    if mode == "missing":
        return {"left": False}
    if mode == "extra":
        return {"left": False, "right": None, "other": None}
    if mode == "unencodable":
        return {"left": False, "right": object()}
    if mode == "over_budget":
        return {"left": False, "right": "x" * 48}
    return {"left": False, "right": {"numbers": [19, 23]}}

@task(inputs={"value": {"task": "producer", "output": "right"}})
def consumer(value):
    record("consumer")
    return sum(value["numbers"])
"""

SDK_RESUME = """\
import json
import sys
from flow_sdk.local import resume
source, db, root = sys.argv[1:]
print(json.dumps(resume(source, db, artifact_root=root, workers=2)))
"""


def native(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
        return reader.execute(
            "SELECT task, commit_id, succeeded, named_bundle, named_input FROM accepted ORDER BY task"
        ).fetchall()


def check(root, flow, python, env, mode):
    root.mkdir()
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    source, db = root / "dag.py", root / "run.sqlite"
    source.write_text(DAG, encoding="utf-8")
    (root / "mode").write_text(mode, encoding="utf-8")

    def invoke(label, argv, code=0):
        raw = command(label, argv, root, env, code=code)
        if code == 2:
            require(not raw, f"{label} exposed a result")
            return None
        return json.loads(raw)

    store = ["--db", db, "--artifact-root", cas]
    initial = invoke("producer acceptance", [flow, "run", source, *store, "--max-attempts", "1"], code=1)
    receipts = native(db)
    check_effects(root, {"producer": 1})
    producer, consumer = (initial["tasks"][task] for task in ("producer", "consumer"))
    if mode != "ok":
        require(producer["status"] == "failed" and "named_outputs" not in producer,
                f"{mode} exposed a named result")
        require(consumer == {"status": "blocked"}, f"{mode} did not block the consumer")
        require(len(receipts) == 1 and receipts[0][0] == "producer" and receipts[0][2:] == (0, 0, None),
                f"{mode} published a partial result receipt")
        require(not list(cas.rglob("blob-*")), f"{mode} installed an output")
        return

    require(consumer == {"status": "pending"} and producer["status"] == "succeeded",
            "producer-only run has the wrong frontier")
    require(len(receipts) == 1 and receipts[0][0] == "producer" and receipts[0][2:] == (1, 1, None),
            "producer did not accept exactly one complete pair")
    outputs = producer["named_outputs"]
    require(outputs.keys() == {"left", "right"}, "report lacks an exact named pair")
    blobs = {}
    for slot, data, limit in (("left", b"false", 8), ("right", b'{"numbers":[19,23]}', 48)):
        info = outputs[slot]
        require(info["codec"] == {"id": "json", "version": 1, "max_bytes": limit},
                f"wrong retained {slot} codec")
        ref = info["artifact"]
        digest = hashlib.sha256(data).hexdigest()
        blobs[slot] = cas / ref["workspace_id"] / f"blob-{digest}"
        require(ref["blob_digest"] == f"sha256:{digest}" and ref["byte_count"] == str(len(data))
                and blobs[slot].read_bytes() == data, f"wrong retained {slot} bytes")

    inspect = [flow, "inspect", "--db", db]
    retained = db_snapshot(db, ignore_empty_wal=True)
    source.rename(root / "source-offline.py")
    cas.rename(root / "cas-offline")
    require(invoke("source-free pending inspection", inspect) == initial, "inspection depended on private files")
    (root / "source-offline.py").rename(source)
    (root / "cas-offline").rename(cas)
    (root / "mode").unlink()  # An accidental producer repeat now also fails.

    resume = [flow, "resume", source, *store]
    drifted = root / "changed.py"
    for edit in (DAG.replace('"output": "right"', '"output": "left"'), DAG.replace('"max_bytes": 48', '"max_bytes": 49')):
        drifted.write_text(edit, encoding="utf-8")
        invoke("refuse changed retained plan", [flow, "resume", drifted, *store], code=2)
    unsupported = root / "unsupported.sqlite"
    drifted.write_text(DAG.replace('"output": "right"', '"output": "unknown"'), encoding="utf-8")
    invoke("refuse an unknown named slot", [flow, "run", drifted, "--db", unsupported, "--artifact-root", cas], code=2)
    require(not unsupported.exists(), "invalid named authoring created a database")
    right = blobs["right"]
    right.rename(root / "right-backup")
    invoke("refuse missing selected slot", resume, code=2)
    right.write_bytes(b'{"numbers":[90,91]}')
    right.chmod(0o400)
    invoke("refuse crossed selected bytes", resume, code=2)
    (root / "right-backup").replace(right)
    require(db_snapshot(db, ignore_empty_wal=True) == retained and native(db) == receipts,
            "refusals changed native history")
    check_effects(root, {"producer": 1})

    blobs["left"].unlink()  # The selected input is right, regardless of the sibling's availability.
    finished = invoke("exact installed SDK continuation", [python, "-I", "-c", SDK_RESUME, source, db, cas])
    require(finished["tasks"]["producer"] == producer and finished["tasks"]["consumer"]["value"] == 42,
            "resume did not deliver the original named slot")
    accepted = native(db)
    consumer_receipt, original = accepted
    link = json.loads(consumer_receipt[-1])
    require(original == receipts[0] and consumer_receipt[0] == "consumer" and consumer_receipt[2:4] == (1, 0)
            and link["producer"]["completion"]["commit"] == original[1]
            and link["reference"] == outputs["right"]["artifact"] and link["parameter"] == "value",
            "consumer acceptance did not retain the exact producer receipt and slot")
    require(invoke("repeat exact resume", resume) == finished and native(db) == accepted,
            "resume changed accepted work")
    check_effects(root, {"producer": 1, "consumer": 1})
    source.unlink()
    cas.rename(root / "cas-offline")
    require(invoke("source-free final inspection", inspect) == finished, "inspection lost the retained pair")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        for mode in ("ok", "missing", "extra", "unencodable", "over_budget"):
            check(root / mode, flow, python, env, mode)
    print(f"PASS installed ordinary named output handoff: {wheel}")


if __name__ == "__main__":
    main()
