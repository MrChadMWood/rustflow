"""Installed Python and YAML named return pairs, exact continuation and refusal."""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import pickle
import sqlite3
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import check_effects, install

SOURCE = """\
from pathlib import Path

def record(task):
    with Path(task + ".effect").open("a") as log:
        log.write(task + "\\n")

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
    if mode == "over_left_budget":
        return {"left": "x" * 8, "right": None}
    return {"left": False, "right": {"numbers": [19, 23]}}

def consumer(value):
    record("consumer")
    return sum(value["numbers"])
"""

DAG = ("from flow_sdk.local import task\n" + SOURCE).replace(
    "def producer(",
    '@task(outputs={"left": {"id": "json", "max_bytes": 8},'
    ' "right": {"id": "json", "max_bytes": 48}})\ndef producer(',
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
      left: {codec: {id: json, max_bytes: 8}}
      right: {codec: {id: json, version: 1, max_bytes: 48}}
  consumer:
    callable: tasks.consumer
    inputs:
      value: {task: producer, output: right}
"""

PYTHON_VALUE = ((19, 23), b"\x00\xff", 2**100)


def authoring_sources(*, mixed):
    if not mixed:
        return SOURCE, DAG, MANIFEST
    edits = (
        ('"right": object()', '"right": lambda: None'),
        # JSON for this string fits in 48 bytes; protocol 5 pickle does not.
        ('"right": "x" * 48', '"right": "x" * 40'),
        ('{"numbers": [19, 23]}', repr(PYTHON_VALUE)),
        ('    if mode == "over_left_budget":',
         '    if mode == "json_python_value":\n'
         '        return {"left": (1, 2), "right": None}\n'
         '    if mode == "over_left_budget":'),
        ('    return sum(value["numbers"])',
         '    assert type(value) is tuple and type(value[0]) is tuple\n'
         '    assert type(value[1]) is bytes and type(value[2]) is int\n'
         f'    assert value == {PYTHON_VALUE!r}\n'
         '    return sum(value[0])'),
    )
    source, dag = SOURCE, DAG
    for before, after in edits:
        source, dag = source.replace(before, after), dag.replace(before, after)
    return (
        source,
        dag.replace('"right": {"id": "json"', '"right": {"id": "pickle"'),
        MANIFEST.replace("right: {codec: {id: json", "right: {codec: {id: pickle"),
    )


SDK_EXECUTE = """\
import json
import sys
from flow_sdk.local import LocalRunIncomplete, resume, run
action, source, db, root, *manifest = sys.argv[1:]
execute = {"run": run, "resume": resume}[action]
options = {"max_attempts": 1} if action == "run" else {"workers": 2}
try:
    report = execute(source, db, artifact_root=root, yaml=manifest[0] if manifest else None, **options)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(exc.returncode)
print(json.dumps(report))
"""


def native(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
        return reader.execute(
            "SELECT task, commit_id, succeeded, named_bundle, named_input FROM accepted ORDER BY task"
        ).fetchall()


def check(root, flow, python, env, mode, *, yaml=False, mixed=False):
    root.mkdir()
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    source, db = root / "dag.py", root / "run.sqlite"
    implementation, decorated_source, manifest_text = authoring_sources(mixed=mixed)
    source.write_text(implementation if yaml else decorated_source, encoding="utf-8")
    manifest = root / "dag.yaml"
    if yaml:
        manifest.write_bytes(manifest_text.replace("\n", "\r\n").encode("utf-8"))
    authoring = [source, "--yaml", manifest] if yaml else [source]
    (root / "mode").write_text(mode, encoding="utf-8")

    def invoke(label, argv, code=0):
        raw = command(label, argv, root, env, code=code)
        if code == 2:
            require(not raw, f"{label} exposed a result")
            return None
        return json.loads(raw)

    store = ["--db", db, "--artifact-root", cas]
    initial = invoke("producer acceptance", [flow, "run", *authoring, *store, "--max-attempts", "1"], code=1)
    receipts = native(db)
    check_effects(root, {"producer": 1})
    producer, consumer = (initial["tasks"][task] for task in ("producer", "consumer"))
    if mode != "ok":
        require(producer["status"] == "failed" and "named_outputs" not in producer,
                f"{mode} exposed a named result")
        if mode in ("unencodable", "json_python_value"):
            require(producer.get("stage") == "encode", "encoding failure used a different codec")
        if mode in ("over_budget", "over_left_budget"):
            require(producer.get("stage") == "size_limit", "named slot did not enforce its own limit")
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
    right_codec = "pickle" if mixed else "json"
    right_data = pickle.dumps(PYTHON_VALUE, protocol=5) if mixed else b'{"numbers":[19,23]}'
    for slot, codec, data, limit in (("left", "json", b"false", 8), ("right", right_codec, right_data, 48)):
        info = outputs[slot]
        require(info["codec"] == {"id": codec, "version": 1, "max_bytes": limit},
                f"wrong retained {slot} codec")
        ref = info["artifact"]
        digest = hashlib.sha256(data).hexdigest()
        blobs[slot] = cas / ref["workspace_id"] / f"blob-{digest}"
        require(ref["blob_digest"] == f"sha256:{digest}" and ref["byte_count"] == str(len(data))
                and blobs[slot].read_bytes() == data, f"wrong retained {slot} bytes")

    inspect = [flow, "inspect", "--db", db]
    retained = db_snapshot(db, ignore_empty_wal=True)
    source.rename(root / "source-offline.py")
    if yaml:
        manifest.rename(root / "manifest-offline")
    cas.rename(root / "cas-offline")
    require(invoke("source-free pending inspection", inspect) == initial, "inspection depended on private files")
    (root / "source-offline.py").rename(source)
    if yaml:
        (root / "manifest-offline").rename(manifest)
    (root / "cas-offline").rename(cas)
    (root / "mode").unlink()  # An accidental producer repeat now also fails.

    resume = [flow, "resume", *authoring, *store]
    drifted = root / "changed.py"
    unsupported = root / "unsupported.sqlite"
    fresh_store = ["--db", unsupported, "--artifact-root", cas]
    if yaml:
        drifted.write_text(implementation + "\n# implementation drift\n", encoding="utf-8")
        invoke("refuse changed implementation", [flow, "resume", drifted, "--yaml", manifest, *store], code=2)
        changed_manifest = root / "changed.yaml"
        changed_authoring = [source, "--yaml", changed_manifest]
        for label, edit in (
            ("comment-only manifest drift", manifest_text + "# changed\n"),
            ("slot drift", manifest_text.replace("output: right", "output: left")),
            ("codec drift", MANIFEST if mixed else manifest_text.replace("max_bytes: 48", "max_bytes: 49")),
        ):
            changed_manifest.write_bytes(edit.replace("\n", "\r\n").encode("utf-8"))
            invoke(f"refuse {label}", [flow, "resume", *changed_authoring, *store], code=2)
        for label, edit in (
            ("unknown slot", manifest_text.replace("output: right", "output: unknown")),
            ("scalar result alias", manifest_text.replace("output: right", "output: result")),
            ("mixed named and managed return", manifest_text.replace("    inputs:", "    output_codec: json\n    inputs:")),
            ("custom named codec without an installed wheel", manifest_text.replace(
                f"id: {right_codec}, version", "id: custom, module: tasks.codec, version")),
            ("extra task", manifest_text + "  record: {callable: tasks.record}\n"),
        ):
            changed_manifest.write_text(edit, encoding="utf-8")
            invoke(f"refuse {label}", [flow, "run", *changed_authoring, *fresh_store], code=2)
        invoke("refuse a missing artifact root", [flow, "run", *authoring, "--db", unsupported], code=2)
    else:
        for edit in (
            decorated_source.replace('"output": "right"', '"output": "left"'),
            decorated_source.replace('"id": "pickle"', '"id": "json"') if mixed
            else decorated_source.replace('"max_bytes": 48', '"max_bytes": 49'),
        ):
            drifted.write_text(edit, encoding="utf-8")
            invoke("refuse changed retained plan", [flow, "resume", drifted, *store], code=2)
        drifted.write_text(decorated_source.replace('"output": "right"', '"output": "unknown"'), encoding="utf-8")
        invoke("refuse an unknown named slot", [flow, "run", drifted, *fresh_store], code=2)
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
    sdk = [python, "-I", "-c", SDK_EXECUTE]
    sdk_yaml = [manifest] if yaml else []
    finished = invoke("exact installed SDK continuation", [*sdk, "resume", source, db, cas, *sdk_yaml])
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
    if yaml:
        decorated = root / "decorated.py"
        decorated.write_text(decorated_source, encoding="utf-8")
        require(invoke("YAML plan", [flow, "plan", *authoring, "--json"])
                == invoke("equivalent Python plan", [flow, "plan", decorated]),
                "installed authoring paths produced different task declarations")
        (root / "mode").write_text("ok", encoding="utf-8")
        sdk_db = root / "sdk.sqlite"
        sdk_report = invoke("installed YAML SDK run", [*sdk, "run", source, sdk_db, cas, manifest], code=1)
        require(sdk_report["tasks"]["consumer"] == {"status": "pending"}
                and sdk_report["tasks"]["producer"]["named_outputs"].keys() == outputs.keys(),
                "installed YAML SDK run did not stop after accepting the pair")
        (root / "mode").unlink()
        cli_report = invoke("CLI continuation of SDK run", [flow, "resume", *authoring,
                            "--db", sdk_db, "--artifact-root", cas])
        require(cli_report["tasks"]["consumer"]["value"] == 42
                and cli_report["tasks"]["producer"] == sdk_report["tasks"]["producer"],
                "CLI continuation did not deliver the SDK run's accepted slot")
        check_effects(root, {"producer": 2, "consumer": 2})
        manifest.unlink()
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
        for mixed in (False, True):
            modes = ("ok", "missing", "extra", "unencodable", "over_budget", "over_left_budget")
            if mixed:
                modes += ("json_python_value",)
            for yaml in (False, True):
                for mode in modes:
                    check(root / f"{mixed}-{'yaml' if yaml else 'python'}-{mode}",
                          flow, python, env, mode, yaml=yaml, mixed=mixed)
    print(f"PASS installed ordinary Python and YAML named output handoff: {wheel}")


if __name__ == "__main__":
    main()
