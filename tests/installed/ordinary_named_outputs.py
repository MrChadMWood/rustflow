"""Installed Python and YAML named return pairs, exact continuation and refusal.

Named outputs run on the execution engine: each slot is one output row with
its own codec contract, small slots are inline and slots above the inline
limit are local store objects. A consumer reads only the slot it selects.
"""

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
from ordinary_rerun import EngineStore, check_effects, install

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
action, trust, source, db, root, *manifest = sys.argv[1:]
execute = {"run": run, "resume": resume}[action]
options = {"max_attempts": 1} if action == "run" else {"workers": 2}
try:
    report = execute(source, db, artifact_root=root, yaml=manifest[0] if manifest else None,
                     trust_codecs=trust == "trust", **options)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(exc.returncode)
print(json.dumps(report))
"""


def native(db):
    """The old named route's accepted receipts (lanes whose facets still
    select it: named repair and upstream rerun)."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
        return reader.execute(
            "SELECT task, commit_id, succeeded, named_bundle, named_input FROM accepted ORDER BY task"
        ).fetchall()


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def accepted(db):
    """(task, status, commit) of every acceptance, and the output rows."""
    store = EngineStore(db.parent, {}, path=db)
    return (sorted(store.rows("task, status, commit_id", "acceptance")),
            sorted(store.rows("commit_id, slot, codec_contract, representation, size, digest",
                              "output")))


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
    trust = ["--trust-codecs"] if mixed else []
    (root / "mode").write_text(mode, encoding="utf-8")

    def invoke(label, argv, code=0, error=None):
        raw = command(label, argv, root, env, code=code, error=error)
        if code == 2:
            require(not raw, f"{label} exposed a result")
            return None
        return json.loads(raw)

    store = ["--db", db, "--artifact-root", cas, *trust]
    initial = invoke("producer acceptance", [flow, "run", *authoring, *store, "--max-attempts", "1"], code=1)
    receipts = accepted(db)
    check_effects(root, {"producer": 1})
    producer, consumer = (initial["tasks"][task] for task in ("producer", "consumer"))
    failures = {
        "missing": "the task returns the named outputs ['left', 'right'] as a dict with exactly those keys",
        "extra": "the task returns the named outputs ['left', 'right'] as a dict with exactly those keys",
        # Pickling a local lambda raises PicklingError on 3.14 and
        # AttributeError ("Can't get local object") on 3.13.
        "unencodable": ("PicklingError", "Can't get local object") if mixed
        else "TypeError: Object of type object is not JSON serializable",
        "over_budget": "ValueError: the encoded value exceeds the codec's max_bytes",
        "over_left_budget": "ValueError: the encoded value exceeds the codec's max_bytes",
    }
    if mode in failures:
        # The pair is all-or-nothing: no slot of a failed producer is kept.
        require(producer["state"] == "failed" and producer.get("failure_class") == "output_codec"
                and any(text in producer.get("failure_message", "") for text in (
                    (failures[mode],) if isinstance(failures[mode], str) else failures[mode]))
                and "outputs" not in producer, f"{mode} exposed a named result: {producer}")
        require(consumer["state"] == "upstream_failed" and consumer["attempts"] == 0,
                f"{mode} did not block the consumer: {consumer}")
        require([row[:2] for row in receipts[0]] == [("producer", "failed")] and receipts[1] == [],
                f"{mode} published a partial result: {receipts}")
        require(not list(cas.rglob("sha256/*/*")), f"{mode} installed an output")
        return

    require(consumer["state"] == "ready" and consumer["attempts"] == 0
            and producer["state"] == "succeeded", "producer-only run has the wrong frontier")
    outputs = producer["outputs"]
    require(outputs.keys() == {"left", "right"}, "report lacks an exact named pair")
    if mode == "json_python_value":
        # The JSON codec encodes a tuple as a list (decoded as a list).
        left_data = b"[1,2]"
        right_data = pickle.dumps(None, protocol=5)
    else:
        left_data = b"false"
        right_data = pickle.dumps(PYTHON_VALUE, protocol=5) if mixed else b'{"numbers":[19,23]}'
    for slot, data in (("left", left_data), ("right", right_data)):
        info = outputs[slot]
        require(info["representation"] == "inline" and info["digest"] == digest(data)
                and info["size"] == len(data), f"wrong retained {slot} bytes: {info}")
    # Each slot pins its own codec (the two differ at least in max_bytes).
    require(outputs["left"]["codec_contract"] != outputs["right"]["codec_contract"],
            "named slots share one codec contract")
    [(task, status, commit)] = receipts[0]
    require((task, status) == ("producer", "succeeded")
            and receipts[1] == sorted(
                (commit, slot, info["codec_contract"], "inline", info["size"], info["digest"])
                for slot, info in outputs.items()),
            f"producer did not accept exactly one complete pair: {receipts}")
    if mode == "json_python_value":
        return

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
    fresh_store = ["--db", unsupported, "--artifact-root", cas, *trust]
    mismatch = "ENGINE_RESUME_MISMATCH"
    if yaml:
        # The implementation source is part of the plan revision.
        drifted.write_text(implementation + "\n# implementation drift\n", encoding="utf-8")
        invoke("refuse changed implementation", [flow, "resume", drifted, "--yaml", manifest, *store],
               code=2, error=mismatch)
        changed_manifest = root / "changed.yaml"
        changed_authoring = [source, "--yaml", changed_manifest]
        for label, edit in (
            ("slot drift", manifest_text.replace("output: right", "output: left")),
            ("codec drift", MANIFEST if mixed else manifest_text.replace("max_bytes: 48", "max_bytes: 49")),
        ):
            changed_manifest.write_bytes(edit.replace("\n", "\r\n").encode("utf-8"))
            invoke(f"refuse {label}", [flow, "resume", *changed_authoring, *store], code=2,
                   error=mismatch)
        for label, edit in (
            ("unknown slot", manifest_text.replace("output: right", "output: unknown")),
            ("scalar result alias", manifest_text.replace("output: right", "output: result")),
            # One declaration encodes a producer's result: named slots or output_codec.
            ("mixed named and managed return", manifest_text.replace("    outputs:", "    output_codec: json\n    outputs:")),
            ("custom named codec without an installed wheel", manifest_text.replace(
                f"id: {'pickle' if mixed else 'json'}, version", "id: custom, module: tasks.codec, version")),
            ("over 64 named slots", manifest_text.replace("    outputs:\n", "    outputs:\n" + "".join(
                f"      s{n}: {{codec: json}}\n" for n in range(64)))),
        ):
            changed_manifest.write_text(edit, encoding="utf-8")
            invoke(f"refuse {label}", [flow, "run", *changed_authoring, *fresh_store], code=2)
    else:
        for edit in (
            decorated_source.replace('"output": "right"', '"output": "left"'),
            decorated_source.replace('"id": "pickle"', '"id": "json"') if mixed
            else decorated_source.replace('"max_bytes": 48', '"max_bytes": 49'),
        ):
            drifted.write_text(edit, encoding="utf-8")
            invoke("refuse changed retained plan", [flow, "resume", drifted, *store], code=2,
                   error=mismatch)
        drifted.write_text(decorated_source.replace('"output": "right"', '"output": "unknown"'), encoding="utf-8")
        invoke("refuse an unknown named slot", [flow, "run", drifted, *fresh_store], code=2)
    require(not unsupported.exists(), "invalid named authoring created a database")
    require(db_snapshot(db, ignore_empty_wal=True) == retained and accepted(db) == receipts,
            "refusals changed engine history")
    check_effects(root, {"producer": 1})

    sdk = [python, "-I", "-c", SDK_EXECUTE]
    sdk_trust = "trust" if mixed else "plain"
    sdk_yaml = [manifest] if yaml else []
    finished = invoke("exact installed SDK continuation",
                      [*sdk, "resume", sdk_trust, source, db, cas, *sdk_yaml])
    require(finished["tasks"]["producer"] == producer and finished["tasks"]["consumer"]["value"] == 42,
            "resume did not deliver the original named slot")
    after = accepted(db)
    consumer_receipt = [row for row in after[0] if row[0] == "consumer"]
    require([row for row in after[0] if row[0] == "producer"] == receipts[0]
            and [row[:2] for row in consumer_receipt] == [("consumer", "succeeded")],
            f"consumer acceptance changed the producer's receipt: {after}")
    # The consumer's one data edge selects the producer's right slot.
    edges = EngineStore(root, {}, path=db).rows(
        "task, predecessor, kind, slot, parameter", "edge")
    require(edges == [("consumer", "producer", "data", "right", "value")],
            f"unexpected recorded edges: {edges}")
    require(invoke("repeat exact resume", resume) == finished and accepted(db) == after,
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
        sdk_report = invoke("installed YAML SDK run",
                            [*sdk, "run", sdk_trust, source, sdk_db, cas, manifest], code=1)
        require(sdk_report["tasks"]["consumer"]["state"] == "ready"
                and sdk_report["tasks"]["producer"]["outputs"] == outputs,
                "installed YAML SDK run did not stop after accepting the pair")
        (root / "mode").unlink()
        cli_report = invoke("CLI continuation of SDK run", [flow, "resume", *authoring,
                            "--db", sdk_db, "--artifact-root", cas, *trust])
        require(cli_report["tasks"]["consumer"]["value"] == 42
                and cli_report["tasks"]["producer"] == sdk_report["tasks"]["producer"],
                "CLI continuation did not deliver the SDK run's accepted slot")
        check_effects(root, {"producer": 2, "consumer": 2})
        manifest.unlink()
    source.unlink()
    cas.rename(root / "cas-offline")
    require(invoke("source-free final inspection", inspect) == finished, "inspection lost the retained pair")


STORED = """\
from pathlib import Path

from flow_sdk.local import task

PAD = "p" * 20000


@task(outputs={"left": "json", "right": "json"})
def producer():
    Path("producer.effect").open("a").write("producer\\n")
    return {"left": {"pad": PAD, "side": "left"}, "right": {"pad": PAD, "numbers": [19, 23]}}


@task(inputs={"value": {"task": producer, "output": "right"}})
def consumer(value):
    Path("consumer.effect").open("a").write("consumer\\n")
    return sum(value["numbers"])
"""


def check_stored_slots(root, flow, env):
    """Slots above the inline limit are store objects; a consumer needs only
    the bytes of the slot it selects."""
    root.mkdir()
    cas = root / "cas"
    source, db = root / "dag.py", root / "run.sqlite"
    source.write_text(STORED, encoding="utf-8")
    store = ["--db", db, "--artifact-root", cas]
    first = json.loads(command("stored pair", [flow, "run", source, *store, "--max-attempts", "1"],
                               root, env, code=1))
    outputs = first["tasks"]["producer"]["outputs"]
    paths = {}
    for slot, info in outputs.items():
        require(info["representation"] == "external" and info["store"].startswith("local-"),
                f"{slot} is not a store object: {info}")
        hex_digest = info["digest"].removeprefix("sha256:")
        paths[slot] = cas / "sha256" / hex_digest[:2] / hex_digest[2:]
        require(digest(paths[slot].read_bytes()) == info["digest"], f"{slot} bytes differ")
    # Missing selected bytes block the consumer and name that slot.
    saved = paths["right"].with_name("saved")
    paths["right"].rename(saved)
    blocked = json.loads(command("missing selected slot", [flow, "resume", source, *store],
                                 root, env, code=1))
    entries = blocked["tasks"]["consumer"]["input_unavailable"]
    require(blocked["state"] == "blocked" and [(e["slot"], e["fault"]) for e in entries]
            == [("right", "missing")], f"missing selected slot did not block: {blocked}")
    check_effects(root, {"producer": 1})
    saved.replace(paths["right"])
    # The sibling's bytes are not needed.
    paths["left"].unlink()
    done = json.loads(command("restored selected slot", [flow, "resume", source, *store], root, env))
    require(done["tasks"]["consumer"]["value"] == 42
            and done["tasks"]["producer"] == first["tasks"]["producer"],
            f"resume did not deliver the selected slot: {done}")
    check_effects(root, {"producer": 1, "consumer": 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        check_stored_slots(root / "stored", flow, env)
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
