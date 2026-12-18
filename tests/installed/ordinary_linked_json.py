"""Check exact managed rerun, JSON repair, parent-free linked resume and linked retries."""

import argparse
import hashlib
import json
import os
import pickle
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, require
from ordinary_repair import replace_once, snapshot
from ordinary_rerun import IMPORT_PROBE, check_effects, facts, install
from ordinary_postgres_rerun import facts as postgres_facts
from postgres_preview import Journey

SOURCE = '''"Installed selected-rerun fixture: import probe 86d71120."
from pathlib import Path
from flow_sdk.local import task

@task(output_codec={"id": "json", "max_bytes": 400000})
def a():
    with Path("a.effect").open("a") as effect:
        effect.write("a\\n")
    return {"key": Path("live").read_text(), "padding": "q" * 300000}

@task(inputs={"upstream": "a"}, output_codec="json")
def b(upstream):
    assert upstream["key"] == "original"
    assert upstream["padding"] == "q" * 300000
    with Path("b.effect").open("a") as effect:
        effect.write("b\\n")
    return {"key": upstream["key"], "count": len(upstream["padding"])}

@task(inputs={"upstream": "b"}, after=["a"])
def c(upstream):
    assert upstream["key"] == "original"
    with Path("c.effect").open("a") as effect:
        effect.write("c\\n")
    return upstream["count"]
'''

D = '''
@task
def d():
    with Path("d.effect").open("a") as effect:
        effect.write("d\\n")
    return False
'''

MANIFEST = """\
schema_version: 1
dag_id: selected_json
producers:
  a: {callable: tasks.a, output_codec: {id: json, max_bytes: 400000}}
  b:
    callable: tasks.b
    inputs: {upstream: {task: a, output: result}}
    output_codec: json
  c:
    callable: tasks.c
    inputs: {upstream: {task: b, output: result}}
    after: [a]
  d: {callable: tasks.d}
"""

SDK = '''
import json, sys
from flow_sdk import local

operation, source, db, cas, yaml, *backend = sys.argv[1:]
postgres = backend[:1] == ["--postgres"]
repair = {"repair_source": backend[1]} if len(backend) == 2 else {}
db = None if postgres else db
if operation == "inspect":
    report = local.inspect(db, postgres=postgres)
elif operation == "dry":
    report = local.rerun(source, db, ["b"], postgres=postgres, include_downstream=True,
                         dry_run=True, artifact_root=cas, yaml=yaml or None,
                         **({"repair_task": "b", **repair} if repair else {}))
else:
    report = local.resume_linked(source, db, postgres=postgres, artifact_root=cas, yaml=yaml or None,
                                 **repair)
print(json.dumps(report))
'''

REPAIR_BODY = b"""\
    if Path("hold").exists():
        until = monotonic() + 30
        while not Path("release").exists():
            if monotonic() >= until:
                raise TimeoutError("test failed to release B")
            sleep(0.01)
    return {"key": a["key"], "size": len(a["padding"])}
"""

REPAIR_SDK = """
import json, sys
from flow_sdk import local

operation, source, edit, db, cas = sys.argv[1:]
if operation == "dry":
    result = local.rerun(source, db, ["B"], include_downstream=True, dry_run=True,
                         repair_task="B", repair_source=edit, artifact_root=cas)
else:
    result = local.resume_linked(source, db, repair_source=edit, artifact_root=cas)
print(json.dumps(result))
"""

OVERLAP_GATE = b"""\
    count = len(upstream["padding"])
    if Path("hold-b").exists() and not Path("b-entered").exists():
        Path("b-entered").touch()
        until = monotonic() + 30
        while not Path("release-b").exists():
            if monotonic() >= until:
                raise TimeoutError("test failed to release retained JSON consumer")
            sleep(0.01)
        assert upstream == {"key": "original", "padding": "q" * 300000}
    elif Path("hold-b").exists():
        count += 1  # Distinguish the sibling's fresh B result from the parent's.
"""


def blob(cas, ref):
    return cas / ref["workspace_id"] / f"blob-{ref['blob_digest'].removeprefix('sha256:')}"


def corrupt(path, original):
    path.chmod(0o600)
    path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    path.chmod(0o400)


def accepted_attempt(db, task, *, succeeded=True):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        [attempt] = conn.execute(
            "SELECT id FROM attempt JOIN accepted USING (run, revision, task, epoch) "
            "WHERE task = ? AND succeeded = ?", (task, succeeded),
        ).fetchone()
    return attempt


def check_ancestry(invoke, flow, target, parent_facts, a_attempt, *, tasks, inputs, retained_control):
    selector = [flow, "catalog", "ordinary-upstream", target, tasks[-1]]
    target_attempts = {task: accepted_attempt(target, task) for task in tasks[1:]}
    reply = invoke("offline linked DATA ancestry", [*selector, target_attempts[tasks[-1]]])
    assert_ancestry(reply, parent_facts, a_attempt, facts(target), target_attempts,
                    tasks=tasks, inputs=inputs, retained_control=retained_control)
    invoke("refuse crossed target attempt", [*selector, a_attempt], code=2)


def assert_ancestry(reply, parent_facts, a_attempt, target_facts, target_attempts, *,
                    tasks, inputs, retained_control):
    a, b, c = tasks
    b_input, c_input = inputs
    identity, run, revision, parent_receipts = parent_facts
    target_identity, target_run, target_revision, receipts = target_facts
    ancestry = reply["ancestry"]
    require(reply["scope"] == "ORDINARY_ACCEPTED_TASK_DATA"
            and ancestry["deployment"] == target_identity
            and ancestry["root"] == dict(run=target_run, revision=target_revision, task=c),
            "ancestry lost the exact target")
    require(ancestry["edges"] == [
        dict(consumer=c, input=c_input, upstream=b, upstream_scope="target"),
        dict(consumer=b, input=b_input, upstream=a, upstream_scope="retained-parent"),
    ], "wrong named DATA edges")
    require(ancestry["parent"] == dict(
        deployment=identity, revision=revision,
        nodes=[dict(invocation=dict(run=run, revision=revision, task=a),
                    deployment=identity, attempt=a_attempt, epoch=1, **parent_receipts[a])],
    ), "ancestry replaced the original A pin")
    require([node["task"] for node in ancestry["nodes"]] == [c, b]
            and ancestry["nodes"][0].get("retained_control_only", []) == retained_control,
            "ancestry traversed a control-only dependency")
    for node in ancestry["nodes"]:
        task = node["task"]
        require(node["deployment"] == target_identity
                and node["attempt"] == target_attempts[task]
                and {key: node[key] for key in receipts[task]} == receipts[task],
                "ancestry did not use the exact target receipt")


def journey(root, flow, python, env, *, yaml=False, failed_parent=False, codec="json"):
    source, parent, target, cas = (root / name for name in ("dag.py", "parent.db", "target.db", "cas"))
    text = SOURCE + D
    manifest_text = MANIFEST
    if codec == "pickle":
        text = text.replace('"json"', '"pickle"')
        manifest_text = manifest_text.replace("id: json", "id: pickle").replace(
            "output_codec: json", "output_codec: pickle",
        )
        text = text.replace(
            '    return {"key": Path("live").read_text(), "padding": "q" * 300000}',
            '    from _linked_pickle_fixture import Token\n'
            '    return {"key": Path("live").read_text(), "padding": "q" * 300000, "token": Token()}',
        )
        # The first statement in B would leave an effect even if its argument
        # was wrong. A failing decoder must never enter the body.
        effect = '    with Path("b.effect").open("a") as effect:\n        effect.write("b\\n")\n'
        text = text.replace(effect, "").replace("def b(upstream):\n", "def b(upstream):\n" + effect)
        text = text.replace('    assert upstream["padding"]', '    assert upstream["token"].label == "trusted"\n'
                            '    assert upstream["padding"]')
        text = text.replace('"count": len(upstream["padding"])}',
                            '"count": len(upstream["padding"]), "token": upstream["token"]}')
        text = text.replace('    return upstream["count"]',
                            '    assert upstream["token"].label == "trusted"\n    return upstream["count"]')
        (site,) = python.parent.parent.glob("lib/python*/site-packages")
        model = site / "_linked_pickle_fixture.py"
        model.write_text('class Token:\n    label = "trusted"\n', encoding="utf-8")
    manifest = source.with_suffix(".yaml") if yaml else None
    if manifest:
        text = "".join(line for line in text.splitlines(keepends=True)
                       if not line.startswith(("@task", "from flow_sdk.local import task")))
        manifest.write_text(manifest_text)
    if failed_parent:
        text = text.replace('    return {"key": upstream["key"], "count":',
                            '    if Path("fail-b").exists():\n        raise RuntimeError("fixture failure")\n'
                            '    return {"key": upstream["key"], "count":')
        (root / "fail-b").touch()
    source.write_text(text)
    authoring = [source, "--yaml", manifest] if manifest else [source]
    live = root / "live"
    live.write_text("original")
    cas.mkdir(mode=0o700)

    def invoke(label, argv, *, code=0):
        stdout = command(label, argv, root, env, code=code)
        if code == 2:
            require(not stdout, f"{label} gave a report")
            return
        return json.loads(stdout)

    artifact_args = ["--artifact-root", cas]
    original = invoke("run parent", [flow, "run", *authoring, "--db", parent, *artifact_args],
                      code=int(failed_parent))
    require(original["tasks"]["d"]["value"] is False, "independent D did not progress")
    if failed_parent:
        (root / "fail-b").unlink()
        require(original["tasks"]["b"]["status"] == "failed"
                and original["tasks"]["c"] == {"status": "blocked"}, "parent did not retain B's failure")
    a_obj = original["tasks"]["a"]["object"]
    require(int(a_obj["artifact"]["byte_count"]) > 300_000, "A used only a small artifact")
    parent_facts = facts(parent)
    identity, run, revision, parent_receipts = parent_facts
    a_attempt = accepted_attempt(parent, "a")
    parent_bytes = snapshot(parent)
    imports = (root / "source-imports").read_bytes()
    live.write_text("changed")
    rerun = [flow, "rerun", *authoring, "--from-db", parent, "--task", "b", "--include-downstream", *artifact_args]
    launch = [*rerun, "--db", target, "--max-attempts", "1"]
    resume = [flow, "resume-linked", *authoring, "--db", target, *artifact_args]
    sdk = [python, "-I", "-c", SDK]
    yaml_arg = manifest or ""
    dry = invoke("dry run", [*rerun, "--dry-run"])
    require(invoke("SDK dry run", [*sdk, "dry", source, parent, cas, yaml_arg]) == dry, "SDK lost metadata")
    lineage = dry["rerun"]
    require(lineage["parent"] == identity and lineage["parent_revision"] == revision, "wrong parent")
    require(lineage["selected"] == ["b", "c"], "wrong target selection")
    require(lineage["reused"] == {name: {"a": parent_receipts["a"]} for name in ("b", "c")}, "wrong receipt")
    require(lineage["retained_objects"] == {"a": a_obj["artifact"]}, "wrong inherited reference")
    require(lineage["objects"]["outputs"] == {
        "a": a_obj["codec"],
        "b": {"id": codec, "version": 1, "max_bytes": 16 * 1024 * 1024},
    }, "wrong codec pins")
    previous_b = {} if failed_parent else {
        "b": {**parent_receipts["b"], "artifact": original["tasks"]["b"]["object"]["artifact"]},
    }
    require(lineage.get("recomputed", {}) == previous_b, "wrong prior B history")

    def refuse_drift(argv):
        if manifest:
            manifest.write_text(manifest_text + "\n# changed exact YAML bytes\n")
            invoke("refuse changed manifest identity", argv, code=2)
            manifest.write_text(manifest_text.replace("400000", "400001"))
            invoke("refuse changed YAML codec declaration", argv, code=2)
            manifest.write_text(manifest_text)
            source.write_text(text.replace("300000", "300001", 1))
            invoke("refuse changed Python body", argv, code=2)
        else:
            source.write_text(text.replace("400000", "400001"))
            invoke("refuse changed codec declaration", argv, code=2)
        if codec == "pickle":
            if manifest:
                manifest.write_text(manifest_text.replace("id: pickle", "id: json", 1))
            else:
                source.write_text(text.replace('"id": "pickle"', '"id": "json"', 1))
            invoke("refuse different retained decoder", argv, code=2)
            if manifest:
                manifest.write_text(manifest_text)
        source.write_text(text)

    refuse_drift(launch)
    a_blob = blob(cas, a_obj["artifact"])
    a_bytes = a_blob.read_bytes()
    require(a_obj["codec"]["id"] == codec, "parent published the wrong codec")
    corrupt(a_blob, a_bytes)
    invoke("dry run refuses corrupt inherited object", [*rerun, "--dry-run"], code=2)
    invoke("refuse same-length inherited corruption", launch, code=2)
    a_blob.unlink()
    invoke("dry run refuses missing inherited object", [*rerun, "--dry-run"], code=2)
    invoke("refuse missing inherited object", launch, code=2)
    require(not list(root.glob(f"{target.name}*")), "refusal created a target")
    require((root / "source-imports").read_bytes() == imports, "preflight imported task code")
    effects = dict(a=1, b=1, d=1)
    if not failed_parent:
        effects["c"] = 1
    check_effects(root, effects)
    a_blob.write_bytes(a_bytes)
    a_blob.chmod(0o400)

    if codec == "pickle":
        require(a_bytes.startswith(b"\x80\x05"), "retained object is not protocol-5 pickle")
        unavailable = model.with_suffix(".hidden")
        model.rename(unavailable)
        try:
            failed = root / "missing-decoder.db"
            refused = invoke("unavailable pickle class", [*rerun, "--db", failed], code=1)
            b = refused["tasks"]["b"]
            require(b.get("status") == "failed" and b.get("stage") == "decode"
                    and refused["tasks"]["c"] == {"status": "blocked"}, "wrong decoder refusal")
            require(not facts(failed)[3] and accepted_attempt(failed, "b", succeeded=False),
                    "decoder failure did not record a fenced failure without success")
        finally:
            unavailable.rename(model)
        check_effects(root, effects)
        require(snapshot(parent) == parent_bytes and (root / "source-imports").read_bytes() == imports,
                "decoder failure changed the parent or executed source")

    partial = invoke("accept just B in selected target", launch, code=1)
    require(partial["rerun"] == lineage and set(partial["tasks"]) == {"b", "c"}, "target changed selection")
    require(partial["tasks"]["c"] == {"status": "pending"}, "C already dispatched")
    target_identity, target_run, target_revision, b_receipt = facts(target)
    require(target_identity != identity and target_run == run and target_revision == lineage["revision"], "wrong target")
    require(set(b_receipt) == {"b"}, "target manufactured a producer or lost B")
    require(snapshot(parent) == parent_bytes, "rerun changed the original database")
    offline = root / "parent-offline"
    offline.mkdir()
    for path in root.glob(f"{parent.name}*"):
        path.rename(offline / path.name)
    a_blob.unlink()  # Only C's control-only evidence for A remains relevant.
    b_blob = blob(cas, partial["tasks"]["b"]["object"]["artifact"])
    b_bytes = b_blob.read_bytes()
    before = snapshot(target)
    imports = (root / "source-imports").read_bytes()
    refuse_drift(resume)
    control, original_text = (manifest, manifest_text) if manifest else (source, text)
    control.write_text(original_text.replace("after: [a]", "after: []") if manifest
                       else original_text.replace('after=["a"]', 'after=[]'))
    invoke("refuse changed control declaration", resume, code=2)
    control.write_text(original_text)
    corrupt(b_blob, b_bytes)
    invoke("refuse corrupt target-local prerequisite", resume, code=2)
    b_blob.unlink()
    invoke("refuse missing target-local prerequisite", resume, code=2)
    require(snapshot(target) == before, "failed continuation modified accepted history or queued work")
    require((root / "source-imports").read_bytes() == imports, "refusal imported task code")
    effects["b"] += 1
    check_effects(root, effects)

    source.unlink()
    if manifest:
        manifest.unlink()
    cas.rename(root / "cas-offline")
    if codec == "pickle":
        model.rename(unavailable)
    try:
        expected = invoke("passive CLI metadata", [flow, "inspect", "--db", target])
        require(expected == partial, "passive metadata differs from the launch report")
        require(invoke("passive SDK metadata", [*sdk, "inspect", source, target, cas, yaml_arg]) == partial,
                "SDK metadata differs")
    finally:
        if codec == "pickle":
            unavailable.rename(model)
    require(snapshot(target) == before, "inspection modified the target")
    (root / "cas-offline").rename(cas)
    source.write_text(text)
    if manifest:
        manifest.write_text(manifest_text)
    b_blob.write_bytes(b_bytes)
    b_blob.chmod(0o400)

    finished = invoke("resume C without parent or A bytes", [*sdk, "resume", source, target, cas, yaml_arg])
    require(finished["rerun"] == lineage and finished["tasks"]["b"] == partial["tasks"]["b"], "B changed")
    require(finished["tasks"]["c"]["value"] == 300000 and finished["tasks"]["c"]["status"] == "succeeded", "C didn't use B")
    require(facts(target)[3]["b"] == b_receipt["b"], "continuation replaced B's receipt")
    effects["c"] = effects.get("c", 0) + 1
    check_effects(root, effects)
    require(not parent.exists() and snapshot(offline / parent.name) == parent_bytes,
            "continuation modified or recreated the parent")
    settled = snapshot(target)
    invoke("plain managed link has no SQLite restore authority",
           [flow, "recovery-status", "--db", target], code=2)
    require(snapshot(target) == settled, "refused recovery changed the target")
    if manifest:
        source.unlink()
        manifest.unlink()
        cas.rename(root / "cas-offline")
        settled = snapshot(target)
        check_ancestry(invoke, flow, target, parent_facts, a_attempt,
                       tasks=("a", "b", "c"), inputs=("upstream", "upstream"), retained_control=["a"])
        require(snapshot(target) == settled, "ancestry changed the target")


def postgres_journey(pg, flow, python, *, yaml=False, repair=False):
    name = "yaml" if yaml else "repaired" if repair else "python"
    root = pg.root / name
    root.mkdir()
    parent, target, damaged = (f"{name}_{part}" for part in ("parent", "target", "damaged"))
    for db in (parent, target):
        pg.sql("postgres", f"CREATE DATABASE {db}")
    source, cas = root / "tasks.py", root / "cas"
    cas.mkdir(mode=0o700)
    text = (SOURCE + D).replace(
        '"count": len(upstream["padding"])',
        '"count": len(upstream["padding"]) + int(Path("increment").read_text())',
    )
    edit = root / "fixed.py"
    if repair:
        fixed = text.replace('output_codec="json"', 'output_codec={"id": "json", "max_bytes": 2048}')
        text = fixed.replace(
            '    return {"key": upstream["key"], "count": len(upstream["padding"])'
            ' + int(Path("increment").read_text())}',
            '    raise ValueError("original B fails")',
        )
        edit.write_text(fixed)
    manifest = source.with_suffix(".yaml") if yaml else None
    if manifest:
        manifest.write_text(MANIFEST)
        text = "".join(line for line in text.splitlines(keepends=True)
                       if not line.startswith(("@task", "from flow_sdk.local import task")))
    source.write_text(text)
    authoring = [source, "--yaml", manifest] if manifest else [source]
    live, increment, imports = (root / key for key in ("live", "increment", "source-imports"))
    live.write_text("original")
    increment.write_text("0")
    opts = ["--postgres", "--artifact-root", cas]

    def invoke(label, argv, db, *, code=0, error=None):
        stdout = pg.command(label, argv, cwd=root, env=pg.flow_env(db), code=code, error=error)
        if code == 2:
            require(not stdout, f"{label} returned a report")
            return None
        return json.loads(stdout)

    initial = invoke("JSON parent", [flow, "run", *authoring, *opts], parent, code=1 if repair else 0)
    initial_tasks = initial["tasks"]
    if repair:
        require(initial_tasks["b"]["status"] == "failed" and initial_tasks["c"]["status"] == "blocked",
                f"original B did not fail and block C: {initial_tasks}")
    else:
        require(initial_tasks["c"]["value"] == 300000, "unexpected parent C outcome")
    require(initial_tasks["d"]["value"] is False, "unexpected independent D outcome")
    parent_facts = postgres_facts(pg, parent)
    identity, run, revision, receipts = parent_facts

    def attempts(db):
        return dict(json.loads(line) for line in pg.sql(db,
            "SELECT json_build_array(task, attempt) FROM flow_native_v1.acceptance"
        ).splitlines())

    parent_attempts = attempts(parent)
    if repair:
        require(set(receipts) == {"a", "d"}, "unexpected successful original receipts")
    a = initial["tasks"]["a"]["object"]
    a_attempt = parent_attempts["a"]
    a_blob = blob(cas, a["artifact"])
    a_bytes = a_blob.read_bytes()
    require(json.loads(a_bytes) == {"key": "original", "padding": "q" * 300000},
            "parent did not retain original A bytes")
    parent_cut, empty_target = pg.snapshot(parent), pg.snapshot(target)
    import_cut = imports.read_bytes()
    live.write_text("changed")
    increment.write_text("1")

    rerun = [flow, "rerun", *authoring, "--task", "b", "--include-downstream", *opts]
    resume = [flow, "resume-linked", *authoring, *opts]
    sdk = [python, "-I", "-c", SDK]
    sdk_args = [source, "", cas, manifest or "", "--postgres"]
    if repair:
        rerun.extend(["--repair-task", "b", "--repair-source", edit])
        resume.extend(["--repair-source", edit])
        sdk_args.append(edit)
    launch = [*rerun, "--target-database", target, "--max-attempts", "1"]
    dry = invoke("preview B/C", [*rerun, "--dry-run"], parent)
    require(invoke("SDK preview B/C", [*sdk, "dry", *sdk_args], parent) == dry,
            "CLI and SDK preview differ")
    lineage = dry["rerun"]
    require(lineage["selected"] == ["b", "c"] and lineage["parent"] == identity
            and lineage["parent_revision"] == revision, "wrong selected linked graph")
    require(lineage["reused"] == {task: {"a": receipts["a"]} for task in ("b", "c")}
            and lineage["retained_objects"] == {"a": a["artifact"]}, "wrong retained A")
    b_codec = ({"id": "json", "version": 1, "max_bytes": 2048} if repair
               else initial["tasks"]["b"]["object"]["codec"])
    require(lineage["objects"]["outputs"] == {"a": a["codec"], "b": b_codec}, "wrong codec descriptor")
    if repair:
        require(lineage["repair"] == {
            "task": "b", "source_digest": "sha256:" + hashlib.sha256(edit.read_bytes()).hexdigest(),
        } and "recomputed" not in lineage, "wrong repaired B lineage")
    else:
        require(lineage["recomputed"] == {
            "b": {**receipts["b"], "artifact": initial["tasks"]["b"]["object"]["artifact"]},
        }, "wrong parent B history")

    def refuse_drift(argv, db):
        if manifest:
            manifest.write_text(MANIFEST + "\n# exact YAML bytes changed\n")
            invoke("refuse manifest drift", argv, db, code=2)
            manifest.write_text(MANIFEST)
        source.write_text(text.replace("300000", "300001", 1))
        invoke("refuse source drift", argv, db, code=2)
        source.write_text(text)
        declared, original = (manifest, MANIFEST) if manifest else (source, text)
        declared.write_text(original.replace("400000", "400001"))
        invoke("refuse codec drift", argv, db, code=2)
        declared.write_text(original)

    refuse_drift(launch, parent)
    if repair:
        for old, new in (('"upstream": "a"', '"upstream": "d"'),
                         ('"max_bytes": 2048', '"max_bytes": 512'),
                         ('return False', 'return True')):
            edit.write_text(fixed.replace(old, new, 1))
            invoke("refuse edit outside selected B body", launch, parent, code=2,
                   error="changes confined to exactly those bodies")
        edit.write_text(fixed)
        invoke("refuse multiple PostgreSQL JSON repair tasks", [
            *launch, "--task", "c", "--repair-task", "c",
        ], parent, code=2, error="at most one repair task")
    elif manifest:
        invoke("refuse YAML body repair", [*launch, "--repair-task", "b", "--repair-source", source],
               parent, code=2, error="YAML execution does not support repair")
    corrupt(a_blob, a_bytes)
    invoke("refuse corrupt A during preview", [*rerun, "--dry-run"], parent, code=2)
    invoke("refuse corrupt A before launch", launch, parent, code=2)
    a_blob.unlink()
    invoke("refuse missing A during preview", [*rerun, "--dry-run"], parent, code=2)
    invoke("refuse missing A before launch", launch, parent, code=2)
    require(pg.snapshot(parent) == parent_cut and pg.snapshot(target) == empty_target
            and imports.read_bytes() == import_cut, "refused launch touched state or loaded source")
    check_effects(root, dict(a=1, b=1, d=1) if repair else dict(a=1, b=1, c=1, d=1))
    a_blob.write_bytes(a_bytes)
    a_blob.chmod(0o400)

    partial = invoke("accept only B", launch, parent, code=1)
    require(partial["rerun"] == lineage and set(partial["tasks"]) == {"b", "c"}
            and partial["tasks"]["c"] == {"status": "pending"}, "wrong partial target")
    target_deployment, target_run, target_revision, b_receipt = postgres_facts(pg, target)
    require(target_deployment != identity and target_run == run
            and target_revision == lineage["revision"] != revision
            and set(b_receipt) == {"b"} and b_receipt["b"] != receipts.get("b"), "wrong accepted B")
    if repair:
        require(attempts(target)["b"] != parent_attempts["b"], "target B reused the failed attempt")
    raw_link = pg.sql(target, "SELECT convert_from(plan, 'UTF8') FROM flow_native_v1.preview_rerun_link").strip()
    link = json.loads(raw_link)
    require(json.dumps(link, separators=(",", ":"), ensure_ascii=False) == raw_link,
            "fixture does not reproduce the canonical linked plan")
    a_pin = link["supplied_inputs"]["parent_receipts"]["a"]
    require(a_pin["fence"]["deployment"] == identity
            and a_pin["fence"]["invocation"] == dict(run=run, revision=revision, task="a")
            and a_pin["fence"]["attempt"] == a_attempt
            and {key: a_pin[key] for key in receipts["a"]} == receipts["a"], "lost exact A fence")
    require(link["supplied_inputs"]["bindings"] == {
        "b": {"upstream": "a"}, "c": {"upstream": "b"},
    }, "control-only parent A became a supplied input to C")

    # Disconnect the original database and inherited A before the target resumes.
    pg.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS false")
    a_blob.unlink()
    b_blob = blob(cas, partial["tasks"]["b"]["object"]["artifact"])
    b_bytes = b_blob.read_bytes()
    require(json.loads(b_bytes) == {"key": "original", "count": 300001}, "B used fresh A or old B")
    increment.write_text("9")
    partial_cut, import_cut = pg.snapshot(target), imports.read_bytes()
    refuse_drift(resume, target)
    if repair:
        invoke("refuse missing repair source pin", resume[:-2], target, code=2)
        edit.write_text(fixed.replace('Path("increment")', 'Path("wrong-increment")'))
        invoke("refuse changed repair body", resume, target, code=2)
        edit.write_text(fixed)
    invoke("ordinary resume cannot adopt linked target", [flow, "resume", *authoring, *opts], target, code=2)
    corrupt(b_blob, b_bytes)
    invoke("refuse corrupt B before resume", resume, target, code=2)
    b_blob.unlink()
    invoke("refuse missing B before resume", resume, target, code=2)
    require(pg.snapshot(target) == partial_cut and imports.read_bytes() == import_cut,
            "refused resume changed target or imported source")
    check_effects(root, dict(a=1, b=2, d=1) if repair else dict(a=1, b=2, c=1, d=1))
    b_blob.write_bytes(b_bytes)
    b_blob.chmod(0o400)

    pg.sql("postgres", f"CREATE DATABASE {damaged} TEMPLATE {target}")
    pg.sql(damaged, """
        ALTER TABLE flow_native_v1.preview_object_plan DISABLE TRIGGER protect_object_plan;
        DELETE FROM flow_native_v1.preview_object_plan;
        ALTER TABLE flow_native_v1.preview_object_plan ENABLE TRIGGER protect_object_plan;
    """)
    damaged_cut = pg.snapshot(damaged)
    invoke("refuse missing tagged JSON plan", resume, damaged, code=2)
    require(pg.snapshot(damaged) == damaged_cut, "damaged target refusal mutated state")

    finished = invoke("SDK resumes C with parent offline", [*sdk, "resume", *sdk_args], target)
    require(finished["rerun"] == lineage and finished["tasks"]["b"] == partial["tasks"]["b"]
            and finished["tasks"]["c"]["value"] == 300001, "C did not consume target B")
    target_facts = postgres_facts(pg, target)
    require(target_facts[3]["b"] == b_receipt["b"], "resume replaced B's receipt")
    check_effects(root, dict(a=1, b=2, c=1 if repair else 2, d=1))
    settled = pg.snapshot(target)
    invoke("active linked JSON is not a passive recovery cut", [
        flow, "recovery-validate", "--postgres", "--expect-incarnation", target_deployment["incarnation"],
        "--artifact-root", cas,
    ], target, code=2)
    source.unlink()
    if repair:
        edit.unlink()
    if manifest:
        manifest.unlink()
    cas.rename(root / "cas-offline")
    require(invoke("passive target metadata", [flow, "inspect", "--postgres"], target) == finished
            and invoke("passive SDK target metadata", [*sdk, "inspect", *sdk_args], target) == finished
            and pg.snapshot(target) == settled, "inspection changed receipts or required source/CAS")
    offline_imports = imports.read_bytes()
    target_attempts = attempts(target)
    selector = [flow, "catalog", "ordinary-upstream", "--postgres", "c"]
    ancestry = [*selector, target_attempts["c"]]
    reply = invoke("offline linked PostgreSQL DATA ancestry", ancestry, target)
    assert_ancestry(reply, parent_facts, a_attempt, target_facts, target_attempts,
                    tasks=("a", "b", "c"), inputs=("upstream", "upstream"), retained_control=["a"])
    unavailable = "ORDINARY_ANCESTRY_UNAVAILABLE"
    for attempt in (parent_attempts["b" if repair else "c"], target_attempts["b"]):
        invoke("refuse crossed selector", [*selector, attempt], target, code=2, error=unavailable)

    # Use settled fixture copies so failures cannot be explained by pending C.
    for fault in ("missing_map", "missing_receipt", "crossed_parent_attempt"):
        db = f"{name}_{fault}"
        pg.sql("postgres", f"CREATE DATABASE {db} TEMPLATE {target}")
        changed = json.loads(json.dumps(link))
        if fault == "missing_map":
            del changed["supplied_inputs"]
        elif fault == "missing_receipt":
            del changed["supplied_inputs"]["parent_receipts"]["a"]
        else:
            changed["supplied_inputs"]["parent_receipts"]["a"]["fence"]["attempt"] = parent_attempts["b"]
        encoded = json.dumps(changed, separators=(",", ":"), ensure_ascii=False).encode().hex()
        pg.sql(db, f"UPDATE flow_native_v1.preview_rerun_link SET plan = decode('{encoded}', 'hex')")
        invoke(f"refuse {fault}", ancestry, db, code=2, error=unavailable)
    require(invoke("repeat offline DATA ancestry", ancestry, target) == reply
            and pg.snapshot(target) == settled and imports.read_bytes() == offline_imports,
            "offline inspection changed the target receipts or ran source")
    pg.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS true")
    require(pg.snapshot(parent) == parent_cut, "linked work changed original database")


def repaired_selection(root, flow, python, env):
    root = root / "repair"
    root.mkdir()
    source, edit, parent, target, cas = (
        root / name for name in ("dag.py", "fixed.py", "parent.db", "target.db", "cas")
    )
    original_source = (FIXTURES / "linked_json_repair.py").read_bytes()
    repaired = replace_once(original_source, b'    raise ValueError("original B fails")\n', REPAIR_BODY)
    source.write_bytes(original_source)
    edit.write_bytes(repaired)
    live = root / "live"
    live.write_text("original")
    cas.mkdir(mode=0o700)
    imports = root / "source-imports"

    def invoke(label, argv, *, code=0):
        stdout = command(label, argv, root, env, code=code)
        if code == 2:
            require(not stdout, f"{label} returned an execution report")
            return None
        return json.loads(stdout)

    storage = ["--artifact-root", cas]
    original = invoke("original B fails", [flow, "run", source, "--db", parent, *storage], code=1)
    tasks = original["tasks"]
    require({name: row["status"] for name, row in tasks.items()} == {
        "A": "succeeded", "B": "failed", "C": "blocked", "D": "succeeded"
    } and tasks["D"]["value"] == -9, "wrong original state")
    a_obj = tasks["A"]["object"]
    a_blob = blob(cas, a_obj["artifact"])
    a_bytes = a_blob.read_bytes()
    require(
        a_obj["artifact"]["blob_digest"] == "sha256:" + hashlib.sha256(a_bytes).hexdigest()
        and json.loads(a_bytes) == {"key": "original", "padding": "q" * 300000},
        "original artifact is not the accepted object",
    )
    parent_facts = facts(parent)
    identity, run, revision, receipts = parent_facts
    require(set(receipts) == {"A", "D"}, "wrong original success receipts")
    before = snapshot(parent)
    initial_imports = imports.read_bytes()
    require(initial_imports, "audit probe missed original task execution")
    live.write_text("new and different")

    rerun = [
        flow, "rerun", source, "--from-db", parent, "--task", "B", "--include-downstream",
        "--repair-task", "B", "--repair-source", edit, *storage,
    ]
    launch = [*rerun, "--db", target, "--max-attempts", "1"]
    sdk = [python, "-I", "-c", REPAIR_SDK]
    dry = invoke("CLI repair preview", [*rerun, "--dry-run"])
    require(invoke("SDK repair preview", [*sdk, "dry", source, edit, parent, cas]) == dry,
            "CLI and SDK preview disagree")
    lineage = dry["rerun"]
    require(lineage["parent"] == identity and lineage["parent_revision"] == revision
            and lineage["revision"] != revision and lineage["selected"] == ["B", "C"],
            "wrong linked revision or selection")
    require(lineage["reused"] == {"B": {"A": receipts["A"]}}
            and lineage["retained_objects"] == {"A": a_obj["artifact"]}
            and lineage["objects"]["outputs"]["A"] == a_obj["codec"],
            "repair lost exact A binding")
    require(lineage["repair"] == {
        "task": "B", "source_digest": "sha256:" + hashlib.sha256(repaired).hexdigest()
    }, "repair did not pin exact edited bytes")

    for old, new in ((b"400000", b"400001"), (b'"id": "json"', b'"id": "pickle"')):
        edit.write_bytes(replace_once(repaired, old, new))
        invoke("repair changes retained codec contract", launch, code=2)
    source.write_bytes(replace_once(original_source, b"400000", b"400001"))
    edit.write_bytes(replace_once(repaired, b"400000", b"400001"))
    invoke("consistent new codec declarations do not match retained parent", launch, code=2)
    source.write_bytes(original_source)
    edit.write_bytes(repaired)
    corrupt(a_blob, a_bytes)
    invoke("refuse same-length corrupt A", launch, code=2)
    a_blob.unlink()
    invoke("refuse missing A", launch, code=2)
    require(not list(root.glob(f"{target.name}*")), "planning or refusal created the target")
    require(imports.read_bytes() == initial_imports, "planning or refusal imported DAG source")
    require(snapshot(parent) == before, "planning or refusal rewrote the parent")
    check_effects(root, dict(A=1, B=1, D=1))
    a_blob.write_bytes(a_bytes)
    a_blob.chmod(0o400)

    # The repaired B reaches its body only after decoding the retained object.
    # Before allowing it to accept, independently reopen the original run and
    # re-verify the old A bytes through the same read-only selection interface.
    (root / "hold").touch()
    with subprocess.Popen(launch, cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            until = time.monotonic() + 20
            while (root / "B.effect").read_text() != "B\nB\n":
                require(process.poll() is None and time.monotonic() < until,
                        "repaired B failed to reach its body")
                time.sleep(0.01)
            require(invoke("inspect original while new B runs", [flow, "inspect", "--db", parent]) == original,
                    "original changed during new revision")
            require(invoke("verify old A while new B runs", [*rerun, "--dry-run"]) == dry
                    and a_blob.read_bytes() == a_bytes, "old A changed during new revision")
        finally:
            (root / "release").touch()
            try:
                stdout, stderr = process.communicate(timeout=120)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
                raise
    require(process.returncode == 1, f"expected pending C after repair: {stderr!r}")
    partial = json.loads(stdout)
    require(partial["rerun"] == lineage and set(partial["tasks"]) == {"B", "C"}
            and partial["tasks"]["B"]["status"] == "succeeded"
            and partial["tasks"]["C"] == {"status": "pending"}, "wrong partial target")
    check_effects(root, dict(A=1, B=2, D=1))
    target_identity, target_run, target_revision, partial_receipts = facts(target)
    require(target_identity != identity and target_run == run
            and target_revision == lineage["revision"] and set(partial_receipts) == {"B"},
            "wrong target identity or partial receipts")

    target_before = snapshot(target)
    before_resume = imports.read_bytes()
    resume = [flow, "resume-linked", source, "--db", target, "--repair-source", edit, *storage]
    edit.write_bytes(repaired + b"\n")
    invoke("refuse drift from pinned repair", resume, code=2)
    edit.write_bytes(repaired)
    b_blob = blob(cas, partial["tasks"]["B"]["object"]["artifact"])
    b_bytes = b_blob.read_bytes()
    b_blob.unlink()
    invoke("refuse missing fresh B before C", resume, code=2)
    require(snapshot(target) == target_before and imports.read_bytes() == before_resume,
            "refused continuation changed target or imported DAG source")
    check_effects(root, dict(A=1, B=2, D=1))
    b_blob.write_bytes(b_bytes)
    b_blob.chmod(0o400)
    # Continue the exact target with its own B: the original DB need not be open.
    offline_dir = root / "parent-offline"
    offline_dir.mkdir()
    for path in root.glob(f"{parent.name}*"):
        path.rename(offline_dir / path.name)
    offline = offline_dir / parent.name
    finished = invoke("SDK resumes C", [*sdk, "resume", source, edit, target, cas])
    require(finished["rerun"] == lineage and finished["tasks"]["B"] == partial["tasks"]["B"]
            and finished["tasks"]["C"]["value"] == 300000, "continuation changed B or failed C")
    require(facts(target)[3]["B"] == partial_receipts["B"], "continuation replaced B's receipt")
    source.unlink()
    edit.unlink()
    for db, report in ((offline, original), (target, finished)):
        require(invoke("source-free inspect", [flow, "inspect", "--db", db]) == report,
                "history is no longer passively readable")
    require(snapshot(offline) == before and facts(offline)[3] == receipts
            and a_blob.read_bytes() == a_bytes, "original receipts or bytes changed")

    a_attempt = accepted_attempt(offline, "A")
    crossed_attempt = accepted_attempt(offline, "D")
    old_b_attempt = accepted_attempt(offline, "B", succeeded=False)
    repaired_b_attempt = accepted_attempt(target, "B")
    c_attempt = accepted_attempt(target, "C")
    cas.rename(root / "cas-offline")
    settled = snapshot(target)
    check_ancestry(invoke, flow, target, parent_facts, a_attempt,
                   tasks=("A", "B", "C"), inputs=("a", "b"), retained_control=[])

    def refuse_ancestry(db, task, attempt):
        result = subprocess.run([flow, "catalog", "ordinary-upstream", db, task, attempt],
                                cwd=root, env=env, capture_output=True, timeout=120)
        require(result.returncode == 2 and not result.stdout
                and b"ORDINARY_ANCESTRY_UNAVAILABLE" in result.stderr,
                f"{db.name}: expected ancestry refusal, got {result!r}")

    refuse_ancestry(target, "B", old_b_attempt)
    refuse_ancestry(target, "C", repaired_b_attempt)

    # Change only fixture copies. Recompute the outer checksum so refusal
    # depends on the sealed evidence and the independently pinned target graph.
    for case in ("crossed parent attempt", "missing input map", "damaged target bundle"):
        damaged = root / f"{case}.db"
        with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as db:
            with closing(sqlite3.connect(damaged)) as copy:
                db.backup(copy)
                if case == "damaged target bundle":
                    copy.execute("UPDATE accepted SET bundle = ? WHERE task = 'B'", (b"{}",))
                else:
                    [(raw,)] = copy.execute("SELECT plan FROM preview_rerun_link")
                    link = json.loads(raw)
                    if case == "crossed parent attempt":
                        link["supplied_inputs"]["parent_receipts"]["A"]["fence"]["attempt"] = crossed_attempt
                    else:
                        link.pop("supplied_inputs")
                    changed = json.dumps(link, ensure_ascii=False, separators=(",", ":")).encode()
                    [(guard,)] = copy.execute(
                        "SELECT sql FROM sqlite_schema WHERE name = 'preview_linked_object_no_update'"
                    )
                    copy.execute("DROP TRIGGER preview_linked_object_no_update")
                    copy.execute("UPDATE preview_rerun_link SET plan = ?", (changed,))
                    copy.execute(guard)
                    copy.execute("UPDATE deployment SET preview_rerun_digest = ?",
                                 ("sha256:" + hashlib.sha256(changed).hexdigest(),))
                copy.commit()
        damaged.chmod(0o600)
        refuse_ancestry(damaged, "C", c_attempt)
    require(not parent.exists() and snapshot(target) == settled and snapshot(offline) == before,
            "offline ancestry changed the original or repaired receipts")
    check_effects(root, dict(A=1, B=2, C=1, D=1))


def overlapping_consumers(root, flow, python, env):
    """R32-P14: start a sibling revision while a retained-input body is live."""
    cwd = root / "overlap"
    cwd.mkdir()
    source, parent, first, second, cas = (
        cwd / name for name in ("dag.py", "parent.db", "first.db", "second.db", "cas")
    )
    cas.mkdir(mode=0o700)
    exact = replace_once(SOURCE.encode(), b"from pathlib import Path\n",
                         b"from pathlib import Path\nfrom time import monotonic, sleep\n")
    marker = b'    with Path("b.effect").open("a") as effect:\n'
    exact = replace_once(exact, marker, OVERLAP_GATE + marker)
    source.write_bytes(replace_once(exact, b'"count": len(upstream["padding"])', b'"count": count'))

    def invoke(label, argv):
        return json.loads(command(label, argv, cwd, env))

    def verified_bytes(db, name, receipt, report):
        ref = report["tasks"][name]["object"]["artifact"]
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            [(bundle,)] = con.execute(
                "SELECT bundle FROM accepted WHERE task = ? AND commit_id = ? AND succeeded = 1",
                (name, receipt["commit"]),
            )
        require(receipt["outcome"] == "sha256:" + hashlib.sha256(bundle).hexdigest()
                and json.loads(bundle)["returned"] == {"kind": "artifact", "artifact": ref},
                f"{db.name}/{name}: report did not name the native accepted object")
        data = blob(cas, ref).read_bytes()
        require(ref["blob_digest"] == "sha256:" + hashlib.sha256(data).hexdigest()
                and int(ref["byte_count"]) == len(data), f"{db.name}/{name}: wrong CAS bytes")
        return data

    def b_attempt(db, state):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            [(attempt, epoch, actual)] = con.execute(
                "SELECT id, epoch, state FROM attempt WHERE task = 'b'"
            )
        require(epoch == 1 and actual == state, f"{db.name}: unexpected B attempt {epoch}/{actual}")
        return attempt

    live = cwd / "live"
    live.write_text("original")
    store = ["--artifact-root", cas]
    original = invoke("seed successful overlap parent", [flow, "run", source, "--db", parent, *store])
    parent_facts = facts(parent)
    identity, run, revision, receipts = parent_facts
    before = snapshot(parent)
    old_ref = original["tasks"]["a"]["object"]["artifact"]
    old_bytes = verified_bytes(parent, "a", receipts["a"], original)
    require(json.loads(old_bytes) == {"key": "original", "padding": "q" * 300000}, "wrong seed input")
    # Accidental recomputation cannot satisfy the fixture's exact JSON assertion.
    live.write_text("different")
    rerun = [flow, "rerun", source, "--from-db", parent, "--task", "b", *store]
    (cwd / "hold-b").touch()
    with subprocess.Popen([*rerun, "--db", first], cwd=cwd, env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            until = time.monotonic() + 20
            while not (cwd / "b-entered").exists():
                require(process.poll() is None and time.monotonic() < until,
                        "first B did not enter its body with exact retained JSON")
                time.sleep(0.01)
            active_attempt = b_attempt(first, "dispatch")
            require(not facts(first)[3], "first B accepted before the release")

            sdk_rerun = (
                "import json, sys; from flow_sdk import local; "
                "source, parent, target, cas = sys.argv[1:]; "
                "print(json.dumps(local.rerun(source, parent, ['b'], db=target, "
                "include_downstream=True, artifact_root=cas)))"
            )
            newer = invoke("complete sibling rerun during first B",
                           [python, "-I", "-c", sdk_rerun, source, parent, second, cas])
            require(process.poll() is None and b_attempt(first, "dispatch") == active_attempt
                    and not facts(first)[3], "first B did not stay active across sibling execution")
            require(facts(parent) == parent_facts
                    and verified_bytes(parent, "a", receipts["a"], original) == old_bytes,
                    "parent input changed during overlap")
        finally:
            (cwd / "release-b").touch()
            try:
                stdout, stderr = process.communicate(timeout=120)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
                raise
    require(process.returncode == 0, f"first B did not complete after release: {stdout!r} {stderr!r}")
    older = json.loads(stdout)
    require(b_attempt(first, "accepted") == active_attempt
            and b_attempt(second, "accepted") != active_attempt, "B attempt identities were not preserved/distinct")

    target_revisions, incarnations, commits = {revision}, {identity["incarnation"]}, {receipts["b"]["commit"]}
    for db, report, dependencies, count in (
        (first, older, {"b": []}, 300000),
        (second, newer, {"b": [], "c": ["b"]}, 300001),
    ):
        selected = list(dependencies)
        deployment, target_run, target_revision, accepted = facts(db)
        lineage = report["rerun"]
        require(target_run == run and target_revision == lineage["revision"]
                and target_revision not in target_revisions and deployment["namespace"] == identity["namespace"]
                and deployment["incarnation"] not in incarnations, "rerun did not get a distinct revision and incarnation")
        target_revisions.add(target_revision)
        incarnations.add(deployment["incarnation"])
        require(lineage["parent"] == identity and lineage["parent_revision"] == revision
                and lineage["selected"] == selected and lineage["retained_objects"] == {"a": old_ref}
                and lineage["reused"] == {name: {"a": receipts["a"]} for name in selected},
                f"{db.name}: wrong exact retained receipts or references")
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            [(plan,)] = con.execute("SELECT plan FROM preview_rerun_link")
        require(
            {task["name"]: (task["predecessors"], task["retained"]) for task in json.loads(plan)["tasks"]}
            == {name: (parents, {"a": {**receipts["a"], "value": old_ref}})
                for name, parents in dependencies.items()},
            f"{db.name}: native dependency bindings differ from the exact accepted inputs",
        )
        require(set(accepted) == set(report["tasks"]) == set(selected)
                and accepted["b"]["commit"] not in commits, f"{db.name}: wrong native success receipts")
        commits.add(accepted["b"]["commit"])
        require(json.loads(verified_bytes(db, "b", accepted["b"], report)) == {"key": "original", "count": count},
                f"{db.name}: B did not return the result of consuming the accepted input")
    require(newer["tasks"]["c"]["value"] == 300001, "sibling C did not consume its own fresh B")
    require(facts(parent) == parent_facts and snapshot(parent) == before
            and verified_bytes(parent, "a", receipts["a"], original) == old_bytes,
            "overlapping executions changed the original history")
    check_effects(cwd, dict(a=1, b=3, c=2))
    print("PASS R32-P14 SQLite: sibling rerun accepted while first retained JSON consumer was in dispatch")


RECOMPUTE_SOURCE = '''"Installed selected-rerun fixture: import probe 86d71120."
from pathlib import Path
from time import monotonic, sleep
from flow_sdk.local import task

@task(output_codec={"id": "json", "max_bytes": 400000})
def a():
    with Path("a.effect").open("a") as effect:
        effect.write("a\\n")
    return {"key": Path("live").read_text(), "padding": "q" * 300000}

@task(inputs={"upstream": "a"}, output_codec="json")
def b(upstream):
    if Path("hold-b").exists():
        Path("b-entered").touch()
        until = monotonic() + 60
        while not Path("release-b").exists():
            if monotonic() >= until:
                raise TimeoutError("test failed to release the original consumer")
            sleep(0.01)
    assert upstream == {"key": "original", "padding": "q" * 300000}
    with Path("b.effect").open("a") as effect:
        effect.write("b\\n")
    return {"key": upstream["key"], "count": len(upstream["padding"])}

@task(inputs={"upstream": "b"})
def c(upstream):
    with Path("c.effect").open("a") as effect:
        effect.write("c\\n")
    return upstream["count"]

@task(inputs={"upstream": "a"})
def e(upstream):
    with Path("e.effect").open("a") as effect:
        effect.write("e\\n")
    return len(upstream["key"])
'''


class _SqliteLane:
    """Read-only native oracles and CLI addressing for a private SQLite file."""

    name, live_state = "SQLite", "dispatch"

    def __init__(self, cwd, env):
        self.cwd, self.env = cwd, env

    def database(self, label):
        return self.cwd / f"{label}.db"

    def invoke(self, label, argv, db, *, code=0, error=None):
        return command(label, argv, self.cwd, self.env, code=code, error=error)

    def popen(self, argv, db):
        return subprocess.Popen(argv, cwd=self.cwd, env=self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def address(self, db):
        return ["--db", db]

    def rerun_args(self, parent, target):
        return ["--from-db", parent, *(["--db", target] if target else [])]

    def catalog(self, db, task, attempt):
        return ["catalog", "ordinary-upstream", db, task, attempt]

    def started(self, db):
        return db.exists()

    def query(self, db, statement, *args):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            return con.execute(statement, args).fetchall()

    def facts(self, db):
        return facts(db)

    def attempts(self, db):
        return {task: (attempt, epoch, state) for task, attempt, epoch, state in self.query(
            db, "SELECT task, id, epoch, state FROM attempt")}

    def bundle(self, db, task, commit):
        [(bundle,)] = self.query(
            db, "SELECT bundle FROM accepted WHERE task = ? AND commit_id = ? AND succeeded = 1",
            task, commit)
        return bundle

    def plan(self, db):
        [(plan,)] = self.query(db, "SELECT plan FROM preview_rerun_link")
        return json.loads(plan)

    def epochs(self, db, task):
        return [epoch for (epoch,) in self.query(
            db, "SELECT epoch FROM attempt WHERE task = ? ORDER BY epoch", task)]

    def accepted_epochs(self, db):
        return dict(self.query(db, "SELECT task, epoch FROM accepted"))

    def history(self, db):
        # Every attempt and acceptance; worker registration is not task I/O.
        return (self.query(db, "SELECT task, epoch, id, state FROM attempt ORDER BY task, epoch"),
                self.query(db, "SELECT task, epoch, commit_id, digest FROM accepted ORDER BY task"))

    def snapshot(self, db):
        return snapshot(db)

    def detach(self, db):
        offline = self.cwd / "parent-offline"
        offline.mkdir()
        for path in self.cwd.glob(f"{db.name}*"):
            path.rename(offline / path.name)
        return lambda: [path.rename(self.cwd / path.name) for path in offline.iterdir()]

    def unchanged_target(self, db):
        return lambda: not list(self.cwd.glob(f"{db.name}*"))


class _PostgresLane(_SqliteLane):
    """The same oracles over dedicated databases of one private server."""

    name, live_state = "PostgreSQL", "active"

    def __init__(self, cwd, pg, prefix="recompute_overlap"):
        super().__init__(cwd, pg.env)
        self.pg, self.prefix = pg, prefix

    def database(self, label):
        db = f"{self.prefix}_{label}"
        self.pg.sql("postgres", f"CREATE DATABASE {db}")
        return db

    def invoke(self, label, argv, db, *, code=0, error=None):
        return self.pg.command(label, argv, cwd=self.cwd, env=self.pg.flow_env(db),
                               code=code, error=error)

    def popen(self, argv, db):
        return subprocess.Popen(argv, cwd=self.cwd, env=self.pg.flow_env(db),
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def address(self, db):
        return ["--postgres"]

    def rerun_args(self, parent, target):
        return ["--postgres", *(["--target-database", target] if target else [])]

    def catalog(self, db, task, attempt):
        return ["catalog", "ordinary-upstream", "--postgres", task, attempt]

    def started(self, db):
        return self.pg.sql(db, "SELECT to_regclass('flow_native_v1.attempt') IS NOT NULL").strip() == "t"

    def facts(self, db):
        return postgres_facts(self.pg, db)

    def rows(self, db, statement):
        return [json.loads(line) for line in self.pg.sql(db, statement).splitlines()]

    def attempts(self, db):
        return {task: (attempt, epoch, state) for task, attempt, epoch, state in self.rows(
            db, "SELECT json_build_array(task, id, epoch, state) FROM flow_native_v1.attempt")}

    def bundle(self, db, task, commit):
        [raw] = self.rows(db, "SELECT to_json(encode(bundle, 'hex')) FROM flow_native_v1.acceptance "
                              f"WHERE succeeded AND task = '{task}' AND commit_id = '{commit}'")
        return bytes.fromhex(raw)

    def plan(self, db):
        return json.loads(self.pg.sql(
            db, "SELECT convert_from(plan, 'UTF8') FROM flow_native_v1.preview_rerun_link").strip())

    def epochs(self, db, task):
        return [epoch for [epoch] in self.rows(
            db, "SELECT json_build_array(epoch) FROM flow_native_v1.attempt "
                f"WHERE task = '{task}' ORDER BY epoch")]

    def accepted_epochs(self, db):
        return dict(self.rows(
            db, "SELECT json_build_array(a.task, t.epoch) FROM flow_native_v1.acceptance a "
                "JOIN flow_native_v1.attempt t ON t.id = a.attempt"))

    def history(self, db):
        return (self.rows(db, "SELECT json_build_array(task, epoch, id, state) "
                              "FROM flow_native_v1.attempt ORDER BY task, epoch"),
                self.rows(db, "SELECT json_build_array(task, attempt, commit_id, outcome) "
                              "FROM flow_native_v1.acceptance ORDER BY task"))

    def snapshot(self, db):
        return self.pg.snapshot(db)

    def detach(self, db):
        self.pg.sql("postgres", f"ALTER DATABASE {db} WITH ALLOW_CONNECTIONS false")
        return lambda: self.pg.sql("postgres", f"ALTER DATABASE {db} WITH ALLOW_CONNECTIONS true")

    def unchanged_target(self, db):
        empty = self.pg.snapshot(db)
        return lambda: self.pg.snapshot(db) == empty


def producer_rerun_during_consumption(lane, flow):
    """R32-P14: recompute a producer while the original run still consumes its result."""
    cwd = lane.cwd
    cwd.mkdir()
    source, cas = cwd / "dag.py", cwd / "cas"
    parent, target, refused = (lane.database(label) for label in ("parent", "target", "refused"))
    cas.mkdir(mode=0o700)
    source.write_text(RECOMPUTE_SOURCE)
    live = cwd / "live"
    live.write_text("original")
    store = ["--artifact-root", cas]
    target_untouched = lane.unchanged_target(refused)

    def invoke(label, argv, db, *, code=0, error=None):
        stdout = lane.invoke(label, argv, db, code=code, error=error)
        require(code == 0 or not stdout, f"{label}: refusal returned a report")
        return json.loads(stdout) if code == 0 else None

    def accepted_bytes(db, name, receipt, ref):
        bundle = lane.bundle(db, name, receipt["commit"])
        require(receipt["outcome"] == "sha256:" + hashlib.sha256(bundle).hexdigest()
                and json.loads(bundle)["returned"] == {"kind": "artifact", "artifact": ref},
                f"{name}: receipt does not name the reported object")
        data = blob(cas, ref).read_bytes()
        require(ref["blob_digest"] == "sha256:" + hashlib.sha256(data).hexdigest()
                and int(ref["byte_count"]) == len(data), f"{name}: wrong CAS bytes")
        return json.loads(data), data

    def ancestry(db, task):
        argv = [flow, *lane.catalog(db, task, lane.attempts(db)[task][0])]
        return invoke(f"{task} DATA ancestry", argv, db)["ancestry"]

    # Two workers let independent consumer e accept while consumer b holds the
    # decoded original a inside its body. The parent run stays live throughout.
    (cwd / "hold-b").touch()
    launch = [flow, "run", source, *lane.address(parent), "--workers", "2", *store]
    with lane.popen(launch, parent) as process:
        try:
            until = time.monotonic() + 60
            while not ((cwd / "b-entered").exists() and lane.started(parent)
                       and set(lane.facts(parent)[3]) == {"a", "e"}):
                require(process.poll() is None and time.monotonic() < until,
                        "original b did not enter its body after a and e accepted")
                time.sleep(0.02)
            identity, run, revision, receipts = parent_facts = lane.facts(parent)
            live_b = lane.attempts(parent)["b"]
            require(live_b[1:] == (1, lane.live_state) and "c" not in lane.attempts(parent),
                    "original consumer is not live with its descendant unclaimed")
            during = invoke("inspect live original", [flow, "inspect", *lane.address(parent)], parent)
            require({name: row["status"] for name, row in during["tasks"].items()}
                    == {"a": "succeeded", "b": "pending", "c": "pending", "e": "succeeded"}
                    and during["tasks"]["e"]["value"] == len("original"), "wrong live original state")
            old_ref = during["tasks"]["a"]["object"]["artifact"]
            old_value, old_bytes = accepted_bytes(parent, "a", receipts["a"], old_ref)
            require(old_value == {"key": "original", "padding": "q" * 300000}, "wrong original a")
            # Any reuse of the old object or an unaccepted value is now observable.
            live.write_text("different")

            # Closure over the producer would reselect the consumer still in flight.
            rerun = [flow, "rerun", source, "--task", "a", *store]
            live_consumer = "selected task b has no accepted outcome or permanent failure barrier"
            invoke("refuse closure over a live consumer",
                   [*rerun, "--include-downstream", *lane.rerun_args(parent, None), "--dry-run"],
                   parent, code=2, error=live_consumer)
            invoke("refuse launch over a live consumer",
                   [*rerun, "--include-downstream", *lane.rerun_args(parent, refused)],
                   parent, code=2, error=live_consumer)
            require(target_untouched(), "refused selection created or changed a target")

            selection = [*rerun, "--task", "e"]
            dry = invoke("preview producer rerun during consumption",
                         [*selection, *lane.rerun_args(parent, None), "--dry-run"], parent)["rerun"]
            require(dry["parent"] == identity and dry["parent_revision"] == revision
                    and dry["revision"] != revision and dry["selected"] == ["a", "e"]
                    and dry["reused"] == {} and dry["recomputed"] == {"a": {**receipts["a"], "artifact": old_ref}},
                    "preview did not pin the old a as history only")
            newer = invoke("recompute a and e during original consumption",
                           [*selection, *lane.rerun_args(parent, target)], parent)
            require(newer["rerun"] == dry, "launch differs from preview")
            require(process.poll() is None and lane.attempts(parent)["b"] == live_b
                    and set(lane.facts(parent)[3]) == {"a", "e"},
                    "original consumer did not stay live across the new revision")
            require(lane.facts(parent) == parent_facts
                    and accepted_bytes(parent, "a", receipts["a"], old_ref)[1] == old_bytes,
                    "new revision changed the original a while it was consumed")
        finally:
            (cwd / "release-b").touch()
            try:
                stdout, stderr = process.communicate(timeout=120)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
                raise
    require(process.returncode == 0, f"original run failed after release: {stdout!r} {stderr!r}")
    older = json.loads(stdout)

    # The new revision accepted only its own a and its consumer saw only that a.
    deployment, target_run, target_revision, accepted = lane.facts(target)
    require(target_run == run and target_revision == dry["revision"]
            and deployment["namespace"] == identity["namespace"]
            and deployment["incarnation"] != identity["incarnation"]
            and set(accepted) == set(newer["tasks"]) == {"a", "e"}
            and accepted["a"]["commit"] != receipts["a"]["commit"], "wrong new revision receipts")
    new_ref = newer["tasks"]["a"]["object"]["artifact"]
    new_value, _ = accepted_bytes(target, "a", accepted["a"], new_ref)
    require(new_value == {"key": "different", "padding": "q" * 300000}
            and new_ref["blob_digest"] != old_ref["blob_digest"], "new revision did not recompute a")
    require(newer["tasks"]["e"]["value"] == len("different"), "new consumer did not see only the new a")
    plan = lane.plan(target)
    require({task["name"]: (task["predecessors"], task["retained"]) for task in plan["tasks"]}
            == {"a": ([], {}), "e": (["a"], {})}
            and plan["supplied_inputs"]["parent_receipts"] == {}
            and plan["recomputed"] == {"a": {**receipts["a"], "value": old_ref}},
            "native link binds the old a as an input")
    target_attempts = lane.attempts(target)
    edges = ancestry(target, "e")
    require(edges["edges"] == [dict(consumer="e", input="upstream", upstream="a", upstream_scope="target")]
            and [(node["task"], node["attempt"], node["commit"]) for node in edges["nodes"]]
            == [(name, target_attempts[name][0], accepted[name]["commit"]) for name in ("e", "a")]
            and edges["parent"]["nodes"] == [], "new consumer ancestry reaches the original a")

    # The original consumer finished from its pinned input, after the new revision.
    final_identity, final_run, final_revision, final = lane.facts(parent)
    require((final_identity, final_run, final_revision) == (identity, run, revision)
            and {name: final[name] for name in receipts} == receipts and set(final) == {"a", "b", "c", "e"},
            "original receipts changed after the new revision")
    parent_attempts = lane.attempts(parent)
    require(parent_attempts["b"][:2] == live_b[:2] and older["tasks"]["a"] == during["tasks"]["a"]
            and older["tasks"]["e"] == during["tasks"]["e"] and older["tasks"]["c"]["value"] == 300000,
            "original run did not finish its pinned consumption")
    b_value, _ = accepted_bytes(parent, "b", final["b"], older["tasks"]["b"]["object"]["artifact"])
    require(b_value == {"key": "original", "count": 300000}, "original b did not consume the original a")
    edges = ancestry(parent, "c")
    require(edges["edges"] == [dict(consumer="c", input="upstream", upstream="b"),
                               dict(consumer="b", input="upstream", upstream="a")]
            and [(node["task"], node["attempt"], node["commit"]) for node in edges["nodes"]]
            == [(name, parent_attempts[name][0], final[name]["commit"]) for name in ("c", "b", "a")],
            "original consumer ancestry does not pin the original a")
    require(accepted_bytes(parent, "a", receipts["a"], old_ref)[1] == old_bytes
            and target_untouched(), "original a bytes or refused target changed")
    check_effects(cwd, dict(a=2, b=1, c=1, e=2))
    print(f"PASS R32-P14 {lane.name}: producer recomputed in a new revision "
          "while the original consumer was live")


RETRY_SOURCE = '''"Installed selected-rerun fixture: import probe 86d71120."
from pathlib import Path
from flow_sdk.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")
    return Path(name + ".effect").read_text(encoding="utf-8").count("\\n")


@task(output_codec="json", retry={"delay_ms": 1})
def a():
    attempt = record("a")
    if attempt == 1:
        raise RetryTask()
    return {"key": Path("live").read_text(), "attempt": attempt}


@task(inputs={"upstream": "a"}, output_codec="json", retry={"delay_ms": 1, "max_retries": 2})
def b(upstream):
    attempt = record("b")
    if Path("flaky-b").exists() and attempt < int(Path("flaky-b").read_text()):
        raise RetryTask()
    return {"key": upstream["key"], "a": upstream["attempt"], "b": attempt}


@task(inputs={"upstream": "b"})
def c(upstream):
    record("c")
    return upstream["b"]
'''

RETRY_SDK = """
import json, sys
from flow_sdk import local

source, db, cas, *backend = sys.argv[1:]
postgres = backend == ["--postgres"]
try:
    report = local.resume_linked(source, None if postgres else db, postgres=postgres,
                                 artifact_root=cas, max_attempts=1)
except local.LocalRunIncomplete as incomplete:
    report = incomplete.report
print(json.dumps(report))
"""


def retried_linked_rerun(lane, flow, python, *, codec="json"):
    """R32-A: classified retries inside a linked rerun of retained objects."""
    cwd = lane.cwd
    cwd.mkdir()
    source, cas = cwd / "dag.py", cwd / "cas"
    parent, target = (lane.database(label) for label in ("parent", "target"))
    cas.mkdir(mode=0o700)
    text = RETRY_SOURCE.replace('output_codec="json"', f'output_codec="{codec}"')
    # The fixture's own trusted objects; the product never decodes to inspect.
    decode = pickle.loads if codec == "pickle" else json.loads
    source.write_text(text)
    live = cwd / "live"
    live.write_text("original")
    store = ["--artifact-root", cas]

    def invoke(label, argv, db, *, code=0):
        stdout = lane.invoke(label, argv, db, code=code)
        require(code != 2 or not stdout, f"{label}: refusal returned a report")
        return json.loads(stdout) if code != 2 else None

    # The parent producer retries once; its accepted second epoch is the
    # retained source the linked rerun must pin.
    original = invoke("parent with a retried producer",
                      [flow, "run", source, *lane.address(parent), *store], parent)
    require(original["tasks"]["c"]["value"] == 1, f"wrong parent c: {original['tasks']['c']}")
    require(lane.epochs(parent, "a") == [1, 2] and lane.accepted_epochs(parent)["a"] == 2,
            "parent did not accept the retried producer's second epoch")
    identity, run, revision, receipts = parent_facts = lane.facts(parent)
    parent_cut = lane.snapshot(parent)
    check_effects(cwd, dict(a=2, b=1, c=1))

    # The rerun retries its consumer twice inside the target; a changed live
    # input proves the retained producer is never recomputed.
    live.write_text("changed")
    (cwd / "flaky-b").write_text("4")
    rerun = [flow, "rerun", source, "--task", "b", "--include-downstream", *store]
    dry = invoke("preview retried linked rerun",
                 [*rerun, *lane.rerun_args(parent, None), "--dry-run"], parent)["rerun"]
    require(dry["parent"] == identity and dry["parent_revision"] == revision
            and dry["selected"] == ["b", "c"]
            and dry["reused"] == {"b": {"a": receipts["a"]}},
            f"preview did not pin the producer's accepted epoch: {dry}")
    bounded = invoke("bounded linked launch",
                     [*rerun, *lane.rerun_args(parent, target), "--max-attempts", "1"],
                     parent, code=1)
    require(bounded["rerun"] == dry and bounded["tasks"]["b"]["status"] != "succeeded"
            and bounded["tasks"]["c"]["status"] == "pending", f"wrong bounded launch: {bounded}")
    check_effects(cwd, dict(a=2, b=2, c=1))
    require(lane.epochs(target, "b") == [1] and not lane.accepted_epochs(target),
            "bounded launch ran more than one attempt or accepted a failure")
    plan = lane.plan(target)
    require({task["name"]: (task["retry"], task["retained"]) for task in plan["tasks"]} == {
        "b": ({"delay_ms": 1, "max_retries": 2}, {"a": {**receipts["a"], "value": plan["tasks"][0]
                                                      ["retained"]["a"]["value"]}}),
        "c": (None, {}),
    }, f"link did not pin the exact policy and retained receipt: {plan['tasks']}")
    require(lane.snapshot(parent) == parent_cut and lane.facts(parent) == parent_facts,
            "linked launch changed the parent")

    # Continue without the parent: a bounded SDK step, then completion.
    reattach = lane.detach(parent)
    try:
        resume = [flow, "resume-linked", source, *lane.address(target), *store]
        stepped = invoke("bounded SDK linked continuation",
                         [python, "-I", "-c", RETRY_SDK, source, target, cas,
                          *(["--postgres"] if lane.name == "PostgreSQL" else [])], target)
        require(stepped["rerun"] == dry and stepped["tasks"]["c"]["status"] == "pending",
                f"wrong bounded continuation: {stepped}")
        check_effects(cwd, dict(a=2, b=3, c=1))
        require(lane.epochs(target, "b") == [1, 2], "bounded continuation ran more than one attempt")
        finished = invoke("finish retried linked rerun", resume, target)
        tasks = finished["tasks"]
        require(finished["rerun"] == dry and tasks["c"]["value"] == 4
                and tasks["b"]["status"] == "succeeded", f"wrong linked completion: {finished}")
        check_effects(cwd, dict(a=2, b=4, c=2))
        b_ref = tasks["b"]["object"]["artifact"]
        require(tasks["b"]["object"]["codec"]["id"] == codec
                and decode(blob(cas, b_ref).read_bytes()) == {"key": "original", "a": 2, "b": 4},
                "retried consumer did not read the pinned producer epoch")
        require(lane.epochs(target, "b") == [1, 2, 3]
                and lane.accepted_epochs(target) == {"b": 3, "c": 1},
                "the retried attempt was not the only accepted b epoch")
        history = lane.history(target)

        # Exact replay repeats no task I/O, and the exhausted budget stays spent.
        replay = invoke("exact linked replay", resume, target)
        require(replay == finished, f"exact replay changed the report: {replay} != {finished}")
        require(lane.history(target) == history, "exact replay changed attempts or acceptance")
        check_effects(cwd, dict(a=2, b=4, c=2))
        settled = lane.snapshot(target)
        # Exact DATA ancestry is defined for first-attempt linked histories
        # only; a retried target attempt is refused rather than projected.
        c_attempt = lane.attempts(target)["c"][0]
        invoke("refuse ancestry through a retried linked attempt",
               [flow, *lane.catalog(target, "c", c_attempt)], target, code=2)
        changed = cwd / "changed.py"
        changed.write_text(text.replace('"max_retries": 2', '"max_retries": 3'))
        invoke("refuse changed retry policy",
               [flow, "resume-linked", changed, *lane.address(target), *store], target, code=2)
        changed.unlink()
        require(lane.snapshot(target) == settled, "refused drift changed the target")

        # Passive inspection reads only metadata: no source, bytes or parent.
        source.unlink()
        cas.rename(cwd / "cas-offline")
        imports = (cwd / "source-imports").read_bytes() if (cwd / "source-imports").exists() else b""
        inspected = invoke("source-free linked inspection",
                           [flow, "inspect", *lane.address(target)], target)
        require(inspected == finished, "passive inspection differs from the completion report")
        require(((cwd / "source-imports").read_bytes() if (cwd / "source-imports").exists() else b"")
                == imports and lane.snapshot(target) == settled, "inspection imported or wrote")
        (cwd / "cas-offline").rename(cas)
        source.write_text(text)
    finally:
        reattach()
    require(lane.snapshot(parent) == parent_cut and lane.facts(parent) == parent_facts,
            "linked retries changed the parent")
    print(f"PASS R32-A {lane.name} {codec}: classified retries inside a linked object rerun "
          "(bounded steps, exact replay, source-free inspection)")


def stage_source(root, native, env):
    # Same package-relative native seam as the installed SDK, with no wheel,
    # network, dependencies or PYTHONPATH inherited by any ordinary worker.
    venv = root / "venv"
    command("source venv", [sys.executable, "-I", "-m", "venv", "--without-pip", venv], root, env)
    python = venv / "bin" / "python"
    (site,) = venv.glob("lib/python*/site-packages")
    sdk = site / "flow_sdk"
    shutil.copytree(ROOT / "python/flow_sdk", sdk, ignore=shutil.ignore_patterns("__pycache__", "_bin"))
    (sdk / "_bin").mkdir()
    shutil.copy2(native, sdk / "_bin" / "flow-local")
    (site / "_rerun_import_probe.py").write_text(IMPORT_PROBE)
    (site / "_rerun_import_probe.pth").write_text("import _rerun_import_probe\n")
    flow = python.with_name("flow")
    flow.write_text(f"#!{python} -I\nfrom flow_sdk._local_cli import main\nraise SystemExit(main())\n")
    flow.chmod(0o700)
    return flow, python


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?", help="composed wheel outside this checkout")
    parser.add_argument("--source-native", type=Path, help="matching source-built flow-local instead of a wheel")
    parser.add_argument("--yaml", action="store_true", help="exercise YAML selected reruns without repair")
    parser.add_argument("--postgres", action="store_true", help="use a dedicated PostgreSQL Unix socket")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for --postgres")
    options = parser.parse_args()
    if (options.wheel is None) == (options.source_native is None):
        parser.error("provide a wheel or a source-built executable")
    package = (options.wheel or options.source_native).resolve()
    if not package.is_file() or package.is_relative_to(ROOT):
        parser.error("provide an existing file outside this checkout")
    if options.wheel and package.suffix != ".whl":
        parser.error("expected a .whl file")
    with tempfile.TemporaryDirectory(prefix="rf-linked-json-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        setup = install if options.wheel else stage_source
        if options.postgres:
            pg = Journey(root, Path(shutil.which("docker")).resolve(strict=True))
            flow, python = setup(root, package, pg.env)
            with pg.server(options.image):
                for yaml in ([True] if options.yaml else [False, True]):
                    postgres_journey(pg, flow, python, yaml=yaml)
                if not options.yaml:
                    postgres_journey(pg, flow, python, repair=True)
                    producer_rerun_during_consumption(_PostgresLane(pg.root / "recompute-overlap", pg), flow)
                    retried_linked_rerun(_PostgresLane(pg.root / "linked-retry", pg, "linked_retry"),
                                         flow, python)
        elif options.yaml:
            flow, python = setup(root, package, env)
            for name, failed in (("accepted_parent", False), ("failed_parent", True)):
                case = root / name
                case.mkdir()
                journey(case, flow, python, env, yaml=True, failed_parent=failed)
        else:
            flow, python = setup(root, package, env)
            journey(root, flow, python, env)
            blocked_input_does_not_stop_independent_work(root, flow, env)
            repaired_selection(root, flow, python, env)
            overlapping_consumers(root, flow, python, env)
            producer_rerun_during_consumption(_SqliteLane(root / "recompute-overlap", env), flow)
            retried_linked_rerun(_SqliteLane(root / "linked-retry", env), flow, python)
            retried_linked_rerun(_SqliteLane(root / "linked-retry-pickle", env), flow, python,
                                 codec="pickle")
        if not options.postgres:
            case = root / "pickle"
            case.mkdir()
            journey(case, flow, python, env, yaml=options.yaml, codec="pickle")
    backend = "PostgreSQL" if options.postgres else "SQLite"
    authoring = "YAML" if options.yaml else "Python/YAML" if options.postgres else "Python"
    repaired = " (including body repair and offline ancestry)" if options.postgres and not options.yaml else ""
    codecs = "JSON" if options.postgres else "JSON and trusted pickle"
    print(f"PASS {'installed' if options.wheel else 'source-built'} {backend} linked {authoring} {codecs} "
          f"rerun and resume{repaired}")


def blocked_input_does_not_stop_independent_work(root, flow, env):
    cwd = root / "blocked-input"
    cwd.mkdir()
    source = cwd / "dag.py"
    parent, target, cas = (cwd / name for name in ("parent.db", "target.db", "cas"))
    cas.mkdir(mode=0o700)
    source.write_text('''\
from pathlib import Path
from flow_sdk.local import task

@task(output_codec="json")
def a():
    return {"value": 42}

@task
def b():
    if Path("fail-b").exists():
        raise ValueError("fixture failure")
    return True

@task(inputs={"value": "a"}, after=["b"])
def c(value):
    return value["value"]

@task
def d():
    return 77
''', encoding="utf-8")
    storage = ["--artifact-root", cas]
    initial = json.loads(command("parent for blocked-input case", [flow, "run", source, "--db", parent, *storage], cwd, env))
    (cwd / "fail-b").touch()
    partial = json.loads(command(
        "stop after definitive B failure",
        [flow, "rerun", source, "--from-db", parent, "--db", target, "--task", "b", "--task", "d", "--include-downstream", "--max-attempts", "1", *storage],
        cwd, env, code=1,
    ))["tasks"]
    require(partial["b"]["status"] == "failed" and partial["c"] == {"status": "blocked"} and partial["d"] == {"status": "pending"}, "unexpected selected state before continuation")
    blob(cas, initial["tasks"]["a"]["object"]["artifact"]).unlink()
    final = json.loads(command(
        "resume independent D while C cannot consume A",
        [flow, "resume-linked", source, "--db", target, *storage], cwd, env, code=1,
    ))["tasks"]
    require(final["b"] == partial["b"] and final["c"] == partial["c"] and final["d"]["value"] == 77, "blocked object input stranded independent work")


if __name__ == "__main__":
    main()
