"""Check exact managed rerun, JSON repair, linked resume and linked retries on the engine.

Each plan runs on the execution engine. A linked run (`flow rerun SOURCE
--parent RUN --from TASK [--downstream]`) lives in its parent's deployment:
it binds every unchanged task with a retained, intact success to the
parent's exact receipt and re-executes the rest. Retained values above the
inline limit are verified in the artifact store before they are bound; a
lost or damaged one refuses the rerun, and inside a linked run a consumer
whose input bytes are lost waits (its report names the fault) until `flow
artifact-restore` puts them back. `flow resume --run-id` continues a linked
run with its exact plan, and `flow catalog upstream` reads its DATA
ancestry offline.
"""

import argparse
import hashlib
import json
import os
import pickle
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, require
from ordinary_repair import replace_once
from ordinary_rerun import EngineStore, IMPORT_PROBE, PARENT, check_effects, install
from postgres_preview import Journey

B_RETURN = ('    return {"key": upstream["key"], "count": len(upstream["padding"]), '
            '"padding": upstream["padding"]}\n')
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
''' + B_RETURN + '''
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

operation, source, cas, yaml, run, backend, *flags = sys.argv[1:]
postgres = backend == "--postgres"
db = None if postgres else backend
trust = "--trust-codecs" in flags
if operation == "inspect":
    report = local.inspect_run(run, db, postgres=postgres)
elif operation == "dry":
    report = local.rerun(source, tasks=["b"], db=db, postgres=postgres, parent="parent",
                         include_downstream=True, dry_run=True, artifact_root=cas,
                         yaml=yaml or None, trust_codecs=trust)
else:
    report = local.resume(source, db, postgres=postgres, artifact_root=cas, yaml=yaml or None,
                          run_id=run, trust_codecs=trust)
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

operation, edit, db, cas = sys.argv[1:]
if operation == "dry":
    result = local.rerun(edit, tasks=["B"], db=db, parent="parent", include_downstream=True,
                         dry_run=True, artifact_root=cas)
else:
    result = local.resume(edit, db, run_id="target", artifact_root=cas)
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


def blob(cas, output):
    """The content address of one external output value in a local store."""
    require(output["representation"] == "external" and output["store"].startswith("local-"),
            "not a value in the local artifact store")
    digest = output["digest"].removeprefix("sha256:")
    return cas / "sha256" / digest[:2] / digest[2:]


def external(report, task, slot="return"):
    output = report["tasks"][task]["outputs"][slot]
    require(output["representation"] == "external", f"{task}: value is not a stored object")
    return output


def stored(cas, output):
    data = blob(cas, output).read_bytes()
    require("sha256:" + hashlib.sha256(data).hexdigest() == output["digest"]
            and len(data) == output["size"], "stored bytes do not match their reference")
    return data


def encoded(row, value):
    """An inline JSON-codec value (reported by digest, not by value) is
    exactly the canonical encoding of `value`."""
    output = row["outputs"]["return"]
    data = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    return (output["representation"] == "inline" and output["size"] == len(data)
            and output["digest"] == "sha256:" + hashlib.sha256(data).hexdigest())


def corrupt(path, original):
    path.chmod(0o600)
    path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    path.chmod(0o400)


class Lane:
    """One engine deployment (SQLite file or PostgreSQL database) and its oracles."""

    def __init__(self, cwd, env, pg=None, name="linked"):
        cwd.mkdir(parents=True, exist_ok=True)
        self.cwd, self.pg = cwd, pg
        self.store = EngineStore(cwd, env, postgres=pg, name=name, path=cwd / "deployment.db")
        self.storage, self.env = self.store.storage, self.store.env
        self.name = "PostgreSQL" if pg else "SQLite"
        self.backend = "--postgres" if pg else str(self.store.db)

    def invoke(self, label, argv, *, code=0, error=None):
        stdout = self.store.invoke(label, argv, code=code, error=error)
        if code == 2:
            require(not stdout, f"{label}: refusal returned a report")
            return None
        return json.loads(stdout)

    def popen(self, argv):
        return subprocess.Popen(argv, cwd=self.cwd, env=self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def facts(self, run):
        return self.store.facts(run)

    def snapshot(self):
        return self.store.snapshot()

    def started(self, run):
        if self.pg:
            if self.pg.sql(self.store.db,
                           "SELECT to_regclass('flow_native_v2.run') IS NOT NULL").strip() != "t":
                return False
        elif not self.store.db.exists():
            return False
        return bool(self.store.rows("run", "run", "run = ?", run))

    def attempts(self, run, task=None):
        """(id, epoch, state, status) of each attempt, by task and epoch."""
        rows = self.store.rows("task, id, epoch, state, status", "attempt", "run = ?", run)
        found = {}
        for name, attempt, epoch, state, status in sorted(rows, key=lambda row: (row[0], row[2])):
            found.setdefault(name, []).append((attempt, epoch, state, status))
        return found if task is None else found.get(task, [])

    def accepted(self, run):
        """The accepted success of each task: (attempt, epoch, commit)."""
        return {
            name: (attempt, epoch, commit)
            for name, attempt, epoch, commit in self.store.rows(
                "task, id, epoch, commit_id", "attempt", "run = ? AND status = 'succeeded'", run)
        }

    def history(self, run):
        return sorted(self.store.rows("task, epoch, id, state, status, commit_id", "attempt",
                                      "run = ?", run))

    def catalog(self, task, attempt):
        return ["catalog", "upstream", *(["--postgres"] if self.pg else [self.store.db]),
                task, attempt]


def actions(reply):
    return {row["task"]: (row["action"], row["reason"]) for row in reply["decision"]["tasks"]}


def check_ancestry(reply, identity, root, nodes, edges):
    """`nodes` lists (task, attempt, commit, bound_from, control_only)."""
    ancestry = reply["ancestry"]
    require(reply["route"] == "engine" and reply["scope"] == "ORDINARY_ACCEPTED_TASK_DATA"
            and ancestry["deployment"] == identity and ancestry["root"] == root,
            f"ancestry lost the exact root: {reply}")
    require(ancestry["edges"] == [
        dict(consumer=consumer, input=name, upstream=upstream, upstream_slot="return")
        for consumer, name, upstream in edges
    ], f"wrong DATA edges: {ancestry['edges']}")
    actual = [(node["task"], node["attempt"], node["commit"], node.get("bound_from"),
               node["control_only"]) for node in ancestry["nodes"]]
    require(actual == nodes, f"ancestry did not use the exact receipts: {actual}")


def journey(lane, flow, python, *, yaml=False, failed_parent=False, codec="json", repair=False):
    """A linked rerun of B and its dependants; resume it with its own B."""
    root = lane.cwd
    source, cas = root / "tasks.py", root / "cas"
    text = SOURCE + D
    manifest_text = MANIFEST
    if codec == "pickle":
        text = text.replace('"json"', '"pickle"')
        manifest_text = manifest_text.replace("id: json", "id: pickle").replace(
            "output_codec: json", "output_codec: pickle",
        )
        text = replace_once(
            text,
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
        text = replace_once(text, '"padding": upstream["padding"]}',
                            '"padding": upstream["padding"], "token": upstream["token"]}')
        text = text.replace('    return upstream["count"]',
                            '    assert upstream["token"].label == "trusted"\n    return upstream["count"]')
        (site,) = python.parent.parent.glob("lib/python*/site-packages")
        model = site / "_linked_pickle_fixture.py"
        model.write_text('class Token:\n    label = "trusted"\n', encoding="utf-8")
    edit = root / "fixed.py"
    if repair:
        # The original B fails; the edited source repairs its body and its
        # declaration, and is the linked run's plan.
        fixed = text.replace('output_codec="json"', 'output_codec={"id": "json", "max_bytes": 400000}')
        text = replace_once(fixed, B_RETURN, '    raise ValueError("original B fails")\n')
        edit.write_text(fixed)
    manifest = source.with_suffix(".yaml") if yaml else None
    if manifest:
        text = "".join(line for line in text.splitlines(keepends=True)
                       if not line.startswith(("@task", "from flow_sdk.local import task")))
        manifest.write_text(manifest_text)
    if failed_parent:
        text = replace_once(text, B_RETURN,
                            '    if Path("fail-b").exists():\n        raise RuntimeError("fixture failure")\n'
                            + B_RETURN)
        (root / "fail-b").touch()
    source.write_text(text)
    authoring = [source, "--yaml", manifest] if manifest else [source]
    plan = [edit] if repair else authoring
    live, imports = root / "live", root / "source-imports"
    live.write_text("original")
    cas.mkdir(mode=0o700)
    trust = ["--trust-codecs"] if codec == "pickle" else []
    artifact_args = ["--artifact-root", cas]
    invoke = lane.invoke

    def inspect(run):
        return invoke(f"inspect {run}", [flow, "inspect", *lane.storage, "--run-id", run])

    original = invoke("run parent", [flow, "run", *authoring, *lane.storage, *artifact_args, *trust,
                                     "--run-id", PARENT], code=int(failed_parent or repair))
    tasks = original["tasks"]
    require(tasks["d"]["value"] is False, "independent D did not progress")
    if failed_parent or repair:
        if failed_parent:
            (root / "fail-b").unlink()
        require(tasks["b"]["state"] == "failed" and tasks["c"]["state"] == "upstream_failed",
                f"parent did not retain B's failure: {tasks}")
    else:
        require(tasks["c"]["value"] == 300000, "unexpected parent C outcome")
    a_out = external(original, "a")
    require(a_out["size"] > 300_000, "A used only a small value")
    a_blob = blob(cas, a_out)
    a_bytes = stored(cas, a_out)
    if codec == "json":
        require(json.loads(a_bytes) == {"key": "original", "padding": "q" * 300000},
                "parent did not retain the original A bytes")
    parent_facts = lane.facts(PARENT)
    identity, revision, receipts, _ = parent_facts
    require(set(receipts) == ({"a", "d"} if failed_parent or repair else {"a", "b", "c", "d"}),
            "unexpected parent receipts")
    a_attempt = lane.accepted(PARENT)["a"][0]

    def parent_unchanged(message):
        require(lane.facts(PARENT) == parent_facts and inspect(PARENT) == original, message)

    cut = lane.snapshot()
    probe = imports.read_bytes()
    live.write_text("changed")
    rerun = [flow, "rerun", *plan, *lane.storage, "--parent", PARENT, "--from", "b",
             "--downstream", *artifact_args, *trust]
    sdk = [python, "-I", "-c", SDK]
    sdk_args = [plan[0], cas, manifest or "", "target", lane.backend, *trust]
    expected = {"a": ("bind", "reused"), "b": ("run", "selected"), "c": ("run", "downstream"),
                "d": ("bind", "reused")}

    def decide(label, argv=rerun):
        reply = invoke(label, [*argv, "--dry-run"])
        require(reply["route"] == "engine" and reply["dry_run"] is True
                and reply["decision"]["parent"] == PARENT
                and reply["decision"]["parent_revision"] == revision, f"{label}: wrong parent")
        return reply

    dry = decide("dry run")
    require(actions(dry) == expected, f"wrong linked decision: {actions(dry)}")
    for row in dry["decision"]["tasks"]:
        if row["action"] == "bind":
            require(row["source_run"] == PARENT and row["commit"] == receipts[row["task"]]["commit"],
                    f"{row['task']}: not bound to the exact parent receipt")
    require(invoke("SDK dry run", [*sdk, "dry", *sdk_args]) == dry, "SDK lost the decision")

    # An edited declaration or body is detected, not refused: the changed
    # task re-executes and is never bound to a result under the old contract.
    def drift(label, path, old, new, changed):
        original_bytes = path.read_text()
        path.write_text(original_bytes.replace(old, new, 1))
        try:
            found = actions(decide(label))
            require(found == {**expected, **{task: ("run", "changed") for task in changed}},
                    f"{label}: {found}")
        finally:
            path.write_text(original_bytes)

    declared = edit if repair else manifest or source
    drift("changed codec declaration", declared, "400000", "400001", ["a"])
    if manifest:
        # A comment is not part of the lowered plan: nothing changes.
        drift("commented YAML bytes", manifest, "producers:", "# changed\nproducers:", [])
    drift("changed Python body of A", plan[0], '"q" * 300000', '"q" * 300001', ["a"])
    drift("changed body of independent D", plan[0], "return False", "return True", ["d"])
    if codec == "pickle":
        if manifest:
            drift("different retained decoder", manifest, "id: pickle", "id: json", ["a"])
        else:
            drift("different retained decoder", source, '"id": "pickle"', '"id": "json"', ["a"])
        invoke("pickle needs an explicit trust",
               [*(arg for arg in rerun if arg != "--trust-codecs"), "--dry-run"], code=2,
               error="TRUST_POLICY_FORBIDS_CODEC")

    # A lost or damaged retained value refuses the rerun before anything runs.
    corrupt(a_blob, a_bytes)
    for label, mode in (("dry run", ["--dry-run"]), ("launch", ["--run-id", "refused"])):
        invoke(f"{label} refuses corrupt inherited object", [*rerun, *mode], code=2,
               error="RERUN_MISSING_PREREQUISITE")
    a_blob.unlink()
    backup = root / "a.backup"
    backup.write_bytes(a_bytes)
    for label, mode in (("dry run", ["--dry-run"]), ("launch", ["--run-id", "refused"])):
        invoke(f"{label} refuses missing inherited object", [*rerun, *mode], code=2,
               error="RERUN_MISSING_PREREQUISITE")
    require(lane.snapshot() == cut, "refusal wrote to the deployment")
    require(imports.read_bytes() == probe, "preflight imported task code")
    effects = dict(a=1, b=1, d=1)
    if not (failed_parent or repair):
        effects["c"] = 1
    check_effects(root, effects)
    ack = invoke("restore inherited object",
                 [flow, "artifact-restore", "a", backup, *lane.storage, *artifact_args,
                  "--run-id", PARENT])
    require(ack["found"] == "missing" and ack["output"] == a_out and a_blob.read_bytes() == a_bytes,
            f"artifact restore did not put back the exact A bytes: {ack}")
    require(lane.snapshot() == cut, "artifact restore wrote to the deployment")

    if codec == "pickle":
        require(a_bytes.startswith(b"\x80\x05"), "retained object is not protocol-5 pickle")
        unavailable = model.with_suffix(".hidden")
        model.rename(unavailable)
        try:
            refused = invoke("unavailable pickle class",
                             [*rerun, "--run-id", "missing-decoder"], code=1)["report"]
            b = refused["tasks"]["b"]
            require(b["state"] == "failed" and "value" not in b
                    and refused["tasks"]["c"]["state"] == "upstream_failed",
                    f"wrong decoder refusal: {refused['tasks']}")
            require("b" not in lane.accepted("missing-decoder")
                    and [row[3] for row in lane.attempts("missing-decoder", "b")] == ["failed"],
                    "decoder failure did not record one failed attempt without success")
        finally:
            unavailable.rename(model)
        check_effects(root, effects)
        parent_unchanged("decoder failure changed the parent")
        probe = imports.read_bytes()

    # Submit the linked run, then accept just B.
    submitted = invoke("submit linked run", [*rerun, "--run-id", "target", "--slots", "0"])
    require(submitted["dry_run"] is False and submitted["decision"] == dry["decision"],
            "the launched decision differs from the preview")
    partial = invoke("accept just B in the linked run",
                     [flow, "resume", *plan, *lane.storage, *artifact_args, *trust,
                      "--run-id", "target", "--max-attempts", "1"], code=1)
    require(partial["state"] == "active" and partial["tasks"]["b"]["state"] == "succeeded"
            and partial["tasks"]["c"]["state"] == "ready" and partial["tasks"]["c"]["attempts"] == 0,
            f"wrong partial linked run: {partial['tasks']}")
    for task in ("a", "d"):
        bound = {key: partial["tasks"][task].get(key) for key in ("state", "outputs", "value")}
        require(bound == {key: original["tasks"][task].get(key)
                          for key in ("state", "outputs", "value")},
                f"bound {task} changed: {partial['tasks'][task]}")
    target_identity, target_revision, b_receipt, bindings = lane.facts("target")
    # The plan revision is the plan's: an unchanged source keeps the parent's.
    require(target_identity == identity and (target_revision != revision) == repair
            and set(b_receipt) == {"b"} and b_receipt["b"] != receipts.get("b")
            and bindings == {task: {"source_run": PARENT, "commit": receipts[task]["commit"]}
                             for task in ("a", "d")},
            f"the linked run did not accept exactly B and bind A and D: {lane.facts('target')}")
    if repair:
        require(lane.accepted("target")["b"][0] != lane.attempts(PARENT, "b")[0][0],
                "target B reused the failed attempt")
    parent_unchanged("rerun changed the parent run")
    effects["b"] += 1
    check_effects(root, effects)

    a_blob.unlink()  # Only C's control-only dependency on A remains.
    b_out = external(partial, "b")
    b_blob = blob(cas, b_out)
    b_bytes = stored(cas, b_out)
    if codec == "json":
        require(json.loads(b_bytes) == {"key": "original", "count": 300000, "padding": "q" * 300000},
                "B used fresh A or old B")
    before, probe = lane.snapshot(), imports.read_bytes()
    resume = [flow, "resume", *plan, *lane.storage, *artifact_args, *trust, "--run-id", "target"]
    mismatch = "ENGINE_RESUME_MISMATCH"

    def refuse_resume(label, path, old, new):
        original_bytes = path.read_text()
        path.write_text(original_bytes.replace(old, new, 1))
        try:
            invoke(label, resume, code=2, error=mismatch)
        finally:
            path.write_text(original_bytes)

    refuse_resume("refuse changed codec declaration", declared, "400000", "400001")
    if manifest:
        refuse_resume("refuse changed exact YAML bytes", manifest, "producers:", "# x\nproducers:")
        refuse_resume("refuse changed control declaration", manifest, "after: [a]", "after: []")
    else:
        refuse_resume("refuse changed control declaration", plan[0], 'after=["a"]', "after=[]")
    refuse_resume("refuse changed Python body", plan[0], '"q" * 300000', '"q" * 300001')
    if repair:
        invoke("refuse the original source for the repaired run",
               [flow, "resume", source, *lane.storage, *artifact_args, "--run-id", "target"],
               code=2, error=mismatch)
    if not lane.pg:
        invoke("older linked resume form names flow resume",
               [flow, "resume-linked", *plan, *lane.storage, *artifact_args], code=2,
               error="ENGINE_RESUME_FORM")
    require(lane.snapshot() == before and imports.read_bytes() == probe,
            "refused continuation wrote or imported task code")

    # A lost or damaged target-local input: C waits, names the fault and
    # never enters its body, until the exact bytes are restored.
    # The consumer's open report names the first fault seen; it stays open
    # (and C waits) while the bytes are missing again.
    b_backup = root / "b.backup"
    b_backup.write_bytes(b_bytes)
    for fault in ("corrupt", "missing"):
        if fault == "corrupt":
            corrupt(b_blob, b_bytes)
        else:
            b_blob.unlink()
        blocked = invoke(f"C waits for {fault} B bytes", resume, code=1)
        c = blocked["tasks"]["c"]
        require(blocked["state"] == "blocked" and c["state"] == "ready"
                and c["failure_class"] == "input_unavailable"
                and [(item["fault"], item["slot"], item["commit"]) for item in c["input_unavailable"]]
                == [("corrupt", "return", b_receipt["b"]["commit"])],
                f"{fault} B bytes were not reported: {c}")
        check_effects(root, effects)
        ack = invoke(f"restore {fault} B bytes",
                     [flow, "artifact-restore", "b", b_backup, *lane.storage, *artifact_args,
                      "--run-id", "target"])
        require(ack["found"] == fault and ack["output"] == b_out and b_blob.read_bytes() == b_bytes,
                f"artifact restore did not put back the exact B bytes: {ack}")
    require(lane.facts("target")[2] == b_receipt, "a waiting consumer changed B's receipt")
    latest = inspect("target")

    # Passive metadata needs no source, store or decoder.
    source.unlink()
    if manifest:
        manifest.unlink()
    plan_bytes = edit.read_bytes() if repair else None
    if repair:
        edit.unlink()
    cas.rename(root / "cas-offline")
    if codec == "pickle":
        model.rename(unavailable)
    try:
        settled = lane.snapshot()
        require(inspect("target") == latest, "passive metadata needs source or store")
        require(invoke("passive SDK metadata", [*sdk, "inspect", *sdk_args]) == latest,
                "SDK metadata differs")
        require(lane.snapshot() == settled, "inspection modified the deployment")
    finally:
        if codec == "pickle":
            unavailable.rename(model)
    (root / "cas-offline").rename(cas)
    source.write_text(text)
    if manifest:
        manifest.write_text(manifest_text)
    if repair:
        edit.write_bytes(plan_bytes)

    finished = invoke("resume C with its own B", [*sdk, "resume", *sdk_args])
    require(finished["tasks"]["b"] == partial["tasks"]["b"]
            and finished["tasks"]["c"]["state"] == "succeeded"
            and finished["tasks"]["c"]["value"] == 300000, f"C did not use B: {finished['tasks']}")
    require(lane.facts("target")[2].keys() == {"b", "c"}
            and lane.facts("target")[2]["b"] == b_receipt["b"], "continuation replaced B's receipt")
    effects["c"] = effects.get("c", 0) + 1
    check_effects(root, effects)
    parent_unchanged("continuation changed the parent run")
    settled = lane.snapshot()
    require(invoke("older recovery status", [flow, "recovery-status", *lane.storage])
            == invoke("restore status", [flow, "restore", "status", *lane.storage]),
            "the older recovery verb did not run the engine restore status")
    invoke("an active deployment is not a restore cut",
           [flow, "restore", "validate", *lane.storage, "--expect-incarnation",
            identity["incarnation"], *artifact_args], code=2, error="RESTORE_ACTIVE")
    require(lane.snapshot() == settled, "refused restore changed the deployment")

    if manifest or lane.pg:
        # Offline DATA ancestry: no source, store or running work.
        probe = imports.read_bytes()
        source.unlink()
        if manifest:
            manifest.unlink()
        if repair:
            edit.unlink()
        cas.rename(root / "cas-offline")
        accepted = lane.accepted("target")
        selector = [flow, *lane.catalog("c", accepted["c"][0])]
        reply = invoke("offline linked DATA ancestry", selector)
        check_ancestry(
            reply, identity, dict(run="target", revision=target_revision, task="c"),
            [("a", a_attempt, receipts["a"]["commit"], PARENT, []),
             ("b", accepted["b"][0], accepted["b"][2], None, []),
             ("c", accepted["c"][0], accepted["c"][2], None, ["a"])],
            [("b", "upstream", "a"), ("c", "upstream", "b")],
        )
        # Another task's attempt is not a root for C (the parent's C attempt
        # is: it roots the parent run's own ancestry).
        for attempt in (lane.attempts(PARENT, "b")[0][0], accepted["b"][0]):
            invoke("refuse crossed selector", [flow, *lane.catalog("c", attempt)], code=2,
                   error="ORDINARY_ANCESTRY_UNAVAILABLE")
        require(invoke("repeat offline DATA ancestry", selector) == reply
                and lane.snapshot() == settled and imports.read_bytes() == probe,
                "offline ancestry changed the deployment or ran source")
    parent_unchanged("linked work changed the parent run")


def repaired_selection(lane, flow, python):
    root = lane.cwd
    source, edit, cas = root / "dag.py", root / "fixed.py", root / "cas"
    original_source = (FIXTURES / "linked_json_repair.py").read_bytes()
    repaired = replace_once(original_source, b'    raise ValueError("original B fails")\n', REPAIR_BODY)
    source.write_bytes(original_source)
    edit.write_bytes(repaired)
    live = root / "live"
    live.write_text("original")
    cas.mkdir(mode=0o700)
    imports = root / "source-imports"
    invoke = lane.invoke
    storage = ["--artifact-root", cas]

    def inspect(run):
        return invoke(f"inspect {run}", [flow, "inspect", *lane.storage, "--run-id", run])

    original = invoke("original B fails",
                      [flow, "run", source, *lane.storage, *storage, "--run-id", PARENT], code=1)
    tasks = original["tasks"]
    require({name: row["state"] for name, row in tasks.items()} == {
        "A": "succeeded", "B": "failed", "C": "upstream_failed", "D": "succeeded"
    } and tasks["D"]["value"] == -9, "wrong original state")
    a_out = external(original, "A")
    a_blob = blob(cas, a_out)
    a_bytes = stored(cas, a_out)
    require(json.loads(a_bytes) == {"key": "original", "padding": "q" * 300000},
            "original value is not the accepted object")
    parent_facts = lane.facts(PARENT)
    identity, revision, receipts, _ = parent_facts
    require(set(receipts) == {"A", "D"}, "wrong original success receipts")
    before = lane.snapshot()
    initial_imports = imports.read_bytes()
    require(initial_imports, "audit probe missed original task execution")
    live.write_text("new and different")

    rerun = [flow, "rerun", edit, *lane.storage, "--parent", PARENT, "--from", "B",
             "--downstream", *storage]
    sdk = [python, "-I", "-c", REPAIR_SDK]
    expected = {"A": ("bind", "reused"), "B": ("run", "selected"), "C": ("run", "downstream"),
                "D": ("bind", "reused")}
    dry = invoke("CLI repair preview", [*rerun, "--dry-run"])
    require(invoke("SDK repair preview", [*sdk, "dry", edit, lane.store.db, cas]) == dry,
            "CLI and SDK preview disagree")
    require(actions(dry) == expected and dry["decision"]["parent_revision"] == revision,
            f"wrong linked selection: {actions(dry)}")
    require(next(row for row in dry["decision"]["tasks"] if row["task"] == "A")["commit"]
            == receipts["A"]["commit"], "repair lost the exact A binding")

    # A repair that also changes A's codec contract re-executes A.
    edit.write_bytes(replace_once(repaired, b"400000", b"400001"))
    require(actions(invoke("repair changes A's codec contract", [*rerun, "--dry-run"]))
            == {**expected, "A": ("run", "changed")}, "a changed A contract was bound")
    edit.write_bytes(replace_once(repaired, b'"id": "json"', b'"id": "pickle"'))
    invoke("a pickle contract needs an explicit trust", [*rerun, "--dry-run"], code=2,
           error="TRUST_POLICY_FORBIDS_CODEC")
    edit.write_bytes(repaired)
    corrupt(a_blob, a_bytes)
    invoke("refuse same-length corrupt A", [*rerun, "--run-id", "refused"], code=2,
           error="RERUN_MISSING_PREREQUISITE")
    a_blob.unlink()
    invoke("refuse missing A", [*rerun, "--run-id", "refused"], code=2,
           error="RERUN_MISSING_PREREQUISITE")
    require(imports.read_bytes() == initial_imports, "planning or refusal imported DAG source")
    require(lane.snapshot() == before, "planning or refusal wrote to the deployment")
    check_effects(root, dict(A=1, B=1, D=1))
    a_blob.write_bytes(a_bytes)
    a_blob.chmod(0o400)

    # The repaired B reaches its body only after decoding the retained object.
    # Before allowing it to accept, reread the original run and re-verify the
    # old A bytes through the same read-only selection interface.
    invoke("submit repaired run", [*rerun, "--run-id", "target", "--slots", "0"])
    (root / "hold").touch()
    step = [flow, "resume", edit, *lane.storage, *storage, "--run-id", "target",
            "--max-attempts", "1"]
    with lane.popen(step) as process:
        try:
            until = time.monotonic() + 20
            while (root / "B.effect").read_text() != "B\nB\n":
                require(process.poll() is None and time.monotonic() < until,
                        "repaired B failed to reach its body")
                time.sleep(0.01)
            require(inspect(PARENT) == original, "original changed during the new run")
            require(invoke("verify old A while new B runs", [*rerun, "--dry-run"]) == dry
                    and a_blob.read_bytes() == a_bytes, "old A changed during the new run")
        finally:
            (root / "release").touch()
            try:
                stdout, stderr = process.communicate(timeout=120)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
                raise
    require(process.returncode == 1, f"expected a ready C after repair: {stderr!r}")
    partial = json.loads(stdout)
    require(partial["tasks"]["B"]["state"] == "succeeded"
            and partial["tasks"]["C"]["state"] == "ready", f"wrong partial run: {partial['tasks']}")
    check_effects(root, dict(A=1, B=2, D=1))
    target_identity, target_revision, partial_receipts, _ = lane.facts("target")
    require(target_identity == identity and target_revision != revision
            and set(partial_receipts) == {"B"}, "wrong linked revision or partial receipts")

    target_before = lane.snapshot()
    before_resume = imports.read_bytes()
    resume = [flow, "resume", edit, *lane.storage, *storage, "--run-id", "target"]
    edit.write_bytes(repaired + b"\n")
    invoke("refuse drift from the run's exact plan", resume, code=2, error="ENGINE_RESUME_MISMATCH")
    edit.write_bytes(repaired)
    invoke("refuse the unrepaired source", [flow, "resume", source, *lane.storage, *storage,
                                            "--run-id", "target"],
           code=2, error="ENGINE_RESUME_MISMATCH")
    require(lane.snapshot() == target_before and imports.read_bytes() == before_resume,
            "refused continuation changed the deployment or imported DAG source")
    check_effects(root, dict(A=1, B=2, D=1))
    finished = invoke("SDK resumes C", [*sdk, "resume", edit, lane.store.db, cas])
    require(finished["tasks"]["B"] == partial["tasks"]["B"]
            and finished["tasks"]["C"]["value"] == 300000, "continuation changed B or failed C")
    require(lane.facts("target")[2]["B"] == partial_receipts["B"], "continuation replaced B's receipt")
    source.unlink()
    edit.unlink()
    for run, report in ((PARENT, original), ("target", finished)):
        require(inspect(run) == report, "history is no longer passively readable")
    require(lane.facts(PARENT) == parent_facts and a_blob.read_bytes() == a_bytes,
            "original receipts or bytes changed")

    a_attempt = lane.accepted(PARENT)["A"][0]
    old_b_attempt = lane.attempts(PARENT, "B")[0][0]
    accepted = lane.accepted("target")
    cas.rename(root / "cas-offline")
    settled = lane.snapshot()
    reply = invoke("offline repaired DATA ancestry", [flow, *lane.catalog("C", accepted["C"][0])])
    check_ancestry(
        reply, identity, dict(run="target", revision=target_revision, task="C"),
        [("A", a_attempt, receipts["A"]["commit"], PARENT, []),
         ("B", accepted["B"][0], accepted["B"][2], None, []),
         ("C", accepted["C"][0], accepted["C"][2], None, [])],
        [("B", "a", "A"), ("C", "b", "B")],
    )
    for task, attempt in (("B", old_b_attempt), ("C", accepted["B"][0])):
        invoke("refuse crossed ancestry", [flow, *lane.catalog(task, attempt)], code=2,
               error="ORDINARY_ANCESTRY_UNAVAILABLE")
    require(lane.snapshot() == settled, "offline ancestry changed the deployment")
    check_effects(root, dict(A=1, B=2, C=1, D=1))


def overlapping_consumers(lane, flow, python):
    """R32-P14: start a sibling linked run while a retained-input body is live."""
    cwd = lane.cwd
    source, cas = cwd / "dag.py", cwd / "cas"
    cas.mkdir(mode=0o700)
    exact = replace_once(SOURCE.encode(), b"from pathlib import Path\n",
                         b"from pathlib import Path\nfrom time import monotonic, sleep\n")
    marker = b'    with Path("b.effect").open("a") as effect:\n'
    exact = replace_once(exact, marker, OVERLAP_GATE + marker)
    exact = replace_once(exact, B_RETURN.encode(),
                         b'    return {"key": upstream["key"], "count": count}\n')
    source.write_bytes(exact)
    invoke = lane.invoke

    def b_attempt(run, state):
        [(attempt, epoch, actual, _)] = lane.attempts(run, "b")
        require(epoch == 1 and actual == state, f"{run}: unexpected B attempt {epoch}/{actual}")
        return attempt

    live = cwd / "live"
    live.write_text("original")
    store = ["--artifact-root", cas]
    original = invoke("seed successful overlap parent",
                      [flow, "run", source, *lane.storage, *store, "--run-id", PARENT])
    parent_facts = lane.facts(PARENT)
    identity, revision, receipts, _ = parent_facts
    a_out = external(original, "a")
    old_bytes = stored(cas, a_out)
    require(json.loads(old_bytes) == {"key": "original", "padding": "q" * 300000}, "wrong seed input")
    # Accidental recomputation cannot satisfy the fixture's exact JSON assertion.
    live.write_text("different")
    rerun = [flow, "rerun", source, *lane.storage, "--parent", PARENT, "--from", "b", *store]
    (cwd / "hold-b").touch()
    with lane.popen([*rerun, "--run-id", "first"]) as process:
        try:
            until = time.monotonic() + 20
            while not (cwd / "b-entered").exists():
                require(process.poll() is None and time.monotonic() < until,
                        "first B did not enter its body with exact retained JSON")
                time.sleep(0.01)
            active_attempt = b_attempt("first", "running")
            require(not lane.accepted("first"), "first B accepted before the release")
            sdk_rerun = (
                "import json, sys; from flow_sdk import local; "
                "source, db, cas = sys.argv[1:]; "
                "print(json.dumps(local.rerun(source, tasks=['b'], db=db, parent='parent', "
                "run_id='second', include_downstream=True, artifact_root=cas)))"
            )
            newer = invoke("complete sibling rerun during first B",
                           [python, "-I", "-c", sdk_rerun, source, lane.store.db, cas])
            require(process.poll() is None and b_attempt("first", "running") == active_attempt
                    and not lane.accepted("first"), "first B did not stay active across the sibling")
            require(lane.facts(PARENT) == parent_facts and stored(cas, a_out) == old_bytes,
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
    require(b_attempt("first", "succeeded") == active_attempt
            and b_attempt("second", "succeeded") != active_attempt,
            "B attempt identities were not preserved or distinct")

    revisions, commits = {revision}, {receipts["b"]["commit"]}
    for run, reply, decided, count in (
        ("first", older, {"b": ("run", "selected"), "c": ("skip", "not_selected")}, 300000),
        ("second", newer, {"b": ("run", "selected"), "c": ("run", "downstream")}, 300001),
    ):
        require(actions(reply) == {"a": ("bind", "reused"), **decided},
                f"{run}: wrong linked decision {actions(reply)}")
        linked_identity, linked_revision, accepted, bindings = lane.facts(run)
        require(linked_identity == identity and reply["report"]["revision"] == linked_revision
                and bindings == {"a": {"source_run": PARENT, "commit": receipts["a"]["commit"]}},
                f"{run}: not bound to the parent's exact receipts")
        revisions.add(linked_revision)
        ran = {task for task, (action, _) in decided.items() if action == "run"}
        require(set(accepted) == ran and accepted["b"]["commit"] not in commits,
                f"{run}: wrong success receipts")
        commits.add(accepted["b"]["commit"])
        require(encoded(reply["report"]["tasks"]["b"], {"key": "original", "count": count}),
                f"{run}: B did not return the result of consuming the accepted input")
    require(newer["report"]["tasks"]["c"]["value"] == 300001,
            "sibling C did not consume its own fresh B")
    require(older["report"]["tasks"]["c"]["state"] == "skipped", "first run ran an unselected C")
    require(lane.facts(PARENT) == parent_facts and stored(cas, a_out) == old_bytes,
            "overlapping executions changed the original history")
    check_effects(cwd, dict(a=1, b=3, c=2))
    print("PASS R32-P14 SQLite: sibling linked run accepted while the first retained JSON "
          "consumer was running")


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


def producer_rerun_during_consumption(lane, flow):
    """R32-P14: recompute a producer while the original run still consumes its result."""
    cwd = lane.cwd
    source, cas = cwd / "dag.py", cwd / "cas"
    cas.mkdir(mode=0o700)
    source.write_text(RECOMPUTE_SOURCE)
    live = cwd / "live"
    live.write_text("original")
    store = ["--artifact-root", cas]
    invoke = lane.invoke

    def ancestry(run, task):
        return invoke(f"{task} DATA ancestry",
                      [flow, *lane.catalog(task, lane.accepted(run)[task][0])])["ancestry"]

    # Two workers let independent consumer e accept while consumer b holds the
    # decoded original a inside its body. The parent run stays live throughout.
    (cwd / "hold-b").touch()
    launch = [flow, "run", source, *lane.storage, "--workers", "2", *store, "--run-id", PARENT]
    with lane.popen(launch) as process:
        try:
            until = time.monotonic() + 60
            while not ((cwd / "b-entered").exists() and lane.started(PARENT)
                       and set(lane.accepted(PARENT)) == {"a", "e"}):
                require(process.poll() is None and time.monotonic() < until,
                        "original b did not enter its body after a and e accepted")
                time.sleep(0.02)
            parent_facts = lane.facts(PARENT)
            identity, revision, receipts, _ = parent_facts
            [live_b] = lane.attempts(PARENT, "b")
            require(live_b[1:3] == (1, "running") and not lane.attempts(PARENT, "c"),
                    "original consumer is not live with its descendant unclaimed")
            during = invoke("inspect live original",
                            [flow, "inspect", *lane.storage, "--run-id", PARENT])
            require({name: row["state"] for name, row in during["tasks"].items()}
                    == {"a": "succeeded", "b": "running", "c": "waiting", "e": "succeeded"}
                    and during["tasks"]["e"]["value"] == len("original"), "wrong live original state")
            old_out = external(during, "a")
            old_bytes = stored(cas, old_out)
            require(json.loads(old_bytes) == {"key": "original", "padding": "q" * 300000},
                    "wrong original a")
            # Any reuse of the old object or an unaccepted value is now observable.
            live.write_text("different")

            # Closure over the producer would re-execute the consumer still in flight.
            rerun = [flow, "rerun", source, *lane.storage, "--parent", PARENT, "--from", "a", *store]
            for label, mode in (("preview", ["--dry-run"]), ("launch", ["--run-id", "refused"])):
                invoke(f"refuse closure over a live consumer ({label})",
                       [*rerun, "--downstream", *mode], code=2, error="RERUN_UNCERTAIN")
            require(not lane.started("refused"), "refused selection created a run")

            selection = [*rerun, "--from", "e"]
            dry = invoke("preview producer rerun during consumption", [*selection, "--dry-run"])
            require(actions(dry) == {"a": ("run", "selected"), "e": ("run", "selected"),
                                     "b": ("skip", "not_selected"), "c": ("skip", "not_selected")}
                    and dry["decision"]["parent_revision"] == revision,
                    f"preview did not re-execute exactly a and e: {actions(dry)}")
            newer = invoke("recompute a and e during original consumption",
                           [*selection, "--run-id", "target"])
            require(newer["decision"] == dry["decision"], "launch differs from preview")
            require(process.poll() is None and lane.attempts(PARENT, "b") == [live_b]
                    and set(lane.accepted(PARENT)) == {"a", "e"},
                    "original consumer did not stay live across the new run")
            require(lane.facts(PARENT) == parent_facts and stored(cas, old_out) == old_bytes,
                    "the new run changed the original a while it was consumed")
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

    # The new run accepted only its own a and its consumer saw only that a.
    linked_identity, _, accepted, bindings = lane.facts("target")
    report = newer["report"]
    require(linked_identity == identity and set(accepted) == {"a", "e"} and not bindings
            and accepted["a"]["commit"] != receipts["a"]["commit"]
            and report["tasks"]["b"]["state"] == report["tasks"]["c"]["state"] == "skipped",
            "wrong new run receipts")
    new_out = external(report, "a")
    require(json.loads(stored(cas, new_out)) == {"key": "different", "padding": "q" * 300000}
            and new_out["digest"] != old_out["digest"], "the new run did not recompute a")
    require(report["tasks"]["e"]["value"] == len("different"), "new consumer did not see only the new a")
    target_accepted = lane.accepted("target")
    edges = ancestry("target", "e")
    require(edges["edges"] == [dict(consumer="e", input="upstream", upstream="a", upstream_slot="return")]
            and [(node["task"], node["attempt"], node["commit"], node.get("bound_from"))
                 for node in edges["nodes"]]
            == [(name, target_accepted[name][0], target_accepted[name][2], None) for name in ("a", "e")],
            "new consumer ancestry reaches the original a")

    # The original consumer finished from its pinned input, after the new run.
    final_identity, final_revision, final, _ = lane.facts(PARENT)
    require((final_identity, final_revision) == (identity, revision)
            and {name: final[name] for name in receipts} == receipts and set(final) == {"a", "b", "c", "e"},
            "original receipts changed after the new run")
    parent_accepted = lane.accepted(PARENT)
    require(parent_accepted["b"][0] == live_b[0] and older["tasks"]["a"] == during["tasks"]["a"]
            and older["tasks"]["e"] == during["tasks"]["e"] and older["tasks"]["c"]["value"] == 300000,
            "original run did not finish its pinned consumption")
    require(encoded(older["tasks"]["b"], {"key": "original", "count": 300000}),
            "original b did not consume the original a")
    edges = ancestry(PARENT, "c")
    require(edges["edges"] == [dict(consumer="b", input="upstream", upstream="a", upstream_slot="return"),
                               dict(consumer="c", input="upstream", upstream="b", upstream_slot="return")]
            and [(node["task"], node["attempt"], node["commit"]) for node in edges["nodes"]]
            == [(name, parent_accepted[name][0], parent_accepted[name][2]) for name in ("a", "b", "c")],
            "original consumer ancestry does not pin the original a")
    require(stored(cas, old_out) == old_bytes and not lane.started("refused"),
            "original a bytes changed or a refused run exists")
    check_effects(cwd, dict(a=2, b=1, c=1, e=2))
    print(f"PASS R32-P14 {lane.name}: producer recomputed in a linked run "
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
    return {"key": Path("live").read_text(), "attempt": attempt, "padding": "r" * 20000}


@task(inputs={"upstream": "a"}, output_codec="json", retry={"delay_ms": 1, "max_retries": 2})
def b(upstream):
    attempt = record("b")
    if Path("flaky-b").exists() and attempt < int(Path("flaky-b").read_text()):
        raise RetryTask()
    return {"key": upstream["key"], "a": upstream["attempt"], "b": attempt,
            "padding": upstream["padding"]}


@task(inputs={"upstream": "b"})
def c(upstream):
    record("c")
    return upstream["b"]
'''

RETRY_SDK = """
import json, sys
from flow_sdk import local

source, db, cas, *flags = sys.argv[1:]
postgres = db == "--postgres"
try:
    report = local.resume(source, None if postgres else db, postgres=postgres, artifact_root=cas,
                          run_id="target", max_attempts=1, trust_codecs="--trust-codecs" in flags)
except local.LocalRunIncomplete as incomplete:
    report = incomplete.report
print(json.dumps(report))
"""


def retried_linked_rerun(lane, flow, python, *, codec="json"):
    """R32-A: classified retries inside a linked rerun of retained objects."""
    cwd = lane.cwd
    source, cas = cwd / "dag.py", cwd / "cas"
    cas.mkdir(mode=0o700)
    text = RETRY_SOURCE.replace('output_codec="json"', f'output_codec="{codec}"')
    # The fixture's own trusted objects; the product never decodes to inspect.
    decode = pickle.loads if codec == "pickle" else json.loads
    trust = ["--trust-codecs"] if codec == "pickle" else []
    source.write_text(text)
    live = cwd / "live"
    live.write_text("original")
    store = ["--artifact-root", cas, *trust]
    invoke = lane.invoke

    # The parent producer retries once; its accepted second epoch is the
    # retained source the linked rerun must bind.
    original = invoke("parent with a retried producer",
                      [flow, "run", source, *lane.storage, *store, "--run-id", PARENT])
    require(original["tasks"]["c"]["value"] == 1, f"wrong parent c: {original['tasks']['c']}")
    require([row[1] for row in lane.attempts(PARENT, "a")] == [1, 2]
            and lane.accepted(PARENT)["a"][1] == 2,
            "parent did not accept the retried producer's second epoch")
    parent_facts = lane.facts(PARENT)
    identity, revision, receipts, _ = parent_facts
    parent_history = lane.history(PARENT)
    check_effects(cwd, dict(a=2, b=1, c=1))

    # The rerun retries its consumer twice inside the linked run; a changed
    # live input proves the retained producer is never recomputed.
    live.write_text("changed")
    (cwd / "flaky-b").write_text("4")
    rerun = [flow, "rerun", source, *lane.storage, "--parent", PARENT, "--from", "b",
             "--downstream", *store]
    dry = invoke("preview retried linked rerun", [*rerun, "--dry-run"])
    require(actions(dry) == {"a": ("bind", "reused"), "b": ("run", "selected"),
                             "c": ("run", "downstream")}
            and dry["decision"]["tasks"][0]["commit"] == receipts["a"]["commit"],
            f"preview did not bind the producer's accepted epoch: {dry}")
    invoke("submit linked run", [*rerun, "--run-id", "target", "--slots", "0"])
    resume = [flow, "resume", source, *lane.storage, *store, "--run-id", "target"]
    bounded = invoke("bounded linked step", [*resume, "--max-attempts", "1"], code=1)
    require(bounded["tasks"]["b"]["state"] == "retry_wait"
            and bounded["tasks"]["c"]["state"] == "waiting", f"wrong bounded step: {bounded}")
    check_effects(cwd, dict(a=2, b=2, c=1))
    require([row[1] for row in lane.attempts("target", "b")] == [1] and not lane.accepted("target"),
            "bounded step ran more than one attempt or accepted a failure")
    require(lane.facts("target")[3] == {"a": {"source_run": PARENT, "commit": receipts["a"]["commit"]}},
            "the linked run did not bind the exact retained receipt")
    require(lane.facts(PARENT) == parent_facts and lane.history(PARENT) == parent_history,
            "linked launch changed the parent")

    stepped = invoke("bounded SDK linked continuation",
                     [python, "-I", "-c", RETRY_SDK, source, lane.backend, cas, *trust])
    require(stepped["tasks"]["c"]["state"] != "succeeded", f"wrong bounded continuation: {stepped}")
    check_effects(cwd, dict(a=2, b=3, c=1))
    require([row[1] for row in lane.attempts("target", "b")] == [1, 2],
            "bounded continuation ran more than one attempt")
    finished = invoke("finish retried linked rerun", resume)
    tasks = finished["tasks"]
    require(tasks["c"]["value"] == 4 and tasks["b"]["state"] == "succeeded"
            and tasks["b"]["retries_used"] == 2, f"wrong linked completion: {finished}")
    check_effects(cwd, dict(a=2, b=4, c=2))
    b_out = external(finished, "b")
    require(decode(stored(cas, b_out)) == {"key": "original", "a": 2, "b": 4, "padding": "r" * 20000},
            "retried consumer did not read the bound producer epoch")
    accepted = lane.accepted("target")
    require([row[1] for row in lane.attempts("target", "b")] == [1, 2, 3]
            and {task: row[1] for task, row in accepted.items()} == {"b": 3, "c": 1},
            "the retried attempt was not the only accepted b epoch")
    history = lane.history("target")

    # Exact replay repeats no task I/O, and the exhausted budget stays spent.
    replay = invoke("exact linked replay", resume)
    require(replay == finished, f"exact replay changed the report: {replay} != {finished}")
    require(lane.history("target") == history, "exact replay changed attempts or acceptance")
    check_effects(cwd, dict(a=2, b=4, c=2))
    settled = lane.snapshot()
    # DATA ancestry names the accepted epoch of a retried linked attempt.
    reply = invoke("ancestry through a retried linked attempt",
                   [flow, *lane.catalog("c", accepted["c"][0])])
    parent_a = lane.accepted(PARENT)["a"]
    check_ancestry(
        reply, identity, dict(run="target", revision=lane.facts("target")[1], task="c"),
        [("a", parent_a[0], parent_a[2], PARENT, []),
         ("b", accepted["b"][0], accepted["b"][2], None, []),
         ("c", accepted["c"][0], accepted["c"][2], None, [])],
        [("b", "upstream", "a"), ("c", "upstream", "b")],
    )
    changed = cwd / "changed.py"
    changed.write_text(text.replace('"max_retries": 2', '"max_retries": 3'))
    invoke("refuse changed retry policy",
           [flow, "resume", changed, *lane.storage, *store, "--run-id", "target"], code=2,
           error="ENGINE_RESUME_MISMATCH")
    changed.unlink()
    require(lane.snapshot() == settled, "refused drift changed the deployment")

    # Passive inspection reads only metadata: no source or bytes.
    source.unlink()
    cas.rename(cwd / "cas-offline")
    probe = cwd / "source-imports"
    imports = probe.read_bytes() if probe.exists() else b""
    inspected = invoke("source-free linked inspection",
                       [flow, "inspect", *lane.storage, "--run-id", "target"])
    require(inspected == finished, "passive inspection differs from the completion report")
    require((probe.read_bytes() if probe.exists() else b"") == imports
            and lane.snapshot() == settled, "inspection imported or wrote")
    (cwd / "cas-offline").rename(cas)
    source.write_text(text)
    require(lane.facts(PARENT) == parent_facts and lane.history(PARENT) == parent_history,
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


def blocked_input_does_not_stop_independent_work(lane, flow):
    cwd = lane.cwd
    source, cas = cwd / "dag.py", cwd / "cas"
    cas.mkdir(mode=0o700)
    source.write_text('''\
from pathlib import Path
from flow_sdk.local import task

@task(output_codec="json")
def a():
    return {"value": 42, "padding": "p" * 20000}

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
    initial = lane.invoke("parent for blocked-input case",
                          [flow, "run", source, *lane.storage, *storage, "--run-id", PARENT])
    (cwd / "fail-b").touch()
    rerun = [flow, "rerun", source, *lane.storage, "--parent", PARENT, "--from", "b", "--from", "d",
             "--downstream", *storage]
    lane.invoke("submit B, C and D", [*rerun, "--run-id", "target", "--slots", "0"])
    resume = [flow, "resume", source, *lane.storage, *storage, "--run-id", "target"]
    partial = lane.invoke("stop after definitive B failure", [*resume, "--max-attempts", "1"],
                          code=1)["tasks"]
    require(partial["b"]["state"] == "failed" and partial["c"]["state"] == "upstream_failed"
            and partial["d"]["state"] == "ready", f"unexpected selected state: {partial}")
    blob(cas, external(initial, "a")).unlink()
    final = lane.invoke("resume independent D while C cannot consume A", resume, code=1)["tasks"]
    require(final["b"] == partial["b"] and final["c"] == partial["c"] and final["d"]["value"] == 77,
            "blocked object input stranded independent work")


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
                    name = "yaml" if yaml else "python"
                    journey(Lane(root / name, pg.env, pg, name), flow, python, yaml=yaml)
                if not options.yaml:
                    journey(Lane(root / "repaired", pg.env, pg, "repaired"), flow, python, repair=True)
                    producer_rerun_during_consumption(
                        Lane(root / "recompute-overlap", pg.env, pg, "recompute_overlap"), flow)
                    retried_linked_rerun(Lane(root / "linked-retry", pg.env, pg, "linked_retry"),
                                         flow, python)
        elif options.yaml:
            flow, python = setup(root, package, env)
            for name, failed in (("accepted_parent", False), ("failed_parent", True)):
                journey(Lane(root / name, env), flow, python, yaml=True, failed_parent=failed)
        else:
            flow, python = setup(root, package, env)
            journey(Lane(root / "json", env), flow, python)
            blocked_input_does_not_stop_independent_work(Lane(root / "blocked-input", env), flow)
            repaired_selection(Lane(root / "repair", env), flow, python)
            overlapping_consumers(Lane(root / "overlap", env), flow, python)
            producer_rerun_during_consumption(Lane(root / "recompute-overlap", env), flow)
            retried_linked_rerun(Lane(root / "linked-retry", env), flow, python)
            retried_linked_rerun(Lane(root / "linked-retry-pickle", env), flow, python,
                                 codec="pickle")
        if not options.postgres:
            journey(Lane(root / "pickle", env), flow, python, yaml=options.yaml, codec="pickle")
    backend = "PostgreSQL" if options.postgres else "SQLite"
    authoring = "YAML" if options.yaml else "Python/YAML" if options.postgres else "Python"
    repaired = " (including body repair and offline ancestry)" if options.postgres and not options.yaml else ""
    codecs = "JSON" if options.postgres else "JSON and trusted pickle"
    print(f"PASS {'installed' if options.wheel else 'source-built'} {backend} linked {authoring} {codecs} "
          f"rerun and resume{repaired}")


if __name__ == "__main__":
    main()
