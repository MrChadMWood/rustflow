"""Check exact managed JSON rerun and parent-free linked resume on an installed wheel."""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, command, require
from ordinary_repair import snapshot
from ordinary_rerun import check_effects, facts, install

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

SDK = '''
import json, sys
from flow_sdk import local

operation, source, db, cas = sys.argv[1:]
if operation == "inspect":
    report = local.inspect(db)
elif operation == "dry":
    report = local.rerun(source, db, ["b"], include_downstream=True,
                         dry_run=True, artifact_root=cas)
else:
    report = local.resume_linked(source, db, artifact_root=cas)
print(json.dumps(report))
'''


def blob(cas, ref):
    return cas / ref["workspace_id"] / f"blob-{ref['blob_digest'].removeprefix('sha256:')}"


def corrupt(path, original):
    path.chmod(0o600)
    path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    path.chmod(0o400)


def journey(root, flow, python, env):
    source, parent, target, cas = (root / name for name in ("dag.py", "parent.db", "target.db", "cas"))
    source.write_text(SOURCE)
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
    original = invoke("run parent", [flow, "run", source, "--db", parent, *artifact_args])
    a_obj = original["tasks"]["a"]["object"]
    require(int(a_obj["artifact"]["byte_count"]) > 300_000, "A used only a small artifact")
    identity, run, revision, parent_receipts = facts(parent)
    parent_bytes = snapshot(parent)
    imports = (root / "source-imports").read_bytes()
    live.write_text("changed")
    rerun = [flow, "rerun", source, "--from-db", parent, "--task", "b", "--include-downstream", *artifact_args]
    launch = [*rerun, "--db", target, "--max-attempts", "1"]
    resume = [flow, "resume-linked", source, "--db", target, *artifact_args]
    sdk = [python, "-I", "-c", SDK]
    dry = invoke("dry run", [*rerun, "--dry-run"])
    require(invoke("SDK dry run", [*sdk, "dry", source, parent, cas]) == dry, "SDK lost metadata")
    lineage = dry["rerun"]
    require(lineage["parent"] == identity and lineage["parent_revision"] == revision, "wrong parent")
    require(lineage["selected"] == ["b", "c"], "wrong target selection")
    require(lineage["reused"] == {name: {"a": parent_receipts["a"]} for name in ("b", "c")}, "wrong receipt")
    require(lineage["retained_objects"] == {"a": a_obj["artifact"]}, "wrong inherited reference")
    require(lineage["objects"]["outputs"] == {
        name: original["tasks"][name]["object"]["codec"] for name in ("a", "b")
    }, "wrong codec pins")

    source.write_text(SOURCE.replace("400000", "400001"))
    invoke("refuse changed codec declaration", launch, code=2)
    source.write_text(SOURCE)
    a_blob = blob(cas, a_obj["artifact"])
    a_bytes = a_blob.read_bytes()
    corrupt(a_blob, a_bytes)
    invoke("dry run refuses corrupt inherited object", [*rerun, "--dry-run"], code=2)
    invoke("refuse same-length inherited corruption", launch, code=2)
    a_blob.unlink()
    invoke("refuse missing inherited object", launch, code=2)
    require(not list(root.glob(f"{target.name}*")), "refusal created a target")
    require((root / "source-imports").read_bytes() == imports, "preflight imported task code")
    check_effects(root, dict(a=1, b=1, c=1))
    a_blob.write_bytes(a_bytes)
    a_blob.chmod(0o400)

    partial = invoke("accept just B in selected target", launch, code=1)
    require(partial["rerun"] == lineage and set(partial["tasks"]) == {"b", "c"}, "target changed selection")
    require(partial["tasks"]["c"] == {"status": "pending"}, "C already dispatched")
    target_identity, target_run, target_revision, b_receipt = facts(target)
    require(target_identity != identity and target_run == run and target_revision == lineage["revision"], "wrong target")
    require(set(b_receipt) == {"b"}, "target manufactured a producer or lost B")
    require(snapshot(parent) == parent_bytes, "rerun changed the original database")
    for path in root.glob(f"{parent.name}*"):
        path.unlink()
    a_blob.unlink()  # Only C's control-only evidence for A remains relevant.
    b_blob = blob(cas, partial["tasks"]["b"]["object"]["artifact"])
    b_bytes = b_blob.read_bytes()
    before = snapshot(target)
    imports = (root / "source-imports").read_bytes()
    source.write_text(SOURCE.replace('after=["a"]', 'after=[]'))
    invoke("refuse changed control declaration", resume, code=2)
    source.write_text(SOURCE)
    corrupt(b_blob, b_bytes)
    invoke("refuse corrupt target-local prerequisite", resume, code=2)
    b_blob.unlink()
    invoke("refuse missing target-local prerequisite", resume, code=2)
    require(snapshot(target) == before, "failed continuation modified accepted history or queued work")
    require((root / "source-imports").read_bytes() == imports, "refusal imported task code")
    check_effects(root, dict(a=1, b=2, c=1))

    source.unlink()
    cas.rename(root / "cas-offline")
    expected = invoke("passive CLI metadata", [flow, "inspect", "--db", target])
    require(expected == partial, "passive metadata differs from the launch report")
    require(invoke("passive SDK metadata", [*sdk, "inspect", source, target, cas]) == partial, "SDK metadata differs")
    require(snapshot(target) == before, "inspection modified the target")
    (root / "cas-offline").rename(cas)
    source.write_text(SOURCE)
    b_blob.write_bytes(b_bytes)
    b_blob.chmod(0o400)

    finished = invoke("resume C without parent or A bytes", [*sdk, "resume", source, target, cas])
    require(finished["rerun"] == lineage and finished["tasks"]["b"] == partial["tasks"]["b"], "B changed")
    require(finished["tasks"]["c"]["value"] == 300000 and finished["tasks"]["c"]["status"] == "succeeded", "C didn't use B")
    require(facts(target)[3]["b"] == b_receipt["b"], "continuation replaced B's receipt")
    check_effects(root, dict(a=1, b=2, c=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if not wheel.is_file() or wheel.suffix != ".whl" or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    with tempfile.TemporaryDirectory(prefix="rf-linked-json-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        journey(root, flow, python, env)
        blocked_input_does_not_stop_independent_work(root, flow, env)
    print("PASS installed SQLite linked JSON rerun and resume")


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
