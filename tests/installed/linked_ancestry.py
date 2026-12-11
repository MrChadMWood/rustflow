"""Verify installed SQLite linked DATA ancestry with direct parent pins."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path


SOURCE = """\
from flow_sdk.local import task

@task
def raw():
    return b"same"

@task
def decoy():
    return b"same"

@task(after=["decoy"])
def gate():
    return b"same"

@task(inputs={"seed": "raw"}, after=["gate"])
def prepare(seed):
    assert seed == b"same"
    return seed

@task(after=["prepare"])
def guard():
    return b"same"

@task(inputs={"direct": "raw", "recomputed": "prepare"}, after=["guard"])
def report(direct, recomputed):
    assert direct == recomputed == b"same"
    return b"complete"
"""


def journey(flow, work):
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def invoke(*args, error=None):
        result = subprocess.run([flow, *args], cwd=work, env=env, capture_output=True, timeout=35)
        if error:
            assert result.returncode and not result.stdout and error in result.stderr, result
            return
        assert result.returncode == 0 and not result.stderr, result
        return json.loads(result.stdout)

    def receipts(path):
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            return dict((task, (revision, attempt, deployment, epoch, commit, outcome))
                        for task, revision, attempt, deployment, epoch, commit, outcome in db.execute(
                            "SELECT task,revision,id,deployment,epoch,commit_id,digest FROM accepted "
                            "JOIN attempt USING (run,revision,task,epoch)"
                        ))

    parent, target, restored = (work / f"{name}.sqlite" for name in ("parent", "target", "restored"))
    source, cas = work / "dag.py", work / "cas"
    source.write_text(SOURCE, encoding="utf-8")
    cas.mkdir(mode=0o700)
    original = invoke("run", source, "--db", parent, "--artifact-root", cas)
    old = receipts(parent)
    assert old["decoy"][-1] == old["gate"][-1] == old["raw"][-1]
    assert original["tasks"]["raw"]["artifact"] == original["tasks"]["gate"]["artifact"]
    result = invoke("rerun", source, "--from-db", parent, "--db", target, "--artifact-root", cas,
                    "--task", "report", "--task", "prepare", "--task", "guard")
    assert set(result["tasks"]) == {"prepare", "guard", "report"}
    assert result["tasks"]["prepare"]["artifact"] == original["tasks"]["raw"]["artifact"]
    current = receipts(target)
    assert old["prepare"][1] != current["prepare"][1] and old["prepare"][-1] == current["prepare"][-1]
    assert old == receipts(parent)
    assert old["raw"][0] != current["report"][0] and old["raw"][2] != current["report"][2]

    parent.rename(work / "parent.offline")
    assert invoke("resume-linked", source, "--db", target, "--artifact-root", cas) == result
    assert receipts(target) == current
    source.rename(work / "source.offline")

    def ancestry(db, task="report", attempt=current["report"][1], **kwargs):
        return invoke("catalog", "ordinary-upstream", db, task, attempt, **kwargs)

    def assert_proof(reply, attached):
        assert reply["scope"] == "ORDINARY_ACCEPTED_TASK_DATA"
        graph = reply["ancestry"]
        namespace = graph["deployment"]["namespace"]
        assert graph["deployment"]["incarnation"] == attached
        assert graph["root"] == dict(run="local-preview-v1", revision=current["report"][0], task="report")
        assert graph["edges"] == [
            dict(consumer="report", input="direct", upstream="raw", upstream_scope="retained-parent"),
            dict(consumer="report", input="recomputed", upstream="prepare", upstream_scope="target"),
            dict(consumer="prepare", input="seed", upstream="raw", upstream_scope="retained-parent"),
        ]
        assert [node["task"] for node in graph["nodes"]] == ["report", "prepare"]
        for node in graph["nodes"]:
            task = node["task"]
            _, attempt, deployment, _, commit, outcome = current[task]
            assert node["attempt"] == attempt and node["commit"] == commit and node["outcome"] == outcome
            assert node["deployment"] == dict(namespace=namespace, incarnation=deployment)
        assert graph["nodes"][0]["control_only"] == ["guard"]
        assert graph["nodes"][1]["retained_control_only"] == ["gate"]
        revision, attempt, incarnation, epoch, commit, outcome = old["raw"]
        assert graph["parent"] == dict(
            deployment=dict(namespace=namespace, incarnation=incarnation), revision=revision,
            nodes=[dict(invocation=dict(run="local-preview-v1", revision=revision, task="raw"),
                        deployment=dict(namespace=namespace, incarnation=incarnation),
                        attempt=attempt, epoch=epoch, commit=commit, outcome=outcome)],
        )

    # Corrupt only disposable copies. Rehash the changed canonical link so the
    # refusal must reach binding validation or the independent target pins.
    def damaged(name, change):
        path = work / f"{name}.sqlite"
        with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as original_db:
            with closing(sqlite3.connect(path)) as copy:
                original_db.backup(copy)
                [raw] = copy.execute("SELECT plan FROM preview_rerun_link").fetchone()
                link = json.loads(raw)

                def canonical():
                    return json.dumps(link, ensure_ascii=False, separators=(",", ":")).encode()

                assert canonical() == raw
                change(link)
                changed = canonical()
                copy.execute("UPDATE preview_rerun_link SET plan = ?", (changed,))
                copy.execute("UPDATE deployment SET preview_rerun_digest = ?",
                             ("sha256:" + hashlib.sha256(changed).hexdigest(),))
                copy.commit()
        path.chmod(0o600)
        return path

    crossed_maps = damaged("crossed-maps", lambda link: link["supplied_inputs"]["bindings"].update(
        report=dict(direct="prepare", recomputed="raw"),
    ))
    crossed_receipt = damaged("crossed-receipt", lambda link: link["supplied_inputs"]["parent_receipts"]["raw"].update(
        commit=old["gate"][-2],
    ))
    missing_receipt = damaged("missing-parent", lambda link: link["supplied_inputs"]["parent_receipts"].clear())
    missing_proof = damaged("missing-proof", lambda link: link.pop("supplied_inputs"))
    # Even a plausible attempt ID, with the expected task, value and commit,
    # changes the target revision and cannot replace the original attestation.
    crossed_attempt = damaged("crossed-parent-attempt", lambda link:
        link["supplied_inputs"]["parent_receipts"]["raw"]["fence"].update(attempt=old["decoy"][1]))

    cas_offline = work / "cas.offline"
    cas.rename(cas_offline)
    first = ancestry(target)
    assert_proof(first, current["report"][2])
    unavailable = b"ORDINARY_ANCESTRY_UNAVAILABLE"
    ancestry(target, task="prepare", error=unavailable)
    ancestry(target, attempt=old["report"][1], error=unavailable)
    for damaged_db in (crossed_maps, crossed_receipt, missing_receipt, missing_proof, crossed_attempt):
        ancestry(damaged_db, error=unavailable)
    assert ancestry(target) == first

    # Supported linked byte restore verifies the original CAS without parent
    # or source. Historical target attempts keep their original incarnation.
    cas_offline.rename(cas)
    incarnation = current["report"][2]
    expect = ("--expect-incarnation", incarnation)
    invoke("recovery-deactivate", "--db", target, *expect)
    invoke("recovery-copy", "--db", target, "--target-db", restored, *expect, "--artifact-root", cas)
    invoke("recovery-validate", "--db", restored, *expect, "--artifact-root", cas)
    invoke("recovery-activate", "--db", restored, *expect, "--artifact-root", cas)
    assert receipts(restored) == current
    restored_incarnation = invoke("recovery-status", "--db", restored)["incarnation"]
    assert restored_incarnation != incarnation
    cas.rename(cas_offline)
    assert_proof(ancestry(restored), restored_incarnation)


if __name__ == "__main__":
    flow = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-linked-ancestry-") as scratch:
        journey(flow, Path(scratch))
    print("Stock SQLite: linked target DATA and original parent attempt pins, offline read, "
          "crossed/missing refusal, exact resume and linked restore passed.")
