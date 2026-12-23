"""Verify installed SQLite linked DATA ancestry with direct parent pins.

A linked engine run (`flow rerun --parent`) lives in its parent's
deployment and binds the parent's accepted outcomes; `flow catalog upstream`
pins each bound outcome to the parent's exact acceptance.
"""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from ordinary_retry import install_sqlite_venv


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

    def receipts(path, run):
        # Each accepted outcome of the run with its attempt and incarnation.
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            return {task: (revision, attempt, deployment, epoch, commit, outcome)
                    for task, revision, attempt, deployment, epoch, commit, outcome in db.execute(
                        "SELECT c.task, i.revision, c.attempt, a.deployment_incarnation, c.epoch, "
                        "c.commit_id, c.outcome FROM acceptance c "
                        "JOIN attempt a ON a.id = c.attempt "
                        "JOIN invocation i ON i.run = c.run AND i.task = c.task WHERE c.run = ?",
                        (run,))}

    db, restored = work / "deployment.sqlite", work / "restored.sqlite"
    source, cas = work / "dag.py", work / "cas"
    source.write_text(SOURCE, encoding="utf-8")
    cas.mkdir(mode=0o700)
    storage = ("--db", db, "--artifact-root", cas)
    original = invoke("run", source, *storage, "--run-id", "parent")
    old = receipts(db, "parent")
    outputs = {task: row["outputs"] for task, row in original["tasks"].items()}
    assert outputs["decoy"] == outputs["gate"] == outputs["raw"]
    # The linked run lives in the parent's deployment: it binds the parent's
    # accepted raw, decoy and gate and runs prepare and its descendants.
    linked = ("rerun", source, *storage, "--parent", "parent", "--from", "prepare", "--downstream",
              "--run-id", "linked")
    result = invoke(*linked)
    decision = {row["task"]: (row["action"], row.get("commit"), row.get("source_run"))
                for row in result["decision"]["tasks"]}
    assert decision == {
        **{task: ("bind", old[task][4], "parent") for task in ("decoy", "gate", "raw")},
        **{task: ("run", None, None) for task in ("guard", "prepare", "report")},
    }, decision
    report = result["report"]
    assert report["run"] == "linked" and report["state"] == "succeeded"
    assert report["tasks"]["prepare"]["outputs"] == outputs["raw"]
    current = receipts(db, "linked")
    assert current.keys() == {"guard", "prepare", "report"}
    assert old["prepare"][1] != current["prepare"][1]
    assert old == receipts(db, "parent")
    # The same source: one plan revision, two runs.
    assert old["raw"][0] == current["report"][0]

    # The same linked request again replays the linked run; nothing reruns.
    again = invoke(*linked)
    assert again["replayed"] is True and again["report"]["tasks"] == report["tasks"]
    assert receipts(db, "linked") == current and old == receipts(db, "parent")
    source.rename(work / "source.offline")

    def ancestry(store, task="report", attempt=current["report"][1], **kwargs):
        return invoke("catalog", "upstream", store, task, attempt, **kwargs)

    def assert_proof(reply, attached):
        assert reply["scope"] == "ORDINARY_ACCEPTED_TASK_DATA" and reply["route"] == "engine"
        graph = reply["ancestry"]
        assert graph["deployment"]["incarnation"] == attached
        assert graph["root"] == dict(run="linked", revision=current["report"][0], task="report")
        assert graph["edges"] == [
            dict(consumer="prepare", input="seed", upstream="raw", upstream_slot="return"),
            dict(consumer="report", input="direct", upstream="raw", upstream_slot="return"),
            dict(consumer="report", input="recomputed", upstream="prepare", upstream_slot="return"),
        ]
        # The linked run's own acceptances, and the parent's accepted raw
        # pinned exactly through the binding, with the run that accepted it.
        _, attempt, _, _, commit, outcome = old["raw"]
        assert graph["nodes"] == [
            dict(task="prepare", attempt=current["prepare"][1], commit=current["prepare"][4],
                 outcome=current["prepare"][5], control_only=["gate"]),
            dict(task="raw", attempt=attempt, commit=commit, outcome=outcome, control_only=[],
                 bound_from="parent"),
            dict(task="report", attempt=current["report"][1], commit=current["report"][4],
                 outcome=current["report"][5], control_only=["guard"]),
        ]

    # Damage only disposable copies, bypassing one immutability trigger so
    # the refusal must come from the ancestry read's own checks.
    def damaged(name, table, trigger, change, *params):
        path = work / f"{name}.sqlite"
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as original_db:
            with closing(sqlite3.connect(path)) as copy:
                original_db.backup(copy)
                trigger = f"{table}_{trigger}"
                [ddl] = copy.execute("SELECT sql FROM sqlite_schema WHERE name = ?", (trigger,)).fetchone()
                copy.execute(f'DROP TRIGGER "{trigger}"')
                assert copy.execute(change, params).rowcount
                copy.execute(ddl)
                copy.commit()
        path.chmod(0o600)
        return path

    copies = (
        # The report's two DATA parameters swapped.
        damaged("crossed-maps", "edge", "immutable",
                "UPDATE edge SET parameter = CASE parameter WHEN 'direct' THEN 'recomputed' "
                "ELSE 'direct' END WHERE run = 'linked' AND task = 'report' AND kind = 'data'"),
        # raw bound to the parent's equal gate value instead of its own.
        damaged("crossed-receipt", "binding", "immutable",
                "UPDATE binding SET commit_id = ? WHERE run = 'linked' AND task = 'raw'", old["gate"][4]),
        # raw bound to the parent's equal decoy value: same bytes, another task.
        damaged("crossed-parent-attempt", "binding", "immutable",
                "UPDATE binding SET commit_id = ? WHERE run = 'linked' AND task = 'raw'", old["decoy"][4]),
        # raw bound to a run that never accepted it.
        damaged("crossed-run", "binding", "immutable",
                "UPDATE binding SET source_run = 'linked' WHERE run = 'linked' AND task = 'raw'"),
        damaged("missing-binding", "binding", "no_delete",
                "DELETE FROM binding WHERE run = 'linked' AND task = 'raw'"),
        damaged("missing-parent", "acceptance", "no_delete",
                "DELETE FROM acceptance WHERE run = 'parent' AND task = 'raw'"),
    )

    cas_offline = work / "cas.offline"
    cas.rename(cas_offline)
    incarnation = invoke("restore", "status", "--db", db)["incarnation"]
    first = ancestry(db)
    assert_proof(first, incarnation)
    unavailable = b"ORDINARY_ANCESTRY_UNAVAILABLE"
    ancestry(db, task="prepare", error=unavailable)
    # The parent's own report attempt roots the parent run's ancestry.
    parent = ancestry(db, attempt=old["report"][1])["ancestry"]
    assert parent["root"]["run"] == "parent"
    assert {node["task"]: node["attempt"] for node in parent["nodes"]} == {
        task: old[task][1] for task in ("prepare", "raw", "report")}
    for damaged_db in copies:
        ancestry(damaged_db, error=unavailable)
    assert ancestry(db) == first

    # Restore verifies the deployment without parent run source; the copy
    # is activated under a fresh incarnation with every receipt kept.
    cas_offline.rename(cas)
    expect = ("--expect-incarnation", incarnation)
    invoke("restore", "deactivate", "--db", db, *expect)
    invoke("restore", "copy", "--db", db, "--target-db", restored, *expect)
    validated = invoke("restore", "validate", "--db", restored, *expect, "--artifact-root", cas)
    assert validated["problems"] == [] and validated["runs"] == 2, validated
    invoke("restore", "activate", "--db", restored, *expect, "--artifact-root", cas)
    assert receipts(restored, "linked") == current and receipts(restored, "parent") == old
    restored_incarnation = invoke("restore", "status", "--db", restored)["incarnation"]
    assert restored_incarnation != incarnation
    cas.rename(cas_offline)
    assert_proof(ancestry(restored), restored_incarnation)


if __name__ == "__main__":
    # An installed flow executable, or a preview wheel to install first.
    flow = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-linked-ancestry-") as scratch:
        if flow.suffix == ".whl":
            install = Path(scratch) / "install"
            install.mkdir(mode=0o700)
            flow, _ = install_sqlite_venv(install, flow)
        work = Path(scratch) / "work"
        work.mkdir(mode=0o700)
        journey(flow, work)
    print("Stock SQLite: linked run DATA and bound parent attempt pins, offline read, "
          "crossed/missing refusal, exact replay and restore passed.")
