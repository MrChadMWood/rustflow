"""Linked reruns and restore on the execution engine through an installed wheel.

Usage: python3.14 -E -s -B tests/installed/engine_rerun_restore.py /abs/path/to/preview.whl

1. ``rflow run --slots``: A -> B -> C and an independent D; B fails, C is
   upstream_failed, A and D succeed (R32-S01).
2. ``rflow rerun --dry-run`` decides without writing; ``rflow rerun --from B
   --downstream`` re-executes B and C only, binding A's and D's retained
   receipts: A's body does not run again and B receives A's exact value
   (R32-C, S02). The parent's report is unchanged.
3. ``--from C`` without B is refused with RERUN_MISSING_PREREQUISITE and
   writes nothing; ``--upstream`` approves the expansion (S03).
4. An edited source is a new definition run: reuse is decided task by task
   by code identity (SEMANTIC-DETAILS "New definition run"; engine.rs
   ``keep_definitions``). Selecting only D, an edit to C's body re-executes
   C (``changed``) and binds A and B; an edit to B's body re-executes B and
   C, whose code names B (``_task_changes``); an edit to the shared module
   bytes changes every task, so all four run. No result is bound across a
   change to the code that made it.
5. ``rflow restore``: deactivate the deployment, copy it, validate the
   inactive copy, refuse writes until activation, activate under a new
   incarnation, refuse a second activation with the old expectation, and
   rerun on the restored copy. The source stays inactive (R32-I).
"""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from local_preview import command, require

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
# Restore copy (`rflow restore copy --target-db`) is SQLite only; the PostgreSQL
# rerun and restore variants are ordinary_postgres_rerun and
# postgres-ordinary_restore_activation.
GATE_LANES = {
    "family": "linked reruns and restore on the execution engine",
    "interpreters": "3.14",
    "summary": (
        "the rerun decision (bind, run, skip and their reasons), receipt binding, the "
        "missing-prerequisite refusal, per-task code identity of an edited source and "
        "restore copy, validation and activation are native engine and store behaviour, "
        "driven through the installed `rflow rerun --parent` and `rflow restore` on SQLite; "
        "the task bodies are plain SDK tasks."
    ),
    "lanes": {"engine_rerun_restore": ()},
}

PIPELINE = """\
from pathlib import Path
from rflow.local import task

@task
def a() -> int:
    with open("a.count", "a") as out:
        out.write("ran\\n")
    return 20

@task
def b(x: int = a.output) -> int:
    if not Path("fixed").exists():
        raise RuntimeError("not yet fixed")
    return x + 1

@task
def c(y: int = b.output) -> int:
    return y * 2

@task
def d() -> int:
    return 7
"""


def decision(report):
    return {t["task"]: (t["action"], t["reason"]) for t in report["decision"]["tasks"]}


def journey(root, wheel, env):
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))
    command("install wheel", [venv / "bin/python", "-I", "-m", "pip", "--isolated",
                              "--disable-pip-version-check", "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
            root, env)
    flow = venv / "bin/rflow"
    (root / "pipeline.py").write_text(PIPELINE, encoding="utf-8")
    db = root / "engine.sqlite"

    parent = json.loads(command(
        "rflow run (parent)",
        [flow, "run", "pipeline.py", "--db", db, "--slots", "1", "--run-id", "parent"],
        root, env, code=1,
    ))
    states = {name: task["state"] for name, task in parent["tasks"].items()}
    require(states == {"a": "succeeded", "b": "failed", "c": "upstream_failed",
                       "d": "succeeded"}, f"parent: {parent}")

    rerun = [flow, "rerun", "pipeline.py", "--parent", "parent", "--db", db]
    dry = json.loads(command(
        "rflow rerun --dry-run", [*rerun, "--from", "b", "--downstream", "--dry-run"], root, env,
    ))
    expected = {"a": ("bind", "reused"), "b": ("run", "selected"),
                "c": ("run", "downstream"), "d": ("bind", "reused")}
    require(dry["dry_run"] and decision(dry) == expected, f"dry run: {dry}")
    runs = json.loads(command("rflow runs list", [flow, "runs", "list", "--db", db], root, env))
    require([r["run"] for r in runs["runs"]] == ["parent"], f"a dry run wrote: {runs}")

    (root / "fixed").write_text("yes\n", encoding="utf-8")
    linked = json.loads(command(
        "rflow rerun --from b --downstream",
        [*rerun, "--from", "b", "--downstream", "--run-id", "resume"], root, env,
    ))
    require(decision(linked) == expected, f"rerun decision: {linked}")
    tasks = linked["report"]["tasks"]
    values = {name: (task["state"], task.get("value"), task["attempts"])
              for name, task in tasks.items()}
    require(values == {"a": ("succeeded", 20, 0), "b": ("succeeded", 21, 1),
                       "c": ("succeeded", 42, 1), "d": ("succeeded", 7, 0)},
            f"linked run: {linked}")
    require((root / "a.count").read_text().count("ran") == 1, "A's body ran again")
    a_commit = next(t["commit"] for t in linked["decision"]["tasks"] if t["task"] == "a")
    again = json.loads(command(
        "rflow rerun (replay)",
        [*rerun, "--from", "b", "--downstream", "--run-id", "resume"], root, env,
    ))
    require(again["replayed"] and decision(again) == expected, f"replay: {again}")
    unchanged = json.loads(command(
        "rflow inspect parent", [flow, "inspect", "--db", db, "--run-id", "parent"], root, env,
    ))
    require({n: t["state"] for n, t in unchanged["tasks"].items()} == states,
            f"parent history changed: {unchanged}")

    command(
        "rflow rerun --from c (missing prerequisite)",
        [*rerun, "--from", "c", "--run-id", "blocked"], root, env,
        code=2, error="RERUN_MISSING_PREREQUISITE",
    )
    expanded = json.loads(command(
        "rflow rerun --from c --upstream --dry-run",
        [*rerun, "--from", "c", "--upstream", "--dry-run"], root, env,
    ))
    require(decision(expanded)["b"] == ("run", "upstream"), f"upstream: {expanded}")

    for label, source, want in (
        ("C's body", PIPELINE.replace("y * 2", "y * 3"),
         {"a": ("bind", "reused"), "b": ("bind", "reused"), "c": ("run", "changed"),
          "d": ("run", "selected")}),
        ("B's body", PIPELINE.replace("x + 1", "x + 2"),
         {"a": ("bind", "reused"), "b": ("run", "changed"),
          "c": ("run", "changed"), "d": ("run", "selected")}),
        ("the shared module", PIPELINE.replace("from pathlib import Path\n",
                                               "from pathlib import Path\nLABEL = 1\n", 1),
         {"a": ("run", "changed"), "b": ("run", "changed"), "c": ("run", "changed"),
          "d": ("run", "selected")}),
    ):
        (root / "edited.py").write_text(source, encoding="utf-8")
        edited = json.loads(command(
            f"rflow rerun (edited {label}) --dry-run",
            [flow, "rerun", "edited.py", "--parent", "resume", "--db", db, "--from", "d",
             "--dry-run"], root, env,
        ))
        require(edited["dry_run"] and decision(edited) == want, f"edited {label}: {edited}")

    status = json.loads(command("rflow restore status", [flow, "restore", "status", "--db", db],
                                root, env))
    source = status["incarnation"]
    require(status["active"], f"status: {status}")
    command("rflow restore deactivate", [flow, "restore", "deactivate", "--db", db,
                                        "--expect-incarnation", source], root, env)
    copy = root / "restored.sqlite"
    copied = json.loads(command(
        "rflow restore copy",
        [flow, "restore", "copy", "--db", db, "--target-db", copy,
         "--expect-incarnation", source], root, env,
    ))
    require(copied == {**copied, "incarnation": source, "active": False}, f"copy: {copied}")
    report = json.loads(command(
        "rflow restore validate",
        [flow, "restore", "validate", "--db", copy, "--expect-incarnation", source], root, env,
    ))
    require((report["runs"], report["invocations"], report["bindings"], report["problems"],
             report["active"]) == (2, 8, 2, [], False), f"validate: {report}")
    command(
        "rflow run on the inactive copy",
        [flow, "run", "pipeline.py", "--db", copy, "--slots", "1", "--run-id", "early"],
        root, env, code=2, error="the deployment is inactive",
    )
    activated = json.loads(command(
        "rflow restore activate",
        [flow, "restore", "activate", "--db", copy, "--expect-incarnation", source], root, env,
    ))
    require(activated["active"] and activated["incarnation"] != source, f"{activated}")
    command(
        "rflow restore activate (repeat)",
        [flow, "restore", "activate", "--db", copy, "--expect-incarnation", source],
        root, env, code=2, error="ENGINE_RESTORE_INCARNATION",
    )
    restored = json.loads(command(
        "rflow rerun on the restored copy",
        [flow, "rerun", "pipeline.py", "--parent", "resume", "--db", copy, "--from", "c",
         "--run-id", "after-restore"], root, env,
    ))
    require({n: (t["state"], t.get("value")) for n, t in restored["report"]["tasks"].items()}
            == {"a": ("succeeded", 20), "b": ("succeeded", 21), "c": ("succeeded", 42),
                "d": ("succeeded", 7)}, f"restored rerun: {restored}")
    require(next(t for t in restored["decision"]["tasks"] if t["task"] == "a")["commit"]
            == a_commit, "the restored copy did not bind the original receipt")
    command(
        "rflow run on the deactivated source",
        [flow, "run", "pipeline.py", "--db", db, "--slots", "1", "--run-id", "late"],
        root, env, code=2, error="the deployment is inactive",
    )
    return {"parent": states, "rerun": "b+downstream", "restored": activated["incarnation"] != source}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-rerun-", dir="/tmp") as root:
        env = {"HOME": root, "LANG": "C.UTF-8", "PATH": os.defpath}
        print(json.dumps(journey(Path(root), wheel, env), sort_keys=True))


if __name__ == "__main__":
    main()
