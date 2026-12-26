"""Read exact supplied named-slot ancestry of engine runs from an installed SQLite wheel.

`rflow catalog upstream DB TASK ATTEMPT` reads the engine's accepted outcomes,
their data edges and a linked run's bindings without the source or the value
store. Each edge names the producer slot the consumer reads; a node reused
from the parent names the run it is bound from.
"""

import argparse
import json
import os
from pathlib import Path
import tempfile

from local_preview import ROOT, command, require
from ordinary_named_outputs import authoring_sources
from ordinary_rerun import EngineStore, check_effects, engine_rerun, install


def expected_ancestry(store, run, root):
    """The exact supplied DATA ancestry of one accepted task of a run,
    computed from the engine's own rows independently of the reader: each
    task's accepted success in the run, or the acceptance its binding names,
    and every DATA edge from a succeeded predecessor."""
    [(namespace, incarnation)] = store.rows("namespace, incarnation", "deployment")
    [(revision,)] = store.rows("revision", "run", "run = ?", run)
    succeeded = {task for (task,) in store.rows(
        "task", "invocation", "run = ? AND state = 'succeeded'", run)}
    nodes, edges, pending, seen = [], [], [root], {root}
    while pending:
        task = pending.pop()
        own = store.rows("attempt, commit_id, outcome", "acceptance",
                         "run = ? AND task = ? AND status = 'succeeded'", run, task)
        if own:
            [(attempt, commit, outcome)] = own
            node = {"task": task, "attempt": attempt, "commit": commit, "outcome": outcome}
        else:
            [(source_run, commit)] = store.rows(
                "source_run, commit_id", "binding", "run = ? AND task = ?", run, task)
            [(attempt, outcome)] = store.rows(
                "attempt, outcome", "acceptance", "commit_id = ?", commit)
            node = {"task": task, "attempt": attempt, "commit": commit, "outcome": outcome,
                    "bound_from": source_run}
        into = store.rows("predecessor, kind, slot, parameter", "edge",
                          "run = ? AND task = ?", run, task)
        supplied = {p for p, kind, *_ in into if kind == "data" and p in succeeded}
        node["control_only"] = sorted({p for p, kind, *_ in into
                                       if kind == "control" and p not in supplied})
        nodes.append(node)
        for predecessor, kind, slot, parameter in into:
            if kind == "data" and predecessor in supplied:
                edges.append({"consumer": task, "input": parameter, "upstream": predecessor,
                              "upstream_slot": slot})
                if predecessor not in seen:
                    seen.add(predecessor)
                    pending.append(predecessor)
    return {
        "scope": "ORDINARY_ACCEPTED_TASK_DATA",
        "route": "engine",
        "ancestry": {
            "deployment": {"namespace": namespace, "incarnation": incarnation},
            "root": {"run": run, "revision": revision, "task": root},
            "nodes": sorted(nodes, key=lambda node: node["task"]),
            "edges": sorted(edges, key=lambda edge: (edge["consumer"], edge["input"])),
        },
    }


def check(root, flow, env, *, yaml, mixed=False):
    root.mkdir()
    source, manifest = root / "tasks.py", root / "dag.yaml"
    db, cas = root / "run.sqlite", root / "cas"
    cas.mkdir(mode=0o700)
    implementation, decorated, manifest_text = authoring_sources(mixed=mixed)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    paths = (source, manifest) if yaml else (source,)
    authoring = [source, "--yaml", manifest] if yaml else [source]
    (root / "mode").write_text("ok", encoding="utf-8")
    store = EngineStore(root, env, path=db)
    trust = ["--trust-codecs"] if mixed else []
    storage = ["--db", db, "--artifact-root", cas]

    def invoke(label, *args, code=0, error=None):
        result = command(label, [flow, *args], root, env, code=code, error=error)
        if code == 2:
            require(not result, f"{label} emitted a partial graph")
            return None
        return json.loads(result)

    invoke("accept producer only", "run", *authoring, *storage, *trust, "--run-id", "parent",
           "--max-attempts", "1", code=1)
    report = invoke("resume the named handoff", "resume", *authoring, *storage, *trust,
                    "--run-id", "parent")
    require(report["tasks"]["consumer"]["value"] == 42, "did not finish the exact named handoff")
    runs = ["parent"]
    if not mixed:
        # A linked run binds the parent's producer and re-executes its consumer.
        reply = json.loads(command(
            "linked consumer rerun",
            [*engine_rerun(flow, source, store, "consumer",
                           yaml=manifest if yaml else None, parent="parent"),
             "--artifact-root", cas, "--run-id", "linked"],
            root, env,
        ))
        require(reply["report"]["tasks"]["consumer"]["value"] == 42, "linked consumer differs")
        runs.append("linked")
    effects = {"producer": 1, "consumer": len(runs)}
    check_effects(root, effects)
    for path in paths:
        path.unlink()
    cas.rename(root / "cas-offline")

    read = ["catalog", "upstream"]
    before = store.snapshot()
    expected = {}
    for run in runs:
        [(attempt,)] = store.rows("attempt", "acceptance",
                                  "run = ? AND task = 'consumer' AND status = 'succeeded'", run)
        expected[run] = (attempt, expected_ancestry(store, run, "consumer"))
        require(invoke(f"read source- and store-free named ancestry of {run}", *read, db,
                       "consumer", attempt) == expected[run][1],
                f"{run}: named edge or accepted receipts were lost")
    consumer, ancestry = expected["parent"]
    producer = next(node["attempt"] for node in ancestry["ancestry"]["nodes"]
                    if node["task"] == "producer")
    unavailable = "ORDINARY_ANCESTRY_UNAVAILABLE"
    invoke("cross producer attempt into consumer", *read, db, "consumer", producer, code=2,
           error=unavailable)
    invoke("cross consumer attempt into producer", *read, db, "producer", consumer, code=2,
           error=unavailable)
    invoke("unknown attempt", *read, db, "consumer", "0" * 32, code=2, error=unavailable)
    # A producer root reads no data: its ancestry is itself.
    [own] = [node for node in ancestry["ancestry"]["nodes"] if node["task"] == "producer"]
    alone = invoke("producer root", *read, db, "producer", producer)
    require(alone["ancestry"]["nodes"] == [own] and alone["ancestry"]["edges"] == [],
            f"producer root has another ancestry: {alone}")
    for run, (attempt, graph) in expected.items():
        require(invoke("reread exact ancestry", *read, db, "consumer", attempt) == graph,
                f"{run}: ancestry changed on reread")
    require(store.snapshot() == before, "ancestry read changed the deployment")
    check_effects(root, effects)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-named-upstream-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, _ = install(root, wheel, env)
        for mixed in (False, True):
            for yaml in (False, True):
                check(root / f"{mixed}-{yaml}", flow, env, yaml=yaml, mixed=mixed)
    print(f"PASS installed ordinary Python and YAML exact named-slot ancestry: {wheel}")


if __name__ == "__main__":
    main()
