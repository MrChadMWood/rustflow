"""Read exact supplied named-slot ancestry from an installed SQLite wheel."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_outputs import authoring_sources, native
from ordinary_placed_json_recovery import mutate_copy
from ordinary_rerun import check_effects, install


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
    files = {path: path.read_bytes() for path in paths}
    authoring = [source, "--yaml", manifest] if yaml else [source]
    mode = root / "mode"
    mode.write_text("ok", encoding="utf-8")
    storage = ["--db", db, "--artifact-root", cas]

    def invoke(label, *args, code=0):
        result = command(label, [flow, *args], root, env, code=code)
        if code == 2:
            require(not result, f"{label} emitted a partial graph")
            return None
        return json.loads(result)

    initial = invoke("accept producer only", "run", *authoring, *storage, "--max-attempts", "1", code=1)
    original_producer, = native(db)
    right = initial["tasks"]["producer"]["named_outputs"]["right"]["artifact"]
    blob = cas / right["workspace_id"] / ("blob-" + right["blob_digest"].removeprefix("sha256:"))
    backup = root / "accepted-right.bytes"
    blob.rename(backup)
    mode.unlink()
    for path in paths:
        path.unlink()
    invoke("repair without either authoring file", "artifact-restore", "producer", backup,
           *storage, "--slot", "right")
    for path, raw in files.items():
        path.write_bytes(raw)
    report = invoke("resume with repaired selected slot", "resume", *authoring, *storage)
    require(report["tasks"]["consumer"]["value"] == 42, "did not finish the exact named handoff")
    require(native(db)[1] == original_producer, "resume changed the original producer receipt")
    check_effects(root, {"producer": 1, "consumer": 1})
    for path in paths:
        path.unlink()
    cas.rename(root / "cas-offline")
    backup.unlink()

    # Compare to the accepted records independently of the ancestry response.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
        namespace, incarnation = reader.execute("SELECT namespace, incarnation FROM deployment").fetchone()
        rows = reader.execute(
            "SELECT task, id, commit_id, digest, run, revision, deployment "
            "FROM accepted JOIN attempt USING (run, revision, task, epoch) ORDER BY task"
        ).fetchall()
    require([row[0] for row in rows] == ["consumer", "producer"], "unexpected native accepted cut")
    consumer, producer = rows
    require(all(row[4:7] == consumer[4:7] for row in rows) and consumer[6] == incarnation,
            "fixture did not retain same-deployment receipts")
    read = ["catalog", "ordinary-upstream"]
    expected = {
        "scope": "ORDINARY_ACCEPTED_TASK_DATA",
        "ancestry": {
            "deployment": {"namespace": namespace, "incarnation": incarnation},
            "root": {"run": consumer[4], "revision": consumer[5], "task": "consumer"},
            "nodes": [
                {"task": task, "attempt": attempt, "commit": commit, "outcome": digest, "control_only": []}
                for task, attempt, commit, digest, *_ in rows
            ],
            "edges": [{"consumer": "consumer", "input": "value", "upstream": "producer",
                       "upstream_slot": "right"}],
        },
    }
    before = db_snapshot(db, ignore_empty_wal=True)
    require(invoke("read source- and CAS-free named ancestry", *read, db, "consumer",
                   consumer[1]) == expected, "named edge or original receipts were lost")
    invoke("cross producer attempt into consumer", *read, db, "consumer", producer[1], code=2)
    invoke("cross consumer attempt into producer", *read, db, "producer", consumer[1], code=2)
    invoke("producer is not the named consumer root", *read, db, "producer", producer[1], code=2)

    for name, sql, trigger in (
        ("crossed-consumer-slot",
         """UPDATE accepted SET named_input = CAST(replace(CAST(named_input AS TEXT),
                '"right"', '"left"') AS BLOB) WHERE task = 'consumer'""", None),
        ("missing-consumer-link",
         "UPDATE accepted SET named_input = NULL WHERE task = 'consumer'", None),
        ("bad-plan-slot",
         """UPDATE deployment SET ordinary_input_bindings = CAST(
                replace(CAST(ordinary_input_bindings AS TEXT), '"right"', '"unknown"') AS BLOB)""",
         "ordinary_input_bindings_immutable"),
        ("missing-stock-plan",
         "UPDATE deployment SET ordinary_input_bindings = NULL, ordinary_inputs_sealed = 0",
         "ordinary_input_bindings_immutable"),
    ):
        damaged = root / (name + ".sqlite")
        mutate_copy(db, damaged, sql, trigger=trigger)
        damaged.chmod(0o600)
        damaged_before = db_snapshot(damaged, ignore_empty_wal=True)
        invoke(name, *read, damaged, "consumer", consumer[1], code=2)
        require(db_snapshot(damaged, ignore_empty_wal=True) == damaged_before,
                f"{name} mutated retained evidence")
    require(invoke("reread exact ancestry", *read, db, "consumer", consumer[1]) == expected
            and db_snapshot(db, ignore_empty_wal=True) == before, "ancestry read changed original history")
    check_effects(root, {"producer": 1, "consumer": 1})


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
