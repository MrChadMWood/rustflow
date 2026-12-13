"""Publish exact SQLite named-output ancestry and browse it over static GETs."""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from ordinary_ancestry_browser_test import HEAD, browse, member

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))
from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_fanout import fanout_sources
from ordinary_named_outputs import authoring_sources, native
from ordinary_placed_json_recovery import mutate_copy
from ordinary_rerun import check_effects, install

RUN = "local-preview-v1"


def check(root, flow, env, *, yaml, fanout, mixed):
    private = root / "private"
    private.mkdir(parents=True, mode=0o700)
    cas = private / "cas"
    cas.mkdir(mode=0o700)
    source, manifest, db = (private / name for name in ("tasks.py", "dag.yaml", "run.sqlite"))
    sources = fanout_sources if fanout else authoring_sources
    implementation, decorated, manifest_text = sources(mixed=mixed)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    store = ["--db", db, "--artifact-root", cas]
    authoring = [source, "--yaml", manifest] if yaml else [source]
    (private / "mode").write_text("ok", encoding="utf-8")
    command("accept producer only", [flow, "run", *authoring, *store, "--max-attempts", "1"],
            private, env, code=1)
    producer, = native(db)
    assert producer[:1] == ("producer",) and producer[2:] == (1, 1, None)
    (private / "mode").unlink()
    command("resume named consumers", [flow, "resume", *authoring, *store, "--workers", "2"], private, env)
    consumers = {"consumer": ("value", "right")}
    if fanout:
        consumers["a_left"] = ("label", "left")
    check_effects(private, dict.fromkeys(("producer", *consumers), 1))
    receipts = {row[0]: row for row in native(db)}
    assert receipts.pop("producer") == producer and receipts.keys() == consumers.keys()
    source.unlink()
    if yaml:
        manifest.unlink()
    cas.rename(private / "offline-cas")
    before = db_snapshot(db, ignore_empty_wal=True)
    missing = private / "no-seal.sqlite"
    mutate_copy(db, missing, "UPDATE deployment SET ordinary_input_bindings=NULL, ordinary_inputs_sealed=0",
                trigger="ordinary_input_bindings_immutable")
    missing.chmod(0o600)

    published = []
    for task, (parameter, slot) in consumers.items():
        _, commit, succeeded, named_bundle, named_input = receipts[task]
        assert succeeded == 1 and named_bundle == 0
        link = json.loads(named_input)
        exact = link["consumer"]
        upstream = link["producer"]["completion"]
        assert exact["commit"] == commit and upstream["commit"] == producer[1]
        attempt = exact["fence"]["attempt"]
        trace = json.loads(command("read exact ordinary ancestry",
                                   [flow, "catalog", "ordinary-upstream", db, task, attempt],
                                   private, env))["ancestry"]
        assert trace["edges"] == [{"consumer": task, "input": parameter, "upstream": "producer",
                                   "upstream_slot": slot}]
        assert trace["root"] == exact["fence"]["invocation"]
        assert trace["nodes"] == [
            dict(task=completion["fence"]["invocation"]["task"], attempt=completion["fence"]["attempt"],
                 commit=completion["commit"], outcome=completion["outcome"], control_only=[])
            for completion in (exact, upstream)
        ]
        document_root = root / task
        destination = document_root / "catalog"
        destination.mkdir(parents=True)
        args = [flow, "catalog", "export-sqlite", db, destination]
        pins = ["--ordinary-ancestry", trace["root"]["revision"], task, attempt]
        result = json.loads(command("publish exact named ancestry", [*args, RUN, *pins], private, env))
        head = (destination / HEAD).read_bytes()
        cut = json.loads(head)
        assert cut["native"] == result["native"] and cut["generation"] == result["generation"]
        assert cut["observation"] is None and cut["archives"] == [] and cut["indexes"]["asset"] == []
        assert (destination / "generations" / cut["generation"] / "root.json").read_bytes() == head
        index, = cut["indexes"]["run"]
        row, = member(destination, index["ref"])
        detail = member(destination, row["detail"])
        assert detail["ordinary_ancestry"] == trace and detail["lineage"] is None
        sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

        def refuse(label, argv):
            assert not command(label, argv, private, env, code=2)
            assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

        crossed = next((json.loads(row[-1])["consumer"]["fence"]["attempt"]
                        for name, row in receipts.items() if name != task), upstream["fence"]["attempt"])
        for wrong in (crossed, "missing-attempt"):
            refuse("wrong accepted attempt", [*args, RUN, *pins[:-1], wrong])
        refuse("wrong run", [*args, "missing-run", *pins])
        refuse("wrong revision", [*args, RUN, pins[0], "sha256:" + "0" * 64, task, attempt])
        refuse("wrong task", [*args, RUN, *pins[:2], "no-task", attempt])
        refuse("producer has no consumer binding",
               [*args, RUN, *pins[:2], "producer", upstream["fence"]["attempt"]])
        refuse("missing sealed binding",
               [flow, "catalog", "export-sqlite", missing, destination, RUN, *pins])
        for extra in (["unused:asset"], ["--invocations", "rev/task"], ["--observation", "a", "b", "c"],
                      ["--supplied-inputs", "asset", "materialization", "commit"], pins):
            refuse("mixed or duplicate mode", [*args, RUN, *extra, *pins])
        refuse("literal option injection", [*args, RUN, "--", *pins])

        published.append((document_root, trace, cut, (index["ref"]["path"], row["detail"]["path"]),
                          f"producer (slot {slot}) → {task} ({parameter})"))
    assert len({cut["native"]["read_cut"] for _, _, cut, _, _ in published}) == len(consumers)
    assert db_snapshot(db, ignore_empty_wal=True) == before
    # Remove the retained private workspace from its original locator before starting static HTTP.
    private.rename(root / "offline")
    for directory, trace, cut, pages, label in published:
        browse(directory, trace, cut, pages, edge_labels=(label,))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-stopped-named-ancestry-") as scratch:
        root = Path(scratch).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, _ = install(root, wheel, env)
        for mixed in (False, True):
            for yaml in (False, True):
                for fanout in (False, True):
                    check(root / f"{mixed=}-{yaml=}-{fanout=}", flow, env,
                          yaml=yaml, fanout=fanout, mixed=mixed)
    print("SQLite Python/YAML named pair and fanout, JSON and mixed codecs: exact stopped GET-only ancestry passed")


if __name__ == "__main__":
    main()
