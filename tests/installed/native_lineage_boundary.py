"""Check the evidence boundary for stock SQLite native asset lineage.

Without options: an old-route asset chain and its single-run catalog. With
`--transitive`: the receipt lineage and impact of an execution-engine run in
its workspace export (`receipt_journey`)."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402


ASSET = "sales:totals"
HEADER = "from flow_sdk.local import task\n\n"
MATERIALIZER = """\
@task(inputs={"value": "prepare"}, assets=["sales:totals"])
def totals(value):
    return value + b"4"
"""
SOURCE = """\
@task
def raw():
    return b"1"

@task(inputs={"value": "raw"})
def clean(value):
    return value + b"2"

@task(inputs={"value": "clean"})
def prepare(value):
    return value + b"3"

"""
RUN = "crisscross"
HEAD = "catalog-v1.json"
CRISSCROSS = HEADER + """\
@task
def Raw():
    return b"same"

@task
def raw():
    return b"same"

@task(inputs={"source_data": "Raw"}, after=["raw"])
def Mid(source_data):
    return source_data + b" mid"

@task(inputs={"source_data": "raw"}, after=["Raw"])
def mid(source_data):
    return source_data + b" mid"

@task(inputs={"clean_data": "Mid"}, after=["mid"])
def Sink(clean_data):
    return clean_data + b" sink"

@task(inputs={"clean_data": "mid"}, after=["Mid"])
def sink(clean_data):
    return clean_data + b" sink"
"""
EDGES = {
    ("Raw", "Mid", "source_data"), ("Mid", "Sink", "clean_data"),
    ("raw", "mid", "source_data"), ("mid", "sink", "clean_data"),
}


def journey(flow, work):
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def call(*args, error=None):
        result = subprocess.run(
            [flow, *args], cwd=work, env=env, capture_output=True, timeout=30,
        )
        if error is not None:
            assert result.returncode and not result.stdout and error in result.stderr, result
            return
        assert result.returncode == 0 and not result.stderr, result
        return json.loads(result.stdout)

    chain = work / "chain.py"
    chain.write_text(HEADER + SOURCE + MATERIALIZER, encoding="utf-8")
    leaf_input = work / "direct.py"
    leaf_input.write_text(
        HEADER + '@task\ndef prepare():\n    return b"123"\n\n' + MATERIALIZER,
        encoding="utf-8",
    )
    run_db, asset_db, refused_db = (work / name for name in ("run.db", "asset.db", "refused.db"))
    run_cas, asset_cas, refused_cas = (work / name for name in ("run-cas", "asset-cas", "refused-cas"))
    catalog = work / "catalog"
    for directory in (run_cas, asset_cas, catalog):
        directory.mkdir(mode=0o700)

    # The full DAG accepts ordinary results, even with an asset declared.
    call("run", chain, "--db", run_db, "--artifact-root", run_cas)
    call(
        "materialize", chain, "--db", refused_db, "--artifact-root", refused_cas,
        error=b"materialize supports data inputs only on the producer",
    )
    assert not refused_db.exists() and not refused_cas.exists()

    published = call("materialize", leaf_input, "--db", asset_db, "--artifact-root", asset_cas)
    original = published["producer"]["materialization"]
    for path in (chain, leaf_input, run_cas, asset_cas):
        path.rename(path.with_name(path.name + "-offline"))

    # Equal accepted bytes in the two stores do not make the ordinary result
    # the selected materialization, or give the asset a transitive proof.
    retained_run = call("inspect", "--db", run_db)
    assert retained_run["tasks"]["totals"]["artifact"] == original["artifact"]
    for task in ("raw", "clean", "prepare", "totals"):
        assert retained_run["tasks"][task]["status"] == "succeeded"
    assert call("inspect-materialization", ASSET, "--db", asset_db)["materialization"] == original

    export = ("catalog", "export-sqlite")
    call(*export, asset_db, catalog, "local-materialization-v1", ASSET)
    head = catalog / "catalog-v1.json"
    pinned = head.read_bytes()
    root = json.loads(pinned)
    [index] = root["indexes"]["asset"]
    [row] = json.loads((catalog / index["ref"]["path"]).read_bytes())["data"]
    detail = json.loads((catalog / row["detail"]["path"]).read_bytes())["data"]
    assert detail["partitions"][0]["version"] == original["id"]
    assert detail["lineage"] is None and root["observation"] is None
    for db, run, asset in (
        (run_db, "local-preview-v1", ASSET),
        (asset_db, "local-materialization-v1", "sales:missing"),
    ):
        call(*export, db, catalog, run, asset, error=b"CATALOG_SELECTION_UNAVAILABLE")
        assert head.read_bytes() == pinned


def receipt_journey(flow, work):
    """Run the crisscross DAG on the execution engine, publish it with
    `export-workspace` and check every receipt's supplied DATA lineage and
    impact in the sealed generation against the engine's own rows, with
    the source and artifact root offline. Returns the export directory, the
    engine's receipts by task and the successor generation's head."""
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def call(*args, error=None):
        result = subprocess.run([flow, *args], cwd=work, env=env, capture_output=True, timeout=60)
        if error is not None:
            assert result.returncode and not result.stdout and error in result.stderr, result
            return None
        assert result.returncode == 0 and not result.stderr, result
        return json.loads(result.stdout)

    source, db, cas, directory = (work / name for name in ("crisscross.py", "run.db", "cas", "catalog"))
    source.write_text(CRISSCROSS, encoding="utf-8")
    cas.mkdir(mode=0o700)
    directory.mkdir(mode=0o700)
    report = call("run", source, "--db", db, "--artifact-root", cas, "--run-id", RUN)
    assert report["route"] == "engine" and report["run"] == RUN and report["state"] == "succeeded", report
    for task in ("Raw", "Mid", "Sink"):
        upper, lower = (report["tasks"][name] for name in (task, task.lower()))
        assert upper["state"] == lower["state"] == "succeeded"
        # Equal bytes on both paths: equal outcomes do not make a DATA edge.
        assert upper["outputs"]["return"]["digest"] == lower["outputs"]["return"]["digest"]
    for path in (source, cas):
        path.rename(path.with_name(path.name + "-offline"))
    uri = db.as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        receipts = {task: dict(attempt=attempt, commit=commit, outcome=outcome, revision=revision)
                    for task, attempt, commit, outcome, revision in connection.execute(
                        "SELECT task, attempt, commit_id, outcome, revision FROM acceptance "
                        "JOIN invocation USING (run, task) WHERE run = ? AND status = 'succeeded'",
                        (RUN,))}
        data = set(connection.execute(
            "SELECT predecessor, task, parameter FROM edge WHERE run = ? AND kind = 'data'", (RUN,)))
        control = set(connection.execute(
            "SELECT predecessor, task FROM edge WHERE run = ? AND kind = 'control'", (RUN,)))
        [(incarnation,)] = connection.execute("SELECT incarnation FROM deployment")
    assert len(receipts) == 6 and data == EDGES and len(control) == 4, (receipts, data, control)
    [revision] = {r["revision"] for r in receipts.values()}
    before = db.read_bytes()
    head = directory / HEAD

    # The old single-run export reads old-route stores only; it names the
    # engine's surface and writes nothing.
    call("catalog", "export-sqlite", db, directory, RUN, "--receipt-lineage", incarnation, revision,
         error=b"CATALOG_ENGINE_SOURCE")
    assert not any(directory.iterdir())

    published = call("catalog", "export-workspace", directory, db)
    first = Export(directory)
    assert first.generation == published["generation"] and first.data["format"]["version"] == "2.3"
    [cut] = first.data["cut"]["sources"]
    assert cut["deployment"]["id"] == incarnation and cut["input_route"] == "ordinary_inputs"
    assert first.data["collections"]["assets"]["total"] == 0
    [run] = first.collection("runs")
    assert (run["id"], run["status"]) == (RUN, "succeeded")
    invocations = {i["task"]: i for i in first.related(run, "invocations")}
    assert sorted(invocations) == sorted(receipts)
    upstream, downstream = set(), set()
    # An engine outcome is published as the deployment's keyed outcome ID,
    # never as the receipt's raw digest; equal outcomes share one ID.
    outcome_ids = {}
    for task, receipt in receipts.items():
        node = invocations[task]
        assert node["status"] == "succeeded" and node["revision"] == revision
        assert (node["accepted_attempt"]["id"], node["commit"]) == (receipt["attempt"], receipt["commit"])
        keyed = node["outcome_digest"]
        assert len(keyed) == 32 and all(c in "0123456789abcdef" for c in keyed), keyed
        assert keyed != receipt["outcome"]
        assert outcome_ids.setdefault(receipt["outcome"], keyed) == keyed
        receipt["outcome_id"] = keyed
        for edge in first.related(node, "inputs"):
            assert edge["to"]["task"] == task and edge["to_commit"] == receipt["commit"]
            assert edge["from_commit"] == receipts[edge["from"]["task"]]["commit"]
            upstream.add((edge["from"]["task"], task, edge["evidence"]["parameter"]))
        for edge in first.related(node, "consumers"):
            assert edge["from"]["task"] == task and edge["from_commit"] == receipt["commit"]
            assert edge["to_commit"] == receipts[edge["to"]["task"]]["commit"]
            downstream.add((task, edge["to"]["task"], edge["evidence"]["parameter"]))
    # Each consumer had another successful equal-byte predecessor. Neither
    # the control dependency nor the display collision supplies that input.
    assert upstream == downstream == EDGES

    # A refused export keeps the pinned head and every sealed file.
    sealed = {p.relative_to(directory): p.read_bytes() for p in directory.rglob("*") if p.is_file()}
    call("catalog", "export-workspace", directory, db, db, error=b"CATALOG_SELECTION_UNAVAILABLE")
    assert {p.relative_to(directory): p.read_bytes() for p in directory.rglob("*") if p.is_file()} == sealed
    # Republishing the unchanged database names the served generation and
    # writes nothing; other options seal the same cut in a successor.
    again = call("catalog", "export-workspace", directory, db)
    assert again["unchanged"] and again["generation"] == first.generation
    assert {p.relative_to(directory): p.read_bytes() for p in directory.rglob("*") if p.is_file()} == sealed
    successor = call("catalog", "export-workspace", directory, db, "--failure-messages")
    next_root = Export(directory)
    assert successor["generation"] != first.generation and successor["cut"] == published["cut"]
    assert next_root.data["previous_generation"] == first.generation
    next_head = head.read_bytes()
    # A stopped browser starts on the original, then the pointer turns over.
    head.write_bytes(sealed[Path(HEAD)])
    assert db.read_bytes() == before
    db.rename(db.with_name(db.name + "-offline"))
    print(f"Engine receipt cut {published['cut']}; first generation {first.generation}; "
          f"successor {successor['generation']}; {len(receipts)} exact receipts, {len(EDGES)} DATA pairs")
    return first, receipts, next_head


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("flow", type=Path)
    parser.add_argument("--transitive", action="store_true")
    args = parser.parse_args()
    flow = args.flow.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="native-lineage-boundary-") as scratch:
        if args.transitive:
            receipt_journey(flow, Path(scratch))
        else:
            journey(flow, Path(scratch))
            print("Stock SQLite: three DATA hops as ordinary results; exact one-hop asset retained offline; "
                  "a longer byte-input materialization chain and crossed/missing catalog selections refused.")
