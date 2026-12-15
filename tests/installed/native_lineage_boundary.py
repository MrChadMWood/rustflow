"""Check the evidence boundary for stock SQLite native asset lineage."""

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path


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
RUN = "local-preview-v1"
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


def read_member(directory, root, ref, type_):
    data = (directory / ref["path"]).read_bytes()
    assert len(data) == ref["size"] and hashlib.sha256(data).hexdigest() == ref["sha256"]
    page = json.loads(data)
    assert page == dict(format=root["format"], generation=root["generation"], kind="run",
                        type=type_, data=page["data"])
    return page["data"]


def receipt_journey(flow, work):
    """Validate real export contents independently before handing off static files."""
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def call(*args, error=None):
        result = subprocess.run([flow, *args], cwd=work, env=env, capture_output=True, timeout=30)
        if error is not None:
            assert result.returncode and not result.stdout and error in result.stderr, result
            return
        assert result.returncode == 0 and not result.stderr, result
        return json.loads(result.stdout)

    source, db, cas, directory = (work / name for name in ("crisscross.py", "run.db", "cas", "catalog"))
    source.write_text(CRISSCROSS, encoding="utf-8")
    cas.mkdir(mode=0o700)
    directory.mkdir(mode=0o700)
    report = call("run", source, "--db", db, "--artifact-root", cas)
    for task in ("Raw", "Mid", "Sink"):
        upper, lower = (report["tasks"][name] for name in (task, task.lower()))
        assert upper["status"] == lower["status"] == "succeeded"
        assert upper["artifact"] == lower["artifact"]
    for path in (source, cas):
        path.rename(path.with_name(path.name + "-offline"))
    uri = db.as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        receipts = connection.execute(
            "SELECT task, id, commit_id, digest, revision, deployment FROM accepted "
            "JOIN attempt USING (run, revision, task, epoch) ORDER BY task"
        ).fetchall()
    assert len(receipts) == 6
    [(revision, incarnation)] = sorted({tuple(row[-2:]) for row in receipts})
    before = db.read_bytes()
    head = directory / "catalog-v1.json"
    def export(*args, error=None):
        return call("catalog", "export-sqlite", *args, error=error)

    argv = (db, directory, RUN, "--receipt-lineage", incarnation, revision)
    published = export(*argv)
    root = json.loads(head.read_bytes())
    assert root["generation"] == published["generation"] and root["native"] == published["native"]
    assert root["native"]["incarnation"] == incarnation and root["observation"] is None
    assert not root["indexes"]["asset"] and not root["archives"]
    [range_] = root["indexes"]["run"]
    [row] = read_member(directory, root, range_["ref"], "index")
    run = read_member(directory, root, row["detail"], "detail")
    assert run["lineage"] is None and run["receipt_lineage"]["revision"] == revision
    entries = run["receipt_lineage"]["entries"]
    assert len(entries) == len(receipts)
    upstream, downstream = set(), set()
    for (task, attempt, commit, outcome, _, _), entry in zip(receipts, entries, strict=True):
        pin = dict(task=task, attempt=attempt, commit=commit, outcome=outcome)
        assert entry["label"] == task.lower() and entry["pin"] == pin
        point = read_member(directory, root, entry["detail"], "receipt-lineage")
        assert point["pin"] == pin and point["invocation"] == dict(run=RUN, revision=revision, task=task)
        upstream.update((edge["task"], task, edge["input"]) for edge in point["upstream"])
        downstream.update((task, edge["task"], edge["input"]) for edge in point["downstream"])
    # Each consumer had another successful equal-byte predecessor. Neither
    # the control dependency nor the display collision supplies that input.
    assert upstream == downstream == EDGES

    sealed = {p.relative_to(directory): p.read_bytes() for p in directory.rglob("*.json")}
    unavailable = b"CATALOG_SELECTION_UNAVAILABLE"
    for bad in ((db, directory, "another-run", "--receipt-lineage", incarnation, revision),
                (*argv[:-2], "other-incarnation", revision),
                (*argv[:-1], "sha256:" + "0" * 64)):
        export(*bad, error=unavailable)
    for bad in ((*argv, "--receipt-lineage", incarnation, revision),
                (db, directory, RUN, ASSET, *argv[3:])):
        export(*bad, error=b"arguments")

    # Cross a binding to a *valid control-only predecessor* on a disposable
    # database copy. Original invocation's admission digest must still refuse.
    damaged = work / "crisscross-damaged.db"
    with (closing(sqlite3.connect(uri, uri=True)) as original,
          closing(sqlite3.connect(damaged)) as copy, copy):
        original.backup(copy)
        name = "ordinary_input_bindings_immutable"
        [trigger] = copy.execute("SELECT sql FROM sqlite_schema WHERE name = ?", (name,)).fetchone()
        [raw] = copy.execute("SELECT ordinary_input_bindings FROM deployment").fetchone()
        crossed = json.loads(raw)
        crossed["bindings"]["Mid"]["source_data"] = "raw"
        copy.execute(f"DROP TRIGGER {name}")
        copy.execute("UPDATE deployment SET ordinary_input_bindings = ?",
                     (json.dumps(crossed, separators=(",", ":")).encode(),))
        copy.execute(trigger)
    damaged.chmod(0o600)
    export(damaged, *argv[1:], error=unavailable)
    assert {p.relative_to(directory): p.read_bytes() for p in directory.rglob("*.json")} == sealed
    successor = export(*argv)
    assert successor["generation"] != root["generation"] and successor["native"] == root["native"]
    next_head = head.read_bytes()
    # Stopped browser starts on the original, then turns the pointer over.
    head.write_bytes(sealed[Path(head.name)])
    assert db.read_bytes() == before
    db.rename(db.with_name(db.name + "-offline"))
    print(f"Native receipt cut {root['native']}; first generation {root['generation']}; "
          f"successor {successor['generation']}; {len(receipts)} exact receipts, {len(EDGES)} DATA pairs")
    return root, next_head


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
