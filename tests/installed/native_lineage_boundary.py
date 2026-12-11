"""Check the evidence boundary for stock SQLite native asset lineage."""

import json
import os
import subprocess
import sys
import tempfile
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


if __name__ == "__main__":
    flow = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="native-lineage-boundary-") as scratch:
        journey(flow, Path(scratch))
    print("Stock SQLite: three DATA hops as ordinary results; exact one-hop asset retained offline; "
          "a longer byte-input materialization chain and crossed/missing catalog selections refused.")
