"""Browse one PostgreSQL workspace catalog with the server and RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/catalog/workspace_postgres_browser_test.py WHEEL

The exact wheel, in a fresh virtual environment, runs two operator-approved
four-task DAG runs in one PostgreSQL 16.4 database and the stock ordinary run
and dependent scalar materialization chain in their own dedicated databases.
`flow catalog export-workspace-postgres` reads every run of the three through
SELECT-only Unix-socket logins, each database in one read-only snapshot, and
seals one generation. Refusals keep the previous head and leave the database dump
unchanged. With the container stopped, Chromium on a plain static server
searches runs and tasks, opens the materialized asset, traverses three
retained predecessor hops and looks up one old run with exactly one index
shard and one detail page.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

from browser_test import server
from ordinary_ancestry_browser_test import provision_reader
from playwright.sync_api import expect, sync_playwright
from workspace_browser_test import DAG, HEAD, collection, listing, resource

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
from dependent_materialization import ASSET, SOURCE as CHAIN  # noqa: E402
from local_preview import require  # noqa: E402
from postgres_preview import Journey  # noqa: E402
from preview_matrix import POSTGRES_IMAGE  # noqa: E402

DATABASES = ("ws_approved", "ws_chain", "ws_stock")
READER = "stopped_ancestry_reader"
UNAVAILABLE = "CATALOG_SELECTION_UNAVAILABLE"


def produce(pg):
    """Stock routes need a dedicated database each; approved runs share one."""
    cwd = pg.root / "authoring"
    cwd.mkdir(mode=0o700)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    dag = cwd / "dag.py"
    dag.write_text(DAG, encoding="utf-8")
    chain = cwd / "chain.py"
    chain.write_text(CHAIN, encoding="utf-8")

    def flow(db, *argv):
        return json.loads(pg.command(" ".join(map(str, argv[:2])), [pg.flow, *map(str, argv)], cwd=cwd,
                                     env=pg.flow_env(db), timeout=120))

    for db in DATABASES:
        pg.sql("postgres", f"CREATE DATABASE {db}")
    flow("ws_chain", "materialize", chain, "--artifact-root", cas, "--postgres")
    flow("ws_stock", "run", dag, "--postgres", "--workers", "2")
    for name in ("nightly", "adhoc"):
        approval = flow("ws_approved", "runs", "approve", dag, "--run", name, "--postgres")["approval"]
        require(approval["state"] == "approved", f"{name} not approved")
    report = flow("ws_approved", "runs", "work", "--plan", "nightly", dag, "--plan", "adhoc", dag,
                  "--postgres", "--workers", "2")
    for name in ("nightly", "adhoc"):
        tasks = report["runs"][name]["tasks"]
        require(len(tasks) == 4 and all(t["succeeded"] for t in tasks.values()), f"{name} incomplete")
    deployments = {}
    for db in DATABASES:
        namespace, incarnation = pg.sql(
            db, "SELECT namespace || ' ' || incarnation FROM flow_native_v1.deployment").split()
        deployments[db] = {"namespace": namespace, "incarnation": incarnation}
    return cwd, deployments


def export(pg, destination, profiles, error=None):
    out = pg.command("workspace export", [pg.flow, "catalog", "export-workspace-postgres", destination,
                                          *profiles], code=0 if error is None else 2, error=error)
    return None if error is not None else json.loads(out)


def check_export(catalog, deployments):
    root = json.loads((catalog / HEAD).read_text())
    data = root["data"]
    inc = {db: d["incarnation"] for db, d in deployments.items()}
    cuts = data["cut"]["sources"]
    assert [s["deployment"]["id"] for s in cuts] == sorted(inc.values())
    by = {s["deployment"]["id"]: s for s in cuts}
    assert all(s["input_route"] == "retained_predecessors" and s["backend"] == "postgres" for s in cuts)
    assert by[inc["ws_approved"]]["counts"]["runs"] == 2 and by[inc["ws_approved"]]["counts"]["invocations"] == 8
    assert by[inc["ws_stock"]]["counts"]["runs"] == 1 and by[inc["ws_stock"]]["counts"]["invocations"] == 4
    runs = collection(catalog, root, "runs")
    assert sorted((r["deployment"]["id"], r["id"]) for r in runs) == sorted([
        (inc["ws_approved"], "approved:adhoc"), (inc["ws_approved"], "approved:nightly"),
        (inc["ws_stock"], "local-preview-v1"), (inc["ws_chain"], "local-materialization-v1")])
    invocations = collection(catalog, root, "invocations")
    assert len(invocations) == 8 + 4 + by[inc["ws_chain"]]["counts"]["invocations"]
    workers = collection(catalog, root, "workers")
    assert {w["deployment"]["id"] for w in workers} == set(inc.values())
    assets = collection(catalog, root, "assets")
    assert assets, "the accepted materialization is not listed"
    asset = assets[0]
    # This route keeps no human key: the native binding is the asset ID.
    assert asset["key"] is None and asset["id"].startswith("asset_binding:sha256:") and asset["partitioning"] is None
    rows = listing(catalog, asset["links"]["materializations"])
    assert all(m["partition_key"] is None for m in rows)
    assert all(m["producer"]["run"] == "local-materialization-v1"
               and m["producer"]["deployment"] == inc["ws_chain"] for m in rows)
    nightly = [i for i in invocations if i["run"]["id"] == "approved:nightly"]
    revision = nightly[0]["revision"]
    ref = lambda task: {"type": "invocation", "deployment": inc["ws_approved"], "run": "approved:nightly",
                        "revision": revision, "task": task}
    report = resource(catalog, root, "invocations", "report", ref("report"))
    edges = listing(catalog, report["links"]["inputs"])
    assert sorted(e["from"]["task"] for e in edges) == ["enrich", "extract"], edges
    assert all(e["layer"] == "declared" and e["evidence"] == {"kind": "predecessor"} for e in edges)
    hops = [ref(t) for t in ("enrich", "clean", "extract")]
    return root, asset["id"], rows[0]["coordinate"], hops


def journey(pg, work):
    cwd, deployments = produce(pg)
    uid = provision_reader(pg, DATABASES, tables=None)
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True, mode=0o700)
    profiles = []
    for db in DATABASES:
        path = cwd / f"{db}.json"
        path.touch(mode=0o600)
        profile = dict(version=1, socket_dir=str(pg.socket), socket_owner_uid=uid, port=5432, database=db,
                       reader_role=READER, namespace=deployments[db]["namespace"],
                       deployment_incarnation=deployments[db]["incarnation"])
        path.write_text(json.dumps(profile), encoding="utf-8")
        profiles.append((path, profile))
    paths = [path for path, _ in profiles]
    before = {db: pg.snapshot(db) for db in DATABASES}
    first = export(pg, catalog, paths)
    raw = (catalog / HEAD).read_bytes()
    root, asset, key, hops = check_export(catalog, deployments)
    assert root["generation"] == first["generation"]
    generations = set((catalog / "generations").iterdir())
    # One stale incarnation, a wrong role or a duplicate refuses the whole
    # export; the head and pages stay.
    stale = cwd / "stale.json"
    stale.touch(mode=0o600)
    stale.write_text(json.dumps(dict(profiles[0][1], deployment_incarnation="0" * 32)), encoding="utf-8")
    export(pg, catalog, [*paths[1:], stale], error=UNAVAILABLE)
    role = cwd / "role.json"
    role.touch(mode=0o600)
    role.write_text(json.dumps(dict(profiles[0][1], reader_role="postgres")), encoding="utf-8")
    export(pg, catalog, [role, *paths[1:]], error="CATALOG_SOURCE_FAILED")
    export(pg, catalog, [*paths, paths[0]], error=UNAVAILABLE)
    assert (catalog / HEAD).read_bytes() == raw and set((catalog / "generations").iterdir()) == generations
    # Republication reads fresh snapshots and seals the same selected cut.
    again = export(pg, catalog, list(reversed(paths)))
    assert again["generation"] != first["generation"]
    replay, *_ = check_export(catalog, deployments)
    assert replay["data"]["cut"]["digest"] == root["data"]["cut"]["digest"]
    for db in DATABASES:
        assert pg.snapshot(db) == before[db], f"export modified {db}"
    old = deployments["ws_approved"]["incarnation"]
    return (catalog / HEAD).read_bytes(), replay, asset, key, hops, old


def browse(host, raw, root, asset, key, hops, inc):
    catalog = host / "catalog"
    label = lambda ref: f"{ref['task']} in {ref['run']} @ {ref['deployment']}"
    with sync_playwright() as pw, server(host) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            page = browser.new_page()
            requests = []
            page.on("request", lambda request: requests.append((request.method, request.url)))
            page.goto(url)
            for source in root["data"]["cut"]["sources"]:
                expect(page.locator("#snapshot")).to_contain_text(source["read_cut"])

            def find(kind, query, mode="exact"):
                page.get_by_label("Collection").select_option(kind)
                page.get_by_label("Match by").select_option(mode)
                page.locator("#lookup").fill(query)
                page.get_by_role("button", name="Find").click()

            # One old run: its derived shard, resource and first relation page.
            requests.clear()
            find("run", "approved:adhoc")
            page.locator("#results button", has_text=f"approved:adhoc @ {inc}").click()
            detail = page.locator("#detail")
            expect(detail).to_contain_text("Invocations in this run")
            shards = [r["ref"]["path"] for r in root["data"]["derived"]["id_index"]["runs"]]
            fetched = [u.removeprefix(url) for _, u in requests]
            assert len(fetched) == 3 and fetched[0] in shards, fetched

            find("run", "approved:", mode="prefix")
            expect(page.locator("#results button")).to_have_count(2)
            find("task", "report")
            expect(page.locator("#results button")).to_have_count(3)

            find("asset", asset)
            page.locator("#results button", has_text=asset).click()
            expect(detail).to_contain_text(key)

            find("task", "report")
            page.locator("#results button", has_text=f"report in approved:nightly @ {inc}").click()
            expect(detail).to_contain_text("retained_predecessors")
            for target in hops:
                page.get_by_role("button", name=f"Inspect {label(target)}").first.click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {target['task']}")
            for back in reversed(hops[:-1]):
                page.locator("#back").click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {back['task']}")
            assert requests and all(m == "GET" and u.startswith(url) for m, u in requests), requests
        finally:
            browser.close()
    assert (catalog / HEAD).read_bytes() == raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a compatible external wheel and cached Docker image")
    with tempfile.TemporaryDirectory(prefix="rf-ws-pg-") as directory:
        pg = Journey(Path(directory), Path(docker))
        pg.install(wheel)
        work = Path(directory) / "static"
        work.mkdir(mode=0o700)
        with pg.server(args.image) as version:
            raw, root, asset, key, hops, inc = journey(pg, work)
        # The PostgreSQL server and every RustFlow process are stopped here.
        browse(work / "http", raw, root, asset, key, hops, inc)
    print(f"PASS installed PostgreSQL {version} workspace catalog: four runs from three databases, refusals keep "
          f"the head, GET-only Chromium browsed runs/tasks/asset and three predecessor hops: {wheel}")


if __name__ == "__main__":
    main()
