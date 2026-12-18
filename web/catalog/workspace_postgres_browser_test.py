"""Browse one PostgreSQL workspace catalog with the server and RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/catalog/workspace_postgres_browser_test.py WHEEL

The exact wheel, in a fresh virtual environment, runs four runs in one
dedicated PostgreSQL 16.4 database: two operator-approved four-task DAG runs,
the stock ordinary run and the dependent scalar materialization chain.
`flow catalog export-workspace-postgres` reads all of them through a
SELECT-only Unix-socket login in one read-only snapshot and seals one
generation. Refusals keep the previous head and leave the database dump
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
from workspace_browser_test import DAG, HEAD, member

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
from dependent_materialization import ASSET, SOURCE as CHAIN  # noqa: E402
from local_preview import require  # noqa: E402
from postgres_preview import Journey  # noqa: E402
from preview_matrix import POSTGRES_IMAGE  # noqa: E402

DATABASE = "workspace_catalog"
READER = "stopped_ancestry_reader"
UNAVAILABLE = "CATALOG_SELECTION_UNAVAILABLE"
RUNS = ("approved:adhoc", "approved:nightly", "local-materialization-v1", "local-preview-v1")


def produce(pg):
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    cwd = pg.root / DATABASE
    cwd.mkdir(mode=0o700)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    env = pg.flow_env(DATABASE)

    def flow(*argv, code=0, error=None):
        return pg.command(" ".join(map(str, argv[:2])), [pg.flow, *map(str, argv)], cwd=cwd, env=env,
                          code=code, error=error, timeout=120)

    dag = cwd / "dag.py"
    dag.write_text(DAG, encoding="utf-8")
    chain = cwd / "chain.py"
    chain.write_text(CHAIN, encoding="utf-8")
    flow("run", dag, "--postgres", "--workers", "2")
    materialized = json.loads(flow("materialize", chain, "--artifact-root", cas, "--postgres"))
    require(materialized, "materialization produced no report")
    for name in ("nightly", "adhoc"):
        approval = json.loads(flow("runs", "approve", dag, "--run", name, "--postgres"))["approval"]
        require(approval["state"] == "approved", f"{name} not approved")
    report = json.loads(flow("runs", "work", "--plan", "nightly", dag, "--plan", "adhoc", dag,
                             "--postgres", "--workers", "2"))
    for name in ("nightly", "adhoc"):
        tasks = report["runs"][name]["tasks"]
        require(len(tasks) == 4 and all(t["succeeded"] for t in tasks.values()), f"{name} incomplete")
    namespace, incarnation = pg.sql(
        DATABASE, "SELECT namespace || ' ' || incarnation FROM flow_native_v1.deployment").split()
    return cwd, {"namespace": namespace, "incarnation": incarnation}


def export(pg, profile_path, profile, destination, error=None):
    profile_path.write_text(json.dumps(profile), encoding="utf-8")
    out = pg.command("workspace export", [pg.flow, "catalog", "export-workspace-postgres", profile_path,
                                          destination], code=0 if error is None else 2, error=error)
    return None if error is not None else json.loads(out)


def check_export(catalog, deployment):
    root = json.loads((catalog / HEAD).read_text())
    [source] = root["workspace_sources"]
    inc = deployment["incarnation"]
    assert source["incarnation"] == inc and source["data_bindings"] == "retained-predecessors", source
    assert source["runs"] == len(RUNS) and source["receipts"] == 4 * 3 + 3, source
    assert root["native"]["incarnation"] == "multi-source"
    rows = {kind: [row for r in root["indexes"][kind] for row in member(catalog, r["ref"])]
            for kind in ("run", "task", "asset")}
    assert sorted(r["id"] for r in rows["run"]) == sorted(f"run/{inc}/{run}" for run in RUNS)
    assert len(rows["task"]) == 15 and len(root["indexes"]["task"]) == 2
    [asset] = rows["asset"]
    detail = member(catalog, asset["detail"])
    [partition] = detail["partitions"]
    [producer] = [e["target"] for e in detail["lineage"]]
    assert producer.startswith(f"task/{inc}/local-materialization-v1/"), producer
    tasks = {r["id"]: r for r in rows["task"]}
    report = member(catalog, tasks[f"task/{inc}/approved:nightly/report"]["detail"])
    upstream = sorted(e["target"] for e in report["lineage"])
    assert upstream == [f"task/{inc}/approved:nightly/enrich", f"task/{inc}/approved:nightly/extract"]
    assert all(e["kind"] == "declared" and e["confidence"] == "reported" for e in report["lineage"])
    hops = [f"task/{inc}/approved:nightly/{t}" for t in ("enrich", "clean", "extract")]
    return root, asset["id"], partition["key"], hops


def journey(pg, work):
    cwd, deployment = produce(pg)
    uid = provision_reader(pg, (DATABASE,), tables=None)
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True, mode=0o700)
    profile_path = cwd / "workspace.json"
    profile_path.touch(mode=0o600)
    profile = dict(version=1, socket_dir=str(pg.socket), socket_owner_uid=uid, port=5432,
                   database=DATABASE, reader_role=READER, **{
                       "namespace": deployment["namespace"],
                       "deployment_incarnation": deployment["incarnation"]})
    before = pg.snapshot(DATABASE)
    first = export(pg, profile_path, profile, catalog)
    raw = (catalog / HEAD).read_bytes()
    root, asset, key, hops = check_export(catalog, deployment)
    assert root["generation"] == first["generation"]
    generations = set((catalog / "generations").iterdir())
    # A stale incarnation or wrong role is refused; the head and pages stay.
    export(pg, profile_path, dict(profile, deployment_incarnation="0" * 32), catalog, error=UNAVAILABLE)
    export(pg, profile_path, dict(profile, reader_role="postgres"), catalog, error="CATALOG_SOURCE_FAILED")
    assert (catalog / HEAD).read_bytes() == raw and set((catalog / "generations").iterdir()) == generations
    # Republication reads a fresh snapshot and seals the same selected cut.
    again = export(pg, profile_path, profile, catalog)
    assert again["generation"] != first["generation"]
    replay, *_ = check_export(catalog, deployment)
    assert replay["native"]["read_cut"] == root["native"]["read_cut"]
    assert pg.snapshot(DATABASE) == before, "export modified logical database state"
    return (catalog / HEAD).read_bytes(), replay, asset, key, hops, deployment["incarnation"]


def browse(host, raw, root, asset, key, hops, inc):
    catalog = host / "catalog"
    old_run = f"run/{inc}/approved:adhoc"
    with sync_playwright() as pw, server(host) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            page = browser.new_page()
            requests = []
            page.on("request", lambda request: requests.append((request.method, request.url)))
            page.goto(url)
            expect(page.locator("#snapshot")).to_contain_text(root["workspace_sources"][0]["read_cut"])

            def find(kind, query, mode="exact"):
                page.get_by_label("Collection").select_option(kind)
                page.get_by_label("Match by").select_option(mode)
                page.locator("#lookup").fill(query)
                page.get_by_role("button", name="Find").click()

            requests.clear()
            find("run", old_run)
            page.locator("#results button", has_text=old_run).click()
            detail = page.locator("#detail")
            expect(detail).to_contain_text("Accepted task receipts in this run")
            run_pages = [r["ref"]["path"] for r in root["indexes"]["run"]]
            fetched = [u.removeprefix(url) for _, u in requests]
            assert len(fetched) == 2 and fetched[0] in run_pages, fetched

            find("run", f"run/{inc}/", mode="prefix")
            expect(page.locator("#results button")).to_have_count(4)
            find("task", f"task/{inc}/approved:nightly/", mode="prefix")
            expect(page.locator("#results button")).to_have_count(4)

            find("asset", asset)
            page.locator("#results button", has_text=asset).click()
            expect(detail).to_contain_text(key)

            find("task", f"task/{inc}/approved:nightly/report")
            page.locator("#results button", has_text="approved:nightly/report").click()
            expect(detail).to_contain_text("retained-predecessors")
            for target in hops:
                page.get_by_role("button", name=f"Inspect {target}").click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {target}")
            for back in reversed(hops[:-1]):
                page.locator("#back").click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {back}")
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
    print(f"PASS installed PostgreSQL {version} workspace catalog: four runs in one snapshot, refusals keep "
          f"the head, GET-only Chromium browsed runs/tasks/asset and three predecessor hops: {wheel}")


if __name__ == "__main__":
    main()
