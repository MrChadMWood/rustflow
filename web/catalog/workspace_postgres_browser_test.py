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
from workspace_browser_test import DAG, HEAD, member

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
    inc = {db: d["incarnation"] for db, d in deployments.items()}
    assert [s["incarnation"] for s in root["workspace_sources"]] == sorted(inc.values())
    by = {s["incarnation"]: s for s in root["workspace_sources"]}
    assert all(s["data_bindings"] == "retained-predecessors" for s in by.values())
    assert by[inc["ws_approved"]]["runs"] == 2 and by[inc["ws_approved"]]["receipts"] == 8
    assert by[inc["ws_stock"]]["runs"] == 1 and by[inc["ws_stock"]]["receipts"] == 4
    assert root["native"]["incarnation"] == "multi-source"
    rows = {kind: [row for r in root["indexes"][kind] for row in member(catalog, r["ref"])]
            for kind in ("run", "task", "asset")}
    assert sorted(r["id"] for r in rows["run"]) == sorted([
        f"run/{inc['ws_approved']}/approved:adhoc", f"run/{inc['ws_approved']}/approved:nightly",
        f"run/{inc['ws_stock']}/local-preview-v1", f"run/{inc['ws_chain']}/local-materialization-v1",
    ])
    chain_tasks = by[inc["ws_chain"]]["receipts"]
    assert len(rows["task"]) == 8 + 4 + chain_tasks
    assert rows["asset"], "the accepted materialization is not listed"
    asset = rows["asset"][0]
    detail = member(catalog, asset["detail"])
    assert detail["asset_key"] is None and asset["id"] == f"binding/{detail['asset_binding']}"
    assert all(m["partition"] == {"kind": "not-retained"} for m in detail["materializations"])
    key = detail["materializations"][0]["coordinate"]
    producers = {m["producer"] for m in detail["materializations"]}
    assert all(p.startswith(f"task/{inc['ws_chain']}/local-materialization-v1/") for p in producers), producers
    tasks = {r["id"]: r for r in rows["task"]}
    run = f"task/{inc['ws_approved']}/approved:nightly"
    report = member(catalog, tasks[f"{run}/report"]["detail"])
    assert sorted(e["upstream"] for e in report["inputs"]) == [f"{run}/enrich", f"{run}/extract"], report
    assert all(e["kind"] == "predecessor" and e["name"] is None for e in report["inputs"])
    hops = [f"{run}/{t}" for t in ("enrich", "clean", "extract")]
    return root, asset["id"], key, hops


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
    assert replay["native"]["read_cut"] == root["native"]["read_cut"]
    for db in DATABASES:
        assert pg.snapshot(db) == before[db], f"export modified {db}"
    old = deployments["ws_approved"]["incarnation"]
    return (catalog / HEAD).read_bytes(), replay, asset, key, hops, old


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
            for source in root["workspace_sources"]:
                expect(page.locator("#snapshot")).to_contain_text(source["read_cut"])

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

            find("run", "run/", mode="prefix")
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
    print(f"PASS installed PostgreSQL {version} workspace catalog: four runs from three databases, refusals keep "
          f"the head, GET-only Chromium browsed runs/tasks/asset and three predecessor hops: {wheel}")


if __name__ == "__main__":
    main()
