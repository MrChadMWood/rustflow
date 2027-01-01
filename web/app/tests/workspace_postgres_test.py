"""Browse one PostgreSQL rustflow.read/2 workspace export with the server and RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/app/tests/workspace_postgres_test.py WHEEL [--evidence DIR]

The exact wheel, in a fresh virtual environment, runs two operator-approved
four-task DAG runs (the PreviewStore route) and then one plain `rflow run` of the same DAG
(execution engine) in one PostgreSQL 16.4 database, a plain engine run in a
second database and a dependent scalar materialization chain (the PreviewStore route) in a
third. `rflow catalog export-workspace-postgres` reads four deployments, one
profile each (the mixed database has a PreviewStore and an engine deployment),
through SELECT-only Unix-socket logins, each in one read-only snapshot, and
seals one generation of packs with the web app as its index.html. Refusals
keep the previous head and leave the database dump unchanged. With the
container stopped, Chromium on a plain static GET server reads one old run
from its index leaf and pack, opens an engine run, searches runs and tasks,
opens the materialized asset by its key, follows three retained predecessor
hops and runs the app's full real-export journey with axe in both themes.
The engine runs and the materialization chain export the same DATA routes as
on SQLite: the engine runs' named inputs and the chain's named supplied inputs.
"""

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
import browser_test  # noqa: E402
import old_materialization  # noqa: E402
from old_materialization import ASSET, SOURCE as CHAIN  # noqa: E402
from local_preview import require  # noqa: E402
from postgres_preview import Journey  # noqa: E402
from preview_matrix import POSTGRES_IMAGE  # noqa: E402
from read_model import HEAD, Export  # noqa: E402
from workspace_sqlite_test import DAG, DAG_TASKS, generation_files, visit  # noqa: E402

DATABASES = ("ws_approved", "ws_chain", "ws_stock")
# One profile per deployment: ws_approved holds a PreviewStore and an engine
# deployment; ws_engine names the engine one.
DEPLOYMENTS = (("ws_approved", "flow_native_v1"), ("ws_engine", "flow_native_v2"),
               ("ws_chain", "flow_native_v1"), ("ws_stock", "flow_native_v2"))
DATABASE = {"ws_engine": "ws_approved"}
READER = "stopped_ancestry_reader"
UNAVAILABLE = "CATALOG_SELECTION_UNAVAILABLE"


def provision_reader(pg, databases):
    """A SELECT-only login on a socket private to the fixture operator."""
    uid = pg.root.stat().st_uid
    pg.socket.chmod(0o700)
    pg.command("privatize fixture socket", [
        *pg.docker, "exec", pg.name, "sh", "-ec",
        f"chown {uid} /run/rustflow/.s.PGSQL.5432 && chmod 0700 /run/rustflow/.s.PGSQL.5432",
    ])
    pg.sql("postgres", f"CREATE ROLE {READER} LOGIN")
    for db in databases:
        pg.sql(db, f"REVOKE CREATE,TEMPORARY ON DATABASE {db} FROM PUBLIC")
        for schema in {s for d, s in DEPLOYMENTS if DATABASE.get(d, d) == db}:
            pg.sql(db, f"""
                GRANT USAGE ON SCHEMA {schema} TO {READER};
                GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {READER}
            """)
    return uid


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
                                     env=pg.flow_env(db)))

    for db in DATABASES:
        pg.sql("postgres", f"CREATE DATABASE {db}")
    # A PreviewStore materialization store, for the old-store reader.
    pg.command("PreviewStore materialization", old_materialization.command(pg.flow, chain, cas),
               cwd=cwd, env=pg.flow_env("ws_chain"))
    # A plain run takes the execution engine, with two concurrent task bodies.
    report = flow("ws_stock", "run", dag, "--postgres", "--workers", "2")
    require(report["route"] == "engine" and report["state"] == "succeeded", f"ws_stock: {report}")
    runs = {"ws_stock": report["run"]}
    for name in ("nightly", "adhoc"):
        approval = flow("ws_approved", "runs", "approve", dag, "--run", name, "--postgres")["approval"]
        require(approval["state"] == "approved", f"{name} not approved")
    report = flow("ws_approved", "runs", "work", "--plan", "nightly", dag, "--plan", "adhoc", dag,
                  "--postgres", "--workers", "2")
    for name in ("nightly", "adhoc"):
        tasks = report["runs"][name]["tasks"]
        require(len(tasks) == 4 and all(t["succeeded"] for t in tasks.values()), f"{name} incomplete")
    # A plain run beside the approved runs: the engine's schema in the same
    # database as the PreviewStore route's.
    report = flow("ws_approved", "run", dag, "--postgres")
    require(report["route"] == "engine" and report["state"] == "succeeded", f"ws_approved: {report}")
    runs["ws_engine"] = report["run"]
    deployments = {}
    for name, schema in DEPLOYMENTS:
        namespace, incarnation = pg.sql(
            DATABASE.get(name, name), f"SELECT namespace || ' ' || incarnation FROM {schema}.deployment").split()
        deployments[name] = {"namespace": namespace, "incarnation": incarnation}
    return cwd, deployments, runs


def export(pg, destination, profiles, *options, error=None, crash=None):
    args = [pg.flow, "catalog", "export-workspace-postgres", destination, *profiles, *options]
    if crash:
        # The ordering hook stops the exporter at a named point (status 86).
        pg.command("workspace export", args, code=86, env=pg.env | {"RUSTFLOW_CATALOG_CRASH": crash})
        return None
    out = pg.command("workspace export", args, code=0 if error is None else 2, error=error)
    return None if error is not None else json.loads(out)


def check_export(catalog, deployments, engine_runs):
    ex = Export(catalog)
    root, data = ex.root, ex.data
    for name in browser_test.APP_FILES:
        assert (catalog / name).read_bytes() == (browser_test.DIST / name).read_bytes(), name
    assert not (catalog / "catalog.js").exists() and not (catalog / "source.js").exists()
    inc = {db: d["incarnation"] for db, d in deployments.items()}
    cuts = data["cut"]["sources"]
    assert [s["deployment"]["id"] for s in cuts] == sorted(inc.values())
    by = {s["deployment"]["id"]: s for s in cuts}
    assert all(s["backend"] == "postgres" for s in cuts)
    # The same DATA routes as SQLite; approved runs keep their predecessors.
    assert by[inc["ws_approved"]]["input_route"] == "retained_predecessors"
    assert by[inc["ws_chain"]]["input_route"] == "materialization_dag"
    assert by[inc["ws_approved"]]["counts"]["runs"] == 2 and by[inc["ws_approved"]]["counts"]["invocations"] == 8
    for engine in ("ws_engine", "ws_stock"):
        assert by[inc[engine]]["input_route"] == "ordinary_inputs", by[inc[engine]]
        assert by[inc[engine]]["counts"]["runs"] == 1 and by[inc[engine]]["counts"]["invocations"] == 4
    runs = ex.collection("runs")
    assert sorted((r["deployment"]["id"], r["id"]) for r in runs) == sorted([
        (inc["ws_approved"], "approved:adhoc"), (inc["ws_approved"], "approved:nightly"),
        (inc["ws_engine"], engine_runs["ws_engine"]), (inc["ws_stock"], engine_runs["ws_stock"]),
        (inc["ws_chain"], "local-materialization-v1")])
    assert all(r["status"] == "succeeded" for r in runs), runs
    invocations = ex.invocations()
    assert len(invocations) == 8 + 4 + 4 + by[inc["ws_chain"]]["counts"]["invocations"]
    workers = ex.collection("workers")
    assert {w["deployment"]["id"] for w in workers} == set(inc.values())
    assets = ex.collection("assets")
    assert [a["id"] for a in assets] == [ASSET], "the accepted materialization is not listed by its key"
    asset = ex.get("assets", {"type": "asset", "id": ASSET})
    # The retained DAG names its unpartitioned asset, as on SQLite.
    assert asset["partitioning"] == {"dimensions": []}, asset["partitioning"]
    rows = ex.listing(asset["links"]["materializations"])
    assert len(rows) == 1 and rows[0]["partition_key"] is None
    assert all(m["producer"]["run"] == "local-materialization-v1"
               and m["producer"]["deployment"] == inc["ws_chain"] for m in rows)
    # Three named DATA hops from the materialization's producer.
    chain, target = [], rows[0]["producer"]
    while True:
        chain.append(target["task"])
        edges = ex.related(ex.get("invocations", target), "inputs")
        if not edges:
            break
        [edge] = edges
        assert edge["evidence"]["kind"] == "data_input" and edge["layer"] == "execution", edge
        target = edge["from"]
    assert chain == ["totals", "prepare", "raw"], chain
    # Engine runs: every task accepted once, with its named DATA inputs.
    for engine in ("ws_engine", "ws_stock"):
        tasks = {i["task"]: i for i in invocations if i["deployment"]["id"] == inc[engine]}
        assert sorted(tasks) == list(DAG_TASKS) and all(i["status"] == "succeeded" for i in tasks.values())
        stock = ex.get("invocations", {"type": "invocation", "deployment": inc[engine],
                                       "run": engine_runs[engine], "revision": tasks["report"]["revision"],
                                       "task": "report"})
        stock_edges = ex.related(stock, "inputs")
        assert sorted((e["from"]["task"], e["evidence"]["parameter"]) for e in stock_edges) == [
            ("enrich", "rows"), ("extract", "base")], stock_edges
        assert all(e["layer"] == "execution" for e in stock_edges)
    nightly = [i for i in invocations if i["run"]["id"] == "approved:nightly"]
    revision = nightly[0]["revision"]
    ref = lambda task: {"type": "invocation", "deployment": inc["ws_approved"], "run": "approved:nightly",
                        "revision": revision, "task": task}
    report = ex.get("invocations", ref("report"))
    edges = ex.related(report, "inputs")
    assert sorted(e["from"]["task"] for e in edges) == ["enrich", "extract"], edges
    assert all(e["layer"] == "declared" and e["evidence"] == {"kind": "predecessor"} for e in edges)
    hops = [ref(t) for t in ("report", "enrich", "clean", "extract")]
    return root, asset["id"], rows[0]["producer"]["task"], hops


def journey(pg, work):
    cwd, deployments, engine_runs = produce(pg)
    uid = provision_reader(pg, DATABASES)
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True, mode=0o700)
    profiles = []
    for name, _ in DEPLOYMENTS:
        path = cwd / f"{name}.json"
        path.touch(mode=0o600)
        profile = dict(version=1, socket_dir=str(pg.socket), socket_owner_uid=uid, port=5432,
                       database=DATABASE.get(name, name), reader_role=READER,
                       namespace=deployments[name]["namespace"],
                       deployment_incarnation=deployments[name]["incarnation"])
        path.write_text(json.dumps(profile), encoding="utf-8")
        profiles.append((path, profile))
    paths = [path for path, _ in profiles]
    before = {db: pg.snapshot(db) for db in DATABASES}
    first = export(pg, catalog, paths)
    raw = (catalog / HEAD).read_bytes()
    root, asset, key, hops = check_export(catalog, deployments, engine_runs)
    assert root["generation"] == first["generation"]
    generations = set((catalog / "generations").iterdir())
    # One stale incarnation, a wrong role or a duplicate refuses the whole
    # export; the head and pages stay.
    stale = cwd / "stale.json"
    stale.touch(mode=0o600)
    stale.write_text(json.dumps(dict(profiles[0][1], deployment_incarnation="0" * 32)), encoding="utf-8")
    export(pg, catalog, [*paths[1:], stale], error=UNAVAILABLE)
    # A profile pins its deployment, engine or the PreviewStore route, by namespace too.
    other = cwd / "other.json"
    other.touch(mode=0o600)
    other.write_text(json.dumps(dict(profiles[1][1], namespace="workspace:other")), encoding="utf-8")
    export(pg, catalog, [paths[0], other, *paths[2:]], error=UNAVAILABLE)
    role = cwd / "role.json"
    role.touch(mode=0o600)
    role.write_text(json.dumps(dict(profiles[0][1], reader_role="postgres")), encoding="utf-8")
    export(pg, catalog, [role, *paths[1:]], error="CATALOG_SOURCE_FAILED")
    export(pg, catalog, [*paths, paths[0]], error=UNAVAILABLE)
    assert (catalog / HEAD).read_bytes() == raw and set((catalog / "generations").iterdir()) == generations
    # Republishing unchanged evidence, in any profile order, names the
    # served generation and writes nothing.
    again = export(pg, catalog, list(reversed(paths)))
    assert again["unchanged"] is True and again["generation"] == first["generation"], again
    assert again["cut"] == first["cut"] and "files" not in again, again
    assert (catalog / HEAD).read_bytes() == raw and set((catalog / "generations").iterdir()) == generations
    # A same-cut successor (other options) interrupted before the head
    # moves keeps the served head; the next export reads fresh snapshots,
    # restages the leftover under its name and seals the same selected cut.
    export(pg, catalog, list(reversed(paths)), "--failure-messages", crash="before-root-move")
    assert (catalog / HEAD).read_bytes() == raw
    [leftover] = set((catalog / "generations").iterdir()) - generations
    again = export(pg, catalog, list(reversed(paths)), "--failure-messages")
    assert again["unchanged"] is False and again["generation"] == leftover.name, again
    assert again["generation"] != first["generation"] and again["cut"] == first["cut"]
    replay, *_ = check_export(catalog, deployments, engine_runs)
    assert replay["data"]["cut"]["digest"] == root["data"]["cut"]["digest"]
    assert replay["data"]["previous_generation"] == first["generation"]
    for db in DATABASES:
        assert pg.snapshot(db) == before[db], f"export modified {db}"
    old = deployments["ws_approved"]["incarnation"]
    engine = (engine_runs["ws_engine"], deployments["ws_engine"]["incarnation"])
    return (catalog / HEAD).read_bytes(), replay, asset, key, hops, old, engine


def browse(host, raw, root, asset, key, hops, inc, engine, evidence):
    catalog = host / "catalog"
    # Keep the export as published, before the journeys.
    shutil.copytree(catalog, evidence / "export", dirs_exist_ok=True)
    ex = Export(catalog)
    data = root["data"]
    run_leaves = {r["ref"]["pack"] for r in data["derived"]["id_index"]["runs"]}
    with browser_test.server(catalog) as (base, seen), sync_playwright() as pw:
        s = browser_test.Session(pw, base, seen, evidence, "postgres-journey")
        page = s.page
        main = page.locator("main")
        try:
            visit(s, "#/export")
            browser_test.wait_ready(page, "Export")
            for source in data["cut"]["sources"]:
                # The page shortens digests; the prefix names the cut.
                expect(main).to_contain_text(source["read_cut"][:15])

            # One old run: its index leaf and its pack, at most five files.
            adhoc = ex.get("runs", {"type": "run", "id": "approved:adhoc", "deployment": inc})
            # The app shell reads the open-holds listing once, asynchronously,
            # for its navigation badge; let it finish so only this run's
            # reads are counted.
            page.wait_for_load_state("networkidle")
            before = len(seen)
            visit(s, f"#/runs/approved%3Aadhoc?d={inc}")
            browser_test.wait_ready(page)
            expect(page.get_by_role("heading", name="Timeline")).to_be_visible()
            page.wait_for_load_state("networkidle")
            fetched = generation_files(seen[before:])
            packs = [f.rsplit("/", 1)[1].removesuffix(".json.gz") for f in fetched]
            assert len(fetched) <= 5 and packs[0] in run_leaves, fetched
            assert adhoc["links"]["attempts"]["pack"] in packs, fetched

            # The engine run beside the approved runs in their database.
            run, deployment = engine
            visit(s, f"#/runs/{run}?d={deployment}")
            browser_test.wait_ready(page, run)
            expect(page.get_by_role("heading", name="Timeline")).to_be_visible()
            expect(page.locator("main p").first).to_contain_text("Succeeded")
            for task in DAG_TASKS:
                expect(main).to_contain_text(task)
            s.shot("engine-run")

            # Runs by whole ID; tasks by name across deployments.
            page.keyboard.press("/")
            box = page.get_by_role("combobox", name="Search")
            box.fill("approved:nightly")
            expect(page.get_by_role("option").filter(has_text="run ·")).to_have_count(1)
            box.fill(run)
            # Both engine deployments ran the same plan as their first plain
            # run, so its key (run-REVISION-1) names one run in each. Match the
            # ID itself: the previous query's single option must not count.
            expect(page.get_by_role("option").filter(has_text=run)).to_have_count(2)
            box.fill("report")
            expect(page.get_by_role("option").filter(has_text="task ·")).to_have_count(3)
            page.keyboard.press("Escape")

            # The materialized asset by its retained key.
            visit(s, "#/assets/" + asset.replace(":", "%3A") + "/history")
            browser_test.wait_ready(page)
            # Its history names the producing task (key: the producer).
            expect(main.get_by_role("link", name=key, exact=True).first).to_be_visible()

            # Three retained predecessor hops at task grain, then back.
            visit(s, f"#/tasks/report?d={inc}")
            browser_test.wait_ready(page, "report")
            for target in hops[1:]:
                inputs = page.locator("section.card", has=page.get_by_role("heading", name="Inputs and outputs"))
                expect(inputs).to_contain_text("declared")
                inputs.get_by_role("link", name=target["task"], exact=True).first.click()
                browser_test.wait_ready(page, target["task"])
            for back in reversed(hops[:-1]):
                page.go_back()
                browser_test.wait_ready(page, back["task"])
            s.check_clean()
        finally:
            s.close()
    report = browser_test.real(argparse.Namespace(export=catalog, evidence=evidence, label="postgres"))
    (evidence / "real-postgres.json").write_text(json.dumps(report, indent=1, default=str) + "\n")
    assert (catalog / HEAD).read_bytes() == raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    parser.add_argument("--evidence", type=Path, help="keep screenshots, reports and the published export here")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a compatible external wheel and cached Docker image")
    with tempfile.TemporaryDirectory(prefix="rf-ws-pg-") as directory:
        evidence = (args.evidence or Path(directory) / "evidence").resolve()
        evidence.mkdir(parents=True, exist_ok=True)
        pg = Journey(Path(directory), Path(docker))
        pg.install(wheel)
        work = Path(directory) / "static"
        work.mkdir(mode=0o700)
        with pg.server(args.image) as version:
            raw, root, asset, key, hops, inc, engine = journey(pg, work)
        # The PostgreSQL server and every RustFlow process are stopped here.
        browse(work / "http", raw, root, asset, key, hops, inc, engine, evidence)
    print(f"PASS installed PostgreSQL {version} rustflow.read/2 workspace export: five runs from four deployments "
          f"in three databases (one database holds a PreviewStore and an engine deployment), refusals keep the "
          f"head, the GET-only web app read one old run from its index leaf and pack, opened an engine run, "
          f"searched runs and tasks, opened the asset, followed three predecessor hops and passed the real-export "
          f"journey with axe: {wheel}")


if __name__ == "__main__":
    main()
