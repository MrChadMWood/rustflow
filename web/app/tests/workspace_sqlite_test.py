"""Browse one multi-run rustflow.read/2 export from stock SQLite sources with RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/app/tests/workspace_sqlite_test.py INSTALLED_FLOW [--evidence DIR]

The installed wheel builds six dedicated native databases: a weekly two-day
partitioned publication, its stopped (held) sibling and a dependent scalar
materialization chain on their PreviewStore routes, and a plain four-task DAG run
and a `record_assets` run with three checks and a static-domain run
selecting two partitions (`rflow run`) on the execution engine. `rflow catalog export-workspace` seals
every retained run of all six, PreviewStore and engine alike, into one
generation of the versioned read model: content-addressed packs of paged
collections, point-read resources, paged relations and derived indexes, with
the web app as the export's index.html. Refusals keep the served head. With
the databases, sources and artifact stores renamed offline, Chromium on a
plain static GET server opens the app, reads one old run from its index leaf
and its pack, opens the engine run's timeline, attempts and DATA inputs,
finds one stock run ID in two deployments and the engine run by its ID,
inspects civil-day partitions, shows the engine asset's materialization
and check verdicts (passed, failed, not run) and its observed schema, shows
the partitioned run's pinned selection and its asset's domain with every
declared key, follows three lineage hops, opens a worker,
refuses a damaged pack, and runs the app's full real-export journey with axe
in both themes.
"""

import argparse
import datetime
import gzip
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
import browser_test  # noqa: E402
import ordinary_weekly_window  # noqa: E402
import old_materialization  # noqa: E402
from old_materialization import ASSET, SOURCE as CHAIN  # noqa: E402
from read_model import HEAD, Export, invocation_ref as inv  # noqa: E402

DAG = """\
from rflow.local import task

@task
def extract():
    '''Count the source rows.'''
    return 3

@task(inputs={"rows": "extract"})
def clean(rows):
    '''Add the late row.

    One more than its input.
    '''
    return rows + 1

@task(inputs={"rows": "clean"})
def enrich(rows):
    return rows * 2

@task(inputs={"rows": "enrich", "base": "extract"})
def report(rows, base):
    return rows + base
"""
# R32-G07: on SQLite the engine DAG's first task binds an asset declared
# with a description, owners and tags (the PostgreSQL journey runs DAG as
# approved PreviewStore runs, which take no asset bindings).
ENGINE_DAG = DAG.replace("from rflow.local import task\n", """\
from rflow.local import AssetView, asset, task

orders = asset("dw:orders", description="One row per order.",
               owners=["team:sales", {"name": "user:jdoe", "type": "MAINTAINER"}],
               tags=["pii", {"tier": "gold"}])
""").replace("@task\ndef extract():", '@task(bind={"orders": "dw:orders"})\ndef extract(orders: AssetView):')
assert ENGINE_DAG.count("dw:orders") == 2
# The plain DAG runs on the execution engine; `export-workspace` reads its
# store beside the PreviewStore stores of the other sources.
DAG_TASKS = ("clean", "enrich", "extract", "report")
# R32-G04: a recording task on the execution engine materializes one asset
# with three checks: one passes, one fails and the warn check reports
# nothing (not run). A verdict never fails the task. R32-G05: its value is
# a polars.DataFrame (a stand-in writing a stream Polars 2.2.0 recorded, so
# no Polars is needed), whose schema the worker observes.
SUMMARY = "dw:summary"
ORDERS_V1 = ROOT / "crates" / "flow-engine" / "src" / "observed" / "fixtures" / "orders_v1.arrows"
ASSETS = """\
from pathlib import Path

from rflow.local import AssetResult, task


class DataFrame:
    __module__ = "polars"

    def __init__(self, stream):
        self.stream = stream

    def write_ipc_stream(self, sink):
        sink.write(self.stream)

@task
def count():
    return [4, 5, 6]

@task(inputs={"rows": "count"}, assets=["dw:summary"], record_assets=True,
      checks={"positive": "dw:summary", "balanced": "dw:summary",
              "labelled": {"asset": "dw:summary", "severity": "warn"}})
def summary(rows):
    return AssetResult({"dw:summary": DataFrame(Path(FIXTURE).read_bytes())},
                       checks={"positive": True, "balanced": False})
""".replace("FIXTURE", repr(str(ORDERS_V1)))
DAYS = ("civil-day:1730592000", "civil-day:1730764800")
# A run of a static-domain asset selecting two of its
# three keys. The selection and the domain are exported; until the body
# returns per-partition outputs (PT-06b) the run fails its output contract
# and writes no record, so its outcome is not asserted here and per-slice
# records are covered by the engine-level tests.
REGIONAL = "dw:regional"
REGIONS = """\
from rflow.local import asset, static, task

regional_asset = asset("dw:regional", partitions=static(["eu", "us", "fr"], name="regions"))

@task(assets=["dw:regional"], record_assets=True)
def regional():
    return {"dw:regional": 1}
"""


def day_label(key):
    return datetime.datetime.fromtimestamp(int(key.split(":")[1]), datetime.timezone.utc).date().isoformat()


def incarnation(db):
    import sqlite3
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        return conn.execute("SELECT incarnation FROM deployment").fetchone()[0]


def build_sources(flow, work):
    env = {"PATH": os.pathsep.join((str(flow.parent), os.defpath)), "HOME": str(work),
           "TMPDIR": str(work), "LANG": "C.UTF-8"}

    def call(*args, code=0, cwd=work, extra=None):
        result = subprocess.run([flow, *map(str, args)], cwd=cwd, env=env | (extra or {}),
                                capture_output=True, timeout=60)
        if isinstance(code, tuple):
            assert result.returncode in code, result
        else:
            assert result.returncode == code if code is not None else result.returncode != 0, result
        return result

    week = work / "week"
    week.mkdir(mode=0o700)
    ordinary_weekly_window.exercise(week, flow, env, publication="candidate")
    sources = {"week": week / "original.sqlite", "held": week / "partial.sqlite"}
    runs = {}
    for name, code, verb in (("chain", CHAIN, "materialize"), ("dag", ENGINE_DAG, "run"),
                             ("assets", ASSETS, "run"), ("regions", REGIONS, "run")):
        state = work / name
        state.mkdir(mode=0o700)
        source = state / "tasks.py"
        source.write_text(code, encoding="utf-8")
        db = state / "native.sqlite"
        args = [verb, source, "--db", db]
        if verb == "materialize":
            # A PreviewStore materialization store, for the old-store reader.
            (state / "cas").mkdir(mode=0o700)
            written = subprocess.run(
                old_materialization.command(flow, source, state / "cas", db=db),
                cwd=work, env=env, capture_output=True)
            assert written.returncode == 0, written
            source.rename(state / "offline.py")
            sources[name] = db
            continue
        if name == "regions":
            args += ["--partition", "eu", "--partition", "us"]
        if name == "regions":
            report = json.loads(call(*args, code=(0, 1)).stdout)
            runs[name] = report["run"]
        else:
            report = json.loads(call(*args).stdout)
        if verb == "run" and name != "regions":
            assert report["route"] == "engine" and report["state"] == "succeeded", report
            tasks = DAG_TASKS if name == "dag" else ("count", "summary")
            assert {t: r["state"] for t, r in report["tasks"].items()} == dict.fromkeys(
                tasks, "succeeded"), report
            runs[name] = report["run"]
        source.rename(state / "offline.py")
        sources[name] = db
    return call, sources, runs


def export(call, catalog, dbs, *options, error=None, crash=None):
    if crash:
        # The ordering hook stops the exporter at a named point (status 86).
        call("catalog", "export-workspace", catalog, *dbs, *options, code=86,
             extra={"RUSTFLOW_CATALOG_CRASH": crash})
        return None
    result = call("catalog", "export-workspace", catalog, *dbs, *options, code=None if error else 0)
    if error:
        assert not result.stdout and error.encode() in result.stderr, result
        return None
    assert not result.stderr, result
    return json.loads(result.stdout)


def check_export(catalog, sources, runs, reply):
    ex = Export(catalog)
    root, data = ex.root, ex.data
    assert data["format"]["version"] == "2.3" and data["captured_at"].endswith("Z")
    assert root["generation"] == reply["generation"] and data["cut"]["digest"] == reply["cut"]
    assert (catalog / "generations" / root["generation"] / "root.json").read_bytes() == ex.raw
    # The web app is the whole frontend; the older reader is not shipped.
    for name in browser_test.APP_FILES:
        assert (catalog / name).read_bytes() == (browser_test.DIST / name).read_bytes(), name
    for legacy in ("catalog.js", "source.js", "catalog.css", "app.html"):
        assert not (catalog / legacy).exists(), legacy
    packs = list((catalog / "generations" / root["generation"] / "packs").iterdir())
    assert len(packs) == reply["files"] and all(p.name.endswith(".json.gz") for p in packs)
    inc = {name: incarnation(db) for name, db in sources.items()}
    cuts = data["cut"]["sources"]
    assert [s["deployment"]["id"] for s in cuts] == sorted(inc.values())
    by = {s["deployment"]["id"]: s for s in cuts}
    assert by[inc["week"]]["input_route"] == "mapped_window_sink" and by[inc["week"]]["counts"]["materializations"] == 3
    # Every retained invocation is exported, accepted or not: the held
    # sibling's unresolved total is blocked behind one open recovery hold.
    assert by[inc["held"]]["counts"]["materializations"] == 0 and by[inc["held"]]["counts"]["invocations"] == 5
    assert by[inc["held"]]["counts"]["holds"] == 1
    assert by[inc["chain"]]["input_route"] == "materialization_dag"
    assert by[inc["dag"]]["input_route"] == "ordinary_inputs"
    assert by[inc["assets"]]["counts"]["materializations"] == 1
    assert all(s["backend"] == "sqlite" for s in cuts)
    # No invocation or attempt collections: both are reached through runs.
    assert "invocations" not in data["collections"] and "attempts" not in data["collections"]
    assert "invocations" not in data["derived"]["id_index"]
    # Two PreviewStore databases reuse one stock run ID; the deployment tells
    # them apart. The engine names its run.
    exported = ex.collection("runs")
    assert sorted((r["deployment"]["id"], r["id"]) for r in exported) == sorted([
        (inc["week"], "local-preview-v1"), (inc["held"], "local-preview-v1"),
        (inc["dag"], runs["dag"]), (inc["chain"], "local-materialization-v1"),
        (inc["assets"], runs["assets"]), (inc["regions"], runs["regions"])])
    invocations = ex.invocations()
    assert len(invocations) == 5 + 5 + 3 + 4 + 2 + 1
    attempts = ex.attempts()
    assert {a["status"] for a in attempts} <= {"succeeded", "failed", "unknown_effects", "blocked", "running"}
    workers = ex.collection("workers")
    assert {w["deployment"]["id"] for w in workers} == set(inc.values())
    accepted = [a for a in attempts if a["accepted"]]
    assert accepted and all(a["worker"]["type"] == "worker" for a in accepted)
    assets = {a["id"]: a for a in ex.collection("assets")}
    assert sorted(assets) == sorted([ASSET, "daily:total", "summary:total", "dw:orders", SUMMARY, REGIONAL])
    # PT-10: the bound asset's domain at the revision read, its declared
    # keys, and the run's pinned selection of two of them.
    regional = ex.get("assets", {"type": "asset", "id": REGIONAL})
    [dimension] = regional["partitioning"]["dimensions"]
    assert (dimension["name"], dimension["kind"], dimension["values"], dimension["state"]) == (
        "regions", "static", ["eu", "us", "fr"], "active"), dimension
    assert dimension["revision"] >= 1, dimension
    selection = ex.get("runs", {"type": "run", "id": runs["regions"], "deployment": inc["regions"]})["partitions"]
    assert selection == [{"domain": "regions", "kind": "static", "revision": dimension["revision"],
                          "selection": {"keys": ["eu", "us"]}, "count": 2}], selection
    # R32-G07: the declared description, owners and tags, marked declared;
    # an asset that declares none has none.
    orders = ex.get("assets", {"type": "asset", "id": "dw:orders"})
    assert orders["owners"] == ["team:sales", "user:jdoe"] and orders["tags"] == ["pii", "tier:gold"], orders
    assert orders["declared"]["origin"] == "declared" and orders["declared"]["owners"][1] == {
        "name": "user:jdoe", "type": "MAINTAINER"}, orders["declared"]
    assert all("declared" not in a and a["owners"] is None for k, a in assets.items() if k != "dw:orders")
    daily = ex.get("assets", {"type": "asset", "id": "daily:total"})
    [dimension] = daily["partitioning"]["dimensions"]
    assert dimension["kind"] == "civil_day" and dimension["calendar_contract"].startswith("contract:sha256:")
    rows = ex.listing(daily["links"]["materializations"])
    # Newest accepted first; both days were accepted by one receipt.
    assert sorted(m["partition_key"] for m in rows) == list(DAYS)
    revision = next(i["revision"] for i in invocations if i["deployment"]["id"] == inc["week"])
    total_ref = inv(inc["week"], "local-preview-v1", revision, "total")
    assert all(m["producer"] == total_ref for m in rows)
    total = ex.get("invocations", total_ref)
    assert total["status"] == "succeeded" and isinstance(total["epoch"], int)
    inputs = ex.related(total, "inputs")
    assert sorted(e["evidence"]["parameter"] for e in inputs) == ["early", "late", "opening", "reference"]
    assert all(e["layer"] == "execution" and e["to"] == total_ref for e in inputs)
    held = {i["task"]: i for i in invocations if i["deployment"]["id"] == inc["held"]}
    assert held["b_fold_early"]["status"] == "succeeded"
    assert held["total"]["status"] == "blocked" and held["total"]["accepted_attempt"] is None
    [hold] = ex.collection("recovery_holds")
    assert hold["state"] == "open" and hold["reason"] == "prior_dispatch_unresolved"
    assert hold["invocation"]["task"] == "total" and hold["deployment"]["id"] == inc["held"]
    assert len(hold["scopes"]) == 3
    # R32-G04: the engine's recorded materialization, with its keyed
    # version and size, and one verdict per declared check.
    summary = ex.get("assets", {"type": "asset", "id": SUMMARY})
    [m] = ex.listing(summary["links"]["materializations"])
    assert re.fullmatch(r"[0-9a-f]{32}", m["version"]) and m["metadata"]["bytes"] > 0, m
    assert "digest" not in m and "digest" not in m["metadata"], m
    assert summary["latest_materialization"]["id"] == m["id"], summary
    assert m["metadata"]["rows"] == 3, m
    [observed] = ex.listing(summary["links"]["schema_history"])
    assert [(f["name"], f["type"]) for f in observed["fields"]] == [
        ("order_id", "int64"), ("region", "string_view"), ("amount", "int64")], observed
    assert observed["provenance"] == "observed" and observed["materialization"]["id"] == m["id"]
    assert m["producer"]["task"] == "summary" and m["coordinate"] == "asset_00", m
    verdicts = sorted((c["check"], c["severity"], c["verdict"], c["outcome"])
                      for c in ex.listing(summary["links"]["check_results"]))
    assert verdicts == [("balanced", "error", "fail", "failed"), ("labelled", "warn", "not_run", "unavailable"),
                        ("positive", "error", "pass", "passed")], verdicts
    status = ex.body(summary["summary"])["data"]["status"]
    assert status["health"] == "check_failed" and status["reason"]["summary"] == "balanced", status
    sales = ex.get("assets", {"type": "asset", "id": ASSET})
    assert sales["partitioning"] == {"dimensions": []}
    [m] = ex.listing(sales["links"]["materializations"])
    assert m["partition_key"] is None
    hops, target = [], m["producer"]
    while True:
        hops.append(target)
        node = ex.get("invocations", target)
        edges = ex.related(node, "inputs")
        if not edges:
            break
        [edge] = edges
        assert edge["evidence"]["kind"] == "data_input"
        target = edge["from"]
    assert [h["task"] for h in hops] == ["totals", "prepare", "raw"]
    # The engine run: its status, every task's accepted attempt and outcome,
    # and its DATA inputs as execution lineage.
    engine = ex.get("runs", {"type": "run", "id": runs["dag"], "deployment": inc["dag"]})
    assert engine["status"] == "succeeded", engine
    dag = {i["task"]: i for i in invocations if i["deployment"]["id"] == inc["dag"]}
    assert sorted(dag) == list(DAG_TASKS) and all(i["status"] == "succeeded" for i in dag.values()), dag
    dag_attempts = [a for a in attempts if a["deployment"]["id"] == inc["dag"]]
    assert len(dag_attempts) == 4 and all(a["status"] == "succeeded" and a["accepted"] for a in dag_attempts)
    dag_rev = dag["report"]["revision"]
    report = ex.get("invocations", inv(inc["dag"], runs["dag"], dag_rev, "report"))
    inputs = ex.related(report, "inputs")
    assert sorted((e["from"]["task"], e["evidence"]["parameter"]) for e in inputs) == [
        ("enrich", "rows"), ("extract", "base")], inputs
    assert all(e["layer"] == "execution" for e in inputs)
    # R32-G01: each engine task's code location, docstring, retry policy and
    # declared slots, and each accepted value's size and digest, never its
    # bytes; the PreviewStore sources do not record them.
    lines = ENGINE_DAG.splitlines()
    tasks = {(t["deployment"]["id"], t["id"]): t for t in ex.collection("tasks")}
    for name in DAG_TASKS:
        task = tasks[(inc["dag"], name)]
        code = task["code"]
        assert code["kind"] == "python-bundle/1" and code["function"] == name, code
        assert not code["file"].startswith("/") and code["file"].endswith(".py"), code
        assert lines[code["line"] - 1].startswith(f"def {name}("), code
        assert code["ref"] == f'{code["file"]}:{code["line"]}' and code["bundle"].startswith("sha256:")
        assert task["outputs"] == [{"slot": "return", "required": True, "codec": "default/1"}], task
        value = dag[name]["outputs"]
        assert [(v["slot"], v["codec"], v["representation"], v["format"]) for v in value] == [
            ("return", "default/1", "inline", "value/1")], value
        # The keyed version ID, never the content digest.
        assert value[0]["bytes"] > 0 and "digest" not in value[0], value
        assert re.fullmatch(r"[0-9a-f]{32}", value[0]["version"]), value
    assert tasks[(inc["dag"], "extract")]["description"] == "Count the source rows."
    assert tasks[(inc["dag"], "clean")]["description"] == "Add the late row.\n\nOne more than its input."
    assert tasks[(inc["dag"], "report")]["description"] is None
    # The PostgreSQL journey runs this DAG as approved runs, which take no
    # retry; catalog_export_job covers a declared policy.
    assert all(tasks[(inc["dag"], name)]["retry_policy"] == {"max_retries": 0} for name in DAG_TASKS)
    assert [(i["parameter"], i["task"]["id"]) for i in tasks[(inc["dag"], "report")]["inputs"]] == [
        ("rows", "enrich"), ("base", "extract")]
    assert engine["job"], engine
    engines = (inc["dag"], inc["assets"], inc["regions"])
    old = [t for (d, _), t in tasks.items() if d not in engines]
    assert old and all(t["code"] is None for t in old)
    assert all("outputs" not in i for i in invocations if i["deployment"]["id"] not in engines)
    # One run's resource and relations are one pack.
    chain = ex.get("runs", {"type": "run", "id": "local-materialization-v1", "deployment": inc["chain"]})
    assert chain["links"]["invocations"]["pack"] == chain["links"]["attempts"]["pack"]
    return ex.raw, root, inc, hops


def publish(flow, work, catalog):
    call, sources, runs = build_sources(flow, work)
    dbs = list(sources.values())
    first = export(call, catalog, dbs)
    view = check_export(catalog, sources, runs, first)
    generations = set((catalog / "generations").iterdir())
    # Refusals leave the served head and generation set unchanged.
    for args, error in (
        ([*dbs, dbs[0]], "CATALOG_SELECTION_UNAVAILABLE"),
        ([*dbs, *dbs, dbs[0]], "invalid command arguments"),
        ([*dbs, work / "absent.sqlite"], "CATALOG_SOURCE_FAILED"),
    ):
        export(call, catalog, args, error=error)
        assert (catalog / HEAD).read_bytes() == view[0]
        assert set((catalog / "generations").iterdir()) == generations
    sources["dag"].chmod(0o644)
    export(call, catalog, dbs, error="CATALOG_SOURCE_FAILED")
    sources["dag"].chmod(0o600)
    # Re-export of unchanged evidence, in any source order, names the served
    # generation and writes nothing.
    again = export(call, catalog, list(reversed(dbs)))
    assert again["unchanged"] is True and again["generation"] == first["generation"], again
    assert again["cut"] == first["cut"] and "files" not in again, again
    assert (catalog / HEAD).read_bytes() == view[0]
    assert set((catalog / "generations").iterdir()) == generations
    # A successor of the same cut (other options) interrupted before the
    # head moves keeps the served head; the next export reads fresh
    # snapshots, restages the leftover under its name and seals the same
    # selected cut, no new rows.
    export(call, catalog, list(reversed(dbs)), "--failure-messages", crash="before-root-move")
    assert (catalog / HEAD).read_bytes() == view[0]
    [leftover] = set((catalog / "generations").iterdir()) - generations
    again = export(call, catalog, list(reversed(dbs)), "--failure-messages")
    assert again["unchanged"] is False and again["generation"] == leftover.name, again
    replay = check_export(catalog, sources, runs, again)
    assert again["generation"] != first["generation"] and again["cut"] == first["cut"]
    assert replay[1]["data"]["previous_generation"] == first["generation"]
    assert replay[1]["data"]["cut"] == view[1]["data"]["cut"] | {"sources": [
        s | {"captured_at": r["captured_at"]} for s, r in zip(view[1]["data"]["cut"]["sources"], replay[1]["data"]["cut"]["sources"])]}
    # Stop RustFlow's evidence: every database, source and artifact store offline.
    for name in ("week", "chain", "dag", "assets", "regions"):
        (work / name).rename(work / f"{name}-offline")
    return (*replay, runs)


def visit(s, hash_):
    """Open one page in a fresh document: a hash change within a loaded
    document can race the page it replaces."""
    s.page.goto("about:blank")
    s.goto(hash_)


def generation_files(seen):
    return [path.split("?")[0] for _, path in seen if "/generations/" in path]


def journey(catalog, root, inc, hops, runs, evidence):
    """App journeys on the served export, GET-only and same-origin."""
    ex = Export(catalog)
    data = root["data"]
    run_leaves = {r["ref"]["pack"] for r in data["derived"]["id_index"]["runs"]}
    with browser_test.server(catalog) as (base, seen), sync_playwright() as pw:
        s = browser_test.Session(pw, base, seen, evidence, "sqlite-journey")
        page = s.page
        try:
            visit(s, "#/export")
            browser_test.wait_ready(page, "Export")
            main = page.locator("main")
            expect(main).to_contain_text(root["generation"])
            for source in data["cut"]["sources"]:
                # The page shortens digests; the prefix names the cut.
                expect(main).to_contain_text(source["read_cut"][:15])

            # One old run: its index leaf, its pack and the workers listing;
            # never a run collection page or another run's pack.
            chain = ex.get("runs", {"type": "run", "id": "local-materialization-v1", "deployment": inc["chain"]})
            # The app shell reads the open-holds listing once, asynchronously,
            # for its navigation badge; let it finish so only this run's
            # reads are counted.
            page.wait_for_load_state("networkidle")
            before = len(seen)
            visit(s, f"#/runs/local-materialization-v1?d={inc['chain']}")
            browser_test.wait_ready(page)
            expect(page.get_by_role("heading", name="Timeline")).to_be_visible()
            expect(main).to_contain_text("totals")
            page.wait_for_load_state("networkidle")
            fetched = generation_files(seen[before:])
            packs = [f.rsplit("/", 1)[1].removesuffix(".json.gz") for f in fetched]
            assert len(fetched) <= 5 and packs[0] in run_leaves, fetched
            assert chain["links"]["attempts"]["pack"] in packs, fetched

            # The engine run: its timeline, one accepted attempt per task
            # and the report task's two DATA inputs.
            visit(s, f"#/runs/{runs['dag']}?d={inc['dag']}")
            browser_test.wait_ready(page, runs["dag"])
            expect(page.get_by_role("heading", name="Timeline")).to_be_visible()
            for task in DAG_TASKS:
                expect(main).to_contain_text(task)
            expect(page.locator("main p").first).to_contain_text("Succeeded")
            s.shot("engine-run")
            page.locator(".gantt button.bar, main table button.link-btn").first.click()
            expect(page.locator(".attempt h3")).to_be_visible()
            # The accepted value's slot, size and keyed version; never its
            # bytes or content digest.
            values = page.get_by_test_id("attempt-values")
            expect(values).to_contain_text("return")
            expect(values).to_contain_text("Version")
            expect(values).not_to_contain_text("sha256:")
            expect(values).to_contain_text("default/1")
            s.shot("engine-attempt")
            visit(s, f"#/tasks/report?d={inc['dag']}")
            browser_test.wait_ready(page, "report")
            inputs = page.locator("section.card", has=page.get_by_role("heading", name="Inputs and outputs"))
            for upstream in ("enrich", "extract"):
                expect(inputs.get_by_role("link", name=upstream, exact=True).first).to_be_visible()
            expect(page.get_by_test_id("task-declared")).to_contain_text("base")
            report_code = ex.get("tasks", {"type": "task", "id": "report", "deployment": inc["dag"]})["code"]
            expect(page.get_by_test_id("task-code")).to_contain_text(report_code["ref"])
            expect(page.get_by_test_id("task-retry")).to_have_text("none")
            s.shot("engine-task")
            visit(s, f"#/tasks/clean?d={inc['dag']}")
            browser_test.wait_ready(page, "clean")
            expect(page.get_by_test_id("task-description")).to_contain_text("Add the late row.")
            expect(page.get_by_test_id("task-retry")).to_have_text("none")

            # One stock run ID in two PreviewStore deployments: search lists
            # each; the engine run is found by its own ID.
            page.keyboard.press("/")
            box = page.get_by_role("combobox", name="Search")
            box.fill("local-preview-v1")
            expect(page.get_by_role("option").filter(has_text="run ·")).to_have_count(2)
            box.fill(runs["dag"])
            expect(page.get_by_role("option").filter(has_text="run ·")).to_have_count(1)
            page.keyboard.press("Escape")

            # Civil-day partitions of the weekly asset.
            visit(s, "#/assets/daily%3Atotal/partitions")
            browser_test.wait_ready(page, "total")
            for key in DAYS:
                expect(page.locator(f".pgrid button[aria-label^='{day_label(key)}']")).to_have_count(1)

            # PT-10: the run's pinned selection, and the asset's domain
            # with every declared key (no slice record yet: missing).
            visit(s, f"#/runs/{runs['regions']}?d={inc['regions']}")
            browser_test.wait_ready(page, runs["regions"])
            selected = page.get_by_test_id("run-partitions")
            for text in ("regions", "static", "eu, us"):
                expect(selected).to_contain_text(text)
            s.shot("engine-run-partitions")
            visit(s, "#/assets/dw%3Aregional/partitions")
            browser_test.wait_ready(page)
            expect(page.get_by_test_id("partition-domain")).to_contain_text("regions")
            expect(page.get_by_test_id("partition-domain")).to_contain_text("revision")
            for key in ("eu", "us", "fr"):
                expect(page.locator(f".pgrid button[aria-label^='{key}:']")).to_have_count(1)
            s.shot("engine-asset-partitions")

            # R32-G07: the declared description, owners and tags.
            visit(s, "#/assets/dw%3Aorders")
            browser_test.wait_ready(page)
            owners = page.get_by_test_id("asset-owners")
            for text in ("team:sales", "user:jdoe", "MAINTAINER", "declared"):
                expect(owners).to_contain_text(text)
            expect(page.get_by_test_id("asset-tags")).to_contain_text("tier: gold")
            expect(page.get_by_test_id("asset-description")).to_contain_text("One row per order.")
            s.shot("asset-declared")

            # R32-G04: the engine asset's materialization and verdicts.
            visit(s, "#/assets/dw%3Asummary")
            browser_test.wait_ready(page)
            expect(main).to_contain_text("Check failed")
            latest = page.locator("section.card", has=page.get_by_role("heading", name="Latest version"))
            expect(latest).to_contain_text(" B")
            # The keyed version, not the content digest (which the export
            # never carries; the materialization ID is its own hash).
            expect(latest).to_contain_text(re.compile(r"Version[0-9a-f]{32}"))
            s.shot("engine-asset")
            visit(s, "#/assets/dw%3Asummary/checks")
            browser_test.wait_ready(page)
            results = page.locator("section.card", has=page.get_by_role("heading", name="Results"))
            for name, word in (("positive", "Passed"), ("balanced", "Failed"), ("labelled", "Not run")):
                expect(results.locator("tr", has_text=name)).to_contain_text(word)
            s.shot("engine-asset-checks")
            # R32-G05: the schema the worker observed, with no cell value.
            visit(s, "#/assets/dw%3Asummary/schema")
            browser_test.wait_ready(page)
            schema = page.get_by_test_id("asset-schema")
            for field, kind in (("order_id", "int64"), ("region", "string_view"), ("amount", "int64")):
                expect(schema.locator("tr", has_text=field)).to_contain_text(kind)
            expect(page.get_by_test_id("asset-schema-history")).to_contain_text("3 rows")
            expect(main).not_to_contain_text("cell-")
            s.shot("engine-asset-schema")

            # Three lineage hops from the materialized asset's producer task,
            # then back through the browser history.
            visit(s, "#/assets/" + ASSET.replace(":", "%3A"))
            browser_test.wait_ready(page)
            expect(page.get_by_test_id("asset-owners")).to_have_count(0)
            about = page.locator("section.card", has=page.get_by_role("heading", name="About", exact=True))
            about.get_by_role("link", name=hops[0]["task"], exact=True).click()
            browser_test.wait_ready(page, hops[0]["task"])
            for target in hops[1:]:
                inputs = page.locator("section.card", has=page.get_by_role("heading", name="Inputs and outputs"))
                inputs.get_by_role("link", name=target["task"], exact=True).first.click()
                browser_test.wait_ready(page, target["task"])
            for back in reversed(hops[:-1]):
                page.go_back()
                browser_test.wait_ready(page, back["task"])

            # Workers are a page; each lists its attempts.
            [worker] = [w for w in ex.collection("workers") if w["deployment"]["id"] == inc["chain"]][:1]
            visit(s, f"#/workers/{worker['id']}?d={inc['chain']}")
            browser_test.wait_ready(page)
            expect(page.get_by_role("heading", name="Attempts", exact=False).first).to_be_visible()

            # The held sibling's open recovery hold is listed, never resolved.
            visit(s, "#/recovery")
            browser_test.wait_ready(page, "Recovery holds")
            expect(main.get_by_text("prior dispatch unresolved", exact=False).first).to_be_visible()
            s.check_clean()
        finally:
            s.close()


def tamper(catalog, evidence):
    """A damaged sealed pack is refused; no other source is consulted."""
    ex = Export(catalog)
    [row] = [r for r in ex.leaf_rows("assets", "summary:total") if r["key"] == "summary:total"]
    target = ex.pack_path(row["resource"]["pack"])
    raw = bytearray(gzip.decompress(target.read_bytes()))
    i = raw.index(b'"summary:total"')
    raw[i + 1] = ord("S")
    target.write_bytes(gzip.compress(bytes(raw), 6))
    with browser_test.server(catalog) as (base, seen), sync_playwright() as pw:
        s = browser_test.Session(pw, base, seen, evidence, "sqlite-tamper")
        try:
            s.page.on("console", lambda m: None)
            visit(s, "#/assets/summary%3Atotal")
            expect(s.page.locator(".callout.fail")).to_be_visible(timeout=15000)
            text = s.page.locator(".callout.fail").first.inner_text()
            assert "digest" in text.lower() or "sha" in text.lower(), text
            assert all(m == "GET" for m, _ in seen), seen
        finally:
            s.close()


def browse(flow, work, evidence):
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True)
    raw, root, inc, hops, runs = publish(flow, work, catalog)
    # Keep the export as published, before any journey or tamper check.
    shutil.copytree(catalog, evidence / "export", dirs_exist_ok=True)
    journey(catalog, root, inc, hops, runs, evidence)
    # The app's full real-export journey and axe, light and dark.
    report = browser_test.real(argparse.Namespace(export=catalog, evidence=evidence, label="sqlite"))
    (evidence / "real-sqlite.json").write_text(json.dumps(report, indent=1, default=str) + "\n")
    assert (catalog / HEAD).read_bytes() == raw
    tamper(catalog, evidence)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("flow", type=Path)
    parser.add_argument("--evidence", type=Path, help="keep screenshots, reports and the published export here")
    args = parser.parse_args()
    flow = args.flow.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-workspace-static-") as scratch:
        evidence = (args.evidence or Path(scratch) / "evidence").resolve()
        evidence.mkdir(parents=True, exist_ok=True)
        work = Path(scratch) / "work"
        work.mkdir()
        browse(flow, work, evidence)
    print("PASS installed SQLite: one rustflow.read/2 workspace export from three PreviewStore databases and three "
          "execution-engine databases; refusals preserve the head; with sources offline, the GET-only web app "
          "read one old run from its index leaf and pack, showed the engine run's timeline, attempts and DATA "
          "inputs, found one stock run ID in two deployments and the engine run by its ID, showed two civil-day "
          "partitions, showed an engine asset's materialization and check verdicts, a partitioned run's selection and "
          "its asset's static domain, followed three lineage hops, refused a damaged pack and passed the real-export journey "
          "with axe.")


if __name__ == "__main__":
    main()
