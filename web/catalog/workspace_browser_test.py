"""Browse one multi-run workspace catalog from stock SQLite sources with RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/catalog/workspace_browser_test.py INSTALLED_FLOW

The installed wheel builds four dedicated native databases: a weekly two-day
partitioned publication, its stopped (held) sibling, a dependent scalar
materialization chain and an ordinary four-task DAG. `flow catalog
export-workspace` seals every accepted run of all four into one generation.
With the databases, sources and artifact stores renamed offline, Chromium on
a plain static server searches runs, tasks and assets, inspects partitions,
traverses three lineage hops, and looks up one old run with exactly one index
shard and one detail page.
"""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
import ordinary_weekly_window  # noqa: E402
from dependent_materialization import ASSET, SOURCE as CHAIN  # noqa: E402

HEAD = "catalog-v1.json"
DAG = """\
from flow_sdk.local import task

@task
def extract():
    return 3

@task(inputs={"rows": "extract"})
def clean(rows):
    return rows + 1

@task(inputs={"rows": "clean"})
def enrich(rows):
    return rows * 2

@task(inputs={"rows": "enrich", "base": "extract"})
def report(rows, base):
    return rows + base
"""
DAYS = ("civil-day:1730592000", "civil-day:1730764800")


def member(catalog, ref):
    data = (catalog / ref["path"]).read_bytes()
    assert len(data) == ref["size"] and hashlib.sha256(data).hexdigest() == ref["sha256"]
    return json.loads(data)["data"]


def entities(catalog, root, kind):
    rows = {}
    for rng in root["indexes"][kind]:
        for row in member(catalog, rng["ref"]):
            rows[row["id"]] = member(catalog, row["detail"])
    return rows


def incarnation(db):
    import sqlite3
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        return conn.execute("SELECT incarnation FROM deployment").fetchone()[0]


def build_sources(flow, work):
    env = {"PATH": os.pathsep.join((str(flow.parent), os.defpath)), "HOME": str(work),
           "TMPDIR": str(work), "LANG": "C.UTF-8"}

    def call(*args, code=0, cwd=work):
        result = subprocess.run([flow, *map(str, args)], cwd=cwd, env=env, capture_output=True, timeout=60)
        assert result.returncode == code if code is not None else result.returncode != 0, result
        return result

    week = work / "week"
    week.mkdir(mode=0o700)
    ordinary_weekly_window.exercise(week, flow, env, publication="candidate")
    sources = {"week": week / "original.sqlite", "held": week / "partial.sqlite"}
    for name, code, verb in (("chain", CHAIN, "materialize"), ("dag", DAG, "run")):
        state = work / name
        state.mkdir(mode=0o700)
        source = state / "tasks.py"
        source.write_text(code, encoding="utf-8")
        db = state / "native.sqlite"
        args = [verb, source, "--db", db]
        if verb == "materialize":
            (state / "cas").mkdir(mode=0o700)
            args += ["--artifact-root", state / "cas"]
        report = json.loads(call(*args).stdout)
        if verb == "run":
            assert {t: r["status"] for t, r in report["tasks"].items()} == dict.fromkeys(
                ("clean", "enrich", "extract", "report"), "succeeded"), report
        source.rename(state / "offline.py")
        sources[name] = db
    return call, sources


def export(call, catalog, dbs, *, error=None):
    result = call("catalog", "export-workspace", catalog, *dbs, code=None if error else 0)
    if error:
        assert not result.stdout and error.encode() in result.stderr, result
        return None
    assert not result.stderr, result
    return json.loads(result.stdout)


def check_export(catalog, sources, reply):
    raw = (catalog / HEAD).read_bytes()
    root = json.loads(raw)
    assert root["generation"] == reply["generation"] and root["native"] == reply["native"]
    assert (catalog / "generations" / root["generation"] / "root.json").read_bytes() == raw
    inc = {name: incarnation(db) for name, db in sources.items()}
    assert [s["incarnation"] for s in root["workspace_sources"]] == sorted(inc.values())
    by = {s["incarnation"]: s for s in root["workspace_sources"]}
    assert by[inc["week"]]["data_bindings"] == "mapped-window-sink" and by[inc["week"]]["materializations"] == 3
    assert by[inc["held"]]["materializations"] == 0 and by[inc["held"]]["receipts"] == 4
    assert by[inc["chain"]]["data_bindings"] == "materialization-dag"
    assert by[inc["dag"]]["data_bindings"] == "ordinary-inputs"
    runs = entities(catalog, root, "run")
    # Four databases reuse two stock run IDs; namespacing keeps four runs.
    assert sorted(runs) == sorted([
        f"run/{inc['week']}/local-preview-v1", f"run/{inc['held']}/local-preview-v1",
        f"run/{inc['dag']}/local-preview-v1", f"run/{inc['chain']}/local-materialization-v1",
    ])
    tasks = entities(catalog, root, "task")
    assert len(tasks) == 4 + 5 + 3 + 4 and len(root["indexes"]["task"]) == 2
    assets = entities(catalog, root, "asset")
    assert sorted(assets) == sorted([f"asset/{ASSET}", "asset/daily:total", "asset/summary:total"])
    daily = assets["asset/daily:total"]
    assert root["read_model"] == "rustflow.workspace-catalog/1"
    assert daily["schema"] == "rustflow.workspace.asset/1" and daily["asset_key"] == "daily:total"
    assert [f"civil-day:{m['partition']['day_start_local_seconds']}" for m in daily["materializations"]
            if m["partition"]["kind"] == "civil-day"] == list(DAYS)
    assert {m["producer"] for m in daily["materializations"]} == {f"task/{inc['week']}/local-preview-v1/total"}
    total = tasks[f"task/{inc['week']}/local-preview-v1/total"]
    assert total["schema"] == "rustflow.workspace.task/1" and total["receipt"]["outcome"] == "succeeded"
    assert isinstance(total["receipt"]["epoch"], int)
    assert sorted(e["name"] for e in total["inputs"]) == ["early", "late", "opening", "reference"]
    held = tasks[f"task/{inc['held']}/local-preview-v1/b_fold_early"]
    assert held["inputs"] == [] and f"task/{inc['held']}/local-preview-v1/total" not in tasks
    hops = [f"task/{inc['chain']}/local-materialization-v1/{t}" for t in ("totals", "prepare", "raw")]
    [materialization] = assets[f"asset/{ASSET}"]["materializations"]
    assert materialization["producer"] == hops[0] and materialization["partition"] == {"kind": "whole-asset"}
    for here, there in zip(hops, hops[1:]):
        [edge] = tasks[here]["inputs"]
        assert edge["upstream"] == there and edge["kind"] == "data-input"
    report = tasks[f"task/{inc['dag']}/local-preview-v1/report"]
    assert sorted(e["upstream"].rsplit("/", 1)[1] for e in report["inputs"]) == ["enrich", "extract"]
    for run_id, run in runs.items():
        assert run["links"]["self"] == run_id and all(t in tasks for t in run["links"]["tasks"])
    return raw, root, inc, hops


def publish(flow, work, catalog):
    call, sources = build_sources(flow, work)
    dbs = list(sources.values())
    first = export(call, catalog, dbs)
    view = check_export(catalog, sources, first)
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
    # Re-export of unchanged evidence (as after an interrupted publication)
    # reads fresh snapshots and seals the same selected cut, no new rows.
    again = export(call, catalog, list(reversed(dbs)))
    replay = check_export(catalog, sources, again)
    assert again["generation"] != first["generation"]
    assert replay[1]["native"]["read_cut"] == view[1]["native"]["read_cut"]
    assert replay[1]["indexes"].keys() == view[1]["indexes"].keys()
    # Stop RustFlow's evidence: every database, source and artifact store offline.
    for name in ("week", "chain", "dag"):
        (work / name).rename(work / f"{name}-offline")
    return replay


def browse(flow, work):
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True)
    raw, root, inc, hops = publish(flow, work, catalog)
    old_run = f"run/{inc['dag']}/local-preview-v1"
    with sync_playwright() as pw, server(host) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            page = browser.new_page()
            requests = []
            page.on("request", lambda request: requests.append((request.method, request.url)))
            page.goto(url)
            snapshot = page.locator("#snapshot")
            expect(snapshot).to_contain_text(root["generation"])
            for source in root["workspace_sources"]:
                expect(snapshot).to_contain_text(source["read_cut"])

            def find(kind, query, mode="exact"):
                page.get_by_label("Collection").select_option(kind)
                page.get_by_label("Match by").select_option(mode)
                page.locator("#lookup").fill(query)
                page.get_by_role("button", name="Find").click()

            # One old run: exactly one index shard and one detail page.
            requests.clear()
            find("run", old_run)
            page.locator("#results button", has_text=old_run).click()
            detail = page.locator("#detail")
            expect(detail).to_contain_text("Accepted task receipts in this run")
            run_pages = [r["ref"]["path"] for r in root["indexes"]["run"]]
            fetched = [u.removeprefix(url) for _, u in requests]
            assert len(fetched) == 2 and fetched[0] in run_pages and fetched[1].startswith("generations/"), fetched

            # Search runs by prefix across sources.
            find("run", "run/", mode="prefix")
            expect(page.locator("#results button")).to_have_count(4)

            # Search assets and inspect partitions.
            find("asset", "asset/daily", mode="prefix")
            page.locator("#results button", has_text="asset/daily:total").click()
            for day in DAYS:
                expect(detail).to_contain_text(day)
            expect(detail.get_by_role("button", name=f"Inspect task/{inc['week']}/local-preview-v1/total")).to_have_count(2)

            # Traverse three hops from the materialized asset.
            find("asset", f"asset/{ASSET}")
            page.locator("#results button", has_text=f"asset/{ASSET}").click()
            for target in hops:
                page.get_by_role("button", name=f"Inspect {target}").click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {target}")
            expect(detail).to_contain_text("Accepted task receipt")
            expect(detail).to_contain_text("materialization-dag")
            for back in reversed(hops[:-1]):
                page.locator("#back").click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {back}")

            # Tasks are a searchable collection with exact receipts.
            # A prefix can span two of the eight-row shards: page through them.
            find("task", f"task/{inc['week']}/", mode="prefix")
            found = []
            while True:
                expect(page.locator("#status")).to_contain_text("Prefix page")
                found += page.locator("#results button").evaluate_all("bs => bs.map(b => b.dataset.id)")
                if page.locator("#next").is_disabled():
                    break
                before = page.locator("#status").text_content()
                page.locator("#next").click()
                expect(page.locator("#status")).not_to_have_text(before)
            assert sorted(found) == sorted(
                f"task/{inc['week']}/local-preview-v1/{t}"
                for t in ("a_open", "b_fold_early", "c_fold_late", "d_reference", "total")), found

            assert requests and all(m == "GET" and u.startswith(url) for m, u in requests), requests

            # A damaged sealed page is refused; no other source is consulted.
            [range_] = [r for r in root["indexes"]["asset"]]
            asset_rows = member(catalog, range_["ref"])
            target = catalog / [r for r in asset_rows if r["id"] == "asset/summary:total"][0]["detail"]["path"]
            target.write_bytes(target.read_bytes().replace(b"whole-asset", b"whole-assex"))
            find("asset", "asset/summary:total")
            page.locator("#results button", has_text="asset/summary:total").click()
            expect(page.locator("#status")).to_contain_text("Catalog data unavailable or invalid")
        finally:
            browser.close()
    assert (catalog / HEAD).read_bytes() == raw


if __name__ == "__main__":
    flow = Path(sys.argv[1]).resolve(strict=True)
    assert not sys.argv[2:]
    with tempfile.TemporaryDirectory(prefix="rf-workspace-static-") as scratch:
        browse(flow, Path(scratch))
    print("Installed SQLite: one multi-run workspace catalog from four stock databases; refusals preserve "
          "the head; with sources offline, GET-only Chromium searched runs/tasks/assets, inspected two "
          "civil-day partitions, traversed three lineage hops and read one old run from one shard.")
