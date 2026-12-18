"""Browse one multi-run rustflow.read/1 export from stock SQLite sources with RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/catalog/workspace_browser_test.py INSTALLED_FLOW

The installed wheel builds four dedicated native databases: a weekly two-day
partitioned publication, its stopped (held) sibling, a dependent scalar
materialization chain and an ordinary four-task DAG. `flow catalog
export-workspace` seals every accepted run of all four into one generation of
the versioned read model: paged collections, point-read resources, paged
relations and a derived ID index. With the databases, sources and artifact
stores renamed offline, Chromium on a plain static server finds runs,
invocations, assets and workers, inspects civil-day partitions, traverses
three lineage hops, and reads one old run through one index shard, its
resource and its first relation page.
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
    """One sealed rustflow.read/1 file, verified against its reference."""
    data = (catalog / ref["path"]).read_bytes()
    assert len(data) == ref["size"] and hashlib.sha256(data).hexdigest() == ref["sha256"]
    body = json.loads(data)
    assert body["schema"] == "rustflow.read/1"
    return body


def listing(catalog, first):
    """Every record of a paged listing, following opaque next references."""
    rows, ref = [], first
    while ref is not None:
        page = member(catalog, ref)
        assert page["kind"] == "page" and page["page"]["count"] == len(page["data"])
        rows += page["data"]
        ref = page["page"]["next"]
    return rows


def collection(catalog, root, name):
    entry = root["data"]["collections"][name]
    rows = listing(catalog, entry["first"])
    assert len(rows) == entry["total"]
    return rows


def index_key(ref):
    """Unique derived-index key: native ID (an invocation's task), then qualifiers."""
    if ref["type"] == "invocation":
        return "/".join((ref["task"], ref["run"], ref["deployment"], ref["revision"]))
    return ref["id"] if ref["type"] in ("asset", "deployment") else f"{ref['id']}/{ref['deployment']}"


def links(node, relation):
    """Rows of a relation; an omitted relation is one the resource counts as empty."""
    if relation not in node["links"]:
        assert node["counts"][relation] == 0, node
        return []
    return listing(CATALOG[0], node["links"][relation])


CATALOG = [None]


def resource(catalog, root, name, key, ref):
    """Exact lookup through the derived ID index: one shard, one resource."""
    key = index_key(ref)
    [rng] = [r for r in root["data"]["derived"]["id_index"][name] if r["first"] <= key <= r["last"]]
    shard = member(catalog, rng["ref"])
    assert shard["kind"] == "derived" and shard["collection"] == name
    [row] = [r for r in shard["data"] if r["key"] == key and r["ref"] == ref]
    body = member(catalog, row["resource"])
    assert body["kind"] == "resource"
    return body["data"]


def inv(deployment, run, revision, task):
    return {"type": "invocation", "deployment": deployment, "run": run, "revision": revision, "task": task}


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
    CATALOG[0] = catalog
    raw = (catalog / HEAD).read_bytes()
    root = json.loads(raw)
    data = root["data"]
    assert root["schema"] == "rustflow.read/1" and root["kind"] == "resource" and data["type"] == "export"
    assert root["generation"] == reply["generation"] == data["id"] and data["cut"]["digest"] == reply["cut"]
    assert data["format"]["version"] == "1.1" and data["captured_at"].endswith("Z")
    assert (catalog / "generations" / root["generation"] / "root.json").read_bytes() == raw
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
    assert all(s["backend"] == "sqlite" for s in cuts)
    # Four databases reuse two stock run IDs; the deployment tells them apart.
    runs = collection(catalog, root, "runs")
    assert sorted((r["deployment"]["id"], r["id"]) for r in runs) == sorted([
        (inc["week"], "local-preview-v1"), (inc["held"], "local-preview-v1"),
        (inc["dag"], "local-preview-v1"), (inc["chain"], "local-materialization-v1")])
    invocations = collection(catalog, root, "invocations")
    assert len(invocations) == 5 + 5 + 3 + 4
    attempts = collection(catalog, root, "attempts")
    assert {a["status"] for a in attempts} <= {"succeeded", "failed", "unknown_effects", "blocked", "running"}
    workers = collection(catalog, root, "workers")
    assert {w["deployment"]["id"] for w in workers} == set(inc.values())
    accepted = [a for a in attempts if a["accepted"]]
    assert accepted and all(a["worker"]["type"] == "worker" for a in accepted)
    assets = {a["id"]: a for a in collection(catalog, root, "assets")}
    assert sorted(assets) == sorted([ASSET, "daily:total", "summary:total"])
    daily = resource(catalog, root, "assets", "daily:total", {"type": "asset", "id": "daily:total"})
    [dimension] = daily["partitioning"]["dimensions"]
    assert dimension["kind"] == "civil_day" and dimension["calendar_contract"].startswith("contract:sha256:")
    rows = listing(catalog, daily["links"]["materializations"])
    # Newest accepted first; both days were accepted by one receipt.
    assert sorted(m["partition_key"] for m in rows) == list(DAYS)
    revision = next(i["revision"] for i in invocations if i["deployment"]["id"] == inc["week"])
    total_ref = inv(inc["week"], "local-preview-v1", revision, "total")
    assert all(m["producer"] == total_ref for m in rows)
    total = resource(catalog, root, "invocations", "total", total_ref)
    assert total["status"] == "succeeded" and isinstance(total["epoch"], int)
    inputs = listing(catalog, total["links"]["inputs"])
    assert sorted(e["evidence"]["parameter"] for e in inputs) == ["early", "late", "opening", "reference"]
    assert all(e["layer"] == "execution" and e["to"] == total_ref for e in inputs)
    held = {i["task"]: i for i in invocations if i["deployment"]["id"] == inc["held"]}
    assert held["b_fold_early"]["status"] == "succeeded"
    assert held["total"]["status"] == "blocked" and held["total"]["accepted_attempt"] is None
    [hold] = collection(catalog, root, "recovery_holds")
    assert hold["state"] == "open" and hold["reason"] == "prior_dispatch_unresolved"
    assert hold["invocation"]["task"] == "total" and hold["deployment"]["id"] == inc["held"]
    assert len(hold["scopes"]) == 3
    sales = resource(catalog, root, "assets", ASSET, {"type": "asset", "id": ASSET})
    assert sales["partitioning"] == {"dimensions": []}
    [m] = listing(catalog, sales["links"]["materializations"])
    assert m["partition_key"] is None
    hops, target = [], m["producer"]
    while True:
        hops.append(target)
        node = resource(catalog, root, "invocations", target["task"], target)
        edges = links(node, "inputs")
        if not edges:
            break
        [edge] = edges
        assert edge["evidence"]["kind"] == "data_input"
        target = edge["from"]
    assert [h["task"] for h in hops] == ["totals", "prepare", "raw"]
    dag_rev = next(i["revision"] for i in invocations if i["deployment"]["id"] == inc["dag"])
    report = resource(catalog, root, "invocations", "report", inv(inc["dag"], "local-preview-v1", dag_rev, "report"))
    assert sorted(e["from"]["task"] for e in listing(catalog, report["links"]["inputs"])) == ["enrich", "extract"]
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
    assert replay[1]["data"]["cut"] == view[1]["data"]["cut"] | {"sources": [
        s | {"captured_at": r["captured_at"]} for s, r in zip(view[1]["data"]["cut"]["sources"], replay[1]["data"]["cut"]["sources"])]}
    # Stop RustFlow's evidence: every database, source and artifact store offline.
    for name in ("week", "chain", "dag"):
        (work / name).rename(work / f"{name}-offline")
    return replay


def browse(flow, work):
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True)
    raw, root, inc, hops = publish(flow, work, catalog)
    label = lambda ref: f"{ref['task']} in {ref['run']} @ {ref['deployment']}"
    with sync_playwright() as pw, server(host) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            page = browser.new_page()
            requests = []
            page.on("request", lambda request: requests.append((request.method, request.url)))
            page.goto(url)
            snapshot = page.locator("#snapshot")
            expect(snapshot).to_contain_text(root["generation"])
            for source in root["data"]["cut"]["sources"]:
                expect(snapshot).to_contain_text(source["read_cut"])

            def find(kind, query, mode="exact"):
                page.get_by_label("Collection").select_option(kind)
                page.get_by_label("Match by").select_option(mode)
                page.locator("#lookup").fill(query)
                page.get_by_role("button", name="Find").click()

            # One old run: one derived index shard, its resource and the first
            # page of its invocations relation; no collection or other run.
            requests.clear()
            find("run", "local-materialization-v1")
            page.locator("#results button", has_text=f"local-materialization-v1 @ {inc['chain']}").click()
            detail = page.locator("#detail")
            expect(detail).to_contain_text("Invocations in this run")
            expect(detail.get_by_role("button", name="Inspect totals in local-materialization-v1")).to_have_count(1)
            run_shards = [r["ref"]["path"] for r in root["data"]["derived"]["id_index"]["runs"]]
            fetched = [u.removeprefix(url) for _, u in requests]
            assert len(fetched) == 3 and fetched[0] in run_shards, fetched

            # One stock run ID, four deployments: exact lookup lists each.
            find("run", "local-preview-v1")
            expect(page.locator("#results button")).to_have_count(3)

            # Search assets and inspect partitions.
            find("asset", "daily", mode="prefix")
            page.locator("#results button", has_text="daily:total").click()
            for day in DAYS:
                expect(detail).to_contain_text(day)
            expect(detail.get_by_role("button", name=f"Inspect total in local-preview-v1 @ {inc['week']}")).to_have_count(2)

            # Traverse three hops from the materialized asset, then retrace.
            find("asset", ASSET)
            page.locator("#results button", has_text=ASSET).click()
            for target in hops:
                page.get_by_role("button", name=f"Inspect {label(target)}").first.click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {target['task']}")
            expect(detail).to_contain_text("Accepted invocation receipt")
            expect(detail).to_contain_text("materialization_dag")
            for back in reversed(hops[:-1]):
                page.locator("#back").click()
                expect(page.locator("#status")).to_contain_text(f"Showing task {back['task']}")

            # Workers are a searchable collection; each links its attempts.
            [worker] = [w for w in collection(catalog, root, "workers") if w["deployment"]["id"] == inc["chain"]][:1]
            find("worker", worker["id"])
            page.locator("#results button", has_text=worker["id"]).first.click()
            expect(detail).to_contain_text("Accepted attempts")

            assert requests and all(m == "GET" and u.startswith(url) for m, u in requests), requests

            # A damaged sealed page is refused; no other source is consulted.
            [range_] = root["data"]["derived"]["id_index"]["assets"]
            shard = member(catalog, range_["ref"])["data"]
            target = catalog / [r for r in shard if r["key"] == "summary:total"][0]["resource"]["path"]
            target.write_bytes(target.read_bytes().replace(b'"asset"', b'"assex"'))
            find("asset", "summary:total")
            page.locator("#results button", has_text="summary:total").click()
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
