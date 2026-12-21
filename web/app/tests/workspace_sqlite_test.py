"""Browse one multi-run rustflow.read/2 export from stock SQLite sources with RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/app/tests/workspace_sqlite_test.py INSTALLED_FLOW [--evidence DIR]

The installed wheel builds four dedicated native databases: a weekly two-day
partitioned publication, its stopped (held) sibling, a dependent scalar
materialization chain and an ordinary four-task DAG. `flow catalog
export-workspace` seals every retained run of all four into one generation of
the versioned read model: content-addressed packs of paged collections,
point-read resources, paged relations and derived indexes, with the web app
as the export's index.html. Refusals keep the served head. With the
databases, sources and artifact stores renamed offline, Chromium on a plain
static GET server opens the app, reads one old run from its index leaf and
its pack, finds one stock run ID in three deployments, inspects civil-day
partitions, follows three lineage hops, opens a worker, refuses a damaged
pack, and runs the app's full real-export journey with axe in both themes.
"""

import argparse
import datetime
import gzip
import json
import os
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
from dependent_materialization import ASSET, SOURCE as CHAIN  # noqa: E402
from read_model import HEAD, Export, invocation_ref as inv  # noqa: E402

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
# A plain DAG runs on the execution engine, whose store `export-workspace`
# does not read (`flow catalog export-engine` publishes it). Budgets at their
# default values keep this stock source on its old route, unchanged otherwise.
STOCK_DAG = DAG + 'budgets = {"task_ms": 600000, "exchange_ms": 5000, "staging_ms": 30000}\n'
DAYS = ("civil-day:1730592000", "civil-day:1730764800")


def day_label(key):
    return datetime.datetime.fromtimestamp(int(key.split(":")[1]), datetime.timezone.utc).date().isoformat()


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
    for name, code, verb in (("chain", CHAIN, "materialize"), ("dag", STOCK_DAG, "run")):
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
    ex = Export(catalog)
    root, data = ex.root, ex.data
    assert data["format"]["version"] == "2.0" and data["captured_at"].endswith("Z")
    assert root["generation"] == reply["generation"] and data["cut"]["digest"] == reply["cut"]
    assert (catalog / "generations" / root["generation"] / "root.json").read_bytes() == ex.raw
    # The web app is the whole frontend; the legacy reader is not shipped.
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
    assert all(s["backend"] == "sqlite" for s in cuts)
    # No invocation or attempt collections: both are reached through runs.
    assert "invocations" not in data["collections"] and "attempts" not in data["collections"]
    assert "invocations" not in data["derived"]["id_index"]
    # Four databases reuse two stock run IDs; the deployment tells them apart.
    runs = ex.collection("runs")
    assert sorted((r["deployment"]["id"], r["id"]) for r in runs) == sorted([
        (inc["week"], "local-preview-v1"), (inc["held"], "local-preview-v1"),
        (inc["dag"], "local-preview-v1"), (inc["chain"], "local-materialization-v1")])
    invocations = ex.invocations()
    assert len(invocations) == 5 + 5 + 3 + 4
    attempts = ex.attempts()
    assert {a["status"] for a in attempts} <= {"succeeded", "failed", "unknown_effects", "blocked", "running"}
    workers = ex.collection("workers")
    assert {w["deployment"]["id"] for w in workers} == set(inc.values())
    accepted = [a for a in attempts if a["accepted"]]
    assert accepted and all(a["worker"]["type"] == "worker" for a in accepted)
    assets = {a["id"]: a for a in ex.collection("assets")}
    assert sorted(assets) == sorted([ASSET, "daily:total", "summary:total"])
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
    dag_rev = next(i["revision"] for i in invocations if i["deployment"]["id"] == inc["dag"])
    report = ex.get("invocations", inv(inc["dag"], "local-preview-v1", dag_rev, "report"))
    assert sorted(e["from"]["task"] for e in ex.related(report, "inputs")) == ["enrich", "extract"]
    # One run's resource and relations are one pack.
    chain = ex.get("runs", {"type": "run", "id": "local-materialization-v1", "deployment": inc["chain"]})
    assert chain["links"]["invocations"]["pack"] == chain["links"]["attempts"]["pack"]
    return ex.raw, root, inc, hops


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


def visit(s, hash_):
    """Open one page in a fresh document: a hash change within a loaded
    document can race the page it replaces."""
    s.page.goto("about:blank")
    s.goto(hash_)


def generation_files(seen):
    return [path.split("?")[0] for _, path in seen if "/generations/" in path]


def journey(catalog, root, inc, hops, evidence):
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

            # One stock run ID, three deployments: search lists each.
            page.keyboard.press("/")
            box = page.get_by_role("combobox", name="Search")
            box.fill("local-preview-v1")
            expect(page.get_by_role("option").filter(has_text="run ·")).to_have_count(3)
            page.keyboard.press("Escape")

            # Civil-day partitions of the weekly asset.
            visit(s, "#/assets/daily%3Atotal/partitions")
            browser_test.wait_ready(page, "total")
            for key in DAYS:
                expect(page.locator(f".pgrid button[aria-label^='{day_label(key)}']")).to_have_count(1)

            # Three lineage hops from the materialized asset's producer task,
            # then back through the browser history.
            visit(s, "#/assets/" + ASSET.replace(":", "%3A"))
            browser_test.wait_ready(page)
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
    raw, root, inc, hops = publish(flow, work, catalog)
    # Keep the export as published, before any journey or tamper check.
    shutil.copytree(catalog, evidence / "export", dirs_exist_ok=True)
    journey(catalog, root, inc, hops, evidence)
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
    print("PASS installed SQLite: one rustflow.read/2 workspace export from four stock databases; refusals "
          "preserve the head; with sources offline, the GET-only web app read one old run from its index leaf "
          "and pack, found one run ID in three deployments, showed two civil-day partitions, followed three "
          "lineage hops, refused a damaged pack and passed the real-export journey with axe.")


if __name__ == "__main__":
    main()
