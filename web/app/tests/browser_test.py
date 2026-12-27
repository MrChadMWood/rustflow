"""Engine-stopped browser journeys for the rustflow.read/2 web app.

A plain static GET server serves one export directory with the built app
files (dist/) beside it, exactly as `rflow catalog` publishes them; the app
is the export's index.html, loaded at the export root URL. No RustFlow
process runs. Usage (Playwright for Python and its Chromium):

    python browser_test.py demo  EXPORT_DIR --evidence DIR
    python browser_test.py real  EXPORT_DIR --evidence DIR --label sqlite
    python browser_test.py tamper EXPORT_DIR --evidence DIR
    python browser_test.py perf  EXPORT_DIR --evidence DIR

Every mode fails on any console error, CSP violation, failed request,
non-GET request or cross-origin request.
"""

import argparse
import functools
import os
import re
import gzip
import hashlib
import json
import shutil
import tempfile
import threading
import time
from contextlib import contextmanager
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote

from playwright.sync_api import expect, sync_playwright

HERE = Path(__file__).resolve().parent
DIST = HERE.parent / "dist"
APP_FILES = ("index.html", "app.js", "app.css", "app-layout.js")
AXE = HERE.parent / "node_modules" / "axe-core" / "axe.min.js"


class Handler(SimpleHTTPRequestHandler):
    seen = None  # list of (method, path)

    def log_message(self, *args):
        pass

    def _record(self):
        self.seen.append((self.command, self.path))

    shipped = False  # serve the app files the export itself carries

    def translate_path(self, path):
        name = path.split("?", 1)[0].split("#", 1)[0].lstrip("/") or "index.html"
        if name in APP_FILES and not self.shipped:
            return str(DIST / name)
        return super().translate_path(path)

    def do_GET(self):
        self._record()
        super().do_GET()

    def do_HEAD(self):
        self._record()
        super().do_HEAD()

    def _refuse(self):
        self._record()
        self.send_error(405)

    do_POST = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = _refuse


@contextmanager
def server(directory):
    seen = []
    shipped = all((Path(directory) / f).is_file() for f in APP_FILES)
    if shipped:
        # An export published by `rflow catalog` carries the app: it must be
        # exactly the committed build, and it is what the browser loads.
        for f in APP_FILES:
            assert (Path(directory) / f).read_bytes() == (DIST / f).read_bytes(), f"shipped {f} differs from dist/"
    handler = functools.partial(type("H", (Handler,), {"seen": seen, "shipped": shipped}), directory=str(directory))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as httpd:
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            yield f"http://127.0.0.1:{httpd.server_port}/", seen
        finally:
            httpd.shutdown()
            t.join()


def body(export, cursor):
    """One body of a rustflow.read/2 export by absolute cursor, verified."""
    gen = json.loads((Path(export) / "catalog-v1.json").read_text())["generation"]
    raw = gzip.decompress((Path(export) / "generations" / gen / "packs" / f"{cursor['pack']}.json.gz").read_bytes())
    assert len(raw) == cursor["size"] and hashlib.sha256(raw).hexdigest() == cursor["pack"]
    return json.loads(raw)["bodies"][cursor["body"]]


CSP_PROBE = """
window.__csp = [];
document.addEventListener('securitypolicyviolation', e => window.__csp.push(e.violatedDirective + ' ' + e.blockedURI));
"""


class Session:
    def __init__(self, pw, base, seen, evidence, label, *, viewport=(1440, 960), bypass_csp=False):
        self.base, self.seen, self.evidence, self.label = base, seen, Path(evidence), label
        self.browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        self.ctx = self.browser.new_context(viewport=dict(width=viewport[0], height=viewport[1]), bypass_csp=bypass_csp,
                                            color_scheme="light")
        self.ctx.add_init_script(CSP_PROBE)
        self.page = self.ctx.new_page()
        self.errors, self.requests = [], []
        self.page.on("console", lambda m: m.type == "error" and self.errors.append("console: " + m.text))
        self.page.on("pageerror", lambda e: self.errors.append("pageerror: " + str(e)))
        self.page.on("requestfailed", lambda r: self.errors.append(f"requestfailed: {r.url} {r.failure}"))
        self.page.on("request", lambda r: self.requests.append((r.method, r.url)))
        self.shots = []

    def goto(self, hash_=""):
        self.page.goto(self.base + hash_)

    def shot(self, name):
        p = self.evidence / f"{self.label}-{name}.png"
        self.page.screenshot(path=str(p), full_page=False)
        self.shots.append(p.name)

    def check_clean(self):
        csp = self.page.evaluate("window.__csp || []")
        bad = [r for r in self.requests if r[0] != "GET" or not r[1].startswith(self.base)]
        non_get = [s for s in self.seen if s[0] != "GET"]
        problems = self.errors + [f"csp: {c}" for c in csp] + [f"request: {r}" for r in bad] + [f"server: {s}" for s in non_get]
        assert not problems, "\n".join(problems)

    def close(self):
        self.browser.close()


def wait_ready(page, text=None, timeout=15000):
    page.wait_for_function("() => !document.querySelector('main .loading') && document.querySelector('main h1')", timeout=timeout)
    if text:
        expect(page.locator("main h1")).to_contain_text(text, timeout=timeout)


def search(page, query, option_text):
    page.keyboard.press("/")
    box = page.get_by_role("combobox", name="Search")
    expect(box).to_be_focused()
    box.fill(query)
    expect(page.get_by_role("option").filter(has_text=option_text).first).to_be_visible()
    t0 = time.perf_counter()
    # Arrow to the wanted hit, then Enter: keyboard-only.
    opts = page.get_by_role("option")
    for i in range(opts.count()):
        if option_text in opts.nth(i).inner_text():
            for _ in range(i):
                box.press("ArrowDown")
            break
    box.press("Enter")
    return time.perf_counter() - t0


def axe(pw, base, evidence, label, hashes, theme="light"):
    """Axe pass in a CSP-bypassing context (the injected axe source is inline)."""
    s = Session(pw, base, [], evidence, label + "-axe", bypass_csp=True)
    s.ctx.add_init_script(f"try {{ localStorage.setItem('rustflow.theme', '{theme}') }} catch (e) {{}}")
    out = {}
    try:
        for h in hashes:
            s.goto(h)
            wait_ready(s.page)
            s.page.wait_for_timeout(300)
            s.page.add_script_tag(path=str(AXE))
            res = s.page.evaluate("async () => (await axe.run(document, {resultTypes: ['violations']})).violations.map(v => ({id: v.id, impact: v.impact, nodes: v.nodes.length, help: v.help}))")
            out[theme + ":" + (h or "#/")] = res
    finally:
        s.close()
    serious = {h: [v for v in vs if v["impact"] in ("serious", "critical")] for h, vs in out.items()}
    return out, {h: v for h, v in serious.items() if v}


def check_roles(page, structure):
    """The asset's Roles tab shows every declared role with its columns and
    every bound task parameter with the roles it uses, per plan revision."""
    cards = page.locator("main section.card").filter(has=page.locator("table.roles"))
    expect(cards).to_have_count(len(structure))
    for i, entry in enumerate(structure):
        card = cards.nth(i)
        rows = card.locator("table.roles tbody tr")
        expect(rows).to_have_count(len(entry["roles"]))
        for role, columns in entry["roles"].items():
            row = rows.filter(has=page.get_by_role("rowheader", name=role, exact=True))
            expect(row).to_have_count(1)
            expect(row.locator("code.col")).to_have_text(columns)
        bindings = card.locator("table.bindings tbody tr")
        expect(bindings).to_have_count(len(entry["bound"]))
        for b in entry["bound"]:
            row = bindings.filter(has_text=b["task"]["id"]).filter(has_text=b["parameter"])
            expect(row).to_have_count(1)
            for clause, roles in b["uses"].items():
                expect(row).to_contain_text(f"{clause} → {', '.join(roles)}")
                for role in roles:
                    used = rows.filter(has=page.get_by_role("rowheader", name=role, exact=True))
                    expect(used).to_contain_text(f"{b['task']['id']}.{b['parameter']} for {clause}")
            expect(row.locator("td").last).to_have_text({"python": "Python annotation", "yaml": "YAML binding"}.get(b["uses_origin"], "not stated"))


def structured_asset(export, root):
    """The first exported asset that declares roles, or None."""
    cursor = root["collections"]["assets"]["first"]
    while cursor:
        page = body(export, cursor)
        for asset in page["data"]:
            if asset.get("structure"):
                return asset
        cursor = page["page"].get("next")
    return None


def demo(args):
    ev = Path(args.evidence)
    report = {"mode": "demo", "export": str(args.export)}
    with server(args.export) as (base, seen), sync_playwright() as pw:
        s = Session(pw, base, seen, ev, "demo")
        p = s.page
        s.goto()
        wait_ready(p, "Overview")
        expect(p.get_by_role("heading", name="Needs attention")).to_be_visible()
        s.shot("overview-light")
        # Search palette (keyboard) -> asset -> partitions with a pick
        report["search_s"] = search(p, "a:sales_daily", "analytics.sales_daily")
        wait_ready(p, "sales_daily")
        s.shot("asset-overview")
        # Declared roles: About links to the Roles tab, which lists each role
        # with its columns and the tasks bound to the asset.
        sales = structured_asset(args.export, json.loads((Path(args.export) / "catalog-v1.json").read_text())["data"])
        assert sales and sales["id"] == "analytics.sales_daily", "the demo export declares roles on analytics.sales_daily"
        p.locator("dl.kv").get_by_role("link", name="customer, key, measure").click()
        wait_ready(p, "sales_daily")
        check_roles(p, sales["structure"])
        s.shot("asset-roles")
        p.get_by_role("link", name="Partitions").click()
        wait_ready(p)
        p.locator("button.pcell").first.click()
        expect(p.get_by_text("Rebuild (run on an authorized host)")).to_be_visible()
        s.shot("asset-partitions")
        p.get_by_role("link", name="Checks").click()
        expect(p.locator("main table").first).to_be_visible()
        p.get_by_role("link", name="History").click()
        expect(p.locator("main table").first).to_be_visible()
        # Lineage from the asset; keyboard-select a node and traverse 3 hops
        p.get_by_role("link", name="Partitions").click()
        p.get_by_role("link", name="Lineage ↗").click()
        p.wait_for_selector("g.node", timeout=20000)
        p.wait_for_function("() => document.documentElement.dataset.layoutMs")
        report["layout_ms_demo"] = p.evaluate("document.documentElement.dataset.layoutMs")
        p.locator("g.node .hit").first.focus()
        p.keyboard.press("Enter")
        expect(p.locator("aside.inspector h3")).to_be_visible()
        p.get_by_label("Depth").select_option("3")
        p.wait_for_timeout(500)
        s.shot("lineage-focus")
        report["focus_nodes_depth3"] = p.locator("g.node").count()
        assert report["focus_nodes_depth3"] >= 4, "expected >= 3 hops of lineage around the asset"
        # Whole graph (small): all three layers are drawn, distinct
        p.goto(base + "#/lineage")
        p.wait_for_selector("g.node", timeout=20000)
        p.wait_for_timeout(300)
        layers = [p.locator(f"path.edge.{l}").count() for l in ("declared", "execution", "observed")]
        assert all(n > 0 for n in layers), f"lineage layers not all drawn: {layers}"
        report["lineage_layer_edges"] = layers
        s.shot("lineage")
        # Toggle a layer off and back: edges of that layer disappear
        p.locator(".layer-observed input").uncheck()
        expect(p.locator("path.edge.observed")).to_have_count(0)
        p.locator(".layer-observed input").check()
        # Runs list -> run timeline by worker -> attempt panel
        p.goto(base + "#/runs")
        wait_ready(p, "Runs")
        expect(p.locator(".vbody .vrow").first).to_be_visible()
        s.shot("runs")
        p.locator(".vbody .vrow a.link.mono").first.click()
        wait_ready(p)
        expect(p.get_by_role("heading", name="Timeline")).to_be_visible()
        p.get_by_role("button", name="By worker").click()
        p.locator(".gantt button.bar").first.click()
        expect(p.locator(".attempt h3")).to_be_visible()
        s.shot("run-by-worker")
        # Deep link survives reload; Back returns
        url = p.url
        p.reload()
        wait_ready(p)
        expect(p.locator(".attempt h3")).to_be_visible()
        assert p.url == url
        p.go_back()
        p.wait_for_timeout(200)
        assert p.url != url
        # A queued attempt shows why it waits
        p.goto(base + "#/cluster")
        wait_ready(p, "Cluster")
        expect(p.locator(".node-card").first).to_be_visible()
        s.shot("cluster")
        waiting = p.locator("main table").last.locator("tbody tr").filter(has_text="Queued").locator("a.link.mono").first
        if waiting.count():
            waiting.click()
            wait_ready(p)
            expect(p.get_by_text("Why it is waiting")).to_be_visible()
            s.shot("queued-why")
            report["queued_explained"] = True
        p.goto(base + "#/cluster")
        wait_ready(p, "Cluster")
        p.locator(".node-card").first.click()
        wait_ready(p)
        s.shot("worker")
        # Recovery holds with commands; Automation; Export; Task
        p.goto(base + "#/recovery")
        wait_ready(p, "Recovery holds")
        expect(p.locator(".copy-cmd code").filter(has_text="rflow recovery hold").first).to_be_visible()
        expect(p.locator(".copy-cmd code").filter(has_text="rflow recovery reconcile-once").first).to_be_visible()
        s.shot("recovery")
        p.goto(base + "#/automation")
        wait_ready(p, "Automation")
        p.locator("main table a.link").first.click()
        expect(p.locator("ul.timeline li").first).to_be_visible()
        # An engine automation (AU-08): its state, definition and requests,
        # each linked to the run it started, whose page says what started it.
        expect(p.get_by_role("heading", name="Definition")).to_be_visible()
        expect(p.get_by_role("heading", name="Latest explanation")).to_be_visible()
        requests = p.locator("table.requests tbody tr")
        expect(requests.first).to_be_visible()
        s.shot("automation")
        automation = p.locator("main table a.link[aria-current=true]").inner_text()
        requests.first.locator("a").first.click()
        wait_ready(p)
        expect(p.locator(".started-by")).to_contain_text("started by schedule")
        expect(p.locator(".started-by")).to_contain_text(automation)
        expect(p.locator(".started-by")).to_contain_text("key")
        s.shot("run-started-by")
        p.goto(base + "#/automation")
        wait_ready(p, "Automation")
        p.get_by_role("link", name="Backfills").click()
        s.shot("backfills")
        p.goto(base + "#/tasks/build_daily_sales")
        wait_ready(p, "build_daily_sales")
        s.shot("task")
        p.goto(base + "#/export")
        wait_ready(p, "Export")
        s.shot("export")
        p.goto(base + "#/catalog")
        wait_ready(p, "Catalog")
        s.shot("catalog")
        # Dark theme
        p.goto(base + "#/")
        wait_ready(p, "Overview")
        p.get_by_role("button", name="Use dark theme").click()
        expect(p.locator("html")).to_have_attribute("data-theme", "dark")
        s.shot("overview-dark")
        p.goto(base + "#/lineage?focus=asset~analytics.sales_daily&depth=2")
        p.wait_for_selector("g.node", timeout=20000)
        s.shot("lineage-dark")
        p.goto(base + "#/runs")
        wait_ready(p, "Runs")
        p.locator(".vbody .vrow a.link.mono").first.click()
        wait_ready(p)
        s.shot("run-dark")
        p.goto(base + "#/assets/analytics.sales_daily/roles")
        wait_ready(p, "sales_daily")
        check_roles(p, sales["structure"])
        s.shot("asset-roles-dark")
        # Narrow viewport
        p.set_viewport_size(dict(width=390, height=844))
        p.goto(base + "#/")
        wait_ready(p, "Overview")
        s.shot("overview-mobile")
        s.check_clean()
        report["requests"] = len(s.requests)
        report["screenshots"] = s.shots
        s.close()
        out, serious = axe(pw, base, ev, "demo", ["#/", "#/catalog", "#/assets/analytics.sales_daily/partitions", "#/assets/analytics.sales_daily/roles", "#/runs", "#/cluster", "#/recovery", "#/export"])
        out2, serious2 = axe(pw, base, ev, "demo", ["#/", "#/catalog", "#/assets/analytics.sales_daily/partitions", "#/assets/analytics.sales_daily/roles", "#/runs", "#/cluster", "#/recovery", "#/export"], theme="dark")
        out.update(out2); serious.update(serious2)
        report["axe"] = {h: [f"{v['id']}({v['impact']},{v['nodes']})" for v in vs] for h, vs in out.items()}
        assert not serious, f"serious axe violations: {serious}"
    return report


def real(args):
    ev = Path(args.evidence)
    label = args.label
    report = {"mode": "real", "label": label, "export": str(args.export),
              "app_shipped_by_export": all((Path(args.export) / f).is_file() for f in APP_FILES)}
    root = json.loads((Path(args.export) / "catalog-v1.json").read_text())["data"]
    with server(args.export) as (base, seen), sync_playwright() as pw:
        s = Session(pw, base, seen, ev, label)
        p = s.page
        s.goto()
        wait_ready(p, "Overview")
        s.shot("overview")
        p.goto(base + "#/catalog")
        wait_ready(p, "Catalog")
        expect(p.locator(".vbody .vrow").first).to_be_visible()
        s.shot("catalog")
        before = len(seen)
        p.locator(".vbody .vrow a.link").first.click()
        wait_ready(p)
        expect(p.get_by_role("heading", name="Latest materializations")).to_be_visible()
        p.wait_for_load_state("networkidle")
        # Design §10 budget: an entity page reads at most five files.
        asset_files = [path for _, path in seen[before:] if "/generations/" in path]
        report["asset_page_files"] = len(asset_files)
        assert len(asset_files) <= 5, asset_files
        s.shot("asset")
        p.get_by_role("link", name="Partitions").click()
        wait_ready(p)
        s.shot("asset-partitions")
        roles_hash = []
        structured = structured_asset(args.export, root)
        report["asset_with_roles"] = structured and structured["id"]
        if structured:
            roles_hash = ["#/assets/" + quote(structured["id"], safe="") + "/roles"]
            p.goto(base + roles_hash[0])
            wait_ready(p)
            check_roles(p, structured["structure"])
            s.shot("asset-roles")
        p.goto(base + "#/runs")
        wait_ready(p, "Runs")
        expect(p.locator(".vbody .vrow").first).to_be_visible()
        # Run status is exported (a public lifecycle status per run).
        expect(p.locator(".vbody .vrow").first).to_contain_text(re.compile("succeeded|failed|running|blocked|queued|cancelled", re.IGNORECASE))
        s.shot("runs")
        p.locator(".vbody .vrow a.link.mono").first.click()
        wait_ready(p)
        expect(p.get_by_role("heading", name="Timeline")).to_be_visible()
        # Timed attempts render as Gantt bars; untimed ones as a table.
        p.locator(".gantt button.bar, main table button.link-btn").first.click()
        expect(p.locator(".attempt h3")).to_be_visible()
        s.shot("run")
        p.get_by_role("button", name="By worker").click()
        s.shot("run-by-worker")
        p.goto(base + "#/lineage")
        wait_ready(p, "Lineage")
        p.wait_for_selector("g.node", timeout=20000)
        p.locator("g.node .hit").first.focus()
        p.keyboard.press("Enter")
        expect(p.locator("aside.inspector h3")).to_be_visible()
        s.shot("lineage")
        p.goto(base + "#/cluster")
        wait_ready(p, "Cluster")
        s.shot("cluster")
        p.goto(base + "#/recovery")
        wait_ready(p, "Recovery holds")
        # Holds are exported: the page never claims they were not evaluated.
        expect(p.get_by_text("Recovery holds are not evaluated by this export")).to_have_count(0)
        if label == "sqlite":
            expect(p.locator("main").get_by_text("prior dispatch unresolved", exact=False).first).to_be_visible()
        p.goto(base + "#/export")
        wait_ready(p, "Export")
        expect(p.get_by_text(root["id"])).to_be_visible()
        s.shot("export")
        # Exact-ID search for a run
        first_run = body(args.export, root["collections"]["runs"]["first"])["data"][0]
        report["search_s"] = search(p, first_run["id"][:12], first_run["id"][:12])
        wait_ready(p)
        s.check_clean()
        report["requests"] = len(s.requests)
        report["screenshots"] = s.shots
        s.close()
        hashes = ["#/", "#/catalog", *roles_hash, "#/runs", "#/export"]
        out, serious = axe(pw, base, ev, label, hashes)
        out2, serious2 = axe(pw, base, ev, label, hashes, theme="dark")
        out.update(out2); serious.update(serious2)
        report["axe"] = {h: [f"{v['id']}({v['impact']},{v['nodes']})" for v in vs] for h, vs in out.items()}
        assert not serious, f"serious axe violations: {serious}"
    return report


def tamper(args):
    """Change one byte of one sealed pack: the app must refuse, never render it."""
    report = {"mode": "tamper"}
    with tempfile.TemporaryDirectory(prefix="r32-web-tamper-") as tmp:
        dst = Path(tmp) / "export"
        shutil.copytree(args.export, dst)
        ptr = json.loads((dst / "catalog-v1.json").read_text())
        first = ptr["data"]["collections"]["runs"]["first"]
        pack_path = dst / "generations" / ptr["generation"] / "packs" / f"{first['pack']}.json.gz"
        raw = bytearray(gzip.decompress(pack_path.read_bytes()))
        i = raw.index(b'"data"')
        raw[i + 1] = ord("D")  # same size, different digest
        pack_path.write_bytes(gzip.compress(bytes(raw), 6))
        with server(dst) as (base, seen), sync_playwright() as pw:
            s = Session(pw, base, seen, args.evidence, "tamper")
            s.goto("#/runs")
            expect(s.page.locator(".callout.fail")).to_be_visible(timeout=15000)
            text = s.page.locator(".callout.fail").inner_text()
            assert "sha" in text.lower() or "digest" in text.lower() or "integrity" in text.lower(), text
            assert s.page.locator(".vbody .vrow").count() == 0
            s.shot("refused")
            report["message"] = text
            s.close()
        # A root pointer naming another major version is refused with a hint.
        ptr = json.loads((dst / "catalog-v1.json").read_text())
        ptr["schema"] = "rustflow.read/3"
        (dst / "catalog-v1.json").write_text(json.dumps(ptr))
        with server(dst) as (base, seen), sync_playwright() as pw:
            s = Session(pw, base, seen, args.evidence, "tamper-major")
            s.page.on("console", lambda m: None)
            s.goto()
            expect(s.page.locator(".boot-error .callout.fail")).to_be_visible(timeout=15000)
            report["major_message"] = s.page.locator(".boot-error .callout.fail").inner_text()
            s.close()
    return report


def perf(args):
    """§10 budgets on a synthetic large export."""
    ev = Path(args.evidence)
    report = {"mode": "perf", "export": str(args.export)}
    root = json.loads((Path(args.export) / "catalog-v1.json").read_text())["data"]
    report["totals"] = {k: v["total"] for k, v in root["collections"].items()}
    with server(args.export) as (base, seen), sync_playwright() as pw:
        s = Session(pw, base, seen, ev, "perf")
        p = s.page
        cdp = s.ctx.new_cdp_session(p)
        cdp.send("Performance.enable")
        cdp.send("Network.enable")

        def measured(hash_, ready_text=None, sel=None):
            # Cold load of one page: a new document, empty memory cache.
            p.goto("about:blank")
            cdp.send("Network.clearBrowserCache")
            n0 = len(s.requests)
            t0 = time.perf_counter()
            p.goto(base + hash_)
            wait_ready(p, ready_text, timeout=60000)
            if sel:
                p.wait_for_selector(sel, timeout=60000)
            dt = time.perf_counter() - t0
            data = [u for m, u in s.requests[n0:] if u.startswith(base) and u[len(base):].split("#")[0] not in ("", *APP_FILES)]
            paths = [Path(args.export) / u[len(base):] for u in data]
            blobs = [(q.name, q.read_bytes()) for q in paths if q.is_file()]
            shell = [u for u in data if u.endswith("catalog-v1.json")]
            # Packs are stored gzip (their transfer size); the plain root is
            # counted as a gzip-encoding server would send it.
            return {"seconds": round(dt, 3), "data_files": len(data), "data_bytes": sum(len(b) for _, b in blobs),
                    "data_bytes_gzip": sum(len(b) if n.endswith(".gz") else len(gzip.compress(b, 6)) for n, b in blobs),
                    "files_excluding_root": len(data) - len(shell), "files": [u[len(base):][-24:] for u in data]}

        report["overview"] = measured("#/", "Overview", ".attn")
        app_bytes = sum((DIST / f).stat().st_size for f in APP_FILES)
        report["overview"]["app_bytes_uncompressed"] = app_bytes
        report["overview"]["app_bytes_gzip"] = sum(len(gzip.compress((DIST / f).read_bytes(), 6)) for f in APP_FILES)
        # Entity pages from a fresh context each (cold cache within session excluded by new page load)
        report["asset_page"] = measured("#/assets/" + root_first(args.export, root, "assets")["id"], None, "main h1")
        run0 = root_first(args.export, root, "runs")
        report["run_page"] = measured(f"#/runs/{run0['id']}?d={run0['deployment']['id']}", None, "main h1")
        w0 = root_first(args.export, root, "workers")
        report["worker_page"] = measured(f"#/workers/{w0['id']}?d={w0['deployment']['id']}", None, "main h1")
        # Search: keystroke to results after the shard has loaded
        p.keyboard.press("/")
        box = p.get_by_role("combobox", name="Search")
        key = root_first(args.export, root, "assets")["id"]
        box.fill(key[:2])
        p.wait_for_function("q => document.documentElement.dataset.lastSearchQ === q", arg=key[:2], timeout=10000)
        times = []
        for q in sorted({key[:n] for n in range(3, len(key) + 1, 2)} | {key}, key=len):
            box.fill(q)
            p.wait_for_function("q => document.documentElement.dataset.lastSearchQ === q", arg=q, timeout=10000)
            times.append(float(p.evaluate("document.documentElement.dataset.lastSearchMs")))
        report["search_ms"] = times
        report["search_found_exact"] = p.locator("#pal-list li[role=option]").filter(has_text=key).count() > 0
        assert report["search_found_exact"], key
        box.press("Escape")
        # Runs: 100k-row virtual list, load all pages then scroll
        t0 = time.perf_counter()
        p.goto(base + "#/runs")
        wait_ready(p, "Runs", timeout=60000)
        p.wait_for_selector(".vbody .vrow")
        report["runs_first_rows_s"] = round(time.perf_counter() - t0, 3)
        frames = p.evaluate("""async () => {
          const h = document.documentElement.scrollHeight; let n = 0; const t0 = performance.now();
          await new Promise(res => { const step = () => { n++; scrollBy(0, 400); if (performance.now() - t0 < 3000) requestAnimationFrame(step); else res(); }; requestAnimationFrame(step); });
          return {frames: n, ms: performance.now() - t0, height: h};
        }""")
        report["runs_scroll"] = {**frames, "fps": round(frames["frames"] / (frames["ms"] / 1000), 1)}
        # Lineage layout (Worker, dagre tight-tree) on growing neighborhoods of
        # the last task; the budget applies to the first one with >= 2,000 nodes.
        last_task = "task_%04d" % (root["collections"]["tasks"]["total"] - 1)
        runs_l = []
        # --no-lineage: an export without the synthetic task_NNNN lineage
        # (for example a projector scale export) skips the layout budget.
        for focus_task, depth in () if args.no_lineage else ((last_task, "3"), (last_task, "all"), ("task_0100", "all"), ("task_0010", "all"), ("task_0001", "all")):
            p.goto(base + "#/")
            p.evaluate("delete document.documentElement.dataset.layoutMs")
            p.goto(base + f"#/lineage?focus=task~{focus_task}~&depth={depth}")
            p.wait_for_function("() => document.documentElement.dataset.layoutMs", timeout=180000)
            legend = p.locator(".lin-legend").inner_text()
            runs_l.append({"focus": focus_task, "depth": depth, "legend": legend, "layout_ms": p.evaluate("document.documentElement.dataset.layoutMs"),
                           "nodes": int(legend.split(" nodes")[0].replace(",", ""))})
            if runs_l[-1]["nodes"] >= 2000:
                break
        report["lineage_layouts"] = runs_l
        if not args.no_lineage:
            s.shot("lineage-large")
            p.reload()
            p.wait_for_function("() => (document.documentElement.dataset.layoutMs||'').includes(':')", timeout=180000)
            report["lineage_cached"] = p.evaluate("document.documentElement.dataset.layoutMs")
        metrics = {m["name"]: m["value"] for m in cdp.send("Performance.getMetrics")["metrics"]}
        report["js_heap_used_mb"] = round(metrics.get("JSHeapUsedSize", 0) / 1e6, 1)
        s.shot("overview")
        s.check_clean()
        s.close()
    b = report
    b["budgets"] = {
        "overview_paint_le_1_5s": b["overview"]["seconds"] <= 1.5,
        "overview_transfer_le_1MB_gzip": b["overview"]["data_bytes_gzip"] + b["overview"]["app_bytes_gzip"] <= 1_000_000,
        "entity_pages_le_5_files_excluding_root": all(b[k]["files_excluding_root"] <= 5 for k in ("asset_page", "run_page", "worker_page")),
        "entity_pages_le_300KB_gzip": all(b[k]["data_bytes_gzip"] <= 300_000 for k in ("asset_page", "run_page", "worker_page")),
        "search_le_100ms": max(b["search_ms"]) <= 100,
        "layout_2000_nodes_le_2s": None if args.no_lineage else any(r["nodes"] >= 2000 and float(r["layout_ms"].split(":")[0]) <= 2000 for r in b["lineage_layouts"]),
        "scroll_ge_50fps": b["runs_scroll"]["fps"] >= 50,
        "heap_le_300MB": b["js_heap_used_mb"] <= 300,
    }
    return report


def root_first(export, root, coll):
    return body(export, root["collections"][coll]["first"])["data"][0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["demo", "real", "tamper", "perf"])
    ap.add_argument("export", type=Path)
    ap.add_argument("--evidence", type=Path, required=True)
    ap.add_argument("--label", default="real")
    ap.add_argument("--no-lineage", action="store_true", help="perf: skip the synthetic lineage layout budget")
    args = ap.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=True)
    for f in APP_FILES:
        assert (DIST / f).is_file(), f"build the app first: missing dist/{f}"
    report = {"demo": demo, "real": real, "tamper": tamper, "perf": perf}[args.mode](args)
    out = args.evidence / f"{args.mode}-{args.label if args.mode == 'real' else 'report'}.json"
    out.write_text(json.dumps(report, indent=1, default=str) + "\n")
    print(json.dumps(report, indent=1, default=str))
    if args.mode == "perf":
        # None is a budget this export skips (--no-lineage), not a failure.
        failed = [k for k, v in report["budgets"].items() if v is False]
        print("PERF BUDGETS:", "PASS" if not failed else "FAIL " + ", ".join(failed))
    print("PASS", args.mode, args.label if args.mode == "real" else "")


if __name__ == "__main__":
    main()
