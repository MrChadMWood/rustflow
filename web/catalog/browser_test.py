"""Focused engine-stopped journey using the stock Python static GET handler."""

import datetime
import functools
import hashlib
import json
import os
import tempfile
import threading
from contextlib import contextmanager
from copy import deepcopy
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from fixture import publish_root, stage, stage_frontend, write_member
from playwright.sync_api import expect, sync_playwright

UNAVAILABLE = "Catalog data unavailable or invalid. No other generation or live source was used."


@contextmanager
def server(directory):
    handler = functools.partial(SimpleHTTPRequestHandler, directory=directory)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as httpd:
        worker = threading.Thread(target=httpd.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{httpd.server_port}/catalog/"
        finally:
            httpd.shutdown()
            worker.join()


def open_run(page):
    page.get_by_label("Collection").select_option("run")
    page.get_by_label("Exact ID").fill("run:alpha")
    page.get_by_role("button", name="Find").click()
    expect(page.locator("#status")).to_have_text("Exact match in this snapshot")
    page.get_by_role("button", name="Daily pipeline — run:alpha").click()


def prefix_fixture(directory, generation):
    root = stage(directory, generation, "72")

    def member(kind, type_, data):
        return write_member(directory, generation, "pages", dict(
            format=root["format"], generation=generation, type=type_, kind=kind, data=data,
        ))

    def shard(kind, ids):
        rows = []
        for id_ in ids:
            detail = dict(id=id_, label="Shared label", status=None, source_url=None, lineage=None)
            detail["attempts" if kind == "run" else "partitions"] = None
            rows.append(dict(id=id_, label=detail["label"], detail=member(kind, "detail", detail)))
        return dict(first=ids[0], last=ids[-1], ref=member(kind, "index", rows))

    root["indexes"]["asset"] = [shard("asset", ids) for ids in [
        ["anchor"], ["group-0", "group/A", "group/a"], ["group/b", "group/b:2"],
        ["group/c", "group0"], ["middle-a", "middle-z"], ["z:asset"],
    ]]
    root["indexes"]["run"] = [shard("run", ids) for ids in [
        ["job-0"], ["job.A", "job.a"], ["job.b", "job/z"], ["job0", "run:secret"],
    ]]
    return root


def check_prefix_discovery(browser, directory, url):
    root = prefix_fixture(directory, "prefix-g1")
    assets = [p["ref"]["path"] for p in root["indexes"]["asset"]]
    runs = [p["ref"]["path"] for p in root["indexes"]["run"]]
    for path in (assets[-1], runs[0], runs[-1]):
        (directory / path).unlink()
    publish_root(directory, root)

    def open_view():
        view = browser.new_page()
        requests = []
        view.on("request", lambda r: requests.append((r.method, r.url)))
        view.goto(url)
        expect(view.locator("#status")).to_have_text("Page 1 of 6")
        return view, requests

    def assert_reads(requests, *paths):
        assert [target for _, target in requests if "/pages/" in target] == [url + p for p in paths]
        assert requests.count(("GET", url + "catalog-v1.json")) == 1
        allowed = {url + p for p in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *paths)}
        assert all(method == "GET" and target in allowed for method, target in requests)

    def search(view, term, message):
        entry = view.locator("#lookup")
        entry.fill(term)
        entry.press("Enter")
        expect(view.locator("#status")).to_have_text(message)

    def results(view, *ids):
        buttons = view.locator("#results button")
        if ids:
            expect(buttons).to_have_text([f"Shared label — {id_}" for id_ in ids])
        else:
            expect(buttons).to_have_count(0)
        expect(view.get_by_role("heading", name="Discovery")).to_be_focused()

    page, requests = open_view()
    assert_reads(requests, assets[0])
    page.get_by_label("Match by").select_option("prefix")
    expect(page.get_by_label("ID prefix (case-sensitive)")).to_be_visible()
    for invalid in ("   ", "group/*"):
        search(page, invalid, "Enter a nonempty catalog ID prefix.")
        expect(page.locator("#lookup")).to_be_focused()
        assert_reads(requests, assets[0])
    absent = "No match in this snapshot scope"
    for missing in ("Group/", "group0x"):
        # No case folding, and a prefix longer than a bound can be in a gap.
        search(page, missing, absent)
        results(page)
        assert_reads(requests, assets[0])

    # A broad prefix selects three candidate pages, not the whole collection.
    # Submitting must fetch just the first one (no prefetch).
    search(page, "g", "Prefix page 1 of 3 — matches on this page: 3")
    results(page, "group-0", "group/A", "group/a")
    assert_reads(requests, assets[0], assets[1])

    # Turn over the root before fetching any of the remaining prefix pages.
    successor = prefix_fixture(directory, "prefix-g2")
    publish_root(directory, successor)
    search(page, "group/", "Prefix page 1 of 3 — matches on this page: 2")
    results(page, "group/A", "group/a")
    previous = page.get_by_role("button", name="Previous page")
    next_ = page.get_by_role("button", name="Next page")
    expect(previous).to_be_disabled()
    page.locator("#lookup").fill("unsubmitted")
    next_.click()
    expect(page.locator("#status")).to_have_text("Prefix page 2 of 3 — matches on this page: 2")
    results(page, "group/b", "group/b:2")
    assert_reads(requests, assets[0], assets[1], assets[1], assets[2])
    next_.click()
    expect(page.locator("#status")).to_have_text("Prefix page 3 of 3 — matches on this page: 1")
    results(page, "group/c")
    expect(next_).to_be_disabled()
    assert_reads(requests, assets[0], assets[1], assets[1], assets[2], assets[3])
    page.keyboard.press("Tab")
    expect(page.get_by_role("button", name="Shared label — group/c")).to_be_focused()
    page.keyboard.press("Enter")
    expect(page.locator("#status")).to_have_text("Showing asset group/c in generation prefix-g1.")
    expect(page.get_by_role("heading", name="Entity detail")).to_be_focused()
    asset_detail = json.loads((directory / assets[3]).read_bytes())["data"][0]["detail"]["path"]
    previous.click()
    expect(page.locator("#status")).to_have_text("Prefix page 2 of 3 — matches on this page: 2")
    results(page, "group/b", "group/b:2")
    assert_reads(requests, assets[0], assets[1], assets[1], assets[2], assets[3], asset_detail, assets[2])

    # Bounds can contain a prefix with no corresponding row.
    search(page, "middle-p", "Prefix page 1 of 1 — matches on this page: 0")
    results(page)
    expect(previous).to_be_disabled()
    expect(next_).to_be_disabled()
    assert_reads(requests, assets[0], assets[1], assets[1], assets[2], assets[3], asset_detail, assets[2], assets[4])

    before = len(requests)
    page.get_by_label("Collection").select_option("run")
    search(page, "job.", "Prefix page 1 of 2 — matches on this page: 2")
    results(page, "job.A", "job.a")
    assert requests[before:] == [("GET", url + runs[1])]
    next_.click()
    expect(page.locator("#status")).to_have_text("Prefix page 2 of 2 — matches on this page: 1")
    results(page, "job.b")
    expect(next_).to_be_disabled()
    page.get_by_label("Match by").select_option("exact")
    search(page, "job.", absent)
    results(page)
    search(page, "job.b", "Exact match in this snapshot")
    results(page, "job.b")
    expect(previous).to_be_disabled()
    expect(next_).to_be_disabled()
    page.get_by_role("button", name="Shared label — job.b").click()
    expect(page.locator("#status")).to_have_text("Showing run job.b in generation prefix-g1.")
    run_detail = json.loads((directory / runs[2]).read_bytes())["data"][0]["detail"]["path"]
    assert_reads(requests, assets[0], assets[1], assets[1], assets[2], assets[3], asset_detail,
                 assets[2], assets[4], runs[1], runs[2], runs[2], run_detail)
    page.close()

    # Reloaded readers use only the successor's ranges and member paths.
    page, requests = open_view()
    page.get_by_label("Collection").select_option("run")
    page.get_by_label("Match by").select_option("prefix")
    search(page, "job.b", "Prefix page 1 of 1 — matches on this page: 1")
    results(page, "job.b")
    page.get_by_role("button", name="Shared label — job.b").click()
    expect(page.locator("#status")).to_have_text("Showing run job.b in generation prefix-g2.")
    asset = successor["indexes"]["asset"][0]["ref"]["path"]
    candidate = successor["indexes"]["run"][2]["ref"]["path"]
    detail = json.loads((directory / candidate).read_bytes())["data"][0]["detail"]["path"]
    assert_reads(requests, asset, candidate, detail)
    page.close()

    def check_bad_member(fault):
        changed = prefix_fixture(directory, f"prefix-bad-{fault}")
        target = changed["indexes"]["run"][2]
        index = json.loads((directory / target["ref"]["path"]).read_bytes())
        if fault == "bounds":
            # Still has a matching row, but an unshown row violates the pin.
            index["data"][-1]["id"] = "job/y"
        elif fault == "generation":
            index["generation"] = root["generation"]
        elif fault == "detail-id":
            payload = json.loads((directory / index["data"][0]["detail"]["path"]).read_bytes())
            payload["data"]["id"] = "job.a"
            index["data"][0]["detail"] = write_member(directory, changed["generation"], "pages", payload)
        target["ref"] = write_member(directory, changed["generation"], "pages", index)
        publish_root(directory, changed)
        failed, reads = open_view()
        failed.get_by_label("Collection").select_option("run")
        failed.get_by_label("Match by").select_option("prefix")
        paths = [changed["indexes"]["asset"][0]["ref"]["path"], target["ref"]["path"]]
        if fault == "detail-id":
            search(failed, "job.b", "Prefix page 1 of 1 — matches on this page: 1")
            failed.get_by_role("button", name="Shared label — job.b").click()
            paths.append(index["data"][0]["detail"]["path"])
        else:
            search(failed, "job.b", UNAVAILABLE)
            expect(failed.locator("#results button")).to_have_text(["Shared label — anchor"])
        expect(failed.locator("#status")).to_have_text(UNAVAILABLE)
        expect(failed.locator("#detail")).to_be_empty()
        assert_reads(reads, *paths)
        failed.close()

    for fault in ("bounds", "generation", "detail-id"):
        check_bad_member(fault)


def check_run_evidence(page, requests):
    detail = page.locator("#detail")
    expect(page.get_by_role("heading", name="Entity detail")).to_be_focused()
    expect(detail.get_by_role("heading", name="Native invocation evidence")).to_be_visible()
    scoped = detail.locator("details").filter(has_text="rev:1 / publish")
    summary = scoped.locator("summary")
    expect(summary).to_have_text("rev:1 / publish — Receipt: accepted failed; Hold: scoped recovery hold")
    before = requests[:]
    page.keyboard.press("Tab")
    expect(summary).to_be_focused()
    page.keyboard.press("Enter")
    expect(scoped).to_have_attribute("open", "")
    expect(scoped.locator("dd")).to_have_text([
        "run:alpha", "rev:1", "publish", "commit:failed", "failed",
        "sha256:" + hashlib.sha256(b"failed").hexdigest(), "fixture-workspace",
        "fixture-incarnation", "attempt:1", "1", "scoped", "attempt:1", "1",
        "accepted_failure", "commit:failed", "9007199254740993", "fixture-workspace",
    ])
    expect(scoped).to_contain_text("Declared write scopes describe exclusion only")
    expect(scoped.get_by_role("listitem")).to_have_text([
        "Asset: mart:daily; partition: 2026-11-29", "Asset: stage:orders; whole asset", "Resource: sink",
    ])
    succeeded = detail.locator("details").filter(has_text="rev:2 / publish")
    expect(succeeded.locator("summary")).to_have_text("rev:2 / publish — Receipt: accepted succeeded; Hold: none visible at capture")
    succeeded.locator("summary").click()
    expect(succeeded).to_contain_text("fixture-previous-incarnation")
    expect(succeeded).to_contain_text("No unresolved hold visible at capture.")
    unscoped = detail.locator("details").filter(has_text="rev:2 / notify")
    expect(unscoped.locator("summary")).to_have_text("rev:2 / notify — Receipt: none visible at capture; Hold: unscoped recovery hold")
    unscoped.locator("summary").click()
    expect(unscoped).to_contain_text("cancelled_after_admission")
    expect(unscoped).to_contain_text("Native uncertainty without a scoped write reservation.")
    waiting = detail.locator("details").filter(has_text="rev:2 / waiting")
    expect(waiting.locator("summary")).to_have_text("rev:2 / waiting — Receipt: none visible at capture; Hold: none visible at capture")
    missed = detail.locator("details").filter(has_text="rev:3 / publish")
    expect(missed.locator("summary")).to_have_text("rev:3 / publish — No exact invocation at capture")
    missed.locator("summary").click()
    expect(missed).to_contain_text("Receipt and hold evidence are unavailable.")
    expect(detail).to_contain_text("Unlisted invocations are unknown.")
    assert requests == before, "Expanding invocation evidence must not fetch another page"
    return scoped.locator("h4 + dl").first.locator("dd").all_text_contents()


def check_run_projection_guards(browser, directory, url, unavailable):
    def read(ref):
        return json.loads((directory / ref["path"]).read_bytes())

    def check_variant(name, change, valid=False):
        gen = "fixture-" + name
        root = stage(directory, gen, "62")
        row = root["indexes"]["run"][0]
        index = read(row["ref"])
        detail = read(index["data"][0]["detail"])
        change(detail["data"])
        index["data"][0]["detail"] = write_member(directory, gen, "pages", detail)
        row["ref"] = write_member(directory, gen, "pages", index)
        publish_root(directory, root)
        fresh = browser.new_page()
        requests = []
        fresh.on("request", lambda request: requests.append((request.method, request.url)))
        fresh.goto(url)
        expect(fresh.locator("#status")).to_have_text("Page 1 of 2")
        open_run(fresh)
        shown = fresh.locator("#detail")
        if valid:
            expect(shown).to_contain_text("attempt:2: succeeded")
            expect(shown).to_contain_text("Unknown — exact invocation evidence was not captured for this run.")
            expect(shown.locator("details")).to_have_count(0)
            expect(shown.get_by_role("button", name="Inspect mart:daily")).to_be_visible()
        else:
            expect(fresh.locator("#status")).to_have_text(unavailable)
            expect(shown).to_be_empty()
        assert [target for _, target in requests if "/pages/" in target] == [
            url + root["indexes"]["asset"][0]["ref"]["path"], url + row["ref"]["path"],
            url + index["data"][0]["detail"]["path"],
        ]
        assert all(method == "GET" and target.startswith(url) for method, target in requests)
        assert sum(target.endswith("catalog-v1.json") for _, target in requests) == 1
        fresh.close()

    def points(data):
        return data["invocation_evidence"]["points"]

    # Correct bytes and page bindings are necessary but not sufficient.
    check_variant("legacy", lambda data: data.pop("invocation_evidence"), valid=True)
    check_variant("wrong-version", lambda data: data["invocation_evidence"].update(format="unsupported/2"))
    check_variant("wrong-run", lambda data: points(data)[0]["invocation"].update(run="run:other"))
    check_variant("wrong-cut", lambda data: points(data)[0].update(captured_at=points(data)[0]["captured_at"] + 1))
    check_variant("wrong-namespace", lambda data: points(data)[0]["accepted"].update(namespace="other-workspace"))
    check_variant("contradictory", lambda data: points(data)[0]["recovery_hold"].update(attempt="attempt:other"))
    check_variant("wrong-commit", lambda data: points(data)[0]["recovery_hold"]["reason"].update(commit="commit:other"))
    check_variant("inexact-epoch", lambda data: points(data)[0]["accepted"].update(epoch=1))
    check_variant("duplicate", lambda data: points(data).append(deepcopy(points(data)[0])))
    check_variant("missing-with-hold", lambda data: points(data)[-1].update(recovery_hold=points(data)[0]["recovery_hold"]))


def main():
    with tempfile.TemporaryDirectory(prefix="rf-static-catalog-") as temp, sync_playwright() as playwright:
        directory = Path(temp) / "catalog"
        stage_frontend(directory)
        g1 = stage(directory, "fixture-g1", "42")
        publish_root(directory, g1)
        archive = g1["archives"][0]
        archive_bytes = (directory / archive["path"]).read_bytes()
        assert len(archive_bytes) == archive["size"] and hashlib.sha256(archive_bytes).hexdigest() == archive["sha256"]

        browser = playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            with server(temp) as url:
                page = browser.new_page()
                page.clock.set_fixed_time(datetime.datetime(2026, 12, 2, tzinfo=datetime.timezone.utc))
                requests = []
                page.on("request", lambda request: requests.append((request.method, request.url)))
                state = page.locator("#status")
                page.goto(url)
                expect(state).to_have_text("Page 1 of 2")
                expect(page.locator("#snapshot")).to_contain_text("fixture-incarnation / 42")
                expect(page.locator("#snapshot")).to_contain_text("stale")
                expect(page.locator("#snapshot")).to_contain_text("observed: unknown")
                expect(page.locator("#snapshot")).to_contain_text("not an engine export")
                assert [u for _, u in requests if "/pages/" in u] == [url + g1["indexes"]["asset"][0]["ref"]["path"]]

                # Replace only the public root after the view is open.
                g2 = stage(directory, "fixture-g2", "52", released=True)
                publish_root(directory, g2)
                page.get_by_role("button", name="Next page").click()
                expect(state).to_have_text("Page 2 of 2")
                expect(page.get_by_role("heading", name="Discovery")).to_be_focused()
                page.get_by_role("button", name="Previous page").click()
                expect(state).to_have_text("Page 1 of 2")

                open_run(page)
                detail = page.locator("#detail")
                expect(detail).to_contain_text("attempt:2: succeeded")
                expect(detail).to_contain_text("Synthetic native attempt")
                before = requests[:]
                page.set_viewport_size({"width": 320, "height": 640})
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
                page.get_by_label("Evidence section").select_option(label="Native invocation evidence")
                page.get_by_role("button", name="Go", exact=True).press("Enter")
                expect(detail.get_by_role("heading", name="Native invocation evidence")).to_be_focused()
                page.get_by_role("button", name="Results", exact=True).press("Enter")
                selected = page.locator('#results [aria-current="true"]')
                expect(selected).to_be_focused()
                expect(selected).to_contain_text("run:alpha")
                assert requests == before
                page.set_viewport_size({"width": 1280, "height": 720})
                selected.press("Enter")
                expect(page.locator("#detail-title")).to_be_focused()
                held_receipt = check_run_evidence(page, requests)
                page.get_by_role("button", name="Inspect mart:daily").click()
                expect(detail).to_contain_text("nonnegative: passed")
                expect(detail).to_contain_text("Daily <b>orders</b>")
                expect(detail).to_contain_text("javascript:void(0)")
                expect(detail.locator("b, a, img")).to_have_count(0)
                page.get_by_role("button", name="Inspect stage:orders").click()

                # One upstream ID can carry distinct claims; a verified binding is not a read.
                expect(detail).to_contain_text("Orders — stage:orders")
                expect(detail).to_contain_text("Supplied inputs do not prove a read")
                claims = detail.get_by_role("listitem")
                expect(claims).to_have_count(3)
                declared = claims.filter(has_text="definition:1")
                supplied = claims.filter(has_text="binding:1")
                observed = claims.filter(has_text="event:2")
                expect(declared.locator("dd")).to_have_text([
                    "raw:orders", "declared", "Synthetic definition", "definition:1", "Unknown", "reported", "Unknown",
                ])
                expect(supplied.locator("dd")).to_have_text([
                    "raw:orders", "supplied", "Synthetic native binding", "binding:1", "Unknown", "verified", "Unknown",
                ])
                expect(observed.locator("dd")).to_have_text([
                    "Unknown", "observed", "Synthetic external event", "event:2", "Unknown", "conflicting", "Unknown",
                ])
                expect(observed).to_contain_text("Target identity is unknown")
                expect(observed.get_by_role("button")).to_have_count(0)
                expect(declared.get_by_role("button", name="Inspect raw:orders", exact=True)).to_be_visible()
                supplied.get_by_role("button", name="Inspect raw:orders", exact=True).click()
                expect(state).to_contain_text("raw:orders in generation fixture-g1")
                expect(detail).to_contain_text("Orders — raw:orders")
                expect(detail).to_contain_text("Unknown")
                expect(detail).to_contain_text("Already on this lineage path")
                page.get_by_role("button", name="Back to previous entity").click()
                expect(state).to_contain_text("stage:orders in generation fixture-g1")
                assert sum(u.endswith("catalog-v1.json") for _, u in requests) == 1
                assert all("/fixture-g2/" not in u for _, u in requests)

                page.reload()
                expect(state).to_have_text("Page 1 of 2")
                expect(page.locator("#snapshot")).to_contain_text("fixture-incarnation / 52")
                open_run(page)
                released = detail.locator("details").filter(has_text="rev:1 / publish")
                expect(released.locator("summary")).to_have_text("rev:1 / publish — Receipt: accepted failed; Hold: none visible at capture")
                released.locator("summary").click()
                expect(released.locator("h4 + dl").first.locator("dd")).to_have_text(held_receipt)
                expect(released).to_contain_text("No unresolved hold visible at capture.")

                # Fail closed on exact-size corruption, absence, and correct-hash wrong generation.
                ref = g2["indexes"]["asset"][0]["ref"]
                index_path = directory / ref["path"]
                original = index_path.read_bytes()
                index_path.write_bytes(original.replace(b"mart:daily", b"mart:other"))
                unavailable = UNAVAILABLE

                def fresh_view():
                    fresh = browser.new_page()
                    fresh.on("request", lambda request: requests.append((request.method, request.url)))
                    fresh.goto(url)
                    return fresh

                for missing in (False, True):
                    if missing:
                        index_path.unlink()
                    failed = fresh_view()
                    expect(failed.locator("#status")).to_have_text(unavailable)
                    expect(failed.locator("#results button")).to_have_count(0)
                    failed.close()
                wrong = write_member(directory, "fixture-g2", "pages", {
                    "format": g2["format"], "generation": "fixture-g1", "type": "index", "kind": "asset", "data": [],
                })
                g2["indexes"]["asset"][0]["ref"] = wrong
                publish_root(directory, g2)
                page.reload()
                expect(state).to_have_text(unavailable)
                assert ("GET", url + wrong["path"]) in requests

                wrong["path"] = "../outside.json"
                publish_root(directory, g2)
                page.reload()
                expect(state).to_contain_text("Cannot open catalog")
                assert sum(u.endswith("/catalog-v1.json") for _, u in requests) == 6
                for method, target in requests:
                    assert method == "GET" and target.startswith(url), (method, target)
                    relative = target.removeprefix(url)
                    assert relative in {"", "catalog-v1.json", "catalog.js", "source.js", "catalog.css"} or relative.startswith((
                        "generations/fixture-g1/pages/", "generations/fixture-g2/pages/",
                    )), target
                page.close()
                check_run_projection_guards(browser, directory, url, unavailable)
                check_prefix_discovery(browser, directory, url)
        finally:
            browser.close()
    print("Static catalog: pinned invocation receipts and holds, bounded ID-prefix and exact discovery, "
          "lineage, integrity refusal and GET-only verified")


if __name__ == "__main__":
    main()
