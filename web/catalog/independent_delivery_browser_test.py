"""Browse the installed two-destination export, optionally with a sealed predecessor."""

import argparse
import json
import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def browse(browser, url, catalog, old, head):
    def start(root):
        page = browser.new_page()
        requests = []
        context = page.context
        context.add_cookies([dict(name="catalog-test", value="dummy", url=url)])
        [shard] = root["indexes"]["run"]
        index = shard["ref"]["path"]
        [row] = json.loads((catalog / index).read_bytes())["data"]
        detail = row["detail"]["path"]
        allowed = {url + path for path in (
            "", "catalog-v1.json", "catalog.css", "catalog.js", "source.js", index, detail,
        )}

        def only_get(route):
            request = route.request
            requests.append((request.method, request.url, request.all_headers()))
            if request.method == "GET" and request.url in allowed:
                route.continue_()
            else:
                route.abort()

        page.route("**/*", only_get)
        page.goto(url)
        expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])

        def show_run():
            run = row["id"]
            page.get_by_label("Collection").select_option("run")
            page.get_by_label("Exact ID").fill(run)
            page.get_by_role("button", name="Find", exact=True).click()
            page.get_by_role("button", name=f"{run} — {run}", exact=True).click()
            expect(page.locator("#status")).to_have_text(f'Showing run {run} in generation {root["generation"]}.')
            assert all(method == "GET" and target in allowed for method, target, _ in requests)
            assert [target for _, target, _ in requests if "/pages/" in target] == [url + index, url + detail]
            assert sum(target == url + "catalog-v1.json" for _, target, _ in requests) == 1
            assert all(not {"authorization", "cookie"} & headers.keys()
                       for _, target, headers in requests if target.endswith(".json"))
            return json.loads((catalog / detail).read_bytes())["data"]

        return page, show_run

    title = "Independent ordered deliveries"
    if old is not None:
        old_page, show_old = start(old)
        active = catalog / "catalog-v1.json"
        staged = catalog.parent / "new-root.json"
        shutil.copyfile(catalog / "generations" / head["generation"] / "root.json", staged)
        os.replace(staged, active)
        show_old()
        expect(old_page.get_by_role("region", name=title)).to_have_count(0)
        old_page.close()

    new_page, show_new = start(head)
    point = show_new()["independent_delivery"]
    region = new_page.get_by_role("region", name=title, exact=True)
    held = region.get_by_role("region", name="warehouse-a — Unresolved")
    confirmed = region.get_by_role("region", name="warehouse-b — Confirmed")

    def field(view, label, value):
        expect(view.locator(f"dt:text-is('{label}') + dd")).to_have_text(value)

    field(region, "Original producer run", point["producer_run"])
    field(region, "Source schema", point["source_schema"])
    for role, view, status in [("held", held, "Unknown"), ("confirmed", confirmed, "Confirmed")]:
        delivery = point[role]
        scope, evidence = delivery["scope"], delivery["consumption"]
        field(view, "Native consumption", status)
        field(view, "Consumer", scope["consumer"])
        field(view, "Reader digest", delivery["reader"])
        for label, key in (
            ("Consumption scope digest", "scope_digest"), ("Selected operation", "operation"),
            ("Producer commit", "producer_commit"), ("Input materialization", "materialization"),
            ("Source revision cut", "source_revision_cut"),
        ):
            field(view, label, evidence[key])
        expect(view).to_contain_text("Independent destination finality was not checked.", ignore_case=True)
    hold = point["hold"]["recovery_hold"]
    held.get_by_text("Hold: scoped recovery hold", exact=False).click()
    field(held, "Held attempt", hold["attempt"])
    field(held, "Reservation generation", hold["reservation_generation"])
    expect(held).to_contain_text("does not prove non-consumption or permission to retry")
    expect(held.get_by_text("Accepted consumer commit", exact=True)).to_have_count(0)
    field(confirmed, "Accepted consumer commit", point["confirmed"]["consumption"]["retained_confirmation"]["commit"])
    expect(confirmed.get_by_text("Recovery hold", exact=True)).to_have_count(0)
    expect(region.get_by_role("button")).to_have_count(0)
    new_page.close()


def main(catalog, *, inactive_copy=False):
    assert __debug__, "browser assertions must be enabled"
    head = json.loads((catalog / "catalog-v1.json").read_bytes())
    predecessors = [path for path in (catalog / "generations").iterdir() if path.name != head["generation"]]
    if inactive_copy:
        assert not predecessors, "copy publication must contain only its own sealed generation"
        old = None
    else:
        [predecessor] = predecessors
        old = json.loads((predecessor / "root.json").read_bytes())
    with TemporaryDirectory() as directory:
        detached = Path(directory) / "catalog"
        shutil.copytree(catalog, detached)
        if old is not None:
            shutil.copyfile(detached / "generations" / old["generation"] / "root.json",
                            detached / "catalog-v1.json")
        with server(directory) as url, sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            try:
                browse(browser, url, detached, old, head)
            finally:
                browser.close()
    source = "from the inactive copy" if inactive_copy else "and pinned predecessor"
    print(f"GET-only independent delivery {source}: PASS")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog", type=Path)
    parser.add_argument("--inactive-copy", action="store_true")
    args = parser.parse_args()
    main(args.catalog, inactive_copy=args.inactive_copy)
