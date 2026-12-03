"""Serve an already exported PostgreSQL fixture, with the source stopped."""

import json
import os
import sys
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def main():
    host, fixture_log = (Path(arg).resolve() for arg in sys.argv[1:])
    expected = json.loads(fixture_log.read_text().split("CATALOG_PG_EXPECT ", 1)[1].splitlines()[0])
    root = json.loads((host / "catalog" / "catalog-v1.json").read_bytes())
    assert root["native"] == expected["native"] and root["native"]["cut_kind"] == "selected-native-sha256"
    assert root["observation"] is None and root["archives"] == []
    assert root["coverage"]["archive_watermark"] is None and root["coverage"]["observed_watermark"] is None
    for path in (host / "catalog").rglob("*.json"):
        assert b"postgres-catalog-private-payload" not in path.read_bytes()

    with server(host) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            page = browser.new_page()
            requests = []
            page.on("request", lambda request: requests.append((request.method, request.url)))
            page.goto(url)
            status, snapshot, detail = (page.locator(selector) for selector in ("#status", "#snapshot", "#detail"))
            expect(status).to_have_text("Page 1 of 1")
            expect(snapshot).to_contain_text("One selected PostgreSQL run")
            expect(snapshot).to_contain_text("Native: partial; archive: unknown; observed: unknown")
            expect(snapshot).to_contain_text(expected["native"]["read_cut"])
            for kind, entity in [("asset", "sales:Daily"), ("run", "local-materialization-v1")]:
                page.get_by_label("Collection").select_option(kind)
                page.get_by_label("Exact ID").fill(entity)
                page.get_by_role("button", name="Find").click()
                expect(status).to_have_text("Exact match in this snapshot")
                page.get_by_role("button", name=f"{entity} — {entity}").click()
                if kind == "asset":
                    expect(detail).to_contain_text(expected["materialization"])
                else:
                    expect(detail).to_contain_text(f'{expected["attempt"]}: accepted success (task producer)')
                expect(detail.locator("h3 + p").last).to_have_text("Unknown")
                expect(detail.get_by_role("button")).to_have_count(0)
            fixed = {url, *(url + f for f in ("catalog-v1.json", "catalog.js", "source.js", "catalog.css"))}
            prefix = url + f'generations/{root["generation"]}/pages/'
            assert sum(target == url + "catalog-v1.json" for _, target in requests) == 1
            assert all(method == "GET" and (target in fixed or target.startswith(prefix)) for method, target in requests)
    print("PostgreSQL native static catalog: accepted run and materialization, GET-only")


if __name__ == "__main__":
    main()
