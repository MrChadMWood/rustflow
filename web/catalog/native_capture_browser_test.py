"""Consume two real retained capture points after the Rust helper and sources are gone."""

import json
import os
import shutil
import sys
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def inspect(browser, base, host, case, pins):
    page = browser.new_page()
    requests = []
    page.on("request", lambda request: requests.append((request.method, request.url)))
    try:
        url = base + f"index.html?case={case}"
        page.goto(url)
        manifest = json.loads((host / f"{case}.json").read_bytes())
        status = page.locator("#status")
        detail = page.locator("#evidence")

        def field(name, value):
            expect(detail.locator(f"dt:text-is('{name}') + dd")).to_have_text(value)

        if case in ("pending", "confirmed"):
            expect(status).to_have_text("Retained point evidence (read-only)")
            for name, value in {
                "Read cut": manifest["read_cut"],
                "Source revision cut": "3",
                "Consumer scope": pins["scope"],
                "Consumer": "loader",
                "Target incarnation": "warehouse-v1",
                "Original capture commit": pins["original"],
                "Original capture revision": "1",
                "Original materialization": pins["materialization"],
                "Original source schema": pins["original_schema"],
                "Selected reader contract": pins["reader"],
                "Completed-empty commit": pins["empty"],
                "Completed-empty source schema": pins["empty_schema"],
                "Landing output of empty poll": "None (completed empty)",
            }.items():
                field(name, value)
            expect(detail).not_to_contain_text(pins["different"])
            if case == "pending":
                field("Original in scoped backlog", "Present")
                field("Consumption confirmation", "Unknown")
                expect(detail).not_to_contain_text(pins["receipt"])
            else:
                field("Original in scoped backlog", "Not selected")
                field("Consumption confirmation", pins["confirmation"])
                field("Destination operation", pins["operation"])
                field("Exact input selection", pins["input_selection"])
                field("Destination receipt", pins["receipt"])
                field("Destination changed rows", "1")
        else:
            expect(status).to_have_text({
                "omitted": "Capture and consumption evidence: Unknown",
                "mixed": "Capture point invalid or unavailable",
            }[case])
            expect(detail.locator("dd")).to_have_count(0)

        targets = [url, base + f"{case}.json"]
        if "point" in manifest:
            targets.append(base + manifest["point"]["path"])
        assert requests == [("GET", target) for target in targets], requests
    finally:
        page.close()


def main():
    work, log = (Path(arg).resolve(strict=True) for arg in sys.argv[1:])
    assert {p.name for p in work.iterdir()} == {"http"}
    host = work / "http"
    assert not (host / "index.html").exists()
    shutil.copyfile(Path(__file__).with_name("capture_point_fixture.html"), host / "index.html")
    pins_lines = [line for line in log.read_text().splitlines() if line.startswith("CAPTURE_POINT_EXPECTATIONS ")]
    [pins_line] = pins_lines
    pins = json.loads(pins_line.split(" ", 1)[1])
    assert pins["original_schema"] != pins["empty_schema"]
    assert pins["materialization"] != pins["different"]
    with sync_playwright() as pw, server(host) as catalog_url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            for case in ("pending", "confirmed", "omitted", "mixed"):
                inspect(browser, catalog_url.removesuffix("catalog/"), host, case, pins)
        finally:
            browser.close()
    print("Capture point: original batch, completed-empty backlog, exact scoped confirmation, "
          "omission Unknown and same-source-revision mixed cut refused over stopped GET-only HTTP")


if __name__ == "__main__":
    main()
