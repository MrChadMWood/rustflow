"""Real accepted SQLite version/verification pairs, read without the source."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def inspect_asset(browser, url, directory, root, version, result):
    def member(reference, kind):
        data = (directory / reference["path"]).read_bytes()
        assert len(data) == reference["size"]
        assert hashlib.sha256(data).hexdigest() == reference["sha256"]
        page = json.loads(data)
        assert page["generation"] == root["generation"]
        assert page["kind"] == "asset" and page["type"] == kind
        return page["data"]

    [shard] = root["indexes"]["asset"]
    [asset] = member(shard["ref"], "index")
    detail = member(asset["detail"], "detail")
    assert detail["lineage"] is None
    assert detail["partitions"] == [
        dict(key="unpartitioned", version=version, schema=None, checks=[result] if result else None)
    ]

    page = browser.new_page()
    requests = []
    page.on("request", lambda request: requests.append((request.method, request.url)))
    try:
        page.goto(url)
        snapshot = page.locator("#snapshot")
        expect(snapshot).to_contain_text("Private frozen SQLite fixture.")
        expect(snapshot).to_contain_text(root["native"]["read_cut"])
        expect(snapshot).to_contain_text("Native: partial; archive: unknown; observed: unknown")
        page.get_by_role("button", name="orders — orders", exact=True).click()
        expect(page.locator("#status")).to_have_text(f'Showing asset orders in generation {root["generation"]}.')
        fields = page.locator("#detail")
        expect(fields.get_by_text("unpartitioned", exact=True)).to_be_visible()
        expect(fields.locator("dt:text-is('Version') + dd")).to_have_text(version)
        expect(fields.locator("dt:text-is('Schema') + dd")).to_have_text("Unknown")
        expect(fields.locator("dt:text-is('Checks') + dd")).to_have_text(result or "Unknown")
        expect(fields.locator("h3:text-is('Upstream lineage evidence') + p")).to_have_text("Unknown")

        paths = [shard["ref"]["path"], asset["detail"]["path"]]
        assert [target for _, target in requests if "/pages/" in target] == [url + path for path in paths]
        assert requests.count(("GET", url + "catalog-v1.json")) == 1
        allowed = {url + path for path in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *paths)}
        assert all(method == "GET" and target in allowed for method, target in requests)
    finally:
        page.close()


def main():
    helper = Path(sys.argv[1]).resolve()
    with tempfile.TemporaryDirectory(prefix="rf-static-exact-check-") as temp:
        work = Path(temp)
        output = subprocess.check_output(
            [helper, "--ignored", "--exact", "--nocapture",
             "commands::catalog::checked::static_fixture::exact_check_static_browser_fixture"],
            env=dict(os.environ, CATALOG_TEST_EXACT_CHECK_ROOT=str(work)), text=True, timeout=30,
        )
        pins = json.loads(output.split("CATALOG_EXACT_CHECK_PINS ", 1)[1].splitlines()[0])
        assert pins["old"] != pins["new"]
        contract = "contract:" + pins["contract"]
        cases = {
            "exact-old": (pins["old"], f"{contract}: PASS (evaluation evaluate-v1)"),
            "wrong-version": (pins["old"], None),
            "missing": (pins["old"], None),
            "exact-new": (pins["new"], f"{contract}: FAIL (evaluation evaluate-v2)"),
        }
        # The only RustFlow process has exited, and removed DB and CAS before
        # returning. Only immutable generation members and the static UI are hosted.
        assert not (work / "source").exists() and not any((work / "refused").iterdir())
        host = work / "http"
        roots = {}
        for generation in cases:
            directory = host / generation / "catalog"
            raw = (directory / "catalog-v1.json").read_bytes()
            assert raw == (directory / "generations" / generation / "root.json").read_bytes()
            root = json.loads(raw)
            assert root["mode"] == "export" and root["generation"] == generation
            assert root["native"]["cut_kind"] == "selected-native-sha256"
            assert root["observation"] is None and not root["archives"]
            roots[generation] = root
        assert len({r["native"]["read_cut"] for r in roots.values()}) == len(cases)
        for key in ("workspace", "incarnation"):
            assert len({r["native"][key] for r in roots.values()}) == 1
        assert len({r["freshness"]["captured_at"] for r in roots.values()}) == 1

        with sync_playwright() as pw, server(host) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                for generation, (version, result) in cases.items():
                    inspect_asset(
                        browser, url.removesuffix("catalog/") + f"{generation}/catalog/",
                        host / generation / "catalog", roots[generation], version, result,
                    )
            finally:
                browser.close()
    print("Static catalog: two real exact SQLite verdicts; wrong-version and missing checks Unknown over GET-only HTTP")


if __name__ == "__main__":
    main()
