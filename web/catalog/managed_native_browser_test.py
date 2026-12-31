"""Detached GET-only browsing of an owner-attested capture catalog.

    python3 -B web/catalog/managed_native_browser_test.py --attested-catalog CATALOG
    python3 -B web/catalog/managed_native_browser_test.py --inactive-attested-catalog CATALOG

CATALOG is the stopped catalog directory tests/installed/incremental_capture.py
writes with ``--attested-catalog-output`` or ``--inactive-attested-catalog-output``.
"""

import hashlib
import json
import os
import sys
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


FRONTEND = ("index.html", "catalog.js", "source.js", "catalog.css")
HEAD = "catalog-v1.json"
CAPTURE_RUN = "local-preview-inbox-capture-v1"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def private_json(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as file:
        json.dump(data, file)


def browse(browser, base, root, pages, attested, inactive=False):
    page = browser.new_page()
    requests = []
    manifest_paths = [ref["path"] for ref in root["archives"]]
    allowed = {base + path for path in ("", HEAD, *FRONTEND, *pages, *manifest_paths)}

    def get_only(route):
        req = route.request
        requests.append((req.method, req.url))
        if req.method == "GET" and req.url in allowed:
            route.continue_()
        else:
            route.abort()

    page.route("**/*", get_only)
    try:
        page.goto(base)
        expect(page.locator("#snapshot")).to_contain_text(root["generation"])
        expect(page.locator("#snapshot")).to_contain_text("Native: partial; archive: partial")
        page.get_by_label("Collection").select_option("run")
        run = CAPTURE_RUN
        page.get_by_label("Exact ID").fill(run)
        page.get_by_role("button", name="Find").click()
        page.get_by_role("button", name=f"{run} — {run}", exact=True).click()
        view = page.get_by_role("region", name="Original owner-attested capture")
        if inactive:
            expect(page.locator("#detail")).to_contain_text("from an inactive SQLite deployment")
        report = attested["event_time"]
        evidence = report["evidence"]
        for label, value in (
            ("Original receipt commit", evidence["receipt"]["completion"]["commit"]),
            ("Capture window", evidence["window"]),
            ("Materialization", evidence["materialization"]),
            ("Owner attestation SHA-256", report["freshness"]["attestation_sha256"]),
            ("Policy expires at (exclusive Unix seconds)", report["freshness"]["expires_at"]),
            ("Evaluated at (Unix seconds)", report["evaluated_at"]),
            ("Status at pinned evaluation", "FRESH"),
            ("Accepted (Unix ms)", attested["acceptance_clock"]["accepted_ms"]),
            ("Recency status", "Not evaluated"),
        ):
            term = view.get_by_text(label, exact=True)
            expect(term.locator("xpath=following-sibling::dd[1]")).to_have_text(str(value))
        for heading in ("Owner testimony and observation window", "Pinned event-time prefix assessment",
                        "Native materialization recency"):
            expect(view.get_by_role("heading", name=heading)).to_be_visible()
        expect(view).to_contain_text("does not establish actual reads, version checks, consumption, or activation authority")
        assert [url for _, url in requests if "/pages/" in url] == [base + path for path in pages]
        assert not any("/manifests/" in url for _, url in requests)
        if isinstance(root["observation"], list):
            cuts = root["observation"]
            summary = page.locator("#snapshot")
            expect(summary).to_contain_text("captured separately from native state")
            for cut in cuts:
                expect(summary).to_contain_text(cut["scope"]["source_registration_record_id"])
                expect(summary).to_contain_text(cut["applied_progress"]["receipt"]["intent_id"])
            page.get_by_label("Collection").select_option("observed")
            page.get_by_label("Exact ID").fill("")
            for cut in cuts:
                source = cut["scope"]["source_id"]
                page.get_by_role("button", name="Find").click()
                page.get_by_role("button", name=f'["DATASET","warehouse","equal-output",null,null] — {source} —', exact=False).click()
                expect(page.locator("#detail")).to_contain_text(cut["scope"]["source_registration_record_id"])
                expect(page.locator("#detail")).to_contain_text("2026-11-01T00:00:00Z")
                page.get_by_role("button", name="Inspect ol:", exact=False).click()
                expect(page.locator("#detail")).to_contain_text('["DATASET","warehouse","landing",null,null]')
                expect(page.locator("#detail")).to_contain_text(cut["scope"]["source_registration_record_id"])
            page.get_by_role("button", name="Find").click()
            expect(page.get_by_role("button", name="late-pair-output", exact=False)).to_have_count(
                int(root["generation"] == "pair-successor")
            )
        elif cut := root["observation"]:
            summary = page.locator("#snapshot")
            expect(summary).to_contain_text("no shared observation snapshot")
            expect(summary).to_contain_text(cut["scope"]["workspace_id"])
            expect(summary).to_contain_text(cut["applied_progress"]["receipt"]["intent_id"])
            expect(summary).to_contain_text(cut["latest_source_turn"]["status"])
            page.get_by_label("Collection").select_option("observed")
            page.get_by_label("Exact ID").fill("")
            targets = [("original-output", "2026-11-01T00:00:00Z")]
            if root["generation"] == "observed-second":
                targets.append(("late-output", "2025-11-01T00:00:00Z"))
            for output, when in targets:
                page.get_by_role("button", name="Find").click()
                expect(page.locator("#results button")).to_have_count(len(targets) + 1)
                page.get_by_role("button", name=output, exact=False).click()
                expect(page.locator("#detail")).to_contain_text("Observed endpoint only; no native binding")
                expect(page.locator("#detail")).to_contain_text(when)
                page.get_by_role("button", name="Inspect ol:", exact=False).click()
                expect(page.locator("#detail")).to_contain_text('["DATASET","warehouse","landing",null,null]')
        page.get_by_text("Accepted archive manifest references").click()
        for ref in root["archives"]:
            expect(page.locator("#manifests")).to_contain_text(ref["sha256"])
            data = page.evaluate("""async path => {
                const response = await fetch(path, {credentials: "omit"});
                if (!response.ok) throw new Error("Manifest GET failed");
                return Array.from(new Uint8Array(await response.arrayBuffer()));
            }""", ref["path"])
            assert digest(bytes(data)) == ref["sha256"] and len(data) == ref["size"]
        assert requests.count(("GET", base + HEAD)) == 1
        assert all(method == "GET" and url in allowed for method, url in requests)
        assert [url for _, url in requests if "/manifests/" in url] == [base + p for p in manifest_paths]
    finally:
        page.close()


def browse_attested(destination, inactive=False):
    assert destination.name == "catalog"
    assert not any(p.suffix in (".sqlite", ".parquet") for p in destination.rglob("*"))
    root = json.loads((destination / HEAD).read_bytes())
    [index] = root["indexes"]["run"]
    [row] = json.loads((destination / index["ref"]["path"]).read_bytes())["data"]
    detail = json.loads((destination / row["detail"]["path"]).read_bytes())["data"]
    with sync_playwright() as pw, server(destination.parent) as base:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            browse(browser, base, root, [index["ref"]["path"], row["detail"]["path"]],
                   detail["attested_capture"], inactive=inactive)
        finally:
            browser.close()
    print("Original attested capture: exact evidence and separate acceptance clock over stopped GET-only catalog passed.")


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("--attested-catalog", "--inactive-attested-catalog"):
        raise SystemExit(__doc__)
    browse_attested(Path(sys.argv[2]).resolve(strict=True), inactive=sys.argv[1] == "--inactive-attested-catalog")


if __name__ == "__main__":
    main()
