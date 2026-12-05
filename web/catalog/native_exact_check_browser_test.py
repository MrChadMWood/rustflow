"""Real accepted SQLite version/verification pairs, read without the source."""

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


def check_generation(directory, root, pins, subject_commit, subject, evaluator, verdict):
    def member(reference, collection, kind):
        data = (directory / reference["path"]).read_bytes()
        assert len(data) == reference["size"]
        assert hashlib.sha256(data).hexdigest() == reference["sha256"]
        page = json.loads(data)
        assert page["generation"] == root["generation"]
        assert page["kind"] == collection and page["type"] == kind
        return page["data"]

    [shard] = root["indexes"]["asset"]
    [asset] = member(shard["ref"], "asset", "index")
    detail = member(asset["detail"], "asset", "detail")
    binding, coordinate = pins["binding"], pins["coordinate"]
    assert shard["first"] == shard["last"] == asset["id"] == detail["id"] == binding
    assert detail["lineage"] is None
    result = f'{pins["contract"]}: {verdict} (evaluation {evaluator})' if verdict else None
    assert detail["partitions"] == [
        dict(key=coordinate, version=subject["materialization_id"], schema=None,
             checks=[result] if result else None)
    ]

    [run_shard] = root["indexes"]["run"]
    [run] = member(run_shard["ref"], "run", "index")
    run_detail = member(run["detail"], "run", "detail")
    assert run_detail["id"] == "static-check-run"
    receipts = []
    evaluation_attempt, checks = None, None
    for receipt in pins["receipts"]:
        fence = receipt["fence"]
        invocation = fence["invocation"]
        receipts.append([invocation["revision"], invocation["task"], receipt["commit"],
                         receipt["outcome"], receipt["status"]])
        if receipt["commit"] == evaluator:
            evaluation_attempt = dict(invocation=invocation, id=fence["attempt"],
                                      epoch=str(fence["epoch"]), accepted_status=receipt["status"])
            checks = [dict(contract=pins["contract"], verdict=verdict)] if verdict else []
    evidence = dict(kind="native-accepted-check-detail", subject_commit=subject_commit, subject=subject,
                    evaluation_commit=evaluator, evaluation_attempt=evaluation_attempt, checks=checks)
    # Recompute the cut from independently seeded identities and the sealed pages.
    # Missing and accepted-with-no-match look alike in the UI but bind different evidence.
    selection = ["rustflow.sqlite-accepted-catalog/1", pins["deployment"], run_detail,
                 receipts, [], [], ["rustflow.catalog-exact-check/1", evidence, detail]]
    expected = hashlib.sha256(json.dumps(selection, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert root["native"]["read_cut"] == expected
    return result, [shard["ref"]["path"], asset["detail"]["path"]]


def inspect_asset(browser, url, root, pins, version, result, paths):
    binding, coordinate = pins["binding"], pins["coordinate"]
    page = browser.new_page()
    requests = []
    page.on("request", lambda request: requests.append((request.method, request.url)))
    try:
        page.goto(url)
        snapshot = page.locator("#snapshot")
        expect(snapshot).to_contain_text("One exact materialization and evaluation selection")
        expect(snapshot).to_contain_text(root["native"]["read_cut"])
        expect(snapshot).to_contain_text("Native: partial; archive: unknown; observed: unknown")
        page.get_by_role("button", name=f"{binding} — {binding}", exact=True).click()
        expect(page.locator("#status")).to_have_text(f'Showing asset {binding} in generation {root["generation"]}.')
        fields = page.locator("#detail")
        expect(fields.get_by_text(coordinate, exact=True)).to_be_visible()
        expect(fields.locator("dt:text-is('Version') + dd")).to_have_text(version)
        expect(fields.locator("dt:text-is('Schema') + dd")).to_have_text("Unknown")
        expect(fields.locator("dt:text-is('Checks') + dd")).to_have_text(result or "Unknown")
        expect(fields.locator("h3:text-is('Upstream lineage evidence') + p")).to_have_text("Unknown")

        assert [target for _, target in requests if "/pages/" in target] == [url + path for path in paths]
        assert requests.count(("GET", url + "catalog-v1.json")) == 1
        allowed = {url + path for path in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *paths)}
        assert all(method == "GET" and target in allowed for method, target in requests)
    finally:
        page.close()


def main():
    flow, helper = (Path(arg).resolve(strict=True) for arg in sys.argv[1:])
    with tempfile.TemporaryDirectory(prefix="rf-static-exact-check-") as temp:
        work = Path(temp)
        output = subprocess.check_output(
            [helper, "--ignored", "--exact", "--nocapture",
             "commands::catalog::checked::static_fixture::exact_check_static_browser_fixture"],
            env=dict(os.environ, CATALOG_TEST_EXACT_CHECK_ROOT=str(work)), text=True, timeout=30,
        )
        pins = json.loads(output.split("CATALOG_EXACT_CHECK_PINS ", 1)[1].splitlines()[0])
        assert pins["old"]["materialization_id"] != pins["new"]["materialization_id"]
        assert pins["old"]["result_id"] != pins["new"]["result_id"]
        cases = {
            "exact-old": ("orders-v1", pins["old"], "evaluate-v1", "PASS"),
            "wrong-version": ("orders-v1", pins["old"], "evaluate-v2", None),
            "missing": ("orders-v1", pins["old"], "missing-evaluation", None),
            "another-miss": ("orders-v1", pins["old"], "another-missing-evaluation", None),
            "exact-new": ("orders-v2", pins["new"], "evaluate-v2", "FAIL"),
        }
        source = work / "source"
        db = source / "native.sqlite"
        wal = source / "native.sqlite-wal"
        assert not (source / "cas").exists()
        host = work / "http"

        def select(subject_commit, materialization, evaluation, binding=None, coordinate=None):
            return ["--exact-check", binding or pins["binding"], coordinate or pins["coordinate"],
                    subject_commit, materialization, evaluation]

        def export(directory, args, error=None):
            def source_bytes():
                return db.read_bytes(), wal.read_bytes() if wal.exists() else None

            def tree():
                return {p.relative_to(directory): p.read_bytes() if p.is_file() else None
                        for p in directory.rglob("*")}

            before = source_bytes()
            saved = tree() if error else None
            result = subprocess.run([flow, "catalog", "export-sqlite", db, directory,
                                     "static-check-run", *args, "--json"],
                                    capture_output=True, timeout=10)
            assert source_bytes() == before
            if error:
                assert result.returncode and error.encode() in result.stdout, (result.stdout, result.stderr)
                assert tree() == saved
            else:
                assert result.returncode == 0, (result.stdout, result.stderr)
                return json.loads((directory / "catalog-v1.json").read_bytes())

        old, new = (pins[key]["materialization_id"] for key in ("old", "new"))
        valid = select("orders-v1", old, "evaluate-v1")
        wrong_binding = "asset_binding:sha256:" + "0" * 64
        wrong_coordinate = "asset_coordinate:sha256:" + "0" * 64
        refusals = [
            (valid[:-1], "INVALID_ARGUMENTS"),
            (select("orders-v1", old, "evaluate-v1", binding="orders"), "INVALID_ARGUMENTS"),
            (["orders", *valid], "INVALID_ARGUMENTS"),
            ([*valid, "--invocations", "rev/orders-v1"], "INVALID_ARGUMENTS"),
            (select("orders-v2", old, "evaluate-v1"), "CATALOG_VERSION_UNAVAILABLE"),
            (select("orders-v1", new, "evaluate-v2"), "CATALOG_VERSION_UNAVAILABLE"),
            (select("orders-v1", old, "evaluate-v1", binding=wrong_binding), "CATALOG_EXACT_ASSET_BINDING"),
            (select("orders-v1", old, "evaluate-v1", coordinate=wrong_coordinate), "CATALOG_EXACT_ASSET_BINDING"),
            (select("other-subject", pins["other"], "evaluate-v1"), "CATALOG_EXACT_ASSET_BINDING"),
            (select("orders-v1", old, "other-evaluator"), "CATALOG_EVALUATION_BINDING"),
            (["orders"], "CATALOG_SELECTION_UNAVAILABLE"),
        ]
        refused = work / "refused"
        refused.mkdir()
        for args, error in refusals:
            export(refused, args, error)
        assert not any(refused.iterdir())

        roots = {}
        projected = {}
        for case, (commit, subject, evaluator, verdict) in cases.items():
            directory = host / case / "catalog"
            directory.mkdir(parents=True)
            root = export(directory, select(commit, subject["materialization_id"], evaluator))
            raw = (directory / "catalog-v1.json").read_bytes()
            assert raw == (directory / "generations" / root["generation"] / "root.json").read_bytes()
            assert root["mode"] == "export"
            assert root["native"]["cut_kind"] == "selected-native-sha256"
            assert root["observation"] is None and not root["archives"]
            roots[case] = root
            projected[case] = check_generation(directory, root, pins, commit, subject, evaluator, verdict)
        for args, error in refusals:
            export(host / "exact-old" / "catalog", args, error)

        assert len({r["native"]["read_cut"] for r in roots.values()}) == len(cases)
        for key in ("workspace", "incarnation"):
            expected = pins["deployment"]["namespace" if key == "workspace" else key]
            assert {r["native"][key] for r in roots.values()} == {expected}
        # All producer and CLI processes have exited; disconnect SQLite too.
        shutil.rmtree(source)
        assert not source.exists()

        with sync_playwright() as pw, server(host) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                for case, (_, subject, _, _) in cases.items():
                    result, paths = projected[case]
                    inspect_asset(
                        browser, url.removesuffix("catalog/") + f"{case}/catalog/",
                        roots[case], pins, subject["materialization_id"], result, paths,
                    )
            finally:
                browser.close()
    print("Static catalog: real SQLite CLI PASS/FAIL and wrong-version/missing Unknown over stopped GET-only HTTP;"
          " exact cut digests verified; malformed, misbound and cross-run selections refused without publication")


if __name__ == "__main__":
    main()
