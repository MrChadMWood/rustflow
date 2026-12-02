"""Source-build SQLite acceptance -> static export -> engine-stopped browser."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import venv
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def main():
    flow, flow_local = (Path(arg).resolve() for arg in sys.argv[1:])
    source_root = Path(__file__).resolve().parents[2]
    with tempfile.TemporaryDirectory(prefix="rf-static-native-") as temp:
        work = Path(temp)
        environment = work / "venv"
        venv.create(environment, with_pip=False, symlinks=True)
        python = environment / "bin" / "python"
        site = Path(subprocess.check_output([python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
                                            text=True, timeout=10).strip())
        assert site.is_relative_to(environment)
        for package in ("flow_sdk", "rustflow_worker"):
            shutil.copytree(source_root / "python" / package, site / package,
                            ignore=shutil.ignore_patterns("__pycache__", "_bin"))
        binaries = site / "flow_sdk" / "_bin"
        binaries.mkdir()
        shutil.copy2(flow_local, binaries)
        artifacts = work / "cas"
        artifacts.mkdir(mode=0o700)
        db = work / "run.sqlite"
        source = work / "dag.py"
        source.write_text('from flow_sdk.local import task\n\n'
                          '@task(assets=["sales:Daily"])\ndef producer():\n    return b"not-in-the-catalog"\n')
        result = subprocess.check_output([python, "-I", "-B", "-c", (
            "import json,sys; from flow_sdk.local import materialize; "
            "print(json.dumps(materialize(sys.argv[1],sys.argv[2],artifact_root=sys.argv[3])))"
        ), str(source), str(db), str(artifacts)], cwd=work, timeout=40)
        accepted = json.loads(result)
        materialization = accepted["materialization"]["id"]
        assert accepted["status"] == "succeeded" and accepted["asset"] == "sales:Daily"

        host = work / "http"
        docroot = host / "catalog"
        docroot.mkdir(parents=True)
        export = [str(flow), "catalog", "export-sqlite", str(db), str(docroot), "local-materialization-v1"]
        subprocess.run(export + ["sales:Daily", "--json"], check=True, capture_output=True, timeout=10)
        root_path = docroot / "catalog-v1.json"
        old_root = root_path.read_bytes()
        root = json.loads(old_root)
        assert root["mode"] == "export" and root["native"]["cut_kind"] == "selected-native-sha256"
        assert not root["archives"] and root["coverage"]["observed_watermark"] is None
        refused = subprocess.run(export + ["sales:missing", "--json"], capture_output=True, timeout=10)
        assert refused.returncode and b"CATALOG_SELECTION_UNAVAILABLE" in refused.stdout
        assert root_path.read_bytes() == old_root

        # Force an output-side failure after staging generation members.
        css = docroot / "catalog.css"
        original_css = css.read_bytes()
        css.write_text("different reader version")
        failed = subprocess.run(export + ["sales:Daily", "--json"], capture_output=True, timeout=10)
        assert failed.returncode and b"CATALOG_DESTINATION_FAILED" in failed.stdout
        assert root_path.read_bytes() == old_root
        css.write_bytes(original_css)

        subprocess.run(export + ["sales:Daily", "--json"], check=True, capture_output=True, timeout=10)
        newer = json.loads(root_path.read_bytes())
        assert newer["generation"] != root["generation"] and newer["native"] == root["native"]
        assert (docroot / "generations" / root["generation"]).is_dir()
        assert all(b"not-in-the-catalog" not in p.read_bytes() for p in docroot.rglob("*.json"))

        # No execution/inspection process or source DB/CAS is available to HTTP.
        db.rename(work / "disconnected.sqlite")
        artifacts.rename(work / "disconnected-cas")
        with sync_playwright() as playwright, server(host) as url:
            browser = playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                page = browser.new_page()
                requests = []
                page.on("request", lambda request: requests.append((request.method, request.url)))
                page.goto(url)
                state = page.locator("#status")
                summary = page.locator("#snapshot")
                detail = page.locator("#detail")
                expect(state).to_have_text("Page 1 of 1")
                expect(summary).to_contain_text("Native: partial; archive: unknown; observed: unknown")
                expect(summary).to_contain_text(newer["native"]["read_cut"])
                expect(summary).to_contain_text("Static export")
                page.get_by_label("Exact ID").fill("sales:Daily")
                page.get_by_role("button", name="Find").click()
                expect(state).to_have_text("Exact match in this snapshot")
                page.get_by_role("button", name="sales:Daily — sales:Daily").click()
                expect(detail).to_contain_text(materialization)
                expect(detail).to_contain_text("Accepted native materialization")
                expect(detail.get_by_role("button")).to_have_count(0)
                page.get_by_label("Collection").select_option("run")
                page.get_by_label("Exact ID").fill("local-materialization-v1")
                page.get_by_role("button", name="Find").click()
                expect(state).to_have_text("Exact match in this snapshot")
                page.get_by_role("button", name="local-materialization-v1 — local-materialization-v1").click()
                expect(detail).to_contain_text("accepted success (task producer)")
                expect(detail).to_contain_text("overall run state not evaluated")
                expect(detail.get_by_role("button")).to_have_count(0)
                expect(detail.locator("h3 + p").last).to_have_text("Unknown")
                assert all(method == "GET" and target.startswith(url) for method, target in requests)
            finally:
                browser.close()
    print("Native catalog: accepted SQLite run and named materialization browsed without engine, DB or CAS")


if __name__ == "__main__":
    main()
