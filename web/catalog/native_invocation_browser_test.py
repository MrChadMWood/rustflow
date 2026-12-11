"""SQLite invocation exports across an audited release by a private native fixture."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def digest(body):
    return hashlib.sha256(body).hexdigest()


def members(directory):
    return {p.relative_to(directory): p.read_bytes() for p in directory.rglob("*") if p.is_file()}


def check_generation(docroot, root, pins, held):
    assert root["mode"] == "export" and root["native"]["cut_kind"] == "selected-native-sha256"
    assert root["native"]["workspace"] == pins["namespace"]
    assert root["native"]["incarnation"] == pins["incarnation"]
    assert root["coverage"]["native"] == "partial"
    assert root["observation"] is None and not root["archives"]

    def read(ref):
        raw = (docroot / ref["path"]).read_bytes()
        assert len(raw) == ref["size"] and digest(raw) == ref["sha256"]
        page = json.loads(raw)
        assert page["generation"] == root["generation"]
        return page["data"]

    [index] = root["indexes"]["run"]
    [row] = read(index["ref"])
    detail = read(row["detail"])
    evidence = detail["invocation_evidence"]
    assert evidence["format"] == "rustflow.catalog-invocation-evidence/1"
    capture = root["freshness"]["captured_at"]
    outcome = "sha256:" + digest(b"failure")
    receipt = dict(commit="failed-commit", status="failed", outcome_digest=outcome,
                   namespace=pins["namespace"], attempt_incarnation=pins["incarnation"],
                   attempt=pins["attempt"], epoch=pins["epoch"])
    hold = dict(kind="scoped", attempt=pins["attempt"], epoch=pins["epoch"],
                reservation_generation=pins["hold_generation"], namespace=pins["namespace"],
                reason=dict(kind="accepted_failure", commit="failed-commit"),
                declared_write_scopes=[dict(kind="asset", asset="sales", partition="day"),
                                       dict(kind="resource", name="sink")])
    unscoped = dict(kind="unscoped", attempt=pins["unscoped_attempt"], epoch=pins["unscoped_epoch"],
                    reason=dict(kind="cancelled_after_admission"))

    def point(revision, task, accepted=None, recovery_hold=None, found=True):
        return dict(invocation=dict(run="run", revision=revision, task=task), found=found,
                    captured_at=capture if found else None, accepted=accepted, recovery_hold=recovery_hold)

    assert evidence["points"] == [
        point("rev", "task", receipt, hold if held else None),
        point("rev", "unscoped", recovery_hold=unscoped),
        point("rev-missing", "task", found=False),
        point("rev-next", "task"),
    ]
    # Changing only hold evidence would change the native digest even if both
    # captures occur in the same second. Check the preimage, not just inequality.
    selection = ["rustflow.sqlite-accepted-catalog/1",
                 {key: pins[key] for key in ("namespace", "incarnation")}, detail,
                 [["rev", "task", "failed-commit", outcome, "Failed"]], [], []]
    assert root["native"]["read_cut"] == digest(json.dumps(selection, sort_keys=True, separators=(",", ":")).encode())
    return detail, [index["ref"]["path"], row["detail"]["path"]]


def inspect_run(page, url, requests, root, paths, held):
    expect(page.locator("#snapshot")).to_contain_text("Static export")
    expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
    page.get_by_label("Collection").select_option("run")
    page.get_by_label("Exact ID").fill("run")
    page.get_by_role("button", name="Find").click()
    expect(page.locator("#status")).to_have_text("Exact match in this snapshot")
    page.get_by_role("button", name="run — run", exact=True).click()
    expect(page.locator("#status")).to_contain_text(f'run run in generation {root["generation"]}')
    detail = page.locator("#detail")
    expect(detail).to_contain_text("Unlisted invocations are unknown.")
    expect(detail).to_contain_text(
        "No visible hold does not prove settlement, physical stop, or permission to retry."
    )
    expect(detail.get_by_role("button")).to_have_count(0)
    scoped = detail.locator("details").filter(has_text="rev / task")
    summary = scoped.locator("summary")
    status = "scoped recovery hold" if held else "none visible at capture"
    expect(summary).to_have_text(f"rev / task — Receipt: accepted failed; Hold: {status}")
    summary.click()
    expect(scoped).to_contain_text("failed-commit")
    if held:
        expect(scoped).to_contain_text("accepted_failure")
        expect(scoped.get_by_role("listitem")).to_have_text(["Asset: sales; partition: day", "Resource: sink"])
    else:
        expect(scoped).to_contain_text("No unresolved hold visible at capture.")
    expect(detail).to_contain_text("rev / unscoped — Receipt: none visible at capture; Hold: unscoped recovery hold")
    expect(detail).to_contain_text("rev-missing / task — No exact invocation at capture")
    expect(detail).to_contain_text("rev-next / task — Receipt: none visible at capture; Hold: none visible at capture")
    assert requests.count(("GET", url + "catalog-v1.json")) == 1
    assert [target for _, target in requests if "/pages/" in target] == [url + path for path in paths]
    allowed = {url + path for path in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *paths)}
    assert all(method == "GET" and target in allowed for method, target in requests)


def main():
    tail = sys.argv[3:]
    if len(sys.argv) < 3 or tail not in ([], ["--installed"]):
        raise SystemExit("usage: native_invocation_browser_test.py FLOW NATIVE_TEST_EXE [--installed]")
    flow, helper = (Path(arg).absolute() for arg in sys.argv[1:3])
    installed = tail == ["--installed"]
    with tempfile.TemporaryDirectory(prefix="rf-static-invocation-") as temp, sync_playwright() as pw:
        work = Path(temp)
        db = work / "native.sqlite"
        wal = work / "native.sqlite-wal"
        host = work / "http"
        docroot = host / "catalog"
        docroot.mkdir(parents=True)
        root_path = docroot / "catalog-v1.json"

        def fixture(phase):
            return subprocess.check_output([helper, "--ignored", "--exact", "--nocapture",
                "commands::catalog::invocation_detail::fixture::sqlite_invocation_browser_fixture"],
                env=dict(os.environ, CATALOG_TEST_DB=str(db), CATALOG_TEST_INVOCATION_PHASE=phase),
                text=True, timeout=15)

        pins = json.loads(fixture("seed").split("CATALOG_FIXTURE_PINS ", 1)[1].splitlines()[0])
        db.chmod(0o600)
        export = [flow, "catalog", "export-sqlite", db, docroot]
        select = ["--invocations", "rev-next/task", "rev/unscoped", "rev/task", "rev-missing/task"]

        def checked_export(args, error=None, *, run="run"):
            def native_bytes():
                return db.read_bytes(), wal.read_bytes() if wal.exists() else b""

            before = native_bytes()
            saved = members(docroot) if error else None
            flags = [] if installed else ["--json"]
            result = subprocess.run([*export, run, *flags, *args], capture_output=True, timeout=10)
            assert native_bytes() == before
            if error:
                diagnostic = result.stderr if installed else result.stdout
                assert result.returncode == 2 and error in diagnostic, (result.stdout, result.stderr)
                if installed:
                    assert not result.stdout
                assert members(docroot) == saved
                return None
            result.check_returncode()
            root = json.loads(root_path.read_bytes())
            if installed:
                assert not result.stderr
                reply = json.loads(result.stdout)
                assert (reply["generation"], reply["native"]) == (root["generation"], root["native"])
            return root

        def run_detail(root):
            [range_] = root["indexes"]["run"]
            [row] = json.loads((docroot / range_["ref"]["path"]).read_bytes())["data"]
            return json.loads((docroot / row["detail"]["path"]).read_bytes())["data"]

        unselected = checked_export([])
        assert "invocation_evidence" not in run_detail(unselected)
        if installed:
            maximum = checked_export(["--invocations", *(f"miss-{i:02d}/task" for i in range(64))])
            points = run_detail(maximum)["invocation_evidence"]["points"]
            assert [point["invocation"]["revision"] for point in points] == [f"miss-{i:02d}" for i in range(64)]
            assert all(not point["found"] for point in points)

        first = checked_export(select)
        held, old_paths = check_generation(docroot, first, pins, held=True)
        old_dir = docroot / "generations" / first["generation"]
        old_files = members(old_dir)
        for bad in (["rev/*"], ["rev/task/extra"], ["rev/task", "rev/task"],
                    [f"rev-{i}/task" for i in range(65)]):
            checked_export(["--invocations", *bad], b"INVALID_ARGUMENTS")
        arguments_error = b"invalid command arguments" if installed else b"INVALID_ARGUMENTS"
        for bad in ([], ["rev"]):
            checked_export(["--invocations", *bad], arguments_error)
        checked_export(select, b"CATALOG_SELECTION_UNAVAILABLE", run="missing-run")
        if installed:
            for args in (["--", "--invocations", "rev/task"],
                         ["--", "--archive", str(work), "sha256:" + "1" * 64],
                         ["--invocations=--observation"],
                         ["--invocations", "rev/task", "--invocations", "rev-next/task"],
                         [*select, "--supplied-inputs", "sales:Daily", "version", "commit"]):
                checked_export(args, arguments_error)

        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            with server(host) as url:
                def open_view():
                    page = browser.new_page()
                    requests = []
                    page.on("request", lambda r: requests.append((r.method, r.url)))
                    page.goto(url)
                    return page, requests

                old, old_requests = open_view()
                expect(old.locator("#snapshot")).to_contain_text(first["generation"])
                # No run pages have been loaded; the old view resolves them
                # lazily only after the writer and source have gone offline.
                assert all("/pages/" not in target for _, target in old_requests)
                fixture("release")
                assert json.loads(root_path.read_bytes()) == first
                second = checked_export(select)
                released, new_paths = check_generation(docroot, second, pins, held=False)
                assert first["generation"] != second["generation"]
                assert first["native"]["read_cut"] != second["native"]["read_cut"]
                assert held["attempts"] == released["attempts"]
                assert members(old_dir) == old_files

                # Deliberately contradict the audited release in this disposable
                # source. Never reinterpret contradictory evidence as a miss.
                with closing(sqlite3.connect(db)) as conn, conn:
                    update = conn.execute("UPDATE write_reservation SET released = 0 WHERE run = ? AND revision = ? AND task = ?",
                                          ("run", "rev", "task"))
                    assert update.rowcount == 1
                checked_export(select, b"CATALOG_SELECTION_UNAVAILABLE")
                db.rename(work / "disconnected.sqlite")
                fresh, fresh_requests = open_view()
                inspect_run(old, url, old_requests, first, old_paths, held=True)
                inspect_run(fresh, url, fresh_requests, second, new_paths, held=False)
        finally:
            browser.close()
    channel = "Installed" if installed else "Source-native"
    print(f"{channel} SQLite static catalog: exact receipts and holds, audited turnover, pinned GET-only views and refusal verified")


if __name__ == "__main__":
    main()
