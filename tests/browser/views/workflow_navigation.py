"""Keyboard-only inspection against a real, source-free native workspace.

Run with the prepared loopback harness environment. Only successful UI reads
and ordinary invalid/expired selection are exercised; no request is forged.
"""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time

from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "security"))
import loopback as native


SOURCE = """from flow_sdk import DAG, task

@task
def fail():
    raise RuntimeError('intentional workflow inspection fixture failure')

@task
def downstream(value):
    return value

with DAG('inspection') as workflow:
    downstream(fail())
"""
INTENT = "command:r128:" + "2" * 32


def write(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def fixture(directory):
    source = directory / "workflow.py"
    source.write_text(SOURCE)
    workspace = directory / "workspace"
    common = ["--profile", native.PROFILE, "--candidate-profile"]
    live = ["--workspace", workspace, *common]
    native.command(directory, "init", *live, "--intent", "command:r128:" + "1" * 32)
    args = list(map(str, [native.FLOW, "run", source, *live, "--interpreter", native.PYTHON,
                          "--trust-project", "--retain-task-logs", "--intent", INTENT, "--json"]))
    run = subprocess.run(args, capture_output=True, text=True, timeout=40)
    result = json.loads(run.stdout)
    write(directory / "run.json", {"args": args, "exit": run.returncode, "result": result,
                                   "stderr": run.stderr})
    terminal = result["data"]["workflow"]
    assert terminal["execution"] == "FAILED", result
    workflow = terminal["command"]["command_id"]
    source.rename(directory / "workflow.py.disabled")
    assert not source.exists()
    # Cross-check the ordinary run receipt against the exact intended fact in
    # this owned, quiescent fixture. No browser response supplies the oracle.
    with sqlite3.connect(f"file:{workspace / 'metadata.sqlite'}?immutable=1", uri=True) as db:
        initial = json.loads(db.execute("SELECT canonical_body FROM facts WHERE kind=? AND entity_id=?",
                                       ("WORKFLOW_INTENDED", workflow)).fetchone()[0])
        cut, = db.execute("SELECT last_sequence FROM workspace_header").fetchone()
        source_id, payload = db.execute("SELECT record_id, canonical_body FROM records WHERE domain=?",
                                        ("source_snapshot",)).fetchone()
    assert set(initial["task_commands"]) == {"downstream", "fail"}
    assert terminal["blocked_tasks"] == ["downstream"]
    assert set(terminal["tasks"]) == {"fail"} and terminal["tasks"]["fail"]["execution"] == "FAILED"
    oracle = {"workflow_id": workflow, "read_cut": str(cut), "task_commands": initial["task_commands"],
              "terminal": terminal, "source_id": source_id, "source_snapshot": json.loads(payload)}
    write(directory / "native-oracle.json", oracle)
    return workspace, oracle


def journey(directory, workspace, oracle):
    executable = Path(os.environ["PLAYWRIGHT_CHROMIUM_EXECUTABLE"])
    before, authority = native.state(workspace), native.oracle(workspace)
    workflow = oracle["workflow_id"]
    cut = oracle["read_cut"]
    commands = oracle["task_commands"]
    terminal = oracle["terminal"]
    plan = terminal["plan"]
    traffic, checks, external = [], [], []

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=str(executable), headless=True,
            args=["--disable-background-networking", "--disable-component-update", "--no-first-run"])
        context = browser.new_context(forced_colors="active", accept_downloads=True)
        with native.server(directory, workspace, 30000) as (port, token):
            origin = f"http://127.0.0.1:{port}"

            def only_loopback(route):
                if route.request.url.startswith(origin + "/"):
                    route.continue_()
                else:
                    external.append("non-fixture request")
                    route.abort()

            context.route("**/*", only_loopback)
            page = context.new_page()

            def request(req):
                if req.method != "POST":
                    return
                body = req.post_data_json or {}
                # Allowlist summaries; no headers, tokens, opaque cursors, or traces.
                traffic.append({"path": req.url.removeprefix(origin),
                                **{key: body[key] for key in ("query", "section", "limit") if key in body},
                                "continued": bool(body.get("cursor"))})

            page.on("request", request)
            assets = {"/": "index.html", "/app.js": "app.js", "/app.css": "app.css"}
            asset_responses = {}

            def response(reply):
                path = reply.url.removeprefix(origin)
                if path in assets:
                    asset_responses[path] = reply

            page.on("response", response)
            page.goto(origin)
            asset_hashes = {}
            for path, file in assets.items():
                served = asset_responses[path].body()
                assert served == (native.ROOT / "web/assets" / file).read_bytes()
                asset_hashes[path] = hashlib.sha256(served).hexdigest()
            assert page.evaluate("matchMedia('(forced-colors: active)').matches")
            keyboard = page.keyboard

            def focused(locator):
                expect(locator).to_be_focused(timeout=1500)

            def seek(selector, key="Tab"):
                # Tab traversal only; no locator focus, mouse, or synthetic events.
                locator = page.locator(selector)
                for _ in range(28):
                    if locator.evaluate("node => node === document.activeElement"):
                        return
                    keyboard.press(key)
                raise AssertionError(f"Unable to reach {selector} via {key}")

            def enter_text(value):
                keyboard.press("Control+a")
                keyboard.insert_text(value)

            def open_page(title):
                with page.expect_response(lambda r: r.url == origin + "/query") as pending:
                    keyboard.press("Enter")
                response = pending.value
                data = response.json()
                expect(page.locator("#page-title")).to_have_text(title)
                focused(page.locator("#page-title"))
                assert response.status == 200
                return data, len(response.body())

            seek("#capability")
            enter_text(token)
            keyboard.press("Tab")
            keyboard.press("Enter")
            expect(page.locator("#status")).to_contain_text("AUTHENTICATED")
            expect(page.locator("#capability")).to_have_value("")
            seek("#workflow")
            enter_text(workflow)
            seek("#limit")
            keyboard.press("Control+a")
            keyboard.press("1")
            seek("#first")
            first, first_bytes = open_page("Page 1 results")

            def inspect_task(data, path, planned, observed):
                assert data["context"]["read_cut"] == cut
                assert data["section"] == "task-dispositions" and data["total"] == 2
                assert len(data["rows"]) == 1
                row = data["rows"][0]
                assert row["id"] == path
                expect(page.locator("#rows tr")).to_have_count(1)
                expect(page.locator("#rows td").first).to_have_text(observed)
                keyboard.press("Tab")
                button = page.get_by_role("button", name=f"Show detail: {path}", exact=True)
                focused(button)
                keyboard.press("Enter")
                focused(page.get_by_role("heading", name=f"Task detail: {path}", exact=True))
                summary = page.locator("#detail-summary").inner_text()
                command_id = commands[path]
                for text in (f"Workflow command ID: {workflow}", f"Task command ID: {command_id}",
                             f"Plan ID: {plan['record_id']}", f"Read cut: {cut}",
                             f"EXECUTE / {planned}", f"Observed: {observed}"):
                    assert text in summary, summary
                expected_units = [unit for unit in plan["payload"]["units"]
                                  if unit["unit"]["task_path"] == path]
                assert expected_units and {u["eligibility"] for u in expected_units} == {planned}
                if path == "fail":
                    receipt = terminal["tasks"][path]
                    assert receipt["command_id"] == command_id
                    assert f"Attempt ID: {receipt['attempt_id']}" in summary
                    assert f"Completion sequence: {receipt['committed_sequence']}" in summary
                    native_observed = {"kind": "TASK_COMPLETION", "receipt": receipt}
                else:
                    sequence = terminal["committed_sequence"]
                    assert f"Workflow terminal sequence: {sequence}" in summary
                    assert "Attempt ID:" not in summary
                    native_observed = {"kind": "TERMINAL_BLOCKED", "terminal_sequence": sequence}
                assert json.loads(page.locator("#detail").inner_text()) == row == {
                    "id": path, "detail": {"workflow_id": workflow, "task_command_id": command_id,
                    "plan_id": plan["record_id"], "planned_units": expected_units,
                    "observed": native_observed}}
                keyboard.press("Tab")
                focused(page.get_by_role("button", name="Return to selected row"))
                keyboard.press("Enter")
                focused(button)
                checks.append({"task": path, "detail_summary": summary, "entry_return_focus": "PASS"})

            inspect_task(first, "downstream", "PENDING", "BLOCKED (recorded in workflow terminal outcome)")
            keyboard.press("Tab")
            focused(page.get_by_role("button", name="Next page"))
            second, second_bytes = open_page("Page 2 results")
            inspect_task(second, "fail", "READY", "FAILED")
            expect(page.locator("#next")).to_be_disabled()
            expect(page.locator("#page-info")).to_contain_text("No more pages")
            assert first["next_cursor"] and second["next_cursor"] is None
            query_cap = int(json.loads(native.PROFILE.read_text())["limits"]["query_bytes"])
            assert max(first_bytes, second_bytes) <= query_cap
            assert traffic == [{"path": "/session", "continued": False}, *[
                {"path": "/query", "query": "page", "section": "task-dispositions", "limit": 1,
                 "continued": continued} for continued in (False, True)]]
            checks.append({"page_bytes": [first_bytes, second_bytes], "query_cap": query_cap,
                           "rows_per_page": 1, "requests_through_journey": list(traffic)})

            seek("#first", "Shift+Tab")
            open_page("Page 1 results")
            time.sleep(1.15)  # Actual native cursor expiry (not a mocked response).
            seek("#next")
            expired, _ = open_page("Page results")
            assert expired == {"error": "STALE_CURSOR"}
            expect(page.locator("#page-info")).to_contain_text("Read the first page to start again")
            expect(page.locator("#rows tr")).to_have_count(0)
            expect(page.locator("#return-row")).to_be_hidden()
            expect(page.locator("#next")).to_be_disabled()
            seek("#first", "Shift+Tab")
            open_page("Page 1 results")
            seek("#section", "Shift+Tab")
            keyboard.press("ArrowDown")  # Legacy completion view.
            expect(page.locator("#section")).to_have_value("tasks")
            expect(page.locator("#page-info")).to_have_text("Selection changed. Read the first page.")
            expect(page.locator("#rows tr")).to_have_count(0)
            expect(page.locator("#next")).to_be_disabled()

            for index, section in enumerate(("tasks", "plan", "history", "records", "payloads")):
                if index:
                    seek("#section", "Shift+Tab")
                    keyboard.press("ArrowDown")
                expect(page.locator("#section")).to_have_value(section)
                seek("#first")
                data, _ = open_page("Page 1 results")
                assert data["section"] == section and len(data["rows"]) == 1
                row = data["rows"][0]
                match section:
                    case "tasks": assert row == {"id": "fail", "detail": terminal["tasks"]["fail"]}
                    case "plan":
                        assert row["id"] == "initial" and row["detail"]["task_commands"] == commands
                        assert row["detail"]["records"]["plan"] == plan
                    case "history": assert row == {"id": "terminal", "detail": terminal}
                    case "records":
                        assert row["detail"]["record_id"] == row["id"] and data["total"] > 1
                        seek("#next")
                        continued, _ = open_page("Page 2 results")
                        assert continued["context"] == data["context"]
                        assert continued["total"] == data["total"]
                        assert len(continued["rows"]) == 1 and continued["rows"][0]["id"] > row["id"]
                    case "payloads":
                        assert row["digest"] == oracle["source_snapshot"]["source_blob"]
                        assert row["role"] == "source" and row["included"] is False
            checks.append({"old_page_sections": ["tasks", "plan", "history", "records", "payloads"],
                           "cursor_expiry_restart_and_edit_reset": "PASS"})

            seek("#inspect button", "Shift+Tab")
            keyboard.press("Enter")
            expect(page.locator("#detail")).to_contain_text('"workspace_id"')
            focused(page.locator("#detail-title"))
            seek("#query", "Shift+Tab")
            for _ in range(3):
                keyboard.press("ArrowDown")
            expect(page.locator("#query")).to_have_value("task")
            keyboard.press("Tab")
            focused(page.locator("#entity"))
            enter_text(commands["fail"])
            keyboard.press("Tab")
            keyboard.press("Enter")
            expect(page.locator("#detail")).to_contain_text('"execution": "FAILED"')
            assert json.loads(page.locator("#detail").inner_text())["data"] == terminal["tasks"]["fail"]

            seek("#record")
            enter_text(oracle["source_id"])
            keyboard.press("Tab")
            enter_text(oracle["source_snapshot"]["source_blob"])
            keyboard.press("Tab")
            with page.expect_download() as download:
                keyboard.press("Enter")
            assert Path(download.value.path()).read_bytes() == SOURCE.encode()
            checks.append({"legacy_summary_task_and_source_attachment": "PASS"})
            seek("#forget", "Shift+Tab")
            keyboard.press("Enter")
            focused(page.locator("#capability"))
            expect(page.locator("#status")).to_have_text("Capability forgotten")
            expect(page.locator("#rows tr")).to_have_count(0)
            expect(page.locator("#detail")).to_have_text('"No selection"')
            assert not context.cookies() and page.evaluate("localStorage.length === 0 && sessionStorage.length === 0")
            assert not external
            checks.append({"forget_reset_and_no_external_requests": "PASS"})
        context.close()
        version = browser.version
        browser.close()

    after = native.state(workspace)
    native.assert_passive(before, after)
    assert native.oracle(workspace) == authority
    write(directory / "state-before.json", before)
    write(directory / "state-after.json", after)
    write(directory / "table-oracle.json", authority)
    return {"status": "PASS", "fixture": str(directory), "browser_version": version,
            "chromium": str(executable), "chromium_sha256": hashlib.file_digest(executable.open("rb"), "sha256").hexdigest(),
            "workflow_id": workflow, "cut": cut, "asset_sha256": asset_hashes,
            "checks": checks, "traffic": traffic,
            "passive_native_state": "PASS (empty WAL/SHM bookkeeping allowed)"}


# Delay delivery to the app *after* the real body has been consumed. Once held,
# its promise is independent of transport abort, so Forget cannot by itself make
# the test pass. No production path, HTTP message, payload, or header is modified.
HOLD_BODY = """(() => {
    const gate = window.bodyGate = {method: null, release: null, blobURLs: 0, blob: null};
    for (const method of ['json', 'blob']) {
        const consume = Response.prototype[method];
        Response.prototype[method] = async function () {
            const body = await consume.call(this);
            if (gate.method === method) {
                gate.method = null;
                if (method === 'blob') gate.blob = body;
                await new Promise(resolve => { gate.release = resolve; });
            }
            return body;
        };
    }
    const create = URL.createObjectURL;
    URL.createObjectURL = function (...args) {
        gate.blobURLs++;
        return create.apply(this, args);
    };
})();"""


def controlled_races(directory, workspace, oracle):
    results = []
    before, authority = native.state(workspace), native.oracle(workspace)
    with sync_playwright() as playwright, native.server(directory, workspace, 30000) as (port, token):
        origin = f"http://127.0.0.1:{port}"
        browser = playwright.chromium.launch(executable_path=os.environ["PLAYWRIGHT_CHROMIUM_EXECUTABLE"],
            headless=True, args=["--disable-background-networking", "--disable-component-update", "--no-first-run"])
        context = browser.new_context(accept_downloads=True)
        context.add_init_script(HOLD_BODY)
        context.route("**/*", lambda route: route.continue_() if route.request.url.startswith(origin + "/")
                      else route.abort())

        def setup():
            page = context.new_page()
            page.goto(origin)
            page.keyboard.press("Tab")
            expect(page.locator("#capability")).to_be_focused()
            page.keyboard.insert_text(token)
            page.keyboard.press("Tab")
            page.keyboard.press("Enter")
            expect(page.locator("#status")).to_contain_text("AUTHENTICATED")
            page.locator("#workflow").fill(oracle["workflow_id"])
            page.locator("#first").press("Enter")
            expect(page.locator("#page-title")).to_have_text("Page 1 results")
            return page

        # Hold a real scalar body after consumption, then change each selector
        # or leave it alone. Check both success and native error delivery.
        for outcome in ("success", "error"):
            for successor in ("unchanged", "query", "entity", "query-return", "entity-return", "forget-reconnect"):
                page = setup()
                page.locator("#query").select_option("task")
                page.locator("#entity").fill(oracle["task_commands"]["fail"] if outcome == "success" else "invalid-task-id")
                page.evaluate("bodyGate.method = 'json'")
                with page.expect_response(lambda r: r.url == origin + "/query") as pending:
                    page.locator("#inspect button").press("Enter")
                body = pending.value.json()
                if outcome == "error":
                    assert body == {"error": "INVALID_QUERY"}
                else:
                    assert body["data"] == oracle["terminal"]["tasks"]["fail"]
                page.wait_for_function("bodyGate.release !== null")
                if successor in ("query", "query-return"):
                    page.locator("#query").select_option("summary")
                    if successor == "query-return":
                        page.locator("#query").select_option("task")
                elif successor in ("entity", "entity-return"):
                    page.locator("#entity").fill("different-task-id")
                    if successor == "entity-return":
                        page.locator("#entity").fill(oracle["task_commands"]["fail"] if outcome == "success" else "invalid-task-id")
                elif successor == "forget-reconnect":
                    page.locator("#forget").press("Enter")
                    page.locator("#capability").fill(token)
                    page.locator("#login button").press("Enter")
                    expect(page.locator("#status")).to_contain_text("AUTHENTICATED")
                raw = page.locator("#detail").inner_text()
                status = page.locator("#status").inner_text()
                page.evaluate("bodyGate.release()")
                expect(page.locator("#inspect button")).to_be_enabled()
                if successor == "unchanged":
                    if outcome == "success":
                        expect(page.locator("#status")).to_have_text("Native read complete")
                        assert json.loads(page.locator("#detail").inner_text()) == body
                        expect(page.locator("#detail-title")).to_be_focused()
                    else:
                        expect(page.locator("#detail")).to_have_text(raw)
                        expect(page.locator("#status")).to_have_text("INVALID_QUERY")
                else:
                    expect(page.locator("#detail")).to_have_text(raw)
                    expect(page.locator("#status")).to_have_text(status)
                results.append({"held_scalar": outcome, "successor": successor, "result": "PASS"})
                page.close()

        for outcome in ("success", "error"):
            for successor in ("row", "return-row", "page-input", "forget"):
                page = setup()
                row = page.get_by_role("button", name="Show detail: downstream", exact=True)
                if successor == "return-row":
                    row.press("Enter")
                if outcome == "error":
                    page.locator("#query").select_option("task")
                    page.locator("#entity").fill("invalid-task-id")
                page.evaluate("bodyGate.method = 'json'")
                with page.expect_response(lambda r: r.url == origin + "/query") as pending:
                    page.locator("#inspect button").press("Enter")
                body = pending.value.json()
                if outcome == "error":
                    assert body == {"error": "INVALID_QUERY"}
                else:
                    assert body["data"]["workspace_id"]
                page.wait_for_function("bodyGate.release !== null")
                if successor == "row":
                    row.press("Enter")
                    expect(page.locator("#detail-title")).to_have_text("Task detail: downstream")
                    focus = "#detail-title"
                elif successor == "return-row":
                    page.locator("#return-row").press("Enter")
                    expect(row).to_be_focused()
                    expect(page.locator("#detail")).to_have_text('"No selection"')
                    focus = None
                elif successor == "page-input":
                    page.locator("#limit").press("ArrowDown")
                    expect(page.locator("#page-info")).to_have_text("Selection changed. Read the first page.")
                    focus = "#limit"
                else:
                    page.locator("#forget").press("Enter")
                    expect(page.locator("#status")).to_have_text("Capability forgotten")
                    focus = "#capability"
                expect(row if focus is None else page.locator(focus)).to_be_focused()
                raw = page.locator("#detail").inner_text()
                status = page.locator("#status").inner_text()
                info = page.locator("#page-info").inner_text()
                page.evaluate("bodyGate.release()")
                # The action's finally runs only after the resumed success/error path.
                expect(page.locator("#inspect button")).to_be_enabled()
                expect(row if focus is None else page.locator(focus)).to_be_focused()
                expect(page.locator("#detail")).to_have_text(raw)
                expect(page.locator("#status")).to_have_text(status)
                expect(page.locator("#page-info")).to_have_text(info)
                if successor == "row":
                    page.keyboard.press("Tab")
                    expect(page.locator("#return-row")).to_be_focused()
                    page.keyboard.press("Enter")
                    expect(row).to_be_focused()
                elif successor != "return-row":
                    expect(page.locator("#rows tr")).to_have_count(0)
                    expect(page.locator("#return-row")).to_be_hidden()
                results.append({"held_scalar": outcome, "successor": successor, "focus": focus, "result": "PASS"})
                page.close()

        page = setup()
        page.locator("#record").fill(oracle["source_id"])
        page.locator("#digest").fill(oracle["source_snapshot"]["source_blob"])
        downloads = []
        page.on("download", lambda _: downloads.append(True))
        page.evaluate("bodyGate.method = 'blob'")
        with page.expect_response(lambda r: r.url == origin + "/artifact") as pending:
            page.locator("#download button").press("Enter")
        response = pending.value
        assert response.status == 200 and response.header_value("content-type") == "application/octet-stream", (
            response.status, response.json())
        page.wait_for_function("bodyGate.release !== null")
        assert page.evaluate("bodyGate.blob.text()") == SOURCE
        page.locator("#forget").press("Enter")
        page.evaluate("bodyGate.release()")
        expect(page.locator("#download button")).to_be_enabled()
        assert page.evaluate("bodyGate.blobURLs") == 0 and not downloads
        expect(page.locator("#capability")).to_be_focused()
        expect(page.locator("#status")).to_have_text("Capability forgotten")
        results.append({"held_attachment": "native source bytes", "successor": "forget",
                        "no_blob_url_or_download": True, "result": "PASS"})
        context.close()
        browser.close()
    native.assert_passive(before, native.state(workspace))
    assert native.oracle(workspace) == authority
    return {"status": "PASS", "fixture": str(directory), "controlled_body_delivery": results,
            "passive_native_state": "PASS"}


if __name__ == "__main__":
    fixture_dir = Path(tempfile.mkdtemp(prefix="journey-", dir=os.environ["FLOW_INSPECT_TEST_OUTPUT_ROOT"]))
    print(f"Fixture: {fixture_dir}", flush=True)
    run = controlled_races if sys.argv[1:] == ["--races"] else journey
    result = run(fixture_dir, *fixture(fixture_dir))
    write(fixture_dir / "observations.json", result)
    print(json.dumps(result, indent=2))
