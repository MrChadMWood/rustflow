"""Actual native TCP/browser journey. No package/browser installation or mocks.

FLOW_BINARY, FLOW_PYTHON and optional PLAYWRIGHT_CHROMIUM_EXECUTABLE select
prepared artifacts. Fixtures are private and retained under the system temporary
directory unless FLOW_INSPECT_TEST_OUTPUT_ROOT selects existing writable scratch.
Stdout contains only safe outcomes and fixture paths, never session capabilities.
"""
import contextlib
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
import shutil
import subprocess
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[3]
FLOW = Path(os.environ["FLOW_BINARY"])
PYTHON = Path(os.environ.get("FLOW_PYTHON", ROOT / ".venv-dev/bin/python"))
PROFILE = ROOT / "profiles/candidates/builder-linux.json"
HOSTILE = b"<html><script>globalThis.flowStoredXss=1</script><body>artifact sentinel</body></html>"
SESSION_LITERALS = []
FIXTURE_DIRECTORY = None

# Independent process: literals enter only via stdin, never argv or output.
SCAN_PROCESS = '''import json, os, pathlib, sys
data = json.load(sys.stdin)
needles = [s.encode() for s in data["tokens"]]
found = any(s in data["output"] for s in data["tokens"])
for root, dirs, files in os.walk(data["directory"], followlinks=False):
    dirs[:] = [d for d in dirs if not (pathlib.Path(root) / d).is_symlink()]
    for name in files:
        path = pathlib.Path(root) / name
        if not path.is_symlink():
            with path.open("rb") as stream:
                overlap = b""
                while True:
                    block = stream.read(65536)
                    if not block: break
                    block = overlap + block
                    if any(needle in block for needle in needles): found = True
                    overlap = block[-max([len(n) for n in needles] + [1]):]
print("FOUND" if found else "CLEAN")
'''


def independent_scan(directory, output=''):
    result = subprocess.run([sys.executable, '-I', '-S', '-c', SCAN_PROCESS],
        input=json.dumps({'directory': str(directory), 'tokens': SESSION_LITERALS, 'output': output}),
        capture_output=True, text=True, timeout=30)
    assert result.returncode == 0 and result.stdout.strip() in ('FOUND', 'CLEAN')
    return result.stdout.strip() == 'FOUND'


def artifacts_contain_session(directory):
    # Only scan this invocation's owned fixture. Do not follow fixture symlinks
    # or report matching paths/bytes; private capability files must already be gone.
    for root, dirs, files in os.walk(directory, followlinks=False):
        dirs[:] = [name for name in dirs if not (Path(root) / name).is_symlink()]
        for name in files:
            path = Path(root) / name
            if path.is_symlink():
                continue
            content = path.read_bytes()
            if any(token.encode() in content for token in SESSION_LITERALS):
                return True
    return False


def fill_capability(page, token, selector='#capability', timeout=30000):
    # Playwright's call log can embed fill arguments. Never propagate it.
    try:
        page.locator(selector).fill(token, timeout=timeout)
    except Exception:
        raise RuntimeError('Capability entry failed') from None

# Delay delivery only after the real listener's JSON has been decoded.
HOLD_RESPONSE = '''(() => {
  const gate = window.securityGate = {armed: false, release: null, drained: false, signal: null};
  const nativeFetch = window.fetch;
  window.fetch = function(path, options) {
    if (gate.armed && path === '/query' && JSON.parse(options.body).query === 'summary')
      gate.signal = options.signal;
    return nativeFetch.apply(this, arguments);
  };
  const decode = Response.prototype.json;
  Response.prototype.json = async function() {
    const data = await decode.call(this);
    if (gate.armed && data.data && data.data.workspace_id) {
      gate.armed = false;
      await new Promise(resolve => { gate.release = () => {
        resolve(); setTimeout(() => { gate.drained = true; }, 0);
      }; });
    }
    return data;
  };
})();'''


def assert_no_browser_credential(page, context, token):
    # Compare inside the browser; never print or retain the value or storage dump.
    assert not page.evaluate('''async token => {
      const has = value => JSON.stringify(value).includes(token);
      if (!indexedDB.databases) throw new Error('IndexedDB inventory unavailable');
      const databases = await indexedDB.databases();
      const cachesPresent = await caches.keys();
      return has(location.href) || has(history.state) || has(document.cookie) ||
        has(Object.entries(localStorage)) || has(Object.entries(sessionStorage)) ||
        databases.length !== 0 || cachesPresent.length !== 0;
    }''', token)
    assert not any(token in json.dumps(cookie) for cookie in context.cookies())
    history = context.new_cdp_session(page).send('Page.getNavigationHistory')
    assert not any(token in json.dumps(entry) for entry in history['entries'])


def credential_lifecycle(page, context, token, expect, mark=lambda label: None):
    def authenticate():
        fill_capability(page, token)
        page.locator('#login button').click()
        expect(page.locator('#status')).to_contain_text('AUTHENTICATED')
        assert page.locator('#capability').input_value() == ''
        assert_no_browser_credential(page, context, token)

    def pending_summary():
        page.evaluate('Object.assign(securityGate, {armed: true, release: null, drained: false, signal: null})')
        page.locator('#query').select_option('summary')
        mark('pending submit')
        page.locator('#inspect button').click()
        mark('pending wait for decoded response')
        page.wait_for_function('() => securityGate.release !== null')
        assert not page.evaluate('securityGate.signal.aborted')

    def release():
        assert page.evaluate('securityGate.signal.aborted')
        page.evaluate('securityGate.release()')
        page.wait_for_function('() => securityGate.drained')
        expect(page.locator('#detail')).to_have_text('"No selection"')
        assert_no_browser_credential(page, context, token)

    # Positive control proves the read renders before testing its retirement.
    mark('positive summary start')
    page.locator('#inspect button').click()
    expect(page.locator('#detail')).to_contain_text('workspace_id')
    mark('first pending start')
    pending_summary()
    mark('forget and release')
    page.locator('#forget').click()
    expect(page.locator('#status')).to_have_text('Capability forgotten')
    release()
    page.locator('#inspect button').click()
    expect(page.locator('#status')).to_contain_text('Enter the session capability first')
    mark('first reconnect')
    authenticate()
    mark('second pending start')
    pending_summary()
    # Reconnecting is itself a new session, even with the same native token.
    mark('second reconnect')
    authenticate()
    mark('second release')
    release()
    expect(page.locator('#status')).to_contain_text('AUTHENTICATED')
    page.locator('#inspect button').click()
    expect(page.locator('#detail')).to_contain_text('workspace_id')
    page.locator('#forget').click()
    expect(page.locator('#detail')).to_have_text('"No selection"')
    assert_no_browser_credential(page, context, token)


def credential_browser_cases(directory, workspace):
    executable = os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")
    if not executable:
        return "NOT_RUN: set PLAYWRIGHT_CHROMIUM_EXECUTABLE and provide prepared playwright"
    from playwright.sync_api import sync_playwright, expect
    before = state(workspace)
    before_oracle = oracle(workspace)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=executable, headless=True,
            args=["--disable-background-networking", "--disable-component-update", "--no-first-run"])
        context = browser.new_context(service_workers="block")
        context.add_init_script(HOLD_RESPONSE)
        with server(directory, workspace, 30000) as (port, token):
            origin = f"http://127.0.0.1:{port}"
            external = []
            def route(request):
                if request.request.url.startswith(origin + "/"):
                    request.continue_()
                else:
                    external.append("non-fixture request")
                    request.abort()
            context.route("**/*", route)
            page = context.new_page()
            page.goto(origin)
            fill_capability(page, token)
            page.locator("#login button").click()
            expect(page.locator("#status")).to_contain_text("AUTHENTICATED")
            assert page.locator("#capability").input_value() == ""
            assert_no_browser_credential(page, context, token)
            credential_lifecycle(page, context, token, expect)
            assert not external
        browser.close()
    assert_passive(before, state(workspace))
    assert oracle(workspace) == before_oracle
    return "PASS: real Chromium credential lifecycle and pending summary responses"


def failure_diagnostic_case(directory, workspace):
    executable = os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")
    if not executable:
        return "NOT_RUN: prepared Chromium and playwright required"
    from playwright.sync_api import sync_playwright
    captured = io.StringIO()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=executable, headless=True,
            args=["--disable-background-networking", "--disable-component-update", "--no-first-run"])
        context = browser.new_context(service_workers="block")
        try:
            with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(captured):
                try:
                    with server(directory, workspace, 30000) as (port, token):
                        page = context.new_page()
                        page.goto(f"http://127.0.0.1:{port}")
                        # Force a real Playwright fill timeout, escaping the server
                        # context exceptionally so native cleanup is exercised.
                        fill_capability(page, token, '#no-such-capability-field', 100)
                except RuntimeError:
                    traceback.print_exc()
                else:
                    raise AssertionError('induced fill failure did not occur')
        finally:
            context.close()
            browser.close()
    assert 'Capability entry failed' in captured.getvalue()
    assert all(token not in captured.getvalue() for token in SESSION_LITERALS)
    # Positive control proves the scanner can detect a literal, without retaining it.
    marker = directory / 'private-scan-control'
    try:
        marker.write_text(token)
        assert artifacts_contain_session(directory)
        assert independent_scan(directory)
    finally:
        marker.unlink(missing_ok=True)
    assert not artifacts_contain_session(directory)
    assert not independent_scan(directory, captured.getvalue())
    return 'PASS: induced fill failure, captured diagnostics and exceptional listener cleanup scanned'


def command(directory, *args):
    result = subprocess.run([str(FLOW), *map(str, args), "--json"], capture_output=True, text=True, timeout=40)
    data = json.loads(result.stdout)
    with (directory / "commands.jsonl").open("a") as output:
        output.write(json.dumps({"args": list(map(str, args)), "exit": result.returncode, "result": data, "stderr": result.stderr}) + "\n")
    assert result.returncode == 0, data
    return data


def state(workspace):
    return {str(p.relative_to(workspace)): {"sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
            "mode": p.stat().st_mode, "size": p.stat().st_size, "mtime_ns": p.stat().st_mtime_ns}
            for p in workspace.rglob("*") if p.is_file()}


def assert_passive(before, after):
    # SQLite's existing native read-only WAL VFS may create/touch shared-memory
    # bookkeeping. Preserve this evidence; never classify it as zero FS writes.
    bookkeeping = {"metadata.sqlite-shm", "metadata.sqlite-wal"}
    assert {k: v for k, v in before.items() if k not in bookkeeping} == {
        k: v for k, v in after.items() if k not in bookkeeping}
    for image in (before, after):
        if "metadata.sqlite-wal" in image:
            assert image["metadata.sqlite-wal"]["size"] == 0


def oracle(workspace):
    # Independent immutable SQLite connection on this owned, checkpointed fixture.
    # This is never applied to historical evidence or somebody else's workspace.
    with sqlite3.connect(f"file:{workspace / 'metadata.sqlite'}?immutable=1", uri=True) as connection:
        tables = [row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
        return {name: hashlib.sha256(repr(sorted(map(repr, connection.execute('SELECT * FROM "' + name.replace('"', '""') + '"').fetchall()))).encode()).hexdigest() for name in tables}


@contextlib.contextmanager
def server(directory, workspace, milliseconds=10000):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    cap = directory / f"session-{port}.json"
    process = subprocess.Popen([str(FLOW), "serve", "--workspace", str(workspace), "--profile", str(PROFILE),
        "--candidate-profile", "--bind", f"127.0.0.1:{port}", "--session-cap-file", str(cap),
        "--session-ms", str(milliseconds), "--request-ms", "2500", "--cursor-ms", "1024", "--max-requests", "1000"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        env=dict(os.environ, PATH="/nonexistent"))
    private = None
    try:
        for _ in range(500):
            if cap.exists() and cap.stat().st_size:
                try:
                    private = json.loads(cap.read_bytes())
                    SESSION_LITERALS.append(private["capability"])
                    break
                except json.JSONDecodeError:
                    pass
            assert process.poll() is None, process.communicate()[1].decode()
            time.sleep(.01)
        else:
            raise AssertionError("native listener not ready")
        assert cap.stat().st_mode & 0o777 == 0o600
        yield port, private["capability"]
    finally:
        if process.poll() is None:
            process.stdin.write(b"\n")
            process.stdin.flush()
        out, err = process.communicate(timeout=6)
        assert process.returncode == 0, err.decode()
        assert not cap.exists(), "private capability not deleted"
        if private is not None:
            assert private["capability"].encode() not in out + err
        assert b"STOPPED" in out
        with socket.socket() as probe:
            assert probe.connect_ex(("127.0.0.1", port)) != 0


def request(port, token, path="/query", data=None, method="POST", headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    body = None if data is None else json.dumps(data)
    values = {"Origin": f"http://127.0.0.1:{port}", "Content-Type": "application/json", "X-Flow-Capability": token}
    if headers is not None:
        values = headers
    connection.request(method, path, body, values)
    response = connection.getresponse()
    result = response.status, dict(response.getheaders()), response.read()
    connection.close()
    return result


def lifecycle_cases(directory, workspace):
    before = state(workspace)
    literal_directory = directory / "literal-option-values"
    literal_directory.mkdir(mode=0o700)
    for literal in ("--profile", "--json", "--startup-observation", "--no-startup-timing"):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        result = subprocess.run([str(FLOW), "serve", "--workspace", str(workspace), "--profile", str(PROFILE),
            "--candidate-profile", "--bind", f"127.0.0.1:{port}", "--session-cap-file", literal,
            "--session-ms", "10000", "--request-ms", "2500", "--cursor-ms", "1024", "--max-requests", "10", "--json"],
            cwd=literal_directory, input=b"\n", capture_output=True, timeout=5)
        assert result.returncode == 0, result.stderr.decode()
        assert json.loads(result.stdout)["data"]["status"] == "STOPPED"
        assert not (literal_directory / literal).exists()
    for address in ("0.0.0.0:8765", "192.0.2.1:8765", "localhost:8765", "[::]:8765", "127.0.0.1:0"):
        cap = directory / "must-not-create.json"
        result = subprocess.run([str(FLOW), "serve", "--workspace", str(workspace), "--profile", str(PROFILE),
            "--candidate-profile", "--bind", address, "--session-cap-file", str(cap),
            "--session-ms", "10000", "--request-ms", "2500", "--cursor-ms", "1024", "--max-requests", "10"],
            input=b"\n", capture_output=True, timeout=5)
        assert result.returncode != 0 and not cap.exists()
    with server(directory, workspace, 3000) as (port, token):
        assert request(port, token, "/session", {})[0] == 200
        time.sleep(3.1)
        with socket.socket() as peer:
            assert peer.connect_ex(("127.0.0.1", port)) != 0
        stale = token
    with server(directory, workspace) as (port, token):
        assert stale != token
        assert request(port, stale, "/session", {})[0] == 400
        assert request(port, token, "/session", {})[0] == 200
        def rejected_cap(path, expected):
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                other_port = probe.getsockname()[1]
            result = subprocess.run([str(FLOW), "serve", "--workspace", str(workspace), "--profile", str(PROFILE),
                "--candidate-profile", "--bind", f"127.0.0.1:{other_port}", "--session-cap-file", str(path),
                "--session-ms", "10000", "--request-ms", "2500", "--cursor-ms", "1024", "--max-requests", "10"],
                input=b"\n", capture_output=True, timeout=5)
            assert result.returncode != 0 and expected.encode() in result.stderr
            assert token.encode() not in result.stderr + result.stdout
        cap_path = directory / f"session-{port}.json"
        original = cap_path.read_bytes()
        rejected_cap(cap_path, "CAPABILITY_CREATE_FAILED")
        assert cap_path.read_bytes() == original
        rejected_cap(workspace / "must-not-create.json", "UNSAFE_CAPABILITY_PATH")
        public = directory / "public"
        public.mkdir(mode=0o755)
        rejected_cap(public / "must-not-create.json", "UNSAFE_CAPABILITY_PATH")
        link = directory / "cap-link"
        link.symlink_to(directory, target_is_directory=True)
        rejected_cap(link / "must-not-create.json", "UNSAFE_CAPABILITY_PATH")
        assert not (workspace / "must-not-create.json").exists()
        assert not (public / "must-not-create.json").exists()
    assert_passive(before, state(workspace))


def hostile_database_case(directory, workspace):
    # Deliberately corrupt only a fresh owned fixture copy, never the producer
    # workspace or retained original evidence. Native schema admission must win.
    hostile = directory / "hostile-workspace"
    shutil.copytree(workspace, hostile)
    with sqlite3.connect(hostile / "metadata.sqlite") as connection:
        connection.execute("CREATE VIEW hostile_inspector_fixture AS SELECT 'do-not-leak-native-records'")
    connection.close()
    before = state(hostile)
    with server(directory, hostile) as (port, token):
        response = request(port, "wrong", data={"query": "summary"})
        assert response[0] == 400 and b"do-not-leak" not in response[2]
        assert state(hostile) == before, "unauthenticated request opened database"
        response = json.loads(request(port, token, data={"query": "arbitrary-sql"})[2])
        assert response == {"error": "UNSUPPORTED_QUERY"}
        assert state(hostile) == before, "malformed typed query opened database"
        response = json.loads(request(port, token, data={"query": "summary"})[2])
        assert response == {"error": "UNSUPPORTED_STORE_SCHEMA"}, response
    assert_passive(before, state(hostile))


def tcp_cases(directory, workspace, workflow):
    before = state(workspace)
    before_oracle = oracle(workspace)
    with server(directory, workspace) as (port, token):
        status, headers, body = request(port, token, "/", method="GET", headers={})
        assert status == 200 and b"Session capability" in body
        assert "frame-ancestors 'none'" in headers["Content-Security-Policy"]
        assert request(port, token, "/app.js", method="HEAD", headers={})[2] == b""
        assert request(port, token, "/session", {})[0] == 200
        result = json.loads(request(port, token, data={"query": "summary"})[2])
        assert result["data"]["workspace_id"]
        for kind, identifier in (("workflow", workflow), ("source", "command:r128:" + "2" * 32),
                                 ("provenance", "command:r128:" + "2" * 32), ("logs", "command:r128:" + "2" * 32)):
            result = json.loads(request(port, token, data={"query": kind, "id": identifier})[2])
            assert "data" in result and result["data"] is not None, (kind, result)
        for origin in (None, "null", "http://foreign.invalid", f"http://127.0.0.1:{port+1}"):
            headers = {"Content-Type": "application/json", "X-Flow-Capability": token}
            if origin is not None:
                headers["Origin"] = origin
            assert request(port, token, data={"query": "summary"}, headers=headers)[0] == 400
        assert request(port, "0" * 64, data={"query": "summary"})[0] == 400
        assert request(port, token, data={"query": "summary"}, headers={"Origin": f"http://127.0.0.1:{port}", "Content-Type": "application/json"})[0] == 400
        assert request(port, token, data={"query": "summary"}, headers={"Origin": f"http://127.0.0.1:{port}", "Content-Type": "text/plain", "X-Flow-Capability": token})[0] == 400
        assert request(port, token, "/query", method="GET", headers={})[0] == 400
        assert request(port, token, "/session", {"unexpected": True})[0] == 400
        assert request(port, token, "/", method="GET", headers={"Host": f"127.0.0.1:{port+1}"})[0] == 400
        assert request(port, token, "/", method="GET", headers={"hOsT": f"127.0.0.1:{port}", "Forwarded": "host=evil.invalid"})[0] == 200
        for path in ("/run", "/cancel", "/approve", "/configure", "/query?token=no", "/%71uery", "/../query", "/query%00"):
            assert request(port, token, path, {"query": "summary"})[0] == 400
        # Duplicate case-insensitive framing and authority, absolute-form, TE,
        # request smuggling, wrong authority and folded headers all refuse.
        base = f"POST /query HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\nContent-Type: application/json\r\nX-Flow-Capability: {token}\r\nContent-Length: 19\r\n"
        payload = '{"query":"summary"}'
        adversaries = [base + suffix + "\r\n" + payload for suffix in (
            "hOsT: evil.invalid\r\n", "CONTENT-LENGTH: 19\r\n", "Transfer-Encoding: chunked\r\n", " Origin: null\r\n", "Origin: null\r\n", "Content-Type: text/plain\r\n")]
        adversaries += [base.replace(f"Host: 127.0.0.1:{port}", "Host: evil.invalid") + "\r\n" + payload,
            base.replace("POST /query", f"POST http://127.0.0.1:{port}/query") + "\r\n" + payload,
            base + "\r\n" + payload + "GET / HTTP/1.1\r\nHost: evil.invalid\r\n\r\n"]
        adversaries += [base.replace("Content-Length: 19", f"Content-Length: {length}") + "\r\n" + payload
                        for length in ("-1", "019", "18446744073709551616")]
        adversaries += [base + "\r\n" + "{" * 19]  # Authenticated invalid JSON, not an earlier auth refusal.
        for raw in adversaries:
            with socket.create_connection(("127.0.0.1", port), timeout=4) as peer:
                peer.sendall(raw.encode())
                response = bytearray()
                while True:
                    try:
                        chunk = peer.recv(8192)
                    except ConnectionResetError:
                        break
                    if not chunk:
                        break
                    response.extend(chunk)
                assert b"400 Bad Request" in response and b"workspace_id" not in response
        page = {"query": "page", "workflow": workflow, "section": "records", "limit": 1, "cursor": None}
        records = []
        started = time.monotonic()
        while True:
            result = json.loads(request(port, token, data=page)[2])
            if "rows" not in result:
                print(json.dumps({"pagination_failure": {"error": "STALE_CURSOR" if result.get("error") == "STALE_CURSOR" else "OTHER",
                    "completed_pages": len(records), "elapsed_ms": round((time.monotonic() - started) * 1000)}}), flush=True)
            assert "rows" in result, {"error": result.get("error"), "completed_pages": len(records),
                                      "elapsed_ms": round((time.monotonic() - started) * 1000)}
            records.extend(result["rows"])
            if not result["next_cursor"]:
                break
            page["cursor"] = result["next_cursor"]
        assert len(records) > 1
        selected = next(row for row in records if row["detail"].get("record_type") == "result" and row["detail"]["payload"].get("codec") == "file")
        artifact = {"workflow": workflow, "record_id": selected["id"], "digest": selected["detail"]["payload"]["blob_digest"]}
        status, headers, body = request(port, token, "/artifact", artifact)
        assert status == 200 and body == HOSTILE, body
        assert headers["Content-Type"] == "application/octet-stream"
        assert headers["Content-Disposition"].startswith("attachment;")
        assert headers["Content-Security-Policy"] == "sandbox; default-src 'none'"
        source_record = next(row for row in records if row["detail"].get("record_type") == "source_snapshot")
        source_artifact = {"workflow": workflow, "record_id": source_record["id"],
                           "digest": source_record["detail"]["payload"]["source_blob"]}
        source_status, source_headers, source_bytes = request(port, token, "/artifact", source_artifact)
        assert source_status == 200 and source_bytes == (directory / "workflow.py").read_bytes()
        assert source_headers["Content-Security-Policy"] == "sandbox; default-src 'none'"
        for kind, identifier in (("capture", artifact["digest"]), ("retention", artifact["record_id"])):
            result = json.loads(request(port, token, data={"query": kind, "id": identifier})[2])
            # Default old workspace does not activate the successor retention
            # contract. Keep that native hold; never let an HTTP read enable it.
            assert "data" in result or result == {"error": "UNSUPPORTED_STORE_CONTRACT"}, (kind, result)
        forged = dict(artifact, digest="sha256:" + "0" * 64)
        assert json.loads(request(port, token, "/artifact", forged)[2])["error"] == "ARTIFACT_UNAVAILABLE"
        hostile_record = next(row["id"] for row in records if "flowStoredXss" in json.dumps(row["detail"]))
        page["cursor"] = None
        result = json.loads(request(port, token, data=page)[2])
        page["cursor"] = result["next_cursor"]
        time.sleep(1.1)
        assert json.loads(request(port, token, data=page)[2])["error"] == "STALE_CURSOR"
        for section in ("tasks", "plan", "history", "payloads"):
            page.update(section=section, cursor=None)
            result = json.loads(request(port, token, data=page)[2])
            assert "rows" in result
            if section == "tasks":
                task_id = result["rows"][0]["detail"]["command_id"]
                task = json.loads(request(port, token, data={"query": "task", "id": task_id})[2])
                assert task["data"]["command_id"] == task_id
    after = state(workspace)
    (directory / "state-before.json").write_text(json.dumps(before, indent=2))
    (directory / "state-after.json").write_text(json.dumps(after, indent=2))
    assert_passive(before, after)
    assert oracle(workspace) == before_oracle
    (directory / "oracle.json").write_text(json.dumps(before_oracle, indent=2))
    return artifact, hostile_record


def browser_cases(directory, workspace, workflow, artifact, hostile_record):
    executable = os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")
    if not executable:
        return "NOT_RUN: set PLAYWRIGHT_CHROMIUM_EXECUTABLE to a prepared browser and provide prepared playwright"
    from playwright.sync_api import sync_playwright, expect
    before = state(workspace)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=executable, headless=True,
            args=["--disable-background-networking", "--disable-component-update", "--no-first-run"])
        context = browser.new_context(accept_downloads=True)
        context.add_init_script(HOLD_RESPONSE)
        with server(directory, workspace) as (port, token):
            started = time.monotonic()
            def mark(label):
                print(json.dumps({'general_browser_stage': label,
                                  'elapsed_since_listener_ready_ms': round((time.monotonic() - started) * 1000)}), flush=True)
            origin = f"http://127.0.0.1:{port}"
            external = []
            def route(request):
                if request.request.url.startswith(origin + "/"):
                    request.continue_()
                else:
                    external.append('non-fixture request')
                    request.abort()
            context.route("**/*", route)
            page = context.new_page()
            page.goto(origin)
            fill_capability(page, token)
            page.locator("#capability").press("Tab")
            page.keyboard.press("Enter")
            expect(page.locator("#status")).to_contain_text("AUTHENTICATED")
            print('general browser: authenticated', flush=True)
            assert page.locator("#capability").input_value() == ""
            page.locator("#inspect button").click()
            expect(page.locator("#detail")).to_contain_text("workspace_id")
            page.locator("#workflow").fill(workflow)
            page.locator("#section").select_option("records")
            page.locator("#limit").fill("1")
            page.locator("#pages button").click()
            page.locator("#rows button").wait_for()
            first = page.locator("#rows").inner_text()
            page.locator("#next").click()
            expect(page.locator("#rows")).not_to_have_text(first)
            page.locator("#rows button").focus()
            page.keyboard.press("Enter")
            assert page.locator("#detail-title").evaluate("node => node === document.activeElement")
            page.locator("#limit").fill("128")
            page.locator("#pages button").click()
            page.locator("#rows tr").filter(has_text=hostile_record).locator("button").click()
            expect(page.locator("#detail")).to_contain_text("<script>globalThis.flowStoredXss=1</script>")
            assert page.locator("#detail script").count() == 0
            assert page.evaluate("globalThis.flowStoredXss") is None
            page.locator("#record").fill(artifact["record_id"])
            page.locator("#digest").fill(artifact["digest"])
            with page.expect_download() as download:
                page.locator("#download button").click()
            assert Path(download.value.path()).read_bytes() == HOSTILE
            assert page.evaluate("globalThis.flowStoredXss") is None
            assert page.evaluate("localStorage.length") == 0
            assert not context.cookies()
            # Real cross-origin browser fetch (opaque null Origin) cannot read.
            hostile = context.new_page()
            hostile.goto("about:blank")
            denied = hostile.evaluate("async origin => {try {await fetch(origin+'/query',{method:'POST',headers:{'Content-Type':'application/json'},body:'{\"query\":\"summary\"}'});return false}catch{return true}}", origin)
            assert denied
            assert not external, external
            print('general browser: original journey checks completed', flush=True)
            try:
                credential_lifecycle(page, context, token, expect, mark)
            except BaseException as error:
                name = type(error).__name__
                classification = name if name in ('AssertionError', 'TimeoutError', 'Error', 'RuntimeError') else 'Other'
                mark('lifecycle failure: ' + classification)
                with socket.socket() as probe:
                    probe.settimeout(1)
                    print(json.dumps({'general_browser_listener': 'open' if probe.connect_ex(('127.0.0.1', port)) == 0 else 'closed'}), flush=True)
                raise
            print('general browser: lifecycle checks completed', flush=True)
            assert page.locator("#status").inner_text() == "Capability forgotten"
        browser.close()
    assert_passive(before, state(workspace))
    return "PASS: prepared Chromium static/auth/query/page/attachment, keyboard, null-origin and credential lifecycle"


def main():
    global FIXTURE_DIRECTORY
    directory = Path(tempfile.mkdtemp(prefix="wi-", dir=os.environ.get("FLOW_INSPECT_TEST_OUTPUT_ROOT")))
    FIXTURE_DIRECTORY = directory
    source = directory / "workflow.py"
    source.write_text("from flow_sdk import DAG,task,Output,TaskContext\n"
        "@task(outputs={'data':Output(codec='file')},max_bytes=1024)\n"
        "def produce(*,context:TaskContext):\n"
        f"    with context.output_file('data').open() as stream:\n        stream.write({HOSTILE!r})\n"
        "    return {'data':context.output_file('data')}\n"
        f"@task\ndef hostile():\n    return {HOSTILE.decode()!r}\n"
        "with DAG('inspector') as workflow:\n    produce()\n    hostile()\n")
    workspace = directory / "workspace"
    common = ["--workspace", workspace, "--profile", PROFILE, "--candidate-profile"]
    command(directory, "init", *common, "--intent", "command:r128:" + "1" * 32)
    result = command(directory, "run", source, *common, "--interpreter", PYTHON, "--trust-project", "--retain-task-logs", "--intent", "command:r128:" + "2" * 32)
    workflow = result["data"]["workflow"]["command"]["command_id"]
    command(directory, "inspect", *common)  # Core inspection does not require a listener.
    inputs = {"workflow_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
              "binary_path": str(FLOW), "binary_sha256": hashlib.sha256(FLOW.read_bytes()).hexdigest(),
              "profile_sha256": hashlib.sha256(PROFILE.read_bytes()).hexdigest()}
    (directory / "fixture-inputs-before.json").write_text(json.dumps(inputs, indent=2))
    native_before = oracle(workspace)
    print(json.dumps({"diagnostic_control": failure_diagnostic_case(directory, workspace)}), flush=True)
    credential_browser = credential_browser_cases(directory, workspace)
    print(json.dumps({"credential_browser": credential_browser}), flush=True)
    lifecycle_cases(directory, workspace)
    print('native lifecycle: PASS', flush=True)
    hostile_database_case(directory, workspace)
    print('hostile database: PASS', flush=True)
    artifact, hostile_record = tcp_cases(directory, workspace, workflow)
    print('TCP cases: PASS', flush=True)
    browser = browser_cases(directory, workspace, workflow, artifact, hostile_record)
    assert oracle(workspace) == native_before
    assert hashlib.sha256(source.read_bytes()).hexdigest() == inputs["workflow_sha256"]
    assert hashlib.sha256(FLOW.read_bytes()).hexdigest() == inputs["binary_sha256"]
    (directory / "fixture-inputs-after.json").write_text(json.dumps(inputs, indent=2))
    observation = {"fixture": str(directory), "tcp": "PASS", "browser": browser, "credential_browser": credential_browser,
        "binary_sha256": hashlib.sha256(FLOW.read_bytes()).hexdigest(), "profile_sha256": hashlib.sha256(PROFILE.read_bytes()).hexdigest()}
    (directory / "observations.json").write_text(json.dumps(observation, indent=2))
    print(json.dumps(observation, indent=2))


if __name__ == "__main__":
    # Never emit third-party exception text or tracebacks: Playwright and HTTP
    # diagnostics can contain request headers or input values. Report failure
    # only after scanning this run's retained files, including exceptional exits.
    failed = False
    captured = io.StringIO()
    with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(captured):
        try:
            main()
        except BaseException:
            failed = True
            print('FAIL: test raised an exception; sensitive diagnostics suppressed')
        try:
            if FIXTURE_DIRECTORY is not None:
                assert not artifacts_contain_session(FIXTURE_DIRECTORY)
                assert not independent_scan(FIXTURE_DIRECTORY, captured.getvalue())
                print('PASS: in-process and independent retained fixture/output literal scans')
        except BaseException:
            failed = True
            print('FAIL: retained fixture literal scan')
    if any(token in captured.getvalue() for token in SESSION_LITERALS):
        failed = True
        print('FAIL: captured output literal scan; output suppressed')
    else:
        print(captured.getvalue(), end='')
        print('PASS: captured output literal scan')
    if failed:
        raise SystemExit(1)
