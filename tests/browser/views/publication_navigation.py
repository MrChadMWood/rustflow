"""Real Chromium keyboard browsing of a small, explicitly accepted publication.

Uses the prepared loopback runner environment. Only the local native listener
is contacted. Native CLI writes build the owned fixture, not the browser.
"""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "security"))
import loopback as native


ENTRY = '''from flow_sdk import DAG, task
from helper import reading

@task
def first():
    return reading(1)

@task
def second():
    return reading(2)

with DAG("publication") as workflow:
    first()
    second()
'''


def write(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def coordinate_id(coordinate):
    # Independent content-ID oracle for this fixture's ASCII coordinate fields.
    domain = b"asset_coordinate"
    body = json.dumps(coordinate, sort_keys=True, separators=(",", ":")).encode("ascii")
    digest = hashlib.sha256(b"localflow\0" + struct.pack(">HH", 1, len(domain)) +
                            domain + struct.pack(">Q", len(body)) + body).hexdigest()
    return f"asset_coordinate:sha256:{digest}"


class Fixture:
    def __init__(self, directory):
        self.directory = directory
        self.workspace = directory / "workspace"
        self.profile = json.loads(native.PROFILE.read_bytes())["limits"]
        self.counter = 0

    def call(self, *args, request=None, mutate=False, workspace=True):
        if request is not None:
            path = self.directory / f"request-{self.counter}.json"
            write(path, request)
            args = (*args, path)
        common = ["--profile", native.PROFILE, "--candidate-profile"]
        if workspace:
            common.extend(["--workspace", self.workspace])
        if mutate:
            self.counter += 1
            common.extend(["--intent", f"command:r128:{self.counter:032x}"])
        return native.command(self.directory, *args, *common)["data"]

    def prepare(self):
        self.call("init", mutate=True)
        entry = self.directory / "entry.py"
        helper = self.directory / "helper.py"
        bundle = self.directory / "prepared.rfpy"
        entry.write_text(ENTRY)
        helper.write_text("def reading(value):\n    return value\n")
        args = [str(native.PYTHON), "-I", "-S", "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));"
                "runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                str(native.ROOT / "python"), "--entry", str(entry), "--module", "helper",
                str(helper), "--out", str(bundle)]
        prepared = subprocess.run(args, capture_output=True, text=True, timeout=20)
        write(self.directory / "prepare.json", {"args": args, "exit": prepared.returncode,
              "stdout": prepared.stdout, "stderr": prepared.stderr})
        assert prepared.returncode == 0, prepared.stderr
        for source in (entry, helper):
            source.rename(source.with_suffix(".disabled"))
        run = self.call("run", bundle, "--interpreter", native.PYTHON,
                        "--trust-project", "--prepared-project", mutate=True)
        source_command = f"command:r128:{self.counter:032x}"
        bundle.rename(bundle.with_suffix(".disabled"))
        assert all(not source.exists() for source in (entry, helper, bundle))
        scope = {"name": ["production"], "account_scope": "local", "resource_scope": "demo"}
        policy = {"kind": "NATIVE_PUBLICATION_POLICY_V2", "revision": "1",
                  "mode": "NATIVE_JSON_RESULTS_V1", "members": [],
                  "requirements": [], "release_groups": []}
        captured = {}
        for path, expected in (("first", "1"), ("second", "2")):
            record = self.call("asset", "capture", mutate=True, request={
                "source_command_id": source_command, "task_path": path, "output_name": "result",
                "key": {"namespace": "demo", "path": [path]}, "scope": scope,
                "producer_name": "main", "metadata": {"tag": "map", "entries": {}},
            })["record"]
            material = record["payload"]
            result = run["workflow"]["tasks"][path]["outputs"]["result"]["result"]
            assert result["record_id"] == material["result_id"]
            assert result["payload"]["value"] == {"tag": "int", "decimal": expected}
            coord = {"asset_key_id": material["asset_key_id"], "scope": scope, "partition": None}
            cid = coordinate_id(coord)
            captured[cid] = {"coordinate": coord, "materialization_id": record["record_id"],
                             "asset_binding_id": material["asset_binding_id"],
                             "result_id": material["result_id"]}
            contract = self.call("check", "seal", workspace=False, request={
                "kind": "NATIVE_CHECK_CONTRACT_V1", "revision": "1", "subjects": ["data"],
                "predicate": {"kind": "VALUE_EQUALS", "subject": "data",
                              "expected": {"tag": "int", "decimal": expected}},
            })
            self.call("check", "register", request=contract, mutate=True)
            policy["members"].append({"coordinate": coord,
                "producer_rule": {"mode": "AUTHORIZED_NATIVE_SOURCE_RUNS"}})
            policy["requirements"].append({"name": f"quality-{path}",
                "contract_id": contract["record_id"], "applies_to": [cid], "subjects": {"data": cid}})
        policy["members"].sort(key=lambda member: coordinate_id(member["coordinate"]))
        initial = self.call("asset", "published", "--limit", "1")
        assert initial["complete"] and initial["bindings"] == []
        activation = self.activate(initial["head_acceptance"], policy)
        candidate = self.call("asset", "prepare-publication", mutate=True, request={
            "expected_parent": activation["event_id"], "removals": [],
            "materializations": sorted(value["materialization_id"] for value in captured.values()),
        })
        accepted = self.call("asset", "accept", candidate["candidate_id"], mutate=True)
        first = self.call("asset", "published", "--limit", "1")
        assert first["head_acceptance"] == accepted["event_id"] and not first["complete"]
        second = self.call("asset", "published", "--limit", "1", "--head",
                           first["head_acceptance"], "--after", first["next_after"])
        assert second["complete"] and second["next_after"] is None
        assert first["next_after"] == coordinate_id(first["bindings"][0]["coordinate"])
        assert {coordinate_id(row["coordinate"]): row for page in (first, second)
                for row in page["bindings"]} == captured
        assert len({row["result_id"] for row in captured.values()}) == 2
        write(self.directory / "accepted-oracle.json", {"first": first, "second": second, "captured": captured})
        return policy, first, second

    def activate(self, parent, policy):
        return self.call("asset", "activate-policy", mutate=True,
                         request={"expected_parent": parent, "policy": policy})


def journey(fixture, first, second, policy):
    directory, workspace = fixture.directory, fixture.workspace
    start, authority = native.state(workspace), native.oracle(workspace)
    write(directory / "state-before.json", {"files": start, "tables": authority})
    first_query = {"query": "publication-page", "limit": 1, "after": None, "head": None}
    next_query = {**first_query, "after": first["next_after"], "head": first["head_acceptance"]}
    traffic, blocked, steps = [], [], []

    def passive_since(label, before, tables):
        after, actual = native.state(workspace), native.oracle(workspace)
        write(directory / f"state-{label}.json", {"files": after, "tables": actual})
        native.assert_passive(before, after)
        assert actual == tables

    executable = os.environ["PLAYWRIGHT_CHROMIUM_EXECUTABLE"]
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=executable, headless=True,
            args=["--disable-background-networking", "--disable-component-update", "--no-first-run"])
        context = browser.new_context(forced_colors="active", service_workers="block")
        with native.server(directory, workspace, 30000) as (port, token):
            origin = f"http://127.0.0.1:{port}"
            assets = {"/": "index.html", "/app.js": "app.js", "/app.css": "app.css"}
            served = {}

            def local_only(route):
                if route.request.url.startswith(origin + "/"):
                    route.continue_()
                else:
                    blocked.append("non-fixture request")
                    route.abort()

            def request(req):
                if req.method == "POST":
                    traffic.append({"path": req.url.removeprefix(origin), "body": req.post_data_json})

            context.route("**/*", local_only)
            page = context.new_page()
            page.on("request", request)
            page.on("response", lambda res: served.update({res.url.removeprefix(origin): res})
                    if res.url.removeprefix(origin) in assets else None)
            page.goto(origin)
            asset_hashes = {}
            for path, name in assets.items():
                body = served[path].body()
                assert body == (native.ROOT / "web/assets" / name).read_bytes()
                asset_hashes[path] = hashlib.sha256(body).hexdigest()
            assert page.evaluate("matchMedia('(forced-colors: active)').matches")
            keyboard = page.keyboard

            def seek(selector, key="Tab"):
                target = page.locator(selector)
                for _ in range(35):
                    if target.evaluate("node => node === document.activeElement"):
                        return
                    keyboard.press(key)
                raise AssertionError(f"Unable to reach {selector} via {key}")

            def read(selector, body, expected, message, label, direction="Tab"):
                seek(selector, direction)
                before = len(traffic)
                with page.expect_response(lambda res: res.url == origin + "/query") as pending:
                    keyboard.press("Enter")
                response = pending.value
                assert response.status == 200
                assert response.json() == expected
                size = len(response.body())
                assert 0 < size <= int(fixture.profile["query_bytes"])
                expect(page.locator("#publication-title")).to_be_focused()
                expect(page.locator("#publication-info")).to_contain_text(message)
                assert traffic[before:] == [{"path": "/query", "body": body}]
                steps.append({"label": label, "request": body, "response": expected, "bytes": size})

            def shown(data, has_next):
                row, = data["bindings"]
                expected = {
                    "Acceptance head": data["head_acceptance"], "Read cut": data["read_cut"],
                    "Publication root ID": data["root"]["record_id"], "Publication policy ID": data["policy_id"],
                    "Current health": "NOT_EVALUATED", "Asset key ID": row["coordinate"]["asset_key_id"],
                    "Deployment scope": json.dumps(row["coordinate"]["scope"], sort_keys=True, separators=(",", ":")),
                    "Partition": "Unpartitioned", "Asset binding ID": row["asset_binding_id"],
                    "Materialization ID": row["materialization_id"], "Result ID": row["result_id"],
                }
                assert dict(zip(page.locator("#publication-fields dt").all_text_contents(),
                                page.locator("#publication-fields dd").all_text_contents(), strict=True)) == expected
                next_button = expect(page.locator("#publication-next"))
                if has_next:
                    next_button.to_be_enabled()
                else:
                    next_button.to_be_disabled()

            seek("#capability")
            keyboard.insert_text(token)
            keyboard.press("Tab")
            keyboard.press("Enter")
            expect(page.locator("#status")).to_contain_text("AUTHENTICATED")
            expect(page.locator("#capability")).to_have_value("")
            assert traffic == [{"path": "/session", "body": {}}]
            read("#publication-first", first_query, first, "Next page available", "first")
            shown(first, True)
            read("#publication-next", next_query, second, "No more pages", "second")
            shown(second, False)
            read("#publication-first", first_query, first, "Next page available", "before-policy-change", "Shift+Tab")
            shown(first, True)

            refusals = []
            for label, body, code in (
                ("missing-field", {"query": "publication-page", "limit": 1, "head": None}, "INVALID_FIELDS"),
                ("unsupported-historical-field", {**first_query, "at": first["head_acceptance"]}, "INVALID_FIELDS"),
                ("unbound-after", {**next_query, "head": None}, "PUBLICATION_SELECTOR"),
                ("wrong-head-type", {**next_query, "head": 1}, "PUBLICATION_SELECTOR"),
                ("wrong-head-domain", {**next_query, "head": first["root"]["record_id"]}, "PUBLICATION_SELECTOR"),
                ("wrong-after-domain", {**next_query, "after": first["policy_id"]}, "PUBLICATION_SELECTOR"),
                ("zero-rows", {**first_query, "limit": 0}, "PUBLICATION_SELECTOR"),
                ("over-profile-rows", {**first_query, "limit": int(fixture.profile["query_rows"]) + 1}, "PUBLICATION_SELECTOR"),
            ):
                status, _, raw = native.request(port, token, data=body)
                assert status == 200 and json.loads(raw) == {"error": code}, (label, status, raw)
                refusals.append({"label": label, "request": body, "error": code})
            status, _, raw = native.request(port, "", data=first_query, headers={
                "Origin": origin, "Content-Type": "application/json",
            })
            assert status == 400 and first["head_acceptance"].encode() not in raw
            refusals.append({"label": "missing-session-capability", "status": status})
            write(directory / "refusals.json", refusals)
            passive_since("before-policy-change", start, authority)

            # One explicit CLI writer transition; no automatic refresh or browser write.
            policy["revision"] = "2"
            successor = fixture.activate(first["head_acceptance"], policy)
            restarted = fixture.call("asset", "published", "--limit", "1")
            assert restarted["root"] == first["root"] and restarted["bindings"] == first["bindings"]
            assert restarted["head_acceptance"] == successor["event_id"] != first["head_acceptance"]
            assert int(restarted["read_cut"]) > int(first["read_cut"])
            post_write, successor_authority = native.state(workspace), native.oracle(workspace)
            write(directory / "state-after-policy-change.json", {"files": post_write, "tables": successor_authority})
            read("#publication-next", next_query, {"error": "STALE_CURSOR"}, "STALE_CURSOR", "stale")
            expect(page.locator("#publication-fields dd")).to_have_count(0)
            expect(page.locator("#publication-next")).to_be_disabled()
            read("#publication-first", first_query, restarted, "Next page available", "explicit-restart", "Shift+Tab")
            shown(restarted, True)
            seek("#forget", "Shift+Tab")
            keyboard.press("Enter")
            expect(page.locator("#capability")).to_be_focused()
            expect(page.locator("#publication-fields dd")).to_have_count(0)
            expect(page.locator("#publication-next")).to_be_disabled()
            assert not blocked
        browser.close()
    passive_since("after-stop", post_write, successor_authority)
    assert len(traffic) == 1 + len(steps)
    write(directory / "browser.json", {"assets": asset_hashes, "traffic": traffic, "steps": steps,
                                       "forced_colors": True, "listener_stopped": True})


if __name__ == "__main__":
    root = Path(os.environ["FLOW_PUBLICATION_FIXTURES"])
    directory = Path(tempfile.mkdtemp(prefix="journey-", dir=root))
    print(f"Owned fixture: {directory}", flush=True)
    fixture = Fixture(directory)
    policy, first, second = fixture.prepare()
    journey(fixture, first, second, policy)
    print("PASS: exact one-row keyboard pages, native stale pin, explicit restart, passive state and stop")
