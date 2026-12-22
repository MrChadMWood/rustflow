"""Shared helpers: a GET-only catalog reader role, published catalog members and a stopped browse."""

import hashlib
import json
import os
import sys
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))

READER = "stopped_ancestry_reader"
TABLES = (
    "deployment", "invocation", "attempt", "acceptance", "worker",
    "local_preview_v1", "preview_object_plan", "preview_all_done", "placement_head", "placement_policy",
    "outcome_outbox", "ordinary_deferral", "declared_write", "write_reservation",
    "protected_key", "once_guard",
)
HEAD = "catalog-v1.json"
UNAVAILABLE = "CATALOG_SELECTION_UNAVAILABLE"


def provision_reader(journey, databases, *, tables=TABLES):
    # Journey starts a disposable Unix-only server. Make its existing
    # socket and directory private to the fixture operator, as the stock
    # profile requires (the socket inode was created by container postgres).
    uid = journey.root.stat().st_uid
    journey.socket.chmod(0o700)
    journey.command("privatize fixture socket", [
        *journey.docker, "exec", journey.name, "sh", "-ec",
        f"chown {uid} /run/rustflow/.s.PGSQL.5432 && chmod 0700 /run/rustflow/.s.PGSQL.5432",
    ])
    journey.sql("postgres", f"CREATE ROLE {READER} LOGIN")
    grant_reader(journey, databases, tables=tables)
    return uid


def grant_reader(journey, databases, *, tables):
    relations = (", ".join(f"flow_native_v1.{table}" for table in tables)
                 if tables is not None else "ALL TABLES IN SCHEMA flow_native_v1")
    for db in databases:
        journey.sql(db, f"""
            REVOKE CREATE,TEMPORARY ON DATABASE {db} FROM PUBLIC;
            GRANT USAGE ON SCHEMA flow_native_v1 TO {READER};
            GRANT SELECT ON {relations} TO {READER}
        """)


def member(destination, ref):
    data = (destination / ref["path"]).read_bytes()
    assert len(data) == ref["size"] and hashlib.sha256(data).hexdigest() == ref["sha256"]
    return json.loads(data)["data"]


def browse(directory, ancestry, root, pages, *, edge_labels=("clean → totals (record)", "raw → clean (record)")):
    with server(directory) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            page = browser.new_page()
            requests = []
            page.on("request", lambda request: requests.append((request.method, request.url)))
            page.goto(url)
            expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
            page.get_by_label("Collection").select_option("run")
            run = ancestry["root"]["run"]
            page.get_by_label("Exact ID").fill(run)
            page.get_by_role("button", name="Find").click()
            expect(page.locator("#status")).to_have_text("Exact match in this snapshot")
            page.get_by_role("button", name=f"{run} — {run}").click()
            detail = page.locator("#detail")
            expect(detail.get_by_role("heading", name="Supplied DATA ancestry")).to_be_visible()
            expect(detail).to_contain_text("They do not prove actual code reads")
            if ancestry.get("inactive_placed_named"):
                expect(detail.locator("dt:text-is('Target state at export') + dd")).to_have_text("Inactive")
                expect(detail.locator("dt:text-is('Target incarnation') + dd")).to_have_text(
                    ancestry["deployment"]["incarnation"])
                expect(detail).to_contain_text("Backup validation and artifact availability are not established")
                expect(detail.get_by_text("Inactive copy incarnation", exact=True)).to_have_count(0)
                if ancestry["root"]["task"] == "consumer":
                    expect(detail.locator("h3:text-is('Attempts') + ul > li")).to_have_text([
                        f"{node['attempt']}: accepted success (task {node['task']})" for node in ancestry["nodes"]
                    ])
                    expect(detail).not_to_contain_text("a_left")
            if "receipt_origin" in ancestry:
                expect(detail.locator("dt:text-is('Inactive copy incarnation') + dd")).to_have_text(
                    ancestry["deployment"]["incarnation"])
                expect(detail.locator("dt:text-is('Original receipt incarnation') + dd")).to_have_text(
                    ancestry["receipt_origin"]["incarnation"])
            inputs = detail.locator("h3:text-is('Supplied inputs') + ul > li")
            expect(inputs).to_have_text(list(edge_labels))
            parent = ancestry.get("parent")
            groups = {"Accepted DATA receipts": ancestry["nodes"]}
            if parent:
                if ancestry.get("inactive_linked"):
                    expect(detail.locator("dt:text-is('Target state at export') + dd")).to_have_text("Inactive")
                    expect(detail).to_contain_text("Backup validation and artifact availability are not established")
                    expect(detail.get_by_text("Inactive copy incarnation", exact=True)).to_have_count(0)
                for label, identity in (
                    ("Target incarnation", ancestry["deployment"]["incarnation"]),
                    ("Native revision", ancestry["root"]["revision"]),
                    ("Retained parent incarnation", parent["deployment"]["incarnation"]),
                    ("Retained parent revision", parent["revision"]),
                ):
                    expect(detail.locator(f"dt:text-is('{label}') + dd")).to_have_text(identity)
                target, = ancestry["nodes"]
                expect(detail.locator("h3:text-is('Attempts') + ul > li")).to_have_text(
                    [f"{target['attempt']}: accepted success (task {target['task']})"])
                groups = {
                    "Accepted target result": ancestry["nodes"],
                    "Retained parent producer receipt": parent["nodes"],
                    "Original failed attempt (input_read)": [parent["original_failure"]],
                }
            for heading, nodes in groups.items():
                expect(detail.get_by_role("heading", name=heading)).to_be_visible()
                section_list = detail.locator(f"h3:text-is('{heading}') + ul")
                expect(section_list.locator("summary")).to_have_count(len(nodes))
                for node in nodes:
                    task = node.get("invocation", node)["task"]
                    section = section_list.locator("details").filter(has=page.get_by_text(task, exact=True))
                    section.locator("summary").click()
                    expect(section).to_contain_text(node["attempt"])
                    expect(section).to_contain_text(node["commit"])
                    expect(section).to_contain_text(node["outcome"])
                    if revision := node.get("placement_revision"):
                        expect(section.locator("dt:text-is('Historical placement revision') + dd")).to_have_text(revision)
                        expect(detail).to_contain_text("They do not establish current worker liveness or permission to replay.")
                    if "control_only" in node:
                        expect(section.locator("dt:has-text('Control-only predecessors') + dd")).to_have_text(
                            ", ".join(node["control_only"]) or "None")
            expect(detail.locator("summary")).to_have_count(sum(map(len, groups.values())))
            expect(detail.get_by_role("button")).to_have_count(0)
            allowed = {url + name for name in ("", HEAD, "catalog.js", "source.js", "catalog.css", *pages)}
            assert requests.count(("GET", url + HEAD)) == 1
            assert set(target for _, target in requests) == allowed
            assert all(method == "GET" for method, _ in requests)
