"""Check stock publisher output and read it with native SQLite and CAS gone."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from browser_test import UNAVAILABLE, server
from playwright.sync_api import expect, sync_playwright

FIXTURE = "commands::catalog::exact_consumption::browser_fixture::exact_consumption_static_browser_fixture"
CROSS_RUN_FIXTURE = "commands::catalog::exact_consumption::browser_fixture::exact_cross_run_consumption_static_browser_fixture"
POINT = "Exact consumption evidence"
FRONTEND = {"index.html", "catalog.js", "source.js", "catalog.css"}


def catalog_member(directory, root, reference, kind, page_type):
    path = reference["path"]
    data = (directory / path).read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    assert path == f"generations/{root['generation']}/pages/{digest}.json"
    assert len(data) == reference["size"] and digest == reference["sha256"]
    page = json.loads(data)
    assert page["generation"] == root["generation"] and page["format"] == root["format"]
    assert page["kind"] == kind and page["type"] == page_type
    return page["data"]


def checked_asset(directory, root):
    [shard] = root["indexes"]["asset"]
    [row] = catalog_member(directory, root, shard["ref"], "asset", "index")
    detail = catalog_member(directory, root, row["detail"], "asset", "detail")
    assert row["id"] == shard["first"] == shard["last"] == detail["id"]
    return detail, [shard["ref"]["path"], row["detail"]["path"]]


def read_generation(directory, *, publisher_lock, archived=False, sealed=None, sibling=None):
    root_path = f"generations/{sealed}/root.json" if sealed else "catalog-v1.json"
    root_bytes = (directory / root_path).read_bytes()
    root = json.loads(root_bytes)
    generation = root["generation"]
    assert root_bytes == (directory / "generations" / generation / "root.json").read_bytes()
    assert root["mode"] == "export"
    assert root["observation"] is None and bool(root["archives"]) == archived
    assert root["indexes"]["observed"] == []
    assert [root["coverage"][key] for key in ("native", "archive", "observed")] == [
        "partial", "partial" if archived else "unknown", "unknown",
    ]

    [shard] = root["indexes"]["run"]
    [run] = catalog_member(directory, root, shard["ref"], "run", "index")
    detail = catalog_member(directory, root, run["detail"], "run", "detail")
    assert shard["first"] == shard["last"] == run["id"] == detail["id"]
    assert detail["source_url"] is None and detail["lineage"] is None
    paths = [shard["ref"]["path"], run["detail"]["path"]]
    expected = FRONTEND | {"catalog-v1.json", f"generations/{generation}/root.json", *paths}
    if detail.get("capture_window", {}).get("bound_check"):
        _, asset_paths = checked_asset(directory, root)
        expected.update(asset_paths)
    else:
        assert root["indexes"]["asset"] == []
    if archived:
        [reference] = root["archives"]
        path = reference["path"]
        assert path == f"generations/{generation}/manifests/{reference['sha256']}.json"
        data = (directory / path).read_bytes()
        assert len(data) == reference["size"] and hashlib.sha256(data).hexdigest() == reference["sha256"]
        manifest = json.loads(data)
        assert manifest["namespace"] == root["native"]["workspace"]
        assert manifest["member_ids"] == [detail["consumption_evidence"]["retained_confirmation"]["commit"]]
        expected.add(path)
    if publisher_lock:
        expected.add(".rustflow-history.lock")
        assert (directory / ".rustflow-history.lock").stat().st_size == 0
    files = list(directory.rglob("*"))
    assert not any(path.is_symlink() for path in files)
    sibling_path = directory / "generations" / sibling if sibling else None
    assert {
        path.relative_to(directory).as_posix() for path in files
        if path.is_file() and (not sibling_path or not path.is_relative_to(sibling_path))
    } == expected
    return root, detail, paths


def check_generation(directory, pins, case):
    root, detail, paths = read_generation(directory, publisher_lock=True)
    joined = pins["joined"] if case in ("joined", "cross-run") else None
    assert detail["id"] == (joined["run"] if joined else pins["run"])

    original, sibling, accepted = pins["receipts"]
    different = case == "sibling"
    consumer_receipt = (
        dict(commit=accepted[2], outcome_digest=accepted[3]) if case in ("confirmed", "joined", "cross-run") else None
    )
    point = dict(
        format="rustflow.catalog-consumption-evidence/1",
        source=pins["source"], source_revision_cut=pins["cut"], scope_digest=pins["scope_digest"],
        input_selection_digest=pins["sibling_selection_digest" if different else "selection_digest"],
        producer_commit=(sibling if different else original)[2],
        materialization=pins["sibling" if different else "original"],
        binding=pins["binding"], coordinate=pins["coordinate"], consumer_invocation=pins["consumer"],
        operation=pins["operation"], retained_confirmation=consumer_receipt,
    )
    assert detail["consumption_evidence"] == point
    receipts = [accepted] if joined else [original, sibling]
    if joined:
        window = detail["capture_window"]
        assert window["source_revision_cut"] == joined["window_cut"]
        assert window["completed_empty"]["commit"] == joined["empty_commit"]
        assert window["completed_empty"]["source_schema"] == joined["empty_schema"]
        assert window["completed_empty"]["landing_materialization"] is None
        assert window["original"]["batch"]["materializations"] == [pins["original"]]
        [pending] = window["pending"]["batches"]
        assert pending["materializations"] == [joined["held_input"]]
        assert window["pending"]["scope"]["digest"] == point["scope_digest"]
        if case == "cross-run":
            cross = detail["cross_run_delivery"]
            held = cross["held"]
            assert "invocation_evidence" not in detail
            assert cross == {
                "format": "rustflow.catalog-cross-run-delivery-evidence/1",
                **{k: joined[k] for k in ("producer_run", "empty_run", "held_producer_run", "held_producer_commit")},
                "held": held,
            }
            assert pending["commit"] == joined["held_producer_commit"]
            assert held["invocation"]["run"] != detail["id"]
        else:
            [held] = detail["invocation_evidence"]["points"]
        assert held["invocation"] == joined["held_invocation"]
        assert held["accepted"] is None
        assert held["recovery_hold"]["attempt"] == joined["held_attempt"]
        assert held["recovery_hold"]["reservation_generation"] == joined["hold_generation"]
    selection = ["rustflow.sqlite-accepted-catalog/1", pins["deployment"], detail, receipts, [], []]
    encoded = json.dumps(selection, sort_keys=True, separators=(",", ":")).encode()
    assert root["native"] == dict(
        workspace=pins["deployment"]["namespace"], incarnation=pins["deployment"]["incarnation"],
        read_cut=hashlib.sha256(encoded).hexdigest(), cut_kind="selected-native-sha256",
    )
    return root, point, paths


def browse(browser, url, run, root, point, paths, *,
           mixed=False, credential_probe=True, joined=None, cross_run=False, ordered_pass=None,
           after_open=None, recency=None):
    page = browser.new_page()
    if recency:
        # The selected cut is expired even when the browser reads a moment
        # that would have been fresh on the same policy.
        page.add_init_script(f"Date.now = () => {int(recency['accepted_ms'])};")
    reads = []
    asset, asset_paths = (joined or {}).get("checked_asset", (None, []))
    asset_ranges = root["indexes"]["asset"]
    if asset_ranges:
        [asset_index] = asset_ranges
        # The explorer starts by browsing Assets before the explicit run lookup.
        paths = [asset_index["ref"]["path"], *paths]
    if asset and not mixed:
        paths = [*paths, *asset_paths]
    manifests = [ref["path"] for ref in root["archives"]]
    allowed = {url + path for path in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *paths, *manifests)}

    def allow_get(route):
        request = route.request
        reads.append((request.method, request.url, request.all_headers()))
        if request.method == "GET" and request.url in allowed:
            route.continue_()
        else:
            route.abort()

    page.route("**/*", allow_get)
    # A same-origin cookie is available to page navigation; catalog JSON
    # fetches must still omit it. This is a dummy value, not an actual secret.
    if credential_probe:
        page.context.add_cookies([dict(name="catalog-test", value="dummy", url=url)])
    try:
        page.goto(url)
        expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
        if asset_ranges:
            expect(page.locator("#status")).to_have_text("Page 1 of 1")
        if after_open:
            after_open()
        page.get_by_label("Collection").select_option("run")
        page.get_by_label("Exact ID").fill(run)
        page.get_by_role("button", name="Find").click()
        page.get_by_role("button", name=f"{run} — {run}", exact=True).click()
        evidence = page.get_by_role("region", name=POINT)
        if mixed:
            expect(page.locator("#status")).to_have_text(UNAVAILABLE)
            expect(evidence).to_have_count(0)
            expect(page.get_by_role("region", name="Owner-required PASS")).to_have_count(0)
            expect(page.get_by_role("region", name="Supplied asset-version lineage")).to_have_count(0)
        else:
            expect(page.locator("#status")).to_have_text(f'Showing run {run} in generation {root["generation"]}.')
            capture_recency = page.get_by_role("region", name="Native materialization recency")
            if recency:
                for label, key in (
                    ("Status at recorded cut", "status"), ("Clock cut (Unix ms)", "at_ms"),
                    ("Accepted (Unix ms)", "accepted_ms"), ("Maximum age (ms)", "max_age_ms"),
                    ("Fresh until (Unix ms, exclusive)", "fresh_until_ms"),
                    ("Capture commit", "commit"), ("Materialization", "materialization"),
                ):
                    expect(capture_recency.locator(f"dt:text-is('{label}') + dd")).to_have_text(recency[key])
                expect(capture_recency.get_by_role("button")).to_have_count(0)
                expect(capture_recency.get_by_role("link")).to_have_count(0)
                expect(page.get_by_role("region", name="Exact source capture window")).to_contain_text("Completed-empty")
            else:
                expect(capture_recency).to_have_count(0)
            expect(evidence.get_by_role("button")).to_have_count(0)
            expect(evidence).to_contain_text("Retained native evidence only; independent destination finality was not checked.")

            def field(label):
                return evidence.locator(f"dt:text-is('{label}') + dd")

            for label, key in (
                ("Capture source", "source"), ("Source revision cut", "source_revision_cut"),
                ("Consumption scope digest", "scope_digest"), ("Exact input selection digest", "input_selection_digest"),
                ("Producer commit", "producer_commit"), ("Input materialization", "materialization"),
                ("Asset binding", "binding"), ("Asset coordinate", "coordinate"), ("Selected operation", "operation"),
            ):
                expect(field(label)).to_have_text(point[key])
            consumer = point["consumer_invocation"]
            expect(field("Selected consumer invocation")).to_have_text(
                f'{consumer["run"]} / {consumer["revision"]} / {consumer["task"]}',
            )
            receipt = point["retained_confirmation"]
            expect(field("Native consumption")).to_have_text("Confirmed" if receipt else "Unknown")
            if receipt:
                expect(field("Accepted consumer commit")).to_have_text(receipt["commit"])
                expect(field("Accepted outcome digest")).to_have_text(receipt["outcome_digest"])
            else:
                expect(field("Accepted consumer commit")).to_have_count(0)
                expect(field("Accepted outcome digest")).to_have_count(0)
                expect(evidence).to_contain_text("This does not prove non-consumption or permission to retry.")
            if ordered_pass:
                region = page.get_by_role("region", name="Owner-required PASS")
                check = ordered_pass["check"]
                for label, value in (
                    ("Verdict", "PASS"),
                    ("Gate role", "Required for the original ordered admission"),
                    ("Checked producer commit", point["producer_commit"]),
                    ("Checked materialization", point["materialization"]),
                    ("Checked result", check["subject"]["result_id"]),
                    ("Accepted evaluation commit", check["evaluation_commit"]),
                    ("Original sensor evaluation", ordered_pass["admission"]["evaluation"]),
                    ("Original admission request", point["operation"]),
                    ("Sensor admission revision", str(ordered_pass["admission"]["revision"])),
                    ("Completed-empty evidence", "Not selected"),
                    ("Pending delivery evidence", "Not selected"),
                    ("Independent destination observation", "Not observed"),
                ):
                    expect(region.locator(f"dt:text-is('{label}') + dd")).to_have_text(value)
                expect(region.get_by_role("button")).to_have_count(0)
                expect(region.get_by_role("link")).to_have_count(0)
                expect(page.get_by_role("region", name="Exact cross-run delivery")).to_have_count(0)
            if joined:
                capture = page.get_by_role("region", name="Exact source capture window")
                for shown in ("Completed-empty", joined["empty_schema"], joined["held_input"]):
                    expect(capture).to_contain_text(shown)
                hold = page.locator("details").filter(has_text="Hold: scoped recovery hold")
                hold.locator("summary").click()
                expect(hold).to_contain_text(joined["held_attempt"])
                expect(hold).to_contain_text("No accepted receipt visible at capture.")
                if cross_run:
                    cross = page.get_by_role("region", name="Exact cross-run delivery")
                    for key in ("producer_run", "empty_run", "held_producer_run", "held_producer_commit"):
                        expect(cross).to_contain_text(joined[key])
                    expect(hold).to_contain_text(joined["held_invocation"]["run"])
                check_region = page.get_by_role("region", name="Accepted check bound to this scope")
                if bound := joined.get("bound_check"):
                    for shown in (bound["verdict"], bound["subject_commit"], bound["evaluation_commit"],
                                  bound["subject"]["materialization_id"], bound["subject"]["result_id"],
                                  bound["contract"], bound["outcome_digest"], bound["report_digest"],
                                  bound["scope_check_pin"], "Different from the confirmed input"):
                        expect(check_region).to_contain_text(shown)
                    expect(check_region).to_contain_text("The delivery has separate authorization and receipt evidence.")
                    expect(check_region.get_by_role("button")).to_have_count(0)
                    expect(check_region.get_by_role("link")).to_have_count(0)
                else:
                    expect(check_region).to_have_count(0)
                if lineage := joined.get("lineage"):
                    region = page.get_by_role("region", name="Verified source-to-landing lineage")
                    target = lineage["target"]
                    for label, value in (
                        ("Source snapshot digest", lineage["source"]["snapshot_digest"]),
                        ("Observed source schema", lineage["source"]["schema"]),
                        ("Source columns", "seq: uint64; order: string; quantity: uint32"),
                        ("Accepted landing materialization", lineage["landing"]["materialization"]),
                        ("Verified landing content digest", lineage["landing"]["artifact_digest"]),
                        ("Observed landing schema", lineage["landing"]["schema"]),
                        ("Landing JSON fields", "order: string; quantity: integer; seq: integer"),
                        ("Producer Definition", lineage["producer"]["definition"]),
                        ("Confirmed consumer Definition", lineage["consumer"]["definition"]),
                        ("Confirmation commit", receipt["commit"]),
                        ("Target version", target["version"] or "Unknown"),
                        ("Target schema", target["schema"] or "Unknown"),
                        ("Declared target transform", "initial-load (reported JobEvent)"
                         if target["declared_transform"] else "Unknown"),
                    ):
                        expect(region.locator(f"dt:text-is('{label}') + dd")).to_have_text(value)
                    observed = target["observation"]
                    if observed:
                        expect(region.locator("dt:text-is('Observed target identity') + dd")).to_have_text(observed["identity"])
                        expect(region.locator("dt:text-is('Destination receipt digest') + dd")).to_have_text(observed["receipt_digest"])
                    if target["declared_transform"]:
                        expect(region.locator("dt:text-is('Reported field mapping') + dd")).to_have_text(
                            "order, quantity, seq → body"
                        )
                        expect(region.locator("dt:text-is('Declaration digest') + dd")).to_have_text(
                            target["observation"]["declaration_digest"]
                        )
                    expect(region).not_to_contain_text(joined["held_input"])
                    edge = page.get_by_role("region", name="Supplied asset-version lineage")
                    if observed and observed["changed_rows"] == 1:
                        scope = joined["lineage_scope"]
                        for label, value in (
                            ("Workspace namespace", root["native"]["workspace"]),
                            ("Input asset binding", point["binding"]),
                            ("Input asset coordinate", point["coordinate"]),
                            ("Supplied input version", point["materialization"]),
                            ("Destination scope", f'{scope["target"]} / {scope["target_incarnation"]}'),
                            ("Observed output asset", observed["identity"]),
                            ("Observed output version", target["version"]),
                            ("Binding confirmation commit", receipt["commit"]),
                            ("Destination receipt digest", observed["receipt_digest"]),
                        ):
                            expect(edge.locator(f"dt:text-is('{label}') + dd")).to_have_text(value)
                        for unrelated in (joined["held_input"], *joined.get("unrelated", ())):
                            expect(edge).not_to_contain_text(unrelated)
                    else:
                        expect(edge).to_contain_text("Target output edge: Unknown")
                        expect(edge.locator("dd")).to_have_count(0)
                    expect(edge.get_by_role("button")).to_have_count(0)
                    expect(edge.get_by_role("link")).to_have_count(0)

        if asset and not mixed:
            [partition] = asset["partitions"]
            page.get_by_label("Collection").select_option("asset")
            page.get_by_label("Exact ID").fill(asset["id"])
            page.get_by_role("button", name="Find").click()
            page.get_by_role("button", name=f'{asset["id"]} — {asset["id"]}', exact=True).click()
            expect(page.locator("#status")).to_have_text(
                f'Showing asset {asset["id"]} in generation {root["generation"]}.'
            )
            expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
            heading = page.get_by_role("heading", name="Partitions, versions, schemas and checks")
            displayed = heading.locator("xpath=following-sibling::ul[1]")
            for value in (partition["key"], partition["version"], *partition["checks"]):
                expect(displayed).to_contain_text(value)
            expect(displayed.locator("dt:text-is('Source schema digest') + dd")).to_have_text(
                partition["source_schema"],
            )
            expect(displayed.locator("dt:text-is('Schema') + dd")).to_have_text("Unknown")
            expect(displayed).not_to_contain_text(point["materialization"])

        if manifests and not mixed:
            page.get_by_text("Accepted archive manifest references").click()
            for ref in root["archives"]:
                expect(page.locator("#manifests")).to_contain_text(ref["sha256"])
                body = page.evaluate("""async path => {
                    const response = await fetch(path, { credentials: "omit" });
                    if (!response.ok) throw new Error("Manifest GET failed");
                    return Array.from(new Uint8Array(await response.arrayBuffer()));
                }""", ref["path"])
                assert hashlib.sha256(bytes(body)).hexdigest() == ref["sha256"]
            assert [target for _, target, _ in reads if "/manifests/" in target] == [url + path for path in manifests]
        assert [target for _, target, _ in reads if "/pages/" in target] == [url + p for p in paths]
        assert sum(target == url + "catalog-v1.json" for _, target, _ in reads) == 1
        assert all(method == "GET" and target in allowed for method, target, _ in reads)
        if credential_probe:
            assert any(target == url and "catalog-test=dummy" in headers.get("cookie", "")
                       for _, target, headers in reads)
        assert all("cookie" not in headers and "authorization" not in headers
                   for _, target, headers in reads if not credential_probe or target.endswith(".json"))
    finally:
        page.close()


def native_trigger_run(namespace, trigger, request):
    # Match flow_model::native_task::trigger_run_id: length-prefixed ASCII
    # keys, in namespace / trigger / request order.
    keys = [key.encode("ascii") for key in (namespace, trigger, request)]
    assert all(0 < len(key) <= 128 for key in keys)
    encoded = b"rustflow/native/trigger-run/v1\0" + b"".join(bytes([len(key)]) + key for key in keys)
    return "trigger-run-v1:sha256:" + hashlib.sha256(encoded).hexdigest()


def ordered_sensor_request(scope, materialization):
    encoded = f"rustflow/consumption-application/v1\0{scope}\0{materialization}".encode("ascii")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def json_digest(value):
    return "sha256:" + hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


def declaration_digest(event):
    canonical = json.dumps(event, sort_keys=True, separators=(",", ":")).encode()
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def orders_receipt_digest(lineage, point):
    target = lineage["target"]
    observed = target["observation"]
    subject = [
        lineage["consumer"]["definition"], point["operation"], point["input_selection_digest"],
        observed["changed_rows"], observed["identity"], target["schema"], target["version"],
    ]
    if "declaration_digest" in observed:
        return json_digest(["rustflow/orders-target-receipt/v2", subject, observed["declaration_digest"]])
    return json_digest(["rustflow/orders-target-receipt/v1", *subject])


def check_capture_lineage(detail, point):
    lineage = detail["capture_lineage"]
    assert lineage["format"] == "rustflow.catalog-orders-capture-lineage/1"
    window = detail["capture_window"]
    original = window["original"]["batch"]
    source = lineage["source"]
    landing = lineage["landing"]
    source_columns = [["seq", "uint64"], ["order", "string"], ["quantity", "uint32"]]
    landing_columns = [["order", "string"], ["quantity", "integer"], ["seq", "integer"]]

    def digest(value):
        return "sha256:" + hashlib.sha256(value).hexdigest()

    assert source["columns"] == source_columns
    assert source["commit"] == original["commit"] == point["producer_commit"]
    assert source["revision"] == original["revision"] == "1"
    assert source["window"] == original["window"] == json_digest([
        "fixture-order-snapshot-range-v1", window["source"], 0, 1, source["snapshot_digest"],
    ])
    assert source["schema"] == original["source_schema"] == json_digest(["fixture-order-columns-v1", source_columns])
    assert source["schema"] != window["completed_empty"]["source_schema"]
    assert landing == {
        "materialization": point["materialization"],
        "artifact_digest": digest(b'[{"seq":1,"order":"A-17","quantity":2}]'),
        "schema": json_digest(["json-row-shape-v1", landing_columns]),
        "columns": landing_columns,
    }
    assert len({source["snapshot_digest"], source["schema"], landing["artifact_digest"], landing["schema"]}) == 4
    assert lineage["producer"]["invocation"]["run"] == detail["cross_run_delivery"]["producer_run"]
    assert lineage["producer"]["definition"] == digest(b"rustflow/scheduled-orders-batch-reader/v1")
    assert lineage["consumer"]["invocation"] == point["consumer_invocation"]
    assert lineage["consumer"]["confirmation_commit"] == point["retained_confirmation"]["commit"]
    target = lineage["target"]
    ddl = b"CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT"
    assert target["schema"] == digest(ddl)
    assert target["version"] == json_digest([
        "rustflow/orders-target-row/v1", target["schema"], 1, landing["artifact_digest"],
    ])
    observed = target["observation"]
    assert observed["changed_rows"] == 1
    assert observed["receipt_digest"] == orders_receipt_digest(lineage, point)
    if transform := target["declared_transform"]:
        event = transform["event"]
        assert transform["confidence"] == "reported"
        assert event["job"] == {"namespace": "rustflow.orders-merge", "name": "initial-load"}
        fields = event["outputs"][0]["facets"]["columnLineage"]["fields"]["body"]["inputFields"]
        assert [source["field"] for source in fields] == ["order", "quantity", "seq"]
        assert "run" not in event and "eventType" not in event
        assert observed["declaration_digest"] == declaration_digest(event)
    assert len({target["schema"], target["version"], observed["receipt_digest"],
                observed["identity"], landing["artifact_digest"], landing["schema"]}) == 6
    return lineage


def browse_installed_inbox(directory, *, scheduled=False, sensor=False, checked=False, archived=False,
                           independent=None):
    # The native fixture independently checked the receipt and hold pins
    # before detaching just the sealed frontend generation.
    assert directory.name == "catalog" and set(directory.parent.iterdir()) == {directory}
    root, detail, paths = read_generation(directory, publisher_lock=False, archived=archived)
    window = detail["capture_window"]
    point = detail["consumption_evidence"]
    [pending] = window["pending"]["batches"]
    [held_input] = pending["materializations"]
    if scheduled:
        cross = detail["cross_run_delivery"]
        held = cross["held"]
        assert "invocation_evidence" not in detail
        producer_runs = ("producer_run", "empty_run", "held_producer_run")
        if sensor:
            namespace = root["native"]["workspace"]
            scope = window["pending"]["scope"]["digest"]
            assert point["scope_digest"] == scope
            original_request = ordered_sensor_request(scope, point["materialization"])
            assert point["operation"] == original_request
            trigger = "ordered-capture-sensor:sparse-orders"
            confirmed_run = native_trigger_run(namespace, trigger, original_request)
            held_run = native_trigger_run(namespace, trigger, ordered_sensor_request(scope, held_input))
            for key, day in zip(producer_runs, (1, 4, 3), strict=True):
                assert cross[key] == native_trigger_run(
                    namespace, f"sparse-orders-{day}", f"schedule-tick-v1:{day * 86_400}",
                )
        else:
            confirmed_run = f'load-{point["producer_commit"]}'
            held_run = f'load-{pending["commit"]}'
        assert detail["id"] == confirmed_run
        assert point["consumer_invocation"] == {
            "run": confirmed_run, "revision": "cut-3", "task": "merge",
        }
        assert held["invocation"] == {
            "run": held_run, "revision": "cut-3", "task": "merge",
        }
        assert cross["held_producer_commit"] == pending["commit"]
        assert len({confirmed_run, held_run, *(cross[key] for key in producer_runs)}) == 5
        assert window["source_revision_cut"] == "4" and point["source_revision_cut"] == "3"
    else:
        [held] = detail["invocation_evidence"]["points"]
        assert detail["id"] == "local-preview-inbox-v1"
        assert window["source_revision_cut"] == "5" and point["source_revision_cut"] == "4"
    assert window["completed_empty"]["landing_materialization"] is None
    assert point["retained_confirmation"] is not None and point["materialization"] != held_input
    assert held["accepted"] is None
    joined = {
        "empty_schema": window["completed_empty"]["source_schema"],
        "held_input": held_input,
        "held_attempt": held["recovery_hold"]["attempt"],
    }
    if scheduled:
        joined.update({key: cross[key] for key in (*producer_runs, "held_producer_commit")})
        joined["held_invocation"] = held["invocation"]
    if sensor:
        joined["lineage"] = check_capture_lineage(detail, point)
        joined["lineage_scope"] = window["pending"]["scope"]
    if independent:
        other_root, other_detail, _ = independent
        other_point = other_detail["consumption_evidence"]
        other_target = other_detail["capture_lineage"]["target"]
        joined["unrelated"] = (
            other_root["native"]["workspace"], other_point["materialization"], other_target["observation"]["identity"],
        )
    if checked:
        bound = window["bound_check"]
        assert bound["subject_commit"] == pending["commit"]
        assert bound["subject"]["materialization_id"] == held_input != point["materialization"]
        assert bound["scope_digest"] == point["scope_digest"] and bound["verdict"] == "FAIL"
        joined["bound_check"] = bound
        asset, asset_paths = checked_asset(directory, root)
        assert asset["id"] == point["binding"]
        [partition] = asset["partitions"]
        assert partition == {
            "key": point["coordinate"], "version": held_input, "schema": None,
            "source_schema": pending["source_schema"],
            "checks": [f'{bound["contract"]}: FAIL (evaluation {bound["evaluation_commit"]})'],
        }
        assert partition["source_schema"] != window["original"]["batch"]["source_schema"]
        joined["checked_asset"] = asset, asset_paths
    else:
        assert "bound_check" not in window
    with sync_playwright() as pw, server(directory.parent) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            browse(browser, url, detail["id"], root, point, paths, joined=joined, cross_run=scheduled)
            if sensor:
                def wrong_landing(run_detail):
                    run_detail["capture_lineage"]["landing"]["materialization"] = held_input

                def wrong_asset(run_detail):
                    run_detail["consumption_evidence"]["coordinate"] = "asset_coordinate:sha256:" + "0" * 64

                def wrong_target(run_detail):
                    lineage = run_detail["capture_lineage"]
                    target = lineage["target"]
                    observed = target["observation"]
                    # Same schema, alternate row bytes. Recompute the claimed
                    # receipt too; it still cannot match the native outcome.
                    correction = b'[{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]'
                    body = "sha256:" + hashlib.sha256(correction).hexdigest()
                    target["version"] = json_digest(["rustflow/orders-target-row/v1", target["schema"], 1, body])
                    observed["receipt_digest"] = orders_receipt_digest(lineage, point)

                def wrong_declaration(run_detail):
                    lineage = run_detail["capture_lineage"]
                    target = lineage["target"]
                    event = target["declared_transform"]["event"]
                    event["outputs"][0]["facets"]["columnLineage"]["fields"]["body"]["inputFields"].pop()
                    observed = target["observation"]
                    observed["declaration_digest"] = declaration_digest(event)
                    observed["receipt_digest"] = orders_receipt_digest(lineage, point)

                substitutions = [wrong_landing, wrong_asset, wrong_target]
                if independent:
                    def crossed_output(run_detail):
                        lineage = run_detail["capture_lineage"]
                        target = lineage["target"]
                        target["observation"]["identity"] = other_target["observation"]["identity"]
                        target["observation"]["receipt_digest"] = orders_receipt_digest(lineage, point)

                    substitutions.append(crossed_output)
                if joined["lineage"]["target"]["declared_transform"]:
                    substitutions.append(wrong_declaration)
                if checked:
                    def crossed_check_subject(run_detail):
                        check = run_detail["capture_window"]["bound_check"]
                        check["subject"]["materialization_id"] = point["materialization"]

                    def crossed_check_scope(run_detail):
                        check = run_detail["capture_window"]["bound_check"]
                        check["scope_digest"] = "sha256:" + "0" * 64

                    substitutions.extend((crossed_check_subject, crossed_check_scope))
                for substitute in substitutions:
                    with tempfile.TemporaryDirectory(prefix="rf-crossed-evidence-") as temp:
                        forged = Path(temp) / "catalog"
                        shutil.copytree(directory, forged)
                        bad_root, _, bad_paths = reseal_run_detail(forged, substitute, publisher_lock=False, archived=archived)
                        with server(forged.parent) as bad_url:
                            browse(browser, bad_url, detail["id"], bad_root, point, bad_paths, mixed=True)
                if independent:
                    # Withholding the observation must leave the output unknown.
                    unknown = dict(version=None, schema=None, declared_transform=None, observation=None)
                    with tempfile.TemporaryDirectory(prefix="rf-unknown-output-") as temp:
                        absent = Path(temp) / "catalog"
                        shutil.copytree(directory, absent)
                        absent_root, absent_detail, absent_paths = reseal_run_detail(
                            absent, lambda run: run["capture_lineage"].update(target=unknown),
                            publisher_lock=False,
                        )
                        with server(absent.parent) as absent_url:
                            browse(browser, absent_url, detail["id"], absent_root, point, absent_paths,
                                   joined=dict(joined, lineage=absent_detail["capture_lineage"]), cross_run=True)
        finally:
            browser.close()
    route = "Sensor-launched cross-run merge" if sensor else (
        "Scheduled cross-run merge" if scheduled else "Installed ordered inbox"
    )
    print(f"{route}: detached SQLite capture, confirmation and hold over GET-only HTTP.")


def browse_asset_edges(first, second):
    with tempfile.TemporaryDirectory(prefix="rf-asset-edge-browser-") as temp:
        catalogs = []
        for index, original in enumerate((first, second)):
            assert original.name == "catalog" and set(original.parent.iterdir()) == {original}
            directory = Path(temp) / str(index) / "catalog"
            shutil.copytree(original, directory)
            for name in FRONTEND:
                shutil.copyfile(Path(__file__).with_name(name), directory / name)
            catalogs.append((directory, read_generation(directory, publisher_lock=False)))
        (_, (left_root, left, _)), (_, (right_root, right, _)) = catalogs
        assert left_root["native"]["workspace"] != right_root["native"]["workspace"]
        left_target, right_target = (row["capture_lineage"]["target"] for row in (left, right))
        assert left_target["version"] == right_target["version"]
        assert left_target["observation"]["identity"] != right_target["observation"]["identity"]
        for (directory, _), (_, other) in (catalogs, catalogs[::-1]):
            browse_installed_inbox(directory, scheduled=True, sensor=True, independent=other)
    print("Installed asset-version edges: independent namespaces, equal output versions, and unknown output checked.")


def browse_ordered_pass(directory, *, generation="ordered-pass", revision=1):
    root, detail, paths = read_generation(directory, publisher_lock=False, archived=True)
    point = detail["consumption_evidence"]
    gate = detail["ordered_pass"]
    assert root["generation"] == generation and gate["admission"]["revision"] == revision
    assert point["retained_confirmation"] and gate["check"]["subject_commit"] == point["producer_commit"]
    assert gate["check"]["subject"]["materialization_id"] == point["materialization"]
    assert gate["admission"]["request"] == point["operation"]
    assert detail["id"] == native_trigger_run(root["native"]["workspace"], gate["trigger"], point["operation"])
    assert not {"capture_window", "cross_run_delivery", "capture_lineage"} & detail.keys()

    def cross_version(row):
        row["ordered_pass"]["check"]["subject_commit"] = point["retained_confirmation"]["commit"]

    def cross_admission(row):
        row["ordered_pass"]["admission"]["invocation"]["run"] = "different-run"

    def remove_gate_role(row):
        row["ordered_pass"]["role"] = "passive"

    with sync_playwright() as pw, server(directory.parent) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            browse(browser, url, detail["id"], root, point, paths, ordered_pass=gate)
            for mutate in (cross_version, cross_admission, remove_gate_role):
                with tempfile.TemporaryDirectory(prefix="rf-crossed-pass-") as temp:
                    forged = Path(temp) / "catalog"
                    shutil.copytree(directory, forged)
                    bad_root, _, bad_paths = reseal_run_detail(
                        forged, mutate, publisher_lock=False, archived=True,
                    )
                    with server(forged.parent) as bad_url:
                        browse(browser, bad_url, detail["id"], bad_root, point, bad_paths, mixed=True)
        finally:
            browser.close()
    print("Ordered owner PASS: exact native confirmation and gate over detached GET-only HTTP.")
    return root["native"], detail


def browse_ordered_correction(directory):
    expected = {"ordered-pass-a-first", "ordered-pass-b-first", "ordered-pass-first-rechecked"}
    names = {p.name for p in directory.iterdir()}
    corrections = {"ordered-pass-a-correction", "ordered-pass-b-correction"}
    assert names in (expected, expected | corrections)
    views = {
        name: browse_ordered_pass(directory / name / "catalog", generation=name,
                                 revision=2 if name in corrections else 1)
        for name in sorted(names)
    }
    assert views["ordered-pass-a-first"] == views["ordered-pass-first-rechecked"]
    first = [views[f"ordered-pass-{scope}-first"][1] for scope in "ab"]
    assert first[0]["ordered_pass"]["check"]["evaluation_commit"] == first[1]["ordered_pass"]["check"]["evaluation_commit"]
    if corrections <= names:
        later = [views[f"ordered-pass-{scope}-correction"][1] for scope in "ab"]
        for original, correction in zip(first, later, strict=True):
            a, b = (item["consumption_evidence"] for item in (original, correction))
            assert a["scope_digest"] == b["scope_digest"]
            assert a["producer_commit"] != b["producer_commit"]
            assert a["retained_confirmation"]["commit"] != b["retained_confirmation"]["commit"]
            assert original["ordered_pass"]["check"]["evaluation_commit"] != correction["ordered_pass"]["check"]["evaluation_commit"]
        assert later[0]["ordered_pass"]["check"]["evaluation_commit"] == later[1]["ordered_pass"]["check"]["evaluation_commit"]
    print("Stopped ordered correction: original cuts and exact accepted views verified")


def browse_capture_recency(directory):
    head_bytes = (directory / "catalog-v1.json").read_bytes()
    head_id = json.loads(head_bytes)["generation"]
    [old_id] = {path.name for path in (directory / "generations").iterdir()} - {head_id}
    old, old_detail, old_paths = read_generation(directory, publisher_lock=False, sealed=old_id, sibling=head_id)
    head, detail, paths = read_generation(directory, publisher_lock=False, sibling=old_id)
    window = detail["capture_window"]
    recency = window["capture_recency"]
    point = detail["consumption_evidence"]
    assert old_detail["capture_window"] == {k: v for k, v in window.items() if k != "capture_recency"}
    assert recency["materialization"] == point["materialization"]
    assert recency["commit"] == point["producer_commit"]
    assert recency["status"] == "stale" and recency["at_ms"] == recency["fresh_until_ms"]
    assert int(window["original"]["batch"]["revision"]) < int(window["source_revision_cut"])
    assert window["completed_empty"]["landing_materialization"] is None
    with tempfile.TemporaryDirectory(prefix="rf-stopped-recency-") as temp:
        catalog = Path(temp) / "catalog"
        shutil.copytree(directory, catalog)
        active = catalog / "catalog-v1.json"
        active.write_bytes((catalog / "generations" / old_id / "root.json").read_bytes())

        def switch():
            staged = catalog.parent / "new-root.json"
            staged.write_bytes(head_bytes)
            os.replace(staged, active)

        with sync_playwright() as pw, server(temp) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                browse(browser, url, old_detail["id"], old, point, old_paths, after_open=switch)
                browse(browser, url, detail["id"], head, point, paths, recency=recency)
            finally:
                browser.close()
    print("GET-only capture recency at the recorded cut and sealed predecessor: PASS")


def main():
    if len(sys.argv) == 4 and sys.argv[1] == "--published-asset-edges":
        browse_asset_edges(*(Path(arg).resolve(strict=True) for arg in sys.argv[2:]))
        return
    if len(sys.argv) == 3 and sys.argv[1] == "--published-capture-recency":
        browse_capture_recency(Path(sys.argv[2]).resolve(strict=True))
        return
    if len(sys.argv) == 3 and sys.argv[1] == "--published-exact-pass":
        browse_ordered_pass(Path(sys.argv[2]).resolve(strict=True))
        return
    if len(sys.argv) == 3 and sys.argv[1] == "--published-ordered-correction":
        browse_ordered_correction(Path(sys.argv[2]).resolve(strict=True))
        return
    if len(sys.argv) == 3 and sys.argv[1] in {
        "--published-inbox", "--published-scheduled-merge", "--published-scheduled-sensor-merge",
        "--published-checked-ordered", "--published-checked-ordered-archive",
    }:
        route = sys.argv[1]
        checked = route.startswith("--published-checked-ordered")
        browse_installed_inbox(
            Path(sys.argv[2]).resolve(strict=True),
            scheduled=route != "--published-inbox",
            sensor=checked or route == "--published-scheduled-sensor-merge",
            checked=checked,
            archived=route == "--published-checked-ordered-archive",
        )
        return
    flow = Path(sys.argv[1]).resolve(strict=True)
    helper = Path(sys.argv[2]).resolve(strict=True)
    cross_run = sys.argv[3:] == ["--cross-run"]
    with tempfile.TemporaryDirectory(prefix="rf-static-consumption-") as temp:
        work = Path(temp)
        output = subprocess.check_output(
            [helper, "--exact", "--ignored", "--nocapture", CROSS_RUN_FIXTURE if cross_run else FIXTURE],
            env=dict(os.environ, CATALOG_TEST_CONSUMPTION_ROOT=str(work), CATALOG_TEST_FLOW=str(flow)),
            text=True, timeout=30,
        )
        pins = json.loads(output.split("CATALOG_CONSUMPTION_PINS ", 1)[1].splitlines()[0])
        # The helper exited after removing the SQLite source, CAS and inbox;
        # no RustFlow process or source files are needed by the HTTP view.
        assert not (work / "source").exists()
        assert list((work / "refused").iterdir()) == []
        host = work / "http"
        if cross_run:
            browse_cross_run(host / "joined" / "catalog", pins)
            return
        exports = {
            case: check_generation(host / case / "catalog", pins, case)
            for case in ("before", "confirmed", "sibling", "joined")
        }
        assert pins["original"] != pins["sibling"]
        assert pins["selection_digest"] != pins["sibling_selection_digest"]
        assert len({root["native"]["read_cut"] for root, _, _ in exports.values()}) == len(exports)
        assert len({root["generation"] for root, _, _ in exports.values()}) == len(exports)
        # Try to serve genuine confirmed bytes at the before-view's pinned
        # path. That page must fail verification, not display either result.
        mixed = host / "mixed" / "catalog"
        shutil.copytree(host / "before" / "catalog", mixed)
        shutil.copyfile(
            host / "confirmed" / "catalog" / exports["confirmed"][2][-1], mixed / exports["before"][2][-1],
        )
        with sync_playwright() as pw, server(host) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                base = url.removesuffix("catalog/")
                for case, (root, point, paths) in exports.items():
                    joined = pins["joined"] if case == "joined" else None
                    browse(browser, f"{base}{case}/catalog/", joined["run"] if joined else pins["run"],
                           root, point, paths, joined=joined)
                browse(browser, f"{base}mixed/catalog/", pins["run"], *exports["before"], mixed=True)
            finally:
                browser.close()
    print("SQLite static consumption: joined capture/confirmation/hold and standalone controls over stopped"
          " GET-only HTTP; sealed cut digests verified and bad selections left publication unchanged.")


def reseal_run_detail(directory, mutate, *, publisher_lock=True, archived=False):
    root_file = directory / "catalog-v1.json"
    root = json.loads(root_file.read_bytes())

    def rewrite(reference, change):
        previous = directory / reference["path"]
        page = json.loads(previous.read_bytes())
        change(page["data"])
        encoded = json.dumps(page, separators=(",", ":")).encode()
        digest = hashlib.sha256(encoded).hexdigest()
        path = previous.with_name(f"{digest}.json")
        path.write_bytes(encoded)
        previous.unlink()
        reference.update(path=path.relative_to(directory).as_posix(), size=len(encoded), sha256=digest)

    rewrite(root["indexes"]["run"][0]["ref"], lambda rows: rewrite(rows[0]["detail"], mutate))
    encoded = json.dumps(root, separators=(",", ":")).encode()
    root_file.write_bytes(encoded)
    (directory / "generations" / root["generation"] / "root.json").write_bytes(encoded)
    return read_generation(directory, publisher_lock=publisher_lock, archived=archived)


def browse_cross_run(directory, pins):
    root, point, paths = check_generation(directory, pins, "cross-run")
    joined = pins["joined"]
    host = directory.parent.parent

    def general_invocation(detail):
        held = detail.pop("cross_run_delivery")["held"]
        detail["invocation_evidence"] = {"format": "rustflow.catalog-invocation-evidence/1", "points": [held]}

    def wrong_confirmation(detail):
        detail["consumption_evidence"]["consumer_invocation"]["run"] = joined["held_invocation"]["run"]

    refused = {}
    for case, mutate in (("general-invocation", general_invocation), ("wrong-confirmation", wrong_confirmation)):
        forged = host / case / "catalog"
        shutil.copytree(directory, forged)
        bad_root, _, bad_paths = reseal_run_detail(forged, mutate)
        refused[case] = (bad_root, bad_paths)

    with sync_playwright() as pw, server(host) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            base = url.removesuffix("catalog/")
            browse(browser, f"{base}joined/catalog/", joined["run"], root, point, paths, joined=joined, cross_run=True)
            for case, (bad_root, bad_paths) in refused.items():
                browse(browser, f"{base}{case}/catalog/", joined["run"], bad_root, point, bad_paths, mixed=True)
        finally:
            browser.close()
    print("SQLite cross-run delivery: GET-only browsing after source removal; sealed cross-run controls refused.")


if __name__ == "__main__":
    main()
