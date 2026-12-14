"""Browse stopped sealed JSON receipt and inbox projections by static GET."""

import argparse
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

from browser_test import UNAVAILABLE, server
from fixture import publish_root, write_member
from playwright.sync_api import expect, sync_playwright


FRONTEND = ("index.html", "catalog.js", "source.js", "catalog.css")


def detach(source, destination):
    root_bytes = (source / "catalog-v1.json").read_bytes()
    root = json.loads(root_bytes)
    generation = root["generation"]
    root_path = f"generations/{generation}/root.json"
    assert root_bytes == (source / root_path).read_bytes()

    def member(ref, kind):
        content = (source / ref["path"]).read_bytes()
        digest = hashlib.sha256(content).hexdigest()
        assert len(content) == ref["size"] and digest == ref["sha256"]
        assert ref["path"] == f"generations/{generation}/pages/{digest}.json"
        page = json.loads(content)
        assert page["generation"] == generation and page["type"] == kind and page["kind"] == "run"
        return page["data"]

    assert root["indexes"]["asset"] == [] and root["indexes"]["observed"] == []
    [index] = root["indexes"]["run"]
    [row] = member(index["ref"], "index")
    detail = member(row["detail"], "detail")
    assert row["id"] == detail["id"]
    pages = [index["ref"]["path"], row["detail"]["path"]]
    for name in [*FRONTEND, "catalog-v1.json", root_path, *pages]:
        path = destination / name
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / name, path)
    return root, row, detail, pages


def visit(browser, url, root, row, pages, *, invalid=False):
    page = browser.new_page()
    page.context.add_cookies([dict(name="catalog-test", value="dummy", url=url)])
    allowed = {url + name for name in ("", "catalog-v1.json", *FRONTEND[1:], *pages)}
    requests = []

    def only_get(route):
        request = route.request
        requests.append((request.method, request.url, request.all_headers()))
        if request.method == "GET" and request.url in allowed:
            route.continue_()
        else:
            route.abort()

    page.route("**/*", only_get)
    page.goto(url)
    expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
    page.get_by_label("Collection").select_option("run")
    page.get_by_label("Exact ID").fill(row["id"])
    page.get_by_role("button", name="Find", exact=True).click()
    page.get_by_role("button", name=f'{row["label"]} — {row["id"]}', exact=True).click()
    status = UNAVAILABLE if invalid else f'Showing run {row["id"]} in generation {root["generation"]}.'
    expect(page.locator("#status")).to_have_text(status)
    assert all(method == "GET" and target in allowed for method, target, _ in requests)
    assert [target for _, target, _ in requests if "/pages/" in target] == [url + name for name in pages]
    assert sum(target == url + "catalog-v1.json" for _, target, _ in requests) == 1
    assert all(not {"cookie", "authorization"} & headers.keys()
               for _, target, headers in requests if target.endswith(".json"))
    return page


def field(view, label, value):
    expect(view.locator(f"dt:text-is('{label}') + dd")).to_have_text(value)


def check_joined(page, detail, pins, occurrences):
    capture = page.get_by_role("region", name="Exact source capture window", exact=True)
    confirmation = page.get_by_role("region", name="Exact consumption evidence", exact=True)
    window = detail["capture_window"]
    first = pins["batch"]
    empty = pins["empty"]
    pending = pins["ordered_pending"]
    [materialization] = first["materializations"]
    original = window["original"]["batch"]
    assert original["commit"] == first["commit"] and original["window"] == first["window"]
    assert original["source_schema"] == first["schema"] and original["materializations"] == [materialization]
    assert window["original"]["outcome_digest"] == first["receipt"]["completion"]["outcome"]
    assert window["completed_empty"]["outcome_digest"] == empty["receipt"]["completion"]["outcome"]
    assert window["completed_empty"]["landing_materialization"] is None
    assert pins["independent_pending"]["batches"] == []
    assert pending["scope"] != pins["independent_pending"]["scope"]
    field(capture, "Capture source", first["source"])
    field(capture, "Source revision cut", "2")
    field(capture, "Empty commit", empty["commit"])
    field(capture, "Empty window", empty["window"])
    field(capture, "Landing materialization", "None — completed-empty")
    field(capture, "Pending scope digest", pending["scope"])
    field(capture, "Pending selection digest", pending["digest"])
    backlog = capture.locator("h3:text-is('Pending batches in application order') + ul")
    field(backlog, "Batch commit", first["commit"])
    field(backlog, "Batch window", first["window"])
    field(backlog, "Batch source schema", first["schema"])
    field(backlog, "Materializations", materialization)
    field(confirmation, "Consumption scope digest", pins["independent_pending"]["scope"])
    field(confirmation, "Native consumption", "Confirmed")
    field(confirmation, "Input materialization", materialization)
    field(confirmation, "Accepted consumer commit", pins["confirmation"]["completion"]["commit"])
    expect(confirmation).to_contain_text("independent destination finality was not checked")
    for row, role, title in (
        ("original", "batch", "Original batch schedule occurrence"),
        ("completed_empty", "empty", "Completed-empty schedule occurrence"),
    ):
        region = capture.get_by_role("region", name=title, exact=True)
        occurrence = occurrences[role]
        if occurrence is None:
            assert "occurrence" not in detail["capture_window"][row]
            expect(region).to_have_count(0)
            continue
        assert detail["capture_window"][row]["occurrence"] == {
            "format": "rustflow.catalog-sealed-json-occurrence/1", **occurrence,
        }
        for label, key in (
            ("Trigger", "trigger"), ("Evaluation", "evaluation"), ("Request", "request"),
            ("Due UTC (Unix seconds)", "due_utc"), ("Observed UTC (Unix seconds)", "observed_utc"),
            ("Schedule pin", "schedule_pin"), ("Target cut", "target_cut"), ("Admission pin", "admission_pin"),
        ):
            field(region, label, occurrence[key])
        expect(region.get_by_role("button")).to_have_count(0)
        expect(region.get_by_role("link")).to_have_count(0)
        expect(region).to_contain_text("does not grant permission to execute or replay")


def rejects_resealed(browser, base, static, name, root, row, detail):
    good = static / name
    head = (good / "catalog-v1.json").read_bytes()
    original = detail["capture_window"]["original"]["occurrence"]
    empty = detail["capture_window"]["completed_empty"]["occurrence"]
    variants = {
        "crossed-occurrence": empty,
        "wrong-evaluation": {**original, "evaluation": empty["evaluation"]},
        "wrong-admission": {**original, "admission_pin": empty["admission_pin"]},
        "wrong-request": {**original, "request": empty["request"]},
        "wrong-target-cut": {**original, "target_cut": empty["target_cut"]},
        "wrong-observed-cut": {**original, "observed_utc": empty["observed_utc"]},
    }
    for variant, occurrence in variants.items():
        destination = static / variant
        shutil.copytree(good, destination)
        changed_root, changed_row, changed_detail = map(deepcopy, (root, row, detail))
        changed_detail["capture_window"]["original"]["occurrence"] = occurrence
        generation = root["generation"]

        def seal(kind, data):
            return write_member(destination, generation, "pages", dict(
                format=root["format"], generation=generation, type=kind, kind="run", data=data,
            ))

        changed_row["detail"] = seal("detail", changed_detail)
        index = seal("index", [changed_row])
        changed_root["indexes"]["run"][0]["ref"] = index
        publish_root(destination, changed_root)
        shutil.copyfile(destination / "catalog-v1.json", destination / "generations" / generation / "root.json")
        page = visit(browser, base + variant + "/", changed_root, changed_row,
                     [index["path"], changed_row["detail"]["path"]], invalid=True)
        expect(page.get_by_role("region", name="Exact source capture window")).to_have_count(0)
        page.close()
    assert (good / "catalog-v1.json").read_bytes() == head


def main(fixture):
    with tempfile.TemporaryDirectory(prefix="rf-sealed-json-browser-") as directory:
        static = Path(directory)
        with server(directory) as base, sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            for mode in ("manual", "scheduled"):
                source = fixture / mode
                pins = json.loads((source / "pins.json").read_bytes())
                occurrences = json.loads((source / "expected-occurrences.json").read_bytes())
                for role in ("installed-batch", "installed-empty", "installed-confirmation", "published"):
                    name = f"{mode}-{role}"
                    root, row, detail, pages = detach(source / role, static / name)
                    page = visit(browser, base.removesuffix("catalog/") + name + "/", root, row, pages)
                    if role == "published":
                        check_joined(page, detail, pins, occurrences)
                        if mode == "scheduled":
                            rejects_resealed(browser, base.removesuffix("catalog/"), static, name, root, row, detail)
                    else:
                        expected = pins[role.removeprefix("installed-")]
                        receipt = expected.get("receipt", expected)["completion"]
                        [point] = detail["invocation_evidence"]["points"]
                        assert point["invocation"] == receipt["fence"]["invocation"]
                        page.get_by_text("Receipt: accepted succeeded", exact=False).click()
                        field(page, "Commit", receipt["commit"])
                        field(page, "Receipt attempt", receipt["fence"]["attempt"])
                        assert "capture_window" not in detail and "consumption_evidence" not in detail
                    page.close()
            browser.close()
    print("PASS detached GET-only installed receipts and joined sealed JSON coverage/backlog/confirmation")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    main(parser.parse_args().fixture.resolve(strict=True))
