"""Browse stopped sealed JSON receipt and inbox projections by static GET."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

from browser_test import server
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


def visit(browser, url, root, row, pages):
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
    expect(page.locator("#status")).to_have_text(f'Showing run {row["id"]} in generation {root["generation"]}.')
    assert all(method == "GET" and target in allowed for method, target, _ in requests)
    assert [target for _, target, _ in requests if "/pages/" in target] == [url + name for name in pages]
    assert sum(target == url + "catalog-v1.json" for _, target, _ in requests) == 1
    assert all(not {"cookie", "authorization"} & headers.keys()
               for _, target, headers in requests if target.endswith(".json"))
    return page


def field(view, label, value):
    expect(view.locator(f"dt:text-is('{label}') + dd")).to_have_text(value)


def check_joined(page, detail, pins):
    capture = page.get_by_role("region", name="Exact source capture window", exact=True)
    confirmation = page.get_by_role("region", name="Exact consumption evidence", exact=True)
    first = pins["batch"]
    empty = pins["empty"]
    pending = pins["ordered_pending"]
    [materialization] = first["materializations"]
    assert detail["capture_window"]["completed_empty"]["landing_materialization"] is None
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


def main(fixture):
    with tempfile.TemporaryDirectory(prefix="rf-sealed-json-browser-") as directory:
        static = Path(directory)
        with server(directory) as base, sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            for mode in ("manual", "scheduled"):
                source = fixture / mode
                pins = json.loads((source / "pins.json").read_bytes())
                for role in ("installed-batch", "installed-empty", "installed-confirmation", "joined"):
                    name = f"{mode}-{role}"
                    root, row, detail, pages = detach(source / role, static / name)
                    page = visit(browser, base.removesuffix("catalog/") + name + "/", root, row, pages)
                    if role == "joined":
                        check_joined(page, detail, pins)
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
