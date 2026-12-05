"""Drive the normal GET catalog with a stopped, wheel-produced SQLite source."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from browser_test import UNAVAILABLE, server
from fixture import publish_root, write_member
from playwright.sync_api import expect, sync_playwright

FIXTURE = (
    "commands::catalog::capture_window::selected::browser_fixture"
    "::capture_window_static_browser_fixture"
)
TITLE = "Exact source capture window"
FRONTEND = ("", "catalog.js", "source.js", "catalog.css", "catalog-v1.json")
FRONTEND_FILES = ("index.html", "catalog.js", "source.js", "catalog.css")


def generation(directory, expected):
    run = expected["run"]
    raw = (directory / "catalog-v1.json").read_bytes()
    root = json.loads(raw)
    gen = root["generation"]
    assert raw == (directory / "generations" / gen / "root.json").read_bytes()
    assert root["mode"] == "export" and root["coverage"]["native"] == "partial"
    assert root["indexes"]["asset"] == root["indexes"]["observed"] == []
    assert root["archives"] == [] and root["observation"] is None

    def member(ref, type_):
        raw = (directory / ref["path"]).read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        assert ref["path"] == f"generations/{gen}/pages/{digest}.json"
        assert ref["sha256"] == digest and ref["size"] == len(raw)
        data = json.loads(raw)
        assert data == dict(format=root["format"], generation=gen, type=type_, kind="run", data=data["data"])
        return data

    [shard] = root["indexes"]["run"]
    index = member(shard["ref"], "index")
    [row] = index["data"]
    detail = member(row["detail"], "detail")
    assert shard["first"] == shard["last"] == row["id"] == detail["data"]["id"] == run
    selection = ["rustflow.sqlite-accepted-catalog/1", expected["deployment"], detail["data"],
                 expected["receipts"], [], []]
    digest = hashlib.sha256(json.dumps(selection, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert root["native"] == dict(
        workspace=expected["deployment"]["namespace"], incarnation=expected["deployment"]["incarnation"],
        read_cut=digest, cut_kind="selected-native-sha256",
    )
    assert {p.relative_to(directory).as_posix() for p in directory.rglob("*") if p.is_file()} == {
        *FRONTEND[1:], "index.html", ".rustflow-history.lock", f"generations/{gen}/root.json",
        shard["ref"]["path"], row["detail"]["path"],
    }
    return root, index, detail, [shard["ref"]["path"], row["detail"]["path"]]


def check_point(v, expected, case):
    assert v["format"] == "rustflow.catalog-capture-window/1"
    assert v["source"] == expected["source"] and v["source_revision_cut"] == "2"
    assert v["original"] == dict(
        batch=expected["original"], outcome_digest=expected["original_outcome"],
        selection_digest=expected["original_selection"],
    )
    assert v["completed_empty"] == expected["empty"]
    assert v["completed_empty"]["source_schema"] != v["original"]["batch"]["source_schema"]
    primary = case != "independent"
    miss = case == "bounded-miss"
    assert v["pending"] == dict(
        scope=dict(
            consumer="apply-orders" if primary else "independent-loader", target="warehouse",
            target_incarnation="warehouse-v1", generation="1",
            digest=expected["pending_scope" if primary else "independent_scope"],
        ),
        selection_digest=expected["bounded_miss_selection" if miss else
                                  "pending_selection" if primary else "independent_selection"],
        policy_digest=expected["policy"], after="1" if miss else "0", limit=4, next_after=None,
        batches=[] if miss else [expected["original"] | {"reader": expected["pending_reader"]}],
        gaps=[expected["gap"]] if case == "selected" else [],
    )
    assert expected["correction"] not in json.dumps(v)


def reseal(directory, run, root, index, detail, path, bad):
    shutil.copytree(run, directory)
    point = detail["data"]["capture_window"]
    parent = point
    for key in path[:-1]:
        parent = parent[key]
    parent[path[-1]] = bad
    gen = root["generation"]
    index["data"][0]["detail"] = write_member(directory, gen, "pages", detail)
    root["indexes"]["run"][0]["ref"] = write_member(directory, gen, "pages", index)
    publish_root(directory, root)
    return [root["indexes"]["run"][0]["ref"]["path"], index["data"][0]["detail"]["path"]]


def browse(browser, url, run, root, paths, *, point=None, invalid=False):
    page = browser.new_page()
    allowed = {url + path for path in (*FRONTEND, *paths)}
    reads = []

    def only_get(route):
        request = route.request
        reads.append((request.method, request.url, request.all_headers()))
        if request.method == "GET" and request.url in allowed:
            route.continue_()
        else:
            route.abort()

    page.route("**/*", only_get)
    try:
        page.goto(url)
        expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
        page.get_by_label("Collection").select_option("run")
        page.get_by_label("Exact ID").fill(run)
        page.get_by_role("button", name="Find", exact=True).click()
        page.get_by_role("button", name=f"{run} — {run}", exact=True).click()
        region = page.get_by_role("region", name=TITLE)
        if invalid:
            expect(page.locator("#status")).to_have_text(UNAVAILABLE)
            expect(region).to_have_count(0)
        else:
            expect(page.locator("#status")).to_have_text(f'Showing run {run} in generation {root["generation"]}.')
            expect(region.get_by_role("button")).to_have_count(0)
            if point is None:
                expect(region).to_contain_text("Unknown — no capture window or scoped pending page was exported")
                expect(region.locator("dl")).to_have_count(0)
            else:
                def field(label, value, within=None):
                    target = region if within is None else within
                    expect(target.locator(f"dt:text-is('{label}') + dd")).to_have_text(value)

                def batch_fields(batch, within):
                    for label, key in (
                        ("Batch revision", "revision"), ("Batch commit", "commit"), ("Batch window", "window"),
                        ("Batch source schema", "source_schema"), ("Reader contract", "reader"),
                    ):
                        field(label, batch[key], within)
                    field("Materializations", "; ".join(batch["materializations"]), within)

                field("Capture source", point["source"])
                field("Source revision cut", point["source_revision_cut"])
                original = region.locator("h4:text-is('Original accepted batch') + dl")
                batch_fields(point["original"]["batch"], original)
                field("Original outcome digest", point["original"]["outcome_digest"], original)
                field("Exact input selection digest", point["original"]["selection_digest"], original)
                field("Poll result", "Completed-empty")
                field("Landing materialization", "None — completed-empty")
                empty = point["completed_empty"]
                for label, key in (("Empty commit", "commit"), ("Empty window", "window"),
                                   ("Empty source schema", "source_schema"), ("Empty outcome digest", "outcome_digest")):
                    field(label, empty[key])
                pending = point["pending"]
                for label, key in (("Consumer", "consumer"), ("Target", "target"),
                                   ("Target incarnation", "target_incarnation"),
                                   ("Processing generation", "generation"), ("Pending scope digest", "digest")):
                    field(label, pending["scope"][key])
                field("Pending selection digest", pending["selection_digest"])
                field("Processing policy digest", pending["policy_digest"])
                field("Scanned after revision", pending["after"])
                field("Scan page limit", str(pending["limit"]))
                field("Next after revision", "No continuation for this scan")
                history = region.locator("h3:text-is('Pending batches in application order') + ul > li")
                expect(history).to_have_count(len(pending["batches"]))
                for i, batch in enumerate(pending["batches"]):
                    batch_fields(batch, history.nth(i))
                if not pending["batches"]:
                    expect(region.locator("h3:text-is('Pending batches in application order') + p")).to_have_text(
                        "None in this snapshot scope",
                    )
                if pending["gaps"]:
                    gap = pending["gaps"][0]
                    field("Gap materialization", gap["materialization"])
                    field("Gap capture commit", gap["capture_commit"])
                    field("Gap recorded by", gap["actor"])
                    field("Retention decision digest", gap["decision_digest"])
                    field("Gap recorded at (ms)", gap["recorded_ms"])
                else:
                    expect(region.locator("h3:text-is('Recorded retention gaps on this page') + p")).to_have_text(
                        "None in this snapshot scope",
                    )
                expect(region).to_contain_text("does not establish destination finality")
        assert [target for _, target, _ in reads if "/pages/" in target] == [url + path for path in paths]
        assert sum(target == url + "catalog-v1.json" for _, target, _ in reads) == 1
        assert all(method == "GET" and target in allowed and "authorization" not in headers
                   and "cookie" not in headers for method, target, headers in reads), reads
    finally:
        page.close()


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("helper", type=Path)
    args.add_argument("--operator-flow", type=Path, help="separately installed native flow")
    options = args.parse_args()
    helper = options.helper.resolve(strict=True)
    flow = options.operator_flow and options.operator_flow.resolve(strict=True)
    # For exact installed evidence, run this script from the verified source
    # archive used to build the operator. Compare the bytes, not its version text.
    frontend = {
        name: Path(__file__).resolve().with_name(name).read_bytes() for name in FRONTEND_FILES
    }
    with tempfile.TemporaryDirectory(prefix="rf-capture-window-") as temp:
        work = Path(temp)
        env = dict(os.environ, CATALOG_TEST_CAPTURE_WINDOW_ROOT=temp)
        if flow:
            env["CATALOG_TEST_CAPTURE_WINDOW_FLOW"] = str(flow)
        else:
            env.pop("CATALOG_TEST_CAPTURE_WINDOW_FLOW", None)
        result = subprocess.run(
            [helper, "--exact", "--ignored", "--nocapture", FIXTURE],
            env=env, cwd=work, capture_output=True, text=True, timeout=60,
        )
        print(result.stdout, end="", flush=True)
        if result.returncode:
            raise RuntimeError(f"capture-window fixture failed: {result.stderr}")
        [expected] = [json.loads(line.removeprefix("CAPTURE_WINDOW_EXPECTED "))
                      for line in result.stdout.splitlines() if line.startswith("CAPTURE_WINDOW_EXPECTED ")]
        # The producer, publisher, source database and CAS are gone. Only the
        # HTTP tree (with the normal catalog frontend) will be mounted.
        assert set(work.iterdir()) == {work / "http"}
        host = work / "http"
        run = expected["run"]
        cases = ["selected", "independent", "bounded-miss", "unknown"]
        views = {case: generation(host / case / "catalog", expected) for case in cases}
        for case, (root, _, _, _) in views.items():
            export = host / case / "catalog"
            assert all((export / name).read_bytes() == data for name, data in frontend.items())
            print(f"{case}: generation={root['generation']} read_cut={root['native']['read_cut']}")
        for name, data in frontend.items():
            print(f"frontend {hashlib.sha256(data).hexdigest()}  {name}")
        assert len({view[0]["native"]["read_cut"] for view in views.values()}) == len(cases)
        assert len({view[0]["generation"] for view in views.values()}) == len(cases)
        for case in cases[:-1]:
            check_point(views[case][2]["data"]["capture_window"], expected, case)
        assert "capture_window" not in views["unknown"][2]["data"]

        selected = host / "selected" / "catalog"
        mixed = host / "mixed" / "catalog"
        shutil.copytree(selected, mixed)
        root, _, _, paths = views["selected"]
        # Genuine bytes from another generation at the same source revision;
        # the selected root/index remain intact and pin the exact detail.
        shutil.copyfile(host / "independent" / "catalog" / views["independent"][3][-1], mixed / paths[-1])
        violations = {
            "later-page": (("pending", "batches", 0, "revision"), "3"),
            "landing": (("completed_empty", "landing_materialization"), expected["original"]["materializations"][0]),
            "scope": (("pending", "scope", "consumer"), "wrong-consumer"),
            "wrong-gap": (("pending", "gaps", 0, "materialization"), expected["correction"]),
            "wrong-continuation": (("pending", "next_after"), "2"),
            "unknown-field": (("completed_empty", "extra"), "not part of this type"),
        }
        bad = {"mixed": paths}
        for case, (path, value) in violations.items():
            fresh = [json.loads(json.dumps(member)) for member in views["selected"][:3]]
            bad[case] = reseal(host / case / "catalog", selected, *fresh, path, value)

        with sync_playwright() as pw, server(host) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                base = url.removesuffix("catalog/")
                for case, (current, _, detail, members) in views.items():
                    browse(browser, f"{base}{case}/catalog/", run, current, members,
                           point=detail["data"].get("capture_window"))
                for case, members in bad.items():
                    browse(browser, f"{base}{case}/catalog/", run, root, members, invalid=True)
            finally:
                browser.close()
    print("Stopped GET-only Chromium verified exact original, completed-empty and scoped pending evidence;"
          " omitted evidence is Unknown; malformed and mixed details refused.")


if __name__ == "__main__":
    main()
