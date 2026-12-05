"""Check the detached, owner-published reconciled sensor fixture in Chromium."""

import argparse
import hashlib
import json
import os
import re
import stat
from pathlib import Path


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def verify(directory):
    # Also used by the mapped launcher, before allowing any file out of its
    # scratch. Read only regular, single-link members at canonical paths.
    directory = directory.absolute()
    assert directory.resolve(strict=True) == directory

    def member_path(name):
        path = directory / name
        assert path.resolve(strict=True) == path
        assert stat.S_ISREG(path.lstat().st_mode)
        return path

    def read(name):
        path = member_path(name)
        assert path.lstat().st_nlink == 1
        return path.read_bytes()

    active_path = member_path("catalog-v1.json")
    raw = active_path.read_bytes()
    root = json.loads(raw)
    gen = root["generation"]
    assert re.fullmatch(r"native-[0-9a-f]{32}", gen)
    sealed = f"generations/{gen}/root.json"
    sealed_path = member_path(sealed)
    # The atomic publisher uses exactly this hard-link pair; the detached
    # copies are separate files. No link to another inode name is allowed.
    root_links = 2 if active_path.samefile(sealed_path) else 1
    assert active_path.stat().st_nlink == sealed_path.stat().st_nlink == root_links
    assert sealed_path.read_bytes() == raw
    assert root["coverage"]["native"] == "partial"
    assert root["coverage"]["archive"] == root["coverage"]["observed"] == "unknown"
    assert root["archives"] == root["indexes"]["asset"] == root["indexes"]["observed"] == []
    assert root["observation"] is None

    def member(ref, kind):
        assert re.fullmatch(r"[0-9a-f]{64}", ref["sha256"])
        assert ref["path"] == f"generations/{gen}/pages/{ref['sha256']}.json"
        data = read(ref["path"])
        assert sha(data) == ref["sha256"] and len(data) == ref["size"]
        page = json.loads(data)
        assert page == dict(format=root["format"], generation=gen, type=kind, kind="run", data=page["data"])
        return page

    [range_] = root["indexes"]["run"]
    index = member(range_["ref"], "index")
    [row] = index["data"]
    detail = member(row["detail"], "detail")
    run = detail["data"]
    assert range_["first"] == range_["last"] == row["id"] == run["id"]
    assert "capture_window" not in run and "consumption_evidence" not in run
    cut = sha(encode(["rustflow.sqlite-reconciled-sensor-catalog/1", run]))
    assert root["native"]["read_cut"] == cut
    v = run["reconciled_sensor"]
    assert v["format"] == "rustflow.catalog-reconciled-sensor/1"
    assert v["deployment"] == dict(namespace=root["native"]["workspace"], incarnation=root["native"]["incarnation"])
    assert int(v["captured_ms"]) // 1000 == root["freshness"]["captured_at"]
    original, check = v["original"], v["attached_pass"]
    audit, pending, correction = v["reconciliation"], v["independent_pending"], v["correction"]
    assert check["evaluation_commit"] == "original-pass"
    assert audit["consumer"] == "scheduled-orders-loader" and audit["invocation"]["run"] == run["id"]
    assert check["verdict"] == "pass" and check["evaluator"]["run"] not in (run["id"], original["producer"]["run"])
    assert audit["status"] == "reconciled_noop" and audit["changed_rows"] == 0
    assert audit["target_materialization"] is None
    assert pending["consumer"] == "independent-orders-loader" and pending["scope_digest"] != audit["scope_digest"]
    assert pending["materialization"] == original["materialization"]
    assert original["cut"] == original["revision"] == "1"
    assert correction["capture"]["commit"] == "corrected-orders"
    assert correction["capture"]["cut"] == correction["capture"]["revision"] == "2"
    assert correction["capture"]["materialization"] != original["materialization"]
    assert correction["check"] == correction["consumption"] == "unknown"
    assert v["completed_empty"] == "not_selected"
    frontend = {"index.html", "catalog.js", "source.js", "catalog.css"}
    for name in frontend:
        assert read(name) == Path(__file__).with_name(name).read_bytes()
    assert read(".rustflow-history.lock") == b""
    files = frontend | {".rustflow-history.lock", "catalog-v1.json", sealed,
                        range_["ref"]["path"], row["detail"]["path"]}
    dirs = {"generations", f"generations/{gen}", f"generations/{gen}/pages"}
    assert {p.relative_to(directory).as_posix() for p in directory.rglob("*")} == files | dirs
    return root, index, detail, files


def browse(browser, url, root, index, detail, fault=None):
    from browser_test import UNAVAILABLE
    from playwright.sync_api import expect

    page = browser.new_page()
    [range_] = root["indexes"]["run"]
    [row] = index["data"]
    paths = [range_["ref"]["path"], row["detail"]["path"]]
    response = {}
    if fault == "member":
        # Different bytes of the same size at the original pinned reference.
        changed = encode(detail).replace(b'"changed_rows":0', b'"changed_rows":1')
        assert len(changed) == row["detail"]["size"]
        response[paths[1]] = changed
    elif fault:
        # Self-consistent byte seals cannot authorize details under a different
        # deployment, time, consumer run, or selected-cut digest.
        root = json.loads(encode(root))
        if fault == "cut":
            root["native"]["read_cut"] = "0" * 64
        elif fault == "deployment":
            root["native"]["incarnation"] = "not-this-incarnation"
        elif fault == "capture_time":
            root["freshness"]["captured_at"] += 1
        elif fault == "consumer":
            root["indexes"]["run"][0].update(first="not-this-run", last="not-this-run")
            # Keep the GET of the sealed index valid, but contradict the
            # selected consumer invocation inside the sealed detail.
            index = json.loads(encode(index))
            detail = json.loads(encode(detail))
            index["data"][0].update(id="not-this-run", label="not-this-run")
            detail["data"].update(id="not-this-run", label="not-this-run")

            def replace_member(value):
                raw = encode(value)
                digest = sha(raw)
                path = f"generations/{root['generation']}/pages/{digest}.json"
                response[path] = raw
                return dict(path=path, sha256=digest, size=len(raw))

            index["data"][0]["detail"] = replace_member(detail)
            ref = replace_member(index)
            paths = [ref["path"], index["data"][0]["detail"]["path"]]
            root["indexes"]["run"][0]["ref"] = ref
            # Recompute cut too, to isolate the invocation/run binding.
            root["native"]["read_cut"] = sha(encode(["rustflow.sqlite-reconciled-sensor-catalog/1", detail["data"]]))
        else:
            raise AssertionError(fault)
        response["catalog-v1.json"] = encode(root)
    allowed = {"", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *paths}
    reads = []

    def handle(route):
        request = route.request
        suffix = request.url.removeprefix(url)
        reads.append((request.method, request.url, set(request.all_headers())))
        if not (request.url.startswith(url) and suffix in allowed and request.method == "GET"):
            route.abort()
        elif suffix in response:
            route.fulfill(body=response[suffix], content_type="application/json")
        else:
            route.continue_()

    try:
        page.route("**/*", handle)
        page.goto(url)
        expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
        run = detail["data"]
        id_ = run["id"]
        page.get_by_label("Collection").select_option("run")
        page.get_by_label("Exact ID").fill(id_)
        page.get_by_role("button", name="Find", exact=True).click()
        page.get_by_role("button", name=f"{id_} — {id_}", exact=True).click()
        region = page.get_by_role("region", name="Reconciled sensor snapshot")
        if fault:
            expect(page.locator("#status")).to_have_text(UNAVAILABLE)
            expect(region).to_have_count(0)
        else:
            expect(page.locator("#status")).to_have_text(f'Showing run {id_} in generation {root["generation"]}.')
            v = run["reconciled_sensor"]
            original, check = v["original"], v["attached_pass"]
            audit, pending = v["reconciliation"], v["independent_pending"]

            def invoke(point):
                return " / ".join(point[k] for k in ("run", "revision", "task"))

            for label, value in (
                ("Producer invocation", invoke(original["producer"])),
                ("Input Result ID", original["result"]),
                ("Exact original check", "PASS"),
                ("Evaluator invocation", invoke(check["evaluator"])),
                ("Evaluation commit", check["evaluation_commit"]),
                ("Confirmed scope digest", audit["scope_digest"]),
                ("Confirmation commit", audit["commit"]),
                ("Original attempt", audit["original_attempt"]),
                ("Resolution generation", audit["resolution_generation"]),
                ("Changed rows", "0"),
                ("Target materialization", "None for this load"),
                ("Pending scope digest", pending["scope_digest"]),
                ("Pending input materialization", original["materialization"]),
                ("Corrected exact check", "Unknown"),
                ("Corrected exact consumption", "Unknown"),
            ):
                expect(region.locator(f"dt:text-is('{label}') + dd").filter(
                    has_text=re.compile(f"^{re.escape(value)}$"),
                )).to_have_count(1)
            expect(region.get_by_role("button")).to_have_count(0)
            expect(region.get_by_text("Completed-empty evidence not selected.", exact=True)).to_be_visible()
            expect(region.get_by_text("Independent destination finality was not checked.", exact=False)).to_be_visible()
        assert [target for _, target, _ in reads if "/pages/" in target] == [url + p for p in paths]
        assert sum(target == url + "catalog-v1.json" for _, target, _ in reads) == 1
        assert all(method == "GET" and target in {url + p for p in allowed}
                   and not {"authorization", "cookie"} & headers for method, target, headers in reads)
    finally:
        page.close()


def main():
    from browser_test import server
    from playwright.sync_api import sync_playwright

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", type=Path, help="dedicated host containing only the detached catalog/")
    parser.add_argument("--removed-source", type=Path, required=True,
                        help="original disposable fixture tree (must no longer exist)")
    args = parser.parse_args()
    assert args.removed_source.is_absolute() and not os.path.lexists(args.removed_source)
    [directory] = args.host.iterdir()
    assert directory.name == "catalog"
    root, index, detail, _ = verify(directory)
    with server(args.host) as url, sync_playwright() as pw:
        with pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            for fault in (None, "member", "cut", "deployment", "capture_time", "consumer"):
                browse(browser, url, root, index, detail, fault)
    print("RECONCILED_SENSOR_STATIC_BROWSER PASS detached=true get_only=true prior_seal_preserved=true")


if __name__ == "__main__":
    main()
