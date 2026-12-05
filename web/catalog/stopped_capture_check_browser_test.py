"""Verify two exact installed exports from one frozen native SQLite fixture."""

import argparse
import copy
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from browser_test import server
from capture_window_browser_test import FRONTEND, FRONTEND_FILES, browse, generation
from playwright.sync_api import expect, sync_playwright


def private_json(path, value):
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
        json.dump(value, file)


def frozen_files(directory):
    return {p.relative_to(directory): p.read_bytes() if p.is_file() else None for p in directory.rglob("*")}


def verify_check(directory, pins, subject, commit, evaluation, verdict):
    raw = (directory / "catalog-v1.json").read_bytes()
    root = json.loads(raw)
    gen = root["generation"]
    assert raw == (directory / "generations" / gen / "root.json").read_bytes()
    assert root["mode"] == "export" and root["coverage"]["native"] == "partial"
    assert root["archives"] == root["indexes"]["observed"] == []
    assert root["observation"] is None

    def member(reference, kind, type_):
        digest = reference["sha256"]
        assert len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)
        assert reference["path"] == f"generations/{gen}/pages/{digest}.json"
        data = (directory / reference["path"]).read_bytes()
        assert len(data) == reference["size"] and hashlib.sha256(data).hexdigest() == digest
        page = json.loads(data)
        assert page == dict(
            format=root["format"], generation=gen, type=type_, kind=kind, data=page["data"],
        )
        return page["data"]

    def detail(kind, id_):
        [shard] = root["indexes"][kind]
        [row] = member(shard["ref"], kind, "index")
        data = member(row["detail"], kind, "detail")
        assert shard["first"] == shard["last"] == row["id"] == data["id"] == id_
        return data, [shard["ref"]["path"], row["detail"]["path"]]

    run, run_paths = detail("run", pins["run"])
    asset, asset_paths = detail("asset", pins["binding"])
    assert "capture_window" not in run
    assert asset["lineage"] is None
    report = f'{pins["contract"]}: {verdict} (evaluation {evaluation})' if verdict else None
    assert asset["partitions"] == [
        dict(key=pins["coordinate"], version=subject["materialization_id"], schema=None,
             checks=[report] if report else None),
    ]
    if evaluation == pins["missing"]:
        attempt, checks = None, None
    else:
        retained = pins["evaluation"]
        assert retained["commit"] == evaluation
        fence = retained["fence"]
        attempt = dict(invocation=fence["invocation"], id=fence["attempt"],
                       epoch=str(fence["epoch"]), accepted_status=retained["status"])
        checks = [dict(contract=pins["contract"], verdict=verdict)] if verdict else []
    evidence = dict(kind="native-accepted-check-detail", subject_commit=commit, subject=subject,
                    evaluation_commit=evaluation, evaluation_attempt=attempt, checks=checks)
    selection = ["rustflow.sqlite-accepted-catalog/1", pins["deployment"], run, pins["receipts"], [], [],
                 ["rustflow.catalog-exact-check/1", evidence, asset]]
    digest = hashlib.sha256(json.dumps(selection, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert root["native"] == dict(
        workspace=pins["deployment"]["namespace"], incarnation=pins["deployment"]["incarnation"],
        read_cut=digest, cut_kind="selected-native-sha256",
    )
    return root, run_paths, asset_paths, report


def browse_check(browser, url, root, pins, version, report, paths):
    page = browser.new_page()
    allowed = {url + path for path in (*FRONTEND, *paths)}
    reads = []

    def route_get(route):
        request = route.request
        headers = request.all_headers()
        reads.append((request.method, request.url, headers))
        if request.method == "GET" and request.url in allowed and not {"authorization", "cookie"} & headers.keys():
            route.continue_()
        else:
            route.abort()

    page.route("**/*", route_get)
    try:
        page.goto(url)
        expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
        binding = pins["binding"]
        page.get_by_role("button", name=f"{binding} — {binding}", exact=True).click()
        expect(page.locator("#status")).to_have_text(f'Showing asset {binding} in generation {root["generation"]}.')
        detail = page.locator("#detail")
        expect(detail.get_by_text(pins["coordinate"], exact=True)).to_be_visible()
        expect(detail.locator("dt:text-is('Version') + dd")).to_have_text(version)
        expect(detail.locator("dt:text-is('Checks') + dd")).to_have_text(report or "Unknown")
        expect(detail.locator("dt:text-is('Schema') + dd")).to_have_text("Unknown")
        assert [target for _, target, _ in reads if "/pages/" in target] == [url + path for path in paths]
        assert sum(target == url + "catalog-v1.json" for _, target, _ in reads) == 1
        assert all(method == "GET" and target in allowed and not {"authorization", "cookie"} & headers.keys()
                   for method, target, headers in reads), reads
    finally:
        page.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("helper", "producer", "operator"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    helper, producer, operator = (p.resolve(strict=True) for p in (args.helper, args.producer, args.operator))
    frontend = {name: Path(__file__).with_name(name).read_bytes() for name in FRONTEND_FILES}
    with tempfile.TemporaryDirectory(prefix="rf-stopped-capture-check-") as temp:
        work = Path(temp).resolve()
        subprocess.run([helper, "--ignored", "--exact", "--nocapture", "seed_stopped_capture_check"],
                       env=dict(os.environ, STOPPED_CAPTURE_CHECK_ROOT=str(work),
                                STOPPED_CAPTURE_CHECK_ENGINE=str(producer)),
                       cwd=work, check=True, timeout=30)
        native = work / "native"
        db = native / "run.sqlite"
        assert {p.name for p in native.iterdir()} <= {
            "run.sqlite", "run.sqlite-shm", "run.sqlite-wal", "expected.json",
        }
        pins = json.loads((native / "expected.json").read_bytes())
        host = work / "http"
        captured = pins["capture_point"]
        original, corrected = (pins[key] for key in ("original", "corrected"))
        old, new = (v["subject"]["materialization_id"] for v in (original, corrected))
        evaluator = pins["evaluation"]["commit"]
        assert old != new and original["subject"]["result_id"] != corrected["subject"]["result_id"]
        assert captured["original"]["batch"]["materializations"] == [old]
        assert captured["original"]["batch"]["commit"] == original["commit"]
        assert captured["completed_empty"]["source_schema"] != captured["original"]["batch"]["source_schema"]
        assert captured["completed_empty"]["landing_materialization"] is None
        assert captured["pending"]["batches"][0]["materializations"] == [old]
        assert captured["pending"]["scope"]["consumer"] != pins["capture_pins"]["original"]["consumer"]

        def capture_args(name, pins_):
            path = native / f"{name}.json"
            private_json(path, pins_)
            return ["--exact-capture-window", path]

        def check_args(version, selection, commit=None):
            return ["--exact-check", pins["binding"], pins["coordinate"], commit or version["commit"],
                    version["subject"]["materialization_id"], selection]

        def native_bytes():
            # SQLite readers may update the transient shared-memory WAL index.
            # Only the database and WAL (and the private pins) are durable here.
            return {p.relative_to(native): p.read_bytes() for p in native.iterdir() if p.name != "run.sqlite-shm"}

        def export(case, options, error=None):
            directory = host / case / "catalog"
            directory.mkdir(parents=True, exist_ok=error is not None)
            before = frozen_files(directory) if error else None
            result = subprocess.run(
                [operator, "catalog", "export-sqlite", db, directory, pins["run"], *options, "--json"],
                cwd=work, env={"LC_ALL": "C"}, capture_output=True, timeout=10,
            )
            assert native_bytes() == source_snapshot, "read/export changed frozen durable native files"
            assert not result.stderr, result.stderr
            frame = json.loads(result.stdout)
            if error:
                assert result.returncode != 0 and frame["error"]["code"] == error, frame
                assert frozen_files(directory) == before, "refusal changed the published tree"
            else:
                assert result.returncode == 0, frame
                assert frame["data"]["generation"] == json.loads((directory / "catalog-v1.json").read_bytes())["generation"]
                assert all((directory / name).read_bytes() == data for name, data in frontend.items())
            return directory

        valid_capture = capture_args("selected", pins["capture_pins"])
        earlier = copy.deepcopy(pins["capture_pins"])
        earlier["original"]["selection_digest"] = pins["earlier_original_digest"]
        later = copy.deepcopy(pins["capture_pins"])
        later["pending"]["selection_digest"] = pins["later_pending_digest"]
        omitted = copy.deepcopy(pins["capture_pins"])
        del omitted["empty_commit"]
        capture_refusals = [
            (capture_args("cut-one-original", earlier), "CATALOG_CAPTURE_WINDOW_UNAVAILABLE"),
            (capture_args("cut-three-pending", later), "CATALOG_CAPTURE_WINDOW_UNAVAILABLE"),
            (capture_args("no-empty-proof", omitted), "INVALID_CATALOG_CAPTURE_WINDOW_PINS"),
        ]
        source_snapshot = native_bytes()
        capture_root, _, capture_detail, capture_paths = generation(export("capture", valid_capture), pins)
        assert capture_detail["data"]["capture_window"] == captured
        assert new not in json.dumps(captured)
        valid_check = check_args(original, evaluator)
        checks = {}
        for case, version, evaluation, verdict in (
            ("check", original, evaluator, "PASS"),
            ("correction", corrected, evaluator, None),
            ("no-evaluation", original, pins["missing"], None),
        ):
            directory = export(case, check_args(version, evaluation))
            checks[case] = verify_check(directory, pins, version["subject"], version["commit"], evaluation, verdict)
        plain_root, _, plain_detail, plain_paths = generation(export("no-selector", []), pins)
        assert "capture_window" not in plain_detail["data"]
        for options, code in capture_refusals:
            export("capture", options, code)
        for options, code in (
            (check_args(corrected, evaluator, original["commit"]), "CATALOG_VERSION_UNAVAILABLE"),
            (check_args(original, evaluator, corrected["commit"]), "CATALOG_VERSION_UNAVAILABLE"),
            (valid_check[:-1], "INVALID_ARGUMENTS"),
            ([*valid_capture, *valid_check], "INVALID_ARGUMENTS"),
            ([*valid_check, *valid_capture], "INVALID_ARGUMENTS"),
        ):
            export("check", options, code)
        roots = {"capture": capture_root, "no-selector": plain_root} | {case: check[0] for case, check in checks.items()}
        assert len({root["generation"] for root in roots.values()}) == len(roots)
        assert len({root["native"]["read_cut"] for root in roots.values()}) == len(roots)
        for case, root in roots.items():
            print(f"{case}: generation={root['generation']} read_cut={root['native']['read_cut']}", flush=True)
        print(f"Frozen native SQLite SHA-256: {hashlib.sha256(source_snapshot[Path('run.sqlite')]).hexdigest()}", flush=True)
        print("Verified native identities:", json.dumps({
            "deployment": pins["deployment"], "run": pins["run"], "source_cut": captured["source_revision_cut"],
            "original": original, "completed_empty": captured["completed_empty"],
            "pending_scope": captured["pending"]["scope"], "pending_selection": captured["pending"]["selection_digest"],
            "evaluator": evaluator, "accepted_check": checks["check"][-1], "corrected": corrected,
        }, sort_keys=True), flush=True)

        # Seeder and exporter processes are gone. Only immutable publications
        # and their frontend enter the HTTP root. Never combine their pages.
        shutil.rmtree(native)
        assert set(work.iterdir()) == {host}
        with sync_playwright() as pw, server(host) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                base = url.removesuffix("catalog/")
                browse(browser, base + "capture/catalog/", pins["run"], capture_root, capture_paths, point=captured)
                browse(browser, base + "no-selector/catalog/", pins["run"], plain_root, plain_paths)
                check_root, check_run_paths, check_asset_paths, _ = checks["check"]
                browse(browser, base + "check/catalog/", pins["run"], check_root,
                       [check_asset_paths[0], *check_run_paths])
                for case, (root, _, asset_paths, report) in checks.items():
                    version = new if case == "correction" else old
                    browse_check(browser, f"{base}{case}/catalog/", root, pins, version, report, asset_paths)
            finally:
                browser.close()
    print("Stopped GET-only: exact original capture and PASS verified in separate generations from one frozen SQLite image;"
          " completed-empty and scoped backlog retained; correction and omitted evidence never show original PASS.")


if __name__ == "__main__":
    main()
