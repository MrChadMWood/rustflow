"""Serve an already exported PostgreSQL fixture, with the source stopped."""

import json
import os
import sys
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

from browser_test import UNAVAILABLE, server
from fixture import write_member
from playwright.sync_api import expect, sync_playwright


def check_materialization(host, fixture_log):
    expected = json.loads(fixture_log.read_text().split("CATALOG_PG_EXPECT ", 1)[1].splitlines()[0])
    root = json.loads((host / "catalog" / "catalog-v1.json").read_bytes())
    assert root["generation"] == expected["generation"]
    assert root["native"] == expected["native"] and root["native"]["cut_kind"] == "selected-native-sha256"
    assert root["observation"] is None and root["archives"] == []
    assert root["coverage"]["archive_watermark"] is None and root["coverage"]["observed_watermark"] is None
    assert set(path.name for path in host.iterdir()) == {"catalog"}
    for path in (host / "catalog").rglob("*.json"):
        body = path.read_bytes()
        assert all(marker not in body for marker in (
            b"postgres-catalog-private-payload", b"ambient.invalid", b"catalog_static_reader",
        ))

    with server(host) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            page = browser.new_page()
            requests = []
            page.on("request", lambda request: requests.append((request.method, request.url)))
            page.goto(url)
            status, snapshot, detail = (page.locator(selector) for selector in ("#status", "#snapshot", "#detail"))
            expect(status).to_have_text("Page 1 of 1")
            expect(snapshot).to_contain_text("One selected PostgreSQL run")
            expect(snapshot).to_contain_text("Native: partial; archive: unknown; observed: unknown")
            expect(snapshot).to_contain_text(expected["native"]["read_cut"])
            for kind in ("asset", "run"):
                entity = expected[kind]
                page.get_by_label("Collection").select_option(kind)
                page.get_by_label("Exact ID").fill(entity)
                page.get_by_role("button", name="Find").click()
                expect(status).to_have_text("Exact match in this snapshot")
                page.get_by_role("button", name=f"{entity} — {entity}").click()
                if kind == "asset":
                    expect(detail).to_contain_text(expected["materialization"])
                else:
                    expect(detail).to_contain_text(
                        f'{expected["attempt"]}: accepted success (task {expected["task"]})'
                    )
                expect(detail.locator("h3 + p").last).to_have_text("Unknown")
                expect(detail.get_by_role("button")).to_have_count(0)
            fixed = {url, *(url + f for f in ("catalog-v1.json", "catalog.js", "source.js", "catalog.css"))}
            prefix = url + f'generations/{root["generation"]}/pages/'
            assert sum(target == url + "catalog-v1.json" for _, target in requests) == 1
            assert all(method == "GET" and (target in fixed or target.startswith(prefix)) for method, target in requests)
    print("Installed PostgreSQL static catalog: detached exact run, attempt and materialization, GET-only")


def check_invocations(host, fixture_log):
    expected = json.loads(fixture_log.read_text().split("CATALOG_PG_INVOCATIONS ", 1)[1].splitlines()[0])
    docroot = host / "catalog"
    pointer = docroot / "catalog-v1.json"
    assert {path.name for path in host.iterdir()} == {"catalog"}
    successor = pointer.read_bytes()
    assert json.loads(successor) == expected["released"]
    assert expected["held"]["generation"] != expected["released"]["generation"]
    assert expected["held"]["native"]["read_cut"] != expected["released"]["native"]["read_cut"]

    def checked_pages(root, held):
        assert root["coverage"]["native"] == "partial"
        assert root["coverage"]["archive"] == root["coverage"]["observed"] == "unknown"
        assert root["coverage"]["archive_watermark"] is root["coverage"]["observed_watermark"] is None
        assert root["observation"] is None and root["archives"] == []
        assert root["native"]["cut_kind"] == "selected-native-sha256"

        def read(ref):
            raw = (docroot / ref["path"]).read_bytes()
            assert len(raw) == ref["size"] and sha256(raw).hexdigest() == ref["sha256"]
            page = json.loads(raw)
            assert page["generation"] == root["generation"]
            return page["data"]

        [index] = root["indexes"]["run"]
        [row] = read(index["ref"])
        detail = read(row["detail"])
        assert detail["attempts"] == [dict(id=expected["attempt"], status="accepted failure (task publish)")]
        receipt = dict(commit="failed-commit", status="failed", outcome_digest=expected["outcome"],
                       namespace="catalog-static-holds", attempt_incarnation="fixture-incarnation",
                       attempt=expected["attempt"], epoch=expected["epoch"])
        hold = dict(kind="scoped", attempt=expected["attempt"], epoch=expected["epoch"],
                    namespace="catalog-static-holds", reservation_generation=expected["reservation_generation"],
                    reason=dict(kind="accepted_failure", commit="failed-commit"),
                    declared_write_scopes=[dict(kind="resource", name="sink")])
        points = [
            dict(invocation=dict(run="held-run", revision="rev", task="publish"), found=True,
                 captured_at=root["freshness"]["captured_at"], accepted=receipt, recovery_hold=hold if held else None),
            dict(invocation=dict(run="held-run", revision="rev-missing", task="publish"), found=False,
                 captured_at=None, accepted=None, recovery_hold=None),
        ]
        assert detail["invocation_evidence"] == dict(format="rustflow.catalog-invocation-evidence/1", points=points)
        return [index["ref"]["path"], row["detail"]["path"]]

    def install_pointer(body):
        # Replay only the two already captured roots; no database or exporter
        # is active while Chromium lazily fetches either generation's pages.
        with NamedTemporaryFile(dir=host.parent, delete=False) as temp:
            temp.write(body)
        os.replace(temp.name, pointer)

    with server(host) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            def open_view(root):
                page = browser.new_page()
                requests = []
                page.on("request", lambda request: requests.append((request.method, request.url)))
                page.goto(url)
                expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
                assert all("/pages/" not in target for _, target in requests)
                return page, requests

            try:
                install_pointer(json.dumps(expected["held"]).encode())
                old = open_view(expected["held"])
            finally:
                install_pointer(successor)
            fresh = open_view(expected["released"])
            for held, (page, requests), root in (
                (True, old, expected["held"]), (False, fresh, expected["released"]),
            ):
                paths = checked_pages(root, held)
                page.get_by_label("Collection").select_option("run")
                page.get_by_label("Exact ID").fill("held-run")
                page.get_by_role("button", name="Find").click()
                expect(page.locator("#status")).to_have_text("Exact match in this snapshot")
                page.get_by_role("button", name="held-run — held-run", exact=True).click()
                expect(page.locator("#status")).to_contain_text(root["generation"])
                detail = page.locator("#detail")
                expect(detail).to_contain_text("Unlisted invocations are unknown.")
                expect(detail).to_contain_text(
                    "No visible hold does not prove settlement, physical stop, or permission to retry."
                )
                expect(detail.get_by_role("button")).to_have_count(0)
                expect(detail).to_contain_text("rev-missing / publish — No exact invocation at capture")
                scoped = detail.locator("details").filter(has_text="rev / publish")
                summary = scoped.locator("summary")
                hold_status = "scoped recovery hold" if held else "none visible at capture"
                expect(summary).to_have_text(f"rev / publish — Receipt: accepted failed; Hold: {hold_status}")
                summary.click()
                expect(scoped).to_contain_text("failed-commit")
                expect(scoped).to_contain_text(expected["outcome"])
                if held:
                    expect(scoped.get_by_role("listitem")).to_have_text(["Resource: sink"])
                else:
                    expect(scoped).to_contain_text("No unresolved hold visible at capture.")
                allowed = {url + path for path in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *paths)}
                assert requests.count(("GET", url + "catalog-v1.json")) == 1
                assert [target for _, target in requests if "/pages/" in target] == [url + path for path in paths]
                assert all(method == "GET" and target in allowed for method, target in requests)
    print("Installed PostgreSQL static catalog: detached held and released generations with the same exact receipt, GET-only")


def main():
    host, fixture_log = (Path(arg).resolve() for arg in sys.argv[1:3])
    if sys.argv[3:] == ["--invocations"]:
        check_invocations(host, fixture_log)
    elif sys.argv[3:] == ["--archive"]:
        check_archive(host, fixture_log)
    elif not sys.argv[3:]:
        check_materialization(host, fixture_log)
    else:
        raise SystemExit("usage: postgres_browser_test.py HTTP_ROOT FIXTURE_LOG [--invocations|--archive]")


def check_archive(host, fixture_log):
    expected = json.loads(fixture_log.read_text().split("CATALOG_PG_ARCHIVE ", 1)[1].splitlines()[0])
    retention = json.loads(fixture_log.read_text().split("CATALOG_PG_RETENTION ", 1)[1].splitlines()[0])
    compact = json.loads(fixture_log.read_text().split("CATALOG_PG_COMPACT ", 1)[1].splitlines()[0])
    docroot = host / "catalog"
    pointer = docroot / "catalog-v1.json"
    head_bytes = pointer.read_bytes()
    assert json.loads(head_bytes) == compact["root"]
    assert not list(docroot.rglob("*.parquet")) and not list(docroot.rglob("archive-reader.json"))
    assert {path.name for path in host.iterdir()} == {"catalog"}
    batches = {batch["pin"]["sha256"].removeprefix("sha256:"): batch for batch in expected["batches"]}
    roots = [expected[name] for name in ("original", "previous", "head")]
    sealed = []
    required = {}
    for root, side in zip(roots, ("older", "previous", "head"), strict=True):
        pin = retention[side]["root"]
        assert pin["path"] == f'generations/{root["generation"]}/root.json'
        body = (docroot / pin["path"]).read_bytes()
        assert len(body) == pin["size"] and "sha256:" + sha256(body).hexdigest() == pin["sha256"]
        assert json.loads(body) == root
        sealed.append(body)
        for ref in root["archives"]:
            batch = batches[ref["sha256"]]
            for kind, original in (("manifest", batch["pin"]), ("parquet", batch["manifest"]["parquet"])):
                record = required.setdefault(original["path"], dict(kind=kind, pin=original, required_by=[]))
                assert record["pin"] == original
                record["required_by"].insert(0, pin)
    assert retention["required_archive_objects"] == [required[path] for path in sorted(required)]
    assert retention["removal_authority"] is False
    compact_pin = compact["retention"]["head"]["root"]
    assert (docroot / compact_pin["path"]).read_bytes() == head_bytes
    assert len(head_bytes) == compact_pin["size"] and "sha256:" + sha256(head_bytes).hexdigest() == compact_pin["sha256"]
    roots.append(compact["root"])
    sealed.append(head_bytes)

    def install_pointer(body):
        with NamedTemporaryFile(dir=host.parent, delete=False) as temp:
            temp.write(body)
        os.replace(temp.name, pointer)

    with server(host) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            def open_view(root):
                page = browser.new_page()
                requests = []
                page.on("request", lambda request: requests.append((request.method, request.url)))
                page.goto(url)
                expect(page.locator("#snapshot")).to_contain_text(root["generation"])
                return page, requests

            views = []
            try:
                for body, root in zip(sealed[:-1], roots[:-1], strict=True):
                    install_pointer(body)
                    views.append(open_view(root))
            finally:
                install_pointer(head_bytes)
            views.append(open_view(roots[-1]))
            first, second, third = batches.keys()
            for (page, requests), root, selected in zip(
                    views, roots, ({first, second}, {second}, {third}, {first, second}), strict=True):
                # No run or manifest was loaded before the pointer moved.
                assert all("/pages/" not in target and "/manifests/" not in target for _, target in requests)
                refs = root["archives"]
                assert len(refs) == len(selected)
                assert {ref["sha256"] for ref in refs} == selected
                assert root["coverage"]["archive_watermark"] is None
                expect(page.locator("#snapshot")).to_contain_text("Native: partial; archive: partial; observed: unknown")
                page.get_by_text("Accepted archive manifest references").click()
                expect(page.locator("#manifests li")).to_have_text([
                    f'{ref["path"]} — sha256:{ref["sha256"]} — {ref["size"]} bytes' for ref in refs
                ])
                run = expected["run"]
                page.get_by_label("Collection").select_option("run")
                page.get_by_label("Exact ID").fill(run)
                page.get_by_role("button", name="Find").click()
                page.get_by_role("button", name=f"{run} — {run}", exact=True).click()
                expect(page.locator("#status")).to_contain_text(root["generation"])
                if root.get("packed_layout"):
                    expect(page.get_by_role("heading", name="Verified packed outcomes")).to_be_visible()
                    groups = page.locator("#detail > ul > li")
                    expect(groups).to_have_count(len(compact["groups"]))
                    for i, group in enumerate(compact["groups"]):
                        expect(groups.nth(i).locator("strong")).to_have_text(group["batch_id"])
                        rows = groups.nth(i).locator("li")
                        expect(rows).to_have_count(len(group["events"]))
                        for j, event in enumerate(group["events"]):
                            expect(rows.nth(j).locator("dd")).to_have_text([
                                event["event_id"], event["invocation"]["revision"], event["invocation"]["task"],
                                str(event["epoch"]), "Succeeded" if event["succeeded"] else "Failed",
                                event["outcome_digest"],
                            ])
                else:
                    for task in ("first", "second", "third", "fourth"):
                        expect(page.locator("#detail")).to_contain_text(f"accepted success (task {task})")
                    point = expected["invocation"]
                    invocation = page.locator("#detail details").filter(
                        has_text=f'{point["revision"]} / {point["task"]} — Receipt: accepted succeeded'
                    )
                    invocation.locator("summary").click()
                    expect(invocation).to_contain_text(expected["commit"])
                for ref in refs:
                    batch = batches[ref["sha256"]]
                    assert ref["size"] == batch["pin"]["size"]
                    if root.get("packed_layout"):
                        assert requests.count(("GET", url + ref["path"])) == 1
                        continue
                    data = page.evaluate("""async path => {
                        const response = await fetch(path);
                        if (!response.ok) throw new Error("manifest unavailable");
                        const bytes = await response.arrayBuffer();
                        const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
                        return {size: bytes.byteLength,
                                hash: Array.from(digest, n => n.toString(16).padStart(2, "0")).join(""),
                                manifest: JSON.parse(new TextDecoder().decode(bytes))};
                    }""", ref["path"])
                    assert data == dict(size=ref["size"], hash=ref["sha256"], manifest=batch["manifest"])
                    assert requests.count(("GET", url + ref["path"])) == 1
                fixed = {url + path for path in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css")}
                fixed.update(url + ref["path"] for ref in refs)
                prefix = url + f'generations/{root["generation"]}/pages/'
                assert requests.count(("GET", url + "catalog-v1.json")) == 1
                assert all(method == "GET" and (target in fixed or target.startswith(prefix)) for method, target in requests)

            # Correct page hashes are not enough to substitute packed rows
            # under an existing selected native cut.
            tampered = json.loads(head_bytes)
            [shard] = tampered["indexes"]["run"]
            index = json.loads((docroot / shard["ref"]["path"]).read_bytes())
            [row] = index["data"]
            detail = json.loads((docroot / row["detail"]["path"]).read_bytes())
            detail["data"]["packed_history"][0]["outcomes"][0]["outcome_digest"] = "sha256:" + "0" * 64
            row["detail"] = write_member(docroot, tampered["generation"], "pages", detail)
            shard["ref"] = write_member(docroot, tampered["generation"], "pages", index)
            try:
                install_pointer(json.dumps(tampered).encode())
                page, requests = open_view(tampered)
                page.get_by_label("Collection").select_option("run")
                page.get_by_label("Exact ID").fill(expected["run"])
                page.get_by_role("button", name="Find").click()
                page.get_by_role("button", name=f'{expected["run"]} — {expected["run"]}', exact=True).click()
                expect(page.locator("#status")).to_have_text(UNAVAILABLE)
                expect(page.get_by_role("heading", name="Verified packed outcomes")).to_have_count(0)
                allowed = {url + name for name in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css")}
                allowed.update(url + ref["path"] for ref in [shard["ref"], row["detail"], *tampered["archives"]])
                assert set(requests) == {("GET", path) for path in allowed}
            finally:
                install_pointer(head_bytes)
    print("Installed PostgreSQL static catalog: original and compact generations reopened over GET-only replay")


if __name__ == "__main__":
    main()
