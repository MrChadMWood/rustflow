"""Publish the installed PostgreSQL ordered merge at its held and confirmed cuts."""

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import tempfile

from browser_test import server
from native_consumption_browser_test import read_generation
from ordinary_ancestry_browser_test import HEAD, READER, UNAVAILABLE, provision_reader
from ordinary_postgres_orders_merge import DATABASE, journey
from postgres_preview import Journey
from playwright.sync_api import expect, sync_playwright

MERGE = "local-postgres-stock-orders-merge-v1"
AUDIT = "local-postgres-stock-orders-inbox-v1"


def pin(deployment, kind, facts):
    target, capture, status = facts
    if status["status"] == "held":
        fence = status["fence"]
        expected = dict(kind="held", generation=status["hold_generation"])
    else:
        accepted = status["receipt"]["completion"]
        fence = accepted["fence"]
        expected = dict(kind="accepted", commit=accepted["commit"])
    [materialization] = capture["materializations"]
    return dict(
        scope=dict(namespace=deployment["namespace"], target=kind, consumer=kind,
                   target_incarnation=target["target_incarnation"], generation=1),
        invocation=fence["invocation"], attempt=fence["attempt"], expected=expected,
        producer_commit=capture["receipt"]["completion"]["commit"], materialization=materialization,
    )


def publisher(pg, directory, cuts):
    profile_path = pg.root / "ordered-catalog.json"
    profile_path.touch(mode=0o600)

    def publish(deployment, original, audit, empty, changed, offline):
        first = not cuts
        uid = provision_reader(pg, (DATABASE,), tables=None) if first else pg.root.stat().st_uid
        profile = dict(
            version=1, database=DATABASE, socket_dir=str(pg.socket), socket_owner_uid=uid,
            port=5432, reader_role=READER, namespace=deployment["namespace"],
            deployment_incarnation=deployment["incarnation"], run=MERGE, assets=[],
            ordered_consumption=dict(
                original=pin(deployment, MERGE, original), audit=pin(deployment, AUDIT, audit),
                changed=pin(deployment, MERGE, changed) if changed else None,
                completed_empty=empty["receipt"]["completion"]["commit"],
            ),
        )

        def export(request, *, refused=False):
            profile_path.write_text(json.dumps(request), encoding="utf-8")
            return pg.command("publish exact PostgreSQL ordered cut", [
                pg.flow, "catalog", "export-postgres", profile_path, directory,
            ], code=2 if refused else 0, error=UNAVAILABLE if refused else None)

        moved = []
        try:
            for path in offline:
                moved.append((path, path.rename(path.with_suffix(".offline"))))
            assert not (pg.root / "capture/cas").exists()
            assert not list(pg.root.glob("source-*.json"))
            before = pg.snapshot(DATABASE)
            reply = json.loads(export(profile))
            cuts.append(reply["generation"])
            sealed = {path: path.read_bytes() for path in directory.rglob("*") if path.is_file()}
            for key, replacement in (
                ("attempt", audit[2]["receipt"]["completion"]["fence"]["attempt"]),
                ("scope", profile["ordered_consumption"]["audit"]["scope"]),
                ("materialization", "materialization:sha256:" + "0" * 64),
            ):
                bad = deepcopy(profile)
                bad["ordered_consumption"]["original"][key] = replacement
                assert not export(bad, refused=True)
            bad = deepcopy(profile)
            bad["ordered_consumption"]["completed_empty"] = profile["ordered_consumption"]["original"]["producer_commit"]
            assert not export(bad, refused=True)
            assert {path: path.read_bytes() for path in directory.rglob("*") if path.is_file()} == sealed
            assert pg.snapshot(DATABASE) == before
        finally:
            for path, hidden in reversed(moved):
                hidden.rename(path)

    return publish


def browse(directory, cuts):
    first, second = cuts
    active = directory / HEAD
    confirmed_head = active.read_bytes()
    old_root, old_run, old_paths = read_generation(directory, publisher_lock=True, sealed=first, sibling=second)
    new_root, new_run, new_paths = read_generation(directory, publisher_lock=True, sibling=first)
    original = old_run["postgres_ordered"]["original"]
    confirmed = new_run["postgres_ordered"]["original"]
    assert old_root["generation"] == first and new_root["generation"] == second
    assert old_root["native"]["read_cut"] != new_root["native"]["read_cut"]
    assert original["attempt"] == confirmed["attempt"] and original["epoch"] == confirmed["epoch"]
    assert original["input"] == dict(confirmed["input"], retained_confirmation=None)
    assert old_run["postgres_ordered"]["audit"] == new_run["postgres_ordered"]["audit"]
    assert old_run["postgres_ordered"]["changed"] is None
    held_head = (directory / "generations" / first / "root.json").read_bytes()

    def serve_head(body):
        staged = directory.parent / "next-root.json"
        staged.write_bytes(body)
        staged.replace(active)

    serve_head(held_head)

    with server(directory.parent) as url, sync_playwright() as pw:
        with pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            for root, run, paths in ((old_root, old_run, old_paths), (new_root, new_run, new_paths)):
                page = browser.new_page()
                allowed = {"", HEAD, "catalog.css", "catalog.js", "source.js", *paths}
                requests = []

                def get_only(route):
                    request = route.request
                    requests.append((request.method, request.url))
                    if request.method == "GET" and request.url in {url + path for path in allowed}:
                        route.continue_()
                    else:
                        route.abort()

                page.route("**/*", get_only)
                page.goto(url)
                expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
                if root is old_root:
                    serve_head(confirmed_head)
                page.get_by_label("Collection").select_option("run")
                page.get_by_label("Exact ID").fill(MERGE)
                page.get_by_role("button", name="Find").click()
                page.get_by_role("button", name=f"{MERGE} — {MERGE}", exact=True).click()
                expect(page.locator("#status")).to_have_text(f'Showing run {MERGE} in generation {root["generation"]}.')
                section = page.get_by_role("region", name="Exact PostgreSQL ordered deliveries")
                effect = section.get_by_role("region", name="Original merge")
                audit = section.get_by_role("region", name="Independent audit")
                changed = section.get_by_role("region", name="Changed successor")
                expect(effect).to_contain_text(original["attempt"])
                expect(effect).to_contain_text(original["input"]["materialization"])
                expect(effect).to_contain_text(original["scope"]["target_incarnation"])
                expect(audit).to_contain_text(original["input"]["materialization"])
                expect(audit).not_to_contain_text(original["scope"]["target_incarnation"])
                expect(audit).to_contain_text("Confirmed changed effect")
                if root is old_root:
                    expect(effect).to_contain_text("Held; destination outcome unknown")
                    expect(effect.locator("dt:text-is('Hold generation') + dd")).to_have_text(original["hold_generation"])
                    expect(effect).not_to_contain_text(confirmed["input"]["retained_confirmation"]["commit"])
                    expect(changed).to_have_count(0)
                else:
                    expect(effect).to_contain_text("Confirmed no-op")
                    expect(effect.locator("dt:text-is('Changed rows') + dd")).to_have_text("0")
                    expect(effect.locator("dt:text-is('Output materialization') + dd")).to_have_text("None recorded")
                    expect(effect).to_contain_text(confirmed["input"]["retained_confirmation"]["commit"])
                    expect(effect).to_contain_text(confirmed["effect"]["receipt_digest"])
                    expect(changed.locator("dt:text-is('Changed rows') + dd")).to_have_text("1")
                    expect(changed).to_contain_text(run["postgres_ordered"]["changed"]["input"]["materialization"])
                expect(section).to_contain_text("did not consume earlier backlog")
                expect(section).to_contain_text(run["postgres_ordered"]["completed_empty"]["commit"])
                expect(section.get_by_role("button")).to_have_count(0)
                expect(section.get_by_role("link")).to_have_count(0)
                expect(page.get_by_role("region", name="Supplied asset-version lineage")).to_have_count(0)
                assert all(method == "GET" and uri in {url + path for path in allowed} for method, uri in requests)
                assert all(("GET", url + path) in requests for path in paths)
                page.close()
    assert (directory / "generations" / first / "root.json").read_bytes() == held_head
    assert (directory / "generations" / second / "root.json").read_bytes() == confirmed_head


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    docker = shutil.which("docker")
    assert docker
    with tempfile.TemporaryDirectory(prefix="rf-pg-ordered-catalog-") as temp:
        with tempfile.TemporaryDirectory(prefix="rf-pg-orders-") as work:
            pg = Journey(Path(work).resolve(), docker)
            catalog = Path(temp) / "catalog"
            catalog.mkdir(mode=0o700)
            cuts = []
            with pg.server(args.image):
                journey(pg.root, args.wheel.resolve(strict=True), pg, publish=publisher(pg, catalog, cuts))
        assert not pg.root.exists()
        browse(catalog, cuts)
    print("PASS installed PostgreSQL ordered held/no-op/changed/audit catalog, stopped exact GET")


if __name__ == "__main__":
    main()
