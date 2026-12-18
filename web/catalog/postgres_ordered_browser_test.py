"""Publish the installed PostgreSQL ordered merge at its held and confirmed cuts."""

import argparse
from contextlib import closing
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile

from browser_test import server
from native_consumption_browser_test import browse as browse_negative, read_generation, reseal_run_detail
from ordinary_ancestry_browser_test import HEAD, READER, UNAVAILABLE, provision_reader
from incremental_capture import digest
from ordinary_postgres_ordered_inbox import copy_inbox
from ordinary_postgres_orders_merge import DATABASE, journey
from postgres_preview import Journey
from playwright.sync_api import expect, sync_playwright

MERGE = "local-postgres-stock-orders-merge-v1"
AUDIT = "local-postgres-stock-orders-inbox-v1"
SQL = """INSERT INTO orders VALUES (1, ?1)
         ON CONFLICT(id) DO UPDATE SET body = excluded.body
         WHERE orders.body IS NOT excluded.body"""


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


def publisher(pg, directory, cuts, target_observations):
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
        reopened_merge = None
        try:
            for path in offline:
                moved.append((path, path.rename(path.with_suffix(".offline"))))
            assert not (pg.root / "capture/cas").exists()
            assert not list(pg.root.glob("source-*.json"))
            before = pg.snapshot(DATABASE)
            if changed:
                # The stock journey moved the main file to prove offline
                # native replay. Rejoin its unchanged WAL at the original name.
                offline_target = pg.root / "offline-merge.sqlite"
                target = offline_target.rename(pg.root / "merge.sqlite")
                reopened_merge = (target, offline_target)
                wal = target.with_suffix(".sqlite-wal")
                target_before = {path: path.read_bytes() for path in (target, wal) if path.exists()}
                profile["ordered_merge_destination"] = str(target)
                with closing(sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)) as db:
                    for count, facts in enumerate((original, changed)):
                        [(schema, version, prior, body, source, reader, confirmation)] = db.execute("""
                            SELECT m.target_schema, m.target_version, m.before_body, m.after_body,
                                   m.source_schema, m.reader, t.confirmation
                            FROM inbox_order_merge m JOIN inbox_terminal t USING (operation)
                            WHERE m.before_body IS NOT NULL AND m.changed_rows = ?
                        """, [count]).fetchall()
                        assert json.loads(confirmation)["applied"] == facts[1]["materializations"]
                        assert version == digest(body)
                        target_observations.append(dict(
                            target_schema=schema, target_version=version, prior_target_version=digest(prior),
                            source_schema=source, reader=reader, branch="update" if count else "retain",
                        ))
                assert target_observations[0]["target_schema"] == target_observations[1]["target_schema"]
                assert target_observations[0]["target_version"] != target_observations[1]["target_version"]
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
            if not changed:
                assert not export(dict(profile, ordered_merge_destination=str(moved[0][1])), refused=True)
            else:
                # A different valid inbox, absent retained evidence, and
                # crossed tool inputs must all refuse before publishing.
                damaged = [
                    copy_inbox(target, pg.root / "crossed-version.sqlite", """
                        UPDATE inbox_order_merge SET target_version =
                            (SELECT target_version FROM inbox_order_merge WHERE changed_rows = 0)
                        WHERE operation = (SELECT operation FROM inbox_order_merge WHERE changed_rows = 1
                            AND before_body IS NOT NULL)
                    """),
                    copy_inbox(target, pg.root / "missing-effect.sqlite",
                               "DELETE FROM inbox_order_merge WHERE changed_rows = 0"),
                    copy_inbox(target, pg.root / "crossed-schema.sqlite", """
                        UPDATE inbox_order_merge SET target_schema = source_schema WHERE changed_rows = 0
                    """),
                    copy_inbox(target, pg.root / "corrupt-prior.sqlite", """
                        UPDATE inbox_order_merge SET before_body =
                            CAST(REPLACE(CAST(before_body AS TEXT), '"currency":null', '"currency":"JPY"') AS BLOB)
                        WHERE changed_rows = 1 AND before_body IS NOT NULL
                    """),
                ]
                for path in [moved[0][1], pg.root / "second-merge.sqlite", pg.root / "missing.sqlite", *damaged]:
                    assert not export(dict(profile, ordered_merge_destination=str(path)), refused=True)
                assert all(path.read_bytes() == data for path, data in target_before.items())
                assert all(os.fsencode(target) not in data for data in sealed.values())
            assert {path: path.read_bytes() for path in directory.rglob("*") if path.is_file()} == sealed
            assert pg.snapshot(DATABASE) == before
        finally:
            if reopened_merge is not None:
                reopened_merge[0].rename(reopened_merge[1])
            for path, hidden in reversed(moved):
                hidden.rename(path)

    return publish


def keep_reader_socket_private(pg):
    """Restart the persistent fixture server with the reader's socket rules.

    The published reader requires an owner-private socket directory, but the
    container's server must be able to recreate its socket after a crash.
    """
    crash_and_reopen = pg.crash_and_reopen

    def reopen():
        private = pg.socket.stat().st_mode & 0o777 == 0o700
        if private:
            pg.socket.chmod(0o777)
        crash_and_reopen()
        if private:
            uid = pg.root.stat().st_uid
            pg.socket.chmod(0o700)
            pg.command("privatize reopened fixture socket", [
                *pg.docker, "exec", pg.name, "sh", "-ec",
                f"chown {uid} /run/rustflow/.s.PGSQL.5432 && chmod 0700 /run/rustflow/.s.PGSQL.5432",
            ])

    pg.crash_and_reopen = reopen


def browse(directory, cuts, target_observations):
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
    for point, expected in zip((confirmed, new_run["postgres_ordered"]["changed"]), target_observations, strict=True):
        observation = dict(point["effect"]["target_observation"])
        recipe = observation.pop("transform")
        assert observation == expected
        assert recipe["sql"] == SQL and recipe["dialect"] == "SQLite"
    assert "target_observation" not in new_run["postgres_ordered"]["audit"]["effect"]
    held_head = (directory / "generations" / first / "root.json").read_bytes()

    def crossed_effect(run):
        ordered = run["postgres_ordered"]
        old = ordered["original"]["effect"]["target_observation"]
        # Cross only the two version pins: the substituted branch still
        # correctly describes an update, and the native outcome is unchanged.
        changed = ordered["changed"]["effect"]["target_observation"]
        changed["prior_target_version"], changed["target_version"] = changed["target_version"], old["target_version"]

    def substituted_recipe(run):
        recipe = run["postgres_ordered"]["changed"]["effect"]["target_observation"]["transform"]
        recipe["sql"] = "SELECT 1"

    def held_with_receipt(run):
        run["postgres_ordered"]["original"]["effect"] = confirmed["effect"]

    refused = []
    for name, generation, mutate in (
        ("crossed-effect", second, crossed_effect),
        ("substituted-recipe", second, substituted_recipe),
        ("held-with-receipt", first, held_with_receipt),
    ):
        forged = directory.parent / name / "catalog"
        sibling = first if generation == second else second
        shutil.copytree(directory, forged, ignore=shutil.ignore_patterns(sibling))
        (forged / HEAD).write_bytes((forged / "generations" / generation / "root.json").read_bytes())
        root, _, paths = reseal_run_detail(forged, mutate)
        refused.append((name, root, paths))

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
                expect(audit.get_by_text("SQL statement", exact=True)).to_have_count(0)
                if root is old_root:
                    expect(effect).to_contain_text("Held; destination outcome unknown")
                    expect(effect.locator("dt:text-is('Hold generation') + dd")).to_have_text(original["hold_generation"])
                    expect(effect).not_to_contain_text(confirmed["input"]["retained_confirmation"]["commit"])
                    expect(changed).to_have_count(0)
                    expect(effect.get_by_text("Historical target row version")).to_have_count(0)
                    expect(effect.locator("dt:text-is('Native transform provenance') + dd")).to_have_text("Unknown")
                    expect(effect.get_by_text("SQL statement", exact=True)).to_have_count(0)
                else:
                    expect(effect).to_contain_text("Confirmed no-op")
                    expect(effect.locator("dt:text-is('Changed rows') + dd")).to_have_text("0")
                    expect(effect.locator("dt:text-is('Output materialization') + dd")).to_have_text("None recorded")
                    expect(effect).to_contain_text(confirmed["input"]["retained_confirmation"]["commit"])
                    expect(effect).to_contain_text(confirmed["effect"]["receipt_digest"])
                    expect(changed.locator("dt:text-is('Changed rows') + dd")).to_have_text("1")
                    expect(changed).to_contain_text(run["postgres_ordered"]["changed"]["input"]["materialization"])
                    for region, observed in zip((effect, changed), target_observations, strict=True):
                        expect(region.locator("dt:text-is('Historical target schema digest') + dd")).to_have_text(
                            observed["target_schema"])
                        expect(region.locator("dt:text-is('Historical target row version') + dd")).to_have_text(
                            observed["target_version"])
                        expect(region.locator("dt:text-is('Prior target row version') + dd")).to_have_text(
                            observed["prior_target_version"])
                        expect(region.locator("dt:text-is('SQL dialect') + dd")).to_have_text("SQLite")
                        expect(region.locator("dt:text-is('SQL statement') + dd")).to_have_text(SQL)
                        expect(region.locator("dt:text-is('Match influences') + dd")).to_contain_text("input.order")
                        expect(region.locator("dt:text-is('Filter influences') + dd")).to_contain_text("bytes differ")
                    expect(effect.locator("dt:text-is('Native merge branch') + dd")).to_have_text("Retained existing row")
                    expect(changed.locator("dt:text-is('Native merge branch') + dd")).to_have_text("Updated")
                    expect(effect.locator("dt:text-is('Direct value derivations') + dd")).to_have_text(
                        "No value written; the prior orders.body was retained.")
                    expect(changed.locator("dt:text-is('Direct value derivations') + dd")).to_have_text(
                        "input.order → orders.body.order_id; input.units → orders.body.units; "
                        "input.currency → orders.body.currency")
                expect(section).to_contain_text("did not consume earlier backlog")
                expect(section).to_contain_text(run["postgres_ordered"]["completed_empty"]["commit"])
                expect(section.get_by_role("button")).to_have_count(0)
                expect(section.get_by_role("link")).to_have_count(0)
                expect(page.get_by_role("region", name="Supplied asset-version lineage")).to_have_count(0)
                assert all(method == "GET" and uri in {url + path for path in allowed} for method, uri in requests)
                assert all(("GET", url + path) in requests for path in paths)
                page.close()
            for name, root, paths in refused:
                browse_negative(browser, url.removesuffix("catalog/") + f"{name}/catalog/",
                                MERGE, root, None, paths, mixed=True)
    assert (directory / "generations" / first / "root.json").read_bytes() == held_head
    assert (directory / "generations" / second / "root.json").read_bytes() == confirmed_head


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument(
        "--worked-case", action="store_true",
        help="R32-J: capture through retained schedule wakes, keep the held merge across lease "
             "expiry, a PostgreSQL restart and refused repeats, then publish the same two cuts",
    )
    args = parser.parse_args()
    docker = shutil.which("docker")
    assert docker
    with tempfile.TemporaryDirectory(prefix="rf-pg-ordered-catalog-") as temp:
        with tempfile.TemporaryDirectory(prefix="rf-pg-orders-") as work:
            pg = Journey(Path(work).resolve(), docker)
            catalog = Path(temp) / "catalog"
            catalog.mkdir(mode=0o700)
            cuts = []
            target_observations = []
            if args.worked_case:
                keep_reader_socket_private(pg)
            with pg.server(args.image, persistent=args.worked_case):
                journey(pg.root, args.wheel.resolve(strict=True), pg,
                        publish=publisher(pg, catalog, cuts, target_observations),
                        scheduled=args.worked_case, restart_held=args.worked_case,
                        once_cases=args.worked_case)
        assert not pg.root.exists()
        browse(catalog, cuts, target_observations)
    variant = " from scheduled capture with a restarted, unrepeatable hold" if args.worked_case else ""
    print("PASS ordered held/no-op/changed/audit catalog with native SQLite merge provenance, "
          f"stopped exact GET{variant}")


if __name__ == "__main__":
    main()
