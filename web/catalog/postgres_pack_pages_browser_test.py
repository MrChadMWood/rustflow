"""Installed PostgreSQL archive compaction across independent pack pages."""

import argparse
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

from browser_test import server
from ordinary_ancestry_browser_test import HEAD, READER, member, provision_reader
from playwright.sync_api import expect, sync_playwright
from postgres_preview import Journey, POSTGRES_IMAGE

DB = "catalog_pack_pages"
RUN = "local-preview-v1"
PAGE_ERROR = "HISTORY_PACK_PAGE_UNAVAILABLE"


def private_json(path, value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    path.touch(mode=0o600)
    path.write_bytes(data)
    return path


def digest(body):
    return "sha256:" + hashlib.sha256(body).hexdigest()


def plan_page(directory, pins, next_page):
    data = json.dumps(dict(version=1, manifests=pins, next=next_page), separators=(",", ":")).encode()
    page = digest(data)
    path = directory / f"page-{page[7:]}.json"
    path.touch(mode=0o600, exist_ok=False)
    path.write_bytes(data)
    return page, path


def run_cli(journey, *args, error=None):
    out = journey.command(
        " ".join(map(str, args[:2])), [journey.flow, *args], code=2 if error else 0, error=error,
    )
    if error:
        assert not out
        return
    return json.loads(out)


def publish(journey, row_limits):
    root = journey.root
    journey.sql("postgres", f"CREATE DATABASE {DB}")
    source = root / "history_tasks.py"
    # Old-route-only fixture: PostgreSQL history export, its archive and pack
    # pages read the PreviewStore route's outbox. Every plan now runs on the
    # execution engine (whose outbox `rflow history export-engine` exports),
    # so the fixture uses the old command form that only the PreviewStore route
    # admits: a first run pinned to a `provision-postgres` deployment
    # (`--expect-incarnation`), which needs the artifact root and a managed
    # JSON object (`output_codec`) on one task.
    # Stage 8 ports these readers to the engine.
    source.write_text(
        "from rflow.local import task\n"
        "@task(output_codec='json')\ndef item_00():\n    return 0\n"
        + "".join(f"@task\ndef item_{i:02d}():\n    return {i}\n" for i in range(1, 64)))
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    provisioned = json.loads(journey.command(
        "provision", [journey.flow, "provision-postgres", "--artifact-root", cas], env=journey.flow_env(DB)))
    journey.command("accept 64 ordinary tasks",
                    [journey.flow, "run", "--postgres", source, "--workers", "2", "--artifact-root", cas,
                     "--expect-incarnation", provisioned["incarnation"]],
                    env=journey.flow_env(DB))
    source.unlink()
    columns = journey.sql(DB, "SELECT namespace, incarnation FROM flow_native_v1.deployment").strip().split("|")
    namespace, incarnation = columns
    uid = provision_reader(journey, (DB,), tables=None)
    journey.sql(DB, f"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO {READER}")
    endpoint = dict(version=1, namespace=namespace, socket_dir=str(journey.socket),
                    socket_owner_uid=uid, port=5432, database=DB)
    archive = root / "archive"
    plan = root / "plan"
    http = root / "http"
    for directory in (archive, plan, http):
        directory.mkdir(mode=0o700)
    owner = private_json(root / "owner.json", dict(endpoint, owner_role="postgres",
                                                  incarnation=incarnation, archive=str(archive)))
    run_cli(journey, "history", "enroll-postgres", owner)
    journey.sql(DB, f"GRANT SELECT ON flow_native_v1.history_local_archive TO {READER}")

    def export(limit):
        result = run_cli(journey, "history", "export-next-postgres", owner, "--limit", str(limit))
        assert result["status"] == "acknowledged"
        return result["manifest"]

    pins = [export(limit) for limit in row_limits]

    def metadata(pin):
        body = (archive / pin["path"]).read_bytes()
        assert digest(body) == pin["sha256"] and len(body) == pin["size"]
        return json.loads(body)

    manifest = {pin["path"]: metadata(pin) for pin in pins}
    assert [len(manifest[pin["path"]]["member_ids"]) for pin in pins] == row_limits
    small = private_json(root / "small.json", dict(manifests=pins[:2]))
    started = time.perf_counter()
    low = run_cli(journey, "history", "pack-postgres", owner, small)
    low_ms = (time.perf_counter() - started) * 1000
    ordered = sorted(pins, key=lambda pin: pin["path"])
    pages = []
    next_page = None
    for offset in reversed(range(0, len(pins), 4)):
        selection = ordered[offset:offset + 4]
        next_page, path = plan_page(plan, selection, next_page)
        pages.insert(0, (next_page, path, selection))

    def pack(page, *, error=None):
        return run_cli(journey, "history", "pack-postgres-page", owner, plan, page, error=error)

    first = pack(pages[0][0])
    late = export(64 - sum(row_limits))
    assert late not in pins and run_cli(journey, "history", "export-next-postgres", owner,
                                        "--limit", "1")["status"] == "no_work"
    later_path = pages[2][1]
    later_raw = later_path.read_bytes()
    later_path.write_bytes(b"corrupt later page")
    assert pack(first["page"]) == first  # no walk across the remaining history
    pack(first["next"], error=PAGE_ERROR)  # the immediate continuation is unavailable
    later_path.write_bytes(later_raw)
    overlap, _ = plan_page(plan, pages[0][2], pages[0][0])
    pack(overlap, error=PAGE_ERROR)

    views, reports, packed_ms = [], [], []
    cursor = first["page"]
    for i, (page, _, selection) in enumerate(pages):
        assert cursor == page
        started = time.perf_counter()
        report = pack(cursor)
        packed_ms.append((time.perf_counter() - started) * 1000)
        assert report["manifests"] == selection and report["page"] == page
        assert report["removal_authority"] is False
        assert 0 < report["layout"]["size"] <= 256 * 1024 and 0 < report["parquet"]["size"] <= 1024 * 1024
        assert late not in report["manifests"]
        reports.append(report)
        cursor = report["next"]

        destination = http / str(i) / "catalog"
        destination.mkdir(mode=0o700, parents=True)
        batch_pins = [dict(batch_id=manifest[pin["path"]]["batch_id"], manifest=pin) for pin in selection]
        request = dict(endpoint, reader_role=READER, deployment_incarnation=incarnation, run=RUN, assets=[],
                       archive=dict(root=str(archive), batches=batch_pins))
        profile = root / "reader.json"
        run_cli(journey, "catalog", "export-postgres", private_json(profile, request), destination)
        original = (destination / HEAD).read_bytes()
        request["archive"]["packed_layout"] = report["layout"]
        run_cli(journey, "catalog", "export-postgres", private_json(profile, request), destination)
        compact = (destination / HEAD).read_bytes()
        retained = run_cli(journey, "history", "inspect-retention-postgres", profile, destination)
        assert retained["removal_authority"] is False
        assert retained["head"]["pack"] == {key: report[key] for key in ("layout", "parquet")}
        assert retained["previous"]["root"]["sha256"] == digest(original)
        if i == 0:
            request["archive"]["batches"] = [*batch_pins[:-1], dict(
                batch_id=metadata(late)["batch_id"], manifest=late)]
            run_cli(journey, "catalog", "export-postgres", private_json(profile, request), destination,
                    error="CATALOG_ARCHIVE_UNAVAILABLE")
            assert (destination / HEAD).read_bytes() == compact
        views.append((destination, original, compact))
    assert cursor is None and reports[0] == first and pack(reports[-1]["page"]) == reports[-1]
    assert [pin for report in reports for pin in report["manifests"]] == ordered
    offline = archive.rename(root / "offline-archive")
    print(json.dumps(dict(
        ack_count=len(pins), pack_count=len(reports), rows=sum(row_limits), late_rows=64 - sum(row_limits),
        original_bytes=sum(pin["size"] + manifest[pin["path"]]["parquet"]["size"] for pin in pins),
        low_volume=dict(rows=sum(row_limits[:2]), layout_bytes=low["layout"]["size"],
                        parquet_bytes=low["parquet"]["size"], cli_ms=round(low_ms, 1)),
        packs=[dict(rows=sum(len(manifest[pin["path"]]["member_ids"]) for pin in report["manifests"]),
                    layout_bytes=report["layout"]["size"], parquet_bytes=report["parquet"]["size"],
                    cli_ms=round(ms, 1)) for report, ms in zip(reports, packed_ms, strict=True)],
    )), flush=True)
    return http, offline, views, reports, {event for item in manifest.values() for event in item["member_ids"]}


def reopen(journey, offline, reports, expected):
    root = journey.root
    compact = root / "detached-packs"
    compact.mkdir(mode=0o700)
    observed = set()
    typed_views = []
    for report in reports:
        rows = {}
        for pin in report["manifests"]:
            original = run_cli(journey, "history", "inspect-batch", offline,
                               private_json(root / "batch-pin.json", pin), "--run", RUN)
            assert original["status"] == "verified" and original["manifest"] == pin
            rows[original["batch_id"]] = original["events"]
        for key in ("layout", "parquet"):
            path = report[key]["path"]
            shutil.copyfile(offline / path, compact / path)
        packed = run_cli(journey, "history", "inspect-pack", compact,
                         private_json(root / "layout-pin.json", report["layout"]),
                         private_json(root / "pack-pins.json", dict(manifests=report["manifests"])), "--run", RUN)
        assert packed["status"] == "verified"
        assert {group["batch_id"]: group["events"] for group in packed["groups"]} == rows
        for event in (event for group in rows.values() for event in group):
            assert event["event_id"] not in observed
            observed.add(event["event_id"])
        typed_views.append(packed["groups"])
    assert observed == expected
    return typed_views


def browse(http, views, groups):
    with server(http) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            for i, ((directory, original, compact), packed) in enumerate(zip(views, groups, strict=True)):
                base = url.removesuffix("catalog/") + f"{i}/catalog/"
                opened = []
                pointer = directory / HEAD
                try:
                    for raw in (original, compact):
                        pointer.write_bytes(raw)
                        cut = json.loads(raw)
                        page = browser.new_page()
                        requests = []
                        page.on("request", lambda request, seen=requests: seen.append((request.method, request.url)))
                        page.goto(base)
                        expect(page.locator("#snapshot")).to_contain_text(cut["generation"])
                        opened.append((cut, page, requests))
                finally:
                    pointer.write_bytes(compact)
                for cut, page, requests in opened:
                    page.get_by_label("Collection").select_option("run")
                    page.get_by_label("Exact ID").fill(RUN)
                    page.get_by_role("button", name="Find").click()
                    page.get_by_role("button", name=f"{RUN} — {RUN}", exact=True).click()
                    expect(page.locator("#status")).to_contain_text(cut["generation"])
                    [index] = cut["indexes"]["run"]
                    [row] = member(directory, index["ref"])
                    refs = [index["ref"], row["detail"]]
                    if cut.get("packed_layout"):
                        expect(page.get_by_role("heading", name="Verified packed outcomes")).to_be_visible()
                        items = page.locator("#detail > ul > li")
                        expect(items).to_have_count(len(packed))
                        for item, group in zip(items.all(), packed, strict=True):
                            expect(item.locator("strong")).to_have_text(group["batch_id"])
                            expect(item.locator("dt:text-is('Event') + dd")).to_have_text([
                                event["event_id"] for event in group["events"]])
                        refs += cut["archives"]
                    else:
                        expect(page.locator("h3:text-is('Attempts') + ul > li")).to_have_count(64)
                        for ref in cut["archives"]:
                            actual = page.evaluate("""async path => {
                                const bytes = await (await fetch(path)).arrayBuffer();
                                const hash = await crypto.subtle.digest("SHA-256", bytes);
                                return Array.from(new Uint8Array(hash), b => b.toString(16).padStart(2, "0")).join("");
                            }""", ref["path"])
                            assert actual == ref["sha256"]
                        refs += cut["archives"]
                    allowed = {base + name for name in ("", HEAD, "catalog.js", "source.js", "catalog.css")}
                    allowed.update(base + ref["path"] for ref in refs)
                    assert set(requests) == {("GET", path) for path in allowed}
                    assert requests.count(("GET", base + HEAD)) == 1
                    page.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rf-pg-pack-pages-") as temp:
        journey = Journey(Path(temp).resolve(), Path(shutil.which("docker") or "docker"))
        journey.install(args.wheel.resolve(strict=True))
        with journey.server(POSTGRES_IMAGE):
            http, offline, views, reports, expected = publish(journey, [1, 1, *([3] * 18)])
        journey.command("PostgreSQL is removed", [*journey.docker, "inspect", journey.name], code=1)
        browse(http, views, reopen(journey, offline, reports, expected))
    print("PASS installed PostgreSQL exact pack pages and stopped original/compact typed and GET-only views")
