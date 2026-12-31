"""Browse sources, consumers and imported lineage with RustFlow stopped.

Usage: CATALOG_BROWSER_PYTHON -B web/app/tests/capture_readers_test.py WHEEL [--postgres] [--evidence DIR]

The exact wheel, in a fresh virtual environment, runs the installed capture
readers journey (tests/installed/engine_capture_readers.py) on SQLite or a
disposable socket-only PostgreSQL 16.4 deployment: a source ``orders`` with
three batch polls and an empty poll that reported a new schema, a consumer
``load.apply.batches`` that confirmed two versions in one operation and
skipped a third, and the lineage import ``vendor`` with an outside
producer's START and COMPLETE (SQL job facet, DIRECT and INDIRECT column
lineage, a custom branch facet). Its ``rflow catalog export-workspace`` (or
``export-workspace-postgres``) generation is then served from a plain static
GET server with the deployment database, the source inbox and the import
directory offline (PostgreSQL stopped). Chromium opens the Capture view:
the source's four polls newest first and its two reported schemas with
their fields, the consumer's confirmed and skipped versions with the
operation's changed rows, the asset page's materializations listing the
consumer, and the import's two events with their exact text and its claims:
the SQL query, DIRECT and INDIRECT kept apart, the custom facet kept raw,
and the note that an imported event is never native authority.
"""

import argparse
import os
import shutil
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from playwright.sync_api import expect, sync_playwright

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
import browser_test  # noqa: E402
import engine_capture_readers as readers  # noqa: E402
from postgres_preview import Journey  # noqa: E402
from read_model import Export  # noqa: E402


def visit(s, hash_):
    s.page.goto("about:blank")
    s.goto(hash_)


def browse(catalog, evidence, label):
    ex = Export(catalog)
    [source] = ex.collection("sources")
    [consumer] = ex.collection("consumers")
    [imported] = ex.collection("lineage_imports")
    polls = ex.related(source, "polls")
    applications = ex.related(consumer, "applications")
    with browser_test.server(catalog) as (base, seen), sync_playwright() as pw:
        s = browser_test.Session(pw, base, seen, evidence, label)
        page = s.page
        try:
            main = page.locator("main")
            visit(s, "#/capture")
            browser_test.wait_ready(page, "Capture")
            expect(main).to_contain_text("orders")
            table = page.locator("table.polls")
            expect(table.locator("tbody tr")).to_have_count(4)
            for row, poll in zip(range(4), polls):
                cells = table.locator("tbody tr").nth(row)
                expect(cells.locator("td").first).to_have_text(str(poll["revision"]))
                expect(cells).to_contain_text(poll["run"]["id"])
            expect(table.locator("tbody tr").nth(2)).to_contain_text("schema changed")
            history = page.locator("ol.schema-history li")
            expect(history).to_have_count(2)
            expect(history.nth(0)).to_contain_text("amount: int64")
            expect(history.nth(1)).to_contain_text("amount: double")
            s.shot("sources")

            visit(s, "#/capture?tab=consumers")
            browser_test.wait_ready(page, "Capture")
            expect(main).to_contain_text(readers.CONSUMER)
            given = page.locator("table.applications tbody tr")
            expect(given).to_have_count(3)
            expect(given.nth(0)).to_contain_text("operator")
            for row in (1, 2):
                expect(given.nth(row)).to_contain_text(applications[row]["run"]["id"])
                expect(given.nth(row).locator("td").nth(5)).to_have_text("3")
            s.shot("consumers")

            visit(s, "#/capture?tab=imports")
            browser_test.wait_ready(page, "Capture")
            expect(main).to_contain_text("never stand for a RustFlow run")
            events = page.locator("ul.occurrences li")
            expect(events).to_have_count(2)
            raw = [o["text"] for o in ex.related(imported, "occurrences")]
            for row, text in enumerate(raw):
                expect(events.nth(row).locator("pre")).to_have_text(text)
            claims = page.locator("ul.claims")
            expect(claims).to_contain_text(readers.QUERY)
            expect(claims).to_contain_text('"DIRECT"')
            expect(claims).to_contain_text('"INDIRECT"')
            # The opaque branch facet: a claim kept raw (UNKNOWN), its bytes
            # in the event's exact text above.
            expect(claims).to_contain_text('"name":"acme_branch"')
            expect(claims).to_contain_text('"support":"UNKNOWN"')
            expect(events.nth(1).locator("pre")).to_contain_text('"order":["write","retain"]')
            s.shot("imports")

            [asset] = [a for a in ex.collection("assets") if a["key"] == "raw:orders"]
            visit(s, f"#/assets/{quote(asset['id'], safe='')}")
            browser_test.wait_ready(page, "raw:orders")
            expect(main).to_contain_text(readers.CONSUMER)
            s.shot("asset")
            s.check_clean()
        finally:
            s.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--evidence", type=Path, help="keep screenshots here")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    backend = "PostgreSQL" if args.postgres else "SQLite"
    with tempfile.TemporaryDirectory(prefix="rf-capture-browser-") as temp:
        root = Path(temp).resolve()
        evidence = (args.evidence or root / "evidence").resolve()
        evidence.mkdir(parents=True, exist_ok=True)
        docker = shutil.which("docker") if args.postgres else None
        if args.postgres:
            assert docker is not None, "the PostgreSQL fixture needs Docker"
            assert len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "set TMPDIR to a shorter path"
        journey = Journey(root, docker)
        journey.install(wheel)
        with journey.server(args.image) if args.postgres else nullcontext():
            case = readers.Case(journey, args.postgres)
            ex = readers.run(case)
        # RustFlow stopped and every input offline: the deployment, the
        # source inbox and the import directory.
        for path in (case.root / "deployment.db", case.inbox, case.ol, case.project):
            if path.exists():
                path.rename(path.with_name(path.name + "-offline"))
        browse(ex.dir, evidence, f"capture-{backend.lower()}")
    print(f"PASS installed capture readers browser ({backend}): with RustFlow stopped and its inputs "
          "offline, the GET-only web app showed the source's polls and schema history, the consumer's "
          "confirmed and skipped versions, the asset's consumers, and the imported events' text and claims.")


if __name__ == "__main__":
    main()
