"""Browse the receipt lineage and impact of a stopped engine run.

Usage: CATALOG_BROWSER_PYTHON -B web/catalog/stopped_transitive_browser_test.py FLOW

The installed `rflow` runs the crisscross DAG on the execution engine and
`rflow catalog export-workspace` seals it (`receipt_journey` in
tests/installed/native_lineage_boundary.py checks the generation against
the engine's rows). With the database, source and artifact root offline,
Chromium on a plain GET-only server opens the run's **Task receipt lineage
and impact** card and follows the two DATA paths both ways, one hop at a
time. The open tab stays on its pinned generation when the head turns over
to a successor, and a missing body of that generation is an error, never a
read of the head or the successor. A fresh tab reads the successor, and a
crossed, misnamed or overlong path in the URL is refused.
"""

import argparse
import re
import sys
import tempfile
from pathlib import Path
from urllib.parse import quote, urlencode

from playwright.sync_api import expect, sync_playwright

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "tests" / "installed"))
sys.path.insert(0, str(HERE.parent / "app" / "tests"))
import browser_test  # noqa: E402
from native_lineage_boundary import EDGES, HEAD, RUN, receipt_journey  # noqa: E402
from read_model import Export  # noqa: E402

CARD = "Task receipt lineage and impact"
# The crisscross DAG's control-only predecessors: each consumer runs after
# the other path's task of the same level, without reading it.
CONTROL = {"Mid": "raw", "mid": "Raw", "Sink": "mid", "sink": "Mid"}
PATH_MAX = 16


def run_hash(incarnation, **params):
    return f"#/runs/{quote(RUN)}?" + urlencode({"d": incarnation, **params})


class Journey:
    def __init__(self, session, export, receipts):
        self.session, self.page = session, session.page
        self.generation = export.generation
        self.receipts = receipts
        self.card = self.page.locator("section.card", has=self.page.get_by_role("heading", name=CARD))

    def at(self, task, path, buttons, generation=None):
        card = self.card
        expect(card.get_by_role("status").filter(has_text="Showing receipt")).to_have_text(
            f"Showing receipt {task} in generation {generation or self.generation}.")
        expect(card.get_by_role("heading", name=f"{task} receipt", exact=True)).to_be_visible()
        expect(card).to_contain_text(f"Exact task path: {' / '.join(path)}")
        for pin in ("attempt", "commit", "outcome_id"):
            expect(card).to_contain_text(self.receipts[task][pin])
        # Only the supplied DATA inputs: the control predecessor and the
        # equal-byte, differently cased twin are not lineage.
        ups = sorted(p for p, c, _ in EDGES if c == task)
        downs = sorted(c for p, c, _ in EDGES if p == task)
        for producer, consumer, parameter in EDGES:
            if consumer == task:
                expect(card).to_contain_text(f"{producer} supplies {parameter}")
            if producer == task:
                expect(card).to_contain_text(f"{consumer} reads it as {parameter}")
        if task in CONTROL:
            expect(card).to_contain_text(f"Other predecessors, not lineage here: {CONTROL[task]} ")
        items = card.locator("ul.edge-list > li")
        expect(items).to_have_count(len(ups) + len(downs))
        follow = card.locator("button[aria-label^='Follow ']")
        expect(follow).to_have_count(len(buttons))
        assert [follow.nth(i).get_attribute("aria-label") for i in range(len(buttons))] == buttons

    def start(self, task):
        """A new start: the task's accepted attempt in the timeline."""
        self.page.get_by_role("button", name=re.compile(rf"^{task} attempt 1: ")).click()

    def follow(self, direction, task):
        self.card.get_by_role("button", name=f"Follow {direction} to {task}", exact=True).click()
        expect(self.card.get_by_role("heading", name=f"{task} receipt", exact=True)).to_be_focused()


def pinned(pw, base, seen, directory, export, receipts, successor, incarnation, evidence):
    """One tab from discovery through a head turnover and a lost body."""
    session = browser_test.Session(pw, base, seen, evidence, "receipt-lineage")
    page = session.page
    try:
        session.goto(run_hash(incarnation, task="Raw"))
        browser_test.wait_ready(page, RUN)
        j = Journey(session, export, receipts)
        expect(j.card).to_contain_text("not observed lineage or proof of actual reads")
        j.at("Raw", ["Raw"], ["Follow downstream to Mid"])
        j.follow("downstream", "Mid")
        j.at("Mid", ["Raw", "Mid"], ["Follow downstream to Sink"])
        j.follow("downstream", "Sink")
        j.at("Sink", ["Raw", "Mid", "Sink"], [])
        session.shot("downstream")
        # Back retraces the path from the URL.
        page.go_back()
        j.at("Mid", ["Raw", "Mid"], ["Follow downstream to Sink"])

        # The head turns over before the next navigation. This tab keeps
        # reading its pinned generation.
        temporary = directory / ".next-head"
        temporary.write_bytes(successor)
        temporary.replace(directory / HEAD)
        j.start("Sink")
        j.at("Sink", ["Sink"], ["Follow upstream to Mid"])
        j.follow("upstream", "Mid")
        j.at("Mid", ["Sink", "Mid"], ["Follow upstream to Raw"])
        j.follow("upstream", "Raw")
        j.at("Raw", ["Sink", "Mid", "Raw"], [])
        j.start("raw")
        j.at("raw", ["raw"], ["Follow downstream to mid"])
        j.follow("downstream", "mid")
        j.at("mid", ["raw", "mid"], ["Follow downstream to sink"])
        j.follow("downstream", "sink")
        j.at("sink", ["raw", "mid", "sink"], [])
        session.shot("upstream")
        session.check_clean()
        heads = [path for _, path in seen if path.split("?")[0] == "/" + HEAD]
        reads = {path.split("/")[2] for _, path in seen if path.startswith("/generations/")}
        assert len(heads) == 1 and reads == {export.generation}, (heads, reads)

        # A body of the pinned generation that this tab has not read yet is
        # gone: the view that needs it fails, with no read of the head or
        # of the successor generation.
        packs = directory / "generations" / export.generation / "packs"
        read = {Path(path).name for _, path in seen if "/packs/" in path}
        lost = [p for p in packs.iterdir() if p.name not in read]
        assert lost, "every pack was already read"
        for p in lost:
            p.unlink()
        page.evaluate("location.hash = '#/lineage'")
        expect(page.locator("main .callout.fail")).to_contain_text("could not be read")
        heads = [path for _, path in seen if path.split("?")[0] == "/" + HEAD]
        reads = {path.split("/")[2] for _, path in seen if path.startswith("/generations/")}
        assert len(heads) == 1 and reads == {export.generation}, (heads, reads)
        assert all("404" in e or "Failed to load resource" in e for e in session.errors), session.errors
    finally:
        session.close()


def fresh(pw, base, seen, directory, receipts, incarnation, evidence):
    """A new tab reads the successor; crossed or invented paths refuse."""
    successor = Export(directory)
    session = browser_test.Session(pw, base, seen, evidence, "receipt-lineage-successor")
    page = session.page
    try:
        session.goto(run_hash(incarnation, task="mid"))
        browser_test.wait_ready(page, RUN)
        j = Journey(session, successor, receipts)
        j.at("mid", ["mid"], ["Follow upstream to raw", "Follow downstream to sink"], successor.generation)
        run = successor.get("runs", {"type": "run", "id": RUN, "deployment": incarnation})
        nodes = {i["task"]: i for i in successor.related(run, "invocations")}
        edge = {(e["from"]["task"], e["to"]["task"]): e["id"]
                for node in nodes.values() for e in successor.related(node, "consumers")}

        def refused(label, **params):
            page.evaluate(f"location.hash = {run_hash(incarnation, **params)!r}")
            expect(j.card.locator(".callout.fail")).to_be_visible()
            j.card.scroll_into_view_if_needed()
            expect(j.card.get_by_role("button", name=re.compile("^Follow "))).to_have_count(0)
            session.shot(label)

        # Reaching mid by Raw's edge to Mid: a real edge, but not mid's.
        refused("crossed", task="mid", path="Raw,mid", via=edge[("Raw", "Mid")])
        # The edge from raw names mid, never a display alias of Mid.
        refused("alias", task="Mid", path="raw,Mid", via=edge[("raw", "mid")])
        refused("misnamed", task="Mid", path="Raw,MID", via=edge[("Raw", "Mid")])
        refused("overlong", task="Raw", path=",".join(["x"] * PATH_MAX + ["Raw"]))
        # The real hop still resolves in the same tab.
        page.evaluate(f"location.hash = {run_hash(incarnation, task='mid', path='raw,mid', via=edge[('raw', 'mid')])!r}")
        j.at("mid", ["raw", "mid"], ["Follow downstream to sink"], successor.generation)
        session.check_clean()
    finally:
        session.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("flow", type=Path, help="matching installed rflow executable")
    parser.add_argument("--evidence", type=Path, help="keep the screenshots in this existing directory")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rf-stopped-transitive-") as scratch:
        work = Path(scratch)
        evidence = args.evidence.resolve(strict=True) if args.evidence else work / "evidence"
        evidence.mkdir(exist_ok=True)
        export, receipts, successor = receipt_journey(args.flow.resolve(strict=True), work)
        incarnation = export.data["cut"]["sources"][0]["deployment"]["id"]
        directory = work / "catalog"
        with browser_test.server(directory) as (base, seen), sync_playwright() as pw:
            pinned(pw, base, seen, directory, export, receipts, successor, incarnation, evidence)
            fresh(pw, base, seen, directory, receipts, incarnation, evidence)
    print("Installed engine run: two-hop receipt lineage and impact both ways over static GETs, "
          "pinned across a head turnover, no fallback for a lost body, crossed and invented paths refused.")


if __name__ == "__main__":
    main()
