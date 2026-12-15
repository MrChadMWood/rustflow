"""Stopped exact receipt lineage: synthetic frontend or stock installed flow."""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_test import UNAVAILABLE, server
from fixture import FORMAT, encode, publish_root, stage_frontend, write_member

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))
from native_lineage_boundary import EDGES, RUN, read_member, receipt_journey

HEAD = "catalog-v1.json"
WRONG = "sha256:" + "0" * 64


def synthetic(directory, generation, defect=None):
    """Exercise the wire format without claiming native or installed evidence."""
    def member(type_, data):
        return write_member(directory, generation, "pages", dict(
            format=FORMAT, generation=generation, type=type_, kind="run", data=data,
        ))

    tasks = sorted({task for producer, consumer, _ in EDGES for task in (producer, consumer)})
    entries, attempts = [], []
    for i, task in enumerate(tasks):
        attempt = f"attempt-{i}"
        pin = dict(task=task, attempt=attempt, commit=f"local:{attempt}", outcome=WRONG)
        upstream = [dict(task=p, input=a) for p, c, a in sorted(EDGES) if c == task]
        downstream = [dict(task=c, input=a) for p, c, a in sorted(EDGES) if p == task]
        if task == "Raw" and defect == "crisscross":
            downstream[0]["task"] = "mid"
        if task == "Raw" and defect == "display-alias":
            downstream[0]["task"] = "MID"
        if task == "Mid" and defect == "crossed-point":
            pin = dict(pin, task="mid")
        point = member("receipt-lineage", dict(
            invocation=dict(run=RUN, task=task, revision=WRONG),
            pin=pin, upstream=upstream, downstream=downstream,
        ))
        if task == "Mid" and defect == "stale-ref":
            point["path"] = point["path"].replace(f"/{generation}/", "/synthetic-next/")
        entries.append(dict(pin=dict(pin, task=task), label=task.lower(), detail=point))
        attempts.append(dict(id=attempt, status=f"accepted success (task {task})"))
    run = member("detail", dict(
        id=RUN, label=RUN, source_url=None, status="Synthetic wire test", lineage=None, attempts=attempts,
        receipt_lineage=dict(format="rustflow.catalog-receipt-lineage/1", revision=WRONG, entries=entries),
    ))
    index = member("index", [dict(id=RUN, label=RUN, detail=run)])
    return dict(
        format=FORMAT, mode="export", generation=generation, observation=None, archives=[],
        native=dict(workspace="synthetic-workspace", incarnation="synthetic-incarnation",
                    read_cut=WRONG.removeprefix("sha256:"), cut_kind="selected-native-sha256"),
        freshness=dict(captured_at=1796040000, stale_after_seconds=None),
        coverage=dict(native="partial", archive="unknown", observed="unknown", archive_watermark=None,
                      observed_watermark=None, note="Synthetic receipt lineage wire test"),
        indexes=dict(run=[dict(first=RUN, last=RUN, ref=index)], asset=[], observed=[]),
    )


def open_run(page, url, root):
    page.goto(url)
    expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
    page.get_by_label("Collection").select_option("run")
    page.get_by_label("Exact ID").fill(RUN)
    page.get_by_role("button", name="Find").click()
    expect(page.locator("#status")).to_have_text("Exact match in this snapshot")
    page.get_by_role("button", name=f"{RUN} — {RUN}").click()


def page_paths(directory, root):
    [range_] = root["indexes"]["run"]
    [row] = read_member(directory, root, range_["ref"], "index")
    run = read_member(directory, root, row["detail"], "detail")
    entries = {entry["pin"]["task"]: entry for entry in run["receipt_lineage"]["entries"]}
    return [range_["ref"]["path"], row["detail"]["path"]], entries


def recorded(browser):
    page = browser.new_page()
    requests = []
    page.on("request", lambda r: requests.append((r.method, r.url)))
    return page, requests


def exact_gets(requests, url, reads):
    assert [target for _, target in requests if "/pages/" in target] == [url + p for p in reads], requests
    assert requests.count(("GET", url + HEAD)) == 1, requests
    allowed = {url + p for p in ("", HEAD, "catalog.js", "source.js", "catalog.css", *reads)}
    assert all(method == "GET" and target in allowed for method, target in requests), requests


def positive(browser, url, directory, root, successor):
    page, requests = recorded(browser)
    reads, entries = page_paths(directory, root)
    open_run(page, url, root)
    expect(page.get_by_role("heading", name="Task receipt lineage and impact")).to_be_visible()
    exact_gets(requests, url, reads)  # No adjacency reads on discovery.
    expect(page.locator("#detail")).to_contain_text("not observed lineage or proof of actual reads")
    view = page.get_by_role("region", name="Receipt path")
    status = page.locator("#status")

    def at(task, path, next_buttons):
        expect(status).to_have_text(f"Showing receipt {task} in generation {root['generation']}.")
        expect(view.get_by_role("heading", name=f"{task.lower()} — {task}", exact=True)).to_be_focused()
        expect(view).to_contain_text(f"Exact task path: {' / '.join(path)}")
        expect(view).to_contain_text(entries[task]["pin"]["commit"])
        expect(view).to_contain_text(entries[task]["pin"]["outcome"])
        expect(view.get_by_text("Unknown", exact=True)).to_be_visible()
        expect(view.get_by_role("button", name="Follow")).to_have_text(next_buttons)
        reads.append(entries[task]["detail"]["path"])
        exact_gets(requests, url, reads)

    def start(task):
        page.get_by_role("button", name=f"{task.lower()} — {task}", exact=True).click()

    def follow(direction, task):
        view.get_by_role("button", name=f"Follow {direction} to {task}", exact=True).click()

    start("Raw")
    at("Raw", ["Raw"], ["Follow downstream to Mid"])
    follow("downstream", "Mid")
    at("Mid", ["Raw", "Mid"], ["Follow downstream to Sink"])
    follow("downstream", "Sink")
    at("Sink", ["Raw", "Mid", "Sink"], [])

    # Switch the pointer before the user navigates again. The current tab
    # never reads it, even if a subsequent page from its generation is lost.
    temporary = directory / ".next-head"
    temporary.write_bytes(successor)
    temporary.replace(directory / HEAD)
    start("Sink")
    at("Sink", ["Sink"], ["Follow upstream to Mid"])
    follow("upstream", "Mid")
    at("Mid", ["Sink", "Mid"], ["Follow upstream to Raw"])
    follow("upstream", "Raw")
    at("Raw", ["Sink", "Mid", "Raw"], [])

    start("raw")
    at("raw", ["raw"], ["Follow downstream to mid"])
    follow("downstream", "mid")
    at("mid", ["raw", "mid"], ["Follow downstream to sink"])
    leaf = entries["sink"]["detail"]["path"]
    (directory / leaf).unlink()
    follow("downstream", "sink")
    expect(status).to_have_text(UNAVAILABLE)
    expect(view.get_by_role("heading", name="mid — mid", exact=True)).to_be_visible()
    exact_gets(requests, url, [*reads, leaf])
    page.close()


def malformed(browser, url, directory):
    for defect in ("crisscross", "display-alias", "crossed-point", "stale-ref"):
        root = synthetic(directory, f"synthetic-{defect}", defect)
        publish_root(directory, root)
        reads, entries = page_paths(directory, root)
        page, requests = recorded(browser)
        open_run(page, url, root)
        if defect != "stale-ref":
            page.get_by_role("button", name="raw — Raw", exact=True).click()
            reads.append(entries["Raw"]["detail"]["path"])
            if defect != "display-alias":
                target = "mid" if defect == "crisscross" else "Mid"
                page.get_by_role("region", name="Receipt path").get_by_role(
                    "button", name=f"Follow downstream to {target}", exact=True).click()
                reads.append(entries[target]["detail"]["path"])
        expect(page.locator("#status")).to_have_text(UNAVAILABLE)
        exact_gets(requests, url, reads)
        page.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("flow", nargs="?", type=Path, help="matching installed flow executable")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rf-stopped-transitive-") as scratch:
        work = Path(scratch)
        public = work / "public"
        public.mkdir()
        directory = work / "catalog"
        if args.flow:
            root, successor = receipt_journey(args.flow.resolve(strict=True), work)
        else:
            stage_frontend(directory)
            root = synthetic(directory, "synthetic-first")
            publish_root(directory, root)
            successor = encode(synthetic(directory, "synthetic-next"))
        directory = directory.rename(public / directory.name)
        with server(public) as url, sync_playwright() as playwright:
            with playwright.chromium.launch(
                executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"),
            ) as browser:
                positive(browser, url, directory, root, successor)
                malformed(browser, url, directory)
    print(f"{'Installed native' if args.flow else 'Synthetic frontend'}: exact GETs only, "
          "two-hop supplied lineage/impact, no cross-product or generation fallback.")


if __name__ == "__main__":
    main()
