"""Follow an accepted ordinary capture through an installed SQLite DAG."""

import argparse
import json
import os
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from browser_test import UNAVAILABLE, server
from fixture import publish_root, write_member
from ordinary_ancestry_browser_test import HEAD, member
from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))
from local_preview import command
from ordinary_capture_declaration import SCHEMA, STREAM
from ordinary_capture_link import journey
from ordinary_placed_json_recovery import mutate_copy

EDGES = [
    dict(consumer="consume", input="rows", upstream="captured", upstream_scope="retained-parent"),
    dict(consumer="consume", input="total", upstream="transform", upstream_scope="target"),
    dict(consumer="transform", input="rows", upstream="captured", upstream_scope="retained-parent"),
]


def publish(work, wheel):
    env = {"PATH": os.defpath, "HOME": str(work), "TMPDIR": str(work), "LANG": "C.UTF-8"}
    flow, target, landed = journey(work, wheel, env)
    with closing(sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)) as db:
        accepted = {
            task: (revision, attempt, commit, outcome)
            for task, revision, attempt, commit, outcome in db.execute("""
                SELECT a.task, a.revision, t.id, a.commit_id, a.digest
                FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                WHERE a.succeeded = 1 AND t.state = 'accepted'
            """)
        }
    assert set(accepted) == {"consume", "transform", "unrelated"}
    revision, attempt, _, _ = accepted["consume"]
    run = "local-preview-v1"
    trace = json.loads(command("read capture ancestry", [
        flow, "catalog", "ordinary-upstream", target, "consume", attempt,
    ], work, env))["ancestry"]
    assert trace["root"] == dict(run=run, revision=revision, task="consume")
    assert trace["edges"] == EDGES
    assert [(n["task"], n["attempt"], n["commit"], n["outcome"]) for n in trace["nodes"]] == [
        (task, *accepted[task][1:]) for task in ("consume", "transform")
    ]
    original = landed["receipt"]["completion"]
    parent = trace["parent"]
    [producer] = parent["nodes"]
    assert producer == {
        **{key: original["fence"][key] for key in ("invocation", "deployment", "attempt", "epoch")},
        "commit": original["commit"], "outcome": original["outcome"],
    }
    assert parent["deployment"] == original["fence"]["deployment"]
    [version] = landed["materializations"]
    capture = parent["capture"]
    assert capture["materialization"] == version and capture["cursor_revision"] == "1"
    assert capture["alias"] == "captured" and capture["source"] == STREAM and capture["schema"] == SCHEMA
    assert parent["revision"] != producer["invocation"]["revision"]
    assert "original_failure" not in parent

    destination = work / "site" / "catalog"
    destination.mkdir(parents=True)

    def export(db=target, *, run=run, revision=revision, task="consume", attempt=attempt, code=0):
        return command("publish exact capture ancestry", [
            flow, "catalog", "export-sqlite", db, destination, run,
            "--ordinary-ancestry", revision, task, attempt,
        ], work, env, code=code)

    result = json.loads(export())
    root = json.loads((destination / HEAD).read_bytes())
    assert result["native"] == root["native"] and result["generation"] == root["generation"]
    [index] = root["indexes"]["run"]
    [row] = member(destination, index["ref"])
    detail = member(destination, row["detail"])
    assert detail["ordinary_ancestry"] == trace and detail["lineage"] is None
    assert detail["attempts"] == [
        {"id": accepted[task][1], "status": f"accepted success (task {task})"}
        for task in ("consume", "transform")
    ]
    sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

    def refuse(**pin):
        assert not export(**pin, code=2)
        assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

    refuse(run=producer["invocation"]["run"])
    refuse(revision=producer["invocation"]["revision"])
    refuse(attempt=accepted["transform"][1])
    refuse(attempt=producer["attempt"])
    refuse(task="unknown")
    refuse(task="unrelated", attempt=accepted["unrelated"][1])
    damaged = work / "damaged.sqlite"
    mutate_copy(target, damaged, "UPDATE preview_rerun_link SET plan=x'7b7d'",
                trigger="preview_linked_object_no_update")
    damaged.chmod(0o600)
    refuse(db=damaged)
    target.rename(work / "offline-target.sqlite")
    return destination, root, index, row, detail


def browse(destination, root, index, row, detail):
    def open_detail(browser, url):
        page = browser.new_page()
        requests = []
        page.on("request", lambda r: requests.append((r.method, r.url)))
        page.goto(url)
        expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
        page.get_by_label("Collection").select_option("run")
        page.get_by_label("Exact ID").fill(detail["id"])
        page.get_by_role("button", name="Find").click()
        expect(page.locator("#status")).to_have_text("Exact match in this snapshot")
        page.get_by_role("button", name=f"{detail['id']} — {detail['id']}").click()
        return page, requests

    def assert_gets(requests, url):
        allowed = {url + name for name in (
            "", HEAD, "catalog.js", "source.js", "catalog.css",
            index["ref"]["path"], row["detail"]["path"],
        )}
        assert set(requests) == {("GET", path) for path in allowed}
        assert requests.count(("GET", url + HEAD)) == 1

    with server(destination.parent) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            page, requests = open_detail(browser, url)
            view = page.locator("#detail")
            expect(view.get_by_role("heading", name="Supplied DATA ancestry")).to_be_visible()
            expect(view.locator("h3:text-is('Supplied inputs') + ul > li")).to_have_text([
                f"{e['upstream']} → {e['consumer']} ({e['input']})" for e in EDGES
            ])
            expect(view).to_contain_text("They do not prove actual code reads")
            expect(view).to_contain_text("permission to schedule or replay")
            trace = detail["ordinary_ancestry"]
            for node in trace["nodes"]:
                receipt = view.locator("details").filter(has=page.get_by_text(node["task"], exact=True))
                receipt.locator("summary").click()
                for value in (node["attempt"], node["commit"], node["outcome"]):
                    expect(receipt).to_contain_text(value)
            parent = trace["parent"]
            [producer] = parent["nodes"]
            view.get_by_text("extract-orders", exact=True).click()
            for value in (parent["deployment"]["namespace"], parent["deployment"]["incarnation"],
                          producer["invocation"]["run"], producer["invocation"]["revision"],
                          producer["attempt"], producer["commit"], producer["outcome"], *parent["capture"].values()):
                expect(view).to_contain_text(value)
            expect(view).not_to_contain_text("unrelated")
            expect(view.get_by_role("button")).to_have_count(0)
            assert_gets(requests, url)
            page.close()

            # Re-seal a syntactically valid member under the unchanged native cut.
            # File hashes alone cannot detect this crossed version.
            trace["nodes"][1]["outcome"] = "sha256:" + "0" * 64
            envelope = dict(format=root["format"], generation=root["generation"], kind="run")
            row["detail"] = write_member(destination, root["generation"], "pages",
                                         dict(envelope, type="detail", data=detail))
            index["ref"] = write_member(destination, root["generation"], "pages",
                                         dict(envelope, type="index", data=[row]))
            publish_root(destination, root)
            page, requests = open_detail(browser, url)
            expect(page.locator("#status")).to_have_text(UNAVAILABLE)
            expect(page.get_by_role("heading", name="Supplied DATA ancestry")).to_have_count(0)
            assert_gets(requests, url)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rf-stopped-capture-ancestry-") as scratch:
        browse(*publish(Path(scratch), args.wheel.resolve(strict=True)))
    print("PASS installed SQLite capture → transform → consume; stopped GET-only Chromium")
