"""Follow an exact supplied path across three retained catalog publications."""

import argparse
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from browser_test import UNAVAILABLE, server
from ordinary_ancestry_browser_test import HEAD, member
from playwright.sync_api import expect, sync_playwright
from incremental_capture import Capture, canonical, digest
from local_preview import command
from ordinary_capture_declaration import COLUMNS, DECLARATION, ROW, SCHEMA, STREAM, private_file
from ordinary_rerun import install

RUN = "local-preview-v1"
GRAPH = b"""\
from pathlib import Path
from flow_sdk.local import task

@task(output_codec="json")
def captured():
    raise RuntimeError("must use the accepted landing")

@task(inputs={"rows": captured}, output_codec="json")
def transform(rows):
    return sum(row["quantity"] for row in rows)

@task(inputs={"partial": transform}, output_codec="json")
def stage(partial):
    return partial * 10

@task(output_codec="json")
def z_source():
    return int(Path("independent-input").read_text())

@task(inputs={"separate": z_source}, output_codec="json")
def z_sink(separate):
    Path("independent-output").write_text(str(separate + 1))
    return separate + 1

@task(after=["z_sink"], inputs={"total": stage})
def consume(total):
    Path("delivery-output").write_text(str(total + 1))
    return total + 1
"""


def publish(root, wheel):
    env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
    flow, _ = install(root, wheel, env)
    producer = Capture(root, flow, env, "producer", STREAM)
    registered = producer.invoke("init")
    deployment = {key: registered[key] for key in ("namespace", "incarnation")}
    snapshot = canonical({"stream": STREAM, "columns": COLUMNS, "sealed_through": 1, "changes": [ROW]})
    source = private_file(root / "sealed.json", snapshot)
    plan = private_file(root / "plan.json", canonical(dict(
        version=2, deployment=deployment, expected_revision=0, after=0, through=1, schema=SCHEMA,
        coverage="batch", snapshot_sha256=digest(snapshot), declaration_sha256=digest(DECLARATION),
    )))
    declaration = private_file(root / "capture.py", DECLARATION)
    landed = producer.invoke("ordinary-poll", "--plan", plan, "--snapshot", source, "--declaration", declaration)
    [landing] = landed["materializations"]
    graph = private_file(root / "graph.py", GRAPH)
    private_file(root / "independent-input", b"90")
    db = root / "target.sqlite"
    cas = root / "target-cas"
    cas.mkdir(mode=0o700)
    destination = root / "site" / "catalog"
    destination.mkdir(parents=True)

    def cli(*args, code=0):
        raw = command("retained lineage", [flow, *args], root, env, code=code)
        return json.loads(raw) if raw else None

    def receipt(task):
        with closing(sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True)) as native:
            return native.execute("""
                SELECT a.revision, t.id, a.commit_id, a.digest
                FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                WHERE a.run=? AND a.task=? AND a.succeeded=1 AND t.state='accepted'
            """, (RUN, task)).fetchone()

    def export(task, *link, code=0):
        revision, attempt, _, _ = receipt(task)
        return cli("catalog", "export-sqlite", db, destination, RUN,
                   "--ordinary-ancestry", revision, task, attempt, *link, code=code)

    def retained(label):
        raw = (destination / HEAD).read_bytes()
        view = json.loads(raw)
        path = f'generations/{view["generation"]}/root.json'
        assert (destination / path).read_bytes() == raw
        pin = private_file(root / f'{view["generation"]}.json',
                           canonical(dict(path=path, sha256=digest(raw), size=len(raw))))
        [index] = view["indexes"]["run"]
        [row] = member(destination, index["ref"])
        detail = member(destination, row["detail"])
        node = detail["ordinary_ancestry"]["nodes"][0]
        assert (detail["ordinary_ancestry"]["root"]["revision"], node["attempt"],
                node["commit"], node["outcome"]) == receipt(label)
        return view, index["ref"], row["detail"], pin, detail["ordinary_ancestry"]

    stopped = cli("capture", "run-linked", producer.workspace, graph, "--plan", plan,
                  "--materialization", landing, "--producer", "captured",
                  "--db", db, "--artifact-root", cas, "--max-attempts", "1", code=1)
    assert stopped["tasks"]["transform"]["status"] == "succeeded" and receipt("stage") is None
    export("transform")
    first = retained("transform")
    cli("resume-linked", graph, "--db", db, "--artifact-root", cas)
    assert (root / "independent-output").read_text() == "91"
    assert (root / "delivery-output").read_text() == "21"
    export("stage", "--retained-upstream", "partial", first[3])
    middle = retained("stage")
    # The head is another publication when the owner pins stage. No lookup
    # by the serving head, display name, or newest generation may substitute.
    export("transform")
    other = retained("transform")
    assert other[0]["generation"] != first[0]["generation"]
    export("consume", "--retained-upstream", "total", middle[3])
    final = retained("consume")
    trace = final[4]
    assert trace["nodes"][0]["control_only"] == ["z_sink"]
    assert [(e["upstream"], e["consumer"], e["input"]) for e in trace["edges"]] == [
        ("stage", "consume", "total"), ("transform", "stage", "partial"), ("captured", "transform", "rows")]
    assert trace["parent"]["capture"]["materialization"] == landing
    assert trace["parent"]["deployment"] == deployment
    original = landed["receipt"]["completion"]
    [capture_receipt] = trace["parent"]["nodes"]
    assert capture_receipt["commit"] == original["commit"] and capture_receipt["outcome"] == original["outcome"]

    sealed = {path: path.read_bytes() for path in destination.rglob("*") if path.is_file()}
    damaged = json.loads(middle[3].read_text())
    damaged["sha256"] = "sha256:" + "0" * 64
    wrong_bytes = private_file(root / "damaged-pin.json", canonical(damaged))
    for parameter, pin in (("total", first[3]), ("z_sink", middle[3]),
                           ("total", other[3]), ("total", wrong_bytes)):
        assert export("consume", "--retained-upstream", parameter, pin, code=2) is None
        assert {path: path.read_bytes() for path in destination.rglob("*") if path.is_file()} == sealed
    assert export("z_sink", code=2) is None
    assert {path: path.read_bytes() for path in destination.rglob("*") if path.is_file()} == sealed
    for path in (db, cas, producer.workspace, graph, source, declaration, root / "independent-input"):
        path.rename(root / f"offline-{path.name}")
    return destination, final, middle, first, landing


def browse(destination, final, middle, first, landing):
    with server(destination.parent) as url, sync_playwright() as playwright:
        with playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")) as browser:
            def open_head():
                page = browser.new_page()
                requests = []
                page.on("request", lambda request: requests.append((request.method, request.url)))
                page.goto(url)
                expect(page.locator("#snapshot")).to_contain_text(final[0]["native"]["read_cut"])
                page.get_by_label("Collection").select_option("run")
                page.get_by_label("Exact ID").fill(RUN)
                page.get_by_role("button", name="Find").click()
                page.get_by_role("button", name=f"{RUN} — {RUN}", exact=True).click()
                return page, requests

            def assert_requests(requests, *prior):
                names = {"", HEAD, "catalog.css", "catalog.js", "source.js", final[1]["path"], final[2]["path"]}
                for view in prior:
                    names.add(f'generations/{view[0]["generation"]}/root.json')
                    names.update(ref["path"] for ref in view[1:3])
                assert set(requests) == {("GET", url + name) for name in names}
                assert requests.count(("GET", url + HEAD)) == 1

            page, requests = open_head()
            detail = page.locator("#detail")
            expect(detail).to_contain_text("Control-only predecessors come from the retained task declarations")
            detail.locator("summary").filter(has_text="consume").click()
            expect(detail.locator("dt:text-is('Control-only predecessors') + dd").first).to_have_text("z_sink")
            expect(detail.get_by_text("z_sink → consume", exact=False)).to_have_count(0)
            expect(detail).to_contain_text("They do not prove actual code reads")
            assert_requests(requests)
            detail.get_by_role("button", name="Follow retained publication for total").click()
            expect(page.locator("#status")).to_have_text(f'Retained lineage from {middle[0]["generation"]}')
            assert_requests(requests, middle)
            detail.get_by_role("button", name="Follow retained publication for partial").click()
            expect(page.locator("#status")).to_have_text(f'Retained lineage from {first[0]["generation"]}')
            for view in (middle, first):
                expect(detail).to_contain_text(view[0]["native"]["read_cut"])
            deepest = detail.get_by_role("region", name=f'Retained publication {first[0]["generation"]}', exact=True)
            deepest.get_by_text("extract-orders", exact=True).click()
            expect(deepest).to_contain_text(landing)
            expect(deepest).to_contain_text(first[4]["parent"]["deployment"]["namespace"])
            assert_requests(requests, middle, first)
            page.close()

            # A different serving-head publication is available. The exact
            # missing predecessor still refuses without retrying the head.
            missing = destination / f'generations/{middle[0]["generation"]}/root.json'
            saved = destination.parent / "retained-root-saved"
            missing.rename(saved)
            try:
                page, requests = open_head()
                page.get_by_role("button", name="Follow retained publication for total").click()
                expect(page.locator("#status")).to_have_text(UNAVAILABLE)
                assert ("GET", url + f'generations/{middle[0]["generation"]}/root.json') in requests
                assert requests.count(("GET", url + HEAD)) == 1
                assert not any(path == url + middle[1]["path"] for _, path in requests)
            finally:
                saved.rename(missing)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rf-retained-ancestry-") as scratch:
        browse(*publish(Path(scratch).resolve(), args.wheel.resolve(strict=True)))
    print("PASS installed retained SQLite supplied ancestry, declared control, and stopped GET-only traversal")
