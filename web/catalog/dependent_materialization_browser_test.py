"""Browse exact stock SQLite supplied execution inputs with only static files."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))
from dependent_materialization import ASSET, SOURCE

HEAD = "catalog-v1.json"
RUN = "local-materialization-v1"


def member(catalog, ref):
    data = (catalog / ref["path"]).read_bytes()
    assert len(data) == ref["size"] and hashlib.sha256(data).hexdigest() == ref["sha256"]
    return json.loads(data)["data"]


def publish(flow, work, catalog):
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def call(*args, error=None):
        result = subprocess.run([flow, *args], cwd=work, env=env, capture_output=True, timeout=30)
        if error:
            assert result.returncode and not result.stdout and error in result.stderr, result
        else:
            assert result.returncode == 0 and not result.stderr, result
            return json.loads(result.stdout)

    def materialize(name, code, *, chain=True):
        state = work / name
        state.mkdir(mode=0o700)
        cas, db, source = state / "cas", state / "native.sqlite", state / "chain.py"
        cas.mkdir(mode=0o700)
        source.write_text(code, encoding="utf-8")
        report = call("materialize", source, "--db", db, "--artifact-root", cas)
        source.rename(state / "source-offline")
        cas.rename(state / "cas-offline")
        return db, report["producer"] if chain else report

    def export(db, key, version, commit, *, error=None, more=()):
        return call("catalog", "export-sqlite", db, catalog, RUN,
                    "--supplied-inputs", key, version, commit, *more, error=error)

    def verify(db, producer, report, materialization, commit):
        raw = (catalog / HEAD).read_bytes()
        root = json.loads(raw)
        assert root["native"] == report["native"] and root["generation"] == report["generation"]
        assert root["observation"] is None and root["archives"] == []
        sealed = catalog / "generations" / root["generation"]
        assert (sealed / "root.json").read_bytes() == raw
        [index] = root["indexes"]["asset"]
        [row] = member(catalog, index["ref"])
        [run_index] = root["indexes"]["run"]
        [run] = member(catalog, run_index["ref"])
        sampled = member(catalog, row["detail"])
        assert sampled["id"] == ASSET and sampled["lineage"] is None
        assert sampled["source_url"] is None
        assert sampled["partitions"] == [
            dict(key="unpartitioned", version=materialization, schema=None, checks=None),
        ]
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
            [revision] = native.execute(
                "SELECT revision FROM accepted WHERE commit_id = ?", (commit,),
            ).fetchone()
        assert sampled["supplied_inputs"] == dict(
            run=RUN, revision=revision,
            materialization=materialization, commit=commit, edges=producer["supplied_inputs"],
        )
        attempts = member(catalog, run["detail"])["attempts"]
        for edge in sampled["supplied_inputs"]["edges"]:
            assert {"id": edge["consumer_attempt"], "status": f'accepted success (task {edge["consumer"]})'} in attempts
            assert {"id": edge["upstream_attempt"], "status": f'accepted success (task {edge["upstream"]})'} in attempts
        pages = (index["ref"]["path"], row["detail"]["path"], run_index["ref"]["path"], run["detail"]["path"])
        return raw, root, pages, sampled["supplied_inputs"]

    db, producer = materialize("first", SOURCE)
    receipt = producer["materialization"]
    version, commit = receipt["id"], receipt["commit"]
    original = verify(db, producer, export(db, ASSET, version, commit), version, commit)
    sealed = catalog / "generations" / original[1]["generation"]
    original_members = {file: file.read_bytes() for file in sealed.rglob("*.json")}
    generations = set((catalog / "generations").iterdir())

    next_db, next_producer = materialize("second", SOURCE)
    successor = next_producer["materialization"]
    assert receipt["artifact"] == successor["artifact"]
    assert commit != successor["commit"] and version != successor["id"]
    no_chain_db, no_chain = materialize(
        "no-chain",
        'from flow_sdk.local import task\n@task(assets=["sales:totals"])\n'
        'def totals(): return b"total=31"\n', chain=False,
    )
    no_chain_receipt = no_chain["materialization"]
    damaged = db.parent / "missing-graph.sqlite"
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
        with closing(sqlite3.connect(damaged)) as copy:
            native.backup(copy)
            copy.execute("DELETE FROM preview_materialization_dag")
            copy.commit()
    damaged.chmod(0o600)

    error = b"CATALOG_SELECTION_UNAVAILABLE"
    for rejected in (
        (db, "sales:wrong", version, commit),
        (db, ASSET, successor["id"], commit),
        (db, ASSET, version, successor["commit"]),
        (next_db, ASSET, version, commit),
        (damaged, ASSET, version, commit),
        (no_chain_db, ASSET, no_chain_receipt["id"], no_chain_receipt["commit"]),
    ):
        export(*rejected, error=error)
        assert (catalog / HEAD).read_bytes() == original[0]
        assert set((catalog / "generations").iterdir()) == generations
    export(db, ASSET, version, commit,
           error=b"invalid command arguments", more=("--supplied-inputs", ASSET, version, commit))
    assert (catalog / HEAD).read_bytes() == original[0]

    version, commit = successor["id"], successor["commit"]
    replacement = verify(next_db, next_producer, export(next_db, ASSET, version, commit), version, commit)
    assert original[1]["native"]["read_cut"] != replacement[1]["native"]["read_cut"]
    assert all(file.read_bytes() == data for file, data in original_members.items())
    for database in (db, damaged, next_db, no_chain_db):
        database.rename(database.with_suffix(".offline"))
    return original, replacement


def browse(flow, work):
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True)
    original, successor = publish(flow, work, catalog)
    # Replay the two already-sealed roots as a pointer switch with no store
    # or engine available. The first reader must follow only its pinned pages.
    def switch(raw):
        tmp = host / "next-root.json"
        tmp.write_bytes(raw)
        tmp.replace(catalog / HEAD)

    def start(browser, url, root):
        page = browser.new_page()
        requests = []
        page.on("request", lambda request: requests.append((request.method, request.url)))
        page.goto(url)
        expect(page.locator("#snapshot")).to_contain_text(root["generation"])
        expect(page.locator("#snapshot")).to_contain_text(root["native"]["read_cut"])
        return page, requests

    def inspect(page, requests, url, view):
        _, root, pages, proof = view
        page.get_by_label("Collection").select_option("asset")
        page.get_by_label("Exact ID").fill(ASSET)
        page.get_by_role("button", name="Find").click()
        page.get_by_role("button", name=f"{ASSET} — {ASSET}").click()
        detail = page.locator("#detail")
        expect(page.locator("#status")).to_contain_text(root["generation"])
        expect(detail).to_contain_text("Supplied execution inputs")
        expect(detail).to_contain_text("Supplied inputs do not prove a read")
        expect(detail).to_contain_text(proof["materialization"])
        expect(detail).to_contain_text(proof["commit"])
        for edge in proof["edges"]:
            row = detail.locator("details").filter(has_text=f'{edge["upstream"]} → {edge["consumer"]} ({edge["input"]})')
            row.locator("summary").click()
            for key in ("upstream_attempt", "upstream_commit", "upstream_outcome",
                        "consumer_attempt", "consumer_commit"):
                expect(row).to_contain_text(edge[key])
        expect(detail.get_by_role("button")).to_have_count(0)
        allowed = {"", HEAD, "catalog.js", "catalog.css", "source.js", *pages}
        assert requests.count(("GET", url + HEAD)) == 1
        assert all(method == "GET" and target.startswith(url) and target.removeprefix(url) in allowed
                   for method, target in requests)

    switch(original[0])
    with sync_playwright() as pw, server(host) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            pinned, requests = start(browser, url, original[1])
            switch(successor[0])
            inspect(pinned, requests, url, original)
            fresh, fresh_requests = start(browser, url, successor[1])
            inspect(fresh, fresh_requests, url, successor)
        finally:
            browser.close()


if __name__ == "__main__":
    flow = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-dependent-static-") as scratch:
        browse(flow, Path(scratch))
    print("Installed SQLite: offline exact supplied-input export, crossed and missing selection refusal, "
          "and GET-only Chromium across pinned generation turnover passed.")
