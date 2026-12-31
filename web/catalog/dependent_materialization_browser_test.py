"""Browse exact stock supplied execution inputs with only static files."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from browser_test import server
from managed_native_browser_test import private_json
from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))
import old_materialization
from old_materialization import ASSET, SOURCE

HEAD = "catalog-v1.json"
RUN = "local-materialization-v1"


def member(catalog, ref):
    data = (catalog / ref["path"]).read_bytes()
    assert len(data) == ref["size"] and hashlib.sha256(data).hexdigest() == ref["sha256"]
    return json.loads(data)["data"]


def checked_view(catalog, raw, expected):
    root = json.loads(raw)
    assert root["observation"] is None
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
        dict(key="unpartitioned", version=expected["materialization"], schema=None, checks=None),
    ]
    assert sampled["supplied_inputs"] == expected
    attempts = member(catalog, run["detail"])["attempts"]
    for edge in expected["edges"]:
        assert {"id": edge["consumer_attempt"], "status": f'accepted success (task {edge["consumer"]})'} in attempts
        assert {"id": edge["upstream_attempt"], "status": f'accepted success (task {edge["upstream"]})'} in attempts
    pages = (index["ref"]["path"], row["detail"]["path"], run_index["ref"]["path"], run["detail"]["path"])
    return raw, root, pages, expected


def publish(flow, work, catalog, *, managed=False):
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
        written = subprocess.run(old_materialization.command(flow, source, cas, db=db),
                                 cwd=work, env=env, capture_output=True)
        assert written.returncode == 0 and not written.stderr, written
        report = json.loads(written.stdout)
        source.rename(state / "source-offline")
        cas.rename(state / "cas-offline")
        return db, report["producer"] if chain else report

    def export(db, key, version, commit, *, error=None, more=()):
        return call("catalog", "export-sqlite", db, catalog, RUN,
                    "--supplied-inputs", key, version, commit, *more, error=error)

    def verify(db, producer, report, materialization, commit, archives=()):
        raw = (catalog / HEAD).read_bytes()
        root = json.loads(raw)
        assert root["generation"] == report["generation"] and root["observation"] is None
        if archives:
            assert report == dict(status="acknowledged", generation=root["generation"],
                                  root=pin(f"generations/{root['generation']}/root.json", raw))
            assert root["coverage"]["archive"] == "partial"
            assert root["coverage"]["archive_watermark"] is None
        else:
            assert root["native"] == report["native"]
        assert len(root["archives"]) == len(archives)
        for ref, expected in zip(root["archives"], archives, strict=True):
            assert (catalog / ref["path"]).read_bytes() == expected
            assert ref == dict(path=ref["path"], sha256=hashlib.sha256(expected).hexdigest(), size=len(expected))
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
            [revision] = native.execute(
                "SELECT revision FROM accepted WHERE commit_id = ?", (commit,),
            ).fetchone()
        return checked_view(catalog, raw, dict(
            run=RUN, revision=revision,
            materialization=materialization, commit=commit, edges=producer["supplied_inputs"],
        ))

    db, producer = materialize("first", SOURCE)
    if managed:
        return publish_managed(db, producer, catalog, call, verify, materialize)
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
        'from rflow.local import task\n@task(assets=["sales:totals"])\n'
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


def pin(path, data):
    return dict(path=path, sha256="sha256:" + hashlib.sha256(data).hexdigest(), size=len(data))


def publish_managed(db, producer, catalog, call, verify, materialize):
    state = db.parent
    archive, control = state / "archive", state / "control"
    for directory in (archive, control):
        directory.mkdir(mode=0o700)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
        namespace, incarnation = native.execute("SELECT namespace, incarnation FROM deployment").fetchone()
    profile, request = state / "history.json", state / "request.json"
    owner = dict(version=1, namespace=namespace, incarnation=incarnation, native_db=str(db),
                 archive=str(archive), control=str(control), destination=str(catalog))
    private_json(profile, owner)
    owner["scope"] = call("history", "enroll", profile)["scope"]
    private_json(profile, owner)
    selected = producer["materialization"]
    commit, version = selected["commit"], selected["id"]
    proofs = {}
    for _ in range(3):
        reply = call("history", "export-next", profile, "--limit", "1", "--run", RUN)
        assert reply["status"] == "acknowledged"
        manifest = reply["manifest"]
        raw = (archive / manifest["path"]).read_bytes()
        assert pin(manifest["path"], raw) == manifest
        body = json.loads(raw)
        [member_id] = body["member_ids"]
        proofs[body["batch_id"]] = raw, manifest, body["parquet"], member_id
    assert len(proofs) == 3
    [target] = [key for key, (_, _, _, member_id) in proofs.items() if member_id == commit]
    [upstream, _] = sorted(set(proofs) - {target})

    def publish(request_data, error=None, extra=()):
        private_json(request, request_data)
        response = call("catalog", "publish-managed", profile, request, *extra, error=error)
        if not error:
            assert response["status"] == "acknowledged"
        return response

    def view(selection, reply):
        return verify(db, producer, reply, version, commit, [proofs[key][0] for key in selection["batches"]])

    original = dict(generation="selected", expected=None, run=RUN, assets=[ASSET],
                    batches=[target], supplied_inputs=dict(materialization=version, commit=commit))
    original_reply = publish(original)
    first = view(original, original_reply)
    original_files = {p: (p.stat().st_ino, p.read_bytes())
                      for p in (catalog / "generations" / "selected").rglob("*") if p.is_file()}
    crossed_db, other = materialize("crossed", SOURCE)
    crossed = other["materialization"]
    assert crossed["artifact"] == selected["artifact"]
    expected = original_reply["root"]
    successor = dict(original, generation="successor", expected=expected, batches=sorted(proofs))
    refused = b"CATALOG_MANAGED_REFUSED"

    def reject(name, *, error=refused, extra=(), **changes):
        candidate = dict(successor, generation=f"refused-{name}", **changes)
        publish(candidate, error=error, extra=extra)
        assert (catalog / HEAD).read_bytes() == first[0]
        assert not (catalog / "generations" / candidate["generation"]).exists()

    reject("asset", assets=["sales:wrong"])
    reject("materialization", supplied_inputs=dict(materialization=crossed["id"], commit=commit))
    reject("receipt", supplied_inputs=dict(materialization=version, commit=crossed["commit"]))
    reject("target-not-archived", batches=[upstream])
    reject("empty", batches=[])
    reject("unknown-batch", batches=["sha256:" + "f" * 64])
    reject("stale-head", expected=None)
    reject("capture", error=b"INVALID_MANAGED_CATALOG_REQUEST", extra=("--capture-pins", request))
    reject("observed", observation=dict(
        workspace=str(state), workspace_id="workspace:r128:" + "0" * 32,
        incarnation="incarnation:r128:" + "1" * 32, catalog_intent="command:r128:" + "2" * 32,
        source_intent="command:r128:" + "3" * 32,
        source_registration_record_id="observation:sha256:" + "4" * 64,
    ))
    reject("packed", packed_layout=pin("layout-" + hashlib.sha256(b"layout").hexdigest() + ".json", b"layout"))
    for name, proof in zip(("manifest", "parquet"), proofs[target][1:3], strict=True):
        path = archive / proof["path"]
        saved = state / "withheld"
        path.rename(saved)
        reject("missing-" + name)
        assert not path.exists()
        saved.rename(path)
    manifest = archive / proofs[target][1]["path"]
    raw = manifest.read_bytes()
    manifest.write_bytes(proofs[upstream][0])
    reject("crossed-manifest")
    manifest.write_bytes(raw)

    successor_reply = publish(successor)
    second = view(successor, successor_reply)
    assert first[1]["native"]["read_cut"] != second[1]["native"]["read_cut"]
    assert first[3] == second[3]
    assert publish(original) == original_reply and publish(successor) == successor_reply
    assert (catalog / HEAD).read_bytes() == second[0]
    assert all((p.stat().st_ino, p.read_bytes()) == state for p, state in original_files.items())
    previous = state / "previous.json"
    private_json(previous, expected)
    report = call("history", "inspect-retention", profile, previous)
    for entry, reply, sealed in ((report["previous"], original_reply, first),
                                 (report["head"], successor_reply, second)):
        assert entry["root"] == reply["root"]
        assert {page["path"] for page in entry["pages"]} == set(sealed[2])
        assert len(entry["archives"]) == len(sealed[1]["archives"])
        for archive_entry, ref in zip(entry["archives"], sealed[1]["archives"], strict=True):
            raw, manifest, parquet, _ = proofs[archive_entry["batch_id"]]
            assert archive_entry["catalog_copy"] == pin(ref["path"], raw)
            assert archive_entry["archive"] == dict(manifest=manifest, parquet=parquet)
    shutil.rmtree(state)
    shutil.rmtree(crossed_db.parent)
    return first, second


def browse(flow, work, *, managed=False):
    host = work / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True)
    original, successor = publish(flow, work, catalog, managed=managed)
    if managed:
        assert set(work.iterdir()) == {host}
    browse_views(host, original, successor, managed=managed)


def browse_postgres(host, log):
    catalog = host / "catalog"
    assert {path.name for path in host.iterdir()} == {"catalog"}
    fixture = json.loads(log.read_text().split("CATALOG_PG_SUPPLIED_INPUTS ", 1)[1].splitlines()[0])
    views = []
    for item in fixture:
        root = item["root"]
        raw = (catalog / "generations" / root["generation"] / "root.json").read_bytes()
        assert json.loads(raw) == root
        assert root["archives"] == [] and root["observation"] is None
        assert root["coverage"]["archive"] == root["coverage"]["observed"] == "unknown"
        assert root["native"]["cut_kind"] == "selected-native-sha256"
        assert "One selected PostgreSQL run" in root["coverage"]["note"]
        views.append(checked_view(catalog, raw, item["proof"]))
    original, successor = views
    assert (catalog / HEAD).read_bytes() == successor[0]
    browse_views(host, original, successor)
    print("Installed PostgreSQL: detached exact supplied inputs and GET-only Chromium "
          "across pinned generation turnover passed.")


def browse_views(host, original, successor, *, managed=False):
    catalog = host / "catalog"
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

    def open_asset(page):
        page.get_by_label("Collection").select_option("asset")
        page.get_by_label("Exact ID").fill(ASSET)
        page.get_by_role("button", name="Find").click()
        page.get_by_role("button", name=f"{ASSET} — {ASSET}").click()

    def inspect(page, requests, url, view):
        _, root, pages, proof = view
        open_asset(page)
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
        copies = [ref["path"] for ref in root["archives"]]
        allowed = {"", HEAD, "catalog.js", "catalog.css", "source.js", *pages, *copies}
        assert requests.count(("GET", url + HEAD)) == 1
        assert all(method == "GET" and target.startswith(url) and target.removeprefix(url) in allowed
                   for method, target in requests)
        assert [target for _, target in requests if "/manifests/" in target] == [url + p for p in copies]

    switch(original[0])
    with sync_playwright() as pw, server(host) as url:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            pinned, requests = start(browser, url, original[1])
            switch(successor[0])
            inspect(pinned, requests, url, original)
            fresh, fresh_requests = start(browser, url, successor[1])
            inspect(fresh, fresh_requests, url, successor)
            if managed:
                copy = catalog / successor[1]["archives"][-1]["path"]
                copy.rename(host / "missing-ack")
                bad, _ = start(browser, url, successor[1])
                open_asset(bad)
                expect(bad.locator("#status")).to_contain_text("Catalog data unavailable or invalid")
                expect(bad.get_by_text("Supplied execution inputs", exact=True)).to_have_count(0)
        finally:
            browser.close()


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--postgres":
        browse_postgres(*(Path(arg).resolve(strict=True) for arg in sys.argv[2:]))
        raise SystemExit(0)
    flow = Path(sys.argv[1]).resolve(strict=True)
    managed = sys.argv[2:] == ["--managed"]
    assert managed or not sys.argv[2:]
    with tempfile.TemporaryDirectory(prefix="rf-dependent-static-") as scratch:
        browse(flow, Path(scratch), managed=managed)
    route = "managed publication" if managed else "unregistered export"
    print(f"Installed SQLite: exact supplied-input {route}, crossed and missing selection refusal, "
          "and GET-only Chromium across pinned generation turnover passed.")
