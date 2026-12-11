"""Serve installed managed packed outcomes with only the sealed static files."""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from managed_native_browser_test import (
    FRONTEND, HEAD, RUN, browse, detach, digest, expect, private_json, server, sync_playwright,
)


def pin(path, data):
    return {"path": path, "sha256": "sha256:" + digest(data), "size": len(data)}


def snapshot(directory):
    return {p: (p.stat().st_ino, digest(p.read_bytes())) for p in directory.rglob("*") if p.is_file()}


def publish(flow, root):
    state, dst = root / "state", root / "managed"
    archive, control = state / "archive", state / "control"
    for directory in (state, dst, archive, control):
        directory.mkdir(mode=0o700)
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def call(*args, error=None):
        result = subprocess.run([flow, *args], cwd=state, env=env, capture_output=True, timeout=30)
        if error:
            assert result.returncode and not result.stdout, result
            assert result.stderr == f"flow-local: {error}\n".encode(), result
            return
        assert result.returncode == 0 and not result.stderr, result
        return json.loads(result.stdout)

    source, db_path = state / "tasks.py", state / "native.sqlite"
    tasks = ["first", "second", *(f"task_{i}" for i in range(3, 10))]
    source.write_text("from flow_sdk.local import task\n" + "".join(
        f"@task\ndef {task}():\n    return {i}\n" for i, task in enumerate(tasks)
    ), encoding="utf-8")
    call("run", source, "--db", db_path)
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        namespace, incarnation = db.execute("SELECT namespace, incarnation FROM deployment").fetchone()
        events = {
            event: dict(event_id=event, invocation=dict(run=run, revision=rev, task=task),
                        epoch=str(epoch), succeeded=bool(succeeded), outcome_digest=outcome)
            for event, run, rev, task, epoch, succeeded, outcome in db.execute(
                "SELECT commit_id, run, revision, task, epoch, succeeded, digest FROM accepted"
            )
        }
    assert len(events) == len(tasks) and {e["invocation"]["run"] for e in events.values()} == {RUN}
    profile = state / "history.json"
    owner = dict(version=1, namespace=namespace, incarnation=incarnation, native_db=str(db_path),
                 archive=str(archive), control=str(control), destination=str(dst))
    private_json(profile, owner)
    owner["scope"] = call("history", "enroll", profile)["scope"]
    private_json(profile, owner)
    acks, manifests, expected = {}, {}, {}
    limits = (2, 1, 2, 3, 1)
    for limit in limits:
        exported = call("history", "export-next", profile, "--limit", str(limit), "--run", RUN)
        assert exported["status"] == "acknowledged"
        ack = exported["manifest"]
        data = (archive / ack["path"]).read_bytes()
        assert ack == pin(ack["path"], data)
        manifest = json.loads(data)
        assert len(manifest["member_ids"]) == limit
        batch = manifest["batch_id"]
        acks[batch], manifests[batch] = ack, data
        expected[batch] = [events[e] for e in manifest["member_ids"]]
    assert len(acks) == len(limits)
    ids = sorted(acks)
    ack_file, request = state / "acks.json", state / "request.json"

    def pack(selected):
        private_json(ack_file, dict(manifests=[acks[b] for b in reversed(selected)]))
        reply = call("history", "pack", profile, ack_file)
        assert reply["status"] == "packed"
        return reply

    def manage(selection, *, error=None, extra=()):
        private_json(request, selection)
        reply = call("catalog", "publish-managed", profile, request, *extra, error=error)
        if reply:
            assert reply["status"] == "acknowledged" and reply["generation"] == selection["generation"]
            return reply["root"]

    pair, full, crossed = (pack(selection) for selection in (ids[:2], ids[:4], ids[1:]))
    original_archive = snapshot(archive)
    old = dict(generation="original", expected=None, run=RUN, assets=[], batches=ids[:1])
    old_pin = manage(old)
    head = dst / HEAD
    original = head.read_bytes()
    pair_request = dict(old, generation="packed-two", expected=old_pin, batches=ids[:2],
                        packed_layout=pair["layout"])
    old_reader = {p: state for p, state in snapshot(dst).items() if p != head}
    pair_pin = manage(pair_request)
    assert pair_pin == pin(pair_pin["path"], head.read_bytes())
    pair_root = head.read_bytes()

    request_full = dict(pair_request, generation="packed-four", expected=pair_pin, batches=ids[:4],
                        packed_layout=full["layout"])
    refused = "CATALOG_MANAGED_REFUSED"
    invalid = "INVALID_MANAGED_CATALOG_REQUEST"
    before = snapshot(dst)

    def reject(*, error=refused, extra=(), **changes):
        selection = dict(request_full, generation=f"refused-{reject.count}", **changes)
        reject.count += 1
        manage(selection, error=error, extra=extra)
        assert snapshot(dst) == before

    reject.count = 0
    reject(packed_layout=crossed["layout"])
    reject(batches=ids[1:])
    reject(run="another-run")
    reject(expected=old_pin)
    reject(assets=["unsupported-paired-asset"])
    reject(observation=dict(
        workspace=str(state), workspace_id="workspace:r128:" + "0" * 32,
        incarnation="incarnation:r128:" + "1" * 32, catalog_intent="command:r128:" + "2" * 32,
        source_intent="command:r128:" + "3" * 32,
        source_registration_record_id="observation:sha256:" + "4" * 64,
    ))
    reject(error=invalid, extra=("--capture-pins", ack_file))
    for proof in (full["layout"], full["parquet"], acks[ids[0]]):
        path = archive / proof["path"]
        saved = state / "saved"
        path.rename(saved)
        reject()
        assert not path.exists()
        saved.rename(path)
        raw = path.read_bytes()
        damaged = bytes([raw[0] ^ 1]) + raw[1:]
        path.write_bytes(damaged)
        reject()
        assert path.read_bytes() == damaged
        path.write_bytes(raw)
    assert snapshot(archive) == original_archive
    full_pin = manage(request_full)
    assert full_pin == pin(full_pin["path"], head.read_bytes())
    full_root = head.read_bytes()
    assert json.loads(full_root)["packed_layout"] == full["layout"]
    installed = snapshot(dst)
    assert all(installed[path] == state for path, state in old_reader.items())
    assert manage(old) == old_pin and manage(pair_request) == pair_pin and manage(request_full) == full_pin
    manage(dict(request_full, packed_layout=crossed["layout"]), error=refused)
    assert snapshot(dst) == installed and snapshot(archive) == original_archive
    previous = state / "previous.json"
    private_json(previous, pair_pin)
    retention = call("history", "inspect-retention", profile, previous)
    assert retention["previous"]["packed_layout"] == pair["layout"]
    assert retention["head"]["packed_layout"] == full["layout"]
    assert retention["previous"]["root"] == pair_pin and retention["head"]["root"] == full_pin
    # Replay must still validate pack proof, even for an already completed root.
    full_layout = archive / full["layout"]["path"]
    full_layout.rename(state / "saved-layout")
    manage(request_full, error=refused)
    call("history", "inspect-retention", profile, previous, error="HISTORY_RETENTION_UNAVAILABLE")
    assert snapshot(dst) == installed
    (state / "saved-layout").rename(full_layout)

    detached = root / "detached"
    views = []
    for raw, selected in ((original, ids[:1]), (pair_root, ids[:2]), (full_root, ids[:4])):
        gen = json.loads(raw)["generation"]
        catalog, pages = detach(dst, detached / gen / "catalog", raw, selected, manifests, attempts=len(tasks))
        groups = [dict(batch_id=batch, outcomes=expected[batch]) for batch in selected]
        views.append((catalog, pages, groups))
    shutil.rmtree(state)
    shutil.rmtree(dst)
    assert set(root.iterdir()) == {detached}
    assert not any(p.suffix in (".sqlite", ".parquet") for p in detached.rglob("*"))
    return detached, views


def browse_pack(browser, base, root, pages, groups, *, error=False):
    page = browser.new_page()
    requests = []
    manifests = [ref["path"] for ref in root["archives"]]
    allowed = {base + path for path in ("", HEAD, *FRONTEND, *pages, *manifests)}

    def get_only(route):
        request = route.request
        requests.append((request.method, request.url))
        if request.method == "GET" and request.url in allowed:
            route.continue_()
        else:
            route.abort()

    page.route("**/*", get_only)
    try:
        page.goto(base)
        expect(page.locator("#snapshot")).to_contain_text(root["packed_layout"]["sha256"])
        page.get_by_label("Collection").select_option("run")
        page.get_by_label("Exact ID").fill(RUN)
        page.get_by_role("button", name="Find").click()
        page.get_by_role("button", name=f"{RUN} — {RUN}", exact=True).click()
        if error:
            expect(page.locator("#status")).to_contain_text("Catalog data unavailable or invalid")
            expect(page.get_by_role("heading", name="Verified packed outcomes")).to_have_count(0)
        else:
            expect(page.get_by_role("heading", name="Verified packed outcomes")).to_be_visible()
            actual = page.locator("#detail > ul > li")
            expect(actual).to_have_count(len(groups))
            for i, group in enumerate(groups):
                node = actual.nth(i)
                expect(node.locator("strong")).to_have_text(group["batch_id"])
                rows = node.locator("li")
                expect(rows).to_have_count(len(group["outcomes"]))
                for j, event in enumerate(group["outcomes"]):
                    expect(rows.nth(j).locator("dd")).to_have_text([
                        event["event_id"], event["invocation"]["revision"], event["invocation"]["task"],
                        event["epoch"], "Succeeded" if event["succeeded"] else "Failed", event["outcome_digest"],
                    ])
            assert [url for _, url in requests if "/manifests/" in url] == [base + p for p in manifests]
        assert requests.count(("GET", base + HEAD)) == 1
        assert all(method == "GET" and url in allowed for method, url in requests)
    finally:
        page.close()


def main():
    flow = Path(sys.argv[1]).resolve(strict=True)
    assert flow.name == "flow"
    with tempfile.TemporaryDirectory(prefix="rf-managed-packed-") as tmp:
        detached, views = publish(flow, Path(tmp).resolve())
        with sync_playwright() as pw, server(detached) as base:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                for root, pages, groups in views:
                    url = base.removesuffix("catalog/") + f"{root['generation']}/catalog/"
                    if root.get("packed_layout"):
                        browse_pack(browser, url, root, pages, groups)
                    else:
                        browse(browser, url, root, pages)
                root, pages, groups = views[-1]
                catalog = detached / root["generation"] / "catalog"
                path = catalog / root["archives"][-1]["path"]
                original = path.read_bytes()
                path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
                browse_pack(browser, url, root, pages, groups, error=True)
                path.unlink()
                browse_pack(browser, url, root, pages, groups, error=True)
                path.write_bytes(original)
                crossed = dict(root, archives=list(reversed(root["archives"])))
                (catalog / HEAD).write_text(json.dumps(crossed), encoding="utf-8")
                browse_pack(browser, url, crossed, pages, groups, error=True)
            finally:
                browser.close()
    print("Installed managed packed catalog: two and four ACKs, retained reader, exact replay, and stopped GET-only outcomes passed.")


if __name__ == "__main__":
    main()
