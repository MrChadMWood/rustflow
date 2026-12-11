"""Wheel-installed managed SQLite publication, then detached GET-only browsing."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


FRONTEND = ("index.html", "catalog.js", "source.js", "catalog.css")
HEAD = "catalog-v1.json"
RUN = "local-preview-v1"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def private_json(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as file:
        json.dump(data, file)


def publish_journey(flow, state, destination):
    state.mkdir(mode=0o700)
    destination.mkdir(mode=0o700)
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def invoke(*args, error=None):
        result = subprocess.run(
            [flow, *args], cwd=state, env=env, capture_output=True, timeout=30,
        )
        if error:
            assert result.returncode and not result.stdout and error.encode() in result.stderr, result
            return result.stderr
        else:
            assert result.returncode == 0, result
            return result.stdout

    source = state / "tasks.py"
    source.write_text(
        "from flow_sdk.local import task\n"
        "@task\ndef first():\n    return 1\n"
        "@task\ndef second():\n    return 2\n",
        encoding="utf-8",
    )
    database = state / "native.sqlite"
    invoke("run", source, "--db", database)
    with sqlite3.connect(database.as_uri() + "?mode=ro", uri=True) as db:
        namespace, incarnation = db.execute("SELECT namespace, incarnation FROM deployment").fetchone()
        outcomes = dict(db.execute("SELECT commit_id, task FROM accepted WHERE run = ?", (RUN,)))
        assert set(outcomes.values()) == {"first", "second"}
    db.close()
    archive, control = (state / name for name in ("archive", "control"))
    for directory in (archive, control):
        directory.mkdir(mode=0o700)
    profile = state / "history.json"
    pins = dict(version=1, namespace=namespace, incarnation=incarnation, native_db=str(database),
                archive=str(archive), control=str(control), destination=str(destination))
    private_json(profile, pins)
    enrolled = json.loads(invoke("history", "enroll", profile))
    assert enrolled["status"] == "enrolled"
    pins["scope"] = enrolled["scope"]
    private_json(profile, pins)
    manifests = {}
    files = {}
    for _ in range(2):
        exported = json.loads(invoke("history", "export-next", profile, "--limit", "1"))
        assert exported["status"] == "acknowledged"
        pin = exported["manifest"]
        path = archive / pin["path"]
        data = path.read_bytes()
        assert pin["sha256"] == "sha256:" + digest(data) and pin["size"] == len(data)
        batch = json.loads(data)
        [event] = batch["member_ids"]
        assert event in outcomes
        manifests[batch["batch_id"]] = data
        files[batch["batch_id"]] = path, archive / batch["parquet"]["path"]
    assert len(manifests) == 2
    first, second = sorted(manifests)
    head = destination / HEAD
    request = state / "request.json"

    def publish(selection, error=None):
        private_json(request, selection)
        result = invoke("catalog", "publish-managed", profile, request, error=error)
        if error is None:
            reply = json.loads(result)
            assert reply["status"] == "acknowledged" and reply["generation"] == selection["generation"]
            return reply["root"]

    selection = dict(generation="first", expected=None, run=RUN, assets=[], batches=[first])
    private_json(request, selection)
    request.chmod(0o644)
    invoke("catalog", "publish-managed", profile, request, error="INVALID_MANAGED_CATALOG_REQUEST")
    request.chmod(0o600)
    assert not head.exists()
    first_pin = publish(selection)
    first_root = head.read_bytes()
    assert first_pin == dict(path="generations/first/root.json",
                             sha256="sha256:" + digest(first_root), size=len(first_root))
    assert publish(selection) == first_pin and head.read_bytes() == first_root

    successor = dict(selection, generation="second", expected=first_pin, batches=[first, second])
    for rejected in (
        dict(successor, generation="wrong-run", run="different-run"),
        dict(successor, generation="unknown-batch", batches=["sha256:" + "f" * 64]),
        dict(successor, generation="stale-head", expected=None),
        dict(successor, generation="crossed-head", expected=dict(first_pin, sha256="sha256:" + "0" * 64)),
        dict(selection, batches=[second]),
    ):
        publish(rejected, error="CATALOG_MANAGED_REFUSED")
        assert head.read_bytes() == first_root

    manifest, parquet = files[second]
    withheld = state / "withheld"
    parquet.rename(withheld)
    publish(dict(successor, generation="missing-parquet"), error="CATALOG_MANAGED_REFUSED")
    withheld.rename(parquet)
    manifest.rename(withheld)
    manifest.write_bytes(manifests[first])
    publish(dict(successor, generation="crossed-manifest"), error="CATALOG_MANAGED_REFUSED")
    withheld.replace(manifest)
    assert head.read_bytes() == first_root

    css = destination / "catalog.css"
    original_css = css.read_bytes()
    css.write_bytes(b"another reader version")
    publish(dict(successor, generation="crossed-reader"), error="CATALOG_MANAGED_REFUSED")
    assert css.read_bytes() == b"another reader version" and head.read_bytes() == first_root
    css.write_bytes(original_css)

    second_pin = publish(successor)
    assert second_pin != first_pin
    second_root = head.read_bytes()
    assert second_pin["sha256"] == "sha256:" + digest(second_root)
    assert publish(selection) == first_pin and head.read_bytes() == second_root
    assert publish(successor) == second_pin and head.read_bytes() == second_root
    source.unlink()
    verify_retention(invoke, state, destination, (first_pin, [first]), (second_pin, [first, second]))
    third_pin = publish(dict(successor, generation="third", expected=second_pin))
    observed = state / "previous-root.json"
    error = "HISTORY_RETENTION_UNAVAILABLE"
    assert invoke("history", "inspect-retention", profile, observed, error=error) == (
        f"flow-local: {error}\n".encode()
    )
    private_json(observed, second_pin)
    report = json.loads(invoke("history", "inspect-retention", profile, observed))
    assert report["previous"]["root"] == second_pin and report["head"]["root"] == third_pin
    return [(first_root, [first]), (second_root, [first, second])], manifests


def verify_retention(invoke, state, destination, previous, head):
    """Inspect with task code removed and all writers stopped."""
    profile = state / "history.json"
    observed = state / "previous-root.json"
    archive = state / "archive"
    private_json(observed, previous[0])

    def inspect(error=None):
        output = invoke("history", "inspect-retention", profile, observed, error=error)
        if error is None:
            assert str(state.parent).encode() not in output
            return json.loads(output)
        assert output == f"flow-local: {error}\n".encode()

    def verify_pin(directory, pin):
        assert not Path(pin["path"]).is_absolute()
        data = (directory / pin["path"]).read_bytes()
        assert pin["sha256"] == "sha256:" + digest(data) and pin["size"] == len(data)
        return data

    def check_root(point, expected):
        pin, batches = expected
        assert set(point) == {"root", "pages", "archives"}
        assert point["root"] == pin
        root = json.loads(verify_pin(destination, pin))
        [row_index] = root["indexes"]["run"]
        [row] = json.loads((destination / row_index["ref"]["path"]).read_bytes())["data"]
        assert {p["path"] for p in point["pages"]} == {row_index["ref"]["path"], row["detail"]["path"]}
        for page in point["pages"]:
            verify_pin(destination, page)
        assert [entry["batch_id"] for entry in point["archives"]] == batches
        for entry, ref in zip(point["archives"], root["archives"], strict=True):
            assert set(entry) == {"batch_id", "catalog_copy", "archive"}
            assert entry["catalog_copy"] == dict(ref, sha256="sha256:" + ref["sha256"])
            data = verify_pin(destination, entry["catalog_copy"])
            assert data == verify_pin(archive, entry["archive"]["manifest"])
            proof = json.loads(data)
            assert proof["batch_id"] == entry["batch_id"] and proof["parquet"] == entry["archive"]["parquet"]
            verify_pin(archive, entry["archive"]["parquet"])

    # Check managed contents (including the database and sidecar), ignoring
    # SQLite's ordinary transient WAL coordination files.
    def snapshot():
        files = [state / "native.sqlite"]
        files += [p for directory in (archive, state / "control", destination)
                  for p in directory.rglob("*") if p.is_file()]
        return {p: (p.stat().st_ino, digest(p.read_bytes())) for p in files}

    before = snapshot()
    report = inspect()
    assert set(report) == {"format", "previous", "head", "pending_export"}
    assert report["format"] == "rustflow.history-retention-report/1"
    assert report["pending_export"] == {"status": "absent"}
    check_root(report["previous"], previous)
    check_root(report["head"], head)
    assert snapshot() == before

    for wrong in (head[0], dict(previous[0], sha256="sha256:" + "0" * 64)):
        private_json(observed, wrong)
        inspect("HISTORY_RETENTION_UNAVAILABLE")
    private_json(observed, previous[0])
    observed.chmod(0o644)
    inspect("INVALID_HISTORY_ROOT_PIN")
    observed.chmod(0o600)

    [old] = report["previous"]["archives"]
    parquet = archive / old["archive"]["parquet"]["path"]
    saved = state / "temporarily-unavailable.parquet"
    parquet.rename(saved)
    inspect("HISTORY_RETENTION_UNAVAILABLE")
    assert not parquet.exists()
    saved.rename(parquet)
    copy = destination / old["catalog_copy"]["path"]
    original = copy.read_bytes()
    copy.write_bytes(b"damaged manifest copy")
    inspect("HISTORY_RETENTION_UNAVAILABLE")
    assert copy.read_bytes() == b"damaged manifest copy"
    copy.write_bytes(original)
    assert inspect() == report and snapshot() == before


def detach(destination, output, raw, selected, manifests):
    root = json.loads(raw)
    gen = root["generation"]
    assert (destination / "generations" / gen / "root.json").read_bytes() == raw
    output.mkdir(parents=True)
    (output / HEAD).write_bytes(raw)
    for name in FRONTEND:
        shutil.copyfile(destination / name, output / name)

    def member(ref, folder):
        path = ref["path"]
        assert path == f"generations/{gen}/{folder}/{ref['sha256']}.json"
        data = (destination / path).read_bytes()
        assert digest(data) == ref["sha256"] and len(data) == ref["size"]
        copy = output / path
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes(data)
        return data

    [index] = root["indexes"]["run"]
    [row] = json.loads(member(index["ref"], "pages"))["data"]
    assert row["id"] == RUN
    detail = json.loads(member(row["detail"], "pages"))["data"]
    assert detail["id"] == RUN and len(detail["attempts"]) == 2
    assert len(root["archives"]) == len(selected)
    for ref, batch in zip(root["archives"], selected, strict=True):
        assert member(ref, "manifests") == manifests[batch]
    return root, (index["ref"]["path"], row["detail"]["path"])


def browse(browser, base, root, pages):
    page = browser.new_page()
    requests = []
    manifest_paths = [ref["path"] for ref in root["archives"]]
    allowed = {base + path for path in ("", HEAD, *FRONTEND, *pages, *manifest_paths)}

    def get_only(route):
        req = route.request
        requests.append((req.method, req.url))
        if req.method == "GET" and req.url in allowed:
            route.continue_()
        else:
            route.abort()

    page.route("**/*", get_only)
    try:
        page.goto(base)
        expect(page.locator("#snapshot")).to_contain_text(root["generation"])
        expect(page.locator("#snapshot")).to_contain_text("Native: partial; archive: partial")
        page.get_by_label("Collection").select_option("run")
        page.get_by_label("Exact ID").fill(RUN)
        page.get_by_role("button", name="Find").click()
        page.get_by_role("button", name=f"{RUN} — {RUN}", exact=True).click()
        expect(page.locator("#detail")).to_contain_text("accepted success (task first)")
        expect(page.locator("#detail")).to_contain_text("accepted success (task second)")
        page.get_by_text("Accepted archive manifest references").click()
        for ref in root["archives"]:
            expect(page.locator("#manifests")).to_contain_text(ref["sha256"])
            data = page.evaluate("""async path => {
                const response = await fetch(path, {credentials: "omit"});
                if (!response.ok) throw new Error("Manifest GET failed");
                return Array.from(new Uint8Array(await response.arrayBuffer()));
            }""", ref["path"])
            assert digest(bytes(data)) == ref["sha256"] and len(data) == ref["size"]
        assert requests.count(("GET", base + HEAD)) == 1
        assert all(method == "GET" and url in allowed for method, url in requests)
        assert [url for _, url in requests if "/manifests/" in url] == [base + p for p in manifest_paths]
    finally:
        page.close()


def main():
    flow = Path(sys.argv[1]).resolve(strict=True)
    assert flow.is_file() and flow.name == "flow"
    with tempfile.TemporaryDirectory(prefix="rf-managed-native-") as tmp:
        work = Path(tmp).resolve()
        detached = work / "detached"
        destination = work / "managed"
        state = work / "state"
        generations, manifests = publish_journey(flow, state, destination)
        views = []
        for raw, selected in generations:
            generation = json.loads(raw)["generation"]
            views.append(detach(destination, detached / generation / "catalog", raw, selected, manifests))
        shutil.rmtree(state)
        shutil.rmtree(destination)
        assert set(work.iterdir()) == {detached}
        assert not any(path.suffix in (".sqlite", ".parquet") for path in detached.rglob("*"))
        with sync_playwright() as pw, server(detached) as base:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                for root, pages in views:
                    url = base.removesuffix("catalog/") + f"{root['generation']}/catalog/"
                    browse(browser, url, root, pages)
            finally:
                browser.close()
    print("Installed managed catalog: expected head, exact retry, read-only retention and detached GET-only browser passed.")


if __name__ == "__main__":
    main()
