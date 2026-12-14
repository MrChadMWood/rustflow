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
CAPTURE_RUN = "local-preview-inbox-capture-v1"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def private_json(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as file:
        json.dump(data, file)


def publish_journey(flow, state, destination, *, observe=False, pair=False):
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
    if observe or pair:
        views = publish_observed(flow, state, destination, invoke, publish, successor, third_pin, pair=pair)
        return views, manifests
    return [(first_root, [first]), (second_root, [first, second])], manifests


def publish_observed(flow, state, destination, invoke, publish, native, previous, *, pair=False):
    python = flow.with_name("python")
    sdk = Path(subprocess.check_output(
        [python, "-I", "-B", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
        text=True, timeout=10,
    ).strip())
    assert sdk.is_relative_to(flow.parent.parent)
    sys.path.insert(0, str(sdk))
    from flow_sdk.observations import publish_openlineage_segment

    def intent(number):
        return f"command:r128:{number:032x}"

    workspace = state / "observations"
    producer = state / "producer"
    producer.mkdir(mode=0o700)

    def observe(action, *args):
        return json.loads(invoke("observation", action, workspace, *args))

    init = observe("init", intent(1))
    support = init["openlineage_bundle_digest"]
    registration = dict(
        wire="rf-local-indexed-observation-dev/1",
        source=dict(schema_version=1, profile="INDEXED_BATCHES/1", source_id="orders",
                    locator_scope="direct-local-files", privacy_policy_id="EXACT_NONSECRET_OBSERVATION_V1",
                    source_policy_id="immutable-generation/1", operational_profile_id=init["operational_profile_id"],
                    producer_registration_id="orders-owner"),
        producer_id="publisher", generation_id="generation", head_locator="head.json",
        producer_order_contract="rf-generation-u64-order/1", event_key_contract=None,
        event_schema_bundle_digest=support, facet_schema_bundle_digest=support, required_facets=[],
        head_policy="exclusive-owner-replace/1", framing="openlineage-2-0-2-jsonl/1",
    )
    config = state / "registration.json"
    private_json(config, registration)
    source = observe("register", intent(2), producer, config)
    observe("catalog", intent(3), intent(2))
    other_root = state / "other-producer"
    other_root.mkdir(mode=0o700)
    other_registration = dict(registration, source=dict(registration["source"], source_id="other-orders",
                                                       producer_registration_id="other-owner"))
    private_json(config, other_registration)
    other_source = observe("register", intent(8), other_root, config)
    other_workspace = json.loads(invoke("observation", "init", state / "other-observations", intent(1)))

    def event(output, when):
        return json.dumps(dict(
            schemaURL="https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent",
            producer="urn:test:producer", eventTime=when,
            job=dict(namespace="warehouse", name="build", facets={
                "lineage": dict(
                    _producer="urn:test:producer",
                    _schemaURL="https://openlineage.io/spec/facets/1-0-0/LineageFacet.json#/$defs/LineageJobFacet",
                    entries=[dict(namespace="warehouse", name=output, type="DATASET",
                                  inputs=[dict(namespace="warehouse", name="landing", type="DATASET")])],
                ),
                "custom": {"_producer": "urn:test:producer", "_schemaURL": "https://never-fetch.invalid/v1",
                           "private_note": "raw-facet-marker"},
            }),
        ), separators=(",", ":")).encode() + b"\n"

    if pair:
        return publish_observed_pair(
            state, destination, native, previous, invoke, publish, observe, intent, event,
            init, (producer, registration, source), (other_root, other_registration, other_source),
            publish_openlineage_segment,
        )

    head = publish_openlineage_segment(producer, registration,
                                      event("original-output", "2026-11-01T00:00:00Z"),
                                      locator="original.jsonl", maximum_bytes=16384)
    first = observe("step", intent(4), intent(3), producer)["turn"]
    assert first["record"]["payload"]["data"]["status"] == "APPLIED"
    selection = dict(
        workspace=str(workspace), workspace_id=init["receipt"]["workspace_id"],
        incarnation=init["receipt"]["incarnation"], catalog_intent=intent(3), source_intent=intent(2),
        source_registration_record_id=source["record"]["record_id"],
    )
    original = dict(native, generation="observed-first", expected=previous, observation=selection)
    head_path = destination / HEAD
    native_root = head_path.read_bytes()
    request = state / "request.json"
    private_json(request, original)
    invoke("catalog", "publish-managed", state / "history.json", request,
           "--capture-pins", config, error="INVALID_MANAGED_CATALOG_REQUEST")
    assert head_path.read_bytes() == native_root
    for generation, crossed in (
        ("wrong-source", dict(selection, source_intent=intent(8),
                              source_registration_record_id=other_source["record"]["record_id"])),
        ("wrong-workspace", dict(selection, workspace_id=other_workspace["receipt"]["workspace_id"])),
        ("wrong-registration", dict(selection, source_registration_record_id=other_source["record"]["record_id"])),
    ):
        publish(dict(original, generation=generation, observation=crossed), error="CATALOG_MANAGED_REFUSED")
        assert head_path.read_bytes() == native_root
        assert not (destination / "generations" / generation).exists()

    def check_cut(raw, turn):
        root = json.loads(raw)
        view = observe("lineage-snapshot", intent(3), intent(2))
        assert view["native_authority"] is False
        cut = root["observation"]
        assert cut["scope"] == {name: view[name] for name in (
            "workspace_id", "incarnation", "catalog_intent", "source_intent",
            "source_id", "source_registration_record_id",
        )}
        for field in ("as_of_cut", "applied_progress", "latest_source_turn"):
            assert cut[field] == view[field]
        assert cut["applied_progress"]["receipt"]["record_id"] == turn["record"]["record_id"]
        assert root["native"] == json.loads(native_root)["native"]
        assert str(workspace).encode() not in raw and b"raw-facet-marker" not in raw

    original_pin = publish(original)
    original_root = head_path.read_bytes()
    check_cut(original_root, first)
    assert publish(original) == original_pin

    late = event("late-output", "2025-11-01T00:00:00Z")
    head = publish_openlineage_segment(producer, registration, late, locator="late.jsonl",
                                      previous_head=head, maximum_bytes=16384)
    second = observe("step", intent(5), intent(3), producer)["turn"]
    assert second["record"]["payload"]["data"]["capture_bytes"].encode("latin1") == late
    publish_openlineage_segment(producer, registration, b"{\n", locator="poison.jsonl", previous_head=head)
    poison = observe("step", intent(6), intent(3), producer)["turn"]
    assert poison["record"]["payload"]["data"]["status"] == "POISON"
    producer.rename(state / "producer-offline")
    assert publish(original) == original_pin and head_path.read_bytes() == original_root
    successor = dict(original, generation="observed-second", expected=original_pin)
    successor_pin = publish(successor)
    successor_root = head_path.read_bytes()
    check_cut(successor_root, second)
    assert json.loads(successor_root)["observation"]["latest_source_turn"]["status"] == "POISON"

    workspace.rename(state / "observations-offline")
    assert publish(original) == original_pin and head_path.read_bytes() == successor_root
    assert publish(successor) == successor_pin and head_path.read_bytes() == successor_root
    publish(dict(original, observation=dict(selection, catalog_intent=intent(7))),
            error="CATALOG_MANAGED_REFUSED")
    [index] = json.loads(original_root)["indexes"]["observed"]
    observed_page = destination / index["ref"]["path"]
    page_bytes = observed_page.read_bytes()
    observed_page.write_bytes(page_bytes + b" ")
    publish(original, error="CATALOG_MANAGED_REFUSED")
    observed_page.write_bytes(page_bytes)
    assert (destination / original_pin["path"]).read_bytes() == original_root
    assert head_path.read_bytes() == successor_root

    batches = native["batches"]
    verify_retention(invoke, state, destination, (original_pin, batches), (successor_pin, batches))
    return [(original_root, batches), (successor_root, batches)]


def publish_observed_pair(state, destination, native, previous, invoke, publish, observe, intent,
                          event, init, first, second, publish_segment):
    workspace = state / "observations"
    head = destination / HEAD
    native_root = head.read_bytes()
    catalog = intent(30)
    registered = observe("catalog", catalog, intent(8), intent(2))
    assert registered["record"]["payload"]["data"]["sources"] == [intent(8), intent(2)]
    selections = [dict(
        workspace=str(workspace), workspace_id=init["receipt"]["workspace_id"],
        incarnation=init["receipt"]["incarnation"], catalog_intent=catalog, source_intent=intent(n),
        source_registration_record_id=receipt["record"]["record_id"],
    ) for n, (_, _, receipt) in [(8, second), (2, first)]]

    def step(n, root, status):
        turn = observe("step", intent(n), catalog, root)["turn"]
        assert turn["record"]["payload"]["data"]["status"] == status
        return turn

    def views():
        return [observe("lineage-snapshot", catalog, key["source_intent"]) for key in selections]

    def assert_cut(raw):
        root = json.loads(raw)
        assert root["native"] == json.loads(native_root)["native"]
        for cut, source in zip(root["observation"], views(), strict=True):
            assert source["native_authority"] is False
            assert cut["scope"] == {name: source[name] for name in (
                "workspace_id", "incarnation", "catalog_intent", "source_intent",
                "source_id", "source_registration_record_id",
            )}
            assert all(cut[key] == source[key] for key in ("as_of_cut", "applied_progress", "latest_source_turn"))
        assert str(workspace).encode() not in raw and b"raw-facet-marker" not in raw

    shared = event("equal-output", "2026-11-01T00:00:00Z")
    first_root, first_reg, _ = first
    second_root, second_reg, _ = second
    first_head = publish_segment(first_root, first_reg, shared, locator="equal.jsonl")
    second_head = publish_segment(second_root, second_reg, shared, locator="equal.jsonl")
    step(31, second_root, "APPLIED")
    original = dict(native, generation="pair-original", expected=previous, observation=selections)

    def reject(name, expected_root, *, selection=selections, predecessor=previous,
               error="CATALOG_MANAGED_REFUSED"):
        publish(dict(original, generation=name, expected=predecessor, observation=selection), error=error)
        assert head.read_bytes() == expected_root and not (destination / "generations" / name).exists()

    reject("pair-missing-progress", native_root)
    step(32, first_root, "APPLIED")
    for name, wrong in (
        ("duplicate", [selections[0], selections[0]]),
        ("reversed", list(reversed(selections))),
        ("registration", [dict(selections[0], source_registration_record_id=selections[1]["source_registration_record_id"]),
                          dict(selections[1], source_registration_record_id=selections[0]["source_registration_record_id"])]),
        ("catalog", [dict(selection, catalog_intent=intent(3)) for selection in selections]),
        ("workspace", [dict(selections[0], workspace=str(state / "other-observations")), selections[1]]),
        ("missing-source", [dict(selections[0], source_intent=intent(999)), selections[1]]),
    ):
        reject("pair-" + name, native_root, selection=wrong)
    reject("pair-oversize", native_root, selection=[*selections, selections[0]],
           error="INVALID_MANAGED_CATALOG_REQUEST")
    request = state / "request.json"
    private_json(request, original)
    invoke("catalog", "publish-managed", state / "history.json", request,
           "--capture-pins", request, error="INVALID_MANAGED_CATALOG_REQUEST")
    assert head.read_bytes() == native_root

    original_pin = publish(original)
    first_sealed = head.read_bytes()
    assert_cut(first_sealed)
    first_views = views()
    lhs, rhs = ({entry for claim in source["edge_claims"] for entry in claim["occurrences"]}
                for source in first_views)
    assert lhs and rhs and lhs.isdisjoint(rhs)
    publish_segment(second_root, second_reg, event("late-pair-output", "2025-11-01T00:00:00Z"),
                    locator="late.jsonl", previous_head=second_head)
    step(33, second_root, "APPLIED")
    successor = dict(original, generation="pair-successor", expected=original_pin)
    successor_pin = publish(successor)
    second_sealed = head.read_bytes()
    assert_cut(second_sealed)
    assert views()[1]["applied_progress"] == first_views[1]["applied_progress"]
    publish_segment(first_root, first_reg, b"{\n", locator="poison.jsonl", previous_head=first_head)
    step(34, first_root, "POISON")
    # The first member still has a good applied turn, but a poisoned second
    # member must not advance the serving head using its old applied progress.
    reject("pair-poison", second_sealed, predecessor=successor_pin)
    assert views()[1]["applied_progress"] == first_views[1]["applied_progress"]
    first_root.rename(state / "first-offline")
    second_root.rename(state / "second-offline")
    workspace.rename(state / "observations-offline")
    assert publish(original) == original_pin and publish(successor) == successor_pin
    assert head.read_bytes() == second_sealed
    assert (destination / original_pin["path"]).read_bytes() == first_sealed
    assert (destination / successor_pin["path"]).read_bytes() == second_sealed
    batches = native["batches"]
    verify_retention(invoke, state, destination, (original_pin, batches), (successor_pin, batches))
    return [(first_sealed, batches), (second_sealed, batches)]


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
        page_paths = {row_index["ref"]["path"], row["detail"]["path"]}
        for index in root["indexes"]["observed"]:
            page_paths.add(index["ref"]["path"])
            rows = json.loads((destination / index["ref"]["path"]).read_bytes())["data"]
            page_paths.update(row["detail"]["path"] for row in rows)
        assert {p["path"] for p in point["pages"]} == page_paths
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

    old = report["previous"]["archives"][0]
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


def detach(destination, output, raw, selected, manifests, *, attempts=2):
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
    assert detail["id"] == RUN
    if root.get("packed_layout"):
        assert detail["attempts"] is None
    else:
        assert len(detail["attempts"]) == attempts
    pages = [index["ref"]["path"], row["detail"]["path"]]
    for observed in root["indexes"]["observed"]:
        pages.append(observed["ref"]["path"])
        for row in json.loads(member(observed["ref"], "pages"))["data"]:
            page = member(row["detail"], "pages")
            assert b"raw-facet-marker" not in page and b"never-fetch" not in page
            pages.append(row["detail"]["path"])
    assert len(root["archives"]) == len(selected)
    for ref, batch in zip(root["archives"], selected, strict=True):
        assert member(ref, "manifests") == manifests[batch]
    return root, pages


def browse(browser, base, root, pages, attested=None, inactive=False):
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
        run = RUN if attested is None else CAPTURE_RUN
        page.get_by_label("Exact ID").fill(run)
        page.get_by_role("button", name="Find").click()
        page.get_by_role("button", name=f"{run} — {run}", exact=True).click()
        if attested is None:
            expect(page.locator("#detail")).to_contain_text("accepted success (task first)")
            expect(page.locator("#detail")).to_contain_text("accepted success (task second)")
        else:
            view = page.get_by_role("region", name="Original owner-attested capture")
            if inactive:
                expect(page.locator("#detail")).to_contain_text("from an inactive SQLite deployment")
            report = attested["event_time"]
            evidence = report["evidence"]
            for label, value in (
                ("Original receipt commit", evidence["receipt"]["completion"]["commit"]),
                ("Capture window", evidence["window"]),
                ("Materialization", evidence["materialization"]),
                ("Owner attestation SHA-256", report["freshness"]["attestation_sha256"]),
                ("Policy expires at (exclusive Unix seconds)", report["freshness"]["expires_at"]),
                ("Evaluated at (Unix seconds)", report["evaluated_at"]),
                ("Status at pinned evaluation", "FRESH"),
                ("Accepted (Unix ms)", attested["acceptance_clock"]["accepted_ms"]),
                ("Recency status", "Not evaluated"),
            ):
                term = view.get_by_text(label, exact=True)
                expect(term.locator("xpath=following-sibling::dd[1]")).to_have_text(str(value))
            for heading in ("Owner testimony and observation window", "Pinned event-time prefix assessment",
                            "Native materialization recency"):
                expect(view.get_by_role("heading", name=heading)).to_be_visible()
            expect(view).to_contain_text("does not establish actual reads, version checks, consumption, or activation authority")
            assert [url for _, url in requests if "/pages/" in url] == [base + path for path in pages]
            assert not any("/manifests/" in url for _, url in requests)
        if isinstance(root["observation"], list):
            cuts = root["observation"]
            summary = page.locator("#snapshot")
            expect(summary).to_contain_text("captured separately from native state")
            for cut in cuts:
                expect(summary).to_contain_text(cut["scope"]["source_registration_record_id"])
                expect(summary).to_contain_text(cut["applied_progress"]["receipt"]["intent_id"])
            page.get_by_label("Collection").select_option("observed")
            page.get_by_label("Exact ID").fill("")
            for cut in cuts:
                source = cut["scope"]["source_id"]
                page.get_by_role("button", name="Find").click()
                page.get_by_role("button", name=f'["DATASET","warehouse","equal-output",null,null] — {source} —', exact=False).click()
                expect(page.locator("#detail")).to_contain_text(cut["scope"]["source_registration_record_id"])
                expect(page.locator("#detail")).to_contain_text("2026-11-01T00:00:00Z")
                page.get_by_role("button", name="Inspect ol:", exact=False).click()
                expect(page.locator("#detail")).to_contain_text('["DATASET","warehouse","landing",null,null]')
                expect(page.locator("#detail")).to_contain_text(cut["scope"]["source_registration_record_id"])
            page.get_by_role("button", name="Find").click()
            expect(page.get_by_role("button", name="late-pair-output", exact=False)).to_have_count(
                int(root["generation"] == "pair-successor")
            )
        elif cut := root["observation"]:
            summary = page.locator("#snapshot")
            expect(summary).to_contain_text("no shared observation snapshot")
            expect(summary).to_contain_text(cut["scope"]["workspace_id"])
            expect(summary).to_contain_text(cut["applied_progress"]["receipt"]["intent_id"])
            expect(summary).to_contain_text(cut["latest_source_turn"]["status"])
            page.get_by_label("Collection").select_option("observed")
            page.get_by_label("Exact ID").fill("")
            targets = [("original-output", "2026-11-01T00:00:00Z")]
            if root["generation"] == "observed-second":
                targets.append(("late-output", "2025-11-01T00:00:00Z"))
            for output, when in targets:
                page.get_by_role("button", name="Find").click()
                expect(page.locator("#results button")).to_have_count(len(targets) + 1)
                page.get_by_role("button", name=output, exact=False).click()
                expect(page.locator("#detail")).to_contain_text("Observed endpoint only; no native binding")
                expect(page.locator("#detail")).to_contain_text(when)
                page.get_by_role("button", name="Inspect ol:", exact=False).click()
                expect(page.locator("#detail")).to_contain_text('["DATASET","warehouse","landing",null,null]')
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


def browse_attested(destination, inactive=False):
    assert destination.name == "catalog"
    assert not any(p.suffix in (".sqlite", ".parquet") for p in destination.rglob("*"))
    root = json.loads((destination / HEAD).read_bytes())
    [index] = root["indexes"]["run"]
    [row] = json.loads((destination / index["ref"]["path"]).read_bytes())["data"]
    detail = json.loads((destination / row["detail"]["path"]).read_bytes())["data"]
    with sync_playwright() as pw, server(destination.parent) as base:
        browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            browse(browser, base, root, [index["ref"]["path"], row["detail"]["path"]],
                   detail["attested_capture"], inactive=inactive)
        finally:
            browser.close()
    print("Original attested capture: exact evidence and separate acceptance clock over stopped GET-only catalog passed.")


def main():
    if len(sys.argv) == 3 and sys.argv[1] in ("--attested-catalog", "--inactive-attested-catalog"):
        browse_attested(Path(sys.argv[2]).resolve(strict=True), inactive=sys.argv[1] == "--inactive-attested-catalog")
        return
    flow = Path(sys.argv[1]).resolve(strict=True)
    observe = sys.argv[2:] == ["--observed"]
    pair = sys.argv[2:] == ["--observed-pair"]
    assert observe or pair or not sys.argv[2:]
    assert flow.is_file() and flow.name == "flow"
    with tempfile.TemporaryDirectory(prefix="rf-managed-native-") as tmp:
        work = Path(tmp).resolve()
        detached = work / "detached"
        destination = work / "managed"
        state = work / "state"
        generations, manifests = publish_journey(flow, state, destination, observe=observe, pair=pair)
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
    detail = "; observed cut replayed with the observation store offline" if observe or pair else ""
    print("Installed managed catalog: expected head, exact retry, read-only retention and detached GET-only browser passed"
          + detail + ".")


if __name__ == "__main__":
    main()
