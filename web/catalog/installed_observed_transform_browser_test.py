"""Attribute stopped transform edges to exact installed observation receipts."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def observe(obs, cleanup):
    journey = obs.StandardObservationJourney()
    cleanup.callback(journey.doCleanups)
    journey.setUp()
    registration = journey.register("jsonl")

    def facet(schema, **values):
        return dict(_producer="urn:test:emitter", _schemaURL=schema, **values)

    def column(name, field, relation, subtype):
        return obs.named(name, field=field, transformations=[dict(type=relation, subtype=subtype)])

    def version(value):
        return facet(obs.FACET + "1-0-0/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet",
                     datasetVersion=value)

    predicate = "s.source_version > t.source_version"
    sql = (
        "MERGE INTO target AS t USING landing AS s ON t.id = s.id "
        f"WHEN MATCHED AND {predicate} THEN UPDATE SET value = s.value "
        "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)"
    )
    summary = facet(
        "urn:rustflow:openlineage:transform:1", operation="MERGE", matchPredicate="t.id = s.id",
        captureMethod="declared", branches=[
            dict(when="MATCHED", action="UPDATE", predicate=predicate, assignments={"value": "s.value"}),
            dict(when="NOT_MATCHED", action="INSERT", assignments={"id": "s.id", "value": "s.value"}),
        ],
    )
    job_facets = dict(sql=facet(obs.FACET + "1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet",
                               query=sql, dialect="postgresql"))
    lineage = facet(
        obs.FACET + "1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
        fields={"value": {"inputFields": [column("landing", "value", "DIRECT", "IDENTITY")]}},
        dataset=[column("target", "id", "INDIRECT", "JOIN"), column("landing", "id", "INDIRECT", "JOIN"),
                 column("landing", "source_version", "INDIRECT", "FILTER"),
                 column("target", "source_version", "INDIRECT", "FILTER")],
    )
    records = []
    times = ["2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z"]
    for i, when in enumerate(times):
        facets = dict(job_facets, rustflow_transform=summary) if i == 0 else job_facets
        records.append(obs.event(
            "RunEvent", event_time=when, eventType="COMPLETE", run={"runId": f"00000000-0000-0000-0000-{i+1:012d}"},
            job=obs.named("merge-orders", facets=facets),
            inputs=[obs.named("target", facets={"version": version(f"snapshot-{i}")}), obs.named("landing")],
            outputs=[obs.named("target", facets={"version": version(f"snapshot-{i+1}"), "columnLineage": lineage})],
        ))
    raw = b"\n".join(records) + b"\n"
    obs.publish_openlineage_segment(journey.source, registration, raw,
                                   locator="private-merge-segment.jsonl", maximum_bytes=16384)
    turn = journey.step(4)["turn"]
    data = turn["record"]["payload"]["data"]
    assert data["status"] == "APPLIED" and data["capture_bytes"].encode("latin1") == raw
    journey.source.rename(journey.root / "producer-offline")
    assert journey.step(4) == {"source_access": "NOT_REQUIRED", "turn": turn}
    assert journey.call("intent", intent=obs.intent(4)) == turn
    journey.assert_no_execution()

    private = journey.inspect()
    normalized = [a["payload"] for group in private["projection"] for a in group["alternatives"]
                  if a["payload"].get("support") == "NORMALIZED"]
    for kind, expected in [
        ("sql", job_facets["sql"]), ("merge_summary", summary), ("column_lineage", lineage),
    ]:
        matching = [item for item in normalized if item["normalized"]["kind"] == kind]
        assert matching and all(json.loads(item["raw"]) == expected for item in matching)
        assert all(all(item["normalized"]["body"][k] == v for k, v in expected.items() if not k.startswith("_"))
                   for item in matching)
    assert {item["normalized"]["body"]["datasetVersion"] for item in normalized
            if item["normalized"]["kind"] == "dataset_version"} == {"snapshot-0", "snapshot-1", "snapshot-2"}

    attribution = {}
    witnesses = []
    offset = 0
    for record, when, occurrence in zip(records, times, data["occurrences"], strict=True):
        physical = occurrence["physical"]
        assert physical[0] == registration["source"]["source_id"]
        assert physical[2] == occurrence["event_offset"] == str(offset)
        assert occurrence["event_length"] == str(len(record))
        assert occurrence["payload_digest"] == obs.digest(raw[offset:offset + len(record)]) == obs.digest(record)
        attribution[when] = obs.digest(obs._canonical(physical).encode())
        witnesses.append(dict(event_time=when, physical=physical, length=len(record),
                              occurrence=attribution[when], payload_digest=occurrence["payload_digest"]))
        offset += len(record) + 1
    snapshot = journey.lineage_snapshot()
    assert snapshot["native_authority"] is False
    assert snapshot["applied_progress"]["receipt"]["record_id"] == turn["record"]["record_id"]
    assert {claim["observed_event_time"]: claim["occurrences"] for claim in snapshot["edge_claims"]} == {
        when: [occurrence] for when, occurrence in attribution.items()
    }
    return journey.root, snapshot, attribution, witnesses


def browse(docroot, root, attribution):
    with sync_playwright() as playwright, server(docroot.parent) as url:
        browser = playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
        try:
            page = browser.new_page()
            requests = []
            page.on("request", lambda req: requests.append((req.method, req.url)))
            page.goto(url)
            expect(page.locator("#snapshot")).to_contain_text(root["observation"]["applied_progress"]["receipt"]["record_id"])
            page.get_by_label("Collection").select_option("observed")
            page.get_by_role("button", name="Find", exact=True).click()
            results = page.locator("#results")
            detail = page.locator("#detail")
            for field, relation, sources in [
                ("value", "DIRECT", [("landing", "value")]),
                (None, "INDIRECT", [(name, column) for name in ("landing", "target")
                                    for column in ("id", "source_version")]),
            ]:
                target = f'["DATASET","warehouse","target",{json.dumps(field)},null]'
                results.get_by_role("button", name=target, exact=False).click()
                expect(detail).to_contain_text("Observed endpoint only; no native binding")
                label = f"OpenLineage RunEvent / COLUMN_LINEAGE ({relation})"
                rows = detail.get_by_role("listitem").filter(has=page.get_by_text(label, exact=True))
                expect(detail.get_by_role("listitem")).to_have_count(len(sources) * len(attribution))
                for name, column in sources:
                    label = f'["DATASET","warehouse","{name}","{column}",null]'
                    endpoint = results.get_by_role("button", name=label, exact=False).inner_text().rsplit(" — ", 1)[1]
                    for when, occurrence in attribution.items():
                        exact = rows.filter(has_text=when).filter(has_text=occurrence)
                        expect(exact.get_by_role("button", name=f"Inspect {endpoint}", exact=True)).to_have_count(1)
                    row = rows.filter(has_text=next(iter(attribution)))
                    row.get_by_role("button", name=f"Inspect {endpoint}", exact=True).click()
                    expect(detail).to_contain_text(label)
                    page.get_by_role("button", name="Back to previous entity", exact=True).click()
            allowed = {"", "catalog-v1.json", "catalog.js", "source.js", "catalog.css"}
            pages = f'generations/{root["generation"]}/pages/'
            assert requests.count(("GET", url + "catalog-v1.json")) == 1
            assert all(method == "GET" and target.startswith(url)
                       and (target.removeprefix(url) in allowed or target.removeprefix(url).startswith(pages))
                       for method, target in requests), requests
        finally:
            browser.close()


def main():
    flow, = (Path(arg).resolve(strict=True) for arg in sys.argv[1:])
    source_root = Path(__file__).resolve().parents[2]
    python = flow.with_name("python")
    site = subprocess.check_output([python, "-IB", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
                                   text=True, timeout=10).strip()
    sys.path[:0] = [site, str(source_root / "tools" / "tests")]
    os.environ["FLOW_INSTALLED_OBSERVATION"] = str(flow)
    import test_standard_observation_journey as obs

    with tempfile.TemporaryDirectory(prefix="rf-static-observed-transform-") as name:
        work = Path(name)
        docroot = work / "http" / "catalog"
        docroot.mkdir(parents=True)
        with ExitStack() as cleanup:
            observation, snapshot, attribution, witnesses = observe(obs, cleanup)
            native = work / "native"
            native.mkdir(mode=0o700)
            artifacts = native / "cas"
            artifacts.mkdir(mode=0o700)
            db = native / "run.sqlite"
            source = native / "dag.py"
            source.write_text('from flow_sdk.local import task\n\n'
                              '@task(assets=["warehouse:target"])\ndef independent():\n    return b"native-only"\n')
            env = {key: val for key, val in os.environ.items() if key != "PYTHONPATH"}
            accepted = subprocess.run([flow, "materialize", source, "--db", db, "--artifact-root", artifacts],
                                      cwd=work, env=env, capture_output=True, timeout=40)
            assert accepted.returncode == 0, (accepted.stdout, accepted.stderr)
            assert json.loads(accepted.stdout)["status"] == "succeeded"
            subprocess.run([flow, "catalog", "export-sqlite", db, docroot, "local-materialization-v1",
                            "warehouse:target", "--observation", observation / "store", obs.intent(3), obs.intent(2)],
                           cwd=work, env=env, check=True, capture_output=True, timeout=30)
            root = json.loads((docroot / "catalog-v1.json").read_bytes())
            assert root["observation"]["applied_progress"] == snapshot["applied_progress"]
            shutil.rmtree(native)
        assert not observation.exists() and not native.exists()
        for member in docroot.rglob("*.json"):
            body = member.read_bytes()
            assert all(marker not in body for marker in (
                b"MERGE INTO", b"rustflow_transform", b"matchPredicate", b"captureMethod", b"source_version >",
                b"private-merge-segment.jsonl", b"urn:test:emitter",
            )), member
        browse(docroot, root, attribution)
        print(json.dumps(dict(generation=root["generation"], applied=root["observation"]["applied_progress"]["receipt"],
                              raw_occurrences=witnesses), sort_keys=True))
    print("PASS: stopped GET-only DIRECT/INDIRECT claims map to exact raw JSONL occurrences; "
          "SQL and optional ordered transform metadata are retained privately and excluded from export")


if __name__ == "__main__":
    main()
