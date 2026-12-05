"""Private exact batch handoff; inspect it with every RustFlow process stopped."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from browser_test import server
from fixture import FORMAT, publish_root, stage_frontend, write_member
from playwright.sync_api import expect, sync_playwright


def verified_projection(envelope):
    payload = envelope["payload"]
    if envelope["sha256"] != "sha256:" + hashlib.sha256(payload.encode()).hexdigest():
        raise ValueError("Transform projection does not match its exact cut and detail bytes")
    return json.loads(payload)


def stage(directory, generation, envelope):
    # The executable is a trusted private fixture. Digest validation rejects
    # mixing its cut or pages in transit; arbitrary envelopes are not issuers.
    projection = verified_projection(envelope)
    native, details = projection["native"], projection["details"]
    stage_frontend(directory)

    def member(type_, data):
        return write_member(directory, generation, "pages", dict(
            format=FORMAT, generation=generation, type=type_, kind="asset", data=data,
        ))

    rows = sorted(
        (dict(id=v["id"], label=v["label"], detail=member("detail", v)) for v in details),
        key=lambda row: row["id"],
    )
    index = member("index", rows)
    publish_root(directory, dict(
        format=FORMAT, generation=generation, mode="fixture",
        native=native,
        freshness=dict(captured_at=int(time.time()), stale_after_seconds=None),
        coverage=dict(native="partial", archive="unknown", observed="unknown", archive_watermark=None,
                      observed_watermark=None,
                      note=f'One exact source batch at revision cut {projection["source_revision_cut"]}; '
                           "target finality not evaluated."),
        archives=[], observation=None,
        indexes=dict(asset=[dict(first=rows[0]["id"], last=rows[-1]["id"], ref=index)], run=[], observed=[]),
    ))
    return index["path"], {row["id"]: row["detail"]["path"] for row in rows}


def inspect(browser, url, projection, index, paths, wrong_id, missing):
    assets, native = projection["details"], projection["native"]
    source, landing, target = assets
    view = browser.new_page()
    requests = []
    view.on("request", lambda req: requests.append((req.method, req.url)))
    try:
        view.goto(url)
        snapshot = view.locator("#snapshot")
        expect(snapshot).to_contain_text("One exact source batch at revision cut 1; target finality not evaluated.")
        expect(snapshot.locator("dt:text-is('Native cut') + dd")).to_have_text(
            f'{native["workspace"]} / {native["incarnation"]} / {native["read_cut"]} (selected-native-sha256)'
        )
        view.get_by_role("button", name=f'Target schema point — {target["id"]}', exact=True).click()
        detail = view.locator("#detail")

        def field(name, value):
            expect(detail.locator(f"dt:text-is('{name}') + dd")).to_have_text(value)

        def schema_point(asset):
            [point] = asset["partitions"]
            field("Version", point["version"] or "Unknown")
            field("Schema", point["schema"] or "Unknown")
            field("Checks", "Unknown")
            expect(detail.get_by_text(point["key"], exact=True)).to_be_visible()

        schema_point(target)
        expect(detail).to_contain_text("target materialization and consumption finality not evaluated")
        if missing:
            expect(detail.locator("h3:text-is('Upstream lineage evidence') + p")).to_have_text("Unknown")
            expect(detail.get_by_role("button", name=f'Inspect {landing["id"]}')).to_have_count(0)
            view.get_by_role("button", name=f'Accepted landing batch — {landing["id"]}', exact=True).click()
            schema_point(landing)
            expected = [index, paths[target["id"]], paths[landing["id"]]]
        else:
            [edge] = target["lineage"]
            field("Evidence kind", "declared")
            field("Source", "OpenLineage JobEvent (normalization declaration): "
                  "order → order_id (TRANSFORMATION); quantity → units (IDENTITY)")
            field("Confidence", "reported")
            field("Evidence ID", edge["evidence_id"])
            field("Partition mapping", "Unknown")
            detail.get_by_role("button", name=f'Inspect {landing["id"]}', exact=True).click()
            schema_point(landing)
            field("Evidence kind", "supplied")
            field("Evidence ID", landing["lineage"][0]["evidence_id"])
            detail.get_by_role("button", name=f'Inspect {source["id"]}', exact=True).click()
            schema_point(source)
            expected = [index, paths[target["id"]], index, paths[landing["id"]], index, paths[source["id"]]]

        view.get_by_label("Exact ID").fill(wrong_id)
        view.get_by_role("button", name="Find", exact=True).click()
        expect(view.locator("#status")).to_have_text("No match in this snapshot scope")
        expect(detail).to_be_empty()
        # The catalog adapter may resolve the same index again for exact lookup,
        # but must not fetch any other detail or fall back.
        fetched = [target.removeprefix(url) for _, target in requests if "/pages/" in target]
        lookup = [index] if min(paths) <= wrong_id <= max(paths) else []
        assert fetched == expected + lookup, fetched
        assert requests.count(("GET", url + "catalog-v1.json")) == 1
        allowed = {url + p for p in ("", "catalog-v1.json", "catalog.js", "source.js", "catalog.css", *expected)}
        assert all(method == "GET" and target in allowed for method, target in requests), requests
    finally:
        view.close()


def main():
    (helper,) = (Path(arg).resolve(strict=True) for arg in sys.argv[1:])
    with tempfile.TemporaryDirectory(prefix="rf-static-transform-") as temp:
        work = Path(temp)
        sources = work / "sources"
        sources.mkdir()
        result = subprocess.check_output(
            [helper, "--ignored", "--exact", "--nocapture", "--test-threads=1",
             "poll_observation::schema_lineage::exact_observed_schema_lineage_and_refusal"],
            env=dict(os.environ, TMPDIR=str(sources)), text=True, timeout=60,
        )
        [handoff] = [json.loads(line.removeprefix("CATALOG_TRANSFORM_HANDOFF "))
                     for line in result.splitlines() if line.startswith("CATALOG_TRANSFORM_HANDOFF ")]
        # The fixture has exited and removed all native sources before publication.
        assert not any(sources.iterdir())
        exact = verified_projection(handoff["present"])
        missing = verified_projection(handoff["unknown"])
        assert exact["native"] == missing["native"]
        assert exact["source_revision_cut"] == missing["source_revision_cut"] == "1"
        assert exact["selection"] == missing["selection"]
        present, unknown = exact["details"], missing["details"]
        assert present[:2] == unknown[:2]
        assert present[2]["id"] == unknown[2]["id"] == "target-schema-point:" + exact["selection"]
        schemas = [v["partitions"][0]["schema"] for v in present]
        assert len(set(schemas)) == 3 and all(s.startswith("sha256:") for s in schemas)
        assert unknown[2]["lineage"] is None
        assert unknown[2]["partitions"][0]["version"] is None
        assert unknown[2]["partitions"][0]["schema"] is None
        wrong_id = handoff["refused_materialization"]
        assert wrong_id not in {v["id"] for v in present}

        host = work / "http"
        exports = [
            (generation, projection, stage(host / generation / "catalog", generation, handoff[variant]))
            for generation, projection, variant in [
                ("schema-present", exact, "present"), ("schema-unknown", missing, "unknown"),
            ]
        ]

        def tree():
            return {p.relative_to(host): p.read_bytes() for p in host.rglob("*") if p.is_file()}

        before = tree()
        # A valid cut for the same landing receipt is not a publication cut
        # for the original projected observations. Refuse without switching.
        mixed = json.loads(handoff["present"]["payload"])
        mixed_cut = handoff["refused_native_cut"].removeprefix("sha256:")
        assert mixed_cut != mixed["native"]["read_cut"]
        mixed["native"]["read_cut"] = mixed_cut
        try:
            stage(host / "schema-present" / "catalog", "mixed-cut",
                  dict(handoff["present"], payload=json.dumps(mixed, separators=(",", ":"), ensure_ascii=False)))
        except ValueError as exc:
            assert "exact cut and detail bytes" in str(exc)
        else:
            raise AssertionError("mixed-cut publication succeeded")
        assert tree() == before
        with sync_playwright() as pw, server(host) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                for generation, projection, (index, paths) in exports:
                    inspect(browser, url.removesuffix("catalog/") + f"{generation}/catalog/",
                            projection, index, paths, wrong_id, missing=generation == "schema-unknown")
            finally:
                browser.close()
        assert tree() == before
    print("Stopped GET-only transform fixture: exact native cut and declared path, no target finality, "
          "same cut with Unknown target evidence, mixed-cut publication refused and correction absent")


if __name__ == "__main__":
    main()
