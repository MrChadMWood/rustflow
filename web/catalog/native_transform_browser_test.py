"""Private exact batch handoff; inspect it with every RustFlow process stopped."""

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


def stage(directory, generation, deployment, details):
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
        native=dict(workspace=deployment["namespace"], incarnation=deployment["incarnation"],
                    read_cut="1", cut_kind="sequence"),
        freshness=dict(captured_at=int(time.time()), stale_after_seconds=None),
        coverage=dict(native="partial", archive="unknown", observed="unknown", archive_watermark=None,
                      observed_watermark=None, note="One exact source batch; target finality not evaluated."),
        archives=[], observation=None,
        indexes=dict(asset=[dict(first=rows[0]["id"], last=rows[-1]["id"], ref=index)], run=[], observed=[]),
    ))
    return index["path"], {row["id"]: row["detail"]["path"] for row in rows}


def inspect(browser, url, assets, index, paths, wrong_id, missing):
    source, landing, target = assets
    view = browser.new_page()
    requests = []
    view.on("request", lambda req: requests.append((req.method, req.url)))
    try:
        view.goto(url)
        expect(view.locator("#snapshot")).to_contain_text("One exact source batch; target finality not evaluated.")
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
        present, unknown = handoff["present"], handoff["unknown"]
        assert present[:2] == unknown[:2]
        assert present[2]["id"] == unknown[2]["id"] == "target-schema-point:" + handoff["selection"]
        schemas = [v["partitions"][0]["schema"] for v in present]
        assert len(set(schemas)) == 3 and all(s.startswith("sha256:") for s in schemas)
        assert unknown[2]["lineage"] is None
        assert unknown[2]["partitions"][0]["version"] is None
        assert unknown[2]["partitions"][0]["schema"] is None
        wrong_id = handoff["refused_materialization"]
        assert wrong_id not in {v["id"] for v in present}

        host = work / "http"
        exports = [
            (generation, details, stage(host / generation / "catalog", generation, handoff["deployment"], details))
            for generation, details in [("schema-present", present), ("schema-unknown", unknown)]
        ]

        def tree():
            return {p.relative_to(host): p.read_bytes() for p in host.rglob("*") if p.is_file()}

        before = tree()
        with sync_playwright() as pw, server(host) as url:
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                for generation, details, (index, paths) in exports:
                    inspect(browser, url.removesuffix("catalog/") + f"{generation}/catalog/",
                            details, index, paths, wrong_id, missing=generation == "schema-unknown")
            finally:
                browser.close()
        assert tree() == before
    print("Stopped GET-only transform fixture: exact declared path, no target finality, "
          "original identity with Unknown target evidence, correction absent")


if __name__ == "__main__":
    main()
