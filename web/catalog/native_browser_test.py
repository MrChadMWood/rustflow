"""Native acceptance and passive OpenLineage capture -> engine-stopped browser."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import venv
from pathlib import Path

from browser_test import server
from playwright.sync_api import expect, sync_playwright


def observation_fixture(source_root, flow, sdk, cleanup, *, installed):
    # Use the observation owner's actual ingestion/provisioning fixture, then
    # inspect it solely through the bounded native catalog path.
    sys.path[:0] = [str(sdk), str(source_root / "tools" / "tests")]
    import test_standard_observation_journey as obs

    obs.INSTALLED_FLOW = str(flow) if installed else None
    obs.FLOW = None if installed else str(flow)
    journey = obs.StandardObservationJourney()
    cleanup.callback(journey.doCleanups)
    journey.setUp()
    reg = journey.register("jsonl")
    custom = dict(_producer="urn:test:emitter", _schemaURL="https://never-fetch.invalid/v1", flag="raw-facet-marker")

    def claim(source, target, when):
        facet = dict(_producer="urn:test:emitter",
                     _schemaURL=obs.FACET+"1-0-0/LineageFacet.json#/$defs/LineageJobFacet",
                     entries=[dict(target, type="DATASET", inputs=[dict(obs.named(source), type="DATASET")])])
        return obs.event("JobEvent", event_time=when, job=obs.named("build", facets={"lineage": facet, "custom": custom})) + b"\n"

    first = claim("a", {"namespace": "sales", "name": "Daily"}, "2026-11-01T00:00:00Z")
    head = obs.publish_openlineage_segment(journey.source, reg, first, locator="paths.jsonl")
    original = journey.step(4)["turn"]
    assert original["record"]["payload"]["data"]["status"] == "APPLIED"
    late = claim("b", obs.named("y"), "2025-11-01T00:00:00Z")
    head = obs.publish_openlineage_segment(journey.source, reg, late, locator="late.jsonl", previous_head=head)
    applied_turn = journey.step(5)["turn"]
    applied = applied_turn["record"]["payload"]["data"]
    assert applied["status"] == "APPLIED" and applied["capture_bytes"].encode("latin1") == late
    poison = claim("poison-input", obs.named("poison-output"), "2024-11-01T00:00:00Z")
    obs.publish_openlineage_segment(journey.source, reg, poison + b"{\n", locator="poison.jsonl", previous_head=head)
    refused = journey.step(6)["turn"]["record"]["payload"]["data"]
    assert refused["status"] == "POISON" and refused["occurrences"] == []
    assert refused["progress"] == applied["progress"]

    other = journey.root / "other"
    other.mkdir(mode=0o700)
    other_pin = journey.root / "other.json"
    other_pin.touch(mode=0o600)
    other_pin.write_text(obs._canonical(dict(reg, source=dict(reg["source"], source_id="other-source"))))
    journey.call("indexed-register", intent=obs.intent(8), directory=other, registration=other_pin)
    journey.source.rename(journey.root / "offline")
    replay = journey.step(5)
    assert replay["source_access"] == "NOT_REQUIRED" and replay["turn"] == applied_turn
    assert journey.call("intent", intent=obs.intent(5)) == applied_turn
    expected = journey.lineage_snapshot()
    assert expected["native_authority"] is False
    assert expected["applied_progress"]["receipt"]["intent_id"] == obs.intent(5)
    assert expected["latest_source_turn"]["receipt"]["intent_id"] == obs.intent(6)
    assert expected["applied_progress"]["progress"] == applied["progress"]
    assert len(expected["edge_claims"]) == 2
    options = ["--observation", str(journey.root / "store")]
    if not installed:
        options.append(str(journey.profile))
    options.extend((obs.intent(3), obs.intent(2)))
    crossed = [*options[:-1], obs.intent(8)]
    if not installed:
        options.append("--candidate-profile")
        crossed.append("--candidate-profile")
    return options, crossed, expected


def main():
    installed = sys.argv[1] == "--installed"
    if installed:
        [flow] = (Path(arg).resolve(strict=True) for arg in sys.argv[2:])
        helpers = []
    else:
        flow, flow_local, *helpers = (Path(arg).resolve(strict=True) for arg in sys.argv[1:])
    source_root = Path(__file__).resolve().parents[2]
    from contextlib import ExitStack

    with ExitStack() as cleanup:
        temp = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="rf-static-native-"))
        work = Path(temp)
        environment = flow.parent.parent if installed else work / "venv"
        if not installed:
            venv.create(environment, with_pip=False, symlinks=True)
        python = environment / "bin" / "python"
        site = Path(subprocess.check_output([python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
                                            text=True, timeout=10).strip())
        assert site.is_relative_to(environment)
        if not installed:
            for package in ("flow_sdk", "rustflow_worker"):
                shutil.copytree(source_root / "python" / package, site / package,
                                ignore=shutil.ignore_patterns("__pycache__", "_bin"))
            binaries = site / "flow_sdk" / "_bin"
            binaries.mkdir()
            shutil.copy2(flow_local, binaries)
        native_root = work / "native"
        native_root.mkdir(mode=0o700)
        artifacts = native_root / "cas"
        artifacts.mkdir(mode=0o700)
        db = native_root / "run.sqlite"
        source = native_root / "dag.py"
        source.write_text('from flow_sdk.local import task\n\n'
                          '@task(assets=["sales:Daily"])\ndef producer():\n    return b"not-in-the-catalog"\n')
        env = dict(os.environ)
        env.pop("PYTHONPATH", None)
        if installed:
            materialize = [flow, "materialize", source, "--db", db, "--artifact-root", artifacts]
        else:
            materialize = [python, "-I", "-B", "-c", (
                "import json,sys; from flow_sdk.local import materialize; "
                "print(json.dumps(materialize(sys.argv[1],sys.argv[2],artifact_root=sys.argv[3])))"
            ), source, db, artifacts]
        result = subprocess.check_output(materialize, cwd=work, env=env, timeout=40)
        accepted = json.loads(result)
        materialization = accepted["materialization"]["id"]
        assert accepted["status"] == "succeeded" and accepted["asset"] == "sales:Daily"

        host = work / "http"
        docroot = host / "catalog"
        docroot.mkdir(parents=True)
        run = "local-materialization-v1"
        json_flag = [] if installed else ["--json"]

        def publish(*options, check=True, destination=docroot):
            return subprocess.run([flow, "catalog", "export-sqlite", db, destination, run, *options, *json_flag],
                                  cwd=work, env=env,
                                  check=check, capture_output=True, timeout=10)

        def assert_refusal(result, error):
            assert result.returncode, result
            if installed:
                assert not result.stdout and result.stderr == f"flow-local: {error}\n".encode(), result
            else:
                assert error.encode() in result.stdout, result

        publish("sales:Daily")
        root_path = docroot / "catalog-v1.json"
        old_root = root_path.read_bytes()
        root = json.loads(old_root)
        assert root["mode"] == "export" and root["native"]["cut_kind"] == "selected-native-sha256"
        assert not root["archives"] and root["observation"] is None
        assert root["indexes"]["observed"] == [] and root["coverage"]["observed"] == "unknown"
        assert_refusal(publish("sales:missing", check=False), "CATALOG_SELECTION_UNAVAILABLE")
        assert root_path.read_bytes() == old_root

        # Force an output-side failure after staging generation members.
        css = docroot / "catalog.css"
        original_css = css.read_bytes()
        css.write_text("different reader version")
        assert_refusal(publish("sales:Daily", check=False), "CATALOG_DESTINATION_FAILED")
        assert root_path.read_bytes() == old_root
        css.write_bytes(original_css)

        options, crossed, expected = observation_fixture(
            source_root, flow, site if installed else source_root / "python", cleanup, installed=installed,
        )
        assert_refusal(publish("sales:Daily", *crossed, check=False), "OBSERVATION_SCOPE_MISMATCH")
        assert root_path.read_bytes() == old_root
        if installed:
            repeated = publish("sales:Daily", *options, *crossed, check=False)
            assert repeated.returncode == 2 and not repeated.stdout and b"invalid command arguments" in repeated.stderr
            assert root_path.read_bytes() == old_root
        publish("sales:Daily", *options)
        newer = json.loads(root_path.read_bytes())
        assert newer["generation"] != root["generation"] and newer["native"] == root["native"]
        assert not newer["archives"] and newer["coverage"]["observed_watermark"] is None
        for field in ("as_of_cut", "applied_progress", "latest_source_turn"):
            assert newer["observation"][field] == expected[field]
        assert newer["observation"]["scope"] == {field: expected[field] for field in (
            "workspace_id", "incarnation", "catalog_intent", "source_intent", "source_id", "source_registration_record_id",
        )}
        assert_refusal(publish("sales:Daily", *crossed, check=False), "OBSERVATION_SCOPE_MISMATCH")
        assert json.loads(root_path.read_bytes()) == newer
        archive_args = []
        if helpers:
            [helper] = helpers
            archive = work / "archive"
            archive.mkdir()
            fixture_env = dict(os.environ, CATALOG_TEST_DB=str(db), CATALOG_TEST_ARCHIVE=str(archive))
            fixture_env.pop("CATALOG_TEST_ACK", None)

            def history(ack):
                env = fixture_env | ({"CATALOG_TEST_ACK": "1"} if ack else {})
                output = subprocess.check_output([helper, "--ignored", "--exact",
                    "commands::catalog::catalog_archive_browser_fixture", "--nocapture"], env=env, text=True, timeout=15)
                return output.split("CATALOG_FIXTURE_BATCH ", 1)[1].splitlines()[0]

            batch = history(False)
            archive_args = ["--archive", str(archive), batch]
            bundle_args = ["sales:Daily", *archive_args, *options]
            previous = root_path.read_bytes()

            def refused_archive(code):
                assert_refusal(publish(*bundle_args, check=False), code)
                assert root_path.read_bytes() == previous

            refused_archive("CATALOG_SELECTION_UNAVAILABLE")
            assert history(True) == batch
            manifest = archive / f"batch-{batch.removeprefix('sha256:')}.json"
            manifest_bytes = manifest.read_bytes()
            decoded = json.loads(manifest_bytes)
            assert decoded["member_ids"] == [accepted["materialization"]["commit"]]
            manifest.rename(work / "missing-manifest")
            refused_archive("CATALOG_ARCHIVE_UNAVAILABLE")
            manifest.write_bytes(manifest_bytes[:-1]+b" ")
            refused_archive("CATALOG_ARCHIVE_UNAVAILABLE")
            manifest.write_bytes(manifest_bytes)
            parquet = archive / decoded["parquet"]["path"]
            parquet.rename(work / "missing-parquet")
            refused_archive("CATALOG_ARCHIVE_UNAVAILABLE")
            (work / "missing-parquet").rename(parquet)
            parquet_bytes = parquet.read_bytes()
            parquet.write_bytes(bytes([parquet_bytes[0] ^ 1]) + parquet_bytes[1:])
            refused_archive("CATALOG_ARCHIVE_UNAVAILABLE")
            parquet.write_bytes(parquet_bytes)
            publish(*bundle_args)
            joined = json.loads(root_path.read_bytes())
            assert joined["native"]["read_cut"] != newer["native"]["read_cut"]
            assert joined["observation"] == newer["observation"]
            newer = joined
            [reference] = newer["archives"]
            assert reference["sha256"] == hashlib.sha256(manifest_bytes).hexdigest()
            assert reference["size"] == len(manifest_bytes)
            assert (docroot / reference["path"]).read_bytes() == manifest_bytes

        # Prepare another actual native export while the sources are still
        # available. It selects the same run without the asset projection.
        staged = work / "successor"
        staged.mkdir()
        publish(*archive_args, *options, destination=staged)
        staged_root = staged / "catalog-v1.json"
        successor_bytes = staged_root.read_bytes()
        successor = json.loads(successor_bytes)
        assert successor["generation"] != newer["generation"]
        assert successor["native"]["read_cut"] != newer["native"]["read_cut"]
        assert not successor["indexes"]["asset"] and successor["indexes"]["run"]
        assert json.loads(root_path.read_bytes()) == newer
        assert (docroot / "generations" / newer["generation"] / "root.json").read_bytes() == root_path.read_bytes()
        staged_generation = staged / "generations" / successor["generation"]
        assert (staged_generation / "root.json").read_bytes() == successor_bytes
        staged_generation.rename(docroot / "generations" / successor["generation"])
        if helpers:
            [successor_ref] = successor["archives"]
            assert successor_ref["path"] != reference["path"]
            assert successor_ref["sha256"] == reference["sha256"]
            archive.rename(work / "offline-archive")
        assert (docroot / "generations" / root["generation"]).is_dir()
        for path in docroot.rglob("*.json"):
            raw = path.read_bytes()
            assert all(marker not in raw for marker in (
                b"not-in-the-catalog", b"raw-facet-marker", b"never-fetch", b"paths.jsonl",
                b"late.jsonl", b"poison-output",
            ))
        observation_store = Path(options[1])

        # No execution/inspection process or source DB/CAS is available to HTTP.
        shutil.rmtree(observation_store.parent)
        shutil.rmtree(native_root)
        assert not any(path.exists() for path in (db, source, artifacts, observation_store))
        with sync_playwright() as playwright, server(host) as url:
            browser = playwright.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                page = browser.new_page()
                requests = []
                page.on("request", lambda request: requests.append((request.method, request.url)))
                page.goto(url)
                state = page.locator("#status")
                summary = page.locator("#snapshot")
                detail = page.locator("#detail")
                expect(state).to_have_text("Page 1 of 1")
                expect(summary).to_contain_text(newer["generation"])
                assert [target for _, target in requests if "/pages/" in target] == [
                    url + newer["indexes"]["asset"][0]["ref"]["path"]
                ]
                # All RustFlow commands have exited and sources are offline.
                # Only the static root changes; members were installed first.
                staged_root.replace(root_path)
                assert root_path.read_bytes() == successor_bytes
                expect(summary).to_contain_text(f"Native: partial; archive: {'partial' if helpers else 'unknown'}; observed: partial")
                expect(summary).to_contain_text(newer["native"]["read_cut"])
                expect(summary).to_contain_text(f'{expected["workspace_id"]} / {expected["incarnation"]} / {expected["as_of_cut"]}')
                expect(summary).to_contain_text(expected["applied_progress"]["applied_input_cut"])
                expect(summary).to_contain_text(expected["applied_progress"]["receipt"]["intent_id"])
                expect(summary).to_contain_text('POISON / ' + expected["latest_source_turn"]["receipt"]["intent_id"])
                expect(summary).to_contain_text("no shared observation snapshot")
                if helpers:
                    page.get_by_text("Accepted archive manifest references").click()
                    expect(page.locator("#manifests")).to_contain_text(reference["sha256"])
                    expect(summary).to_contain_text("same native read cut")
                expect(summary).to_contain_text("Static export")
                page.get_by_label("Match by").select_option("prefix")
                page.get_by_label("ID prefix").fill("sales:Da")
                page.get_by_role("button", name="Find").click()
                expect(state).to_have_text("Prefix page 1 of 1 — matches on this page: 1")
                page.get_by_role("button", name="sales:Daily — sales:Daily").click()
                expect(detail).to_contain_text("Accepted native materialization")
                expect(state).to_contain_text(f'asset sales:Daily in generation {newer["generation"]}')
                partition = detail.get_by_role("listitem").filter(
                    has=page.get_by_text("unpartitioned", exact=True)
                )
                for field, value in (("Version", materialization), ("Schema", "Unknown"), ("Checks", "Unknown")):
                    label = partition.get_by_text(field, exact=True)
                    expect(label.locator("xpath=following-sibling::dd[1]")).to_have_text(value)
                expect(detail.get_by_role("button")).to_have_count(0)
                page.get_by_label("Collection").select_option("run")
                page.get_by_label("ID prefix").fill("local-materialization-")
                page.get_by_role("button", name="Find").click()
                expect(state).to_have_text("Prefix page 1 of 1 — matches on this page: 1")
                page.get_by_role("button", name="local-materialization-v1 — local-materialization-v1").click()
                expect(detail).to_contain_text("accepted success (task producer)")
                expect(state).to_contain_text(f'run local-materialization-v1 in generation {newer["generation"]}')
                expect(detail).to_contain_text("overall run state not evaluated")
                expect(detail.get_by_role("button")).to_have_count(0)
                expect(detail.locator("h3 + p").last).to_have_text("Unknown")

                page.get_by_label("Collection").select_option("observed")
                expect(page.get_by_label("Match by")).to_have_value("exact")
                page.get_by_label("Exact ID").fill("")
                page.get_by_role("button", name="Find").click()
                expect(state).to_have_text("Page 1 of 1")
                expect(page.locator("#results button")).to_have_count(4)
                by_target = {
                    (edge["to"]["namespace"], edge["to"]["name"]): claim
                    for claim in expected["edge_claims"] for edge in claim["edges"]
                }
                for target, input_name, when in (
                    (("sales", "Daily"), "a", "2026-11-01T00:00:00Z"),
                    (("warehouse", "y"), "b", "2025-11-01T00:00:00Z"),
                ):
                    if target[0] != "sales":
                        page.get_by_role("button", name="Find").click()
                        expect(state).to_have_text("Page 1 of 1")
                    page.get_by_role("button", name=",".join(json.dumps(part) for part in target), exact=False).click()
                    expect(detail).to_contain_text("Observed endpoint only; no native binding")
                    expect(detail).to_contain_text("OpenLineage JobEvent / EXPLICIT_LINEAGE")
                    claim = by_target[target]
                    assert claim["observed_event_time"] == when
                    [occurrence] = claim["occurrences"]
                    expect(detail).to_contain_text(occurrence)
                    expect(detail).to_contain_text(when)
                    upstream = detail.get_by_role("button", name="Inspect ol:", exact=False)
                    expect(upstream).to_have_count(1)
                    upstream.click()
                    expect(detail).to_contain_text(f'["DATASET","warehouse","{input_name}",null,null]')
                    expect(detail.get_by_role("button")).to_have_count(0)
                allowed = {"", "catalog-v1.json", "catalog.js", "source.js", "catalog.css"}

                def point_read_manifest(view, ref):
                    # The UI displays references only. Exercise an explicit
                    # Chromium GET of the member from that view's reference.
                    expect(view.locator("#manifests")).to_contain_text(ref["path"])
                    body = view.evaluate("""async path => {
                        const response = await fetch(path, {
                            mode: "same-origin", redirect: "error", cache: "no-store"
                        });
                        if (!response.ok) throw new Error(`Manifest GET: ${response.status}`);
                        return Array.from(new Uint8Array(await response.arrayBuffer()));
                    }""", ref["path"])
                    assert bytes(body) == manifest_bytes

                def assert_pinned_requests(requests, root):
                    members = f'generations/{root["generation"]}/pages/'
                    pinned_archive = [url + ref["path"] for ref in root["archives"]]
                    assert requests.count(("GET", url + "catalog-v1.json")) == 1
                    assert [target for _, target in requests if "/manifests/" in target] == pinned_archive
                    assert all(method == "GET" and target.startswith(url)
                               and (target in pinned_archive or target.removeprefix(url) in allowed
                                    or target.removeprefix(url).startswith(members))
                               for method, target in requests)

                if helpers:
                    point_read_manifest(page, reference)

                fresh = browser.new_page()
                fresh_requests = []
                fresh.on("request", lambda request: fresh_requests.append((request.method, request.url)))
                fresh.goto(url)
                expect(fresh.locator("#snapshot")).to_contain_text(successor["generation"])
                expect(fresh.locator("#snapshot")).to_contain_text(successor["native"]["read_cut"])
                expect(fresh.locator("#status")).to_have_text("No match in this snapshot scope")
                expect(fresh.locator("#results button")).to_have_count(0)
                fresh.get_by_label("Collection").select_option("run")
                fresh.get_by_label("Exact ID").fill("local-materialization-v1")
                fresh.get_by_role("button", name="Find").click()
                expect(fresh.locator("#status")).to_have_text("Exact match in this snapshot")
                fresh.get_by_role("button", name="local-materialization-v1 — local-materialization-v1").click()
                expect(fresh.locator("#detail")).to_contain_text("accepted success (task producer)")
                expect(fresh.locator("#status")).to_contain_text(f'in generation {successor["generation"]}')
                if helpers:
                    fresh.get_by_text("Accepted archive manifest references").click()
                    point_read_manifest(fresh, successor_ref)
                assert_pinned_requests(requests, newer)
                assert_pinned_requests(fresh_requests, successor)
            finally:
                browser.close()
    print("Static catalog: native acceptance, late OpenLineage and pinned reader across native root turnover;"
          " GET-only ID prefix and exact discovery with all sources offline"
          + ("; exact archive member bytes verified for both generations" if helpers else ""))


if __name__ == "__main__":
    main()
