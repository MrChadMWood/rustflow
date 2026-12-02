"""Focused CLI/SQLite journey. Run with PYTHONPATH=python FLOW_BINARY=target/debug/flow."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from flow_sdk.observations import _canonical, publish_indexed_segment, publish_openlineage_segment

ROOT = Path(__file__).resolve().parents[2]
FLOW = os.environ.get("FLOW_BINARY")
SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
FACET = "https://openlineage.io/spec/facets/"
RUN = {"runId": "00000000-0000-0000-0000-000000000001"}


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def event(family, **fields):
    return json.dumps(dict(schemaURL=f"{SCHEMA}#/$defs/{family}", producer="urn:test:emitter",
                           eventTime="2026-11-01T00:00:00Z", **fields), separators=(",", ":")).encode()


def named(name, **fields):
    return dict(namespace="warehouse", name=name, **fields)


def intent(number):
    return f"command:r128:{number:032x}"


@unittest.skipUnless(FLOW, "set FLOW_BINARY to the built flow binary")
class StandardObservationJourney(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "source"
        self.source.mkdir(mode=0o700)
        self.profile = self.root / "profile.json"
        p = json.loads((ROOT / "profiles/candidates/prepared-python-linux-dx008.json").read_bytes())
        del p["profile_id"]
        p["limits"].update(observation_object_bytes="16384", observation_frame_bytes="16384",
                           observation_staging_bytes="65536", observation_invocation_work="300000",
                           parser_work="32000000", parser_memory_bytes="268435456", reader_lifetime_ms="10000")
        raw = _canonical(p).encode()
        p["profile_id"] = "profile:" + digest(b"localflow\0\0\1\0\7profile" + len(raw).to_bytes(8, "big") + raw)
        self.profile.write_text(_canonical(p))
        self.profile_id = p["profile_id"]
        self.call("init-indexed-development", intent=intent(1))

    def call(self, action, **options):
        args = [str(Path(FLOW).resolve()), "observation", action, "--json", "--candidate-profile",
                "--profile", str(self.profile), "--workspace", str(self.root / "store")]
        for key, value in options.items():
            args += [f"--{key.replace('_', '-')}", str(value)]
        result = subprocess.run(args, capture_output=True, check=False)
        response = json.loads(result.stdout)
        self.assertEqual(result.returncode, 0, (action, response, result.stderr))
        self.assertEqual(response["outcomes"]["publication"], "NOT_APPLICABLE")
        self.assertEqual(response["outcomes"]["execution"], "NOT_APPLICABLE")
        return response["data"]

    def register(self, framing):
        support = digest((ROOT / "crates/flow-model/src/observation/event/openlineage-2-0-2-support.json").read_bytes())
        reg = dict(wire="rf-local-indexed-observation-dev/1", generation_id="generation", producer_id="publisher",
                   source=dict(schema_version=1, profile="INDEXED_BATCHES/1", source_id="source", locator_scope="direct-local-files",
                               privacy_policy_id="EXACT_NONSECRET_OBSERVATION_V1", source_policy_id="immutable-generation/1",
                               operational_profile_id=self.profile_id, producer_registration_id="registered-publisher"),
                   head_locator="head.json", producer_order_contract="rf-generation-u64-order/1",
                   event_key_contract="rf-generation-event-key/1" if framing == "envelope" else None,
                   event_schema_bundle_digest=support, facet_schema_bundle_digest=support, required_facets=[],
                   head_policy="exclusive-owner-replace/1", framing=f"openlineage-2-0-2-{framing}/1")
        path = self.root / "registration.json"
        path.write_text(_canonical(reg))
        self.call("indexed-register", intent=intent(2), directory=self.source, registration=path)
        self.call("indexed-catalog", intent=intent(3), directory=self.source, sources=intent(2))
        return reg

    def step(self, n):
        return self.call("indexed-step", intent=intent(n), catalog=intent(3), directory=self.source)

    def inspect(self):
        view = self.call("indexed-inspect", catalog=intent(3))
        self.assertIs(view["native_authority"], False)
        return view

    def test_jsonl_acceptance_reopen_late_lifecycle_and_explicit_paths(self):
        reg = self.register("jsonl")
        custom = dict(_producer="urn:test:ext", _schemaURL="https://never-fetch.invalid/v1", huge="opaque-marker")
        complete = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build", facets={"custom": custom}))
        complete = complete.replace(b'"opaque-marker"', b"1e999")
        job_facet = dict(_producer="urn:test:emitter", _schemaURL=FACET+"1-0-0/LineageFacet.json#/$defs/LineageJobFacet",
                         entries=[dict(named(target), type="DATASET", inputs=[dict(named(source), type="DATASET")])
                                  for source, target in [("a", "x"), ("b", "y")]])
        legacy = dict(_producer="urn:test:legacy", _schemaURL=FACET+"1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
                      fields={"bad": {"inputFields": [dict(named("wrong"), field="k")]}})
        job = event("JobEvent", job=named("build", facets={"lineage": job_facet}), inputs=[named("a"), named("b")],
                    outputs=[named("x", facets={"columnLineage": legacy}), named("y")])
        dataset = event("DatasetEvent", dataset=named("x"))
        first = b"\r\n".join([complete, job, dataset, complete]) + b"\r\n"
        head = publish_openlineage_segment(self.source, reg, first, locator="a.jsonl", maximum_bytes=16384)
        data = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["status"], "APPLIED")
        occurrences = data["occurrences"]
        self.assertEqual(len(occurrences), 4)
        self.assertEqual(occurrences[0]["event_offset"], "0")
        self.assertEqual(occurrences[0]["payload_digest"], digest(complete+b"\r"))
        self.assertEqual(occurrences[0]["payload_digest"], occurrences[3]["payload_digest"])
        self.assertNotEqual(occurrences[0]["physical"], occurrences[3]["physical"])
        self.assertEqual(data["capture_bytes"].encode("latin1"), first)
        late = event("RunEvent", eventType="START", run=RUN, job=named("build"))
        late = late.replace(b"2026-11-01", b"2025-11-01")
        other = event("RunEvent", eventType="OTHER", run=RUN, job=named("build"))
        publish_openlineage_segment(self.source, reg, late+b"\n"+other+b"\n", locator="rotated.jsonl", previous_head=head, maximum_bytes=16384)
        self.assertEqual(self.step(5)["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        self.source.rename(self.root / "offline")
        self.assertEqual(self.step(4)["source_access"], "NOT_REQUIRED")
        view = self.inspect()
        payloads = [a["payload"] for p in view["projection"] for a in p["alternatives"]]
        self.assertEqual({p["family"] for p in payloads if "family" in p}, {"RunEvent", "DatasetEvent", "JobEvent"})
        self.assertTrue(any("1e999" in p.get("raw", "") for p in payloads))
        self.assertTrue(any(p["state"] == "COMPLETE" for p in view["diagnostics"]["contexts"] if "state" in p))
        lineage = next(p["lineage"] for p in payloads if p.get("family") == "JobEvent")
        self.assertEqual([(e["inputs"][0]["name"], e["name"]) for e in lineage["explicit"]], [("a", "x"), ("b", "y")])
        self.assertIs(lineage["legacy_columns"][0]["effective"], False)

    def test_framed_conflicting_events_share_one_producer_key_not_one_occurrence(self):
        reg = self.register("envelope")
        complete = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build"))
        fail = event("RunEvent", eventType="FAIL", run=RUN, job=named("build"))
        publish_indexed_segment(self.source, reg, [(complete, "key", 1), (fail, "key", 1)], locator="events", maximum_bytes=16384)
        data = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["status"], "APPLIED")
        self.assertIs(data["occurrences"][1]["logical_conflict"], True)
        self.assertTrue(any(p.get("terminal_conflict") is True for p in self.inspect()["diagnostics"]["contexts"]))

    def test_one_json_document(self):
        reg = self.register("json")
        raw = b"  " + event("DatasetEvent", dataset=named("original")) + b"\n"
        publish_openlineage_segment(self.source, reg, raw, locator="dataset.json", maximum_bytes=16384)
        data = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["status"], "APPLIED")
        self.assertEqual(data["occurrences"][0]["payload_digest"], digest(raw))

    def test_transform_projection_retains_before_after_and_influence(self):
        reg = self.register("json")
        def facet(schema, **fields):
            return dict(_producer="urn:test:emitter", _schemaURL=schema, **fields)

        def version(v):
            return facet(FACET+"1-0-0/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet", datasetVersion=v)

        before = named("target", facets={"version": version("before")})
        column = facet(FACET+"1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
                       fields={"value": dict(inputFields=[named("landing", field="v", transformations=[dict(type="DIRECT", subtype="IDENTITY")])])},
                       dataset=[named("target", field="id", transformations=[dict(type="INDIRECT", subtype="JOIN")])])
        after = named("target", facets={"version": version("after"), "columnLineage": column})
        subset = facet(FACET+"1-1-0/BaseSubsetDatasetFacet.json#/$defs/InputSubsetDatasetFacet",
                       inputCondition=dict(type="location", locations=["s3://test/batch"]))
        sql = facet(FACET+"1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet", query="MERGE INTO target ...", dialect="test")
        transform = facet("urn:rustflow:openlineage:transform:1", operation="MERGE", matchPredicate="t.id = s.id",
                          captureMethod="declared", branches=[{"when": "MATCHED", "action": "UPDATE"},
                                                             {"when": "NOT_MATCHED", "action": "INSERT"}])
        raw = event("RunEvent", eventType="COMPLETE", run=RUN, job=named("build", facets={"sql": sql, "rustflow_transform": transform}),
                    inputs=[before, named("landing", inputFacets={"subset": subset})], outputs=[after])
        publish_openlineage_segment(self.source, reg, raw, locator="merge.json", maximum_bytes=16384)
        self.assertEqual(self.step(4)["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        payloads = [a["payload"] for p in self.inspect()["projection"] for a in p["alternatives"]]
        facets = [p["normalized"] for p in payloads if p.get("normalized") is not None]
        self.assertEqual({f["body"]["datasetVersion"] for f in facets if f["kind"] == "dataset_version"}, {"before", "after"})
        self.assertEqual(next(f for f in facets if f["kind"] == "input_subset")["body"]["inputCondition"]["locations"], ["s3://test/batch"])
        self.assertEqual(next(f for f in facets if f["kind"] == "sql")["body"]["dialect"], "test")
        self.assertEqual([b["action"] for b in next(f for f in facets if f["kind"] == "merge_summary")["body"]["branches"]], ["UPDATE", "INSERT"])
        body = next(p["lineage"] for p in payloads if p.get("family") == "RunEvent")["legacy_columns"][0]["body"]
        self.assertEqual(body["fields"]["value"]["inputFields"][0]["transformations"][0]["type"], "DIRECT")
        self.assertEqual(body["dataset"][0]["transformations"][0]["type"], "INDIRECT")

    def test_malformed_segment_does_not_commit_a_valid_prefix(self):
        reg = self.register("jsonl")
        prefix = event("DatasetEvent", dataset=named("visible-only-on-commit")) + b"\n"
        with self.assertRaisesRegex(ValueError, "OBSERVATION_TRUNCATED_FRAME"):
            publish_openlineage_segment(self.source, reg, prefix+b"{", locator="tail.jsonl")
        self.assertFalse((self.source / "head.json").exists())
        publish_openlineage_segment(self.source, reg, prefix+b"{\n", locator="malformed.jsonl")
        data = self.step(4)["turn"]["record"]["payload"]["data"]
        self.assertEqual(data["status"], "POISON")
        self.assertEqual(data["occurrences"], [])
        self.assertIsNone(data["cuts"]["applied"])
        self.assertEqual(self.inspect()["projection"], [])

    def test_ordered_replacement_is_whole_and_history_remains(self):
        reg = self.register("envelope")
        def observed(value, **extra):
            facet = dict(_producer="urn:test:ext", _schemaURL="urn:test:facet", field=value, **extra)
            return named("output", facets={"custom": facet})

        old = event("RunEvent", eventType="START", run=RUN, job=named("build"),
                    outputs=[observed("old", removed="old only"), named("other")])
        new = event("RunEvent", eventType="OTHER", run=RUN, job=named("build"),
                    outputs=[named("other"), observed("new")])
        head = publish_indexed_segment(self.source, reg, [(old, "first", 10)], locator="first", maximum_bytes=16384)
        self.assertEqual(self.step(4)["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        publish_indexed_segment(self.source, reg, [(new, "second", 11)], locator="second", previous_head=head, maximum_bytes=16384)
        self.assertEqual(self.step(5)["turn"]["record"]["payload"]["data"]["status"], "APPLIED")
        context = next(p for p in self.inspect()["projection"] if p["context"][-1] == "custom")
        self.assertEqual(len(context["alternatives"]), 1)
        self.assertEqual(context["alternatives"][0]["payload"]["position"], "1")
        self.assertEqual(json.loads(context["alternatives"][0]["payload"]["raw"])["field"], "new")
        self.assertNotIn("removed", json.loads(context["alternatives"][0]["payload"]["raw"]))
        historical = self.call("intent", intent=intent(4))["record"]["payload"]["data"]
        self.assertIn(b"old only", historical["capture_bytes"].encode("latin1"))


if __name__ == "__main__":
    unittest.main()
