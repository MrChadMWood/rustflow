"""Installed stock S3 OpenLineage route against a disposable versioned MinIO.

Only the wheel-installed ``rflow`` ingests. A producer uploads standard event
objects to the workspace's managed keys, the owner seals each exact provider
version with ``rflow observation register-s3`` and steps catalogs with
``--object-store`` (credentials only in that owner-private file). The journey
covers all three event families, duplicates, standard and unknown facets,
similar names, a partial tail and an invalid record (POISON, no valid prefix,
no later GET), out-of-order and delayed delivery, a mixed local/S3 catalog,
exact version pinning while a newer version is latest, and transport, version
and digest failures of one source that record retryable refusals without
holding the other source's turns. Retained receipts replay with MinIO gone.

Usage: s3_observation.py WHEEL [--docker DOCKER]
"""

import argparse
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

from minio_fixture import FaultProxy, Minio, require, store_config

SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
FACET = "https://openlineage.io/spec/facets/"
LINEAGE = FACET + "1-0-0/LineageFacet.json#/$defs/LineageJobFacet"
BUCKET = "rf-observation"


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def intent(number):
    return f"command:r128:{number:032x}"


def event(family, *, event_time="2026-12-01T00:00:00Z", producer="urn:test:emitter", **fields):
    return json.dumps(dict(schemaURL=f"{SCHEMA}#/$defs/{family}", producer=producer,
                           eventTime=event_time, **fields), separators=(",", ":")).encode()


def named(name, namespace="warehouse", **fields):
    return dict(namespace=namespace, name=name, **fields)


def lineage_facet(pairs, namespace="warehouse"):
    return dict(_producer="urn:test:facet", _schemaURL=LINEAGE,
                entries=[dict(named(target, namespace), type="DATASET",
                              inputs=[dict(named(source, namespace), type="DATASET")])
                         for source, target in pairs])


def jsonl(*records):
    return b"\n".join(records) + b"\n"


class Journey:
    def __init__(self, root, wheel, docker):
        self.root = root
        self.wheel = wheel
        self.docker = docker
        self.store = root / "store"
        self.outputs = []

    # -- installed product -------------------------------------------------
    def install(self):
        venv = self.root / "venv"
        env = self.env()
        subprocess.run([sys.executable, "-I", "-m", "venv", venv], check=True, env=env,
                       capture_output=True, timeout=300)
        subprocess.run([venv / "bin/python", "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
                        "install", "--no-index", "--find-links", Path(self.wheel).parent, f"{self.wheel}[all]"], check=True, env=env, capture_output=True,
                       timeout=600)
        self.python = venv / "bin/python"
        self.flow = venv / "bin/rflow"
        engine = subprocess.run([self.python, "-I", "-c", "from rflow.local import _NATIVE; print(_NATIVE)"],
                                check=True, env=env, capture_output=True, text=True).stdout.strip()
        require(Path(engine).resolve().is_relative_to(venv.resolve()), "expected the wheel-installed engine")
        print(f"installed wheel {self.wheel} ({digest(Path(self.wheel).read_bytes())})", flush=True)

    def env(self):
        env = {key: value for key, value in os.environ.items()
               if key not in ("PYTHONPATH", "PYTHONHOME", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")}
        return env

    def run(self, *args, code=0):
        result = subprocess.run([self.flow, "observation", *map(str, args)], cwd=self.root, env=self.env(),
                                capture_output=True, timeout=120, check=False)
        self.outputs.append(result.stdout + result.stderr)
        if code == 0:
            require(result.returncode == 0, f"{args[:2]}: {result.returncode} {result.stderr[-400:]!r}")
            require(result.stderr == b"", f"unexpected stderr {result.stderr[-400:]!r}")
            return json.loads(result.stdout)
        require(result.returncode != 0 and result.stdout == b"", f"{args[:2]} should fail")
        text = result.stderr.decode()
        require(text.startswith("flow-local: ") and text.endswith("\n"), f"error shape {text!r}")
        return text.removeprefix("flow-local: ").strip()

    def step(self, n, catalog, directory=None, *, config=True, code=0):
        args = ["step", self.store, intent(n), catalog]
        if directory is not None:
            args.append(directory)
        if config:
            args += ["--object-store", self.config]
        return self.run(*args, code=code)

    def inspect(self, catalog):
        view = self.run("inspect", self.store, catalog)
        require(view["native_authority"] is False, "imported events grant no native authority")
        return view

    def lineage(self, catalog, source):
        return self.run("lineage-snapshot", self.store, catalog, source)

    def private(self, name, value):
        path = self.root / name
        path.touch(mode=0o600)
        path.write_text(json.dumps(value, separators=(",", ":"), sort_keys=True))
        return path

    # -- producer / owner ----------------------------------------------------
    def registration(self, name, *, sealed=True):
        source = dict(schema_version=1, profile="SEALED_ATTEMPT/1" if sealed else "INDEXED_BATCHES/1",
                      source_id=f"{name}-source",
                      locator_scope="sealed-managed-s3/1" if sealed else "direct-local-files",
                      privacy_policy_id="EXACT_NONSECRET_OBSERVATION_V1",
                      source_policy_id="immutable-generation/1", operational_profile_id=self.profile_id,
                      producer_registration_id=f"{name}-owner")
        return dict(wire="rf-local-indexed-observation-dev/1", generation_id=f"{name}-generation",
                    producer_id=f"{name}-producer", source=source,
                    head_locator="sealed-object" if sealed else "head.json",
                    producer_order_contract="rf-generation-u64-order/1", event_key_contract=None,
                    event_schema_bundle_digest=self.bundle, facet_schema_bundle_digest=self.bundle,
                    required_facets=[],
                    head_policy="sealed-managed-s3/1" if sealed else "exclusive-owner-replace/1",
                    framing="openlineage-2-0-2-jsonl/1")

    def key(self, raw):
        return f"rustflow/artifacts/{self.workspace_id.removeprefix('workspace:r128:')}/blob-{digest(raw)[7:]}"

    def upload(self, raw):
        """Producer: PUT the exact bytes at the managed key; return the version."""
        version = self.minio.put(BUCKET, self.key(raw), raw)
        require(version and version != "null", "versioned upload")
        return version

    def seal(self, n, name, raw, frames, version=None):
        version = version or self.upload(raw)
        reg = self.private(f"{name}.registration.json", self.registration(name))
        obj = self.private(f"{name}.object.json", dict(bucket=BUCKET, version_id=version, blob_digest=digest(raw),
                                                         byte_count=len(raw), frame_count=frames))
        registered = self.run("register-s3", self.store, intent(n), reg, obj)
        require(registered["key"] == self.key(raw) and registered["bucket"] == BUCKET, "managed key")
        artifact = registered["receipt"]["record"]["payload"]["data"]["root"]["artifact"]
        require(artifact["version_id"] == version and artifact["blob_digest"] == digest(raw), "exact seal")
        # Replaying the same registration is idempotent.
        require(self.run("register-s3", self.store, intent(n), reg, obj) == registered, "registration replay")
        return version

    def gets(self):
        return self.proxy.counts.get(("GET", True), 0)

    def check_turn(self, turn, source, status, *, outcome=None, access=None, occurrences=None):
        d = turn["turn"]["record"]["payload"]["data"]
        require(d["source_intent"] == intent(source), f"turn source {d['source_intent']} != {intent(source)}")
        require(d["status"] == status, f"status {d['status']} != {status}: {d.get('retry_key')}")
        if access:
            require(turn["source_access"] == access, f"access {turn['source_access']} != {access}")
        if outcome:
            require(d["retry_key"]["outcome"] == outcome, f"outcome {d['retry_key']} != {outcome}")
        if status != "APPLIED":
            require(d["occurrences"] == [] and d["capture_bytes"] == "" and d["projection_delta"] == [],
                    "a refusal applies nothing")
        if occurrences is not None:
            require(len(d["occurrences"]) == occurrences, f"{len(d['occurrences'])} occurrences")
        return d

    # -- journey -------------------------------------------------------------
    def main(self):
        self.install()
        self.store_init()
        with Minio(self.root, self.docker) as minio:
            self.minio = minio
            minio.make_bucket(BUCKET)
            self.proxy = FaultProxy(minio.endpoint)
            self.config = store_config(self.root / "object-store.json", self.proxy.endpoint, BUCKET,
                                       minio.user, minio.password)
            self.password = minio.password
            self.turns = {}
            self.mixed_local_and_s3()
            self.partial_and_invalid()
            self.transient_failures_and_out_of_order()
            self.delayed_after_complete()
            self.similar_names()
            self.proxy.close()
        # Service, endpoint and producer directory gone: exact replay only.
        shutil.rmtree(self.local_source)
        self.offline_replay()
        self.secrets_and_authority()
        print("PASS installed stock S3 observation route", flush=True)

    def store_init(self):
        response = self.run("init", self.store, intent(1))
        self.profile_id = response["operational_profile_id"]
        self.bundle = response["openlineage_bundle_digest"]
        self.workspace_id = response["receipt"]["workspace_id"]
        require(self.workspace_id.startswith("workspace:r128:"), "workspace identity")

    def mixed_local_and_s3(self):
        """A local directory and a sealed S3 object in one catalog."""
        unknown = '{"_producer":"urn:test:ext","_schemaURL":"https://never-fetch.invalid/v1","label":"café ✓"}'
        run = {"runId": "00000000-0000-0000-0000-000000000001"}
        complete = event("RunEvent", eventType="COMPLETE", run=run, job=named("build", facets={"custom": "X"}))
        complete = complete.replace(b'"X"', unknown.encode())
        job = event("JobEvent", job=named("build", facets={"lineage": lineage_facet([("a", "x")])}),
                    inputs=[named("a")], outputs=[named("x")])
        dataset = event("DatasetEvent", dataset=named("x"))
        raw = jsonl(complete, job, dataset, complete)
        self.mixed_raw = raw
        # Local producer: same bytes through the stock SDK publisher.
        self.local_source = self.root / "local-source"
        self.local_source.mkdir(mode=0o700)
        local_reg = self.private("local.registration.json", self.registration("local", sealed=False))
        script = ("import json,sys;from rflow.observations import publish_openlineage_segment as p;"
                  "p(sys.argv[1], json.load(open(sys.argv[2])), open(sys.argv[3],'rb').read(),"
                  " locator='a.jsonl', seal=True, maximum_bytes=16384)")
        payload = self.root / "local-payload.jsonl"
        payload.write_bytes(raw)
        subprocess.run([self.python, "-I", "-c", script, self.local_source, local_reg, payload], check=True,
                       env=self.env(), capture_output=True, timeout=60)
        self.run("register", self.store, intent(2), self.local_source, local_reg)
        sealed = self.seal(3, "mixed", raw, 4)
        # A newer version at the same key is latest; only the sealed one is read.
        newer = self.minio.put(BUCKET, self.key(raw), raw.replace(b"COMPLETE", b"FAIL"))
        latest = {(k, v): is_latest for k, v, is_latest in self.minio.versions(BUCKET, self.key(raw))}
        require(latest == {(self.key(raw), sealed): False, (self.key(raw), newer): True}, f"versions {latest}")
        catalog = intent(4)
        self.mixed_catalog = catalog
        self.run("catalog", self.store, catalog, intent(2), intent(3))
        before = self.gets()
        local = self.step(10, catalog, self.local_source)
        self.check_turn(local, 2, "APPLIED", access="READ_ONLY", occurrences=4)
        require(self.gets() == before, "a local turn makes no S3 request")
        # The sealed source is next: without configuration nothing commits.
        code = self.step(11, catalog, self.local_source, config=False, code=1)
        require(code == "OBSERVATION_SOURCE_NOT_CONFIGURED", code)
        require(self.run("intent", self.store, intent(11), code=1) != "", "turn 11 not committed")
        s3 = self.step(11, catalog, self.local_source)
        d = self.check_turn(s3, 3, "APPLIED", access="EXACT_VERSION", occurrences=4)
        require(self.gets() == before + 1, "exactly one exact-version GET")
        require(d["capture_bytes"].encode("latin1") == raw, "exact retained bytes")
        offsets = [o["event_offset"] for o in d["occurrences"]]
        require(offsets == ["0", str(len(complete) + 1), str(len(complete) + len(job) + 2),
                            str(len(complete) + len(job) + len(dataset) + 3)], f"offsets {offsets}")
        require(d["occurrences"][0]["payload_digest"] == d["occurrences"][3]["payload_digest"], "duplicate")
        require(d["occurrences"][0]["physical"] != d["occurrences"][3]["physical"], "duplicates stay distinct")
        require(d["file_witness"]["artifact"]["version_id"] == sealed, "sealed version witnessed")
        self.turns[11] = s3
        self.check_turn(self.step(12, catalog, self.local_source), 2, "CLOSED")
        self.check_turn(self.step(13, catalog, self.local_source), 3, "CLOSED", access="NOT_REQUIRED")
        require(self.gets() == before + 1, "a closed seal is not read again")
        view = self.inspect(catalog)
        alternatives = [a for row in view["projection"] for a in row["alternatives"]]
        # An event can contribute to several projection contexts; count each
        # physical occurrence once.
        physical = {tuple(w) for a in alternatives for w in a["physical_witnesses"]}
        witnesses = sorted(w[0] for w in physical)
        require(witnesses == sorted(["local-source"] * 4 + ["mixed-source"] * 4), f"witnesses {witnesses}")
        families = {a["payload"]["family"] for a in alternatives if "family" in a["payload"]}
        require(families == {"RunEvent", "JobEvent", "DatasetEvent"}, f"families {families}")
        require(any(unknown in a["payload"].get("raw", "") for a in alternatives), "unknown facet retained raw")
        run_state, = [c for c in view["diagnostics"]["contexts"] if c["context"][0] == "openlineage-run-state"]
        require(run_state["state"] == "COMPLETE", "imported COMPLETE is a reported state only")
        snapshot = self.lineage(catalog, intent(3))
        require(snapshot["applied_progress"]["receipt"]["intent_id"] == intent(11), "S3 applied progress")
        edges = {(e["from"]["name"], e["to"]["name"]) for c in snapshot["edge_claims"] for e in c["edges"]}
        require(edges == {("a", "x")}, f"edges {edges}")
        require("never-fetch" not in json.dumps(snapshot), "unknown facet URL is not a lineage claim")
        print("mixed local/S3 catalog: PASS", flush=True)

    def partial_and_invalid(self):
        run = {"runId": "00000000-0000-0000-0000-000000000002"}
        first = event("RunEvent", eventType="START", run=run, job=named("partial-job"))
        partial = jsonl(first, event("DatasetEvent", dataset=named("p"))) + b'{"schemaURL":'
        invalid = jsonl(event("DatasetEvent", dataset=named("i")), b'{"schemaURL":12}')
        self.seal(20, "partial", partial, 3)
        self.seal(21, "invalid", invalid, 2)
        catalog = intent(22)
        self.run("catalog", self.store, catalog, intent(20), intent(21))
        before = self.gets()
        self.check_turn(self.step(23, catalog), 20, "POISON", access="EXACT_VERSION",
                        outcome="OBSERVATION_TRUNCATED_FRAME")
        self.check_turn(self.step(24, catalog), 21, "POISON", access="EXACT_VERSION",
                        outcome="INVALID_OBSERVATION_EVENT")
        require(self.gets() == before + 2, "each refused object was read once")
        for n, source in ((25, 20), (26, 21)):
            d = self.check_turn(self.step(n, catalog), source, "POISON_UNCHANGED", access="NOT_REQUIRED")
            require(d["disposition_intent"] == intent(n - 2), "points at the original refusal")
        require(self.gets() == before + 2, "a refused seal is never fetched again")
        require(self.inspect(catalog)["projection"] == [], "no valid prefix is applied")
        for source in (20, 21):
            require(self.lineage(catalog, intent(source))["applied_progress"] is None, "no applied progress")
        print("partial tail and invalid record over S3: PASS", flush=True)

    def transient_failures_and_out_of_order(self):
        run = {"runId": "00000000-0000-0000-0000-000000000003"}
        complete = jsonl(
            event("RunEvent", eventType="START", run=run, job=named("ordered")),
            event("RunEvent", eventType="COMPLETE", run=run, job=named("ordered"),
                  inputs=[named("in")], outputs=[named("out")]),
        )
        late = jsonl(
            event("RunEvent", event_time="2026-11-01T00:00:00Z", eventType="START", run=run, job=named("ordered")),
            event("RunEvent", event_time="2026-10-01T00:00:00Z", eventType="OTHER", run=run, job=named("ordered")),
        )
        self.seal(30, "flaky", complete, 2)
        self.seal(31, "early", late, 2)
        catalog = intent(32)
        self.run("catalog", self.store, catalog, intent(30), intent(31))
        before = self.gets()
        expected = 0
        for n, mode, status, outcome in (
            (33, "down", "POISON", "ARTIFACT_STORE_UNAVAILABLE"),
            (35, "version-get", "POISON", "ARTIFACT_OBJECT_MISMATCH"),
            (37, "corrupt-get", "POISON", "ARTIFACT_DIGEST_MISMATCH"),
            (39, "down", "POISON_UNCHANGED", "ARTIFACT_STORE_UNAVAILABLE"),
        ):
            self.proxy.mode = mode
            turn = self.step(n, catalog)
            self.proxy.mode = "pass"
            expected += 1
            self.turns.setdefault(n, turn)
            d = self.check_turn(turn, 30, status, access="UNAVAILABLE_OR_UNVERIFIED", outcome=outcome)
            require(d["retry_key"]["object"]["access"] == "UNAVAILABLE_OR_UNVERIFIED", "access refusal")
            require(self.gets() == before + expected, "each turn of the failing source retries the GET")
            require(self.lineage(catalog, intent(30))["applied_progress"] is None, "no partial progress")
            # The other source is not held behind the failing one.
            other = self.step(n + 1, catalog)
            if n == 33:
                self.check_turn(other, 31, "APPLIED", access="EXACT_VERSION", occurrences=2)
                expected += 1
                view = self.inspect(catalog)
                state, = [c for c in view["diagnostics"]["contexts"] if c["context"][0] == "openlineage-run-state"]
                require(state["state"] != "COMPLETE", "only the older-dated events have arrived")
            else:
                self.check_turn(other, 31, "CLOSED", access="NOT_REQUIRED")
            if n == 39:
                require(d["disposition_intent"] == intent(33), "same failure refers to its first refusal")
        recovered = self.step(41, catalog)
        self.check_turn(recovered, 30, "APPLIED", access="EXACT_VERSION", occurrences=2)
        self.turns[41] = recovered
        require(self.gets() == before + expected + 1, "one GET for the recovered turn")
        view = self.inspect(catalog)
        state, = [c for c in view["diagnostics"]["contexts"] if c["context"][0] == "openlineage-run-state"]
        require(state["state"] == "COMPLETE", f"out-of-order START/OTHER do not erase COMPLETE: {state}")
        require(self.lineage(catalog, intent(30))["applied_progress"]["receipt"]["intent_id"] == intent(41),
                "applied progress comes only from the verified turn")
        print("transient S3 failures and out-of-order delivery: PASS", flush=True)

    def delayed_after_complete(self):
        run = {"runId": "00000000-0000-0000-0000-000000000004"}
        complete = jsonl(event("RunEvent", eventType="COMPLETE", run=run, job=named("delayed")))
        late = jsonl(
            event("RunEvent", event_time="2026-11-01T00:00:00Z", eventType="START", run=run, job=named("delayed")),
            event("RunEvent", event_time="2026-10-01T00:00:00Z", eventType="OTHER", run=run, job=named("delayed")),
        )
        self.seal(50, "complete", complete, 1)
        self.seal(51, "delayed", late, 2)
        catalog = intent(52)
        self.run("catalog", self.store, catalog, intent(50), intent(51))
        self.check_turn(self.step(53, catalog), 50, "APPLIED", occurrences=1)
        delayed = self.step(54, catalog)
        d = self.check_turn(delayed, 51, "APPLIED", occurrences=2)
        view = self.inspect(catalog)
        state, = [c for c in view["diagnostics"]["contexts"] if c["context"][0] == "openlineage-run-state"]
        require(state["state"] == "COMPLETE" and state["terminal_conflict"] is False, f"delayed: {state}")
        times = sorted(a["payload"]["event_time"] for row in view["projection"] for a in row["alternatives"])
        require(times == ["2026-10-01T00:00:00Z", "2026-11-01T00:00:00Z", "2026-12-01T00:00:00Z"], times)
        require(d["occurrences"][0]["physical"][0] == "delayed-source", "delayed provenance")
        print("delayed events after COMPLETE over S3: PASS", flush=True)

    def similar_names(self):
        variants = (
            ("urn:test:emitter", "warehouse", "build", "orders"),
            ("urn:test:Emitter", "Warehouse", "Build", "Orders"),
            ("urn:test:emitter/", "warehouse ", "build ", "orders "),
        )
        records = []
        for n, (producer, ns, job, dataset) in enumerate(variants, start=1):
            run = {"runId": f"00000000-0000-0000-0000-00000000010{n}"}
            records += [
                event("JobEvent", producer=producer,
                      job=named(job, ns, facets={"lineage": lineage_facet([("source-dataset", dataset)], ns)})),
                event("RunEvent", producer=producer, eventType="COMPLETE", run=run, job=named(job, ns),
                      outputs=[named(dataset, ns)]),
                event("DatasetEvent", producer=producer, dataset=named(dataset, ns)),
            ]
        raw = jsonl(*records)
        self.seal(60, "similar", raw, 9)
        catalog = intent(61)
        self.run("catalog", self.store, catalog, intent(60))
        self.check_turn(self.step(62, catalog), 60, "APPLIED", occurrences=9)
        view = self.inspect(catalog)
        rows = [a for row in view["projection"] for a in row["alternatives"] if "family" in a["payload"]]
        reported = {(a["payload"]["producer"], a["payload"]["family"],
                     tuple(a["payload"]["job"] or a["payload"]["dataset"])) for a in rows}
        require(reported == {(producer, family, (ns, name)) for producer, ns, job, dataset in variants
                             for family, name in (("JobEvent", job), ("RunEvent", job),
                                                  ("DatasetEvent", dataset))}, f"claims {reported}")
        states = {(tuple(c["context"][1]), c["context"][2]): c["state"]
                  for c in view["diagnostics"]["contexts"] if c["context"][0] == "openlineage-run-state"}
        require(len(states) == 3 and set(states.values()) == {"COMPLETE"}, f"states {states}")
        edges = {((e["from"]["namespace"], e["from"]["name"]), (e["to"]["namespace"], e["to"]["name"]))
                 for c in self.lineage(catalog, intent(60))["edge_claims"] for e in c["edges"]}
        require(edges == {((ns, "source-dataset"), (ns, dataset)) for _, ns, _, dataset in variants},
                f"edges {edges}")
        print("similar producer/job/dataset names over S3: PASS", flush=True)

    def offline_replay(self):
        for n, catalog in ((11, self.mixed_catalog), (41, intent(32)), (33, intent(32))):
            original = self.turns[n]["turn"]
            replay = self.step(n, catalog)
            require(replay["source_access"] == "NOT_REQUIRED", "replay reads nothing")
            require(replay["turn"] == original, f"turn {n} replays exactly")
            require(self.run("intent", self.store, intent(n))["record"] == original["record"], "intent read")
        view = self.inspect(self.mixed_catalog)
        require(len({tuple(w) for row in view["projection"] for a in row["alternatives"]
                     for w in a["physical_witnesses"]}) == 8, "retained without the producer or service")
        print("offline exact replay with MinIO and the producer gone: PASS", flush=True)

    def secrets_and_authority(self):
        secret = self.password.encode()
        require(not any(secret in out for out in self.outputs), "credential in command output")
        for path in self.store.rglob("*"):
            if path.is_file():
                require(secret not in path.read_bytes(), f"credential retained in {path.name}")
        uri = (self.store / "metadata.sqlite").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            for table in ("runtime_admissions", "task_completions"):
                require(db.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,), f"{table} empty")
        print("credentials absent from outputs and the journal; no native execution: PASS", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--docker", default=shutil.which("docker"))
    args = parser.parse_args()
    require(args.docker, "docker is required for the disposable MinIO")
    with tempfile.TemporaryDirectory(prefix="rf-s3-observation-") as scratch:
        root = Path(scratch)
        root.chmod(0o700)
        Journey(root, args.wheel.resolve(strict=True), args.docker).main()


if __name__ == "__main__":
    main()
