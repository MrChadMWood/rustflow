"""Export ordinary execution-engine runs as lineage and as a catalog, from an exact installed wheel.

A fresh venv installs only the wheel. One SQLite deployment holds two runs
of a three-input fan-in workflow, a run with descriptive task names whose
failing task raises a 2,000-character `ValueError` quoting row data
(`{'ssn': '123-45-6789'}`), and a run binding an asset declared with a
description, owners and tags beside one declared without them; a second
scratch deployment in another directory runs the fan-in workflow once. The
journey checks that:

- `rflow catalog openlineage-engine` exports each run and the whole
  deployment, skips nothing, and every event, and every run, job and
  dataset facet in it, validates against the pinned official OpenLineage
  2-0-2 `RunEvent`, `ParentRunFacet` 1-1-0, `ErrorMessageRunFacet` 1-0-1,
  `JobTypeJobFacet` 2-0-3 and `DatasetVersionDatasetFacet` 1-0-1 schemas in
  `fixtures/openlineage/` (from https://openlineage.io/spec/, Apache-2.0;
  their SHA-256 is pinned below, with `OutputStatisticsOutputDatasetFacet`
  and `DataQualityAssertionsDatasetFacet` 1-0-2, which `engine_assets.py`
  needs) and the RustFlow facet schemas in `schemas/openlineage/`
  (R32-G02-2);
- the two fan-in runs are one job set (`fan_in`, `fan_in.TASK`) and one
  value dataset set (`fan_in/TASK/SLOT`), with two run IDs per job; every
  task attempt's `parent` has a `root`, every job a `jobType`, and the
  RustFlow facets state their evidence levels (R32-G02-1);
- exporting the same store again gives byte-identical output (R32-G02-3);
  after `rflow restore deactivate`, `copy`, `validate` and `activate` (a
  restored copy activated under a new incarnation), the copy's export has
  the same namespace and byte-identical declared and run events, and its
  catalog export the same value `version` and invocation `outcome_digest`
  keyed IDs (R32-G02-3, R32-G06-5);
- the second deployment has another namespace for the same job names, and
  no event names the deployment's incarnation, host name, a local path, a
  value or (by default) the failure text (R32-G02-4);
- by default the `FAIL` event's `errorMessage` and the static catalog's
  attempt `error` carry only the failure class; with `--failure-messages` they
  carry the redacted message, cut to 1,024 bytes with ` [truncated]`;
- `rflow inspect` still shows the message;
- the described asset's one declared `DatasetEvent`, named by its key in the
  job namespace, whose `documentation`, `ownership` and `tags` facets
  validate against the pinned `DocumentationDatasetFacet` 1-1-0,
  `OwnershipDatasetFacet` 1-0-1 and `TagsDatasetFacet` 1-0-0 schemas and
  whose `rflow_asset` facet (`schemas/openlineage/`) has level `declared`;
  the catalog shows the same owners as declared; the undescribed asset has
  no declared catalog object and its `DatasetEvent` only `rflow_asset`
  (R32-G07-2);
- a static-domain run for two of three keys: its DAG run carries the
  pinned selection (`rflow_partitions`) and its declared task the
  partitioned output (`rflow_slices`), validated against the RustFlow
  1-0-0 schemas (R32-M4-01 PT-10);
- the export's `declared` section states each plan as static JobEvents (the
  DAG with `rflow_structure`, each task with its declared inputs and
  outputs, both with `documentation` from the docstrings) and a DatasetEvent
  per bound asset (`rflow_asset`), validated against the pinned
  `JobEvent`, `DatasetEvent`, `DocumentationJobFacet` 1-1-0 and
  `ColumnLineageDatasetFacet` 1-2-0 schemas and the RustFlow
  `rflow_structure` and `rflow_asset` 1-0-0 schemas (R32-G03-*): a
  workflow with `Uses(match=, order=, write=)` yields only `INDIRECT`
  entries described as declared, on the written asset only, the fan-in
  workflow (no `Uses`) yields none and still carries its module and task
  docstrings, no `fields` entry is ever emitted and a second export is
  byte-identical.

The schema check is a small draft 2020-12 evaluator for the keywords those
schemas use, so no validator package is installed.
"""

import argparse
import hashlib
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import uuid
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402

SCHEMAS = Path(__file__).resolve().with_name("fixtures") / "openlineage"
PINNED = {
    "OpenLineage-2-0-2.json": "69f68bee00b9beac88a87059c0102410e7bb05f3f43c46d02a0409831eceb0d2",
    "ParentRunFacet-1-1-0.json": "8c35b1347582d71b880f35effc005fda0910e34a6a2bbbcb5f0e2ac3d717096c",
    "ErrorMessageRunFacet-1-0-1.json": "b11b4ee8b0f99f6846264f87cad48390255c7ef142ce623216660c7097be0ea6",
    "JobTypeJobFacet-2-0-3.json": "2083652917d6fd40bcd04ff5af4fdb4923d09fd8887c66dcadd4ab7019e13f3e",
    "DatasetVersionDatasetFacet-1-0-1.json": "91f57b67bc6d639bb6d600e26b827dac551e3520a233d1785d65870da263dc34",
    "DocumentationDatasetFacet-1-1-0.json": "bad5c041d679e73b2faea43506860428f48d80710ad1354a2d2393475143285f",
    "OwnershipDatasetFacet-1-0-1.json": "9a18a508746627eff18fa84ca1694e1a9f2d556ac0052dbdb6970d8a35f75231",
    "TagsDatasetFacet-1-0-0.json": "840617fcc8f08bae8a633450dfe36d8518aa5a8fac4749b673c4bd5c2141fb33",
    "DocumentationJobFacet-1-1-0.json": "b5823685c20c712d9ee1e3b310ad6ca426be7b46db60acd9f23248811af3c8d4",
    "ColumnLineageDatasetFacet-1-2-0.json": "04d96b4985ca32470c7f9d73163da76678fb160bc8d80cbbc5abf312e9537466",
    "OutputStatisticsOutputDatasetFacet-1-0-2.json": "d89f01440d08e10bb6e4a95c437f736e70034058f97d4955a35e1cda70c9d37e",
    "DataQualityAssertionsDatasetFacet-1-0-2.json": "31dfdb8c7a15c9275715712734cba42e922e3a171b609e6935102973a4bb1d90",
    "SchemaDatasetFacet-1-2-0.json": "50236a779aa64baa0bad0055391838bd22fcb36ce667c41d60ada80915e899b6",
    "NominalTimeRunFacet-1-0-1.json": "d9520e5731c7d1d25e1372730859b4efc986a9d4bd2315fe63c946957fe343b6",
    "SymlinksDatasetFacet-1-0-1.json": "228a565040d359e72dff295373ea2b628684a395075c0bc55b93a2a08acfde34",
}
# The RustFlow facet schemas the export names in `_schemaURL`.
RFLOW_SCHEMAS = ROOT / "schemas" / "openlineage"
RFLOW = ("RflowAttemptRunFacet-1-0-0.json", "RflowTaskJobFacet-1-0-0.json",
         "RflowStructureJobFacet-1-0-0.json", "RflowAssetDatasetFacet-1-0-0.json",
         "RflowMaterializationDatasetFacet-1-0-0.json", "RflowSchemaDatasetFacet-1-0-0.json",
         "RflowTriggerRunFacet-1-0-0.json", "RflowGateRunFacet-1-0-0.json",
         "RflowPartitionsRunFacet-1-0-0.json", "RflowSlicesDatasetFacet-1-0-0.json",
         "RflowConsumedDatasetFacet-1-0-0.json")
PRODUCER = re.compile(r"urn:rustflow:flow-engine:[0-9]+\.[0-9]+\.[0-9]+\S*")
SSN = "{'ssn': '123-45-6789'}"
LONG = "load_quarterly_customer_revenue_into_finance_warehouse"
FAN_IN = """\
\"\"\"Daily sales fan-in.\"\"\"
from rflow.local import task


@task
def extract_customers():
    return 1


@task
def extract_orders():
    return 2


@task
def extract_products():
    return 3


@task(inputs={"customers": "extract_customers", "orders": "extract_orders",
              "products": "extract_products"})
def build_sales_summary(customers, orders, products):
    \"\"\"Sum the three extracts.\"\"\"
    return customers + orders + products
"""
# R32-G03: a workflow whose load states Uses(match=, order=, write=).
CUSTOMERS = """\
\"\"\"Customer dimension.\"\"\"
from typing import Annotated
from rflow.local import AssetView, Uses, asset, task

customers = asset("dw:dim_customer", roles={"key": "customer_id", "valid_from": "valid_from"})


@task
def extract():
    \"\"\"Read the customers.\"\"\"
    return 3


@task(inputs={"rows": "extract"})
def load(rows, target: Annotated[AssetView, Uses(match="key", order="valid_from",
                                                   write=["key", "valid_from"])] = customers):
    return rows
"""
DESCRIPTIVE = f"""\
from rflow.local import task


@task
def extract_customer_orders_from_operational_db():
    return [{{"id": 1, "amount": 10}}]


@task(inputs={{"rows": "extract_customer_orders_from_operational_db"}})
def {LONG}(rows):
    raise ValueError("bad row " + {SSN!r} + " " + "rows " * 400)
"""

DESCRIBED = """\
from rflow.local import AssetView, asset, task

orders = asset("dw:orders", roles={"key": "order_id"}, description="One row per order.",
               owners=["team:sales", {"name": "user:jdoe", "type": "MAINTAINER"}],
               tags=["pii", {"tier": "gold"}])
plain = asset("dw:plain", roles={"key": "id"})


@task(bind={"orders": "dw:orders", "plain": "dw:plain"})
def load(orders: AssetView, plain: AssetView):
    return len(orders.roles) + len(plain.roles)
"""
OWNERS = [{"name": "team:sales"}, {"name": "user:jdoe", "type": "MAINTAINER"}]
# R32-M4-01 PT-10: a static-domain asset, run for two of its three keys.
REGIONAL = """\
from rflow.local import asset, static, task

regional_asset = asset("dw:regional", partitions=static(["eu", "us", "fr"], name="regions"))


@task(assets=["dw:regional"], record_assets=True)
def regional():
    return {"dw:regional": 1}
"""


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def flow(env, cwd, *args, code=0):
    result = subprocess.run(["rflow", *map(str, args)], cwd=cwd, env=env,
                            capture_output=True, text=True, check=False)
    require(result.returncode in (code if isinstance(code, tuple) else (code,)),
            f"flow {' '.join(map(str, args))}: exit {result.returncode}, expected {code}\n"
            f"stdout: {result.stdout[-2000:]}\nstderr: {result.stderr[-2000:]}")
    return result.stdout


def install(root, wheel, env):
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], env=env, check=True)
    subprocess.run(
        [venv / "bin/python", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
        env=env, check=True, stdout=subprocess.DEVNULL,
    )
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))


class Schemas:
    """The draft 2020-12 keywords the pinned schemas use."""

    TYPES = {"object": dict, "array": list, "string": str, "boolean": bool, "null": type(None)}

    def __init__(self):
        self.docs = {}
        for name, digest in PINNED.items():
            raw = (SCHEMAS / name).read_bytes()
            require(hashlib.sha256(raw).hexdigest() == digest, f"pinned schema changed: {name}")
            doc = json.loads(raw)
            self.docs[doc["$id"]] = doc
        for name in RFLOW:
            doc = json.loads((RFLOW_SCHEMAS / name).read_bytes())
            self.docs[doc["$id"]] = doc

    def resolve(self, url, base):
        absolute, _, fragment = url.partition("#")
        doc = self.docs[absolute] if absolute else base
        node = doc
        for part in filter(None, fragment.split("/")):
            node = node[part]
        return node, doc

    def errors(self, value, url):
        node, doc = self.resolve(url, None)
        return list(self.check(value, node, doc, "$"))

    def check(self, value, schema, doc, at):
        if "$ref" in schema:
            node, base = self.resolve(schema["$ref"], doc)
            yield from self.check(value, node, base, at)
        for sub in schema.get("allOf", ()):
            yield from self.check(value, sub, doc, at)
        if "anyOf" in schema and not any(
                not list(self.check(value, s, doc, at)) for s in schema["anyOf"]):
            yield f"{at}: matches no anyOf branch"
        if "oneOf" in schema and sum(
                not list(self.check(value, s, doc, at)) for s in schema["oneOf"]) != 1:
            yield f"{at}: matches not exactly one oneOf branch"
        if "not" in schema and not list(self.check(value, schema["not"], doc, at)):
            yield f"{at}: matches a not schema"
        kinds = schema.get("type")
        if kinds is not None:
            kinds = [kinds] if isinstance(kinds, str) else kinds
            ok = any(self.is_type(value, kind) for kind in kinds)
            if not ok:
                yield f"{at}: not {kinds}"
                return
        if "enum" in schema and value not in schema["enum"]:
            yield f"{at}: {value!r} not in {schema['enum']}"
        if "const" in schema and value != schema["const"]:
            yield f"{at}: {value!r} is not {schema['const']!r}"
        if ("minimum" in schema and self.is_type(value, "number")
                and value < schema["minimum"]):
            yield f"{at}: {value!r} below {schema['minimum']}"
        if isinstance(value, str) and "format" in schema:
            yield from self.format(value, schema["format"], at)
        if isinstance(value, dict):
            for key in schema.get("required", ()):
                if key not in value:
                    yield f"{at}: missing {key}"
            properties = schema.get("properties", {})
            for key, item in value.items():
                if key in properties:
                    yield from self.check(item, properties[key], doc, f"{at}.{key}")
                elif isinstance(schema.get("additionalProperties"), dict):
                    yield from self.check(item, schema["additionalProperties"], doc, f"{at}.{key}")
                elif schema.get("additionalProperties") is False:
                    yield f"{at}: unexpected {key}"
        if isinstance(value, list) and "items" in schema:
            for n, item in enumerate(value):
                yield from self.check(item, schema["items"], doc, f"{at}[{n}]")

    def is_type(self, value, kind):
        if kind == "integer":
            return isinstance(value, int) and not isinstance(value, bool)
        if kind == "number":
            return isinstance(value, (int, float)) and not isinstance(value, bool)
        return isinstance(value, self.TYPES[kind]) and not (kind != "boolean" and isinstance(value, bool))

    @staticmethod
    def format(value, kind, at):
        try:
            if kind == "uuid":
                uuid.UUID(value)
                require(re.fullmatch(r"[0-9a-f-]{36}", value), "canonical")
            elif kind == "date-time":
                require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)", value),
                        "RFC 3339")
                datetime.fromisoformat(value.replace("Z", "+00:00"))
            elif kind == "uri":
                require(urlsplit(value).scheme, "absolute")
        except (ValueError, AssertionError):
            yield f"{at}: {value!r} is not a {kind}"


def exported(env, work, *args, db="runs.sqlite"):
    raw = flow(env, work, "catalog", "openlineage-engine", "--db", db, *args)
    export = json.loads(raw)
    require(export["schema"] == "rustflow.openlineage-export/1", f"schema: {export['schema']}")
    require(export["skipped"] == [], f"skipped events: {export['skipped']}")
    require(re.fullmatch(r"rflow://[0-9a-f]{32}", export["namespace"]),
            f"namespace: {export['namespace']}")
    return export


def lineage(env, work, *args, db="runs.sqlite"):
    return exported(env, work, *args, db=db)["events"]


def facets(event):
    """Every facet of an event, by where it is."""
    yield from (("run", n, f) for n, f in event.get("run", {}).get("facets", {}).items())
    yield from (("job", n, f) for n, f in event.get("job", {}).get("facets", {}).items())
    yield from (("dataset", n, f) for n, f in event.get("dataset", {}).get("facets", {}).items())
    for side in ("inputs", "outputs"):
        for dataset in event.get(side, ()):
            yield from ((side, n, f) for n, f in dataset.get("facets", {}).items())
            yield from ((side, n, f) for n, f in dataset.get("outputFacets", {}).items())


def validate(schemas, events):
    for event in events:
        errors = schemas.errors(event, event["schemaURL"])
        require(PRODUCER.fullmatch(event["producer"]), f"producer: {event['producer']}")
        for where, name, facet in facets(event):
            errors += [f"{where} facet {name}: {e}" for e in schemas.errors(facet, facet["_schemaURL"])]
            require(facet["_producer"] == event["producer"], f"{name} producer")
        name = event.get("job", event.get("dataset", {})).get("name")
        require(not errors, f"{event.get('eventType', 'static')} {name}: {errors}")


def column_lineage(events):
    """Every columnLineage facet of the events' datasets, by dataset name."""
    found = []
    for event in events:
        datasets = [*event.get("inputs", ()), *event.get("outputs", ())]
        if "dataset" in event:
            datasets.append(event["dataset"])
        found += [(d["name"], d["facets"]["columnLineage"]) for d in datasets
                  if "columnLineage" in d.get("facets", {})]
    return found


def declared_layer(export, dag, tasks, uses):
    """R32-G03-1 to 3: the static events of one workflow's plan."""
    declared = export["declared"]
    require(all("run" not in e and "eventType" not in e for e in declared), "static events only")
    jobs = [e["job"]["name"] for e in declared if "job" in e]
    require(sorted(jobs) == sorted([dag] + [f"{dag}.{t}" for t in tasks]), f"declared jobs: {jobs}")
    [root] = [e for e in declared if e.get("job", {}).get("name") == dag]
    structure = root["job"]["facets"]["rflow_structure"]
    require((structure["level"], structure["dag"]) == ("declared", dag), structure)
    require(sorted(structure["tasks"]) == sorted(tasks), structure)
    lineage = column_lineage(declared)
    # R32-G03-3: a field-level claim is never made.
    for name, facet in lineage:
        require(facet["fields"] == {}, f"{name}: fields {facet['fields']}")
    require("inputFields" not in json.dumps(declared), "inputFields emitted")
    if not uses:
        require(lineage == [], f"column lineage without Uses: {lineage}")
        return declared
    entries = [entry for _, facet in lineage for entry in facet["dataset"]]
    require(entries, "declared uses yield column lineage")
    subtypes = set()
    for entry in entries:
        for t in entry["transformations"]:
            require(t["type"] == "INDIRECT" and t["description"].startswith("declared: Uses("), t)
            subtypes.add(t["subtype"])
    require(subtypes == uses, f"subtypes: {subtypes}")
    return declared


def identities(events, dag, tasks):
    """R32-G02-1: one job set and one dataset set, two run IDs per job, standard
    and RustFlow facets with their evidence levels."""
    jobs = {e["job"]["name"] for e in events}
    require(jobs == {dag} | {f"{dag}.{t}" for t in tasks}, f"jobs: {sorted(jobs)}")
    for job in jobs:
        ids = {e["run"]["runId"] for e in events if e["job"]["name"] == job}
        require(len(ids) == 2, f"{job}: run IDs {ids}")
    datasets = {(d["namespace"], d["name"]) for e in events
                for side in ("inputs", "outputs") for d in e.get(side, ())}
    [namespace] = {e["job"]["namespace"] for e in events}
    values = namespace.replace("rflow://", "rflow-value://")
    require(datasets == {(values, f"{dag}/{t}/return") for t in tasks},
            f"datasets: {sorted(datasets)}")
    for e in events:
        kind = e["job"]["facets"]["jobType"]
        require((kind["processingType"], kind["integration"]) == ("BATCH", "RFLOW"), kind)
        if e["job"]["name"] == dag:
            require(kind["jobType"] == "DAG", kind)
            continue
        require(kind["jobType"] == "TASK", kind)
        task = e["job"]["facets"]["rflow_task"]
        require((task["level"], task["dag"], task["dagSource"]) == ("declared", dag, "module"), task)
        require(task["code"]["file"] == f"{dag}.py" and task["code"]["line"] >= 1, task)
        parent = e["run"]["facets"]["parent"]
        require(parent["job"] == {"namespace": namespace, "name": dag}, parent)
        require(parent["root"] == {"run": parent["run"], "job": parent["job"]}, parent)
        attempt = e["run"]["facets"]["rflow_attempt"]
        require(attempt["level"] == "observed", attempt)
        require(("inputs" in e) == (attempt.get("inputs") == {"level": "supplied"}), attempt)
        if e["eventType"] == "COMPLETE":
            require(attempt["outputs"]["level"] == "accepted", attempt)
            for output in e["outputs"]:
                # The deployment's keyed version ID, not a content digest.
                version = output["facets"]["version"]["datasetVersion"]
                require(re.fullmatch(r"[0-9a-f]{32}", version), output)
        else:
            require("outputs" not in attempt, attempt)


def versions(events):
    return {o["facets"]["version"]["datasetVersion"] for e in events for o in e.get("outputs", [])}


# Every content and outcome digest and the version key of a SQLite store: none
# of them is ever exported.
def stored_secrets(db):
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        digests = [d.removeprefix("sha256:") for (d,) in conn.execute(
            "SELECT digest FROM output UNION ALL SELECT outcome FROM acceptance")]
        [(key,)] = conn.execute("SELECT key FROM version_key")
    require(digests, f"no values in {db}")
    return [*digests, key]


def failed(events):
    [event] = [e for e in events if e.get("eventType") == "FAIL" and e["job"]["name"].endswith(LONG)]
    return event["run"]["facets"]["errorMessage"]


def attempt_error(directory):
    export = Export(directory)
    coverage = export.data["coverage"]["failure_messages"]
    errors = [a["error"] for a in export.attempts() if a.get("error")]
    require(len(errors) == 1, f"one failed attempt: {errors}")
    return coverage, errors[0]


def journey(work, env):
    schemas = Schemas()
    (work / "fan_in.py").write_text(FAN_IN, encoding="utf-8")
    (work / "descriptive.py").write_text(DESCRIPTIVE, encoding="utf-8")
    (work / "described.py").write_text(DESCRIBED, encoding="utf-8")
    flow(env, work, "run", "fan_in.py", "--db", "runs.sqlite", "--run-id", "fan-in")
    flow(env, work, "run", "fan_in.py", "--db", "runs.sqlite", "--run-id", "fan-in-again")
    flow(env, work, "run", "descriptive.py", "--db", "runs.sqlite", "--run-id", "descriptive", code=1)
    flow(env, work, "run", "described.py", "--db", "runs.sqlite", "--run-id", "described")

    # Each run and the whole deployment export; every event is standard.
    fan_in = lineage(env, work, "--run-id", "fan-in")
    [summary] = [e for e in fan_in if e["eventType"] == "COMPLETE"
                 and e["job"]["name"] == "fan_in.build_sales_summary"]
    require(len(summary["inputs"]) == 3, f"fan-in inputs: {summary['inputs']}")
    again = lineage(env, work, "--run-id", "fan-in-again")
    descriptive = lineage(env, work, "--run-id", "descriptive")
    described = lineage(env, work, "--run-id", "described")
    whole = exported(env, work)
    deployment = whole["events"]
    require(len(deployment) == len(fan_in) + len(again) + len(descriptive) + len(described),
            "whole deployment holds every run")
    for events in (fan_in, again, descriptive, described, deployment, whole["declared"]):
        validate(schemas, events)

    # R32-G03: the plans as static events; the fan-in workflow has no Uses.
    fan_in_tasks = ("extract_customers", "extract_orders", "extract_products", "build_sales_summary")
    declared = declared_layer(exported(env, work, "--run-id", "fan-in"), "fan_in", fan_in_tasks, set())
    [summary_job] = [e for e in declared if e["job"]["name"] == "fan_in.build_sales_summary"]
    require(len(summary_job["inputs"]) == 3 and len(summary_job["outputs"]) == 1,
            f"declared fan-in: {summary_job}")
    # R32-G03-2: the declared docstrings, without Uses.
    require(summary_job["job"]["facets"]["documentation"]["description"]
            == "Sum the three extracts.", summary_job)
    [fan_in_root] = [e for e in declared if e.get("job", {}).get("name") == "fan_in"]
    require(fan_in_root["job"]["facets"]["documentation"]["description"]
            == "Daily sales fan-in.", fan_in_root)
    require(all("documentation" not in e["job"]["facets"] for e in declared
                if e.get("job", {}).get("name", "").startswith("fan_in.extract_")),
            "an extract without a docstring has documentation")
    (work / "customers.py").write_text(CUSTOMERS, encoding="utf-8")
    flow(env, work, "run", "customers.py", "--db", "customers.sqlite", "--run-id", "customers")
    structured = exported(env, work, db="customers.sqlite")
    validate(schemas, structured["declared"] + structured["events"])
    declared = declared_layer(structured, "customers", ("extract", "load"), {"JOIN", "SORT"})
    [load] = [e for e in declared if e.get("job", {}).get("name") == "customers.load"]
    require("documentation" not in load["job"]["facets"], "load has no docstring")
    [extract] = [e for e in declared if e.get("job", {}).get("name") == "customers.extract"]
    require(extract["job"]["facets"]["documentation"]["description"] == "Read the customers.",
            extract)
    [root] = [e for e in declared if e.get("job", {}).get("name") == "customers"]
    require(root["job"]["facets"]["documentation"]["description"] == "Customer dimension.", root)
    [asset] = [e for e in declared if "dataset" in e]
    require(asset["dataset"]["name"] == "dw:dim_customer"
            and asset["dataset"]["facets"]["rflow_asset"]["roles"]
            == {"key": ["customer_id"], "valid_from": ["valid_from"]}, asset)
    require([d["name"] for d in load["outputs"]] == ["customers/load/return", "dw:dim_customer"],
            f"load outputs: {load['outputs']}")
    # R32-G03-1: the column lineage is on the written asset only.
    require({name for name, _ in column_lineage(declared)} == {"dw:dim_customer"}
            and [name for name, _ in column_lineage([load])] == ["dw:dim_customer"],
            f"column lineage on {[name for name, _ in column_lineage(declared)]}")
    require("dim_customer" not in json.dumps(structured["events"]), "a binding is not a run output")
    again_structured = flow(env, work, "catalog", "openlineage-engine", "--db", "customers.sqlite")
    require(json.loads(again_structured) == structured
            and again_structured == flow(env, work, "catalog", "openlineage-engine",
                                         "--db", "customers.sqlite"),
            "declared replay differs")

    # Two runs of one workflow: one job set, one dataset set, two run IDs each.
    identities(fan_in + again, "fan_in", ("extract_customers", "extract_orders",
                                          "extract_products", "build_sales_summary"))
    # Replaying the same store gives the same bytes.
    first = flow(env, work, "catalog", "openlineage-engine", "--db", "runs.sqlite")
    require(first == flow(env, work, "catalog", "openlineage-engine", "--db", "runs.sqlite"),
            "replay differs")

    # Declared descriptive fields (R32-G07-2): no run event is a dataset
    # event; each bound asset is one declared DatasetEvent named by its key
    # in the job namespace, and only the described one has the facets.
    require(not [e for e in deployment if "dataset" in e], "no dataset event among run events")
    [namespace] = {e["job"]["namespace"] for e in deployment if "job" in e}
    datasets = {d["name"]: d for d in (e["dataset"] for e in whole["declared"] if "dataset" in e)}
    require(sorted(datasets) == ["dw:orders", "dw:plain"]
            and {d["namespace"] for d in datasets.values()} == {namespace},
            f"dataset events: {datasets}")
    require(set(datasets["dw:plain"]["facets"]) == {"rflow_asset"}, datasets["dw:plain"])
    facets_ = datasets["dw:orders"]["facets"]
    require(set(facets_) == {"documentation", "ownership", "tags", "rflow_asset"}, sorted(facets_))
    require(facets_["ownership"]["owners"] == OWNERS, f"ownership: {facets_['ownership']}")
    require(facets_["documentation"]["description"] == "One row per order.", "documentation")
    require([(t["key"], t["value"], t["source"]) for t in facets_["tags"]["tags"]]
            == [("pii", "true", "declared"), ("tier", "gold", "declared")], f"tags: {facets_['tags']}")
    asset_facet = facets_["rflow_asset"]
    require((asset_facet["level"], asset_facet["asset"], asset_facet["roles"])
            == ("declared", "dw:orders", {"key": ["order_id"]}), f"rflow_asset: {asset_facet}")

    # Another scratch deployment: same job names, another namespace.
    other = work / "other"
    other.mkdir()
    (other / "fan_in.py").write_text(FAN_IN, encoding="utf-8")
    flow(env, other, "run", "fan_in.py", "--db", "runs.sqlite", "--run-id", "fan-in")
    elsewhere = lineage(env, other, "--run-id", "fan-in")
    validate(schemas, elsewhere)
    require({e["job"]["name"] for e in elsewhere} == {e["job"]["name"] for e in fan_in},
            "same workflow, same job names")
    namespaces = {e["job"]["namespace"] for e in fan_in}, {e["job"]["namespace"] for e in elsewhere}
    require(len(namespaces[0]) == len(namespaces[1]) == 1 and namespaces[0] != namespaces[1],
            f"namespaces: {namespaces}")
    require(not {e["run"]["runId"] for e in fan_in} & {e["run"]["runId"] for e in elsewhere},
            "run IDs differ between deployments")

    # Names, digests and numbers only: no incarnation, host, path or value.
    # The same values in two deployments carry different version IDs.
    require(versions(fan_in) and not versions(fan_in) & versions(elsewhere),
            "version IDs differ between deployments")
    incarnation = json.loads(first)["deployment"]
    text = json.dumps(deployment) + json.dumps(elsewhere)
    secrets = stored_secrets(work / "runs.sqlite") + stored_secrets(other / "runs.sqlite")
    for leak in (incarnation, json.dumps(socket.gethostname()), str(work), str(work.parent), SSN,
                 '"amount"', "bad row", *secrets):
        require(leak not in text, f"exported {leak!r}")

    # Only the failure class leaves the deployment by default.
    default = failed(deployment)
    require(default["message"] == "ValueError", f"default errorMessage: {default}")
    opted = lineage(env, work, "--failure-messages")
    validate(schemas, opted)
    message = failed(opted)["message"]
    require(message.startswith("ValueError: bad row") and message.endswith(" [truncated]")
            and len(message.encode()) <= 1024, f"opted-in errorMessage: {len(message)} {message[:80]}")

    # The static catalog follows the same policy.
    (work / "catalog").mkdir(mode=0o700)
    flow(env, work, "catalog", "export-engine", work / "catalog", "--db", "runs.sqlite")
    coverage, error = attempt_error(work / "catalog")
    require((coverage, error) == ("not_exported", {"class": "ValueError", "message": None}),
            f"default catalog error: {coverage} {error}")
    catalog = Export(work / "catalog")
    orders = catalog.get("assets", {"type": "asset", "id": "dw:orders"})
    require(orders["owners"] == ["team:sales", "user:jdoe"] and orders["declared"]["origin"] == "declared"
            and orders["declared"]["owners"] == OWNERS, f"catalog owners: {orders}")
    plain = catalog.get("assets", {"type": "asset", "id": "dw:plain"})
    require("declared" not in plain and plain["owners"] is None and plain["tags"] is None
            and plain["description"] is None, f"undescribed asset: {plain}")
    (work / "redacted").mkdir(mode=0o700)
    flow(env, work, "catalog", "export-workspace", work / "redacted", "runs.sqlite", "--failure-messages")
    coverage, error = attempt_error(work / "redacted")
    require(coverage == "redacted" and error["class"] == "ValueError"
            and error["message"].startswith("bad row") and SSN in error["message"],
            f"opted-in catalog error: {coverage} {error}")

    # PT-10: a partitioned run's DAG run states its pinned selection
    # (`rflow_partitions`) and the declared task its partitioned output
    # (`rflow_slices`, level declared); every facet validates. The body
    # does not yet return per-partition outputs (PT-06b: until then the
    # run fails its output contract), so the run's outcome is not asserted
    # and the run event's per-slice `rflow_slices` is covered by the
    # engine-level tests.
    (work / "regional.py").write_text(REGIONAL, encoding="utf-8")
    flow(env, work, "run", "regional.py", "--db", "regions.sqlite", "--run-id", "regional",
         "--partition", "eu", "--partition", "us", code=(0, 1))
    regional = exported(env, work, db="regions.sqlite")
    validate(schemas, regional["declared"] + regional["events"])
    dag_runs = [e for e in regional["events"] if e["job"]["name"] == "regional"]
    require(dag_runs, "the DAG run's events")
    for e in dag_runs:
        partitions = e["run"]["facets"]["rflow_partitions"]
        require(partitions["level"] == "pinned" and partitions["selections"] == [
            {"domain": "regions", "kind": "static", "revision": partitions["selections"][0]["revision"],
             "selection": {"keys": ["eu", "us"]}, "count": 2}], f"rflow_partitions: {partitions}")
    [task_job] = [e for e in regional["declared"] if e.get("job", {}).get("name") == "regional.regional"]
    [output] = [d for d in task_job["outputs"] if d["name"] == "dw:regional"]
    slices = output["facets"]["rflow_slices"]
    require((slices["level"], slices["domain"], slices["ports"]) == ("declared", "regions", [{"mapping": "inferred"}]),
            f"declared rflow_slices: {slices}")
    require(flow(env, work, "catalog", "openlineage-engine", "--db", "regions.sqlite")
            == flow(env, work, "catalog", "openlineage-engine", "--db", "regions.sqlite"),
            "partitioned replay differs")

    # The deployment itself still shows the message to its operator.
    inspected = flow(env, work, "inspect", "--run-id", "descriptive", "--attempts", "--db", "runs.sqlite")
    require(SSN in inspected, "rflow inspect shows the failure message")

    restored(env, work, first)


def keyed(directory):
    """Each invocation's (task, run) -> (outcome_digest, output versions) of a catalog."""
    return {(i["task"], i["run"]["id"]): (i["outcome_digest"], [o["version"] for o in i["outputs"]])
            for i in Export(directory).invocations()}


def restored(env, work, first):
    """R32-G02-3 and R32-G06-5: a restored copy, activated under a new
    incarnation, exports the same events and keyed IDs."""
    (work / "before").mkdir(mode=0o700)
    flow(env, work, "catalog", "export-engine", work / "before", "--db", "runs.sqlite")
    status = json.loads(flow(env, work, "restore", "status", "--db", "runs.sqlite"))
    source = status["incarnation"]
    require(status["active"], f"restore status: {status}")
    flow(env, work, "restore", "deactivate", "--db", "runs.sqlite", "--expect-incarnation", source)
    copied = json.loads(flow(env, work, "restore", "copy", "--db", "runs.sqlite", "--target-db",
                             "restored.sqlite", "--expect-incarnation", source))
    require((copied["incarnation"], copied["active"]) == (source, False), f"copy: {copied}")
    report = json.loads(flow(env, work, "restore", "validate", "--db", "restored.sqlite",
                             "--expect-incarnation", source))
    require(report["problems"] == [] and report["active"] is False, f"validate: {report}")
    activated = json.loads(flow(env, work, "restore", "activate", "--db", "restored.sqlite",
                                "--expect-incarnation", source))
    require(activated["active"] and activated["incarnation"] != source, f"activate: {activated}")
    again = flow(env, work, "catalog", "openlineage-engine", "--db", "restored.sqlite")
    before, after = json.loads(first), json.loads(again)
    require(after["deployment"] == activated["incarnation"] and before["deployment"] == source,
            f"incarnations: {before['deployment']} {after['deployment']}")
    require(after["namespace"] == before["namespace"], "the namespace changed on activation")
    for part in ("declared", "events"):
        require(json.dumps(after[part]).encode() == json.dumps(before[part]).encode(),
                f"the {part} events differ after the restore and activation")
    require(versions(after["events"]) == versions(before["events"]), "datasetVersion changed")
    (work / "after").mkdir(mode=0o700)
    flow(env, work, "catalog", "export-engine", work / "after", "--db", "restored.sqlite")
    ids = keyed(work / "before")
    require(ids and all(outcome for outcome, _ in ids.values()), f"keyed IDs: {ids}")
    require(keyed(work / "after") == ids, "a version or outcome ID changed on the restore")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-engine-lineage-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            install(root, wheel, env)
            work = root / "work"
            work.mkdir()
            journey(work, env)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"engine lineage export failed: {exc}", file=sys.stderr)
        return 1
    print("engine lineage export passed: fan-in, descriptive names, 2,000-character failure, "
          "class-only default, opted-in redacted message and declared asset facets")
    return 0


if __name__ == "__main__":
    sys.exit(main())
