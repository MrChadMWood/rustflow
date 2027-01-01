"""Declared physical datasets name assets in lineage, from an exact installed wheel.

    python3 -B tests/installed/physical_datasets.py WHEEL [--postgres]

A fresh venv installs only the wheel, and a disposable MinIO (the cached
``minio/minio`` image) holds the bucket ``rf-physical``, which admits
unsigned object writes and reads. One workflow runs with ``rflow run`` on a
SQLite store or (``--postgres``) a disposable socket-only PostgreSQL 16.4
database: ``extract_orders`` and ``extract_customers`` each write one JSON
object to the bucket with plain HTTP from their bodies and record an asset,
and ``summarize`` reads both values, writes a third object and records a
third asset. Each asset declares its physical dataset
(``asset(key, dataset={"namespace": "s3://rf-physical", "name": KEY})``;
decision D8). The journey checks that:

1. the run takes the engine route and succeeds, the three objects are in
   the bucket with the bodies' bytes, and ``rflow plan`` lists each
   asset's declared dataset;
2. ``rflow catalog openlineage-engine`` names each task's ``COMPLETE``
   output by the declared namespace and object key, with the standard
   ``symlinks`` facet naming the asset key in the deployment's ``rflow://``
   namespace (type ``RFLOW_ASSET``); the declared task jobs name the same
   datasets; there is exactly one ``DatasetEvent`` per declared dataset,
   with the ``rflow_asset`` facet and empty bindings; no event names an
   asset key as a dataset; every event and facet validates against the
   pinned official schemas (``SymlinksDatasetFacet`` 1-0-1 included) and the
   RustFlow facet schemas;
3. a second plan revision that moves ``sales:summary`` to another key is a
   new plan revision; its run and its ``DatasetEvent`` name the new key,
   while the first run's events keep the key its revision declared.
"""

import argparse
import contextlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, require
from minio_fixture import Minio
from postgres_preview import Journey
from engine_lineage_export import Schemas, validate

DATABASE = "physical_datasets"
BUCKET = "rf-physical"
NAMESPACE = f"s3://{BUCKET}"
ORDERS, CUSTOMERS, SUMMARY = "sales:orders", "sales:customers", "sales:summary"
KEYS = {ORDERS: "raw/orders.json", CUSTOMERS: "raw/customers.json",
        SUMMARY: "marts/summary.json"}
MOVED = "marts/summary-v2.json"
FLOW = """\
import json
import urllib.request

from rflow.local import asset, task

ENDPOINT = {endpoint!r}
BUCKET = {bucket!r}
# Plain HTTP to the fixture: no proxy.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({{}}))


def put(key, value):
    body = json.dumps(value, sort_keys=True).encode()
    request = urllib.request.Request(f"{{ENDPOINT}}/{{BUCKET}}/{{key}}", data=body, method="PUT")
    with OPENER.open(request) as reply:
        assert reply.status == 200, reply.status
    return value


orders = asset({orders!r}, dataset={{"namespace": {namespace!r}, "name": {orders_key!r}}})
customers = asset({customers!r},
                  dataset={{"namespace": {namespace!r}, "name": {customers_key!r}}})
summary = asset({summary!r}, dataset={{"namespace": {namespace!r}, "name": {summary_key!r}}})


@task(assets=[{orders!r}])
def extract_orders():
    return put({orders_key!r}, [{{"id": 1, "customer": 7, "total": 12}},
                                 {{"id": 2, "customer": 8, "total": 30}}])


@task(assets=[{customers!r}])
def extract_customers():
    return put({customers_key!r}, [{{"id": 7, "region": "eu"}}, {{"id": 8, "region": "us"}}])


@task(inputs={{"orders": "extract_orders", "customers": "extract_customers"}},
      assets=[{summary!r}])
def summarize(orders, customers):
    region = {{row["id"]: row["region"] for row in customers}}
    totals = {{}}
    for row in orders:
        totals[region[row["customer"]]] = totals.get(region[row["customer"]], 0) + row["total"]
    return put({summary_key!r}, totals)
"""
POLICY = json.dumps({
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Principal": {"AWS": ["*"]},
                   "Action": ["s3:GetObject", "s3:PutObject"],
                   "Resource": [f"arn:aws:s3:::{BUCKET}/*"]}],
}).encode()
EXPECTED = {
    KEYS[ORDERS]: [{"customer": 7, "id": 1, "total": 12}, {"customer": 8, "id": 2, "total": 30}],
    KEYS[CUSTOMERS]: [{"id": 7, "region": "eu"}, {"id": 8, "region": "us"}],
    KEYS[SUMMARY]: {"eu": 12, "us": 30},
}
TASKS = {"extract_orders": ORDERS, "extract_customers": CUSTOMERS, "summarize": SUMMARY}


class Case:
    def __init__(self, journey, postgres, minio):
        self.journey, self.postgres, self.minio = journey, postgres, minio
        self.root = journey.root / "physical"
        self.root.mkdir()
        self.source = self.root / "sales.py"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            self.env = journey.flow_env(DATABASE)
            self.store = ["--postgres"]
        else:
            self.env = dict(journey.env)
            self.store = ["--db", str(self.root / "store.sqlite")]

    def write(self, summary_key):
        self.source.write_text(FLOW.format(
            endpoint=self.minio.endpoint, bucket=BUCKET, namespace=NAMESPACE, orders=ORDERS,
            customers=CUSTOMERS, summary=SUMMARY, orders_key=KEYS[ORDERS],
            customers_key=KEYS[CUSTOMERS], summary_key=summary_key))

    def flow(self, label, *args):
        return self.journey.command(label, [self.journey.flow, *map(str, args)], cwd=self.root,
                                    env=self.env)

    def run(self, run_id):
        report = json.loads(self.flow(f"rflow run {run_id}", "run", self.source, *self.store,
                                      "--run-id", run_id))
        require(report["route"] == "engine" and report["state"] == "succeeded",
                f"{run_id}: {report}")
        return report["revision"]

    def lineage(self):
        export = json.loads(self.flow("openlineage-engine", "catalog", "openlineage-engine",
                                      *self.store))
        require(export["skipped"] == [], f"skipped: {export['skipped']}")
        return export


def stored(minio, key):
    status, _, body = minio.request("GET", f"/{BUCKET}/{key}")
    require(status == 200, f"{key}: {status}")
    return json.loads(body)


def symlink(dataset, namespace, key):
    """The dataset's one symlink is the asset key in the deployment namespace."""
    facet = dataset.get("facets", {}).get("symlinks")
    require(facet is not None and facet["identifiers"] == [
        {"namespace": namespace, "name": key, "type": "RFLOW_ASSET"}],
        f"{dataset['name']}: symlinks {facet}")


def named(events, namespace):
    """No event names an asset key as a dataset."""
    for event in events:
        for dataset in [*event.get("inputs", ()), *event.get("outputs", ()),
                        *([event["dataset"]] if "dataset" in event else ())]:
            require(not (dataset["namespace"] == namespace and dataset["name"] in TASKS.values()),
                    f"an event names {dataset['name']} by its asset key")


def completes(export, revision):
    """{task: [output datasets]} of the COMPLETE attempt events of the run of
    plan `revision` (each run of the journey has its own revision)."""
    found = {}
    for event in export["events"]:
        task = event["job"].get("facets", {}).get("rflow_task", {})
        if (event["eventType"] == "COMPLETE" and "rflow_attempt" in event["run"].get("facets", {})
                and task.get("task") in TASKS and task.get("planRevision") == revision):
            require(task["task"] not in found, f"two COMPLETE events of {task['task']}")
            found[task["task"]] = event["outputs"]
    return found


def checked(export, schemas, revision_keys):
    """Step 2 over one export: `revision_keys` maps each plan revision to the
    summary key it declares."""
    events, declared, namespace = export["events"], export["declared"], export["namespace"]
    validate(schemas, events + declared)
    named(events + declared, namespace)
    datasets = [e for e in declared if "dataset" in e and "job" not in e]
    by_revision = {}
    for event in datasets:
        asset = event["dataset"]["facets"]["rflow_asset"]
        require(asset["bindings"] == [], f"{asset['asset']}: bindings {asset['bindings']}")
        by_revision.setdefault(asset["planRevision"], []).append(event["dataset"])
    require(by_revision.keys() == revision_keys.keys(),
            f"DatasetEvent revisions: {sorted(by_revision)}")
    for revision, summary_key in revision_keys.items():
        keys = {**KEYS, SUMMARY: summary_key}
        got = sorted((d["namespace"], d["name"]) for d in by_revision[revision])
        require(got == sorted((NAMESPACE, k) for k in keys.values()),
                f"one DatasetEvent per declared dataset of {revision}: {got}")
        for dataset in by_revision[revision]:
            asset = dataset["facets"]["rflow_asset"]["asset"]
            require(dataset["name"] == keys[asset], f"{asset}: named {dataset['name']}")
            symlink(dataset, namespace, asset)
    jobs = [e for e in declared if "job" in e and e["job"]["name"].rpartition(".")[2] in TASKS]
    require(jobs, "no declared task jobs")
    for event in jobs:
        task = event["job"]["name"].rpartition(".")[2]
        revision = event["job"]["facets"]["rflow_task"]["planRevision"]
        name = {**KEYS, SUMMARY: revision_keys[revision]}[TASKS[task]]
        outputs = [(d["namespace"], d["name"]) for d in event["outputs"]]
        require((NAMESPACE, name) in outputs, f"declared {task}: outputs {outputs}")


def outputs(export, revision, summary_key):
    namespace = export["namespace"]
    found = completes(export, revision)
    require(found.keys() == TASKS.keys(), f"{revision}: COMPLETE tasks {sorted(found)}")
    keys = {**KEYS, SUMMARY: summary_key}
    for task, asset in TASKS.items():
        [dataset] = [d for d in found[task] if d["namespace"] == NAMESPACE]
        require(dataset["name"] == keys[asset], f"{revision} {task}: output {dataset['name']}")
        symlink(dataset, namespace, asset)
        require(dataset["facets"]["rflow_materialization"]["asset"] == asset,
                f"{task}: rflow_materialization {dataset['facets']['rflow_materialization']}")


def steps(case, schemas):
    case.write(KEYS[SUMMARY])
    plan = json.loads(case.flow("rflow plan", "plan", case.source))
    require({key: entry.get("dataset") for key, entry in plan["assets"].items()}
            == {key: {"namespace": NAMESPACE, "name": name} for key, name in KEYS.items()},
            f"rflow plan assets: {plan['assets']}")
    first = case.run("first")
    for key, value in EXPECTED.items():
        require(stored(case.minio, key) == value, f"object {key}")
    export = case.lineage()
    checked(export, schemas, {first: KEYS[SUMMARY]})
    outputs(export, first, KEYS[SUMMARY])

    case.write(MOVED)
    second = case.run("second")
    require(second != first, "moving the dataset kept the plan revision")
    require(stored(case.minio, MOVED) == EXPECTED[KEYS[SUMMARY]], f"object {MOVED}")
    export = case.lineage()
    checked(export, schemas, {first: KEYS[SUMMARY], second: MOVED})
    outputs(export, first, KEYS[SUMMARY])
    outputs(export, second, MOVED)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        schemas = Schemas()
        with tempfile.TemporaryDirectory(prefix="rf-physical-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker")
            require(docker is not None, "the MinIO and PostgreSQL fixtures need Docker")
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with contextlib.ExitStack() as stack:
                if args.postgres:
                    stack.enter_context(journey.server(args.image))
                minio = stack.enter_context(Minio(root, docker, name=f"{root.name}-minio"))
                minio.make_bucket(BUCKET, versioned=False)
                minio.request("PUT", f"/{BUCKET}?policy", POLICY)
                journey.sentinels = (*journey.sentinels, minio.password)
                steps(Case(journey, args.postgres, minio), schemas)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed physical datasets ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed physical datasets ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
