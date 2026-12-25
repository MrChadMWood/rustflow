"""Asset materializations and check verdicts on the execution engine, from an exact installed wheel.

    python3 -B tests/installed/engine_assets.py WHEEL [--postgres]

A fresh venv installs only the wheel. One workflow runs on a SQLite store
or (``--postgres``) a disposable socket-only PostgreSQL 16.4 database with
``flow run`` and no artifact root: ``extract`` returns rows, ``load``
(``record_assets=True``) materializes ``sales:orders`` and
``sales:totals`` from them with three declared checks (``positive`` and
``balanced``, severity error, and ``labelled``, severity warn, which it
never reports), and ``audit`` only binds ``sales:dim`` (structural
columns). The first run reports ``balanced`` failing, the second passing.
The journey checks that:

1. both runs take the engine route and succeed (a verdict never fails the
   task); the store records, in the acceptance's transaction, one
   ``materialization`` row per asset with the accepted output's digest and
   size, and one ``check_result`` per declared check: ``pass``, ``fail``
   and ``not_run`` (R32-G04-1, R32-G04-2);
2. ``flow catalog openlineage-engine`` names each COMPLETE output of
   ``load`` by its asset key in the job namespace, with ``version`` equal to
   the documented keyed ID (HMAC of the stored ``version_key``; no content
   digest appears), ``outputStatistics.size`` the stored size, and
   ``dataQualityAssertions`` with one assertion per evaluated check:
   ``success: false`` for the failed ``balanced``, none for ``labelled``;
   ``rflow_materialization`` (level ``accepted``) lists every verdict; the
   bound-only ``sales:dim`` is never an output; every event and facet
   validates against the pinned official schemas (including
   ``OutputStatisticsOutputDatasetFacet`` 1-0-2 and
   ``DataQualityAssertionsDatasetFacet`` 1-0-2) and the RustFlow facet
   schemas (R32-G04-3);
3. the workspace read model shows each asset's materialization history,
   newest first, with the same keyed versions and bytes, its check results
   with their declared names and severities, and its status: after the
   first run ``sales:totals`` is ``check_failed`` by ``balanced``, after
   the second both assets are ``healthy`` (R32-G04-4).
"""

import argparse
import hashlib
import hmac
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path

from local_preview import ROOT, require
from postgres_preview import Journey
from workspace_export import export_postgres, export_sqlite

sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402
from engine_lineage_export import Schemas, validate  # noqa: E402

DATABASE = "engine_assets"
SCHEMA = "flow_native_v2"
ORDERS, TOTALS, DIM = "sales:orders", "sales:totals", "sales:dim"
FLOW = """\
from pathlib import Path

from flow_sdk.local import AssetResult, AssetView, asset, task

dim = asset("sales:dim", roles={{"key": "id"}})


@task
def extract():
    return [1, 2, 3]


@task(inputs={{"rows": "extract"}}, assets=["sales:orders", "sales:totals"], record_assets=True,
      checks={{"positive": "sales:orders",
              "balanced": {{"asset": "sales:totals", "severity": "error"}},
              "labelled": {{"asset": "sales:orders", "severity": "warn"}}}})
def load(rows):
    balanced = Path({verdict!r}).read_text() == "pass"
    return AssetResult({{"sales:orders": bytes(rows), "sales:totals": str(sum(rows)).encode()}},
                       checks={{"positive": all(r > 0 for r in rows), "balanced": balanced}})


@task(bind={{"dim": "sales:dim"}}, after=["load"])
def audit(dim: AssetView):
    return len(dim.roles)
"""


def version_id(key, digest):
    """The documented keyed version ID of a value with content `digest`."""
    message = b"rustflow/value-version/v1\0" + bytes.fromhex(digest.removeprefix("sha256:"))
    return hmac.new(bytes.fromhex(key), message, hashlib.sha256).hexdigest()[:32]


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "assets"
        self.root.mkdir()
        self.verdict = self.root / "verdict"
        self.source = self.root / "sales.py"
        self.source.write_text(FLOW.format(verdict=str(self.verdict)))
        self.exports = 0
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            self.env = journey.flow_env(DATABASE)
            self.store = ["--postgres"]
        else:
            self.db = self.root / "store.sqlite"
            self.env = dict(journey.env)
            self.store = ["--db", str(self.db)]

    def flow(self, label, *args, code=0):
        return self.journey.command(label, [self.journey.flow, *map(str, args)], cwd=self.root,
                                    env=self.env, code=code, timeout=600)

    def rows(self, statement):
        """Every row of one query on the engine's tables; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def run(self, run_id, verdict):
        self.verdict.write_text(verdict)
        report = json.loads(self.flow(f"flow run {run_id}", "run", self.source, *self.store,
                                      "--run-id", run_id))
        require(report["route"] == "engine" and report["state"] == "succeeded",
                f"{run_id}: {report}")

    def lineage(self):
        export = json.loads(self.flow("openlineage-engine", "catalog", "openlineage-engine",
                                      *self.store))
        require(export["skipped"] == [], f"skipped: {export['skipped']}")
        return export

    def catalog(self):
        self.exports += 1
        destination = self.root / f"catalog-{self.exports}"
        if self.postgres:
            export_postgres(self.journey, DATABASE, self.root, destination)
        else:
            export_sqlite(self.journey.flow, self.root, self.env, destination, self.db)
        return Export(destination)


def recorded(case, run):
    """R32-G04-1 and 2: the rows the acceptance of `load` in `run` wrote."""
    [(commit,)] = case.rows(
        f"SELECT commit_id FROM @acceptance WHERE run = '{run}' AND task = 'load'")
    [(attempt_id,)] = case.rows(f"SELECT id FROM @attempt WHERE commit_id = '{commit}'")
    outputs = dict(((slot, (size, digest)) for slot, size, digest in case.rows(
        f"SELECT slot, size, digest FROM @output WHERE commit_id = '{commit}'")))
    materializations = case.rows(
        "SELECT asset, partition_key, slot, size, digest, attempt, epoch FROM @materialization"
        f" WHERE commit_id = '{commit}' ORDER BY asset")
    require([m[0] for m in materializations] == [ORDERS, TOTALS],
            f"{run}: one materialization per asset: {materializations}")
    for asset, partition, slot, size, digest, attempt, epoch in materializations:
        require(partition == "" and attempt == attempt_id and epoch == "1",
                f"{run} {asset}: {partition!r} {attempt} {epoch} {attempt_id}")
        require(outputs.get(slot) == (size, digest), f"{run} {asset}: {slot} {outputs}")
    checks = case.rows(
        "SELECT check_name, asset, severity, verdict FROM @check_result"
        f" WHERE commit_id = '{commit}' ORDER BY check_name")
    return commit, {m[0]: m for m in materializations}, checks


def exported(case, schemas, key, run, commit, materializations, checks):
    """R32-G04-3: the COMPLETE event of `load` in `run`."""
    export = case.lineage()
    events = export["events"]
    validate(schemas, events + export["declared"])
    for event in events:
        for output in event.get("outputs", ()):
            require(output["name"] != DIM, f"the bound-only asset is an output: {event}")
    [complete] = [e for e in events
                  if e["job"]["name"].endswith(".load") and e["eventType"] == "COMPLETE"
                  and e["run"]["facets"]["rflow_attempt"]["outputs"]["commit"] == commit]
    outputs = {o["name"]: o for o in complete["outputs"]}
    require(sorted(outputs) == [ORDERS, TOTALS], f"{run}: outputs {sorted(outputs)}")
    verdicts = {name: (asset, severity, verdict) for name, asset, severity, verdict in checks}
    stored = {row[4] for row in case.rows("SELECT asset, '', slot, size, digest FROM @materialization")}
    text = json.dumps(events)
    require(not any(d in text or d.removeprefix("sha256:") in text for d in stored),
            "a content digest is in the events")
    versions = {}
    for asset, (_, _, slot, size, digest, _, _) in materializations.items():
        o = outputs[asset]
        require(o["namespace"] == export["namespace"], f"{asset}: {o['namespace']}")
        version = o["facets"]["version"]["datasetVersion"]
        require(version == version_id(key, digest), f"{asset}: version {version}")
        versions[asset] = version
        require(o["outputFacets"]["outputStatistics"]["size"] == int(size), f"{asset}: size")
        body = o["facets"]["rflow_materialization"]
        require(body["level"] == "accepted" and body["commit"] == commit and body["slot"] == slot,
                f"{asset}: {body}")
        mine = sorted((n, s, v) for n, (a, s, v) in verdicts.items() if a == asset)
        require(sorted((c["name"], c["severity"], c["verdict"]) for c in body["checks"]) == mine,
                f"{asset}: verdicts {body['checks']}")
        evaluated = [{"assertion": n, "success": v == "pass", "severity": s}
                     for n, s, v in mine if v in ("pass", "fail")]
        assertions = o["facets"].get("dataQualityAssertions", {}).get("assertions", [])
        require(sorted(assertions, key=lambda a: a["assertion"]) == evaluated,
                f"{asset}: assertions {assertions}")
    return versions


def status(ex, asset):
    return ex.body(asset["summary"])["data"]["status"]


def read_model(case, versions, sizes):
    """R32-G04-4: history, checks and status of each asset."""
    ex = case.catalog()
    assets = {a["key"]: a for a in ex.collection("assets") if a["key"]}
    for key in (ORDERS, TOTALS):
        asset = assets[key]
        history = ex.related(asset, "materializations")
        require([m["version"] for m in history] == versions[key][::-1],
                f"{key}: history {[m['version'] for m in history]} {versions[key]}")
        require([m["metadata"]["bytes"] for m in history] == sizes[key][::-1], f"{key}: bytes")
        require(asset["latest_materialization"]["id"] == history[0]["id"], f"{key}: latest")
    checks = sorted((c["check"], c["severity"], c["verdict"], c["outcome"])
                    for key in (ORDERS, TOTALS) for c in ex.related(assets[key], "check_results"))
    return assets, ex, checks


def steps(case, schemas):
    case.run("assets-1", "fail")
    if case.postgres:
        [(key,)] = case.rows("SELECT key FROM @version_key")
    else:
        [(key,)] = case.rows("SELECT key FROM version_key")
    commit, materializations, checks = recorded(case, "assets-1")
    require(checks == [("balanced", TOTALS, "error", "fail"), ("labelled", ORDERS, "warn", "not_run"),
                       ("positive", ORDERS, "error", "pass")], f"assets-1 verdicts: {checks}")
    first = exported(case, schemas, key, "assets-1", commit, materializations, checks)
    sizes = {a: [int(m[3])] for a, m in materializations.items()}
    assets, ex, results = read_model(case, {a: [v] for a, v in first.items()}, sizes)
    require(("balanced", "error", "fail", "failed") in results
            and ("labelled", "warn", "not_run", "unavailable") in results, f"checks: {results}")
    totals = status(ex, assets[TOTALS])
    require(totals["health"] == "check_failed" and totals["reason"]["summary"] == "balanced",
            f"{TOTALS} after a failed check: {totals}")

    case.run("assets-2", "pass")
    commit, materializations, checks = recorded(case, "assets-2")
    require([c[3] for c in checks] == ["pass", "not_run", "pass"], f"assets-2 verdicts: {checks}")
    second = exported(case, schemas, key, "assets-2", commit, materializations, checks)
    for asset, m in materializations.items():
        sizes[asset].append(int(m[3]))
    assets, ex, _ = read_model(case, {a: [first[a], second[a]] for a in first}, sizes)
    for key in (ORDERS, TOTALS):
        require(status(ex, assets[key])["health"] == "healthy", f"{key}: {status(ex, assets[key])}")
    require(DIM in {a["key"] for a in ex.collection("assets")}, "the bound asset is declared")
    require(ex.related(next(a for a in ex.collection("assets") if a["key"] == DIM),
                       "materializations") == [], "the bound-only asset has a materialization")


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
        with tempfile.TemporaryDirectory(prefix="rf-assets-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                steps(Case(journey, args.postgres), schemas)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed engine assets ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed engine assets ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
