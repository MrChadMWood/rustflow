"""Asset materializations and check verdicts on the execution engine, from an exact installed wheel.

    python3 -B tests/installed/engine_assets.py WHEEL [--postgres]

A fresh venv installs only the wheel. One workflow runs on a SQLite store
or (``--postgres``) a disposable socket-only PostgreSQL 16.4 database with
``rflow run`` and no artifact root: ``extract`` returns rows, ``load``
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
2. ``rflow catalog openlineage-engine`` names each COMPLETE output of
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
   the second both assets are ``healthy`` (R32-G04-4);
4. a recording task may retry. In a second store, ``fetch``
   (``record_assets=True``, ``retry``) records the partitioned
   ``history:raw`` for regions ``eu`` and ``us`` with a check. Its first
   attempt computes its records and raises ``RetryTask``; the second
   records other data and succeeds. Only the second attempt's records are
   stored: every ``materialization`` and ``check_result`` row of the task
   names the succeeded attempt and its digests, and the failed attempt has
   none. A run whose every attempt raises ``RetryTask`` exhausts its
   retries and fails with no record of any attempt; the asset's records
   are still the first run's;
5. a recording task may declare ``loss_policy="retry_safe"`` beside
   ``retry`` on a project target. In a third store, behind the
   project target ``shared``, ``fetch`` records ``history:raw`` for ``eu``
   and ``us`` with a check, and its body waits on a gate file. The whole
   ``rflow run --target shared history`` process group is killed (SIGKILL)
   once the body has started, never at a time; after the gate opens, plain
   ``rflow run --target shared`` jobs (short lease) recover the lost attempt
   (``expired``, no retry spent) and dispatch it again, which succeeds. The
   task records exactly once: one ``materialization`` and one
   ``check_result`` per region, all of the succeeded second attempt with
   its data, none of the lost one; more jobs record nothing more;
6. a verdict contradicting the declaration is refused and writes nothing
   (R32-G04-2). In a fourth store, ``load`` declares the check
   ``positive`` on ``sales:orders`` and ``fetch`` the check ``fetched`` on
   the partitioned ``history:raw``; a run whose body reports an undeclared
   check, one reporting ``"not_run"`` itself (not run is what the engine
   records for a check the task does not report) and one reporting a
   verdict for a partition it returned no value for each fail the task
   with ``rflow run`` exit 1 (the attempt ``failed`` with
   ``output_codec``): the run's only acceptance is the failure, with no
   ``output``, ``materialization`` or ``check_result`` row.
   A run reporting the declared verdicts then records them.
7. declaring assets is what records them (no ``record_assets``). In a fifth
   store, ``regions`` (subsettable, a check), ``totals`` (one key
   ``COMPLETED_EMPTY``), ``yielded`` (``semantic_yield``, keys yielded out
   of order) and ``produce`` (one asset, its value read by ``consume``)
   run with ``rflow run``: every declared key is materialized, the empty
   one with ``empty`` coverage, and ``consume`` receives the one
   asset's value. ``rflow materialize --dry-run --asset r:west --asset t:a``
   names what that selection would record and skip and writes nothing;
   ``rflow materialize --asset r:west --asset t:a`` then runs only
   ``regions`` (narrowed to ``r:west``, its check over it) and ``totals``
   (not subsettable: both keys), the rest skipped as ``not_selected``;
   ``inspect-materialization`` reads ``r:west`` from that run and
   ``r:east`` from the first. An undeclared key is refused with
   ``SELECT_UNKNOWN_ASSET`` (exit 2) and writes no run. ``rflow rerun
   --parent RUN --asset t:a`` re-executes ``totals``, the task declaring
   the key, and binds the rest from the first run; an undeclared key is
   refused with ``RERUN_UNKNOWN_ASSET``.
8. a gate skip is no failure of the run. In a sixth store, ``load``
   records ``shop:orders`` with an error-severity check and ``publish``
   is gated on it (``is: checked``, ``otherwise: skip``); ``regions``
   (subsettable ``shop:eu`` and ``shop:us``) reads ``shop:totals``
   through ``.data()``. With the check failing, ``rflow run`` reports the
   run ``succeeded`` with ``load`` succeeded (the verdict does not fail
   it) and ``publish`` skipped with ``gate_unsatisfied``, and exits 0, as
   ``rflow run --target`` does for the same state.
   ``rflow materialize --asset shop:eu --dry-run`` shows ``regions``
   with the one output port ``shop:eu`` it would produce, and its input
   port ``shop:totals``.
"""

import argparse
import base64
import hashlib
import hmac
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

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

from rflow.local import AssetResult, AssetView, asset, task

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


RETRIED = """\
import json
from pathlib import Path

from rflow.local import AssetResult, RetryTask, asset, static, task

history = asset("history:raw", partitions=static(["eu", "us"], name="region"))
STATE = Path({state!r})


@task(assets=["history:raw"], record_assets=True, retry={{"delay_ms": 1, "max_retries": 2}},
      checks={{"fetched": "history:raw"}})
def fetch():
    mode = json.loads((STATE / "mode").read_text())
    attempts = STATE / "attempts"
    attempt = int(attempts.read_text()) + 1 if attempts.exists() else 1
    attempts.write_text(str(attempt))
    # Every attempt computes its records; RetryTask discards them.
    records = {{key: f"{{key}}-attempt-{{attempt}}".encode() for key in ("eu", "us")}}
    if attempt <= mode["fail"]:
        raise RetryTask()
    return AssetResult({{"history:raw": records}}, checks={{"fetched": True}})
"""


LOST_PROJECT = """\
version: 1
name: history
default-target: shared
targets:
  shared:
    backend: {backend}
"""
LOST = """\
import os
import time
from pathlib import Path

from rflow.local import AssetResult, asset, partition_keys, static, task

history = asset("history:raw", partitions=static(["eu", "us"], name="region"))
MARKS = Path({marks!r})


@task(assets=["history:raw"], record_assets=True, retry={{"delay_ms": 1, "max_retries": 2}},
      loss_policy="retry_safe", checks={{"fetched": "history:raw"}})
def fetch():
    attempt = len(list(MARKS.iterdir())) + 1
    (MARKS / f"started-{{attempt}}-{{os.getpid()}}").write_text("")
    # A barrier, not a time: the journey opens the gate after the kill.
    while not Path({gate!r}).exists():
        time.sleep(0.02)
    records = {{key: f"{{key}}-attempt-{{attempt}}".encode() for key in partition_keys(history)}}
    return AssetResult({{"history:raw": records}}, checks={{"fetched": True}})
"""
# R32-G04-2: verdicts that contradict the declaration, chosen by a mode file.
CONTRADICTED = """\
from pathlib import Path

from rflow.local import AssetResult, task

MODE = Path({mode!r})


@task(assets=["sales:orders"], record_assets=True, checks={{"positive": "sales:orders"}})
def load():
    mode = MODE.read_text()
    checks = {{"undeclared": {{"positive": True, "invented": True}},
              "not_run": {{"positive": "not_run"}}}}.get(mode, {{"positive": True}})
    return AssetResult({{"sales:orders": b"rows"}}, checks=checks)
"""
CONTRADICTED_PARTITIONS = """\
from pathlib import Path

from rflow.local import AssetResult, asset, static, task

history = asset("history:raw", partitions=static(["eu", "us"], name="region"))
MODE = Path({mode!r})


@task(assets=["history:raw"], record_assets=True, checks={{"fetched": "history:raw"}})
def fetch():
    verdict = {{"eu": True, "fr": True}} if MODE.read_text() == "partition" else True
    return AssetResult({{"history:raw": {{"eu": b"eu", "us": b"us"}}}},
                       checks={{"fetched": verdict}})
"""
# Bounded re-runs of a job that waits for stored state (lease expiry).
JOBS = 300
DECLARED = """\
from rflow.local import AssetResult, COMPLETED_EMPTY, task


@task(assets=["r:east", "r:north", "r:west"], subsettable=True, checks={"ok": "r:west"})
def regions(requested_assets):
    return AssetResult({key: key.encode() for key in requested_assets},
                       checks={"ok": "r:west" in requested_assets})


@task(assets=["t:a", "t:b"])
def totals():
    return {"t:a": 1, "t:b": COMPLETED_EMPTY}


@task(assets=["y:one", "y:two"], semantic_yield="bytes_v1")
def yielded():
    yield ("y:two", b"2")
    yield ("y:one", b"1")


@task(assets=["p:value"])
def produce():
    return 41


@task(inputs={"n": "produce"})
def consume(n):
    return n + 1
"""


GATED = """\
from rflow.local import AssetResult, asset, task

totals = asset("shop:totals")


@task(assets=["shop:orders", "shop:totals"], checks={"positive": "shop:orders"})
def load():
    return AssetResult({"shop:orders": [-1], "shop:totals": {"eu": 1, "us": 2}},
                       checks={"positive": False})


@task(after=["load"], gate={"asset": "shop:orders", "is": "checked", "otherwise": "skip"})
def publish():
    return "published"


@task(assets=["shop:eu", "shop:us"], subsettable=True)
def regions(requested_assets, totals=totals.data()):
    return {key: totals[key.removeprefix("shop:")] for key in requested_assets}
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
                                    env=self.env, code=code)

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
        report = json.loads(self.flow(f"rflow run {run_id}", "run", self.source, *self.store,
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


def retried(journey, postgres):
    """Step 4: a recording task that retries records only its succeeding attempt."""
    root = journey.root / "retried"
    root.mkdir()
    state = root / "state"
    state.mkdir()
    source = root / "history.py"
    source.write_text(RETRIED.format(state=str(state)))
    if postgres:
        database = f"{DATABASE}_retried"
        journey.sql("postgres", f"CREATE DATABASE {database}")
        env, store = journey.flow_env(database), ["--postgres"]
    else:
        db = root / "store.sqlite"
        env, store = dict(journey.env), ["--db", str(db)]

    def rows(statement):
        if postgres:
            out = journey.sql(database, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def run(run_id, fail, code):
        (state / "mode").write_text(json.dumps({"fail": fail}))
        (state / "attempts").unlink(missing_ok=True)
        report = json.loads(journey.command(
            f"rflow run {run_id}",
            [journey.flow, "run", source, *store, "--run-id", run_id,
             "--partitions", "region=all"],
            cwd=root, env=env, code=code))
        require(report["route"] == "engine", f"{run_id}: {report}")
        require((state / "attempts").read_text() == str(fail + 1 if code == 0 else 3),
                f"{run_id}: attempts {(state / 'attempts').read_text()}")
        return report

    def attempts(run_id):
        return rows("SELECT epoch, id, status, failure_class, commit_id FROM @attempt"
                    f" WHERE run = '{run_id}' AND task = 'fetch' ORDER BY epoch")

    def records(run_id):
        return (
            rows("SELECT partition_key, attempt, digest, commit_id FROM @materialization"
                 f" WHERE run = '{run_id}' ORDER BY partition_key"),
            rows("SELECT partition_key, check_name, verdict, commit_id FROM @check_result"
                 f" WHERE run = '{run_id}' ORDER BY partition_key"),
        )

    report = run("retried-1", 1, 0)
    require(report["state"] == "succeeded", f"retried-1: {report}")
    tried = attempts("retried-1")
    require([(a[0], a[2], a[3]) for a in tried] == [("1", "failed", "retryable"),
                                                     ("2", "succeeded", "")],
            f"retried-1 attempts: {tried}")
    first, second = tried
    materialized, checks = records("retried-1")
    hexed = "encode(bytes, 'hex')" if postgres else "lower(hex(bytes))"
    outputs = {slot: (digest, data) for slot, digest, data in rows(
        f"SELECT slot, digest, {hexed} FROM @output WHERE commit_id = '{second[4]}'")}
    require([m[0] for m in materialized] == ["eu", "us"]
            and all(m[1] == second[1] and m[3] == second[4] for m in materialized),
            f"retried-1: records of another attempt: {materialized} {tried}")
    for key, _, digest, _ in materialized:
        [(stored, data)] = [o for slot, o in outputs.items() if slot.endswith(f"@{key}")]
        require(stored == digest, f"retried-1 {key}: {digest} {outputs}")
        # The retry's data, never the data the failed attempt computed (the
        # default codec stores bytes as base64 in JSON).
        value = json.loads(bytes.fromhex(data))
        require(base64.b64decode(value["v"]) == f"{key}-attempt-2".encode(),
                f"retried-1 {key}: stored {value}")
    require(checks == [("eu", "fetched", "pass", second[4]), ("us", "fetched", "pass", second[4])],
            f"retried-1 checks: {checks}")
    require(rows(f"SELECT COUNT(*) FROM @materialization WHERE attempt = '{first[1]}'") == [("0",)],
            "the failed attempt has a materialization")

    report = run("retried-2", 3, 1)
    require(report["state"] == "failed"
            and report["tasks"]["fetch"]["state"] == "failed"
            and report["tasks"]["fetch"].get("failure_class") == "retryable",
            f"retried-2: {report}")
    tried = attempts("retried-2")
    require([(a[0], a[2], a[3]) for a in tried] == [(str(n), "failed", "retryable")
                                                     for n in (1, 2, 3)],
            f"retried-2 attempts: {tried}")
    require(records("retried-2") == ([], []), f"retried-2 records: {records('retried-2')}")
    every = rows("SELECT partition_key, commit_id FROM @materialization ORDER BY partition_key")
    require(every == [("eu", second[4]), ("us", second[4])], f"every record: {every}")


def lost(journey, postgres):
    """Step 5: a recording task lost with its worker under retry_safe records once."""
    root = journey.root / "lost"
    project, marks, gate = root / "project", root / "marks", root / "gate"
    (project / "flows").mkdir(parents=True)
    marks.mkdir()
    (project / "flows" / "history.py").write_text(LOST.format(marks=str(marks), gate=str(gate)))
    schema = "rf_assets_lost"
    if postgres:
        database = f"{DATABASE}_lost"
        journey.sql("postgres", f"CREATE DATABASE {database}")
        url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{database}"
        backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {schema}}}}}"
    else:
        db = root / "deployment.db"
        backend = f"{{sqlite: {json.dumps(str(db))}}}"
    (project / "rflow_project.yml").write_text(LOST_PROJECT.format(backend=backend))

    def flow(label, *args, code=0):
        return journey.command(label, [journey.flow, *map(str, args)], cwd=project, code=code)

    def rows(statement):
        if postgres:
            out = journey.sql(database, statement.replace("@", f"{schema}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def attempts():
        return rows("SELECT epoch, id, state, commit_id FROM @attempt"
                    " WHERE run = 'lost-1' AND task = 'fetch' ORDER BY epoch")

    def state():
        return json.loads(flow("inspect lost-1", "deploy", "inspect", "--run-id", "lost-1",
                               "--target", "shared"))["state"]

    def records():
        return (
            rows("SELECT partition_key, attempt, digest, commit_id FROM @materialization"
                 " WHERE run = 'lost-1' ORDER BY partition_key"),
            rows("SELECT partition_key, check_name, verdict, commit_id FROM @check_result"
                 " WHERE run = 'lost-1' ORDER BY partition_key"),
        )

    flow("deploy init", "deploy", "init", "--target", "shared")
    out = root / "plan.json"
    flow("plan", "project", "plan", "--out", out)
    flow("apply", "project", "apply", out)

    # The worker is killed while the recording body runs.
    job = subprocess.Popen(
        [journey.flow, "run", "--target", "shared", "history", "--run-id", "lost-1",
         "--partition", "region=eu", "--partition", "region=us", "--lease-ms", "1000"],
        cwd=project, env=journey.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True)
    try:
        while not any(marks.iterdir()):
            require(job.poll() is None, f"the job exited ({job.returncode}) before fetch started")
            time.sleep(0.05)
    finally:
        if job.poll() is None:
            os.killpg(job.pid, signal.SIGKILL)
        job.wait()
    require(state() == "active", "lost-1 finished before the kill")
    require(records() == ([], []), f"the lost attempt recorded: {records()}")

    # Plain jobs recover the lost attempt and finish it once.
    gate.write_text("open")
    for _ in range(JOBS):
        if state() == "succeeded":
            break
        flow("recover lost-1", "run", "--target", "shared", "--lease-ms", "1000")
    require(state() == "succeeded", "lost-1 was never recovered")
    tried = attempts()
    require([(a[0], a[2]) for a in tried] == [("1", "expired"), ("2", "succeeded")]
            and tried[0][3] == "", f"lost-1 attempts: {tried}")
    lost_attempt, second = tried
    started = sorted(path.name.split("-")[1] for path in marks.iterdir())
    require(started == ["1", "2"], f"bodies started: {started}")
    materialized, checks = records()
    require([m[0] for m in materialized] == ["eu", "us"]
            and all(m[1] == second[1] and m[3] == second[3] for m in materialized),
            f"lost-1: records of another attempt: {materialized} {tried}")
    require(checks == [("eu", "fetched", "pass", second[3]), ("us", "fetched", "pass", second[3])],
            f"lost-1 checks: {checks}")
    hexed = "encode(bytes, 'hex')" if postgres else "lower(hex(bytes))"
    outputs = rows(f"SELECT slot, digest, {hexed} FROM @output WHERE commit_id = '{second[3]}'")
    for key, _, digest, _ in materialized:
        [(stored, data)] = [(d, b) for slot, d, b in outputs if slot.endswith(f"@{key}")]
        require(stored == digest, f"lost-1 {key}: {digest} {outputs}")
        value = json.loads(bytes.fromhex(data))
        require(base64.b64decode(value["v"]) == f"{key}-attempt-2".encode(),
                f"lost-1 {key}: stored {value}")
    require(rows(f"SELECT COUNT(*) FROM @materialization WHERE attempt = '{lost_attempt[1]}'")
            == [("0",)], "the lost attempt has a materialization")
    flow("one more job", "run", "--target", "shared")
    require(records() == (materialized, checks), f"a repeated job recorded: {records()}")


def contradicted(journey, postgres):
    """Step 6: a verdict contradicting the declaration is refused and writes nothing."""
    root = journey.root / "contradicted"
    root.mkdir()
    mode = root / "mode"
    sources = {"load": root / "verdicts.py", "fetch": root / "partitioned.py"}
    sources["load"].write_text(CONTRADICTED.format(mode=str(mode)))
    sources["fetch"].write_text(CONTRADICTED_PARTITIONS.format(mode=str(mode)))
    if postgres:
        database = f"{DATABASE}_contradicted"
        journey.sql("postgres", f"CREATE DATABASE {database}")
        env, store = journey.flow_env(database), ["--postgres"]
    else:
        db = root / "store.sqlite"
        env, store = dict(journey.env), ["--db", str(db)]

    def rows(statement):
        if postgres:
            out = journey.sql(database, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def written(run_id):
        """What the run's attempts left: acceptance statuses and record counts."""
        return (rows(f"SELECT status FROM @acceptance WHERE run = '{run_id}'"),
                *(rows(f"SELECT COUNT(*) FROM @{table} WHERE run = '{run_id}'")[0][0]
                  for table in ("materialization", "check_result")),
                rows("SELECT COUNT(*) FROM @output o JOIN @acceptance a"
                     f" ON a.commit_id = o.commit_id WHERE a.run = '{run_id}'")[0][0])

    def run(run_id, task, code):
        mode.write_text(run_id)
        report = json.loads(journey.command(
            f"rflow run {run_id}",
            [journey.flow, "run", sources[task], *store, "--run-id", run_id,
             *(["--partitions", "region=all"] if task == "fetch" else [])],
            cwd=root, env=env, code=code))
        require(report["route"] == "engine", f"{run_id}: {report}")
        return report

    for run_id, task in (("undeclared", "load"), ("not_run", "load"), ("partition", "fetch")):
        report = run(run_id, task, 1)
        require(report["state"] == "failed" and report["tasks"][task]["state"] == "failed",
                f"{run_id}: {report}")
        attempts = rows(f"SELECT status, failure_class FROM @attempt WHERE run = '{run_id}'")
        require(attempts == [("failed", "output_codec")], f"{run_id} attempts: {attempts}")
        # The failure is the attempt's only accepted fact: no value, no
        # materialization and no verdict.
        require(written(run_id) == ([("failed",)], "0", "0", "0"),
                f"{run_id}: a refused verdict wrote {written(run_id)}")
    # The declared verdicts are recorded.
    for run_id, task, check in (("declared-load", "load", ("positive", ORDERS, "error", "pass")),
                                ("declared-fetch", "fetch", None)):
        report = run(run_id, task, 0)
        require(report["state"] == "succeeded", f"{run_id}: {report}")
        verdicts = rows("SELECT check_name, asset, severity, verdict, partition_key"
                        f" FROM @check_result WHERE run = '{run_id}' ORDER BY partition_key")
        want = ([(*check, "")] if check else
                [("fetched", "history:raw", "error", "pass", key) for key in ("eu", "us")])
        require(verdicts == want, f"{run_id} verdicts: {verdicts}")


def declared(journey, postgres):
    """Step 7: declared assets record without record_assets; a selection narrows."""
    root = journey.root / "declared"
    root.mkdir()
    source = root / "declared.py"
    source.write_text(DECLARED)
    if postgres:
        database = f"{DATABASE}_declared"
        journey.sql("postgres", f"CREATE DATABASE {database}")
        env, store = journey.flow_env(database), ["--postgres"]
    else:
        env, store = dict(journey.env), ["--db", str(root / "store.sqlite")]

    def flow(label, *args, code=0):
        return journey.command(label, [journey.flow, *map(str, args)], cwd=root, env=env,
                               code=code)

    def coverage(report):
        return {task: {key: record["coverage"] for key, record in
                       info.get("materializations", {}).items()}
                for task, info in report["tasks"].items()}

    report = json.loads(flow("rflow run declared", "run", source, *store))
    require(report["route"] == "engine" and report["state"] == "succeeded", f"{report}")
    require(coverage(report) == {
        "regions": dict.fromkeys(("r:east", "r:north", "r:west"), "value"),
        "totals": {"t:a": "value", "t:b": "empty"},
        "yielded": dict.fromkeys(("y:one", "y:two"), "value"),
        "produce": {"p:value": "value"},
        "consume": {},
    }, f"declared coverage: {coverage(report)}")
    require(report["tasks"]["consume"].get("value") == 42,
            f"the one asset's value was not passed: {report['tasks']['consume']}")
    require(report["tasks"]["regions"]["materializations"]["r:west"]["checks"]
            == {"ok": {"severity": "error", "verdict": "pass"}}, "regions check")

    runs = json.loads(flow("runs before dry run", "runs", "list", *store))
    preview = json.loads(flow("rflow materialize dry run", "materialize", source, *store,
                              "--asset", "r:west", "--asset", "t:a", "--dry-run"))
    require(preview["dry_run"] is True
            and preview["assets"] == {"regions": ["r:west"], "totals": ["t:a", "t:b"]}
            and preview["not_selected"] == ["consume", "produce", "yielded"],
            f"materialize dry run: {preview}")
    require(json.loads(flow("runs after dry run", "runs", "list", *store)) == runs,
            "a dry run wrote a run")
    selected = json.loads(flow("rflow materialize selected", "materialize", source, *store,
                               "--asset", "r:west", "--asset", "t:a"))
    require(selected["route"] == "engine" and selected["state"] == "succeeded"
            and coverage(selected) == {"regions": {"r:west": "value"},
                                       "totals": {"t:a": "value", "t:b": "empty"},
                                       "yielded": {}, "produce": {}, "consume": {}},
            f"selected coverage: {coverage(selected)}")
    require(all(selected["tasks"][task].get("failure") == "not_selected"
                for task in ("yielded", "produce", "consume")),
            f"unselected tasks: {selected['tasks']}")
    for key, run in (("r:west", selected["run"]), ("r:east", report["run"])):
        found = json.loads(flow(f"inspect {key}", "inspect-materialization", key, *store))
        require(found["materialization"]["run"] == run, f"{key}: {found}")
    runs = json.loads(flow("runs before", "runs", "list", *store))
    refused = journey.command(
        "undeclared selection", [journey.flow, "materialize", str(source), *store,
                                 "--asset", "nope:x"],
        cwd=root, env=env, code=2, error="SELECT_UNKNOWN_ASSET")
    require(not refused, "a refused selection printed a report")
    require(json.loads(flow("runs after", "runs", "list", *store)) == runs,
            "a refused selection wrote a run")

    rerun = json.loads(flow("rflow rerun --asset", "rerun", source, *store, "--parent",
                            report["run"], "--run-id", "declared-rerun", "--asset", "t:a"))
    actions = {task["task"]: task["action"] for task in rerun["decision"]["tasks"]}
    require(actions["totals"] == "run"
            and all(action != "run" for task, action in actions.items() if task != "totals"),
            f"rerun --asset t:a: {actions}")
    require(coverage(rerun["report"])["totals"] == {"t:a": "value", "t:b": "empty"},
            f"rerun --asset records: {coverage(rerun['report'])}")
    refused = journey.command(
        "rerun undeclared asset", [journey.flow, "rerun", str(source), *store, "--parent",
                                   report["run"], "--run-id", "declared-nope", "--asset", "nope:x"],
        cwd=root, env=env, code=2, error="RERUN_UNKNOWN_ASSET")
    require(not refused, "a refused rerun printed a report")


def gated(journey, postgres):
    """Step 8: a gate skip exits 0; a dry run narrows a subsettable producer."""
    root = journey.root / "gated"
    root.mkdir()
    source = root / "gated.py"
    source.write_text(GATED)
    if postgres:
        database = f"{DATABASE}_gated"
        journey.sql("postgres", f"CREATE DATABASE {database}")
        env, store = journey.flow_env(database), ["--postgres"]
    else:
        env, store = dict(journey.env), ["--db", str(root / "store.sqlite")]
    report = json.loads(journey.command(
        "rflow run gated", [journey.flow, "run", str(source), *store], cwd=root, env=env,
        code=0))
    tasks = report["tasks"]
    require(report["state"] == "succeeded" and tasks["load"]["state"] == "succeeded"
            and tasks["load"]["materializations"]["shop:orders"]["checks"]
            == {"positive": {"severity": "error", "verdict": "fail"}}
            and (tasks["publish"]["state"], tasks["publish"].get("failure"))
            == ("skipped", "gate_unsatisfied")
            and tasks["regions"]["state"] == "succeeded", f"gated run: {report}")
    preview = json.loads(journey.command(
        "rflow materialize dry run", [journey.flow, "materialize", str(source), *store,
                                      "--asset", "shop:eu", "--dry-run"],
        cwd=root, env=env))
    ports = preview["tasks"]["regions"]
    require(preview["assets"] == {"regions": ["shop:eu"]}
            and preview["not_selected"] == ["load", "publish"]
            and [port["asset"] for port in ports["outputs"]] == ["shop:eu"]
            and [port["asset"] for port in ports["inputs"]] == ["shop:totals"],
            f"narrowed dry run: {preview}")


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
                retried(journey, args.postgres)
                lost(journey, args.postgres)
                contradicted(journey, args.postgres)
                declared(journey, args.postgres)
                gated(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed engine assets ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed engine assets ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
