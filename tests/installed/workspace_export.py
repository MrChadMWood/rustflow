"""Shared installed helpers: export one store's workspace catalog and project it.

`export_sqlite` runs `rflow catalog export-workspace` over one SQLite store
(execution-engine or PreviewStore); `export_postgres` provisions a SELECT-only
login on the fixture's private socket and runs `rflow catalog
export-workspace-postgres` over one database, one profile per deployment it
holds (the execution engine's and the PreviewStore route's schema may share it).
`projection` reads the sealed rustflow.read/2 generation (gzip packs, through
the verifying reader the web app journeys use) and keeps the backend-neutral
facts of every run, invocation, lineage edge, asset, materialization and
check result: run-local identities, instants and deployment references are
dropped, so a SQLite and a PostgreSQL export of the same story are equal.
"""

import json
import os
import sys
from pathlib import Path

from local_preview import ROOT, require

sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402

READER = "workspace_export_reader"
SCHEMAS = ("flow_native_v1", "flow_native_v2")


def export_sqlite(flow, cwd, env, destination, *stores):
    from local_preview import command

    destination.mkdir(mode=0o700)
    return json.loads(command("workspace export", [
        flow, "catalog", "export-workspace", destination, *stores], cwd, env))


def provision_postgres_reader(journey, database):
    """A SELECT-only login on a socket private to the fixture operator."""
    uid = os.getuid()
    if journey.socket_file.stat().st_uid != uid:
        journey.socket.chmod(0o700)
        journey.command("privatize fixture socket", [
            *journey.docker, "exec", journey.name, "sh", "-ec",
            f"chown {uid} /run/rustflow/.s.PGSQL.5432 && chmod 0700 /run/rustflow/.s.PGSQL.5432",
        ])
    exists = journey.sql("postgres", f"SELECT count(*) FROM pg_roles WHERE rolname = '{READER}'")
    if int(exists) == 0:
        journey.sql("postgres", f"CREATE ROLE {READER} LOGIN")
    journey.sql(database, f"REVOKE CREATE,TEMPORARY ON DATABASE {database} FROM PUBLIC")
    schemas = [schema for schema in SCHEMAS
               if journey.sql(database, f"SELECT to_regnamespace('{schema}') IS NOT NULL").strip() == "t"]
    for schema in schemas:
        journey.sql(database, f"""
            GRANT USAGE ON SCHEMA {schema} TO {READER};
            GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {READER}
        """)
    return uid, schemas


def export_postgres(journey, database, cwd, destination):
    uid, schemas = provision_postgres_reader(journey, database)
    profiles = []
    for schema in schemas:
        namespace, incarnation = journey.sql(
            database, f"SELECT namespace || ' ' || incarnation FROM {schema}.deployment").split()
        profile = Path(cwd) / f"{database}-{schema}-reader.json"
        profile.touch(mode=0o600)
        profile.write_text(json.dumps(dict(
            version=1, socket_dir=str(journey.socket), socket_owner_uid=uid, port=5432,
            database=database, reader_role=READER, namespace=namespace,
            deployment_incarnation=incarnation)), encoding="utf-8")
        profiles.append(profile)
    destination.mkdir(mode=0o700)
    return json.loads(journey.command("workspace export", [
        journey.flow, "catalog", "export-workspace-postgres", destination, *profiles], cwd=cwd))


# Run-local identities; a deployment differs per backend. Instants (`*_at`)
# and durations are dropped too.
DROPPED = {
    "deployment", "links", "summary", "commit", "from_commit", "to_commit", "attempt",
    "accepted_attempt", "outcome_digest", "read_cut", "backend", "watermarks", "duration_ms",
    "latest_materialization", "worker", "workers",
}


def scrub(value):
    if isinstance(value, dict):
        return {k: scrub(v) for k, v in sorted(value.items())
                if k not in DROPPED and not k.endswith("_at")}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value


def projection(directory):
    """Backend-neutral facts of a one-source export."""
    ex = Export(directory)
    [source] = ex.data["cut"]["sources"]
    counts = {k: v for k, v in source["counts"].items() if k != "workers"}
    runs = {}
    for run in ex.collection("runs"):
        [revision] = run["revisions"]
        budgets = run["plan_budgets"]
        if budgets is not None:
            require(budgets["revision"] == revision, f"{run['id']}: budgets of another revision")
            budgets = {k: v for k, v in budgets.items() if k != "revision"}
        tasks = {}
        for invocation in ex.related(run, "invocations"):
            require(invocation["revision"] == revision, "one revision per exported run")
            tasks[invocation["task"]] = {
                "status": invocation["status"],
                "epoch": invocation["epoch"],
                "input_route": invocation["input_route"],
                "predecessors": sorted(p["task"] for p in invocation["predecessors"]),
                "materializations": invocation["counts"]["materializations"],
                "inputs": sorted(
                    (edge["from"]["task"], edge["layer"], edge["confidence"],
                     json.dumps(edge["evidence"], sort_keys=True))
                    for edge in ex.related(invocation, "inputs")),
            }
        runs[run["id"]] = {
            "status": run["status"], "by_status": run["by_status"],
            "counts": {k: v for k, v in run["counts"].items() if k != "workers"},
            "plan_budgets": budgets, "tasks": tasks,
        }
    assets = {}
    for asset in ex.collection("assets"):
        materializations = sorted(
            (m["producer"]["task"], m["partition_key"], m["version"], m["metadata"]["bytes"])
            for m in ex.related(asset, "materializations"))
        checks = sorted(
            json.dumps(scrub({k: v for k, v in c.items() if k not in ("id", "materialization")}),
                       sort_keys=True)
            for c in ex.related(asset, "check_results"))
        assets[asset["id"]] = {
            "key": asset["key"], "partitioning": asset["partitioning"],
            "producer": asset["producer"]["id"], "checks": scrub(asset["checks"]),
            "materializations": materializations, "check_results": checks,
        }
    return {"input_route": source["input_route"], "counts": counts, "runs": runs,
            "assets": assets}
