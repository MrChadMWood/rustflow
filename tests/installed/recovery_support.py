"""Read-only oracles and fixture edits shared by the installed recovery journeys."""

from contextlib import closing
import json
import sqlite3
from time import sleep

from local_preview import require
from ordinary_retry import now_ms

def mutate_copy(source, target, sql, *, trigger=None):
    with (
        closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as reader,
        closing(sqlite3.connect(target)) as copy,
    ):
        reader.backup(copy)
        copy.execute("PRAGMA journal_mode=WAL")
        with copy:
            if trigger:
                (ddl,) = copy.execute("SELECT sql FROM sqlite_schema WHERE name=?", (trigger,)).fetchone()
                copy.execute(f"DROP TRIGGER {trigger}")
            require(copy.execute(sql).rowcount == 1, "fixture did not cross exactly one record")
            if trigger:
                copy.execute(ddl)


def read_cut(journey, db, postgres):
    # Read only. Keep exact receipts and admitted worker identities, but omit
    # live lease clocks, which may be renewed while observing an active worker.
    if postgres:
        return json.loads(journey.sql(db, """
            SELECT json_build_object(
                'head', (SELECT revision FROM flow_native_v1.placement_head WHERE singleton),
                'states', (SELECT json_object_agg(task, json_build_array(state, epoch))
                    FROM flow_native_v1.invocation),
                'attempts', (SELECT json_object_agg(a.task, json_build_array(
                    a.state, a.epoch, a.id, a.worker, w.logical_id, a.placement_revision))
                    FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation=a.worker
                    WHERE a.epoch=1),
                'count', (SELECT count(*) FROM flow_native_v1.attempt),
                'retry', (SELECT json_agg(json_build_array(task, epoch, retry_recorded_ms, retry_eligible_ms)
                    ORDER BY task, epoch) FROM flow_native_v1.attempt WHERE retry_recorded_ms IS NOT NULL),
                'receipts', (SELECT json_object_agg(task, to_jsonb(r)) FROM flow_native_v1.acceptance r))
        """))
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.execute("BEGIN")
        return {
            "head": conn.execute("SELECT max(revision) FROM placement_policy").fetchone()[0],
            "states": {task: [state, epoch] for task, state, epoch in
                       conn.execute("SELECT task,state,epoch FROM invocation")},
            "attempts": {task: list(row) for task, *row in conn.execute("""
                SELECT a.task,a.state,a.epoch,a.id,a.worker,w.logical_id,a.placement_revision
                FROM attempt a JOIN worker w ON w.incarnation=a.worker WHERE a.epoch=1
            """)},
            "count": conn.execute("SELECT count(*) FROM attempt").fetchone()[0],
            "retry": [list(row) for row in conn.execute("""
                SELECT task,epoch,failed_at_ms,eligible_at_ms FROM preview_retry_failure ORDER BY task,epoch
            """)],
            "receipts": {row[0]: row[1:] for row in conn.execute("SELECT task,* FROM accepted")},
        }


SDK_VALIDATE = """\
import json
import sys
from flow_sdk.local import recovery_validate

print(json.dumps(recovery_validate(sys.argv[1], postgres=True, artifact_root=sys.argv[2])))
"""


def identity(journey, db):
    return json.loads(journey.sql(db, """
        SELECT json_build_object('version',1,'namespace',namespace,
                                 'incarnation',incarnation,'active',active)
        FROM flow_native_v1.deployment
    """))


def retained_rows(journey, db):
    # A dump/load can normalize how PostgreSQL prints equivalent CHECK
    # expressions. Compare exact retained rows and let validation check DDL.
    tables = (
        "deployment", "deployment_incarnation", "local_preview_v1", "preview_object_plan",
        "placement_head", "placement_policy", "worker", "invocation", "attempt",
        "acceptance", "outcome_outbox",
    )
    fields = ", ".join(
        f"'{name}', (SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)) FROM flow_native_v1.{name} t)"
        for name in tables
    )
    return json.loads(journey.sql(db, f"SELECT jsonb_build_object({fields})"))


def wait_past(at):
    remaining = at - now_ms()
    require(remaining <= 36000, "unexpected native lease range")
    sleep((max(0, remaining) + 125) / 1000)
