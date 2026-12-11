"""Verify installed placed JSON ancestry across a compatible worker replacement."""

import argparse
import hashlib
import json
import shutil
import sqlite3
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep

from ordinary_recovery import copy_postgres
from ordinary_resume import wait_for
from ordinary_retry import wait_until_eligible
from postgres_preview import DSN, Journey
from preview_matrix import POSTGRES_IMAGE


SOURCE = """\
from pathlib import Path
from flow_sdk.local import task

@task(output_codec="json")
def raw():
    return {"quantity": 20}

@task(after=["raw"])
def gate():
    from time import monotonic, sleep
    Path("started").write_text("once\\n", encoding="utf-8")
    deadline = monotonic() + 30
    while not Path("release").exists():
        assert monotonic() < deadline
        sleep(0.01)

@task(output_codec="json", inputs={"record": "raw"}, after=["gate"])
def clean(record):
    return {"quantity": record["quantity"] * 2}

@task(inputs={"record": "clean"})
def totals(record):
    return record["quantity"] + 2
"""

UNAVAILABLE = "ORDINARY_ANCESTRY_UNAVAILABLE"
DATABASE = "placed_ancestry"


def check_ancestry(journey, *, postgres, retry=False):
    work = journey.root / "project"
    work.mkdir(mode=0o700)
    source, profile, cas, db = (work / name for name in ("dag.py", "placement.json", "cas", "native.sqlite"))
    code = SOURCE
    if retry:
        code = code.replace("import task", "import RetryTask, task")
        code = code.replace('after=["gate"])', 'after=["gate"], retry={"delay_ms": 500})')
        code = code.replace('    return {"quantity": record', '''
    marker = Path("classified")
    if not marker.exists():
        marker.touch()
        raise RetryTask()
    return {"quantity": record''')
    source.write_text(code, encoding="utf-8")
    cas.mkdir(mode=0o700)
    target = ["--postgres"] if postgres else ["--db", db]
    env = journey.flow_env(DATABASE) if postgres else journey.env
    read_env = dict(env)

    def call(*args, error=None, env=env):
        stdout = journey.command(str(args[:2]), [journey.flow, *args], cwd=work, env=env,
                                 code=0 if error is None else 2, error=error, timeout=20)
        if error is not None:
            assert not stdout
            return None
        return json.loads(stdout)

    def place(producer, consumer, *, expected=None):
        policy = {
            "groups": {"produce": {"tasks": ["raw", "gate"]},
                       "consume": {"tasks": ["clean", "totals"]}},
            "group_routes": {"produce": [producer], "consume": [consumer]},
            "requires": {"raw": ["encode"], "gate": ["encode"],
                         "clean": ["decode"], "totals": ["decode"]},
            "profiles": {producer: {"capabilities": ["encode"]},
                         consumer: {"capabilities": ["decode"]}},
        }
        if expected is not None:
            policy["expected_revision"] = expected
        profile.write_text(json.dumps(policy), encoding="utf-8")

    def facts():
        if postgres:
            return json.loads(journey.sql(DATABASE, """
                SELECT json_agg(json_build_array(c.task, a.id, c.commit_id, c.outcome,
                           c.revision, w.deployment, a.epoch, a.placement_revision, w.logical_id))
                FROM flow_native_v1.acceptance c
                JOIN flow_native_v1.attempt a ON (a.run, a.revision, a.task, a.id)
                                              = (c.run, c.revision, c.task, c.attempt)
                JOIN flow_native_v1.worker w ON w.incarnation = a.worker
            """))
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
            return reader.execute("""
                SELECT c.task, a.id, c.commit_id, c.digest, c.revision, w.deployment,
                       a.epoch, a.placement_revision, w.logical_id
                FROM accepted c JOIN attempt a USING (run, revision, task, epoch)
                JOIN worker w ON w.incarnation = a.worker
            """).fetchall()

    place("writer", "reader")
    args = [source, *target, "--artifact-root", cas, "--placement", profile]
    release = work / "release"
    with subprocess.Popen([journey.flow, "run", *args], cwd=work, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as original:
        try:
            wait_for(work / "started", original)
            [raw] = facts()
            assert raw[0] == "raw" and tuple(raw[6:]) == (1, 1, "writer"), raw
            place("next_writer", "next_reader", expected=1)
            with subprocess.Popen([journey.flow, "resume", *args], cwd=work, env=env,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE) as replacement:
                try:
                    deadline = monotonic() + 8
                    while call("inspect", *target)["placement_revision"] != 2:
                        assert replacement.poll() is None and monotonic() < deadline
                        sleep(0.02)
                    assert facts() == [raw], "replacement changed the producer receipt"
                finally:
                    release.touch()
                stdout, stderr = replacement.communicate(timeout=20)
                assert replacement.returncode in ((0, 1) if retry else (0,)) and not stderr, (stdout, stderr)
                if not retry:
                    assert json.loads(stdout)["tasks"]["totals"]["value"] == 42
        finally:
            release.touch()
        _, stderr = original.communicate(timeout=20)
        assert original.returncode in (0, 1) and not stderr, stderr

    failed_attempt = None
    accepted_policy = 2
    if retry:
        status = call("inspect", *target)["tasks"]["clean"]
        assert status["status"] == "retry_waiting", status
        if postgres:
            failed_attempt = journey.sql(DATABASE, """
                SELECT id FROM flow_native_v1.attempt
                WHERE task = 'clean' AND epoch = 1 AND placement_revision = 2
                  AND state = 'retry_scheduled'
            """).strip()
        else:
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
                [failed_attempt] = reader.execute("""
                    SELECT id FROM attempt WHERE task = 'clean' AND epoch = 1
                        AND placement_revision = 2 AND state = 'retry_failed'
                """).fetchone()
        assert failed_attempt
        wait_until_eligible(status["eligible_at_ms"], max_delay_ms=500)
        place("retry_writer", "retry_reader", expected=2)
        assert call("resume", *args)["tasks"]["totals"]["value"] == 42
        accepted_policy = 3
        # Inspect against a head that no longer includes either retry worker.
        place("last_writer", "last_reader", expected=3)
        assert call("resume", *args)["placement_revision"] == 4

    receipts = {row[0]: row[1:] for row in facts()}
    assert receipts["raw"] == raw[1:]
    reader_slot = "retry_reader" if retry else "next_reader"
    assert tuple(receipts["clean"][-3:]) == (2 if retry else 1, accepted_policy, reader_slot)
    assert tuple(receipts["totals"][-3:]) == (1, accepted_policy, reader_slot)
    assert tuple(receipts["gate"][-3:]) == (1, 1, "writer")
    attempt = receipts["totals"][0]

    for path in (source, profile, cas):
        path.rename(path.with_name(path.name + "-offline"))
    if postgres:
        journey.sql(DATABASE, """
            CREATE ROLE placed_ancestry_reader LOGIN;
            GRANT USAGE ON SCHEMA flow_native_v1 TO placed_ancestry_reader;
            GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO placed_ancestry_reader
        """)
        read_env[DSN] = read_env[DSN].replace("user=postgres", "user=placed_ancestry_reader")

    def snapshot():
        if postgres:
            return journey.snapshot(DATABASE)
        return {path.name: hashlib.sha256(path.read_bytes()).digest()
                for path in (db, db.with_name(db.name + "-wal")) if path.exists()}

    before = snapshot()
    read = ("catalog", "ordinary-upstream")
    read_target = ["--postgres"] if postgres else [db]
    graph = call(*read, *read_target, "totals", attempt, env=read_env)
    root = graph["ancestry"]
    assert graph["scope"] == "ORDINARY_ACCEPTED_TASK_DATA" and root["root"]["run"] == "local-preview-v1"
    assert root["root"]["task"] == "totals"
    assert [(e["consumer"], e["input"], e["upstream"]) for e in root["edges"]] == [
        ("totals", "record", "clean"), ("clean", "record", "raw"),
    ]
    assert [node["task"] for node in root["nodes"]] == ["totals", "clean", "raw"]
    for node in root["nodes"]:
        name = node["task"]
        receipt, commit, outcome, revision, deployment, *_ = receipts[name]
        assert node == {"task": name, "attempt": receipt, "commit": commit, "outcome": outcome,
                        "control_only": ["gate"] if name == "clean" else []}
        assert root["root"]["revision"] == revision and root["deployment"]["incarnation"] == deployment
    call(*read, *read_target, "totals", receipts["clean"][0], env=read_env, error=UNAVAILABLE)
    call(*read, *read_target, "totals", "missing-attempt", env=read_env, error=UNAVAILABLE)
    if retry:
        call(*read, *read_target, "clean", failed_attempt, env=read_env, error=UNAVAILABLE)
        clean = call(*read, *read_target, "clean", receipts["clean"][0], env=read_env)["ancestry"]
        assert clean["nodes"] == root["nodes"][1:] and clean["edges"] == root["edges"][1:]
    assert call(*read, *read_target, "totals", attempt, env=read_env) == graph
    assert snapshot() == before

    if postgres:
        attempt_table = "flow_native_v1.attempt"
        marker = "flow_native_v1.local_preview_v1"
        missing = f"""ALTER TABLE {marker} DISABLE TRIGGER ordinary_inputs_immutable;
                       UPDATE {marker} SET ordinary_inputs_sealed=false, ordinary_input_bindings=NULL;
                       ALTER TABLE {marker} ENABLE TRIGGER ordinary_inputs_immutable"""
    else:
        attempt_table = "attempt"
        missing = """DROP TRIGGER ordinary_input_bindings_immutable;
                     UPDATE deployment SET ordinary_inputs_sealed=0, ordinary_input_bindings=NULL;"""
    copies = {
        "crossed_policy": f"UPDATE {attempt_table} SET placement_revision=2 WHERE task='raw'",
        "missing_seal": missing,
    }
    if retry:
        audit = ("UPDATE flow_native_v1.attempt SET retry_eligible_ms=retry_eligible_ms+1 "
                 "WHERE task='clean' AND epoch=1" if postgres else
                 "UPDATE preview_retry_failure SET eligible_at_ms=eligible_at_ms+1 WHERE task='clean'")
        wrong_object_pin = f"UPDATE preview_object_plan SET digest='sha256:{'0' * 64}'"
        if postgres:
            plan = "flow_native_v1.preview_object_plan"
            wrong_object_pin = (f"ALTER TABLE {plan} DISABLE TRIGGER protect_object_plan;"
                                f"{wrong_object_pin.replace('preview_object_plan', plan)};"
                                f"ALTER TABLE {plan} ENABLE TRIGGER protect_object_plan")
        else:
            wrong_object_pin = f"DROP TRIGGER preview_object_plan_no_update; {wrong_object_pin};"
        copies.update(
            crossed_retry_policy=f"UPDATE {attempt_table} SET placement_revision=3 WHERE task='clean' AND epoch=1",
            crossed_accepted_policy=f"UPDATE {attempt_table} SET placement_revision=4 WHERE task='clean' AND epoch=2",
            wrong_retry_timing=audit,
            wrong_object_pin=wrong_object_pin,
        )
    for name, sql in copies.items():
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {name}")
            copy_postgres(journey, DATABASE, name)
            journey.sql(name, sql)
            call(*read, *read_target, "totals", attempt, env=journey.flow_env(name), error=UNAVAILABLE)
        else:
            copy = work / f"{name}.sqlite"
            with (closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader,
                  closing(sqlite3.connect(copy)) as damaged):
                reader.backup(damaged)
                if name in ("missing_seal", "wrong_object_pin"):
                    trigger = ("ordinary_input_bindings_immutable" if name == "missing_seal"
                               else "preview_object_plan_no_update")
                    [ddl] = damaged.execute(
                        "SELECT sql FROM sqlite_schema WHERE name=?", (trigger,)
                    ).fetchone()
                    sql += ddl
                damaged.executescript(sql)
            copy.chmod(0o600)
            call(*read, copy, "totals", attempt, error=UNAVAILABLE)
    return root


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--retry", action="store_true")
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-placed-upstream-") as scratch:
        journey = Journey(Path(scratch), Path(shutil.which("docker") or "docker"))
        journey.install(wheel)
        if args.postgres:
            with journey.server(args.image) as version:
                journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
                check_ancestry(journey, postgres=True, retry=args.retry)
            print(f"PostgreSQL {version}: placed JSON offline DATA ancestry and refusals passed")
        else:
            check_ancestry(journey, postgres=False, retry=args.retry)
            print("SQLite: placed JSON offline DATA ancestry and refusals passed")
