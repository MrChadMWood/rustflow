"""Stage settled PostgreSQL stock named JSON pairs and fanout as inactive copies."""

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from select import select
from time import monotonic, sleep

from ordinary_linked_json import stage_source
from ordinary_postgres_named_json import NamedCase
from ordinary_postgres_placed_json_recovery import identity, retained_rows
from ordinary_recovery import copy_postgres
from ordinary_rerun import check_effects
from postgres_preview import DSN, Journey


def recovery_args(case, verb, expected=None, *, cas=False):
    args = [case.journey.flow, f"recovery-{verb}", "--postgres"]
    if expected is not None:
        args.extend(("--expect-incarnation", expected))
    if cas:
        args.extend(("--artifact-root", case.cas))
    return args


def recover(case, verb, db, expected=None, *, cas=False, code=0):
    out = case.journey.command(
        f"recovery-{verb}", recovery_args(case, verb, expected, cas=cas),
        cwd=case.cwd, env=case.journey.flow_env(db), code=code,
    )
    if code:
        assert not out
        return None
    return json.loads(out)


def check_cut_change(case, target, original, task):
    pg = case.journey
    # As a fixture-only fault, change the outbox at the lock boundary after the
    # copy has proved its first snapshot and completed CAS verification.
    with subprocess.Popen(
        [*pg.docker, "exec", "-i", pg.name, "psql", "-h", "/run/rustflow",
         "-U", "postgres", "-d", target, "-XAt", "-v", "ON_ERROR_STOP=1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as blocker:
        blocker.stdin.write(
            "BEGIN;\nSELECT singleton FROM flow_native_v1.deployment FOR UPDATE \\g /dev/null\n"
            "\\echo locked\n"
        )
        blocker.stdin.flush()
        assert select([blocker.stdout], [], [], 5)[0]
        assert blocker.stdout.readline().strip() == "BEGIN"
        assert blocker.stdout.readline().strip() == "locked"
        with subprocess.Popen(
            recovery_args(case, "copy", original["incarnation"], cas=True),
            cwd=case.cwd, env=pg.flow_env(target), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as copy:
            try:
                deadline = monotonic() + 8
                while pg.sql(target, """
                    SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE datname = current_database() AND wait_event_type = 'Lock'
                    AND query LIKE '%FOR UPDATE%' AND pid <> pg_backend_pid())
                """).strip() != "t":
                    assert copy.poll() is None and monotonic() < deadline, "copy did not reach native lock"
                    sleep(0.02)
                blocker.stdin.write(f"""
                    UPDATE flow_native_v1.outcome_outbox SET pending = false WHERE commit_id =
                        (SELECT commit_id FROM flow_native_v1.acceptance WHERE task = '{task}');
                    COMMIT;
                    \\q
                """)
                blocker.stdin.flush()
                out, _ = copy.communicate(timeout=10)
                assert copy.returncode == 2 and not out, "copy published a changed cut"
            finally:
                if copy.poll() is None:
                    copy.kill()
                if blocker.poll() is None:
                    blocker.stdin.close()
        assert blocker.wait(timeout=10) == 0
    assert identity(pg, target) == original
    pg.sql(target, f"""
        UPDATE flow_native_v1.outcome_outbox SET pending = true WHERE commit_id =
            (SELECT commit_id FROM flow_native_v1.acceptance WHERE task = '{task}')
    """)


def check_unsettled(case, *, fanout=False):
    pg = case.journey
    before = case.report("run", *case.execution, "--max-attempts", "1", code=1)
    effects = {"producer": 1}
    if fanout:
        before = case.report("resume", *case.execution, "--max-attempts", "1", code=1)
        assert before["tasks"]["a_left"]["status"] == "succeeded"
        assert before["tasks"]["a_left"]["value"] == 17
        effects["a_left"] = 1
    assert before["tasks"]["consumer"] == {"status": "pending"}
    source = case.pg
    active = identity(pg, source)
    old = active["incarnation"]
    # A never-dispatched consumer is a recoverable cut (restored and activated
    # by ordinary_restore_activation.py), so the source can be fenced.
    assert recover(case, "deactivate", source, old) == {**active, "active": False}
    target = f"{source}_copy"
    pg.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(pg, source, target)
    # Negative fixture: a held consumer with no acceptance is not an
    # operator procedure and must refuse.
    pg.sql(target, """
        INSERT INTO flow_native_v1.attempt (id, run, revision, task, epoch, worker, deadline_ms, state)
          SELECT 'fixture-held', i.run, i.revision, i.task, 1, a.worker, a.deadline_ms, 'held'
          FROM flow_native_v1.invocation i CROSS JOIN flow_native_v1.attempt a
          WHERE i.task = 'consumer' AND a.task = 'producer';
        UPDATE flow_native_v1.invocation SET epoch = 1, state = 'held' WHERE task = 'consumer';
    """)
    held = pg.snapshot(target)
    recover(case, "copy", target, old, cas=True, code=2)
    recover(case, "validate", target, old, cas=True, code=2)
    assert pg.snapshot(target) == held
    check_effects(case.cwd, effects)


def check_copy(case, *, fanout=False):
    pg = case.journey
    source = case.pg
    target = f"{source}_copy"
    completed = case.report("run", *case.execution)
    values = {"consumer": 42, "a_left": 17} if fanout else {"consumer": 42}
    assert set(completed["tasks"]) == {"producer", *values}
    for name, value in values.items():
        assert completed["tasks"][name]["status"] == "succeeded"
        assert completed["tasks"][name]["value"] == value
    effects = {name: 1 for name in completed["tasks"]}
    tested_consumer = "a_left" if fanout else "consumer"
    active = recover(case, "status", source)
    old = active["incarnation"]
    recover(case, "copy", source, old, cas=True, code=2)
    inactive = {**active, "active": False}
    assert recover(case, "deactivate", source, old) == inactive
    pg.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(pg, source, target)
    original = retained_rows(pg, source)
    assert retained_rows(pg, target) == original
    # Stop access to the source database, independent of selecting the copy.
    pg.sql("postgres", f"ALTER DATABASE {source} ALLOW_CONNECTIONS false")
    assert recover(case, "status", target) == inactive
    check_cut_change(case, target, inactive, tested_consumer)

    recover(case, "copy", target, old, code=2)
    recover(case, "copy", target, "stale", cas=True, code=2)
    recover(case, "activate", target, "stale", cas=True, code=2)
    assert retained_rows(pg, target) == original
    for output in completed["tasks"]["producer"]["named_outputs"].values():
        ref = output["artifact"]
        blob = case.cas / ref["workspace_id"] / f"blob-{ref['blob_digest'].split(':')[1]}"
        offline = blob.with_suffix(".offline")
        blob.rename(offline)
        try:
            recover(case, "copy", target, old, cas=True, code=2)
            recover(case, "validate", target, old, cas=True, code=2)
            blob.mkdir()
            try:
                recover(case, "copy", target, old, cas=True, code=2)
                assert blob.is_dir()
            finally:
                blob.rmdir()
            exact = offline.read_bytes()
            corrupt = bytes([exact[0] ^ 1]) + exact[1:]
            blob.write_bytes(corrupt)
            blob.chmod(0o400)
            recover(case, "copy", target, old, cas=True, code=2)
            recover(case, "validate", target, old, cas=True, code=2)
            assert blob.read_bytes() == corrupt
            assert retained_rows(pg, target) == original
        finally:
            offline.replace(blob)

    # Missing outbox/receipt and crossed original fences refuse before rekey.
    pg.sql(target, f"""
        DELETE FROM flow_native_v1.outcome_outbox WHERE commit_id =
            (SELECT commit_id FROM flow_native_v1.acceptance WHERE task = '{tested_consumer}')
    """)
    recover(case, "copy", target, old, cas=True, code=2)
    pg.sql(target, f"""
        CREATE TABLE receipt_fixture AS SELECT * FROM flow_native_v1.acceptance
            WHERE task = '{tested_consumer}';
        DELETE FROM flow_native_v1.acceptance WHERE task = '{tested_consumer}';
    """)
    recover(case, "copy", target, old, cas=True, code=2)
    recover(case, "validate", target, old, cas=True, code=2)
    worker = pg.sql(target, f"""
        SELECT worker FROM flow_native_v1.attempt WHERE task = '{tested_consumer}'
    """).strip()
    pg.sql(target, f"""
        INSERT INTO flow_native_v1.acceptance SELECT * FROM receipt_fixture;
        DROP TABLE receipt_fixture;
        INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ('crossed');
        INSERT INTO flow_native_v1.worker (incarnation, deployment, logical_id)
            VALUES ('crossed-worker', 'crossed', 'fixture');
        UPDATE flow_native_v1.attempt SET worker = 'crossed-worker' WHERE task = '{tested_consumer}';
    """)
    recover(case, "copy", target, old, cas=True, code=2)
    recover(case, "status", target, code=2)
    pg.sql(target, f"""
        UPDATE flow_native_v1.attempt SET worker = '{worker}' WHERE task = '{tested_consumer}';
        DELETE FROM flow_native_v1.worker WHERE incarnation = 'crossed-worker';
        DELETE FROM flow_native_v1.deployment_incarnation WHERE id = 'crossed';
    """)
    if fanout:
        pin = pg.sql(target, """
            SELECT encode(ordinary_input_bindings, 'hex') FROM flow_native_v1.local_preview_v1
        """).strip()
        pg.sql(target, """
            ALTER TABLE flow_native_v1.local_preview_v1 DISABLE TRIGGER ordinary_inputs_immutable;
            UPDATE flow_native_v1.local_preview_v1 SET ordinary_input_bindings = convert_to(
                replace(convert_from(ordinary_input_bindings, 'UTF8'), '"slot":"left"', '"slot":"right"'),
                'UTF8');
            ALTER TABLE flow_native_v1.local_preview_v1 ENABLE TRIGGER ordinary_inputs_immutable;
        """)
        assert retained_rows(pg, target)["local_preview_v1"] != original["local_preview_v1"]
        recover(case, "copy", target, old, cas=True, code=2)
        recover(case, "validate", target, old, cas=True, code=2)
        pg.sql(target, f"""
            ALTER TABLE flow_native_v1.local_preview_v1 DISABLE TRIGGER ordinary_inputs_immutable;
            UPDATE flow_native_v1.local_preview_v1 SET ordinary_input_bindings = decode('{pin}', 'hex');
            ALTER TABLE flow_native_v1.local_preview_v1 ENABLE TRIGGER ordinary_inputs_immutable;
        """)
    assert retained_rows(pg, target) == original

    staged = recover(case, "copy", target, old, cas=True)
    fresh = staged["incarnation"]
    assert fresh != old and staged == {**inactive, "incarnation": fresh, "source_incarnation": old}
    final = {**inactive, "incarnation": fresh}
    after = retained_rows(pg, target)
    for table in ("deployment", "local_preview_v1"):
        assert after[table] == [{**original[table][0], "incarnation": fresh}]
    assert sorted(row["id"] for row in after["deployment_incarnation"]) == sorted([old, fresh])
    identities = {"deployment", "deployment_incarnation", "local_preview_v1"}
    assert all(after[key] == original[key] for key in original.keys() - identities)
    recover(case, "copy", target, old, cas=True, code=2)
    recover(case, "copy", target, fresh, cas=True, code=2)
    # The staged copy stays passive here; ordinary_restore_activation.py
    # covers its deliberate activation.
    recover(case, "activate", target, "stale", cas=True, code=2)
    recover(case, "validate", target, old, cas=True, code=2)
    assert recover(case, "validate", target, fresh, cas=True) == final
    assert not pg.command("inactive resume", [pg.flow, "resume", *case.execution],
                          cwd=case.cwd, env=pg.flow_env(target), code=2)
    check_effects(case.cwd, effects)

    case.source.unlink()
    case.manifest.unlink()
    case.cas.rename(case.cas.with_name("cas-offline"))
    reader = f"{source}_reader"
    pg.sql(target, f"""
        CREATE ROLE {reader} LOGIN;
        GRANT USAGE ON SCHEMA flow_native_v1 TO {reader};
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO {reader};
    """)
    env = pg.flow_env(target)
    env[DSN] = env[DSN].replace("user=postgres", f"user={reader}")
    for verb, report in (("inspect", completed), ("recovery-status", final)):
        out = pg.command(f"passive {verb}", [pg.flow, verb, "--postgres"], cwd=case.cwd, env=env)
        assert json.loads(out) == report
    out = pg.command(
        "SDK passive inspect",
        [pg.flow.with_name("python"), "-I", "-c",
         "import json; from flow_sdk.local import inspect; print(json.dumps(inspect(postgres=True)))"],
        cwd=case.cwd, env=env,
    )
    assert json.loads(out) == completed
    pg.sql(target, "INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ('extra')")
    recover(case, "status", target, code=2)
    assert not pg.command("ambiguous origin", [pg.flow, "inspect", "--postgres"],
                          cwd=case.cwd, env=env, code=2)
    pg.sql(target, "DELETE FROM flow_native_v1.deployment_incarnation WHERE id = 'extra'")
    assert retained_rows(pg, target) == after


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?")
    parser.add_argument("--source-native", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    if (args.wheel is None) == (args.source_native is None):
        parser.error("provide a wheel or a source-built executable")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("PostgreSQL fixture requires Docker and a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-named-recovery-") as scratch:
        journey = Journey(Path(scratch), docker)
        if args.wheel:
            journey.install(args.wheel.resolve(strict=True))
        else:
            stage_source(journey.root, args.source_native.resolve(strict=True), journey.env)
        with journey.server(args.image):
            check_unsettled(NamedCase(journey, "named_unsettled"))
            check_unsettled(NamedCase(journey, "fanout_unsettled", fanout=True), fanout=True)
            check_copy(NamedCase(journey, "named_settled", yaml=True))
            check_copy(NamedCase(journey, "fanout_settled", fanout=True), fanout=True)
    print("PASS passive PostgreSQL stock named JSON copy under a fresh inactive identity")


if __name__ == "__main__":
    main()
