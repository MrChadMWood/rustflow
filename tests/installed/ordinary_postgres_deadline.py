"""Verify absolute task cutoffs on the installed dedicated PostgreSQL preview."""

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

from control_dag import PATH_SENTINEL, SOURCE_SENTINEL, install_import_probe, native_probe, with_import_probe
from local_preview import NO_VALUE, ROOT, require
from ordinary_cancel import check_ack
from ordinary_deadline import BLOCKED, HELD, LIVE_MS, PREAMBLE, ROOT_TASK, expired, report
from ordinary_recovery import copy_postgres
from ordinary_renewal import wait_for
from ordinary_rerun import check_effects
from ordinary_retry import now_ms, wait_until_eligible
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

INDEPENDENT = """
@task(retry={"delay_ms": 1000})
def independent():
    record("independent")
    return False
"""

LIVE = """
@task(deadline_at_ms={cutoff})
def a_timely():
    record("a_timely")
    return False

@task(inputs={{"value":"a_timely"}}, deadline_at_ms={cutoff})
def overrun(value):
    assert value is False
    record("overrun")
    while time_ns() // 1_000_000 <= {cutoff} + 100:
        sleep(0.02)
    return 99

@task(after=["overrun"])
def child():
    record("child")
"""


class Case:
    def __init__(self, pg, db, body, manifest=None):
        pg.sql("postgres", f"CREATE DATABASE {db}")
        self.pg, self.db = pg, db
        self.cwd = pg.root / db
        self.cwd.mkdir()
        self.source = self.cwd / "tasks.py"
        preamble = PREAMBLE if manifest is None else PREAMBLE.replace("import RetryTask, task", "import RetryTask")
        self.source.write_text(preamble + body, encoding="utf-8")
        self.arguments = [self.source, "--postgres"]
        if manifest is not None:
            yaml = self.cwd / "dag.yaml"
            yaml.write_text(manifest, encoding="utf-8")
            self.arguments.extend(("--yaml", yaml))

    def command(self, verb, *args, code=0, error=None):
        return self.pg.command(
            f"{self.db}: {verb}", [self.pg.flow, verb, *args], cwd=self.cwd,
            env=self.pg.flow_env(self.db), code=code, error=error, timeout=30,
        )

    def snapshot(self):
        return self.pg.snapshot(self.db)

    def history(self, db=None):
        return json.loads(self.pg.sql(db or self.db, """
            SELECT json_build_object(
                'invocations', (SELECT jsonb_object_agg(task, to_jsonb(i)) FROM flow_native_v1.invocation i),
                'attempts', (SELECT jsonb_object_agg(task, to_jsonb(a)) FROM flow_native_v1.attempt a),
                'receipts', (SELECT jsonb_object_agg(task, to_jsonb(c)) FROM flow_native_v1.acceptance c))
        """))


def check_past(pg, site_packages):
    case = Case(pg, "past", ROOT_TASK + INDEPENDENT)
    source = case.source.read_text()
    with native_probe(site_packages):
        # loss_policy with a cutoff is a declaration refusal, before any native call.
        invalid = source.replace("deadline_at_ms=1", 'deadline_at_ms=1, loss_policy="retry_safe"')
        case.source.write_text(with_import_probe(invalid), encoding="utf-8")
        assert not case.command("run", *case.arguments, code=2, error="deadline_at_ms")
    # Route refusals are native admission-table rows checked before launch.
    invalid = source.replace("deadline_at_ms=1", 'deadline_at_ms=1, retry={"delay_ms": 1}')
    case.source.write_text(with_import_probe(invalid), encoding="utf-8")
    assert not case.command("run", *case.arguments, code=2, error="POSTGRES_DEADLINE_WITH_RETRY")
    case.source.write_text(with_import_probe(source), encoding="utf-8")
    cas = case.cwd / "cas"
    cas.mkdir(mode=0o700)
    assert not case.command("run", *case.arguments, "--artifact-root", cas,
                            code=2, error="DEADLINE_REQUEST_SCOPE")
    case.source.write_text(source, encoding="utf-8")
    assert pg.sql(case.db, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip() == "t"
    expect = {"independent": ("succeeded", False)}
    timed = {"work": expired(1)}
    first = report(case.command("run", *case.arguments, code=1), expect, timed=timed)
    history = case.history()
    work = history["invocations"]["work"]
    assert work["epoch"] == 0 and work["state"] == "ready" and work["deadline_at_ms"] == 1
    assert history["invocations"]["independent"]["ordinary_retry_delay_ms"] == 1000
    assert set(history["attempts"]) == set(history["receipts"]) == {"independent"}
    before = case.snapshot()
    case.source.unlink()
    assert report(case.command("inspect", "--postgres"), expect, timed=timed) == first
    case.source.write_text(source.replace("deadline_at_ms=1", f"deadline_at_ms={2**63 - 1}"))
    assert not case.command("resume", *case.arguments, code=2, error="does not match")
    case.source.write_text(source, encoding="utf-8")
    assert report(case.command("resume", *case.arguments, code=1), expect, timed=timed) == first
    assert case.snapshot() == before
    check_effects(case.cwd, {"independent": 1})


def check_live(pg):
    cutoff = now_ms() + LIVE_MS
    case = Case(pg, "live", LIVE.format(cutoff=cutoff) + INDEPENDENT)
    # One owner accepts the independent task before starting the overrun.
    # Loss of the exchange may return 2; inspect is the durable authority.
    with subprocess.Popen(
        [pg.flow, "run", *case.arguments], cwd=case.cwd, env=pg.flow_env(case.db),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as runner:
        try:
            wait_for((case.cwd / "overrun.effect").is_file, runner, "active overrun", 8)
            authority = recovery_identity(pg, case.db)
            assert authority["active"] and case.history()["attempts"]["overrun"]["state"] == "active"
            assert not case.command("recovery-status", "--postgres", code=2)
            recover(pg, case.db, "deactivate", authority["incarnation"], code=2)
            assert recovery_identity(pg, case.db) == authority
            runner.communicate(timeout=25)
            assert runner.returncode in (1, 2), runner.returncode
        finally:
            if runner.poll() is None:
                runner.kill()
    wait_until_eligible(cutoff, max_delay_ms=LIVE_MS)
    expected = {
        "a_timely": ("succeeded", False), "child": BLOCKED,
        "independent": ("succeeded", False), "overrun": HELD,
    }
    observed = report(case.command("inspect", "--postgres"), expected)
    original = case.history()
    assert set(original["receipts"]) == {"a_timely", "independent"}
    accepted = original["receipts"]["a_timely"]
    assert 0 < accepted["cutoff_accepted_at_ms"] < cutoff
    overrun = original["attempts"]["overrun"]
    assert overrun["epoch"] == 1 and overrun["deadline_ms"] == cutoff
    assert report(case.command("resume", *case.arguments, code=1), expected) == observed
    settled = case.history()
    assert settled["attempts"]["overrun"] == {**overrun, "state": "held"}
    assert settled["invocations"]["overrun"] == {
        **original["invocations"]["overrun"], "state": "held",
    }
    assert settled["receipts"] == original["receipts"]
    assert {k: v for k, v in settled["attempts"].items() if k != "overrun"} == {
        k: v for k, v in original["attempts"].items() if k != "overrun"
    }
    before = case.snapshot()
    assert report(case.command("resume", *case.arguments, code=1), expected) == observed
    assert case.snapshot() == before
    check_effects(case.cwd, {"a_timely": 1, "independent": 1, "overrun": 1})
    recover(pg, case.db, "deactivate", authority["incarnation"], code=2)
    assert case.snapshot() == before
    target = "inactive_held_cutoff"
    pg.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(pg, case.db, target)
    pg.sql(target, "UPDATE flow_native_v1.deployment SET active = false")
    before = pg.snapshot(target)
    for operation in ("validate", "activate"):
        recover(pg, target, operation, authority["incarnation"], code=2)
    assert pg.snapshot(target) == before


def recovery_identity(pg, db):
    return json.loads(pg.sql(db, """
        SELECT json_build_object('version', 1, 'namespace', namespace,
            'incarnation', incarnation, 'active', active) FROM flow_native_v1.deployment
    """))


def recover(pg, db, operation, expected, *, code=0):
    out = pg.command(
        f"{db}: recovery-{operation}",
        [pg.flow, f"recovery-{operation}", "--postgres", "--expect-incarnation", expected],
        env=pg.flow_env(db), code=code,
    )
    if code:
        assert not out
        return None
    return json.loads(out)


def check_settled_recovery(pg):
    cutoff = now_ms() + LIVE_MS
    body = ROOT_TASK + f"""
@task(deadline_at_ms={cutoff})
def timely():
    record("timely")
    while not Path("timely.release").is_file():
        assert time_ns() // 1_000_000 < {cutoff}
        sleep(0.02)
    return False

@task(after=["timely"], deadline_at_ms={cutoff})
def cancelled():
    record("cancelled")
"""
    case = Case(pg, "settled_cutoff", body)
    expected = {"timely": ("succeeded", False), "cancelled": ("cancelled", NO_VALUE)}
    timed = {"work": expired(1)}
    with subprocess.Popen(
        [pg.flow, "run", *case.arguments], cwd=case.cwd, env=pg.flow_env(case.db),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as runner:
        try:
            wait_for((case.cwd / "timely.effect").is_file, runner, "timely prerequisite", 8)
            assert now_ms() < cutoff
            check_ack(
                case.command("cancel", "cancelled", "--postgres"),
                "cancelled", "cancelled_before_dispatch",
            )
            (case.cwd / "timely.release").touch()
            stdout, stderr = runner.communicate(timeout=15)
            assert runner.returncode == 1 and not stderr, stderr
        finally:
            if runner.poll() is None:
                runner.kill()
                runner.communicate(timeout=5)
    observed = report(stdout, expected, timed=timed)
    retained = case.history()
    assert set(retained["attempts"]) == set(retained["receipts"]) == {"timely"}
    assert retained["invocations"]["timely"]["deadline_at_ms"] == cutoff
    assert retained["invocations"]["work"]["epoch"] == 0
    assert retained["invocations"]["work"]["deadline_at_ms"] == 1
    cancelled = retained["invocations"]["cancelled"]
    assert cancelled["epoch"] == 0 and cancelled["state"] == "cancelled"
    assert cancelled["deadline_at_ms"] == cutoff
    assert 0 < retained["receipts"]["timely"]["cutoff_accepted_at_ms"] < cutoff
    before_resume = case.snapshot()
    assert report(case.command("resume", *case.arguments, code=1), expected, timed=timed) == observed
    assert case.snapshot() == before_resume
    original = recovery_identity(pg, case.db)
    old = original["incarnation"]
    inactive = {**original, "active": False}
    assert json.loads(case.command("recovery-status", "--postgres")) == original
    recover(pg, case.db, "validate", old, code=2)
    assert recover(pg, case.db, "deactivate", old) == inactive
    assert case.history() == retained
    source_snapshot = case.snapshot()
    assert recover(pg, case.db, "deactivate", old) == inactive
    assert case.snapshot() == source_snapshot

    target = "loaded_cutoff"
    pg.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(pg, case.db, target)
    case.source.unlink()
    before = pg.snapshot(target)
    env = pg.flow_env(target)
    status = [pg.flow, "recovery-status", "--postgres"]
    assert json.loads(pg.command("inactive cutoff status", status, env=env)) == inactive
    assert recover(pg, target, "validate", old) == inactive
    recover(pg, target, "validate", "wrong-incarnation", code=2)
    recover(pg, target, "activate", old, code=2)
    inspected = pg.command("offline cutoff inspect", [pg.flow, "inspect", "--postgres"], env=env)
    assert report(inspected, expected, timed=timed) == observed
    assert case.history(target) == retained
    assert pg.snapshot(target) == before and case.snapshot() == source_snapshot
    check_effects(case.cwd, {"timely": 1})
    check_damaged_copies(pg, target, old)


def check_damaged_copies(pg, source, authority):
    invocation = "flow_native_v1.invocation"
    acceptance = "flow_native_v1.acceptance"
    changes = {
        "missing_receipt": f"DELETE FROM flow_native_v1.outcome_outbox; DELETE FROM {acceptance}",
        "missing_cutoff_sample": f"UPDATE {acceptance} SET cutoff_accepted_at_ms = NULL",
        "late_cutoff_sample": f"""
            UPDATE {acceptance} SET cutoff_accepted_at_ms =
                (SELECT deadline_ms FROM flow_native_v1.attempt WHERE task = 'timely')
        """,
        "crossed_worker": """
            INSERT INTO flow_native_v1.deployment_incarnation VALUES ('other-incarnation');
            UPDATE flow_native_v1.worker SET deployment = 'other-incarnation'
        """,
        "corrupt_scalar_bundle": f"UPDATE {acceptance} SET bundle = decode('00', 'hex')",
        "queued_cutoff_task": f"""
            ALTER TABLE {invocation} DISABLE TRIGGER protect_absolute_cutoff;
            UPDATE {invocation} SET deadline_at_ms = 9223372036854775807 WHERE task = 'work';
            ALTER TABLE {invocation} ENABLE TRIGGER protect_absolute_cutoff
        """,
        "substituted_cutoff_guard": """
            CREATE OR REPLACE FUNCTION flow_native_v1.protect_absolute_cutoff() RETURNS trigger
            LANGUAGE plpgsql SET search_path TO pg_catalog AS $$ BEGIN RETURN NEW; END; $$
        """,
    }
    for db, change in changes.items():
        pg.sql("postgres", f"CREATE DATABASE {db}")
        copy_postgres(pg, source, db)
        pg.sql(db, change)
        before = pg.snapshot(db)
        recover(pg, db, "validate", authority, code=2)
        assert pg.snapshot(db) == before


def check_yaml(pg):
    case = Case(pg, "yaml_cutoff", "def work():\n    record('work')\n    return 42\n", """
schema_version: 1
dag_id: cutoff
producers:
  work:
    callable: tasks.work
    deadline_at_ms: 1
""".lstrip())
    report(case.command("run", *case.arguments, code=1), {}, timed={"work": expired(1)})
    before = case.snapshot()
    report(case.command("resume", *case.arguments, code=1), {}, timed={"work": expired(1)})
    assert case.snapshot() == before and not (case.cwd / "work.effect").exists()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a compatible external wheel and cached Docker image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-deadline-") as directory:
        pg = Journey(Path(directory), Path(docker))
        pg.install(wheel)
        pg.sentinels += (SOURCE_SENTINEL, PATH_SENTINEL)
        site_packages = install_import_probe(pg)
        with pg.server(args.image) as version:
            check_past(pg, site_packages)
            check_live(pg)
            check_settled_recovery(pg)
            check_yaml(pg)
    print(f"PASS installed PostgreSQL {version} absolute task cutoff: {wheel}")


if __name__ == "__main__":
    main()
