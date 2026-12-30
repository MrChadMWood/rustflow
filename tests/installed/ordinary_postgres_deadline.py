"""Verify absolute task cutoffs on the installed dedicated PostgreSQL preview.

Plain plans run on the execution engine (stage 2): a passed cutoff settles a
task as a `deadline` failure at its next claim, a body is stopped before its
cutoff, and every report is passive and reproducible on reopen."""

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

from control_dag import PATH_SENTINEL, SOURCE_SENTINEL, install_import_probe, native_probe, with_import_probe
from local_preview import NO_VALUE, ROOT, require
from ordinary_cancel import check_ack
from ordinary_deadline import BLOCKED, LIVE_MS, PREAMBLE, ROOT_TASK, expired, report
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
    # It never returns by itself: the run ends only because the engine
    # stopped it, whenever a loaded host lets that stop land.
    while True:
        sleep(0.02)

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
            env=self.pg.flow_env(self.db), code=code, error=error,
        )

    def snapshot(self):
        return self.pg.snapshot(self.db)

    def history(self, db=None):
        return json.loads(self.pg.sql(db or self.db, """
            SELECT json_build_object(
                'invocations', (SELECT jsonb_object_agg(task, to_jsonb(i)) FROM flow_native_v2.invocation i),
                'attempts', (SELECT jsonb_object_agg(task, to_jsonb(a)) FROM flow_native_v2.attempt a),
                'receipts', (SELECT jsonb_object_agg(task, to_jsonb(c)) FROM flow_native_v2.acceptance c))
        """))


def check_past(pg, site_packages):
    case = Case(pg, "past", ROOT_TASK + INDEPENDENT)
    source = case.source.read_text()
    with native_probe(site_packages):
        # loss_policy with a cutoff is a declaration refusal, before any native call.
        invalid = source.replace("deadline_at_ms=1", 'deadline_at_ms=1, loss_policy="retry_safe"')
        case.source.write_text(with_import_probe(invalid), encoding="utf-8")
        assert not case.command("run", *case.arguments, code=2, error="deadline_at_ms")
    case.source.write_text(source, encoding="utf-8")
    assert pg.sql(case.db, "SELECT to_regnamespace('flow_native_v2') IS NULL").strip() == "t"
    # An artifact store is a value representation, not an execution route
    # (stage 3): the engine settles the passed cutoff with --artifact-root
    # exactly as without it, and the small value stays inline.
    cas = case.cwd / "cas"
    cas.mkdir(mode=0o700)
    stored = ["--artifact-root", cas]
    expect = {"independent": ("succeeded", False)}
    timed = {"work": expired()}
    first = report(case.command("run", *case.arguments, *stored, code=1), expect, timed=timed)
    assert not list(cas.rglob("sha256/*/*"))
    history = case.history()
    work = history["invocations"]["work"]
    assert work["epoch"] == 0 and work["state"] == "failed" and work["deadline_at_ms"] == 1
    assert history["invocations"]["independent"]["retry"] is not None
    assert set(history["attempts"]) == set(history["receipts"]) == {"independent"}
    before = case.snapshot()
    case.source.unlink()
    assert report(case.command("inspect", "--postgres"), expect, timed=timed) == first
    case.source.write_text(source.replace("deadline_at_ms=1", f"deadline_at_ms={2**63 - 1}"))
    assert not case.command("resume", *case.arguments, code=2, error="ENGINE_RESUME_MISMATCH")
    case.source.write_text(source, encoding="utf-8")
    for options in ((), stored):
        assert report(case.command("resume", *case.arguments, *options, code=1),
                      expect, timed=timed) == first
    assert case.snapshot() == before
    check_effects(case.cwd, {"independent": 1})


def check_live(pg):
    cutoff = now_ms() + LIVE_MS
    case = Case(pg, "live", LIVE.format(cutoff=cutoff) + INDEPENDENT)
    # The engine stops the overrunning body at its cutoff: a `deadline`
    # failure, and its dependent cannot run. The body never returns by
    # itself, so the run ending at all is that stop.
    with subprocess.Popen(
        [pg.flow, "run", *case.arguments], cwd=case.cwd, env=pg.flow_env(case.db),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as runner:
        try:
            wait_for((case.cwd / "overrun.effect").is_file, runner, "active overrun")
            assert case.history()["attempts"]["overrun"]["state"] == "running"
            # The older recovery verb runs `rflow restore status` on the engine
            # deployment: it reads the live deployment as active.
            status = json.loads(case.command("recovery-status", "--postgres"))
            assert status["route"] == "engine" and status["active"] is True, status
            stdout, _ = runner.communicate()
            assert runner.returncode == 1, runner.returncode
        finally:
            if runner.poll() is None:
                runner.kill()
    expected = {
        "a_timely": ("succeeded", False), "child": BLOCKED,
        "independent": ("succeeded", False),
    }
    timed = {"overrun": expired()}
    observed = report(stdout, expected, timed=timed)
    original = case.history()
    assert set(original["receipts"]) == {"a_timely", "independent", "overrun"}
    assert {task: row["status"] for task, row in original["receipts"].items()} == {
        "a_timely": "succeeded", "independent": "succeeded", "overrun": "failed",
    }
    overrun = original["attempts"]["overrun"]
    assert overrun["epoch"] == 1 and overrun["state"] == "failed"
    # No acceptance window outlives the cutoff: the lease the attempt held is
    # capped by it, so nothing it returned after the cutoff could be accepted.
    # The stop's outcome is named, not timed: the attempt ended as `deadline`.
    # When the stop lands is up to the host: under load the runner's deadline
    # report can be recorded after the cutoff, and it is still that outcome.
    assert overrun["lease_until_ms"] <= cutoff
    assert overrun["ended_at_ms"] is not None and overrun["failure_class"] == "deadline", overrun
    assert original["invocations"]["child"]["state"] == "upstream_failed"
    wait_until_eligible(cutoff, max_delay_ms=LIVE_MS)
    before = case.snapshot()
    assert report(case.command("inspect", "--postgres"), expected, timed=timed) == observed
    assert report(case.command("resume", *case.arguments, code=1), expected, timed=timed) == observed
    assert case.snapshot() == before and case.history() == original
    check_effects(case.cwd, {"a_timely": 1, "independent": 1, "overrun": 1})


# A settled run's cutoffs are recorded and never reached: the case is about a
# cancellation beside cutoffs that have not passed, not about when one passes,
# so they lie far enough ahead that no loaded host reaches them mid-run.
SETTLED_AHEAD_MS = 30 * 86_400_000


def check_settled_cancel(pg):
    cutoff = now_ms() + SETTLED_AHEAD_MS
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
    timed = {"work": expired()}
    with subprocess.Popen(
        [pg.flow, "run", *case.arguments], cwd=case.cwd, env=pg.flow_env(case.db),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as runner:
        try:
            wait_for((case.cwd / "timely.effect").is_file, runner, "timely prerequisite")
            assert now_ms() < cutoff
            check_ack(
                case.command("cancel", "cancelled", "--postgres"),
                "cancelled", "cancelled_before_dispatch",
            )
            (case.cwd / "timely.release").touch()
            stdout, stderr = runner.communicate()
            assert runner.returncode == 1 and not stderr, stderr
        finally:
            if runner.poll() is None:
                runner.kill()
                runner.communicate()
    observed = report(stdout, expected, timed=timed)
    retained = case.history()
    assert set(retained["attempts"]) == {"timely"}
    assert {t for t, row in retained["receipts"].items() if row["status"] == "succeeded"} == {"timely"}
    assert retained["invocations"]["timely"]["deadline_at_ms"] == cutoff
    assert retained["invocations"]["work"]["epoch"] == 0
    assert retained["invocations"]["work"]["deadline_at_ms"] == 1
    cancelled = retained["invocations"]["cancelled"]
    assert cancelled["epoch"] == 0 and cancelled["state"] == "cancelled"
    assert cancelled["deadline_at_ms"] == cutoff
    before_resume = case.snapshot()
    assert report(case.command("resume", *case.arguments, code=1), expected, timed=timed) == observed
    assert case.snapshot() == before_resume
    case.source.unlink()
    inspected = pg.command(
        "source-free cutoff inspect", [pg.flow, "inspect", "--postgres"],
        env=pg.flow_env(case.db),
    )
    assert report(inspected, expected, timed=timed) == observed
    assert case.history() == retained and case.snapshot() == before_resume
    check_effects(case.cwd, {"timely": 1})


def check_yaml(pg):
    case = Case(pg, "yaml_cutoff", "def work():\n    record('work')\n    return 42\n", """
schema_version: 1
dag_id: cutoff
producers:
  work:
    callable: tasks.work
    deadline_at_ms: 1
""".lstrip())
    report(case.command("run", *case.arguments, code=1), {}, timed={"work": expired()})
    before = case.snapshot()
    report(case.command("resume", *case.arguments, code=1), {}, timed={"work": expired()})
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
            check_settled_cancel(pg)
            check_yaml(pg)
    print(f"PASS installed PostgreSQL {version} absolute task cutoff: {wheel}")


if __name__ == "__main__":
    main()
