"""Verify and time explicit first-run admission on a stock PostgreSQL 16.4 wheel.

The pinned first launch also runs a classified retry, and refuses a graph with
all_done joins or cutoffs (which it cannot pin) before any state.
"""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from contextlib import redirect_stdout
from pathlib import Path
from time import monotonic_ns

from postgres_preview import ROOT, Journey, require

sys.path.insert(0, str(ROOT / "tools"))
from ordinary_object_workload import (  # noqa: E402
    PROBE, TRACE_DIR, file_sha, verify_install, verify_report,
)
from ordinary_postgres_microbatch import fixture_settings, new_database  # noqa: E402
from ordinary_scalar_measurement import (  # noqa: E402
    IMAGE, IMAGE_ID, engine_evidence, fixed_workload, postgres_evidence,
)

FIRST_RUN_REFUSAL = "preprovisioned PostgreSQL admission not confirmed"


def make_case(journey, label, source):
    cwd = journey.root / label
    cwd.mkdir()
    (cwd / "dag.py").write_bytes(source)
    (cwd / TRACE_DIR).mkdir(mode=0o700)
    (cwd / "cas").mkdir(mode=0o700)
    return cwd


def provision(journey, db, cwd):
    return json.loads(journey.command(
        "provision", [journey.flow, "provision-postgres", "--artifact-root", cwd / "cas"],
        cwd=cwd, env=journey.flow_env(db),
    ))


def run_args(journey, cwd, operation="run", incarnation=None, cas=None):
    args = [journey.flow, operation, cwd / "dag.py", "--postgres", "--artifact-root", cas or cwd / "cas"]
    if incarnation is not None:
        args.extend(("--expect-incarnation", incarnation))
    return args


def evidence(journey, db, report, expected, workers):
    # An unpinned first run of the plain JSON plan runs on the execution
    # engine; a launch pinned to a provisioned deployment keeps its route.
    if report.get("route") == "engine":
        return engine_evidence(journey, "postgres", db, report, expected, workers, None)
    return postgres_evidence(journey, db, report, expected, workers)


def check_report(journey, db, cwd, graph, expected, report):
    receipts = evidence(journey, db, report, expected, 1)
    initial_objects = verify_report(report, cwd / "cas", graph, expected)
    env = journey.flow_env(db)
    resumed = journey.command("normal resume", run_args(journey, cwd, "resume"), cwd=cwd, env=env)
    require(json.loads(resumed) == report, "resume did not preserve original report")
    (cwd / "dag.py").unlink()
    old_cas = (cwd / "cas").rename(cwd / "offline-cas")
    inspected = journey.command("passive inspect", [journey.flow, "inspect", "--postgres"], cwd=cwd, env=env)
    require(json.loads(inspected) == report, "source-free inspect did not preserve original report")
    require(receipts == evidence(journey, db, report, expected, 1),
            "resume or inspect changed original attempts or receipts")
    require(initial_objects == verify_report(report, old_cas, graph, expected),
            "resume changed accepted object bytes")


def measure(journey, workload, pairs):
    source, graph, expected = workload
    rows = []
    for pair in range(1, pairs + 1):
        for prepared in ((False, True) if pair % 2 else (True, False)):
            db = new_database(journey, f"pair_{pair}")
            cwd = make_case(journey, f"pair-{pair}-{prepared}", source)
            env = journey.flow_env(db)
            provision_ns = 0
            incarnation = None
            if prepared:
                start = monotonic_ns()
                identity = provision(journey, db, cwd)
                provision_ns = monotonic_ns() - start
                incarnation = identity["incarnation"]
                require(identity["active"], "expected active provisioned deployment")
            args = run_args(journey, cwd, incarnation=incarnation)
            start = monotonic_ns()
            raw = journey.command("timed first run", args, cwd=cwd, env=env)
            finished = monotonic_ns()
            if prepared:
                require(identity == json.loads(journey.command(
                    "admitted identity", [journey.flow, "recovery-status", "--postgres"], env=env,
                )), "admission changed the exact provisioned deployment identity")
            traces = {name: json.loads((cwd / TRACE_DIR / name).read_text()) for name in graph}
            require(all(name == span[0] and start <= span[1] < span[2] <= finished
                        for name, span in traces.items()), "body trace outside launch window")
            require(set(path.name for path in (cwd / TRACE_DIR).iterdir()) == graph.keys(),
                    "unexpected task body trace")
            first = min(span[1] for span in traces.values()) - start
            check_report(journey, db, cwd, graph, expected, json.loads(raw))
            rows.append({
                "pair": pair, "preprovisioned": prepared,
                "provision_ns": provision_ns, "launch_to_first_body_ns": first,
                "provision_plus_launch_to_first_body_ns": provision_ns + first,
                "launch_to_report_ns": finished - start,
                "provision_plus_launch_to_report_ns": provision_ns + finished - start,
            })
    return rows


def check_refusals(journey, source):
    cwd = make_case(journey, "refusals", source)
    db = new_database(journey, "refusals")
    incarnation = provision(journey, db, cwd)["incarnation"]
    require(journey.sql(
        db, "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation)"
        " AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker)"
        " AND NOT EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan)",
    ).strip() == "t", "provisioning left registered work")
    pinned = run_args(journey, cwd, incarnation=incarnation)

    def refused(label, args, error, *, target=db):
        before = journey.snapshot(target)
        artifacts = sorted((cwd / "cas").rglob("*"))
        journey.command(label, args, cwd=cwd, env=journey.flow_env(target), code=2, error=error)
        require(before == journey.snapshot(target), f"{label}: changed SQL state")
        require(artifacts == sorted((cwd / "cas").rglob("*")), f"{label}: changed artifact root")
        require(not list((cwd / TRACE_DIR).iterdir()), f"{label}: dispatched a task")

    refused("default run cannot reuse deployment", run_args(journey, cwd), "local PostgreSQL")
    refused("wrong incarnation", run_args(journey, cwd, incarnation="wrong"), FIRST_RUN_REFUSAL)
    wrong_db = new_database(journey, "wrong")
    refused("wrong database", pinned, FIRST_RUN_REFUSAL, target=wrong_db)
    journey.sql(db, "UPDATE flow_native_v1.preprovisioned_json_v1 SET database_oid = 0")
    refused("pin for another database OID", pinned, FIRST_RUN_REFUSAL)
    journey.sql(db, "UPDATE flow_native_v1.preprovisioned_json_v1 SET database_oid = "
                    "(SELECT oid FROM pg_database WHERE datname = current_database())")
    journey.sql(db, "ALTER TABLE flow_native_v1.local_preview_v1 DISABLE TRIGGER ordinary_inputs_immutable")
    refused("incompatible schema", pinned, FIRST_RUN_REFUSAL)
    journey.sql(db, "ALTER TABLE flow_native_v1.local_preview_v1 ENABLE TRIGGER ordinary_inputs_immutable")
    journey.sql(db, "INSERT INTO flow_native_v1.worker (deployment, logical_id) "
                    "SELECT incarnation, 'prior-worker' FROM flow_native_v1.deployment")
    refused("occupied without a plan", pinned, FIRST_RUN_REFUSAL)
    journey.sql(db, "DELETE FROM flow_native_v1.worker")
    # Empty deployments are outside the supported restore/deactivation routes.
    journey.sql(db, "UPDATE flow_native_v1.deployment SET active = false WHERE singleton")
    refused("inactive deployment", pinned, FIRST_RUN_REFUSAL)


RETRIED = """\
from pathlib import Path

from rflow.local import RetryTask, task


@task(output_codec="json", retry={"delay_ms": 1, "max_retries": 2})
def flaky():
    path = Path("flaky.effect")
    with path.open("a", encoding="utf-8") as effect:
        effect.write("flaky\\n")
    if path.read_text(encoding="utf-8").count("\\n") < 3:
        raise RetryTask()
    return {"attempts": 3}


@task(inputs={"value": "flaky"}DEADLINE)
def consume(value):
    return value["attempts"]
"""


def check_retry_and_schedule(journey):
    cwd = journey.root / "retry"
    cwd.mkdir()
    (cwd / "cas").mkdir(mode=0o700)
    db = new_database(journey, "retry")
    env = journey.flow_env(db)
    incarnation = provision(journey, db, cwd)["incarnation"]
    pinned = run_args(journey, cwd, incarnation=incarnation)
    # The launch cannot pin terminal rules or cutoffs: it refuses before
    # consuming the pin instead of dropping them.
    for label, extra in (("cutoff", ", deadline_at_ms=4102444800000"),
                         ("all_done join", ', after=["flaky"], trigger_rule="all_done"')):
        source = RETRIED.replace("DEADLINE", extra)
        if label == "all_done join":
            source = source.replace('inputs={"value": "flaky"}, ', "").replace(
                "def consume(value):\n    return value[\"attempts\"]", "def consume():\n    return 3")
        (cwd / "dag.py").write_text(source, encoding="utf-8")
        before, artifacts = journey.snapshot(db), sorted((cwd / "cas").rglob("*"))
        journey.command(f"pinned launch refuses a {label}", pinned, cwd=cwd, env=env, code=2)
        require(before == journey.snapshot(db), f"{label}: refusal changed SQL state")
        require(artifacts == sorted((cwd / "cas").rglob("*")), f"{label}: changed artifact root")
        require(not (cwd / "flaky.effect").exists(), f"{label}: refusal dispatched a task")
    (cwd / "dag.py").write_text(RETRIED.replace("DEADLINE", ""), encoding="utf-8")
    report = json.loads(journey.command("pinned launch with a classified retry", pinned,
                                        cwd=cwd, env=env))
    require(report["tasks"]["consume"]["value"] == 3
            and report["tasks"]["flaky"]["status"] == "succeeded"
            and (cwd / "flaky.effect").read_text(encoding="utf-8").count("\n") == 3,
            f"the pinned launch did not retry to success: {report}")
    epoch = journey.sql(db, "SELECT epoch FROM flow_native_v1.invocation WHERE task = 'flaky'").strip()
    require(epoch == "3", f"unexpected retried epoch: {epoch}")
    resumed = json.loads(journey.command("resume after the retried launch",
                                         run_args(journey, cwd, "resume"), cwd=cwd, env=env))
    require(resumed == report and (cwd / "flaky.effect").read_text(encoding="utf-8").count("\n") == 3,
            "resume changed the report or repeated a body")


def check_race(journey, workload):
    source, graph, expected = workload
    db = new_database(journey, "race")
    first = make_case(journey, "race-first", source)
    second = make_case(journey, "race-second", source)
    env = journey.flow_env(db)
    identity = provision(journey, db, first)
    # Both launches use the same private CAS; body traces show which cwd won.
    args = [run_args(journey, cwd, incarnation=identity["incarnation"], cas=first / "cas")
            for cwd in (first, second)]
    blocker = [
        *journey.docker, "exec", "-i", journey.name, "psql",
        "-h", "/run/rustflow", "-U", "postgres", "-d", db, "-XqAt", "-v", "ON_ERROR_STOP=1",
    ]
    with subprocess.Popen(blocker, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as lock:
        lock.stdin.write("BEGIN;\nSELECT 'locked' FROM flow_native_v1.deployment FOR UPDATE;\n")
        lock.stdin.flush()
        # Blocks until psql answers or exits: bounded by psql, not the clock.
        require(lock.stdout.readline().strip() == "locked",
                "could not lock deployment for the race")
        with (
            subprocess.Popen(args[0], cwd=first, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as a,
            subprocess.Popen(args[1], cwd=second, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as b,
        ):
            try:
                # No wall-clock deadline: bounded by the two first runs.
                waiters = 0
                while waiters != 2 and a.poll() is None and b.poll() is None:
                    waiters = int(journey.sql(
                        db, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                        "AND wait_event_type = 'Lock' AND query LIKE '%flow_native_v1.deployment%FOR UPDATE'",
                    ).strip())
            finally:
                lock.stdin.write("COMMIT;\n\\q\n")
                lock.stdin.flush()
            require(waiters == 2, "both first runs did not contend at the native deployment lock")
            outputs = [(task, cwd, *task.communicate()) for task, cwd in ((a, first), (b, second))]
        require(lock.wait() == 0, "race barrier did not release")

    winner, loser = sorted(outputs, key=lambda row: row[0].returncode)
    require(winner[0].returncode == 0 and loser[0].returncode == 2 and not loser[2]
            and FIRST_RUN_REFUSAL.encode() in loser[3], "native race did not yield one admitted plan")
    require(len(list((winner[1] / TRACE_DIR).iterdir())) == len(graph)
            and not list((loser[1] / TRACE_DIR).iterdir()), "loser dispatched or winner missed a task")
    report = json.loads(winner[2])
    retained = postgres_evidence(journey, db, report, expected, 1)
    require(retained["retained"]["deployment"]["incarnation"] == identity["incarnation"],
            "admission changed the provisioned identity")
    verify_report(report, first / "cas", graph, expected)
    before = journey.snapshot(db)
    journey.command("consumed pin", args[0], cwd=first, env=env, code=2, error=FIRST_RUN_REFUSAL)
    require(before == journey.snapshot(db), "consumed pin changed retained database")


def check_sdk(journey, workload):
    source, graph, expected = workload
    db = new_database(journey, "sdk")
    cwd = make_case(journey, "sdk", source)
    raw = journey.command(
        "installed SDK",
        [journey.flow.with_name("python"), "-IB", "-c", """
from pathlib import Path
from rflow import local
import json

root = Path.cwd() / "cas"
pin = local.provision_postgres(root)
assert local.recovery_status(postgres=True) == pin
report = local.run("dag.py", postgres=True, workers=2, artifact_root=root,
                   expected_incarnation=pin["incarnation"])
assert local.recovery_status(postgres=True) == pin
assert local.inspect(postgres=True) == report
assert local.resume("dag.py", postgres=True, workers=2, artifact_root=root) == report
print(json.dumps(report))
"""],
        cwd=cwd, env=journey.flow_env(db),
    )
    report = json.loads(raw)
    verify_report(report, cwd / "cas", graph, expected)
    postgres_evidence(journey, db, report, expected, 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--wheel-sha256", required=True)
    parser.add_argument("--pairs", type=int, default=3, choices=range(1, 11))
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    require(file_sha(wheel) == options.wheel_sha256, "wrong wheel SHA-256")
    workload = fixed_workload(5, True, width=2, trace_task_bodies=True)
    docker = shutil.which("docker")
    require(docker is not None, "Docker and cached postgres:16.4 are required")
    with tempfile.TemporaryDirectory(prefix="rf-pgp-") as path:
        journey = Journey(Path(path), docker)
        journey.install(wheel)
        runtime = json.loads(journey.command("installed runtime", [journey.flow.with_name("python"), "-IB", "-c", PROBE]))
        artifact = verify_install(wheel, journey.flow.parents[1], runtime)
        with redirect_stdout(sys.stderr), journey.server(IMAGE, persistent=True, on_disk=True, expected_major=16) as version:
            fixture = fixture_settings(journey, IMAGE_ID, version)
            rows = measure(journey, workload, options.pairs)
            check_refusals(journey, workload[0])
            check_retry_and_schedule(journey)
            check_race(journey, workload)
            check_sdk(journey, workload)
    require(file_sha(wheel) == options.wheel_sha256, "wheel changed during verification")
    print(json.dumps({"artifact": artifact, "python": runtime["python"], "fixture": fixture,
                      "samples": rows, "installed_cli_sdk_refusals_and_race": "PASS"}, indent=2))


if __name__ == "__main__":
    main()
