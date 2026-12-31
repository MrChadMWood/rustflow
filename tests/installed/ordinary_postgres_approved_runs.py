"""Exercise operator-approved runs sharing one installed PostgreSQL database.

Two approved runs (one retry-safe, one Hold) progress through one worker
cohort. A submitted but never-approved run and an approved-then-revoked run
are refused at claim with no attempt. After the cohort is killed with both
producers live, a fresh cohort finds independent work, recovers the
retry-safe producer at epoch 2 after lease expiry, and discovers the newly
unblocked dependents by bounded sweeps without any wake hint. The Hold
producer stays held at epoch 1 and its dependents are never dispatched.
"""

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import sleep

from local_preview import ROOT, require
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

WAITING = 40
SOURCE = '''\
from pathlib import Path
from time import sleep

from rflow.local import task

def record(name):
    with Path({run!r} + "." + name + ".effect").open("ab") as f:
        f.write(b"once\\n")


@task
def a_seed():
    record("a_seed")
    return False


@task(inputs={{"flag": "a_seed"}}{options})
def producer(flag):
    assert flag is False
    record("producer")
    # Held until the test releases it, never for a fixed time;
    # Path.cwd() raises once the test removed its directory.
    while not Path("release").exists():
        Path.cwd()
        sleep(0.02)
    record("late_return")
    return 99


@task(inputs={{"value": "producer"}})
def consumer(value):
    record("consumer")
    return value


@task(inputs={{"flag": "a_seed"}})
def z_independent(flag):
    record("z_independent")
    return 42
'''
WAITING_TASK = '''

@task(inputs={{"value": "producer"}})
def waiting_{index:02d}(value):
    return value
'''


def ready_scans(pg):
    # Observe the ordinary authoritative SQL at the disposable server. This
    # distinguishes actual worker paging from the old one-read-per-plan path.
    logs = subprocess.run(
        [*pg.docker, "logs", pg.name], capture_output=True, text=True, check=True,
    ).stderr
    return [
        (task, int(limit))
        for task, limit in re.findall(
            r"LOG:  execute [^\n]*: -- Bound queued candidates before checking their predecessor evidence\.\n"
            r"(?:\t[^\n]*\n)*"
            r"[^\n]*DETAIL:  parameters: \$1 = '[^']*', \$2 = '[^']*', \$3 = '([^']*)', \$4 = '(\d+)'",
            logs,
        )
    ]


def write_source(path, run, *, retry_safe):
    options = ', loss_policy="retry_safe"' if retry_safe else ""
    body = SOURCE.format(run=run, options=options)
    body += "".join(WAITING_TASK.format(index=index) for index in range(WAITING))
    path.write_text(body, encoding="utf-8")


def state(pg, db):
    return json.loads(pg.sql(db, """
        SELECT json_build_object(
            'attempts', (SELECT coalesce(jsonb_object_agg(key, history), '{}') FROM (
                SELECT a.run || '/' || a.task AS key,
                       jsonb_agg(jsonb_build_array(a.id, a.epoch, a.state, w.logical_id, w.deployment)
                                 ORDER BY a.epoch) AS history
                FROM flow_native_v1.attempt a
                JOIN flow_native_v1.worker w ON w.incarnation = a.worker
                GROUP BY a.run, a.task) attempts),
            'receipts', (SELECT coalesce(jsonb_object_agg(run || '/' || task, attempt), '{}')
                         FROM flow_native_v1.acceptance),
            'approvals', (SELECT coalesce(jsonb_agg(jsonb_build_array(p.run, p.plan_pins,
                              r.run IS NOT NULL) ORDER BY p.run), '[]')
                          FROM flow_native_v1.plan_approval p
                          LEFT JOIN flow_native_v1.plan_revocation r USING (namespace, run, revision)))
    """))


def kill_cohort(cli, flow):
    # Kill only the installed native engine, never the Python wrapper.
    children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
    pids = children.read_text().split()
    require(len(pids) == 1, "expected one native engine child of flow")
    pid = int(pids[0])
    fd = os.pidfd_open(pid)
    try:
        exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
        require(exe.name == "flow-local" and exe.is_relative_to(flow.parents[1]),
                "refusing to signal a process outside the installed engine")
        signal.pidfd_send_signal(fd, signal.SIGKILL)
    finally:
        os.close(fd)
    require(cli.wait() == 137, "native engine did not die by SIGKILL")


def wait_for(paths, cli):
    while not all(path.is_file() for path in paths):  # bounded by the cohort
        require(cli.poll() is None, "cohort exited before the barrier")
        sleep(0.02)


def journey(pg):
    db = "approved_runs"
    pg.sql("postgres", f"CREATE DATABASE {db}")
    cwd = pg.root / db
    cwd.mkdir()
    env = pg.flow_env(db)
    sources = {}
    for name, retry_safe in (("alpha", True), ("beta", False), ("gamma", False), ("delta", False)):
        sources[name] = cwd / f"{name}.py"
        write_source(sources[name], name, retry_safe=retry_safe)

    def flow(*argv, code=0):
        return pg.command(str(argv[:2]), [pg.flow, *map(str, argv)], cwd=cwd, env=env,
                          code=code)

    def sdk(statement):
        return json.loads(pg.command("sdk", [
            pg.flow.with_name("python"), "-I", "-c",
            "import json, sys; from rflow import local; "
            f"print(json.dumps({statement}))",
        ], cwd=cwd, env=env))

    approvals = {}
    for name in ("alpha", "beta", "delta"):
        approvals[name] = json.loads(flow("runs", "approve", sources[name], "--run", name,
                                          "--postgres"))["approval"]
        require(approvals[name]["state"] == "approved", f"{name} not approved")
    submitted = json.loads(flow("runs", "submit", sources["gamma"], "--run", "gamma", "--postgres"))
    require(submitted["inserted"] and submitted["run"] == "approved:gamma", "gamma not submitted")
    # The operator revokes delta through the SDK; revocation is final.
    revoked = sdk(f"local.revoke_run('delta', {approvals['delta']['revision']!r})")["approval"]
    require(revoked["state"] == "revoked", "delta not revoked")
    flow("runs", "approve", sources["delta"], "--run", "delta", "--postgres", code=2)
    status = sdk("local.approved_runs()")["approvals"]
    require([(r["run"], r["state"]) for r in status] == [
        ("approved:alpha", "approved"), ("approved:beta", "approved"),
        ("approved:delta", "revoked")], f"unexpected approvals {status}")
    # A changed plan for an approved run is refused, as is stock resume.
    changed = cwd / "changed.py"
    write_source(changed, "alpha", retry_safe=False)
    flow("runs", "approve", changed, "--run", "alpha", "--postgres", code=2)
    flow("resume", sources["alpha"], "--postgres", code=2)
    before = state(pg, db)
    require(not before["attempts"], "attempt before any worker")

    plans = [arg for name in ("alpha", "beta", "gamma", "delta")
             for arg in ("--plan", name, sources[name])]
    work = [pg.flow, "runs", "work", *map(str, plans), "--postgres", "--workers", "2"]
    with subprocess.Popen(work, cwd=cwd, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL) as cli:
        try:
            wait_for([cwd / "alpha.producer.effect", cwd / "beta.producer.effect"], cli)
            lost = state(pg, db)
            kill_cohort(cli, pg.flow)
        finally:
            (cwd / "release").touch()
            if cli.poll() is None:
                cli.kill()
    lost_attempts = lost["attempts"]
    first = {run: lost_attempts[f"approved:{run}/producer"] for run in ("alpha", "beta")}
    for run in ("alpha", "beta"):
        [attempt] = first[run]
        require(attempt[1] == 1 and attempt[2] == "active", f"{run} producer not live")
        require(f"approved:{run}/a_seed" in lost["receipts"], f"{run} seed not accepted")
    cohort = {history[0][4] for history in lost_attempts.values()}
    workers = {history[0][3] for history in lost_attempts.values()}
    require(len(cohort) == 1 and workers == {"approved-worker-1", "approved-worker-2"},
            f"one two-worker cohort must serve both runs: {workers}")
    require(not any(key.startswith(("approved:gamma/", "approved:delta/")) for key in lost_attempts),
            "unapproved run received an attempt")
    sleep(0.5)

    # A fresh cohort: independent work proceeds while the original lease is
    # live; recovery and newly unblocked work are found by durable sweeps.
    previous = len(ready_scans(pg))
    pg.sql("postgres", f"ALTER DATABASE {db} SET log_statement = 'all'")
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(lambda: flow(*work[1:], code=1))
            report = json.loads(result.result())
    finally:
        pg.sql("postgres", f"ALTER DATABASE {db} RESET log_statement")
    scans = ready_scans(pg)[previous:]
    require(scans and scans[0] == ("", 32), f"no fresh sweep: {scans[:3]}")
    continued = [index for index, scan in enumerate(scans) if scan[0] != ""]
    require(continued and any(scans[i + 1:] and ("", 32) in scans[i + 1:] for i in continued),
            "worker did not continue a full page and then start a fresh sweep")

    runs = report["runs"]
    alpha, beta = runs["alpha"]["tasks"], runs["beta"]["tasks"]
    require(runs["alpha"]["approval"] == "approved" and not runs["alpha"]["refused"], "alpha")
    require(all(task["succeeded"] for task in alpha.values()) and len(alpha) == WAITING + 4,
            "alpha did not complete")
    require(alpha["producer"]["epoch"] == 2 and alpha["producer"]["attempts"] == 2
            and alpha["producer"]["value"] == 99, "alpha producer not recovered at epoch 2")
    require(beta["producer"]["state"] == "held" and beta["producer"]["epoch"] == 1
            and beta["producer"]["attempts"] == 1, "beta producer must stay held at epoch 1")
    require(beta["z_independent"]["succeeded"] and beta["a_seed"]["succeeded"], "beta independent")
    for name in ["consumer", *(f"waiting_{i:02d}" for i in range(WAITING))]:
        require(beta[name]["attempts"] == 0 and beta[name]["state"] == "ready",
                f"beta dependent {name} was dispatched")
    for name, approval in (("gamma", "missing"), ("delta", "revoked")):
        run = runs[name]
        require(run["approval"] == approval and run["refused"], f"{name} not refused")
        require(all(task["attempts"] == 0 for task in run["tasks"].values()), f"{name} attempt")

    settled = state(pg, db)
    attempts = settled["attempts"]
    original, replacement = attempts["approved:alpha/producer"]
    require(original[0] == first["alpha"][0][0] and original[2] == "expired", "original alpha")
    require(replacement[1] == 2 and replacement[2] == "complete", "alpha replacement")
    require(settled["receipts"]["approved:alpha/producer"] == replacement[0],
            "original fence must not be accepted")
    [held] = attempts["approved:beta/producer"]
    require(held[0] == first["beta"][0][0] and held[2] == "held", "beta original")
    require(not any(key.startswith(("approved:gamma/", "approved:delta/")) for key in attempts),
            "unapproved run received an attempt")
    require(settled["approvals"] == before["approvals"], "approvals changed")
    effects = {p.name: p.read_bytes().count(b"once") for p in cwd.glob("*.effect")}
    require(effects["alpha.producer.effect"] == 2 and effects["beta.producer.effect"] == 1,
            f"unexpected producer executions {effects}")
    require(not any(name.startswith(("gamma.", "delta.")) for name in effects), "unapproved body ran")
    require(effects.get("beta.consumer.effect") is None and effects["alpha.consumer.effect"] == 1,
            "consumer executions")

    # Rerunning the worker changes nothing and is still incomplete.
    again = json.loads(flow(*work[1:], code=1))
    require(again == report, "idle worker changed the report")
    after = state(pg, db)
    require(after["attempts"] == attempts and after["receipts"] == settled["receipts"],
            "idle worker changed history")
    print(f"PASS approved runs: alpha epoch 2, beta held epoch 1, {len(scans)} sweeps observed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a compatible external wheel and cached Docker image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-approved-") as directory:
        pg = Journey(Path(directory), Path(docker))
        pg.install(wheel)
        with pg.server(args.image) as version:
            journey(pg)
    print(f"PASS installed PostgreSQL {version} approved multi-run worker: {wheel}")


if __name__ == "__main__":
    main()
