"""What a project target's workers use and when `rflow run --target` exits,
from an exact installed wheel.

    python3 -B tests/installed/run_target_worker.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes one project with
three targets on a SQLite deployment each or (``--postgres``) on a schema
each of a disposable socket-only PostgreSQL 16.4 server, and starts a
disposable MinIO for the third:

- ``bare``: no ``artifacts``;
- ``local``: ``artifacts: {local: .rflow/artifacts}``, relative to the
  project root;
- ``bucket``: ``artifacts: {s3: ...}`` on MinIO, its credentials named by
  ``{env: [ID, SECRET]}`` only.

Flow ``big``: ``produce`` returns a list whose JSON is above the 16 KiB
inline limit, ``consume`` takes it and returns its sum. Through the
installed ``rflow``:

1. on ``bare``, ``rflow run --target bare big --apply`` exits 1:
   ``produce`` failed with ``output_too_large`` and ``consume`` is
   ``upstream_failed``;
2. on ``local`` and on ``bucket``, ``rflow run --target T big --apply``
   exits 0: the value is in the target's store (an object in the directory,
   or under the bucket's prefix) and ``consume`` read it back;
3. on ``local``, ``rflow worker --target local --once`` runs a run ``deploy
   submit`` created, and ``rflow rerun --parent RUN
   --from consume --target local`` binds ``produce`` by receipt (its value
   is intact in the target's store) and re-executes ``consume`` on it;
4. the MinIO secret never appears in any command's output.

Then on ``local`` the exit of ``rflow run --target`` is decided from what
is stored, not by a wait:

5. a flow whose task waits a retry's hour (``RetryTask``): ``rflow run
   --target local`` without FLOW returns with that task still waiting to
   retry, counted in its ``exited`` event's ``pending.not_before``;
6. while one invocation runs ``slow`` (its body holds until a gate file
   exists), ``deploy submit`` creates a run of ``quick``: it is claimable
   before the invocation looks for the last time, so that invocation runs
   it too; a run submitted after the invocation exited is counted in
   ``deploy status`` as ``ready`` and the next ``rflow run --target local``
   runs it.

Every wait polls a condition, bounded by the processes that can make it
true.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from minio_fixture import Minio
from postgres_preview import Journey

DATABASE = "targets"
BUCKET = "rf-target-values"
ITEMS = 5000
BIG = f"""\
from rflow.local import task


@task
def produce():
    return list(range({ITEMS}))


@task(inputs={{"rows": "produce"}})
def consume(rows):
    return sum(rows)
"""
LATER = """\
from rflow.local import RetryTask, task


@task(retry={"delay_ms": 3_600_000, "max_retries": 1})
def later():
    raise RetryTask("not yet")
"""
SLOW = """\
import time
from pathlib import Path

from rflow.local import task

GATE = Path({gate!r})
MARK = Path({mark!r})


@task
def hold():
    MARK.write_text("started")
    while not GATE.exists():
        time.sleep(0.05)
    return 1
"""
QUICK = """\
from rflow.local import task


@task
def one():
    return 1
"""


def events(stdout):
    return [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]


def exited(stdout):
    return next(line for line in events(stdout) if line.get("event") == "exited")


class Case:
    def __init__(self, journey, postgres, minio):
        self.journey, self.postgres, self.minio = journey, postgres, minio
        self.root = journey.root / "targets"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.gate, self.mark = self.root / "slow.gate", self.root / "slow.mark"
        flows = {"big": BIG, "later": LATER, "quick": QUICK,
                 "slow": SLOW.format(gate=str(self.gate), mark=str(self.mark))}
        for name, text in flows.items():
            (self.project / "flows" / f"{name}.py").write_text(text)
        self.env = {**journey.env, "RF_TARGET_KEY": minio.user,
                    "RF_TARGET_SECRET": minio.password}
        journey.sentinels = (*journey.sentinels, minio.password)
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = json.dumps(f"postgresql://postgres@{quote(str(journey.socket), safe='')}"
                             f"/{DATABASE}")
            backend = {name: f"{{postgres: {{url: {url}, schema: rf_{name}, "
                             f"create-schema: true}}}}"
                       for name in ("bare", "local", "bucket")}
        else:
            backend = {name: f"{{sqlite: .rflow/{name}.db}}" for name in ("bare", "local", "bucket")}
        (self.project / "rflow_project.yml").write_text(f"""\
version: 1
name: targets
default-target: local
targets:
  bare:
    backend: {backend['bare']}
  local:
    backend: {backend['local']}
    artifacts: {{local: .rflow/artifacts}}
  bucket:
    backend: {backend['bucket']}
    artifacts:
      s3:
        bucket: {BUCKET}
        prefix: values/team
        endpoint: {minio.endpoint}
        credentials: {{env: [RF_TARGET_KEY, RF_TARGET_SECRET]}}
""")

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    env=self.env, code=code, error=error)

    def json(self, *args):
        return json.loads(self.command(" ".join(str(a) for a in args[:3]), *args))

    def inspect(self, run, target):
        return self.json("deploy", "inspect", "--run-id", run, "--target", target)


def values(case):
    # 1. No store: the large value cannot be accepted.
    out = case.command("run --target bare", "run", "--target", "bare", "big", "--apply",
                       code=1, error="RUN_FAILED")
    run = exited(out)["runs"]["started"]
    tasks = case.inspect(run, "bare")["tasks"]
    require(tasks["produce"]["state"] == "failed"
            and tasks["produce"]["failure_class"] == "output_too_large"
            and tasks["consume"]["state"] == "upstream_failed", f"bare: {tasks}")

    # 2. The target's store keeps it, and the dependant reads it back.
    total = sum(range(ITEMS))
    for target in ("local", "bucket"):
        out = case.command(f"run --target {target}", "run", "--target", target, "big",
                           "--apply")
        report = exited(out)
        require(report["runs"]["succeeded"] == 1 and report["succeeded"] == 2,
                f"{target}: {report}")
        tasks = case.inspect(report["runs"]["started"], target)["tasks"]
        require(tasks["consume"]["state"] == "succeeded"
                and tasks["consume"]["value"] == total, f"{target}: {tasks}")
    objects = case.project / ".rflow/artifacts/objects"
    require(objects.is_dir() and any(path.is_file() for path in objects.rglob("*")),
            "the local target's directory holds no object")
    keys = [key for key, _, _ in case.minio.versions(BUCKET, "values/team/")]
    require(keys, "the bucket target's prefix holds no object")

    # 3. rflow worker --target and rflow rerun --target use the same store.
    submitted = case.json("deploy", "submit", "--flow", "big", "--run-id", "by-worker",
                          "--target", "local")
    require(submitted["run"] == "by-worker", f"submit: {submitted}")
    out = case.command("worker --target local", "worker", "--target", "local", "--once")
    require(exited(out)["succeeded"] == 2, f"worker: {out}")
    require(case.inspect("by-worker", "local")["tasks"]["consume"]["value"] == total,
            "the worker's run did not read its value")
    decision = case.json("rerun", "flows/big.py", "--parent", "by-worker", "--run-id",
                         "again", "--from", "consume", "--target", "local")
    actions = {task["task"]: task["action"] for task in decision["decision"]["tasks"]}
    require(actions["consume"] == "run" and actions["produce"] != "run",
            f"rerun decision: {decision['decision']}")
    report = decision["report"]
    require(report["state"] == "succeeded"
            and report["tasks"]["consume"]["value"] == total, f"rerun: {report}")


def exit_from_store(case):
    # 5. A task not due yet is left waiting, and counted.
    case.command("apply the rest", "run", "--target", "local", "--apply")
    case.json("deploy", "submit", "--flow", "later", "--run-id", "later", "--target", "local")
    report = exited(case.command("run --target, a retry an hour out", "run", "--target",
                                 "local"))
    require(report["exit"] == "idle" and report["claimed"] == 1
            and report["pending"]["not_before"] == 1, f"not due: {report}")
    require(case.inspect("later", "local")["tasks"]["later"]["state"] == "retry_wait",
            "the retry did not wait")

    # 6. Made claimable while the invocation works: run by it.
    invocation = subprocess.Popen(
        [case.journey.flow, "run", "--target", "local", "slow"], cwd=case.project,
        env=case.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        start_new_session=True)
    try:
        while not case.mark.exists():
            require(invocation.poll() is None, "the invocation exited before its task ran")
            time.sleep(0.05)
        case.json("deploy", "submit", "--flow", "quick", "--run-id", "during", "--target",
                  "local")
        case.gate.write_text("")
        stdout, stderr = invocation.communicate()
    finally:
        if invocation.poll() is None:
            os.killpg(invocation.pid, 9)
            invocation.wait()
    require(invocation.returncode == 0, f"slow: exit {invocation.returncode}\n{stderr}")
    report = exited(stdout.decode())
    require(report["claimed"] == 2 and report["pending"]["ready"] == 0, f"slow: {report}")
    require(case.inspect("during", "local")["state"] == "succeeded", "quick was left")

    # Submitted after the exit: counted as ready, run by the next invocation.
    case.json("deploy", "submit", "--flow", "quick", "--run-id", "after", "--target", "local")
    status = case.json("deploy", "status", "--target", "local")
    require(status["pending"]["ready"] == 1, f"status: {status['pending']}")
    report = exited(case.command("run --target, the next", "run", "--target", "local"))
    require(report["claimed"] == 1 and report["pending"]["ready"] == 0, f"next: {report}")
    require(case.inspect("after", "local")["state"] == "succeeded", "after was left")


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
        with tempfile.TemporaryDirectory(prefix="rf-target-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker")
            require(docker is not None, "the MinIO and PostgreSQL fixtures need Docker")
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with Minio(root, docker) as minio, \
                    journey.server(args.image) if args.postgres else nullcontext():
                minio.make_bucket(BUCKET)
                case = Case(journey, args.postgres, minio)
                values(case)
                exit_from_store(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed run --target worker ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed run --target worker ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
