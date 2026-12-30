"""A run refuses a project its target has not applied, from an exact installed
wheel.

    python3 -B tests/installed/run_applied.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with two
flows, ``daily`` and ``hourly``, whose target ``shared`` is a SQLite
deployment or (``--postgres``) a disposable socket-only PostgreSQL 16.4
deployment, and a second target ``fresh``, a SQLite file that does not exist.
Through the installed ``rflow``:

1. (R32-PC15-1) before ``fresh`` exists, ``rflow run --target fresh daily`` is
   refused with ``PROJECT_NOT_APPLIED`` (exit 2) and creates no file; after
   ``rflow deploy init --target shared``, ``rflow run --target shared daily``
   and ``rflow run --target shared`` (no flow) are refused the same way, the
   message names ``rflow project plan --target shared --out plan.json``,
   ``rflow project apply plan.json`` and ``--apply``, and the full deployment
   dump is unchanged;
2. (R32-PC15-2) after ``rflow project plan`` and ``rflow project apply``, ``flow
   run --target shared daily`` starts a run that succeeds; after the flow
   file of ``daily`` is edited, and again after a retention setting is
   edited, the run is refused with ``PROJECT_NOT_APPLIED`` naming the applied
   generation and the changed entry (``update flow daily``, ``update
   retention_policy runs``), and the dump is unchanged;
3. (R32-PC15-3) ``rflow run --target shared daily --apply`` applies the plan
   (stderr names each applied entry and the new generation, which ``flow
   project status`` reports), then starts a run that succeeds; with nothing
   pending, ``--apply`` applies nothing and the generation stays;
   ``rflow run --target fresh daily --apply`` initializes the missing SQLite
   file, applies and runs in one command;
4. (R32-PC15-4) ``--apply`` never prunes or takes ownership: with
   ``flows.on-missing: retire`` and ``hourly.py`` deleted it is refused with
   ``PROJECT_NOT_APPLIED`` (the plan retires ``hourly``); a protected flow
   gives ``FLOW_PROTECTED``; a second project that declares ``daily`` on the
   same deployment is refused with ``RESOURCE_OWNED_ELSEWHERE``; the dump is
   unchanged each time;
5. (R32-PC15-5) a routing policy published over the project's own with
   ``rflow policy publish --override-project`` (drifted) is not a pending
   change: ``rflow run --target shared daily`` runs;
6. (R32-PC15-6) ``rflow run flows/daily.py --db FILE`` in the project
   directory, which names no target, runs while the target has not applied
   the edited project, and the target's dump is unchanged;
7. (exit status) ``rflow run --target shared broken --apply``, whose task
   raises, exits 1 naming ``RUN_FAILED`` and the run on stderr, its
   ``exited`` event counts the run under ``runs.failed``; the next
   ``rflow run --target shared`` (no flow, nothing to do) exits 0; a
   ``--partition`` key the dynamic domain never held is refused with
   ``PARTITION_KEY_INVALID`` (exit 2) and writes nothing, and a key it holds
   runs (exit 0).
"""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_applied"
DATABASE = "applied"
PROJECT = """\
version: 1
name: {name}
default-target: shared
targets:
  shared:
    backend: {backend}
  fresh:
    backend: {{sqlite: fresh.db}}
{extra}"""
DAILY = """\
from rflow.local import task


@task
def load():
    return {value}
"""
HOURLY = """\
from rflow.local import task


@task
def tick():
    return 1
"""
# A hand policy that routes no task of the project's flows.
POLICY = {"version": 1, "groups": {"hand": {"tasks": ["elsewhere"]}},
          "group_routes": {"hand": {"pools": ["manual"]}}}
NOT_APPLIED = "PROJECT_NOT_APPLIED"


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "applied"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.empty = self.root / "empty"
        self.empty.mkdir()
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.database)}
            self.backend = f"{{sqlite: {json.dumps(str(self.database))}}}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "applied", **fields}))
        self.profile.chmod(0o600)
        self.write_project()
        self.write_daily(1)
        (self.project / "flows" / "hourly.py").write_text(HOURLY)

    def write_project(self, extra="", project=None, name="applied"):
        (project or self.project).joinpath("rflow_project.yml").write_text(
            PROJECT.format(name=name, backend=self.backend, extra=extra))

    def write_daily(self, value, project=None):
        (project or self.project).joinpath("flows", "daily.py").write_text(
            DAILY.format(value=value))

    def command(self, label, *args, code=0, error=None, cwd=None):
        return self.journey.command(label, [self.journey.flow, *args],
                                    cwd=cwd or self.project, code=code, error=error)

    def run(self, label, *args, code=0, error=None, cwd=None):
        """``rflow run --target``: its JSON lines and stderr."""
        result = subprocess.run(
            [self.journey.flow, "run", "--target", *args], cwd=cwd or self.project,
            env=self.journey.env, capture_output=True, check=False)
        stdout, stderr = (data.decode("utf-8", errors="replace")
                          for data in (result.stdout, result.stderr))
        require(result.returncode == code,
                f"{label}: expected exit {code}, got {result.returncode}\n{stdout}\n{stderr}")
        if error is not None:
            require(error in stderr, f"{label}: expected {error}: {stderr}")
        lines = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        return lines, stderr

    def refused(self, label, *args, error=NOT_APPLIED, cwd=None):
        """A refused ``rflow run --target`` that writes nothing."""
        before = self.dump()
        lines, stderr = self.run(label, *args, code=2, error=error, cwd=cwd)
        require(lines == [], f"{label}: printed a reply: {lines}")
        require(self.dump() == before, f"{label}: a refused run wrote rows")
        return stderr

    def started(self, label, *args):
        """A ``rflow run --target`` that starts a run which succeeds."""
        lines, stderr = self.run(label, *args)
        reply = next(line for line in lines if "action" in line)
        require(reply["action"] == "started", f"{label}: {reply}")
        require(self.state(reply["run"]) == "succeeded", f"{label}: {self.state(reply['run'])}")
        return stderr

    def flow(self, *args, code=0, error=None):
        stdout = self.journey.command(
            f"flow {' '.join(str(a) for a in args[:2])}",
            [self.journey.flow, *args, "--profile", self.profile],
            cwd=self.empty, code=code, error=error)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def state(self, run):
        return self.flow("deploy", "inspect", "--run-id", run)["state"]

    def generation(self):
        status = json.loads(self.command("project status", "project", "status", "--json"))
        return status["generation"]

    def apply(self):
        out = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", out, "--json")
        return json.loads(self.command("project apply", "project", "apply", out, "--json"))

    def dump(self):
        """Every row of the deployment, in a stable order."""
        if self.postgres:
            return self.journey.command("pg_dump", [
                *self.journey.docker, "exec", self.journey.name, "pg_dump", "-h",
                "/run/rustflow", "-U", "postgres", "-d", DATABASE, "--data-only", "--schema",
                SCHEMA, "--no-owner"])
        connection = sqlite3.connect(self.database)
        try:
            return "\n".join(connection.iterdump())
        finally:
            connection.close()


def never_applied(case):
    # 1. A target that does not exist, and one never applied.
    fresh = case.project / "fresh.db"
    _, stderr = case.run("run --target fresh before init", "fresh", "daily", code=2,
                         error=NOT_APPLIED)
    require(not fresh.exists(), "a refused run created the SQLite target")
    require("rflow deploy init --target fresh" in stderr, f"fresh: {stderr}")
    case.command("deploy init", "deploy", "init", "--target", "shared")
    for args in (("shared", "daily"), ("shared",)):
        stderr = case.refused(f"run --target {' '.join(args)} never applied", *args)
        named = " ".join(args)
        for text in ("has never applied this project",
                     "rflow project plan --target shared --out plan.json",
                     "rflow project apply plan.json", f"rflow run --target {named} --apply",
                     "nothing was written"):
            require(text in stderr, f"never applied: {text!r} not in {stderr}")


def changed_since(case):
    # 2. Applied, then the flow file and a setting change.
    applied = case.apply()
    require(applied["generation"] == 1, f"apply: {applied}")
    case.started("run --target after apply", "shared", "daily")
    case.write_daily(2)
    stderr = case.refused("run --target after a flow edit", "shared", "daily")
    require("applied project generation 1, and the project changed since (update flow daily)"
            in stderr, f"flow edit: {stderr}")
    case.write_daily(1)
    case.write_project("retention:\n  runs:\n    keep-last: 5\n")
    stderr = case.refused("run --target after a setting edit", "shared", "daily")
    require("(update retention_policy runs)" in stderr, f"setting edit: {stderr}")


def apply_flag(case):
    # 3. --apply applies what is pending and runs; with nothing pending it
    # applies nothing.
    case.write_daily(3)
    stderr = case.started("run --target --apply", "shared", "daily", "--apply")
    for text in ("applied update flow daily", "applied update retention_policy runs",
                 "applied project generation 2 to target shared (2 changes)"):
        require(text in stderr, f"--apply: {text!r} not in {stderr}")
    require(case.generation() == 2, "the apply did not record generation 2")
    stderr = case.started("run --target --apply, nothing pending", "shared", "daily", "--apply")
    require("applied" not in stderr and case.generation() == 2, f"no-op --apply: {stderr}")
    case.started("run --target after --apply", "shared", "daily")
    lines, stderr = case.run("run --target fresh --apply", "fresh", "daily", "--apply")
    require((case.project / "fresh.db").is_file(), "--apply did not initialize the target")
    require("applied project generation 1 to target fresh" in stderr, f"fresh: {stderr}")
    status = json.loads(case.command("project status fresh", "project", "status", "--target",
                                     "fresh", "--json"))
    require(status["generation"] == 1, f"fresh status: {status}")
    reply = next(line for line in lines if "action" in line)
    exited = next(line for line in lines if line.get("event") == "exited")
    require(reply["action"] == "started" and exited["succeeded"] == 1, f"fresh run: {lines}")


def safety(case):
    # 4. --apply never retires a flow nor takes ownership, and keeps every
    # refusal of rflow project apply.
    hourly = case.project / "flows" / "hourly.py"
    case.write_project("flows:\n  on-missing: retire\nretention:\n  runs:\n    keep-last: 5\n")
    hourly.unlink()
    stderr = case.refused("run --apply that would retire", "shared", "daily", "--apply")
    require("the plan retires flow hourly" in stderr, f"retire: {stderr}")
    hourly.write_text(HOURLY)
    case.write_project("flows:\n  settings:\n    hourly:\n      protect: true\n"
                       "retention:\n  runs:\n    keep-last: 5\n")
    case.started("run --apply of protect", "shared", "daily", "--apply")
    hourly.unlink()
    case.write_project("flows:\n  on-missing: retire\nretention:\n  runs:\n    keep-last: 5\n")
    for args in (("shared", "daily"), ("shared", "daily", "--apply")):
        case.refused(f"run {' '.join(args)} retiring a protected flow", *args,
                     error="FLOW_PROTECTED")
    hourly.write_text(HOURLY)
    case.write_project("flows:\n  settings:\n    hourly:\n      protect: true\n"
                       "retention:\n  runs:\n    keep-last: 5\n")
    other = case.root / "other"
    (other / "flows").mkdir(parents=True)
    case.write_project(project=other, name="other")
    case.write_daily(1, project=other)
    case.refused("run --apply of another project's flow", "shared", "daily", "--apply",
                 error="RESOURCE_OWNED_ELSEWHERE", cwd=other)


def drift(case):
    # 5. A deliberate override of the project's policy is not pending.
    policy = case.root / "policy.json"
    policy.write_text(json.dumps(POLICY))
    case.flow("policy", "publish", policy, "--override-project")
    case.started("run --target with a drifted policy", "shared", "daily")


def file_route(case):
    # 6. A run of a file names no target and is not governed by the project.
    case.write_daily(4)
    case.refused("run --target after the last edit", "shared", "daily")
    before = case.dump()
    case.command("run tasks.py", "run", "flows/daily.py", "--db", case.root / "files.db")
    require(case.dump() == before, "a run of a file wrote to the target")


BROKEN = """\
from rflow.local import task


@task
def load():
    raise ValueError("broken on purpose")
"""
SOURCES = """\
from rflow.local import asset, dynamic, partition_keys, task

sources = asset("arch:sources", partitions=dynamic("sources"))


@task(assets=["arch:sources"], record_assets=True)
def fetch():
    return {key: 1 for key in partition_keys(sources)}
"""


def exit_status(case):
    # 7. A failed run fails the job; an unknown dynamic key starts nothing.
    case.write_daily(1)
    (case.project / "flows" / "broken.py").write_text(BROKEN)
    (case.project / "flows" / "sources.py").write_text(SOURCES)
    lines, stderr = case.run("run --target a failing flow", "shared", "broken", "--apply",
                             code=1, error="RUN_FAILED")
    reply = next(line for line in lines if "action" in line)
    exited = next(line for line in lines if line.get("event") == "exited")
    require(f"run {reply['run']} failed" in stderr, f"failed run not named: {stderr}")
    require(exited["runs"]["failed"] == 1 and exited["runs"]["started"] == reply["run"],
            f"exited runs: {exited}")
    require(case.state(reply["run"]) == "failed", "the run did not fail")
    lines, _ = case.run("run --target with nothing to do", "shared")
    require([line.get("exit") for line in lines] == ["no_work"], f"no work: {lines}")
    case.command("partitions add", "partitions", "add", "sources", "alpha", "--target", "shared")
    case.refused("run --target an unknown dynamic key", "shared", "sources", "--partition",
                 "ghost", error="PARTITION_KEY_INVALID")
    case.started("run --target a member key", "shared", "sources", "--partition", "alpha")


def run(journey, postgres):
    case = Case(journey, postgres)
    never_applied(case)
    changed_since(case)
    apply_flag(case)
    safety(case)
    drift(case)
    file_route(case)
    exit_status(case)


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
        with tempfile.TemporaryDirectory(prefix="rf-applied-") as temp:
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
                run(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed run applied ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed run applied ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
