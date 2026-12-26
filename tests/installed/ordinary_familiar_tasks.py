"""Exercise the project case A task story end to end with an exact installed wheel.

A fresh venv installs only the wheel. Ordinary Python tasks then return an
integer, False and None, retry once after a classified failure, wait on a
control-only dependency, compact local files without declaring an asset, join
a failed and a successful branch with a tolerant all_done rule, and produce a
declared asset. Each run reaches ordinary success through `rflow run` or `flow
materialize` alone: no business check, publication or approval command. The
same story runs on SQLite or (with --postgres) disposable socket-only
PostgreSQL 16.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, command, require

FAMILIAR = '''\
from pathlib import Path

from rflow.local import RetryTask, task


@task
def count():
    return 7


@task
def disabled():
    return False


@task
def empty():
    return None


@task(retry={"delay_ms": 1})
def flaky():
    attempts = Path("flaky.attempts")
    with attempts.open("a", encoding="utf-8") as log:
        log.write("attempt\\n")
    if attempts.read_text(encoding="utf-8").count("attempt") == 1:
        raise RetryTask()
    return 3


@task(after=["count"])
def compact():
    parts = sorted(Path("parts").glob("part-*.txt"))
    Path("compacted.txt").write_text("".join(p.read_text() for p in parts))
    for part in parts:
        part.unlink()
    return None


@task(inputs={"n": "count", "f": "disabled", "e": "empty", "r": "flaky"},
      after=["compact"])
def total(n, f, e, r):
    assert type(n) is int and f is False and e is None and type(r) is int
    assert Path("compacted.txt").read_text() == "a\\nb\\nc\\n"
    return n + r
'''

TOLERANT = '''\
from pathlib import Path

from rflow.local import task


@task
def extract():
    return 5


@task(inputs={"n": "extract"})
def left(n):
    raise ValueError("left branch fails definitively")


@task(inputs={"n": "extract"})
def right(n):
    return n + 1


@task(after=["left", "right"], trigger_rule="all_done")
def summarize():
    Path("summarized").touch()
    return None
'''

ASSET = '''\
from rflow.local import task


@task(assets=["sales:daily/totals"])
def totals():
    return b"total=12\\n"


@task(after=["totals"])
def notify():
    return False
'''


def rows(report, expected):
    # Ordinary scalar DAGs run on the execution engine: `state` per task.
    require(report.get("route") == "engine", f"not an engine report: {report}")
    tasks = report["tasks"]
    require(tasks.keys() == expected.keys(), f"unexpected tasks: {sorted(tasks)}")
    for name, (state, *value) in expected.items():
        row = tasks[name]
        want = {"state": state, **({"value": value[0]} if value else {})}
        got = {key: row[key] for key in want if key in row}
        require(
            got == want and (value or "value" not in row)
            and (not value or type(row["value"]) is type(value[0])),
            f"{name}: expected {want!r}, got {row!r}",
        )
    return tasks


class Sqlite:
    def __init__(self, root, flow, env):
        self.root, self.flow, self.env = root, flow, env

    def store(self, name):
        return ["--db", self.root / name / "store.sqlite"]

    def invoke(self, label, argv, name, *, code=0):
        return command(label, argv, self.root / name, self.env, code=code)

    def declared_writes(self, name):
        db = self.root / name / "store.sqlite"
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            tables = {row[0] for row in con.execute(
                "SELECT name FROM sqlite_schema WHERE type = 'table'")}
            # The execution engine's deployment declares no asset writes.
            if "declared_write" not in tables:
                return 0
            return con.execute("SELECT count(*) FROM declared_write").fetchone()[0]


class Postgres:
    def __init__(self, root, journey):
        self.root, self.journey, self.flow = root, journey, journey.flow

    def store(self, name):
        self.journey.sql("postgres", f"CREATE DATABASE a_{name}")
        return ["--postgres"]

    def invoke(self, label, argv, name, *, code=0):
        return self.journey.command(
            label, argv, cwd=self.root / name, env=self.journey.flow_env(f"a_{name}"),
            code=code,
        )

    def declared_writes(self, name):
        present = self.journey.sql(
            f"a_{name}", "SELECT to_regclass('flow_native_v1.declared_write') IS NOT NULL"
        ).strip()
        # The execution engine's schema (flow_native_v2) declares no asset writes.
        if present != "t":
            return 0
        return int(self.journey.sql(
            f"a_{name}", "SELECT count(*) FROM flow_native_v1.declared_write"
        ))


def check_story(backend):
    flow = backend.flow
    for name, source in (("familiar", FAMILIAR), ("tolerant", TOLERANT), ("asset", ASSET)):
        (backend.root / name).mkdir()
        (backend.root / name / "dag.py").write_text(source, encoding="utf-8")

    # Familiar returns, one classified retry, control-only order and compaction.
    familiar = backend.root / "familiar"
    (familiar / "parts").mkdir()
    for index, text in enumerate("abc"):
        (familiar / "parts" / f"part-{index}.txt").write_text(text + "\n")
    store = backend.store("familiar")
    report = json.loads(backend.invoke(
        "ordinary success", [flow, "run", "dag.py", *store, "--workers", "2"], "familiar"
    ))
    tasks = rows(report, {
        "count": ("succeeded", 7), "disabled": ("succeeded", False),
        "empty": ("succeeded", None), "flaky": ("succeeded", 3),
        "compact": ("succeeded", None), "total": ("succeeded", 10),
    })
    require(report["state"] == "succeeded" and tasks["flaky"]["retries_used"] == 1
            and tasks["flaky"]["attempts"] == 2, "flaky must succeed on its one retry")
    require(
        (familiar / "flaky.attempts").read_text() == "attempt\n" * 2,
        "the retrying task did not run exactly one retry",
    )
    require(
        (familiar / "compacted.txt").read_text() == "a\nb\nc\n"
        and not list((familiar / "parts").iterdir()),
        "compaction did not replace its small files",
    )
    require(backend.declared_writes("familiar") == 0, "a no-asset task declared a write")
    inspected = json.loads(backend.invoke(
        "source-free inspect", [flow, "inspect", *store], "familiar"
    ))
    require(inspected == report, "retained report differs from the run report")

    # A branching DAG whose tolerant join runs after a definitive branch failure.
    store = backend.store("tolerant")
    report = json.loads(backend.invoke(
        "tolerant join", [flow, "run", "dag.py", *store, "--workers", "2"], "tolerant",
        code=1,
    ))
    rows(report, {
        "extract": ("succeeded", 5), "left": ("failed",), "right": ("succeeded", 6),
        "summarize": ("succeeded", None),
    })
    require((backend.root / "tolerant" / "summarized").exists(), "join did not run")

    # A declared asset task materializes with its ordinary return; no other command.
    cas = backend.root / "asset" / "cas"
    cas.mkdir(mode=0o700)
    store = backend.store("asset")
    produced = json.loads(backend.invoke(
        "declared asset task",
        [flow, "materialize", "dag.py", *store, "--artifact-root", cas], "asset",
    ))
    payload = b"total=12\n"
    digest = hashlib.sha256(payload).hexdigest()
    producer = produced["producer"]
    artifact = producer["materialization"]["artifact"]
    require(
        produced["version"] == 1
        and producer["task"] == "totals"
        and producer["asset"] == "sales:daily/totals"
        and producer["status"] == "succeeded"
        and artifact["blob_digest"] == f"sha256:{digest}"
        and artifact["byte_count"] == str(len(payload))
        and produced["downstream"] == {"notify": {"status": "succeeded", "value": False}},
        f"unexpected materialization report: {produced}",
    )
    require(
        (cas / artifact["workspace_id"] / f"blob-{digest}").read_bytes() == payload,
        "materialized bytes are not in the artifact store",
    )
    inspected = json.loads(backend.invoke(
        "inspect materialization",
        [flow, "inspect-materialization", "sales:daily/totals", *store], "asset",
    ))
    require(
        {key: inspected[key] for key in ("task", "asset", "status", "materialization")}
        == {key: producer[key] for key in ("task", "asset", "status", "materialization")},
        "retained materialization differs from the producer report",
    )
    require(backend.declared_writes("asset") == 1, "asset task did not declare one write")


def install(root, wheel, env):
    """Install the wheel alone into a fresh venv, as a new user would."""
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))
    command("install wheel", [
        venv / "bin/python", "-I", "-m", "pip", "--isolated",
        "--disable-pip-version-check", "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]",
    ], root, env)
    flow = venv / "bin/rflow"
    for verb in ("run", "materialize", "inspect"):
        require("usage" in command(f"{verb} help", [flow, verb, "--help"], root, env),
                f"{verb} help missing")
    return flow


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use PostgreSQL 16")
    parser.add_argument("--image", default="postgres:16.4", help="cached Docker image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    label = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-case-a-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            work = root / "work"
            work.mkdir()
            if args.postgres:
                from postgres_preview import Journey

                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                journey = Journey(root, Path(docker).resolve())
                install(root, wheel, journey.env)
                with journey.server(args.image) as version:
                    label = f"PostgreSQL {version}"
                    check_story(Postgres(work, journey))
            else:
                env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root),
                       "LANG": "C.UTF-8"}
                check_story(Sqlite(work, install(root, wheel, env), env))
    except (
        AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"FAIL installed familiar task behavior ({label}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed familiar task behavior ({label}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
