"""Keyed children on the execution engine, from an exact wheel (R32-S18).

    python3 -B tests/installed/engine_keyed_children.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. One ``@task`` producer returns a JSON
list of keyed rows and ``--keyed-child leaf`` runs a plain function once per
row, on a fresh SQLite database or (``--postgres``) a fresh database of a
disposable socket-only PostgreSQL 16 server:

- ``complete``: a run seals one child per key, named by the key alone
  (``leaf:`` and the first 32 hex digits of the SHA-256 of the domain and
  the key in normalization form C); each child receives the values of its
  own row; ``resume``, ``inspect`` and the SDK report the same run and
  nothing runs again; another leaf, no leaf or another source is another
  plan and is refused;
- ``reordered``: a fresh deployment that discovers the same keys in another
  order and spelling names the same children;
- ``stopped``: a run stopped after the producer has every child sealed and
  ready; the resume runs them from the retained rows although the live
  input changed, and never calls the producer again;
- ``before_seal``: the engine is SIGKILLed while the producer's body runs.
  No child exists; the resume holds the producer; after ``authorise-repeat``
  the second discovery, in another order and spelling, seals the same
  children, each of which runs once;
- ``after_seal``: the engine is SIGKILLed while the first child's body
  runs. Every child exists; the resume holds the lost child and never
  rediscovers; after ``authorise-repeat`` the run completes with the same
  children;
- ``empty`` and ``invalid``: no rows seal no children and succeed; rows that
  are not rows of the leaf (a missing argument, two keys equal after
  normalization, no list, more rows than one expansion may have) fail the
  producer with ``expansion_invalid`` and seal nothing;
- ``refused``: a leaf that is not a plain function, and a YAML source.

Every wait polls a condition bounded by the process that can make it true.
"""

import argparse
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unicodedata
from contextlib import nullcontext
from pathlib import Path

from local_preview import ROOT, require
from postgres_preview import Journey

SOURCE = r'''
import json
from pathlib import Path
from time import sleep
from rflow.local import task


def lose(name):
    # Held until the journey has killed the engine; no time budget of its own.
    Path("lost.marker").write_bytes(b"")
    while not Path("release").is_file():
        sleep(0.01)
    Path("late_return").write_bytes(b"")


@task(output_codec={"id": "json", "max_bytes": 1048576})
def discover():
    with Path("discovery.log").open("a") as log:
        log.write("discover\n")
    if Path("lose-discover").exists() and not Path("lost.marker").exists():
        lose("discover")
    return json.loads(Path("rows.json").read_text(encoding="utf-8"))


def leaf(text, *, tag, payload):
    assert payload == ("q" * 550000 if tag == "positive" else "")
    assert text == "é"
    with Path("leaves.log").open("a") as log:
        log.write(tag + "\n")
    if Path("lose-" + tag).exists() and not Path("lost.marker").exists():
        lose(tag)
    return False if tag == "positive" else None


def replacement(text, *, tag, payload):
    raise AssertionError("replacement must not run")
'''

YAML_MANIFEST = """\
schema_version: 1
dag_id: keyed
producers:
  discover:
    callable: tasks.discover
    output_codec: {id: json, max_bytes: 1048576}
"""

SDK = """
from rflow import local
import json, sys
mode, postgres = sys.argv[1], sys.argv[2] == "postgres"
assert "/site-packages/" in local.__file__
db = None if postgres else "run.sqlite"
if mode == "inspect":
    report = local.inspect(db, postgres=postgres)
else:
    report = getattr(local, mode)(
        "source.py", db, postgres=postgres, artifact_root="cas", keyed_child="leaf",
    )
print(json.dumps(report))
"""

RISK = "possible_overlap_and_duplicate_effects"
DECOMPOSED, COMPOSED = "é", "é"


def child(key):
    """The child task of `key`, derived here and not read from the engine."""
    key = unicodedata.normalize("NFC", key)
    digest = hashlib.sha256(b"rustflow/expansion-child/v1\0" + key.encode()).hexdigest()
    return f"leaf:{digest[:32]}"


IDS = {COMPOSED: child(COMPOSED), "plain": child("plain")}


def row(key, tag, payload=""):
    return {"key": key, "inputs": {"tag": tag, "text": DECOMPOSED, "payload": payload}}


LARGE = row(DECOMPOSED, "positive", "q" * 550000)
SMALL = row("plain", "negative")


class Case:
    def __init__(self, journey, postgres, name, rows):
        self.journey, self.name, self.postgres = journey, name, postgres
        self.cwd = journey.root / name
        self.cwd.mkdir()
        (self.cwd / "cas").mkdir(mode=0o700)
        (self.cwd / "source.py").write_text(SOURCE, encoding="utf-8")
        self.rows(rows)
        if postgres:
            database = f"keyed_{name}"
            journey.sql("postgres", f"CREATE DATABASE {database}")
            self.target, self.env = ["--postgres"], journey.flow_env(database)
        else:
            self.target, self.env = ["--db", "run.sqlite"], journey.env

    def rows(self, rows):
        (self.cwd / "rows.json").write_text(json.dumps(rows, ensure_ascii=False),
                                            encoding="utf-8")

    def args(self, verb, *extra, leaf="leaf", storage=True):
        args = [self.journey.flow, verb]
        if verb in ("run", "resume"):
            args += ["source.py", "--workers", "1"]
            if storage:
                args += ["--artifact-root", "cas"]
            if leaf is not None:
                args += ["--keyed-child", leaf]
        elif verb == "recovery":  # `recovery VERB`
            args.append(extra[0])
            extra = extra[1:]
        return [*args, *self.target, *extra]

    def call(self, verb, *extra, code=0, error=None, **options):
        stdout = self.journey.command(
            f"{self.name}: {verb}", self.args(verb, *extra, **options), cwd=self.cwd,
            env=self.env, code=code, error=error,
        )
        return json.loads(stdout) if code != 2 else None

    def sdk(self, mode):
        python = self.journey.flow.with_name("python")
        backend = "postgres" if self.postgres else "sqlite"
        return json.loads(self.journey.command(
            f"{self.name}: SDK {mode}", [python, "-I", "-B", "-c", SDK, mode, backend],
            cwd=self.cwd, env=self.env,
        ))

    def attempts(self):
        """Each task's attempts in epoch order: (epoch, state)."""
        value = self.call("inspect", "--attempts")
        found = {
            entry["task"]: sorted((a["epoch"], a["state"]) for a in entry["attempts"])
            for entry in value["invocations"]
        }
        return {task: rows for task, rows in found.items() if rows}

    def lines(self, name):
        path = self.cwd / name
        return sorted(path.read_text().splitlines()) if path.exists() else []

    def resolve(self, run, task):
        return self.call(
            "recovery", "resolve", "--run", run, "--task", task, "--epoch", "1",
            "--action", "authorise-repeat", "--risk", RISK, "--actor", "journey",
            "--explanation", "the journey repeats the lost attempt",
        )

    def kill_engine(self, cli):
        """SIGKILL only this CLI's native engine, never its live body."""
        children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
        pids = children.read_text().split()
        require(len(pids) == 1, f"{self.name}: expected one engine child of rflow: {pids}")
        pid = int(pids[0])
        fd = os.pidfd_open(pid)
        try:
            exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
            require(exe.name == "flow-local"
                    and exe.is_relative_to(self.journey.flow.parents[1]),
                    "refusing to signal a process outside the installed engine")
            require(children.read_text().split() == pids, "the engine child changed")
            signal.pidfd_send_signal(fd, signal.SIGKILL)
        finally:
            os.close(fd)
        require(cli.wait() == 137, f"{self.name}: the engine did not die by SIGKILL")

    def lose(self, body):
        """Kill the run's engine while the body named by `lose-BODY` runs,
        then release the orphaned body and wait for it to return."""
        (self.cwd / f"lose-{body}").touch()
        log = (self.cwd / "run.stderr").open("wb")
        cli = subprocess.Popen(self.args("run"), cwd=self.cwd, env=self.env,
                               stdout=subprocess.DEVNULL, stderr=log)
        try:
            while not (self.cwd / "lost.marker").exists():
                require(cli.poll() is None,
                        f"{self.name}: the run exited ({cli.returncode}) before the body waited")
                time.sleep(0.05)
            self.kill_engine(cli)
        finally:
            (self.cwd / "release").touch()
            if cli.poll() is None:
                cli.kill()
            cli.wait()
        while not (self.cwd / "late_return").exists():  # returns once released
            time.sleep(0.01)


def sealed(report, ids=IDS, producer="succeeded"):
    """The run's manifest and the states of its children."""
    keyed = report.get("keyed_children")
    require(keyed is not None and keyed.keys() == {"discover"}
            and keyed["discover"]["template"] == "leaf"
            and keyed["discover"]["children"] == ids, f"keyed children {keyed}")
    tasks = report["tasks"]
    require(tasks.keys() == {"discover", *ids.values()} and report["task_count"] == len(tasks)
            and tasks["discover"]["state"] == producer, f"tasks {report}")
    return {key: tasks[task]["state"] for key, task in ids.items()}


def complete(report, ids=IDS):
    require(report["state"] == "succeeded" and set(sealed(report, ids).values()) <= {"succeeded"},
            f"not complete: {report}")
    tasks = report["tasks"]
    require(tasks[ids[COMPOSED]]["value"] is False and tasks[ids["plain"]]["value"] is None,
            f"child values {tasks}")
    return report


def check_complete(journey, postgres):
    case = Case(journey, postgres, "complete", [LARGE, SMALL])
    report = complete(case.call("run"))
    require(len(set(IDS.values())) == 2, "the two keys share a child")
    once = {"discover": [(1, "succeeded")], **{task: [(1, "succeeded")] for task in IDS.values()}}
    require(case.attempts() == once, f"complete: attempts {case.attempts()}")
    require(case.lines("discovery.log") == ["discover"]
            and case.lines("leaves.log") == ["negative", "positive"], "complete: bodies")
    # A changed live input is never read again.
    case.rows([SMALL])
    require(case.call("resume") == report and case.call("inspect") == report
            and case.sdk("inspect") == report and case.sdk("resume") == report,
            "complete: a settled resume or inspect changed the report")
    require(case.attempts() == once and case.lines("discovery.log") == ["discover"],
            "complete: something ran again")
    # A child is a task of the run to every run command.
    run = report["run"]
    explained = case.call("explain", "--run-id", run, "--task", IDS["plain"])
    require(explained["state"] == "succeeded"
            and [p["task"] for p in explained["predecessors"]] == ["discover"],
            f"complete: explain {explained}")
    # Another leaf, no leaf or another source is another plan.
    for label, options in (("another leaf", {"leaf": "replacement"}), ("no leaf", {"leaf": None})):
        case.call("resume", code=2, error="ENGINE_RESUME_MISMATCH", **options)
    source = case.cwd / "source.py"
    source.write_text(SOURCE + "\n# different bytes\n", encoding="utf-8")
    case.call("resume", code=2, error="ENGINE_RESUME_MISMATCH")
    source.write_text(SOURCE, encoding="utf-8")
    # The stored report needs neither the source nor the artifact root.
    source.rename(case.cwd / "removed-source")
    (case.cwd / "cas").rename(case.cwd / "removed-cas")
    require(case.call("inspect") == report and case.sdk("inspect") == report,
            "complete: inspect needed the source or the artifacts")


def check_reordered(journey, postgres):
    case = Case(journey, postgres, "reordered", [SMALL, {**LARGE, "key": COMPOSED}])
    complete(case.sdk("run"))


def check_stopped(journey, postgres):
    case = Case(journey, postgres, "stopped", [LARGE, SMALL])
    stopped = case.call("run", "--max-attempts", "1", code=1)
    require(set(sealed(stopped).values()) == {"ready"} and stopped["state"] == "active",
            f"stopped: {stopped}")
    require(case.lines("leaves.log") == [] and case.call("inspect") == stopped,
            "stopped: a child ran or inspect differs")
    # The children run from the retained rows: the live input is gone.
    (case.cwd / "rows.json").unlink()
    complete(case.call("resume"))
    require(case.lines("discovery.log") == ["discover"]
            and case.lines("leaves.log") == ["negative", "positive"]
            and case.attempts() == {task: [(1, "succeeded")] for task in ("discover", *IDS.values())},
            f"stopped: {case.attempts()}")


def check_before_seal(journey, postgres):
    case = Case(journey, postgres, "before_seal", [LARGE, SMALL])
    case.lose("discover")
    # The body returned into a dead worker: nothing was accepted or sealed.
    require(case.attempts() == {"discover": [(1, "running")]},
            f"before_seal: attempts after the kill {case.attempts()}")
    held = case.call("resume", code=1)
    require("keyed_children" not in held and held["task_count"] == 1
            and held["tasks"].keys() == {"discover"}
            and held["tasks"]["discover"]["state"] == "held", f"before_seal: {held}")
    holds = case.call("recovery", "list")["holds"]
    require([(h["task"], h["reason"]) for h in holds]
            == [("discover", "prior_dispatch_unresolved")], f"before_seal: holds {holds}")
    require(case.lines("leaves.log") == [], "before_seal: a child ran before any seal")
    # The repeated discovery finds the keys in another order and spelling.
    case.rows([SMALL, {**LARGE, "key": COMPOSED}])
    case.resolve(held["run"], "discover")
    complete(case.call("resume"))
    require(case.attempts() == {
        "discover": [(1, "expired"), (3, "succeeded")],
        **{task: [(1, "succeeded")] for task in IDS.values()},
    }, f"before_seal: attempts {case.attempts()}")
    require(case.lines("discovery.log") == ["discover", "discover"]
            and case.lines("leaves.log") == ["negative", "positive"], "before_seal: bodies")
    require(case.call("recovery", "list")["holds"] == [], "before_seal: a hold is left")


def check_after_seal(journey, postgres):
    case = Case(journey, postgres, "after_seal", [LARGE, SMALL])
    # One worker slot runs the children in task order; lose the first.
    first = min(IDS, key=IDS.get)
    other = next(key for key in IDS if key != first)
    tags = {COMPOSED: "positive", "plain": "negative"}
    case.lose(tags[first])
    require(case.attempts() == {"discover": [(1, "succeeded")], IDS[first]: [(1, "running")]},
            f"after_seal: attempts after the kill {case.attempts()}")
    # The seal survived the process: every child exists, once.
    crashed = case.call("inspect")
    require(sealed(crashed) == {first: "running", other: "ready"}, f"after_seal: {crashed}")
    # Recovery never rediscovers: the live input is gone.
    (case.cwd / "rows.json").unlink()
    held = case.call("resume", code=1)
    require(sealed(held) == {first: "held", other: "succeeded"}, f"after_seal: {held}")
    holds = case.call("recovery", "list")["holds"]
    require([h["task"] for h in holds] == [IDS[first]], f"after_seal: holds {holds}")
    case.resolve(held["run"], IDS[first])
    complete(case.call("resume"))
    require(case.attempts() == {
        "discover": [(1, "succeeded")],
        IDS[first]: [(1, "expired"), (3, "succeeded")],
        IDS[other]: [(1, "succeeded")],
    }, f"after_seal: attempts {case.attempts()}")
    require(case.lines("discovery.log") == ["discover"]
            and case.lines("leaves.log") == sorted([tags[first], tags[first], tags[other]]),
            "after_seal: bodies")


def check_empty_and_invalid(journey, postgres):
    empty = Case(journey, postgres, "empty", [])
    report = empty.call("run")
    require(report["state"] == "succeeded" and sealed(report, ids={}) == {}
            and report == empty.sdk("inspect") and empty.lines("leaves.log") == [],
            f"empty: {report}")
    for name, rows in (
        ("collision", [SMALL, row(COMPOSED, "negative"), row(DECOMPOSED, "negative")]),
        ("argument", [SMALL, {"key": "bad", "inputs": {"tag": "negative"}}]),
        ("shape", {"key": "plain"}),
        ("count", [{"key": str(index), "inputs": SMALL["inputs"]} for index in range(1025)]),
    ):
        case = Case(journey, postgres, name, rows)
        failed = case.call("run", code=1)
        task = failed["tasks"]["discover"]
        require(failed["state"] == "failed" and failed["tasks"].keys() == {"discover"}
                and task["state"] == "failed" and task["failure_class"] == "expansion_invalid"
                and "keyed_children" not in failed, f"{name}: {failed}")
        # A failed producer is settled: valid rows afterwards expand nothing.
        case.rows([SMALL])
        require(case.call("resume", code=1) == failed and case.sdk("inspect") == failed
                and case.lines("discovery.log") == ["discover"]
                and case.lines("leaves.log") == [], f"{name}: the failed run changed")


def check_refused(journey, postgres):
    case = Case(journey, postgres, "refused", [SMALL])
    case.call("run", code=2, error="plain Python leaf", leaf="not-a-leaf")
    (case.cwd / "tasks.py").write_text(
        SOURCE.replace("from rflow.local import task\n", "").replace(
            '@task(output_codec={"id": "json", "max_bytes": 1048576})\n', ""),
        encoding="utf-8",
    )
    (case.cwd / "dag.yaml").write_text(YAML_MANIFEST, encoding="utf-8")
    journey.command(
        "refused: yaml run",
        [journey.flow, "run", "tasks.py", "--yaml", "dag.yaml", *case.target,
         "--artifact-root", "cas", "--keyed-child", "leaf"],
        cwd=case.cwd, env=case.env, code=2,
        error="rflow: plan: KEYED_CHILD_REQUEST_SCOPE: keyed_child requires an unconfigured "
              "Python source and no expected incarnation;",
    )
    require(not (case.cwd / "run.sqlite").exists() and case.lines("discovery.log") == [],
            "refused: a refused run wrote or ran something")


CASES = (check_complete, check_reordered, check_stopped, check_before_seal, check_after_seal,
         check_empty_and_invalid, check_refused)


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
        with tempfile.TemporaryDirectory(prefix="rf-keyed-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            server = journey.server(args.image, persistent=True) if args.postgres else nullcontext()
            with server:
                for check in CASES:
                    check(journey, args.postgres)
                    print(f"{backend} {check.__name__[6:]}: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed engine keyed children ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine keyed children ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
