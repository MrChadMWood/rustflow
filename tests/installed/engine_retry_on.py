"""Retry on named exception types (``retry={"on": [...]}``), from an exact wheel.

    python3 -B tests/installed/engine_retry_on.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. Each case writes one DAG and runs it
with the installed ``rflow run FILE`` on a fresh SQLite database or
(``--postgres``) a fresh database of a disposable socket-only PostgreSQL 16
server, one worker slot:

- ``listed``: ``fetch`` declares ``retry={"delay_ms": 1, "max_retries": 2,
  "on": ["ConnectionError", "json.JSONDecodeError"]}``. Its first attempt
  raises ``ConnectionResetError`` (a subclass of a listed builtin) from a
  nested call, its second ``json.JSONDecodeError`` (a re-export of
  ``json.decoder.JSONDecodeError``), its third returns. One run settles:
  three attempts, two retries used, and ``use`` reads the value;
- ``unlisted``: ``parse`` declares the same policy and raises ``ValueError``.
  The run fails on its first attempt, its failure names ``ValueError`` and
  not the exception's text, its dependant is ``upstream_failed``, and a
  resume runs nothing again;
- ``held``: ``producer`` lists ``Exception``, the widest name, and its
  engine is SIGKILLed while the first attempt runs
  (``engine_loss_policy.Case.lose``). The lost attempt is no raised
  exception: ``rflow resume`` holds it for an operator, the independent task
  succeeds and nothing runs again.

Every wait polls a condition bounded by the process that can make it true.
"""

import argparse
import os
import shutil
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path

from engine_loss_policy import Case, dag
from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "retry on named exception types",
    "interpreters": "release",
    "summary": (
        "the Python worker classifies a raised exception whose class or a base class a "
        "task's `retry` `on` list names as retryable, and any other as a final failure named "
        "by its class; the engine spends the retry budget on SQLite and PostgreSQL, and a "
        "lost attempt is still held, driven through installed `rflow run` and `resume`."
    ),
    "lanes": {"engine_retry_on": (), "postgres-engine_retry_on": ("--postgres",)},
}

POLICY = '{"delay_ms": 1, "max_retries": 2, "on": ["ConnectionError", "json.JSONDecodeError"]}'

LISTED = f"""\
import json
from pathlib import Path

from rflow.local import task


def attempt(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")
    return Path(name + ".effect").read_bytes().count(b"once\\n")


def connect():
    raise ConnectionResetError("reset by peer")


@task(retry={POLICY})
def fetch():
    number = attempt("fetch")
    if number == 1:
        connect()
    if number == 2:
        json.loads("{{")
    return 7


@task(inputs={{"value": "fetch"}})
def use(value):
    attempt("use")
    return value + 1
"""

UNLISTED = f"""\
from pathlib import Path

from rflow.local import task


@task(retry={POLICY})
def parse():
    with Path("parse.effect").open("ab") as effects:
        effects.write(b"once\\n")
    raise ValueError("token=hunter2 rejected")


@task(inputs={{"value": "parse"}})
def use(value):
    Path("use.effect").touch()
    return value
"""


def check_listed(journey, postgres):
    case = Case(journey, postgres, "listed", LISTED)
    report = case.call("run")
    tasks = report["tasks"]
    require(report["state"] == "succeeded" and tasks["fetch"]["value"] == 7
            and tasks["use"]["value"] == 8, f"listed: {report}")
    require((tasks["fetch"]["attempts"], tasks["fetch"]["retries_used"]) == (3, 2),
            f"listed: fetch {tasks['fetch']}")
    require(case.effects() == {"fetch": 3, "use": 1}, f"listed: effects {case.effects()}")
    attempts = case.attempts()["fetch"]
    require([row[:2] for row in attempts] == [(1, "failed"), (2, "failed"), (3, "succeeded")],
            f"listed: attempts {attempts}")


def check_unlisted(journey, postgres):
    case = Case(journey, postgres, "unlisted", UNLISTED)
    report = case.call("run", code=1)
    parse = report["tasks"]["parse"]
    require(parse["state"] == "failed" and parse["attempts"] == 1
            and parse.get("retries_used", 0) == 0 and "eligible_at_ms" not in parse,
            f"unlisted: {parse}")
    message = parse["failure_message"]
    require(parse["failure_class"] == "task" and "ValueError" in message
            and "hunter2" not in message, f"unlisted: failure {parse}")
    require(report["tasks"]["use"]["state"] == "upstream_failed", f"unlisted: {report}")
    require(case.call("resume", code=1)["tasks"] == report["tasks"],
            "unlisted: a resume changed the failed run")
    require((case.cwd / "parse.effect").read_bytes() == b"once\n"
            and not (case.cwd / "use.effect").exists(), "unlisted: a task ran again")


def check_held(journey, postgres):
    case = Case(journey, postgres, "held",
                dag(', retry={"delay_ms": 1, "max_retries": 3, "on": ["Exception"]}'))
    lost = case.lose()
    report = case.call("resume", code=1)
    tasks = report["tasks"]
    require(tasks["producer"]["state"] == "held" and tasks["consumer"]["state"] == "waiting"
            and tasks["z_independent"]["value"] == 42, f"held: {report}")
    attempts = case.attempts()
    require([row[:2] for row in attempts["producer"]] == [(1, "held")]
            and attempts["producer"][0][4] == lost["producer"][0][4]
            and "consumer" not in attempts, f"held: attempts {attempts}")
    holds = case.call("recovery", "list")["holds"]
    require([(h["task"], h["reason"]) for h in holds] == [("producer", "prior_dispatch_unresolved")],
            f"held: recovery list {holds}")
    require(case.effects() == {"a_seed": 1, "late_return": 1, "producer": 1,
                               "z_independent": 1}, f"held: effects {case.effects()}")
    require(case.call("resume", code=1)["tasks"] == tasks, "held: a further resume changed it")


CASES = (check_listed, check_unlisted, check_held)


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
        with tempfile.TemporaryDirectory(prefix="rf-retry-on-") as temp:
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
        print(f"FAIL installed retry on named exceptions ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed retry on named exceptions ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
