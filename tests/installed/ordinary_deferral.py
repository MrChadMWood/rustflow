"""Run the authored scalar checkpoint lifecycle from an exact stock wheel.

``--reentry`` instead kills the installed engine during an unconfigured SQLite
checkpoint: a lost continuation is held by default and re-enters its committed
checkpoint under ``loss_policy="retry_safe"``; a lost first segment, which has
no committed checkpoint, stays held either way.

The re-entry cases lose the runner that deferred: the first segment defers for
1 ms, so that runner still has the independent task to dispatch when it
commits the deferral and then dispatches the due continuation itself. No
wall-clock window decides whether it ends first (a longer delay lets a loaded
host finish the independent task after the wake, and the runner then blocks in
a continuation the case never releases). The `run` report of a deferral with
independent work is the lifecycle lane's subject.
"""

import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile

from local_preview import ROOT, require
from ordinary_resume import lose_runner
from ordinary_retry import install_sqlite_venv

CHECKPOINT = b'{"cursor":7}'
SOURCE = """
from pathlib import Path
from time import sleep
from rflow.local import defer, task

def lose():
    # Held until the journey has killed the runner; no time budget of its own.
    while not Path("release").is_file():
        sleep(0.01)
    Path("late_return.effect").write_bytes(b"once\\n")

@task(deferral="checkpoint_v1"OPTION)
def poll(*, checkpoint):
    if checkpoint is None:
        with Path("first.effect").open("ab") as calls:
            calls.write(b"once\\n")
        FIRST
        return defer(delay_ms=1, checkpoint=b'{"cursor":7}')
    assert checkpoint == b'{"cursor":7}'
    with Path("poll.effect").open("ab") as calls:
        calls.write(b"once\\n")
    CONTINUATION
    return 42

@task(inputs={"left": "poll", "right": "poll"}, after=["z_independent"])
def dependent(left, right):
    assert left == right == 42
    with Path("dependent.effect").open("ab") as calls:
        calls.write(b"once\\n")
    return None

@task
def z_independent():
    return False
"""
# The first continuation is lost inside its body; a re-entry completes.
LOSE_ONCE = """if Path("lost.effect").exists():
        return 42
    Path("lost.effect").write_bytes(b"once\\n")
    lose()"""


class Case:
    def __init__(self, root, flow, env, name, *, retry_safe, first="pass", continuation=LOSE_ONCE):
        self.flow, self.env = flow, env
        self.cwd = root / name
        self.cwd.mkdir()
        self.db = self.cwd / "native.sqlite"
        self.source = self.cwd / "dag.py"
        option = ', loss_policy="retry_safe"' if retry_safe else ""
        self.source.write_text(
            SOURCE.replace("OPTION", option).replace("FIRST", first)
            .replace("CONTINUATION", continuation),
            encoding="utf-8",
        )

    def args(self, verb):
        if verb == "inspect":
            return [self.flow, verb, "--db", self.db]
        return [self.flow, verb, self.source, "--db", self.db, "--workers", "1"]

    def call(self, verb, code=0):
        result = subprocess.run(self.args(verb), cwd=self.cwd, env=self.env,
                                capture_output=True)
        require(result.returncode == code,
                f"{verb} returned {result.returncode}, expected {code}: {result.stderr!r}")
        return json.loads(result.stdout)["tasks"]

    def read(self, sql):
        with sqlite3.connect(f"file:{self.db}?mode=ro", uri=True) as db:
            return db.execute(sql).fetchall()

    def attempts(self):
        return self.read("SELECT epoch, state, id FROM attempt WHERE task = 'poll' ORDER BY epoch")

    def checkpoint(self):
        return self.read("SELECT checkpoint, eligible_at_ms FROM ordinary_deferral")

    def continuation_claimed_at(self):
        [(claimed,)] = self.read(
            "SELECT claimed_at_ms FROM attempt_lifecycle JOIN attempt ON attempt = id"
            " WHERE task = 'poll' AND epoch = 2")
        return claimed

    def effects(self):
        return {path.stem: path.read_bytes().count(b"once\n")
                for path in sorted(self.cwd.glob("*.effect"))}

    def lose(self, held_task, before_loss, verb="resume"):
        lose_runner(self.args(verb), self.cwd, self.env, self.flow, before_loss,
                    held_task=held_task)

    def lose_continuation(self, before_loss=lambda: None):
        """Lose the runner that deferred, inside the continuation it dispatched.

        While that runner is held there, the first segment has ended deferred
        with the committed checkpoint, the continuation was dispatched once at
        or after its wake, and the dependent has not run.
        """
        def deferred():
            [(stored, eligible)] = self.checkpoint()
            require(stored == CHECKPOINT, "the committed checkpoint changed")
            require([row[:2] for row in self.attempts()] == [(1, "deferred"), (2, "dispatch")],
                    "the continuation was not dispatched once after a deferred first segment")
            require(self.continuation_claimed_at() >= eligible,
                    "the continuation was dispatched before its wake")
            require(not (self.cwd / "dependent.effect").exists(), "dependent ran early")
            before_loss()

        self.lose("poll", deferred, "run")


def check_reentry(case):
    """A lost continuation of the RetrySafe root re-enters its checkpoint."""
    writer = []

    def before_loss():
        require(case.read("SELECT task FROM reentry_root") == [("poll",)],
                "the unconfigured re-entry root was not recorded with the plan")
        writer.extend(case.attempts()[:1])

    case.lose_continuation(before_loss)
    [writer] = writer
    first, lost = case.attempts()
    require(first == writer and lost[:2] == (2, "dispatch"), "the lost lease changed")
    # The replacement waits out the lost lease, fences it and re-enters.
    resumed = case.call("resume")
    require(resumed["poll"]["value"] == 42 and resumed["dependent"]["value"] is None,
            f"re-entry did not finish the graph: {resumed}")
    first, expired, reentered = case.attempts()
    require(first == writer and expired == (2, "expired", lost[2]), "the lost fence was not expired")
    require(reentered[:2] == (3, "accepted") and reentered[2] not in (writer[2], lost[2]),
            "the re-entry did not run on a new fence")
    require(case.read("SELECT count(*) FROM accepted WHERE task = 'poll'") == [(1,)],
            "the root was not accepted exactly once")
    require([row[0] for row in case.checkpoint()] == [CHECKPOINT], "the checkpoint changed")
    require(case.effects() == {"dependent": 1, "first": 1, "late_return": 1, "lost": 1, "poll": 2},
            f"unexpected effects: {case.effects()}")
    # Exact replay changes nothing; passive inspection needs no source.
    require(case.call("resume") == resumed, "exact resume changed the report")
    require(case.attempts() == [first, expired, reentered], "exact resume dispatched again")
    hidden = case.source.with_suffix(".hidden")
    case.source.rename(hidden)
    require(case.call("inspect") == resumed, "passive inspection changed")
    hidden.rename(case.source)
    print("SQLite unconfigured re-entry: epoch 2 expired, epoch 3 accepted once", flush=True)


def check_default_hold(case):
    """Without the declaration the lost continuation stays held."""
    case.lose_continuation()
    held = case.call("resume", 1)
    require(held["poll"] == {"status": "held"} and held["dependent"] == {"status": "blocked"},
            f"default Hold did not hold the lost continuation: {held}")
    require([row[:2] for row in case.attempts()] == [(1, "deferred"), (2, "held")],
            "the lost continuation was re-entered under Hold")
    require(case.read("SELECT count(*) FROM reentry_root") == [(0,)],
            "a Hold root was recorded for re-entry")
    require(case.effects() == {"first": 1, "late_return": 1, "poll": 1},
            f"unexpected effects: {case.effects()}")


def check_first_segment_held(case):
    """A lost first segment has no committed checkpoint: it is never restarted."""
    def before_loss():
        require([row[:2] for row in case.attempts()] == [(1, "dispatch")],
                "the first segment was not dispatched once")

    case.lose("first", before_loss, "run")
    held = case.call("resume", 1)
    require(held["poll"] == {"status": "held"}, f"the lost first segment was not held: {held}")
    require([row[:2] for row in case.attempts()] == [(1, "held")],
            "the lost first segment was restarted")
    require(case.checkpoint() == [], "a checkpoint appeared without a deferral")
    require(case.effects() == {"first": 1, "late_return": 1},
            f"unexpected effects: {case.effects()}")
    require(case.call("resume", 1) == held, "a second resume changed the held root")


def reentry(root, flow, env):
    check_reentry(Case(root, flow, env, "reentry", retry_safe=True))
    check_default_hold(Case(root, flow, env, "hold", retry_safe=False,
                            continuation="lose()"))
    check_first_segment_held(Case(root, flow, env, "first", retry_safe=True, first="lose()",
                                  continuation="pass"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--reentry", action="store_true",
                        help="kill the engine in an unconfigured SQLite checkpoint")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    require(wheel.is_file() and wheel.suffix == ".whl", "expected a stock wheel file")
    with tempfile.TemporaryDirectory(prefix="rf-ordinary-deferral-") as directory:
        root = Path(directory)
        flow, env = install_sqlite_venv(root, wheel)
        if args.reentry:
            reentry(root, flow, env)
            return
        subprocess.run(
            [flow.with_name("python"), "-IB", ROOT / "tools/tests/ordinary_deferral_lifecycle.py", "-v"],
            cwd=root,
            env={**env, "RF_DEFERRAL_WHEEL": str(wheel)},
            check=True,
        )


if __name__ == "__main__":
    main()
