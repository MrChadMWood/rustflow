"""Prove one stock Python checkpoint root on dedicated PostgreSQL Unix sockets."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
from time import monotonic, sleep, time_ns
import tempfile

from local_preview import ROOT, require
from ordinary_resume import lose_runner
from postgres_preview import Journey, _hold_worker_commit_ready
from preview_matrix import POSTGRES_IMAGE


CHECKPOINT_HEX = b'{"cursor":7}'.hex()
SOURCE = """
from pathlib import Path
from time import monotonic, sleep
from flow_sdk.local import defer, task

@task(deferral="checkpoint_v1"CUTOFF_OPTION)
def poll(*, checkpoint):
    if checkpoint is None:
        with Path("first.effect").open("ab") as calls:
            calls.write(b"once\\n")
        return defer(delay_ms=DELAY_MS, checkpoint=b'{"cursor":7}')
    assert checkpoint == b'{"cursor":7}'
    with Path("poll.effect").open("ab") as calls:
        calls.write(b"once\\n")
    CONTINUATION
    return 42

@task(inputs={"left": "poll", "right": "poll"}, after=["z_independent"])
def dependent(left, right):
    assert left == right == 42
    return None

@task
def z_independent():
    return False
"""
LOSS = """until = monotonic() + 4
    while not Path("release").is_file():
        assert monotonic() < until
        sleep(0.01)
    Path("late_return.effect").write_bytes(b"once\\n")"""


def now_ms():
    return time_ns() // 1_000_000


def wait_for(timestamp):
    until = monotonic() + 15
    while now_ms() < timestamp + 10:
        assert monotonic() < until
        sleep(0.01)


class Case:
    def __init__(self, pg, db, *, delay=3000, budget=14000, continuation="pass"):
        self.pg, self.db = pg, db
        self.cwd = pg.root / db
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.cutoff = None if budget is None else now_ms() + budget
        self.source.write_text(
            SOURCE.replace("CUTOFF_OPTION", "" if self.cutoff is None else
                           f", deadline_at_ms={self.cutoff}")
            .replace("DELAY_MS", str(delay)).replace("CONTINUATION", continuation),
            encoding="utf-8",
        )
        pg.sql("postgres", f"CREATE DATABASE {db}")
        self.env = pg.flow_env(db)

    def args(self, verb):
        return [self.pg.flow, verb, self.source, "--postgres", "--workers", "1"]

    def call(self, verb, code=0, *, env=None):
        args = (self.args(verb) if verb in ("run", "resume") else
                [self.pg.flow, verb, "--postgres"])
        raw = self.pg.command(verb, args, cwd=self.cwd, env=env or self.env, code=code)
        if code == 2:
            assert not raw
            return None
        return json.loads(raw)["tasks"]

    def sql(self, statement):
        return self.pg.sql(self.db, statement).strip()

    def checkpoint(self):
        return json.loads(self.sql("""
            SELECT json_build_array(attempt, deferred_at_ms, delay_ms, eligible_at_ms,
                                    encode(checkpoint, 'hex'), digest)
            FROM flow_native_v1.ordinary_deferral
        """))

    def attempts(self):
        return json.loads(self.sql("""
            SELECT json_agg(json_build_array(id, epoch, worker, deadline_ms, state,
                            retry_recorded_ms, retry_eligible_ms) ORDER BY epoch)
              FROM flow_native_v1.attempt WHERE task='poll'
        """))

    def deferred(self):
        evidence = self.checkpoint()
        [writer] = self.attempts()
        assert evidence[0] == writer[0] and writer[1] == 1
        assert writer[4:] == ["deferred", None, None]
        if self.cutoff is None:
            assert writer[3] > evidence[1]
        else:
            assert writer[3] == self.cutoff
        assert evidence[3] == evidence[1] + evidence[2]
        assert evidence[4] == CHECKPOINT_HEX
        assert self.call("inspect")["poll"] == {
            "status": "deferred", "eligible_at_ms": evidence[3],
        }
        return evidence, writer


def check_reopen(pg):
    case = Case(pg, "checkpoint_race")
    first = case.call("run", 1)
    evidence, writer = case.deferred()
    assert first["dependent"] == {"status": "pending"}
    assert first["z_independent"]["value"] is False
    native_before = pg.snapshot(case.db)
    hidden = case.source.with_suffix(".hidden")
    case.source.rename(hidden)
    assert case.call("inspect") == first
    hidden.rename(case.source)
    assert now_ms() < evidence[3]
    assert case.call("resume", 1) == first
    authored = case.source.read_text()
    case.source.write_text(authored.replace("return 42", "return 99"))
    case.call("resume", 2)
    case.source.write_text(authored.replace('@task(deferral=', '@task(retry={"delay_ms": 1}, deferral='))
    case.call("resume", 2)
    assert pg.snapshot(case.db) == native_before
    case.source.write_text(authored)
    wait_for(evidence[3])
    with ThreadPoolExecutor(max_workers=2) as contenders:
        reports = list(contenders.map(lambda _: case.call("resume"), range(2)))
    assert reports[0] == reports[1]
    assert reports[0]["poll"]["value"] == 42 and reports[0]["dependent"]["value"] is None
    old, successor = case.attempts()
    assert old == writer
    assert successor[0] != writer[0] and successor[2] != writer[2]
    assert successor[1] == 2 and successor[3:] == [case.cutoff, "complete", None, None]
    assert case.checkpoint() == evidence
    for task in ("first", "poll"):
        assert (case.cwd / f"{task}.effect").read_bytes() == b"once\n"
    assert not case.sql("""
        SELECT 1 FROM flow_native_v1.attempt WHERE retry_recorded_ms IS NOT NULL
    """)
    assert case.call("resume") == reports[0]
    assert case.attempts() == [old, successor]
    case.sql("ALTER TABLE flow_native_v1.invocation RENAME CONSTRAINT invocation_state_v4 TO invocation_state_v3")
    case.call("inspect", 2)
    case.call("resume", 2)


def check_committed_reply_loss(pg):
    case = Case(pg, "checkpoint_ack_loss", delay=1200, budget=None)
    with _hold_worker_commit_ready(pg, "acceptance") as (directory, ready, retired):
        case.call("run", 2, env=pg.flow_env(case.db, address=f"host='{directory}'"))
        require(ready.is_set() and retired.wait(1), "original deferral ACK was not lost")
    evidence, writer = case.deferred()
    assert (case.cwd / "first.effect").read_bytes() == b"once\n"
    wait_for(evidence[3])
    resumed = case.call("resume")
    assert resumed["poll"]["value"] == 42 and resumed["z_independent"]["value"] is False
    first, continuation = case.attempts()
    assert first == writer and continuation[1] == 2
    assert case.checkpoint() == evidence
    assert (case.cwd / "first.effect").read_bytes() == b"once\n"


def check_loss_cutoff_and_cancel(pg):
    case = Case(pg, "checkpoint_worker_loss", delay=500, budget=5500, continuation=LOSS)
    assert case.call("run", 1)["z_independent"]["value"] is False
    evidence, writer = case.deferred()
    wait_for(evidence[3])

    def before_loss():
        [first, active] = case.attempts()
        assert first == writer and active[3:] == [case.cutoff, "active", None, None]

    lose_runner(case.args("resume"), case.cwd, case.env, pg.flow, before_loss, held_task="poll")
    wait_for(case.cutoff)
    held = case.call("inspect")
    assert held["poll"] == {"status": "held"}
    assert held["dependent"] == {"status": "blocked"}
    assert case.call("resume", 1) == held
    first, stopped = case.attempts()
    assert first == writer and stopped[1] == 2
    assert stopped[3:] == [case.cutoff, "held", None, None]
    assert case.checkpoint() == evidence
    assert (case.cwd / "poll.effect").read_bytes() == b"once\n"

    missed = Case(pg, "checkpoint_missed_cutoff", delay=700, budget=2200)
    missed.call("run", 1)
    evidence, writer = missed.deferred()
    wait_for(missed.cutoff)
    assert missed.call("resume", 1)["poll"] == {
        "status": "deadline_expired", "deadline_at_ms": missed.cutoff,
    }
    assert missed.attempts() == [writer] and missed.checkpoint() == evidence

    waiting = Case(pg, "checkpoint_cancel")
    waiting.call("run", 1)
    evidence, writer = waiting.deferred()
    pg.command("cancel waiting", [pg.flow, "cancel", "poll", "--postgres"],
               cwd=waiting.cwd, env=waiting.env)
    assert waiting.call("resume", 1)["poll"] == {"status": "cancelled"}
    assert waiting.attempts() == [writer] and waiting.checkpoint() == evidence
    inc = waiting.sql("SELECT incarnation FROM flow_native_v1.deployment")
    waiting.sql("UPDATE flow_native_v1.deployment SET active=false")
    before = pg.snapshot(waiting.db)
    for verb in ("recovery-validate", "recovery-activate"):
        pg.command("restore refused", [pg.flow, verb, "--postgres", "--expect-incarnation", inc],
                   cwd=waiting.cwd, env=waiting.env, code=2)
    assert pg.snapshot(waiting.db) == before


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a matching external wheel and cached PostgreSQL 16.4 image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-checkpoint-") as directory:
        pg = Journey(Path(directory), Path(docker))
        pg.install(wheel)
        with pg.server(args.image) as version:
            check_reopen(pg)
            check_committed_reply_loss(pg)
            check_loss_cutoff_and_cancel(pg)
    print(f"PASS PostgreSQL {version} authored checkpoint: {wheel}")


if __name__ == "__main__":
    main()
