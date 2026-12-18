"""Prove one stock authored checkpoint root on dedicated PostgreSQL Unix sockets."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from select import select
import shutil
import subprocess
from time import monotonic, sleep, time_ns
import tempfile

from local_preview import ROOT, require
from ordinary_recovery import copy_postgres
from ordinary_resume import lose_runner
from postgres_preview import Journey, _hold_worker_commit_ready
from preview_matrix import POSTGRES_IMAGE


CHECKPOINT_HEX = b'{"cursor":7}'.hex()
# A withheld acknowledgement is abandoned only after one control exchange
# budget: lease/7, 5 s for the 35 s lease (lease.rs `exchange_budget`). The
# writer then reads its exact deferral back and the run ends shortly after.
EXCHANGE_BUDGET_S = 5
# The placed journey's early replacement must resume before the checkpoint is
# due. Its original 6 s delay assumed lost-ACK detection within the former
# 0.9 s budget; keep that margin on top of the lease-derived budget.
PLACED_DELAY_MS = 6000 + EXCHANGE_BUDGET_S * 1000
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
# The first continuation is lost inside its body; the re-entry completes.
REENTRY = """if Path("lost.effect").exists():
        return 42
    Path("lost.effect").write_bytes(b"once\\n")
    """ + LOSS


def now_ms():
    return time_ns() // 1_000_000


def wait_for(timestamp):
    until = monotonic() + 15
    while now_ms() < timestamp + 10:
        assert monotonic() < until
        sleep(0.01)


class Case:
    def __init__(self, pg, db, *, delay=3000, budget=14000, continuation="pass",
                 placed=False, yaml=False, option=""):
        self.pg, self.db = pg, db
        self.cwd = pg.root / db
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.placement = self.cwd / "placement.json" if placed else None
        self.manifest = self.cwd / "dag.yaml" if yaml else None
        self.cutoff = None if budget is None else now_ms() + budget
        source = (
            SOURCE.replace("CUTOFF_OPTION", ("" if self.cutoff is None else
                           f", deadline_at_ms={self.cutoff}") + option)
            .replace("DELAY_MS", str(delay)).replace("CONTINUATION", continuation)
        )
        if self.manifest is not None:
            source = "\n".join(line for line in source.split("\n") if not line.startswith("@task"))
            source = source.replace("import defer, task", "import defer")
            manifest = """schema_version: 1
dag_id: checkpoint
producers:
  poll:
    callable: tasks.poll
    deferral: checkpoint_v1
  dependent:
    callable: tasks.dependent
    inputs:
      left: {task: poll, output: result}
      right: {task: poll, output: result}
    after: [z_independent]
  z_independent:
    callable: tasks.z_independent
"""
            if self.cutoff is not None:
                manifest = manifest.replace("    deferral: checkpoint_v1\n",
                                            f"    deferral: checkpoint_v1\n    deadline_at_ms: {self.cutoff}\n")
            self.manifest.write_text(manifest, encoding="utf-8")
        self.source.write_text(source, encoding="utf-8")
        pg.sql("postgres", f"CREATE DATABASE {db}")
        self.env = pg.flow_env(db)

    def args(self, verb):
        workers = ["--workers", "1"] if self.placement is None else ["--placement", self.placement]
        yaml = [] if self.manifest is None else ["--yaml", self.manifest]
        return [self.pg.flow, verb, self.source, "--postgres", *workers, *yaml]

    def refuse_retry(self):
        if self.manifest is None:
            path = self.source
            change = lambda text: text.replace('@task(deferral=', '@task(retry={"delay_ms": 1}, deferral=')
        else:
            path = self.manifest
            change = lambda text: text.replace("    deferral:", "    retry: {delay_ms: 1}\n    deferral:")
        exact = path.read_text()
        path.write_text(change(exact))
        self.call("resume", 2)
        path.write_text(exact)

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

    def recovery(self, action, expected=None, *, db=None, code=0):
        args = [self.pg.flow, f"recovery-{action}", "--postgres"]
        if expected is not None:
            args.extend(("--expect-incarnation", expected))
        output = self.pg.command(action, args, cwd=self.cwd, env=self.pg.flow_env(db or self.db),
                                 code=code)
        if code == 2:
            assert not output
            return None
        return json.loads(output)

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


def check_reopen(pg, *, yaml=False):
    case = Case(pg, "checkpoint_race", yaml=yaml)
    first = case.call("run", 1)
    evidence, writer = case.deferred()
    assert first["dependent"] == {"status": "pending"}
    assert first["z_independent"]["value"] is False
    native_before = pg.snapshot(case.db)
    # Deactivating a waiting cut is allowed and is exercised, with its copy,
    # validation and activation, by ordinary_checkpoint_restore.py.
    hidden = case.source.with_suffix(".hidden")
    case.source.rename(hidden)
    assert case.call("inspect") == first
    hidden.rename(case.source)
    assert now_ms() < evidence[3]
    assert case.call("resume", 1) == first
    authored = case.source.read_text()
    case.source.write_text(authored.replace("return 42", "return 99"))
    case.call("resume", 2)
    case.source.write_text(authored)
    case.refuse_retry()
    if case.manifest is not None:
        manifest = case.manifest.read_text()
        case.manifest.write_text(manifest + "# crossed manifest\n")
        case.call("resume", 2)
        case.manifest.write_text(manifest)
    assert pg.snapshot(case.db) == native_before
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
    case.sql("ALTER TABLE flow_native_v1.invocation RENAME CONSTRAINT invocation_state_v3 TO invocation_state_v4")
    check_passive_copy(case, reports[0])


def lost_ack_run(case, code):
    """Run with the writer's deferral ACK withheld; bound how long detection takes."""
    withheld = []
    with _hold_worker_commit_ready(case.pg, "acceptance",
                                   before_reply=lambda: withheld.append(monotonic())) as (
            directory, ready, retired):
        start = monotonic()
        report = case.call("run", code, env=case.pg.flow_env(case.db, address=f"host='{directory}'"))
        ended = monotonic()
        require(ready.is_set() and retired.wait(1), "original deferral ACK was not lost")
    detection, total = ended - withheld[0], ended - start
    print(f"lost deferral ACK: run {total:.2f} s, {detection:.2f} s after the withheld reply",
          flush=True)
    # The writer waits out one exchange budget, not a lease or a fixed sleep.
    require(EXCHANGE_BUDGET_S - 0.5 <= detection < EXCHANGE_BUDGET_S + 2.5,
            f"lost-ACK detection took {detection:.2f} s, not one {EXCHANGE_BUDGET_S} s exchange budget")
    require(total < EXCHANGE_BUDGET_S + 3.5, f"the lost-ACK run took {total:.2f} s")
    return report


def check_committed_reply_loss(pg):
    case = Case(pg, "checkpoint_ack_loss", delay=1200, budget=None)
    lost_ack_run(case, 2)
    evidence, writer = case.deferred()
    assert (case.cwd / "first.effect").read_bytes() == b"once\n"
    wait_for(evidence[3])
    resumed = case.call("resume")
    assert resumed["poll"]["value"] == 42 and resumed["z_independent"]["value"] is False
    first, continuation = case.attempts()
    assert first == writer and continuation[1] == 2
    assert case.checkpoint() == evidence
    assert (case.cwd / "first.effect").read_bytes() == b"once\n"


def check_loss_cutoff_and_cancel(pg, *, yaml=False):
    case = Case(pg, "checkpoint_worker_loss", delay=500, budget=5500, continuation=LOSS, yaml=yaml)
    assert case.call("run", 1)["z_independent"]["value"] is False
    evidence, writer = case.deferred()
    wait_for(evidence[3])

    def before_loss():
        [first, active] = case.attempts()
        assert first == writer and active[3:] == [case.cutoff, "active", None, None]
        inc = case.sql("SELECT incarnation FROM flow_native_v1.deployment")
        case.recovery("deactivate", inc, code=2)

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
    inc = case.sql("SELECT incarnation FROM flow_native_v1.deployment")
    case.recovery("deactivate", inc, code=2)

    missed = Case(pg, "checkpoint_missed_cutoff", delay=700, budget=2200, yaml=yaml)
    missed.call("run", 1)
    evidence, writer = missed.deferred()
    wait_for(missed.cutoff)
    assert missed.call("resume", 1)["poll"] == {
        "status": "deadline_expired", "deadline_at_ms": missed.cutoff,
    }
    assert missed.attempts() == [writer] and missed.checkpoint() == evidence

    waiting = Case(pg, "checkpoint_cancel", yaml=yaml)
    waiting.call("run", 1)
    evidence, writer = waiting.deferred()
    pg.command("cancel waiting", [pg.flow, "cancel", "poll", "--postgres"],
               cwd=waiting.cwd, env=waiting.env)
    assert waiting.call("resume", 1)["poll"] == {"status": "cancelled"}
    assert waiting.attempts() == [writer] and waiting.checkpoint() == evidence
    inc = waiting.sql("SELECT incarnation FROM flow_native_v1.deployment")
    waiting.sql("UPDATE flow_native_v1.deployment SET active=false")
    before = pg.snapshot(waiting.db)
    for verb in ("recovery-copy", "recovery-validate", "recovery-activate"):
        pg.command("restore refused", [pg.flow, verb, "--postgres", "--expect-incarnation", inc],
                   cwd=waiting.cwd, env=waiting.env, code=2)
    assert pg.snapshot(waiting.db) == before


def check_reentry(pg):
    """A lost continuation of a retry-safe root re-enters its checkpoint once."""
    case = Case(pg, "checkpoint_reentry", delay=3000, budget=None, continuation=REENTRY,
                option=', loss_policy="retry_safe"')
    assert case.call("run", 1)["z_independent"]["value"] is False
    evidence, writer = case.deferred()
    assert case.sql("SELECT retry_safe FROM flow_native_v1.invocation WHERE task='poll'") == "t"
    wait_for(evidence[3])

    def before_loss():
        [first, active] = case.attempts()
        assert first == writer and active[1] == 2 and active[4:] == ["active", None, None]

    lose_runner(case.args("resume"), case.cwd, case.env, pg.flow, before_loss, held_task="poll")
    [first, lost] = case.attempts()
    assert first == writer and lost[1] == 2 and lost[4] == "active"
    # The replacement waits out the lost lease, fences it and re-enters.
    resumed = case.call("resume")
    assert resumed["poll"]["value"] == 42 and resumed["dependent"]["value"] is None
    first, expired, reentered = case.attempts()
    assert first == writer and expired[:4] == lost[:4]
    assert expired[4:] == ["expired", None, None]
    assert reentered[1] == 3 and reentered[0] not in (writer[0], lost[0])
    assert reentered[4:] == ["complete", None, None]
    assert case.checkpoint() == evidence
    assert case.sql("SELECT count(*) FROM flow_native_v1.acceptance WHERE task='poll'") == "1"
    for name, count in (("first", 1), ("poll", 2), ("lost", 1), ("late_return", 1)):
        assert (case.cwd / f"{name}.effect").read_bytes() == b"once\n" * count, name
    assert case.call("resume") == resumed
    assert case.attempts() == [first, expired, reentered]
    # The re-entered history, with its expired continuation, restores and
    # activates under a new incarnation like any settled checkpoint cut.
    check_passive_copy(case, resumed)


def race_placed_resume(case):
    # Hold the first continuation inside the claim transaction until both
    # independently attached workers are waiting on real PostgreSQL locks.
    case.sql("""
        CREATE FUNCTION flow_native_v1.wait_for_contender() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM pg_advisory_xact_lock(69701);
          RETURN NEW;
        END $$;
        CREATE TRIGGER wait_for_contender BEFORE INSERT ON flow_native_v1.attempt
        FOR EACH ROW WHEN (NEW.task = 'poll' AND NEW.epoch = 2)
        EXECUTE FUNCTION flow_native_v1.wait_for_contender()
    """)
    psql = [*case.pg.docker, "exec", "-i", case.pg.name, "psql", "-XAt", "-h",
            "/run/rustflow", "-U", "postgres", "-d", case.db]
    with subprocess.Popen(psql, env=case.pg.env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as lock:
        try:
            lock.stdin.write(b"SELECT 'locked' FROM pg_advisory_lock(69701);\n")
            lock.stdin.flush()
            assert select([lock.stdout], [], [], 5)[0] and lock.stdout.readline() == b"locked\n"
            with subprocess.Popen(case.args("resume"), cwd=case.cwd, env=case.env,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE) as runner:
                try:
                    deadline = monotonic() + 4
                    while int(case.sql("""
                        SELECT count(*) FROM pg_stat_activity
                        WHERE datname = current_database()
                          AND application_name = 'rustflow-scalar-commands'
                          AND wait_event_type = 'Lock'
                          AND cardinality(pg_blocking_pids(pid)) > 0
                    """)) != 2:
                        assert runner.poll() is None and monotonic() < deadline, "no competing claim"
                        sleep(0.01)
                    lock.stdin.write(b"\\q\n")
                    lock.stdin.flush()
                    assert lock.wait(timeout=5) == 0
                    stdout, stderr = runner.communicate(timeout=15)
                    assert runner.returncode == 0 and not stderr, (stdout, stderr)
                    return json.loads(stdout)
                finally:
                    if runner.poll() is None:
                        runner.kill()
        finally:
            if lock.poll() is None:
                lock.stdin.close()
                lock.wait(timeout=5)


def check_placed(pg, *, yaml=False):
    case = Case(pg, "checkpoint_placed", delay=PLACED_DELAY_MS, budget=None, placed=True, yaml=yaml)

    def place(*slots, expected=None):
        policy = {"profiles": {name: {"capabilities": ["checkpoint"]} for name in slots},
                  "requires": {"poll": ["checkpoint"]}}
        if expected is not None:
            policy["expected_revision"] = expected
        case.placement.write_text(json.dumps(policy), encoding="utf-8")

    def admissions():
        return json.loads(case.sql("""
            SELECT json_agg(json_build_array(a.epoch, a.placement_revision, w.logical_id)
                            ORDER BY a.epoch)
            FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation = a.worker
            WHERE a.task='poll'
        """))

    place("original")
    initial = lost_ack_run(case, 1)
    evidence, writer = case.deferred()
    assert initial["poll"] == {"status": "deferred", "eligible_at_ms": evidence[3]}
    assert admissions() == [[1, 1, "original"]]
    assert not case.sql("SELECT 1 FROM flow_native_v1.acceptance WHERE task='poll'")
    require(evidence[3] - now_ms() >= 2000,
            f"only {evidence[3] - now_ms()} ms remain before the checkpoint is due")

    place("early", expected=1)
    early = case.call("resume", 1)
    assert early["poll"] == initial["poll"] and early["z_independent"]["value"] is False
    assert case.checkpoint() == evidence and case.attempts() == [writer]
    assert case.sql("SELECT revision FROM flow_native_v1.placement_head") == "2"
    before = pg.snapshot(case.db)
    case.call("resume", 2)  # policy acknowledgement crossed by the replacement
    authored = case.source.read_text()
    place("first", "second", expected=2)
    case.refuse_retry()
    if case.manifest is None:
        case.source.write_text(authored.replace("@task(deferral=",
                              f"@task(deadline_at_ms={now_ms() + 60_000}, deferral="))
        case.call("resume", 2)
    else:
        manifest = case.manifest.read_text()
        case.manifest.write_text(manifest.replace("    deferral:", "    deadline_at_ms: 1\n    deferral:"))
        case.call("resume", 2)
        case.manifest.write_text(manifest + "# crossed manifest\n")
        case.call("resume", 2)
        case.manifest.unlink()
    case.source.write_text(authored + "\n# crossed source\n")
    case.call("resume", 2)
    case.source.unlink()
    case.placement.unlink()
    assert case.call("inspect") == early
    revision = case.sql("SELECT revision FROM flow_native_v1.invocation WHERE task='poll'")
    inspect = [pg.flow, "inspect-placement", "local-preview-v1", revision, "poll", writer[2], "--postgres"]
    current = json.loads(pg.command("retired checkpoint worker", inspect, cwd=case.cwd, env=case.env))
    admitted = json.loads(pg.command("original checkpoint policy", [*inspect, "--attempt-epoch", "1"],
                                     cwd=case.cwd, env=case.env))
    assert current["placement_revision"] == 2
    assert current["policy"] == {"status": "denied", "code": "worker_not_accepted"}
    assert admitted["placement_revision"] == 1 and admitted["policy"] == {"status": "compatible"}
    assert pg.snapshot(case.db) == before, "refusal or passive read changed native authority"

    case.source.write_text(authored)
    if case.manifest is not None:
        case.manifest.write_text(manifest)
    place("first", "second", expected=2)
    wait_for(evidence[3])
    finished = race_placed_resume(case)
    assert finished["placement_revision"] == 3
    assert finished["tasks"]["poll"]["value"] == 42 and finished["tasks"]["dependent"]["value"] is None
    assert finished["tasks"]["z_independent"]["value"] is False
    first, successor = case.attempts()
    assert first == writer and successor[1] == 2 and successor[2] != writer[2]
    recorded = admissions()
    assert recorded[0] == [1, 1, "original"]
    assert recorded[1][:2] == [2, 3] and recorded[1][2] in ("first", "second")
    assert case.checkpoint() == evidence
    for task in ("first", "poll"):
        assert (case.cwd / f"{task}.effect").read_bytes() == b"once\n"
    assert case.sql("SELECT count(*) FROM flow_native_v1.acceptance WHERE task='poll'") == "1"
    assert not case.sql("SELECT 1 FROM flow_native_v1.attempt WHERE retry_recorded_ms IS NOT NULL")
    place("last", expected=3)
    assert case.call("resume") == finished["tasks"]
    assert case.attempts() == [first, successor] and case.checkpoint() == evidence
    check_passive_copy(case, finished["tasks"])
    print("placed checkpoint: exact lost ACK readback, early replacement, two competing claims, one continuation")


def check_passive_copy(case, report):
    pg = case.pg
    target = f"{case.db}_copy"

    def retained(db):
        dump = pg.admin(db, "pg_dump", "--data-only", "--no-owner", "--no-privileges",
                        *[f"--exclude-table=flow_native_v1.{table}" for table in
                          ("deployment", "deployment_incarnation", "local_preview_v1")])
        return tuple(line for line in dump.splitlines()
                     if not line.startswith(("\\restrict ", "\\unrestrict ")))

    old = case.recovery("status")["incarnation"]
    case.recovery("copy", old, code=2)
    native = retained(case.db)
    case.recovery("deactivate", old)
    pg.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(pg, case.db, target)
    staged = case.recovery("copy", old, db=target)
    fresh = staged["incarnation"]
    assert not staged["active"] and fresh != old and staged["source_incarnation"] == old
    assert case.recovery("status")["incarnation"] == old
    assert retained(case.db) == retained(target) == native
    assert sorted(pg.sql(target, "SELECT id FROM flow_native_v1.deployment_incarnation").split()) == sorted((old, fresh))
    case.call("resume", 2, env=pg.flow_env(target))
    for path in (case.source, case.manifest, case.placement):
        if path is not None:
            path.unlink()
    pg.sql("postgres", f"ALTER DATABASE {target} SET default_transaction_read_only = on")
    assert case.call("inspect", env=pg.flow_env(target)) == report
    assert case.recovery("validate", fresh, db=target) == case.recovery("status", db=target)
    case.recovery("validate", old, db=target, code=2)
    pg.sql("postgres", f"ALTER DATABASE {target} RESET default_transaction_read_only")
    case.recovery("copy", fresh, db=target, code=2)
    assert not case.recovery("status", db=target)["active"]
    assert retained(target) == native

    def checkpoint(value):
        pg.sql(target, f"""
            ALTER TABLE flow_native_v1.ordinary_deferral DISABLE TRIGGER protect_checkpoint_bytes;
            UPDATE flow_native_v1.ordinary_deferral SET checkpoint = '\\x{value}';
            ALTER TABLE flow_native_v1.ordinary_deferral ENABLE TRIGGER protect_checkpoint_bytes;
        """)

    checkpoint(b"{}".hex())
    case.call("inspect", 2, env=pg.flow_env(target))
    case.recovery("validate", fresh, db=target, code=2)
    case.recovery("activate", fresh, db=target, code=2)
    checkpoint(CHECKPOINT_HEX)
    assert retained(target) == native
    if case.cutoff is not None:
        # Restore never renews an absolute cutoff: the copy stays passive.
        case.recovery("activate", fresh, db=target, code=2)
        assert not case.recovery("status", db=target)["active"]
        return
    # A settled scalar checkpoint cut activates under a new incarnation
    # and has nothing left to run.
    activated = case.recovery("activate", fresh, db=target)
    assert activated["active"] and activated["incarnation"] not in (old, fresh)
    case.recovery("validate", old, db=target, code=2)
    assert case.call("inspect", env=pg.flow_env(target)) == report
    assert retained(target) == native


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    parser.add_argument("--placed", action="store_true", help="run only the configured checkpoint journey")
    parser.add_argument("--yaml", action="store_true", help="use ordinary YAML authoring")
    parser.add_argument("--reentry", action="store_true",
                        help="run only the retry-safe checkpoint re-entry after worker loss")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a matching external wheel and cached PostgreSQL 16.4 image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-checkpoint-") as directory:
        pg = Journey(Path(directory), Path(docker))
        pg.install(wheel)
        with pg.server(args.image) as version:
            if args.reentry:
                check_reentry(pg)
            elif args.placed:
                check_placed(pg, yaml=args.yaml)
            else:
                check_reopen(pg, yaml=args.yaml)
                if not args.yaml:
                    check_committed_reply_loss(pg)
                check_loss_cutoff_and_cancel(pg, yaml=args.yaml)
                if not args.yaml:
                    check_reentry(pg)
    print(f"PASS PostgreSQL {version} authored checkpoint: {wheel}")


if __name__ == "__main__":
    main()
