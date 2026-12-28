"""Prove one stock authored checkpoint root on dedicated PostgreSQL Unix sockets."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
from pathlib import Path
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
SOURCE = """
from pathlib import Path
from time import monotonic, sleep
from rflow.local import defer, task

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
    INDEPENDENT
"""
# With one worker, ready work is claimed in task order before a due
# continuation: poll's first segment, then z_independent. A gated
# z_independent therefore holds the run's only worker after the deferral is
# recorded, and the run claims nothing else until the journey opens the gate.
INDEPENDENT = "return False"
GATED = """while not Path("go").is_file():
        sleep(0.01)
    return False"""
# The lost body waits for the journey to release it after the engine died;
# lose_runner always releases it.
LOSS = """while not Path("release").is_file():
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
    while now_ms() < timestamp + 10:
        sleep(0.01)


class Late(Exception):
    """A slowed machine reached a step after the instant it had to precede."""


def observed(name, scenario):
    """Run `scenario()` once and return its result, or None for the late order.

    A cutoff is an absolute instant authored before the run starts, and a wake
    is a fixed delay after its commit. However the steps are ordered, a slow
    enough machine can reach a step after the instant it was meant to precede.
    Which order occurred is one observation in the database clock the product
    decides with: `Case.late` reads it and verifies the product's outcome for
    the late order before raising `Late`, so the case's verdict never depends
    on the machine's speed and nothing is retried. A None result means the
    on-time checks that follow do not apply to the order that occurred. Any
    other failure fails at once.
    """
    try:
        return scenario()
    except Late as late:
        print(f"{name}: verified the late order: {late}", flush=True)
        return None


class Case:
    def __init__(self, pg, db, *, delay=3000, budget=14000, continuation="pass",
                 yaml=False, option="", gated=False):
        self.pg, self.db = pg, db
        self.cwd = pg.root / db
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.manifest = self.cwd / "dag.yaml" if yaml else None
        pg.sql("postgres", f"CREATE DATABASE {db}")
        self.env = pg.flow_env(db)
        # The absolute cutoff is chosen last, just before it is authored: the
        # fixture database already exists, so only the run itself has to
        # reach its first claim before the cutoff.
        self.cutoff = None if budget is None else now_ms() + budget
        source = (
            SOURCE.replace("CUTOFF_OPTION", ("" if self.cutoff is None else
                           f", deadline_at_ms={self.cutoff}") + option)
            .replace("DELAY_MS", str(delay)).replace("CONTINUATION", continuation)
            .replace("INDEPENDENT", GATED if gated else INDEPENDENT)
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

    def args(self, verb):
        yaml = [] if self.manifest is None else ["--yaml", self.manifest]
        return [self.pg.flow, verb, self.source, "--postgres", "--workers", "1", *yaml]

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

    def run_either(self, verb):
        """Run or resume, returning its status and report: a late machine may
        legitimately reach a different exit, which the caller checks."""
        result = subprocess.run(self.args(verb), cwd=self.cwd, env=self.env,
                                capture_output=True, check=False)
        require(result.returncode in (0, 1), f"{verb} exited {result.returncode}: "
                f"{result.stderr.decode(errors='replace')}")
        return result.returncode, json.loads(result.stdout)["tasks"]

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

    def late(self, *, claimed):
        """Raise Late if the database proves this case's window closed first.

        `claimed` says the step that missed was the case's own continuation
        claim. Only an outcome the product reaches correctly in the late order
        counts: a continuation claimed at or after its wake before the case
        asked for it, or a cutoff that passed first, leaving poll held or
        expired. The verdict uses the clock the product decides with.
        """
        state = json.loads(self.sql("""
            SELECT json_build_object(
                'now', floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint,
                'wake', (SELECT eligible_at_ms FROM flow_native_v1.ordinary_deferral),
                'claims', (SELECT json_object_agg(a.epoch, l.claimed_at_ms)
                           FROM flow_native_v1.attempt a
                           JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = a.id
                           WHERE a.task = 'poll'))
        """))
        now, wake, claims = state["now"], state["wake"], state["claims"] or {}
        if not claimed and "2" in claims:
            require(wake is not None and claims["2"] >= wake,
                    f"continuation claimed at {claims['2']}, before its wake {wake}")
            raise Late(f"the continuation was claimed {claims['2'] - wake} ms after its wake, "
                       "before the step that had to precede it")
        if self.cutoff is not None and now >= self.cutoff and "2" not in claims:
            status = self.call("inspect")["poll"]["status"]
            require(status in ("held", "deadline_expired"),
                    f"poll is {status} after its cutoff")
            raise Late(f"the cutoff passed first ({len(claims)} claim(s), "
                       f"{'no deferral' if wake is None else 'deferred'}, poll {status})")

    @contextmanager
    def window(self, *, claimed=False):
        """Steps that must precede the wake or cutoff; see `late`."""
        try:
            yield
        except AssertionError:
            self.late(claimed=claimed)
            raise

    def gate(self, cli, until=None):
        """Wait for the first run's recorded deferral, then for `until` in database time.

        The run's only worker is held in the gated z_independent, so nothing is
        claimed meanwhile. `until` is "eligible" (the deferral's wake), "cutoff"
        or None. The wait runs in the server on the clock the product reads
        (`clock_timestamp()`); each loop statement sees the latest commits.
        """
        target = {None: "0", "eligible": "eligible_at_ms", "cutoff": str(self.cutoff)}[until]
        # Each probe commits, so the wait never holds a lock the run needs.
        wait = f"""DO $$
            DECLARE target bigint;
            BEGIN
                LOOP
                    -- The run installs the native schema first.
                    IF to_regclass('flow_native_v1.ordinary_deferral') IS NOT NULL THEN
                        SELECT {target} INTO target FROM flow_native_v1.ordinary_deferral;
                        EXIT WHEN FOUND;
                    END IF;
                    COMMIT;
                    PERFORM pg_sleep(0.01);
                END LOOP;
                COMMIT;
                WHILE floor(extract(epoch FROM clock_timestamp()) * 1000) < target LOOP
                    PERFORM pg_sleep(0.01);
                END LOOP;
            END $$"""
        pg = self.pg
        with subprocess.Popen(
            [*pg.docker, "exec", pg.name, "psql", "-h", "/run/rustflow", "-U", "postgres",
             "-d", self.db, "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", wait],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        ) as server:
            while server.poll() is None:
                if cli.poll() is not None:
                    server.kill()
                    self.late(claimed=False)
                    logs = [path.read_text(errors="replace")[-4000:] for path in
                            (self.cwd / "lost-runner.stderr", self.cwd / "gated-run.stderr")
                            if path.is_file()]
                    raise AssertionError(f"the first run exited (status {cli.returncode}) "
                                         f"before the gate opened: {logs}")
                sleep(0.01)
            require(server.returncode == 0, f"gate: {server.stderr.read().decode()}")

    def gated_run(self, code, until=None, during=lambda: None):
        """Run with z_independent gated; open the gate after `until`, then `during`."""
        out = self.cwd / "gated-run.stdout"
        with out.open("wb") as stdout, (self.cwd / "gated-run.stderr").open("wb") as stderr, \
                subprocess.Popen(self.args("run"), cwd=self.cwd, env=self.env,
                                 stdout=stdout, stderr=stderr) as cli:
            try:
                self.gate(cli, until)
                during()
            finally:
                (self.cwd / "go").touch()
            require(cli.wait() == code, f"gated run exited {cli.returncode}, not {code}: "
                    f"{(self.cwd / 'gated-run.stderr').read_text(errors='replace')}")
        return json.loads(out.read_bytes())["tasks"]

    def recorded(self):
        """The first segment's durable deferral, independent of the time it is read."""
        evidence = self.checkpoint()
        writer = self.attempts()[0]
        assert evidence[0] == writer[0] and writer[1] == 1
        assert writer[4:] == ["deferred", None, None]
        if self.cutoff is None:
            assert writer[3] > evidence[1]
        else:
            assert writer[3] == self.cutoff
        assert evidence[3] == evidence[1] + evidence[2]
        assert evidence[4] == CHECKPOINT_HEX
        if self.cutoff is not None:
            assert evidence[3] < self.cutoff
        return evidence, writer

    def deferred(self):
        evidence, writer = self.recorded()
        assert self.attempts() == [writer]
        assert self.call("inspect")["poll"] == {
            "status": "deferred", "eligible_at_ms": evidence[3],
        }
        return evidence, writer


def reopen_waiting(pg, yaml):
    """A waiting deferral reopens unchanged; at its wake one of two resumes claims it."""
    case = Case(pg, "checkpoint_race", yaml=yaml)
    with case.window():
        code, first = case.run_either("run")
        require(code == 1, "the first run claimed its continuation")
        wake = first["poll"]["eligible_at_ms"]
        # Resuming before the wake is the only step here that a wall-clock
        # instant bounds, so it directly follows the run.
        if now_ms() >= wake:
            # The run's last claim pass preceded the wake (code 1, nothing
            # claimed); only its exit came after it.
            raise Late(f"the run ended {now_ms() - wake} ms after its wake")
        code, again = case.run_either("resume")
        require(code == 1, "the early resume claimed the continuation")
        assert again == first
        evidence, writer = case.deferred()
        assert evidence[3] == wake
        assert first["dependent"] == {"status": "pending"}
        assert first["z_independent"]["value"] is False
        native_before = pg.snapshot(case.db)
        # Deactivating a waiting cut is allowed and is exercised, with its copy,
        # validation and activation, by ordinary_checkpoint_restore.py.
        hidden = case.source.with_suffix(".hidden")
        case.source.rename(hidden)
        assert case.call("inspect") == first
        hidden.rename(case.source)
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
    with case.window(claimed=True), ThreadPoolExecutor(max_workers=2) as contenders:
        reports = list(contenders.map(lambda _: case.call("resume"), range(2)))
        assert reports[0] == reports[1]
        assert reports[0]["poll"]["value"] == 42 and reports[0]["dependent"]["value"] is None
    return case, first, evidence, writer, reports


def check_reopen(pg, *, yaml=False):
    reopened = observed("waiting checkpoint", lambda: reopen_waiting(pg, yaml))
    if reopened is None:
        return
    case, first, evidence, writer, reports = reopened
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
    """Run with the writer's deferral ACK withheld; detection follows the exchange budget.

    Only the detection interval mirrors a product budget. The whole run also
    spends process startup and connection time, which no product budget
    bounds, so its total is reported, not asserted.
    """
    withheld = []
    with _hold_worker_commit_ready(case.pg, "acceptance",
                                   before_reply=lambda: withheld.append(monotonic())) as (
            directory, ready, retired):
        start = monotonic()
        report = case.call("run", code, env=case.pg.flow_env(case.db, address=f"host='{directory}'"))
        ended = monotonic()
        require(ready.is_set() and retired.wait(), "original deferral ACK was not lost")
    detection, total = ended - withheld[0], ended - start
    print(f"lost deferral ACK: run {total:.2f} s, {detection:.2f} s after the withheld reply",
          flush=True)
    # The writer waits out one exchange budget, not a lease or a fixed sleep.
    require(EXCHANGE_BUDGET_S - 0.5 <= detection < EXCHANGE_BUDGET_S + 2.5,
            f"lost-ACK detection took {detection:.2f} s, not one {EXCHANGE_BUDGET_S} s exchange budget")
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


def lose_own_continuation(case, before_loss):
    """The recording run claims its due continuation and is lost inside it.

    Its only worker stays in the gated z_independent until the wake has passed
    in database time, so the due continuation is that run's next claim.
    """
    recorded = []

    def due(cli):
        try:
            case.gate(cli, "eligible")
            recorded.append(case.recorded())
        finally:
            (case.cwd / "go").touch()

    with case.window(claimed=True):
        lose_runner(case.args("run"), case.cwd, case.env, case.pg.flow,
                    lambda: before_loss(*recorded[0]), held_task="poll", started=due)
    return recorded[0]


def lost_before_cutoff(pg, yaml):
    case = Case(pg, "checkpoint_worker_loss", delay=100, budget=5500,
                continuation=LOSS, yaml=yaml, gated=True)

    def before_loss(_, writer):
        [first, active] = case.attempts()
        assert first == writer and active[1] == 2
        assert active[3:] == [case.cutoff, "active", None, None]
        inc = case.sql("SELECT incarnation FROM flow_native_v1.deployment")
        case.recovery("deactivate", inc, code=2)

    return case, *lose_own_continuation(case, before_loss)


def missed_cutoff(pg, yaml):
    # The recording run reaches the cutoff with the continuation due but
    # unclaimed: its only worker is held until the cutoff has passed in
    # database time. Inspection stays passive; the next claim expires it.
    case = Case(pg, "checkpoint_missed_cutoff", delay=100, budget=2200, yaml=yaml,
                gated=True)
    expired = {"status": "deadline_expired", "deadline_at_ms": case.cutoff}
    recorded = []

    def past_cutoff():
        recorded.append(case.recorded())
        assert case.call("inspect")["poll"] == expired
        assert case.attempts() == [recorded[0][1]]

    report = case.gated_run(1, "cutoff", past_cutoff)
    return case, expired, report, *recorded[0]


def cancelled_while_waiting(pg, yaml):
    # A waiting continuation is cancelled while the recording run still holds
    # its only worker; the run then reports the cancellation.
    case = Case(pg, "checkpoint_cancel", yaml=yaml, gated=True)
    recorded = []

    def cancel():
        recorded.append(case.recorded())
        pg.command("cancel waiting", [pg.flow, "cancel", "poll", "--postgres"],
                   cwd=case.cwd, env=case.env)

    with case.window():
        report = case.gated_run(1, None, cancel)
        assert report["poll"] == {"status": "cancelled"}
    return case, report, *recorded[0]


def check_loss_cutoff_and_cancel(pg, *, yaml=False):
    lost = observed("continuation lost before its cutoff", lambda: lost_before_cutoff(pg, yaml))
    if lost is not None:
        check_lost_before_cutoff(*lost)
    missed = observed("missed cutoff", lambda: missed_cutoff(pg, yaml))
    if missed is not None:
        check_missed_cutoff(*missed)
    cancelled = observed("cancelled deferral", lambda: cancelled_while_waiting(pg, yaml))
    if cancelled is not None:
        check_cancelled(pg, *cancelled)


def check_lost_before_cutoff(case, evidence, writer):
    wait_for(case.cutoff)
    held = case.call("inspect")
    assert held["poll"] == {"status": "held"}
    assert held["dependent"] == {"status": "blocked"}
    assert held["z_independent"]["value"] is False
    assert case.call("resume", 1) == held
    first, stopped = case.attempts()
    assert first == writer and stopped[1] == 2
    assert stopped[3:] == [case.cutoff, "held", None, None]
    assert case.checkpoint() == evidence
    assert (case.cwd / "poll.effect").read_bytes() == b"once\n"
    inc = case.sql("SELECT incarnation FROM flow_native_v1.deployment")
    case.recovery("deactivate", inc, code=2)


def check_missed_cutoff(missed, expired, report, evidence, writer):
    assert report["poll"] == expired and report["z_independent"]["value"] is False
    assert missed.call("resume", 1)["poll"] == expired
    assert missed.attempts() == [writer] and missed.checkpoint() == evidence


def check_cancelled(pg, waiting, report, evidence, writer):
    assert report["z_independent"]["value"] is False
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
                option=', loss_policy="retry_safe"', gated=True)

    def before_loss(_, writer):
        assert case.sql("SELECT retry_safe FROM flow_native_v1.invocation WHERE task='poll'") == "t"
        [first, active] = case.attempts()
        assert first == writer and active[1] == 2 and active[4:] == ["active", None, None]

    evidence, writer = lose_own_continuation(case, before_loss)
    [first, lost] = case.attempts()
    assert first == writer and lost[1] == 2 and lost[4] == "active"
    # The replacement waits out the lost lease, fences it and re-enters.
    resumed = case.call("resume")
    assert resumed["poll"]["value"] == 42 and resumed["dependent"]["value"] is None
    assert resumed["z_independent"]["value"] is False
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
    for path in (case.source, case.manifest):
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
