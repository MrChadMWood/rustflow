"""Run the ordinary checkpoint lifecycle against a source build or exact stock wheel."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import functools
import hashlib
from importlib.metadata import distribution
import json
import os
import platform
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile

from rflow import local

_WHEEL = os.environ.get("RF_DEFERRAL_WHEEL")
_SITE = Path(local.__file__).absolute().parents[1]
_ENGINE = _SITE / "rflow/_bin/flow-local"
_FORMAT = 106
_CHECKPOINT = b'{"cursor":7,"poll":"pending"}'
# A wake or retry is a fixed delay after the commit that records it. The
# command that records it re-enters the checkpoint or runs the retry itself
# when the delay elapses before it returns (gate failures on a45f64a7 and
# 5ebe3792). These delays make that rare; `observed` makes it harmless.
_WAKE_MS = 6000
_RETRY_MS = 4000
# An ordinary attempt's worker exchange stops this long before an absolute
# cutoff, to leave time for acceptance (`LEASE_MARGIN_MS` in the runner).
_ACCEPTANCE_MARGIN_MS = 5000
_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "crates/flow-cli/src/bin/local_preview/authored_deferral.py"
).read_text(encoding="utf-8")


def now_ms():
    return time.time_ns() // 1_000_000


def wait_for(at):
    while now_ms() < at + 20:
        time.sleep(0.01)


def console():
    if _WHEEL is not None:
        return [Path(sys.prefix) / "bin/rflow"]
    return [sys.executable, "-IB", "-m", "rflow._local_cli"]


class Late(Exception):
    """The store proves a step met the wake, retry or cutoff it had to precede."""


def observed(test):
    """Run `test` once; a verified late order ends it.

    A wake or retry is a fixed delay after the commit that records it, and a
    cutoff is an absolute instant. A slowed machine can keep a command open
    past the instant one of its steps was meant to precede. Which order
    occurred is one observation in the store: `late` reads the claims it
    records and verifies the product's outcome for the late order before
    raising `Late`, so the verdict never depends on the machine's speed and
    nothing is retried. The on-time checks that follow do not apply to the
    order that occurred. Any other failure fails at once. The late order is
    forced in `test_open_commands_claim_their_due_continuation_and_retry`.
    """
    @functools.wraps(test)
    def run(self):
        try:
            return test(self)
        except Late as late:
            print(f"{test.__name__}: verified the late order: {late}",
                  file=sys.stderr, flush=True)
    return run


class OrdinaryDeferralLifecycle(unittest.TestCase):
    def setUp(self):
        self.fresh()

    def fresh(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db, self.source, self.gate = (
            root / "native.sqlite", root / "tasks.py", root / "succeed"
        )
        self.manifest = None
        self.cutoff = None

    def wake(self):
        [(wake,)] = self.read("SELECT eligible_at_ms FROM ordinary_deferral")
        return wake

    def recorded(self, sql):
        """The first recorded instant, or None before the store records one."""
        try:
            rows = self.read(sql)
        except sqlite3.Error:
            return None
        return rows[0][0] if rows else None

    def wake_due(self):
        return self.recorded("SELECT eligible_at_ms FROM ordinary_deferral")

    def claims(self):
        """Poll's recorded attempts as {epoch: (claimed_at_ms, state)}."""
        try:
            rows = self.read(
                "SELECT a.epoch, l.claimed_at_ms, a.state FROM attempt a"
                " JOIN attempt_lifecycle l ON l.attempt = a.id WHERE a.task = 'poll'"
            )
        except sqlite3.Error:
            return {}
        return {epoch: (claimed, state) for epoch, claimed, state in rows}

    def late(self, epoch, step):
        """Raise Late if the store proves `step` met an instant it had to precede.

        `step` must leave poll's attempt `epoch` unclaimed: 2, the continuation
        at its wake, or 3, the retry. A command still open at that instant
        claims it itself, which the store records. A step may also meet the
        cutoff, less the acceptance margin, before the independent task's
        acceptance or the deferral is recorded. Only the product's correct
        late-order outcome counts (see `verify_late`).
        """
        claims = self.claims()
        if max(claims, default=0) >= epoch:
            self.verify_late(claims)
            raise Late(f"{step} claimed poll attempt {max(claims)} at its due instant")
        if (self.cutoff is not None
                and now_ms() >= self.cutoff - _ACCEPTANCE_MARGIN_MS
                and (self.recorded("SELECT 1 FROM accepted WHERE task = 'z_independent'") is None
                     or self.wake_due() is None)):
            self.verify_late(claims)
            raise Late(f"{step} met the cutoff's acceptance margin first")

    def verify_late(self, claims):
        """The product's outcome when a command met a wake, retry or cutoff.

        Each continuation is claimed at or after its wake and each retry at or
        after its eligibility, before the cutoff; each retry is recorded
        `_RETRY_MS` after its failure; and inspect reports the last attempt:
        a waiting retry, or an accepted outcome.
        """
        wake = self.wake_due()
        retries = {epoch: (failed_at, eligible) for epoch, failed_at, eligible in self.read(
            "SELECT epoch, failed_at_ms, eligible_at_ms FROM preview_retry_failure"
            " WHERE task = 'poll'")}
        for epoch, (failed_at, eligible) in retries.items():
            self.assertEqual(eligible - failed_at, _RETRY_MS, retries)
        for epoch, (claimed, _) in claims.items():
            if epoch > 1:
                due = wake if epoch == 2 else retries.get(epoch - 1, (None, None))[1]
                self.assertIsNotNone(due, (epoch, claims, retries))
                self.assertGreaterEqual(claimed, due, (epoch, claims, retries))
            if self.cutoff is not None:
                self.assertLess(claimed, self.cutoff, claims)
        report = self.cli("inspect", 0)
        accepted = {task for (task,) in self.read("SELECT task FROM accepted")}
        self.assertEqual(report["z_independent"].get("status") == "succeeded",
                         "z_independent" in accepted, report)
        if not claims:
            return
        last = max(claims)
        state = claims[last][1]
        if state == "retry_failed" and last in retries:
            self.assertEqual(report["poll"],
                             {"status": "retry_waiting", "eligible_at_ms": retries[last][1]})
        elif state == "accepted" and report["poll"].get("status") == "succeeded":
            self.assertEqual(report["poll"]["value"], 42)
            self.assertEqual(report["dependent"]["value"], 43)
        else:
            self.assertNotEqual(report["poll"].get("status"), "succeeded", report)

    def expired_first(self, step, output):
        """`step` exited without claiming the continuation it was started for.

        That is the late order only once the cutoff, less the acceptance
        margin, has passed; poll is then reported expired at the cutoff.
        """
        if self.cutoff is None or now_ms() < self.cutoff - _ACCEPTANCE_MARGIN_MS:
            self.fail(output)
        self.assertEqual(self.claims().keys(), {1})
        wait_for(self.cutoff)
        self.assertEqual(self.cli("inspect", 0)["poll"],
                         {"status": "deadline_expired", "deadline_at_ms": self.cutoff})
        raise Late(f"{step} met the cutoff's acceptance margin first")

    @contextmanager
    def before(self, epoch, step):
        """`step` must leave poll's attempt `epoch` unclaimed; see `late`.

        A step that claimed it may legitimately exit, report or raise
        otherwise, so its outcome is the late order's, which `late` checks.
        """
        if epoch is None:
            yield
            return
        try:
            yield
        except Late:
            raise
        except Exception:
            self.late(epoch, step)
            raise
        self.late(epoch, step)

    def author(self, *, delay=_WAKE_MS, budget=30000, mutate=lambda code: code):
        cutoff = self.cutoff = now_ms() + budget
        text = (_FIXTURE.replace("PINNED_CUTOFF", str(cutoff))
                .replace("RETRY_GATE", repr(str(self.gate)))
                .replace("def independent", "def z_independent")
                .replace("@task\ndef z_independent", f"@task(deadline_at_ms={cutoff})\ndef z_independent")
                .replace("delay_ms=2000", f"delay_ms={delay}")
                .replace('"delay_ms": 1200,', f'"delay_ms": {_RETRY_MS},'))
        self.source.write_text(mutate(text), encoding="utf-8")
        return cutoff

    def author_yaml(self, *, deadline=True, **options):
        cutoff = self.author(**options)
        source = self.source.read_text().replace("import RetryTask, task", "import RetryTask")
        source = re.sub(r"^@task(?:\([\s\S]*?\))?\n", "", source, flags=re.MULTILINE)
        self.source.write_text(source)
        self.manifest = self.source.with_suffix(".yaml")
        manifest = """schema_version: 1
dag_id: checkpoint
producers:
  poll:
    callable: tasks.poll
    deferral: checkpoint_v1
  dependent:
    callable: tasks.dependent
    inputs:
      answer: {task: poll, output: result}
  z_independent:
    callable: tasks.z_independent
"""
        if deadline:
            manifest = manifest.replace("    deferral: checkpoint_v1\n",
                                        f"    deferral: checkpoint_v1\n    deadline_at_ms: {cutoff}\n")
        self.manifest.write_text(manifest)
        return cutoff

    def argv(self, verb, *, python=sys.executable):
        return [
            _ENGINE, verb, "--db", str(self.db),
            *([] if verb == "inspect" else ["--python", python, "--workers", "1"]),
        ]

    def plan(self):
        return local._encode(local._execution_plan(
            self.source, yaml=self.manifest, allow_deferral=True,
        ))

    def cli(self, verb, code, *, frame=None, unclaimed=None):
        if frame is None:
            args = [
                *console(), verb, *([] if verb == "inspect" else [self.source]),
                "--db", self.db,
            ]
            if verb != "inspect":
                args.extend(("--workers", "1"))
            if self.manifest is not None and verb != "inspect":
                args.extend(("--yaml", self.manifest))
        else:
            args = self.argv(verb)
        with self.before(unclaimed, verb):
            result = subprocess.run(
                args, input=frame, capture_output=True, check=False,
            )
            self.assertEqual(result.returncode, code, (result.stdout, result.stderr))
        if code == 2:
            self.assertEqual(result.stdout, b"")
            return result.stderr
        return json.loads(result.stdout)["tasks"]

    def read(self, sql):
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as conn:
            return conn.execute(sql).fetchall()

    def authority(self):
        return tuple(self.read(sql) for sql in (
            "SELECT * FROM invocation ORDER BY task",
            "SELECT * FROM attempt ORDER BY task, epoch",
            "SELECT * FROM worker ORDER BY incarnation",
            "SELECT * FROM accepted ORDER BY task",
            "SELECT * FROM ordinary_deferral",
            "SELECT * FROM preview_retry_failure",
        ))

    def edit_retained(self, statement, trigger=None):
        # Fault injection in our disposable DB only. Restore the exact schema
        # so attach passes and the projection itself has to refuse the data.
        with closing(sqlite3.connect(self.db)) as conn, conn:
            conn.execute("BEGIN")
            if trigger:
                (ddl,) = conn.execute(
                    "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name=?", (trigger,)
                ).fetchone()
                conn.execute("DROP TRIGGER " + trigger)
            conn.execute(statement)
            if trigger:
                conn.execute(ddl)

    def incomplete(self, call, *args, unclaimed=None):
        with self.before(unclaimed, call.__name__), \
                self.assertRaises(local.LocalRunIncomplete) as caught:
            call(*args)
        return caught.exception.report["tasks"]

    @observed
    def test_cli_sdk_reopen_independence_exact_pin_and_classified_retry(self):
        cutoff = self.author()
        first = self.cli("run", 1, unclaimed=2)
        self.assertEqual(self.read("PRAGMA user_version"), [(_FORMAT,)])
        [(deferred_at, wake, checkpoint)] = self.read(
            "SELECT deferred_at_ms, eligible_at_ms, checkpoint FROM ordinary_deferral"
        )
        self.assertEqual(checkpoint, _CHECKPOINT)
        self.assertEqual(wake, deferred_at + _WAKE_MS)
        self.assertEqual(first["poll"], {"status": "deferred", "eligible_at_ms": wake})
        self.assertEqual(first["dependent"], {"status": "pending"})
        self.assertIs(first["z_independent"]["value"], False)
        [(accepted_at,)] = self.read(
            "SELECT cutoff_accepted_at_ms FROM accepted WHERE task = 'z_independent'"
        )
        self.assertGreaterEqual(accepted_at, deferred_at)
        self.assertLess(accepted_at, wake)
        self.assertEqual(self.read("SELECT task, epoch, state FROM attempt ORDER BY task"),
                         [("poll", 1, "deferred"), ("z_independent", 1, "accepted")])

        retained = self.authority()
        self.assertEqual(self.cli("inspect", 0), first)
        self.assertEqual(local.inspect(self.db)["tasks"], first)
        # The early resume must leave the continuation unclaimed.
        early = self.incomplete(local.resume, self.source, self.db, unclaimed=2)
        self.assertEqual(early, first)
        self.assertEqual(self.authority(), retained)
        wait_for(wake)
        original = self.source.read_text(encoding="utf-8")
        self.source.write_text(original.replace("return 42", "return 91"), encoding="utf-8")
        before_mismatch = self.authority()
        self.assertIn(b"resume plan does not match the retained DAG", self.cli("resume", 2))
        self.assertEqual(self.authority(), before_mismatch)
        self.source.write_text(original, encoding="utf-8")

        retry = self.incomplete(local.resume, self.source, self.db, unclaimed=3)
        [(epoch, failed_at, retry_wake)] = self.read(
            "SELECT epoch, failed_at_ms, eligible_at_ms FROM preview_retry_failure"
        )
        self.assertEqual((epoch, retry_wake - failed_at), (2, _RETRY_MS))
        self.assertEqual(retry["poll"], {"status": "retry_waiting", "eligible_at_ms": retry_wake})
        self.assertEqual(retry["dependent"], {"status": "pending"})
        self.assertEqual(retry["z_independent"], first["z_independent"])
        self.assertEqual(self.cli("inspect", 0), retry)
        wait_for(retry_wake)
        self.gate.touch()
        final = local.resume(self.source, self.db)["tasks"]
        self.assertEqual(final["poll"]["value"], 42)
        self.assertEqual(final["dependent"]["value"], 43)
        self.assertEqual(self.read("SELECT epoch, deadline, state FROM attempt WHERE task='poll'"),
                         [(1, cutoff, "deferred"), (2, cutoff, "retry_failed"),
                          (3, cutoff, "accepted")])
        self.assertEqual(self.read("SELECT task, epoch FROM accepted ORDER BY task"),
                         [("dependent", 1), ("poll", 3), ("z_independent", 1)])
        self.assertEqual(self.cli("resume", 0), final)
        self.assertEqual(self.read("SELECT eligible_at_ms, checkpoint FROM ordinary_deferral"),
                         [(wake, _CHECKPOINT)])

    def test_open_commands_claim_their_due_continuation_and_retry(self):
        # The late order `observed` verifies, forced: a gated independent task
        # holds the run's only worker until the wake has passed, and a resume
        # starts once the retry is due. Each command claims the attempt it
        # had to leave unclaimed in the other cases, and `late` verifies it.
        go = self.gate.with_name("go")
        self.author(mutate=lambda text: "import time\n" + text.replace(
            "def z_independent():\n    return False",
            f"def z_independent():\n    while not Path({str(go)!r}).exists():\n"
            "        time.sleep(0.01)\n    return False",
        ))
        with subprocess.Popen(
            [*console(), "run", self.source, "--db", self.db, "--workers", "1"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as run:
            try:
                while self.wake_due() is None:
                    if run.poll() is not None:
                        self.fail(run.communicate())
                    time.sleep(0.01)
                wait_for(self.wake())
            finally:
                go.touch()
            out, err = run.communicate()
        self.assertEqual(run.returncode, 1, err)
        first = json.loads(out)["tasks"]
        with self.assertRaises(Late):
            self.late(2, "run")
        self.assertIs(first["z_independent"]["value"], False)
        self.assertEqual(self.claims()[2][1], "retry_failed")
        [(retry_wake,)] = self.read(
            "SELECT eligible_at_ms FROM preview_retry_failure WHERE epoch = 2"
        )
        if 3 in self.claims():
            # A run still open at the retry ran it too, before the gate; `late`
            # verified that final failure.
            return
        self.assertEqual(first["poll"], {"status": "retry_waiting", "eligible_at_ms": retry_wake})
        wait_for(retry_wake)
        self.gate.touch()
        with self.assertRaises(Late):
            self.cli("resume", 0, unclaimed=3)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred"), (2, "retry_failed"), (3, "accepted")])

    @observed
    def test_corrupt_missing_or_multiple_witnesses_refuse_before_work(self):
        self.author()
        self.incomplete(local.run, self.source, self.db, unclaimed=2)
        wake = self.wake()
        wait_for(wake)
        self.edit_retained(
            "INSERT INTO ordinary_deferral SELECT run, revision, 'z_independent', epoch,"
            " deferred_at_ms, delay_ms, eligible_at_ms, checkpoint, checkpoint_digest"
            " FROM ordinary_deferral WHERE task='poll'"
        )
        before = self.authority()
        self.cli("inspect", 2)
        self.cli("resume", 2)
        self.assertEqual(self.authority(), before)
        self.edit_retained("DELETE FROM ordinary_deferral WHERE task='z_independent'",
                           "ordinary_deferral_no_delete")
        for bad in (b'{"noncanonical": 7}', b'{"large":"' + b"x" * 2048 + b'"}'):
            with self.subTest(checkpoint_size=len(bad)):
                digest = "sha256:" + hashlib.sha256(bad).hexdigest()
                self.edit_retained(
                    f"UPDATE ordinary_deferral SET checkpoint=x'{bad.hex()}', checkpoint_digest='{digest}'",
                    "ordinary_deferral_no_update",
                )
                before = self.authority()
                self.cli("inspect", 2)
                self.cli("resume", 2)
                self.assertEqual(self.authority(), before)
        self.edit_retained("DELETE FROM ordinary_deferral", "ordinary_deferral_no_delete")
        before = self.authority()
        self.cli("inspect", 2)
        self.cli("resume", 2)
        self.assertEqual(self.authority(), before)
        # Losing both witnesses still cannot manufacture a new ordinary claim.
        self.edit_retained("UPDATE attempt SET state='expired' WHERE task='poll'",
                           "ordinary_deferral_closed_attempt_update")
        before = self.authority()
        self.cli("resume", 2)
        self.assertEqual(self.authority(), before)

    @observed
    def test_changed_retry_wake_refuses_before_registration(self):
        self.author()
        self.cli("run", 1, unclaimed=2)
        wake = self.wake()
        wait_for(wake)
        self.cli("resume", 1, unclaimed=3)
        [(retry_wake,)] = self.read("SELECT eligible_at_ms FROM preview_retry_failure")
        wait_for(retry_wake)
        self.edit_retained("UPDATE preview_retry_failure SET eligible_at_ms=eligible_at_ms+1")
        before = self.authority()
        self.cli("inspect", 2)
        self.cli("resume", 2)
        self.assertEqual(self.authority(), before)

    @observed
    def test_two_reopened_controllers_share_one_continuation(self):
        self.author(
            mutate=lambda text: "import time\n" + text.replace(
                "    return 42", "    time.sleep(0.2)\n    return 42"
            ),
        )
        self.cli("run", 1, unclaimed=2)
        wake = self.wake()
        self.gate.touch()
        wait_for(wake)
        with ThreadPoolExecutor(2) as peers:
            reports = list(peers.map(lambda _: self.cli("resume", 0), range(2)))
        self.assertEqual(reports[0], reports[1])
        self.assertEqual(reports[0]["dependent"]["value"], 43)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred"), (2, "accepted")])
        self.assertEqual(self.read("SELECT 1 FROM preview_retry_failure"), [])

    @observed
    def test_cutoff_preserves_ended_deferral_without_dispatch(self):
        # The cutoff falls after the wake: the first process reports and
        # stops while the continuation is still asleep, then nothing runs.
        # Its ordinary siblings must finish before their exchanges stop
        # short of the cutoff.
        cutoff = self.author(budget=2 * _WAKE_MS)
        first = self.incomplete(local.run, self.source, self.db, unclaimed=2)
        self.assertEqual(first["poll"]["status"], "deferred")
        wait_for(cutoff)
        expired = {"status": "deadline_expired", "deadline_at_ms": cutoff}
        self.assertEqual(local.inspect(self.db)["tasks"]["poll"], expired)
        self.assertEqual(self.incomplete(local.resume, self.source, self.db)["poll"], expired)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred")])
        self.assertEqual(self.read("SELECT task FROM accepted"), [("z_independent",)])

    @observed
    def test_killed_controller_after_private_claim_is_held_not_replayed(self):
        self.check_lost_continuation(self.author)

    @observed
    def test_yaml_killed_controller_after_private_claim_is_held_not_replayed(self):
        self.check_lost_continuation(self.author_yaml)

    def check_lost_continuation(self, author):
        # The continuation body is held until its controller has been killed.
        release = self.gate.with_name("release")
        cutoff = author(
            budget=20000,
            mutate=lambda text: "import time\n" + text.replace(
                "    return 42",
                f"    while not Path({str(release)!r}).exists():\n"
                "        time.sleep(0.01)\n    return 42",
            ),
        )
        self.cli("run", 1, unclaimed=2)
        wake = self.wake()
        wait_for(wake)
        self.gate.touch()
        with subprocess.Popen(
            self.argv("resume"), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as runner:
            try:
                runner.stdin.write(self.plan())
                runner.stdin.close()
                while not self.read("SELECT 1 FROM attempt WHERE task='poll' AND epoch=2 AND state='dispatch'"):
                    if runner.poll() is not None:
                        # A resume that reached the cutoff first dispatches nothing.
                        self.expired_first("resume", runner.communicate())
                    time.sleep(0.005)
                [(incarnation,)] = self.read("SELECT incarnation FROM deployment")
                with self.assertRaises(local.LocalCommandError):
                    local.recovery_deactivate(incarnation, self.db)
                runner.kill()
                self.assertLess(runner.wait(), 0)
            finally:
                if runner.poll() is None:
                    runner.kill()
                # The orphaned body may now return; nothing accepts it.
                release.touch()
        wait_for(cutoff)
        self.assertEqual(self.cli("inspect", 0)["poll"], {"status": "held"})
        resumed = self.cli("resume", 1)
        self.assertEqual(resumed["poll"], {"status": "held"})
        self.assertEqual(resumed["dependent"], {"status": "blocked"})
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred"), (2, "held")])
        self.assertEqual(self.read("SELECT task FROM accepted"), [("z_independent",)])
        self.assertEqual(self.read("SELECT 1 FROM preview_retry_failure"), [])
        with self.assertRaises(local.LocalCommandError):
            local.recovery_deactivate(incarnation, self.db)

    @observed
    def test_yaml_exact_pins_and_one_continuation(self):
        self.db = self.db.with_name("yaml.sqlite")
        self.author_yaml()
        self.gate.touch()
        with self.before(2, "run"), \
                self.assertRaises(local.LocalRunIncomplete) as initial:
            local.run(self.source, self.db, yaml=self.manifest)
        first = initial.exception.report["tasks"]
        journal = self.read("SELECT * FROM ordinary_deferral")
        original = self.read("SELECT epoch,id,state FROM attempt WHERE task='poll' ORDER BY epoch")
        wake = self.wake()
        self.assertEqual(first["poll"]["eligible_at_ms"], wake)
        self.assertIs(first["z_independent"]["value"], False)
        early = self.cli("resume", 1, unclaimed=2)
        self.assertEqual(early, first)
        before = self.authority()
        for pinned in (self.source, self.manifest):
            exact = pinned.read_bytes()
            pinned.write_bytes(exact + b"\n# crossed bytes\n")
            self.cli("resume", 2)
            pinned.write_bytes(exact)
        self.assertEqual(self.authority(), before)
        wait_for(wake)
        with ThreadPoolExecutor(2) as peers:
            final, other = peers.map(lambda _: self.cli("resume", 0), range(2))
        self.assertEqual(final, other)
        self.assertEqual(self.read(
            "SELECT epoch,id,state FROM attempt WHERE task='poll' AND epoch=1"), original)
        self.assertEqual(final["dependent"]["value"], 43)
        self.assertEqual(self.cli("resume", 0), final)
        self.assertEqual(self.read("SELECT epoch,state FROM attempt WHERE task='poll' ORDER BY epoch"),
                         [(1, "deferred"), (2, "accepted")])
        self.assertEqual(self.read("SELECT * FROM ordinary_deferral"), journal)
        self.assertEqual(self.read("SELECT 1 FROM preview_retry_failure"), [])
        self.check_passive_copy(final)

    def check_passive_copy(self, report):
        source_db = self.db
        target = self.db.with_suffix(".restored")
        retained = self.authority()
        environment = self.read("SELECT * FROM preview_environment")
        old = local.recovery_status(source_db)["incarnation"]
        with self.assertRaises(local.LocalCommandError):
            local.recovery_copy(source_db, target, old)
        self.assertFalse(target.exists())
        local.recovery_deactivate(old, source_db)
        staged = local.recovery_copy(source_db, target, old)
        fresh = staged["incarnation"]
        self.assertFalse(staged["active"])
        self.assertNotEqual(fresh, old)
        self.assertEqual(staged["source_incarnation"], old)
        self.assertEqual(local.recovery_status(source_db)["incarnation"], old)
        self.assertEqual(self.authority(), retained)

        self.db = target
        self.assertEqual(self.authority(), retained)
        self.assertEqual(self.read("SELECT * FROM preview_environment"), environment)
        self.assertEqual(self.read("SELECT incarnation FROM deployment_history ORDER BY sequence"),
                         [(old,), (fresh,)])
        self.cli("resume", 2)
        self.source.unlink()
        self.manifest.unlink()
        self.assertEqual(self.cli("inspect", 0), report)
        self.assertEqual(local.recovery_validate(fresh, target), local.recovery_status(target))
        with self.assertRaises(local.LocalCommandError):
            local.recovery_validate(old, target)
        self.assertEqual(self.read("SELECT active FROM deployment"), [(0,)])
        self.assertEqual(self.authority(), retained)

        [(checkpoint,)] = self.read("SELECT hex(checkpoint) FROM ordinary_deferral")
        self.edit_retained("UPDATE ordinary_deferral SET checkpoint=x'7b7d'",
                           "ordinary_deferral_no_update")
        self.cli("inspect", 2)
        with self.assertRaises(local.LocalCommandError):
            local.recovery_validate(fresh, target)
        with self.assertRaises(local.LocalCommandError):
            local.recovery_activate(fresh, target)
        self.edit_retained(f"UPDATE ordinary_deferral SET checkpoint=x'{checkpoint}'",
                           "ordinary_deferral_no_update")
        self.assertEqual(self.authority(), retained)
        if self.read("SELECT 1 FROM invocation WHERE deadline_at_ms IS NOT NULL"):
            # Restore never renews an absolute cutoff: the copy stays passive.
            with self.assertRaises(local.LocalCommandError):
                local.recovery_activate(fresh, target)
            self.assertEqual(self.read("SELECT active FROM deployment"), [(0,)])
        else:
            # A settled checkpoint cut activates under a new incarnation
            # and has nothing left to run.
            activated = local.recovery_activate(fresh, target)
            self.assertTrue(activated["active"])
            self.assertNotIn(activated["incarnation"], (old, fresh))
            self.assertEqual(self.read("SELECT incarnation, active FROM deployment"),
                             [(activated["incarnation"], 1)])
            self.assertEqual(self.cli("inspect", 0), report)
        self.assertEqual(self.authority(), retained)
        self.db = source_db
        self.edit_retained("DELETE FROM ordinary_deferral", "ordinary_deferral_no_delete")
        absent = target.with_suffix(".damaged")
        with self.assertRaises(local.LocalCommandError):
            local.recovery_copy(source_db, absent, old)
        self.assertFalse(absent.exists())

    def test_yaml_checkpoint_authoring_is_passive_and_refuses_unsupported_variants(self):
        self.author_yaml(deadline=False)
        manifest = self.manifest.read_text()
        source = self.source.read_text()
        effect = self.db.with_suffix(".effect")
        self.source.write_text(source.replace("    if checkpoint is None:",
                              f"    Path({str(effect)!r}).touch()\n    if checkpoint is None:"))
        plan = local.plan(self.source, yaml=self.manifest)
        self.assertIn({"name": "poll", "inputs": {}, "deferral": "checkpoint_v1"}, plan["tasks"])
        self.assertFalse(effect.exists())
        self.assertFalse(self.db.exists())
        self.source.write_text(source)
        for crossed in (
            manifest.replace("checkpoint_v1", "true"),
            manifest.replace("checkpoint_v1", "checkpoint_v2"),
            manifest.replace("    deferral:", "    after: [z_independent]\n    deferral:"),
            manifest.replace("    deferral:",
                             "    inputs: {value: {task: z_independent, output: result}}\n    deferral:"),
            manifest.replace("    callable: tasks.z_independent",
                             "    callable: tasks.z_independent\n    deferral: checkpoint_v1"),
            manifest.replace("    deferral:", "    output_codec: json\n    deferral:"),
            manifest.replace("    deferral:", "    loss_policy: retry_safe\n    deferral:"),
            manifest.replace("    inputs:\n      answer: {task: poll, output: result}",
                             "    after: [poll]\n    trigger_rule: all_done"),
        ):
            self.manifest.write_text(crossed)
            self.assertIn(b"YAML_INVALID_DEFERRAL", self.cli("run", 2))
        self.manifest.write_text(manifest)
        for crossed in ("def poll(checkpoint):", "async def poll(*, checkpoint):",
                        "@task\ndef poll(*, checkpoint):"):
            self.source.write_text(source.replace("def poll(*, checkpoint):", crossed))
            self.assertIn(b"Python line", self.cli("run", 2))
        self.source.write_text(source)
        for options in ({"artifact_root": self.db.parent}, {"max_attempts": 1}):
            with self.assertRaises(local.PlanRefused) as refused:
                local.run(self.source, self.db, yaml=self.manifest, **options)
            self.assertIn("DEFERRAL_REQUEST_SCOPE", refused.exception.codes)
        with self.assertRaises(local.PlanRefused) as refused:
            local.rerun(self.source, from_db=self.db, tasks=["poll"], dry_run=True,
                        yaml=self.manifest)
        self.assertIn("DEFERRAL_REQUEST_SCOPE", refused.exception.codes)
        with self.assertRaises(local.PlanRefused) as refused:
            local.resume_linked(self.source, self.db, yaml=self.manifest)
        self.assertIn("DEFERRAL_REQUEST_SCOPE", refused.exception.codes)
        with self.assertRaises(local.PlanRefused) as refused:
            local.resume_linked(self.source, self.db, yaml=self.manifest, repair_source=self.source)
        self.assertIn("YAML_WITH_REPAIR", refused.exception.codes)
        self.assertFalse(self.db.exists())
        self.assertFalse(effect.exists())

    def test_plain_dag_takes_the_engine_and_other_formats_are_refused(self):
        # A DAG without deferral is an ordinary scalar plan: it runs on the
        # execution engine, whose v2 store is a different format (D7).
        self.source.write_text(
            "from rflow.local import task\n"
            "@task\ndef plain(): return False\n"
            "@task(inputs={'value': 'plain'})\ndef downstream(value):\n"
            "    assert value is False\n    return None\n"
        )
        ordinary = local.run(self.source, self.db)
        self.assertEqual(ordinary["route"], "engine")
        self.assertIs(ordinary["tasks"]["plain"]["value"], False)
        self.assertIsNone(ordinary["tasks"]["downstream"]["value"])
        (engine_format,) = self.read("PRAGMA user_version")[0]
        self.assertNotEqual(engine_format, _FORMAT)
        self.assertEqual(self.cli("inspect", 0), ordinary["tasks"])
        self.assertEqual(self.cli("resume", 0), ordinary["tasks"])
        for version in (70, _FORMAT, engine_format + 1):
            with self.subTest(version=version):
                self.edit_retained(f"PRAGMA user_version={version}")
                self.cli("inspect", 2)
                self.assertIn(b"ENGINE_STORE_FORMAT", self.cli("resume", 2))
                self.assertEqual(self.read("PRAGMA user_version"), [(version,)])
        self.edit_retained(f"PRAGMA user_version={engine_format}")
        self.assertEqual(self.cli("inspect", 0), ordinary["tasks"])

    def test_wrong_routes_and_malformed_authoring_refuse_before_submission(self):
        self.author()
        sqlite = ["--db", self.db]
        for args in (
            ["run", self.source, "--postgres"],
            ["resume", self.source, "--postgres"],
            *(
                ["run", self.source, *sqlite, f"--{opt}", "1"]
                for opt in ("yaml", "artifact-root", "max-attempts", "engine", "python")
            ),
            ["resume", self.source, *sqlite, "--artifact-root", "unused"],
            ["run", self.source, *sqlite, "--deferral"],
            ["inspect", *sqlite, "--deferral"],
        ):
            with self.subTest(args=args):
                result = subprocess.run([*console(), *args], capture_output=True)
                self.assertEqual((result.returncode, result.stdout), (2, b""), result.stderr)
                self.assertFalse(self.db.exists())
        for options in (
            {"postgres": True}, {"artifact_root": ""},
            {"max_attempts": 1}, {"workers": True},
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                local.run(self.source, self.db, **options)
        # Handcrafted frames and an attempt stop flag cannot select the route.
        wrong = subprocess.run(
            [_ENGINE, "run", "--postgres", "--python", sys.executable, "--workers", "1"],
            input=self.plan(), capture_output=True, check=False,
        )
        self.assertEqual((wrong.returncode, wrong.stdout), (2, b""))
        # A handcrafted frame whose declarations differ from the source (the
        # deferral facet dropped) is refused before anything is written: the
        # engine checks the frame against the source statically, as every
        # route does (stage 2 gaps), and never runs the module.
        fabricated = local._decode(self.plan())
        next(task for task in fabricated["tasks"] if task["name"] == "poll").pop("deferral")
        refused = self.cli("run", 2, frame=local._encode(fabricated))
        self.assertIn(b"invalid version-1 DAG request", refused)
        self.assertFalse(self.db.exists())
        self.author(mutate=lambda text: text.replace('"checkpoint_v1"', 'True'))
        self.assertIn(b'literal "checkpoint_v1"', self.cli("run", 2))
        with self.assertRaisesRegex(ValueError, 'literal "checkpoint_v1"'):
            local.run(self.source, self.db)
        self.assertFalse(self.db.exists())

    @observed
    def test_missing_worker_refuses_execution_but_inspect_is_passive(self):
        self.author()
        worker = _SITE / "rflow/_local_deferral_worker.py"
        hidden = worker.with_suffix(".hidden")
        first = self.incomplete(local.run, self.source, self.db, unclaimed=2)
        before = self.authority()
        worker.rename(hidden)
        try:
            self.source.rename(self.source.with_suffix(".hidden"))
            self.assertEqual(self.cli("inspect", 0), first)
            self.source.with_suffix(".hidden").rename(self.source)
            self.cli("resume", 2)
            self.assertEqual(self.authority(), before)
            self.db = self.db.with_name("fresh.sqlite")
            self.cli("run", 2)
            self.assertFalse(self.db.exists())
        finally:
            hidden.rename(worker)

    @observed
    def test_waiting_cut_with_cutoff_restores_passively(self):
        # The cut must still be waiting when run returns.
        self.author()
        first = self.incomplete(local.run, self.source, self.db, unclaimed=2)
        self.assertEqual(first["poll"]["status"], "deferred")
        before = self.authority()
        [(incarnation,)] = self.read("SELECT incarnation FROM deployment")
        self.assertEqual(local.recovery_status(self.db)["incarnation"], incarnation)
        local.recovery_deactivate(incarnation, self.db)
        target = self.db.with_suffix(".restored")
        staged = local.recovery_copy(self.db, target, incarnation)
        fresh = staged["incarnation"]
        self.assertNotEqual(fresh, incarnation)
        self.assertEqual(local.recovery_validate(fresh, target), local.recovery_status(target))
        # An absolute cutoff is never renewed by restore: the copy stays passive.
        with self.assertRaises(local.LocalCommandError):
            local.recovery_activate(fresh, target)
        self.assertEqual(self.authority(), before)
        source_db, self.db = self.db, target
        self.assertEqual(self.authority(), before)
        self.assertEqual(self.read("SELECT active FROM deployment"), [(0,)])
        self.db = source_db

    @observed
    def test_waiting_deferral_is_cancellable_and_cancelled_continuation_refuses_restore(self):
        self.author()
        first = self.incomplete(local.run, self.source, self.db, unclaimed=2)
        self.assertEqual(first["poll"]["status"], "deferred")
        [(incarnation,)] = self.read("SELECT incarnation FROM deployment")
        wait_for(first["poll"]["eligible_at_ms"])
        self.assertEqual(local.cancel("poll", self.db)["disposition"], "cancelled_before_dispatch")
        self.assertEqual(self.cli("inspect", 0)["poll"], {"status": "cancelled"})
        self.assertEqual(self.cli("resume", 1)["poll"], {"status": "cancelled"})
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred")])
        self.assertEqual(self.read("SELECT checkpoint FROM ordinary_deferral"), [(_CHECKPOINT,)])
        before = self.authority()
        with self.assertRaises(local.LocalCommandError):
            local.recovery_deactivate(incarnation, self.db)
        self.assertEqual(self.read("SELECT active FROM deployment"), [(1,)])
        # An owner may hold an inactive image even though public recovery
        # refuses this checkpoint history. Exercise it past the active gate.
        self.edit_retained("UPDATE deployment SET active=0")
        target = self.db.with_suffix(".restored")
        with self.assertRaises(local.LocalCommandError):
            local.recovery_copy(self.db, target, incarnation)
        with self.assertRaises(local.LocalCommandError):
            local.recovery_activate(incarnation, self.db)
        self.assertFalse(target.exists())
        self.assertEqual(self.read("SELECT active FROM deployment"), [(0,)])
        self.assertEqual(self.authority(), before)

    @observed
    def test_due_reentry_checks_worker_and_runs_with_a_compatible_interpreter(self):
        self.author(
            mutate=lambda text: text.replace(
                '@task(inputs={"answer": "poll"})\ndef dependent(answer):',
                '@task(inputs={"answer": "poll", "also_answer": "poll"}, '
                'after=["z_independent"])\ndef dependent(answer, also_answer):\n'
                '    assert answer == also_answer',
            ),
        )
        # A venv .pth runs in every ordinary interpreter, the task's included:
        # refused re-entries start no worker, an accepted one does.
        marker = self.db.with_name("substitution-ran")
        hook = _SITE / "substitution-test.pth"
        self.addCleanup(hook.unlink, missing_ok=True)
        first = self.incomplete(local.run, self.source, self.db, unclaimed=2)
        hook.write_text(f"import pathlib; pathlib.Path({str(marker)!r}).touch()\n")
        wait_for(first["poll"]["eligible_at_ms"])
        self.assertFalse(marker.exists())
        before = self.authority()
        self.gate.touch()
        frame = self.plan()
        for operand in ("engine", "python"):
            with self.subTest(operand=operand), self.assertRaises(TypeError):
                local.resume(self.source, self.db, **{operand: sys.executable})
        refusal = subprocess.run(
            [*self.argv("resume"), "--python", sys.executable], input=frame, capture_output=True,
            check=False,
        )
        self.assertEqual((refusal.returncode, refusal.stdout), (2, b""))

        @contextmanager
        def replaced(path, contents):
            # A private disposable fixture; do not modify the base interpreter.
            saved = path.with_name(path.name + ".approved")
            path.rename(saved)
            try:
                path.write_bytes(contents)
                path.chmod(0o700)
                yield
            finally:
                path.unlink()
                saved.rename(path)

        with replaced(_ENGINE, b"invalid executable"):
            with self.assertRaisesRegex(local.LocalCommandError, "cannot launch the bundled"):
                local.resume(self.source, self.db)
        unusable = self.db.with_name("unusable-python")
        result = subprocess.run(
            self.argv("resume", python=unusable), input=frame,
            capture_output=True, check=False,
        )
        self.assertEqual((result.returncode, result.stdout), (2, b""))
        worker = _SITE / "rflow/_local_deferral_worker.py"
        # Keep the identical byte count so this must check content, not size.
        with replaced(worker, b"#" + worker.read_bytes()[1:]):
            with self.assertRaises(local.LocalCommandError):
                local.resume(self.source, self.db)
        shadow = worker.with_suffix(".so")
        try:
            shadow.touch(exist_ok=False)
            with self.assertRaises(local.LocalCommandError):
                local.resume(self.source, self.db)
        finally:
            shadow.unlink(missing_ok=True)
        self.assertFalse(marker.exists())
        self.assertEqual(self.authority(), before)
        # Copy the same compatible runtime with different ELF bytes. This is an
        # ordinary Python launcher operand and does not require a builder pin.
        alternate = Path(sys.prefix) / "bin/checkpoint-test-python"
        self.addCleanup(alternate.unlink, missing_ok=True)
        alternate.write_bytes(Path(sys.executable).read_bytes() + b"compatible-runtime")
        alternate.chmod(0o700)
        result = subprocess.run(
            self.argv("resume", python=alternate), input=frame,
            capture_output=True, check=True,
        )
        final = json.loads(result.stdout)["tasks"]
        self.assertEqual(final["poll"]["value"], 42)
        self.assertEqual(final["dependent"]["value"], 43)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred"), (2, "accepted")])
        self.assertEqual(self.read("SELECT checkpoint FROM ordinary_deferral"), [(_CHECKPOINT,)])
        self.assertEqual(self.read("SELECT 1 FROM preview_retry_failure"), [])
        # The re-entered body ran in an ordinary interpreter with site enabled.
        self.assertTrue(marker.exists())


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_installed_wheel(wheel):
    dist = distribution("rflow")
    provenance = dist.read_text("local-preview-source.json")
    prov = json.loads(provenance)
    commit = prov["commit"]
    version = f"0.1.0.dev0+g{commit}"
    expected_archive = f"rustflow-source-{commit}.tar.gz"
    release = re.fullmatch(
        r"rustflow-source-(\d+\.\d+\.\d+)-alpha\.(\d+)\.tar\.gz",
        prov["source_archive"],
    )
    if release:
        version = f"{release[1]}a{release[2]}"
        expected_archive = release[0]
    tag = f"py3-none-manylinux_2_28_{platform.machine()}"
    info = f"rflow-{version}.dist-info"
    direct = json.loads(dist.read_text("direct_url.json"))
    expected_hash = direct["archive_info"]["hashes"]["sha256"]
    if (not wheel.is_absolute() or sha256(wheel) != expected_hash
             or not re.fullmatch(r"[0-9a-f]{40}", commit)
             or prov["profile"] != "dist" or "kind" in prov
             or prov["source_archive"] != expected_archive
             or prov["wheel_tag"] != tag or dist.version != version
             or wheel.name != f"rflow-{version}-{tag}.whl"):
        raise AssertionError("expected an exact pip-installed stock wheel")
    with zipfile.ZipFile(wheel) as archive:
        if (archive.read(f"{info}/local-preview-source.json") != provenance.encode()
                or f"Tag: {tag}\n" not in archive.read(f"{info}/WHEEL").decode()):
            raise AssertionError("wheel provenance, tag or membership mismatch")
        payload = {name for name in archive.namelist() if not name.startswith(info + "/")}
        native = "rflow/_bin/flow-local"
        if ({name for name in payload if "/_bin/" in name} != {native}
                or "rflow/_local_deferral_worker.py" not in payload
                or "rflow/_local_deferral_package.py" in payload):
            raise AssertionError("expected one native engine and the stock checkpoint worker")
        for name in payload:
            mode = 0o755 if name == native else 0o644
            expected = sha256(_SITE / name)
            if (stat.S_IMODE(archive.getinfo(name).external_attr >> 16) != mode
                    or hashlib.sha256(archive.read(name)).hexdigest() != expected):
                raise AssertionError(f"wheel payload mismatch: {name}")
    if (not os.access(_ENGINE, os.X_OK) or sha256(_ENGINE) != prov["native_sha256"]
            or sha256(wheel.parent / prov["source_archive"]) != prov["source_archive_sha256"]):
        raise AssertionError("stock native or source-archive provenance mismatch")


def verify_package():
    venv = Path(sys.prefix)
    repo = Path(__file__).resolve().parents[2]
    if (not _SITE.is_relative_to(venv)
            or Path(local.__file__).parent != _SITE / "rflow"
            or venv.is_relative_to(repo) or Path.cwd().is_relative_to(repo)
            or not sys.flags.isolated or not sys.dont_write_bytecode):
        raise AssertionError("run in the test venv with -IB from outside the checkout")
    if _WHEEL is not None:
        verify_installed_wheel(Path(_WHEEL))
    elif not os.access(_ENGINE, os.X_OK):
        raise AssertionError("expected stock source-built flow-local in test venv SDK")


if __name__ == "__main__":
    verify_package()
    result = unittest.main(exit=False)
    verify_package()
    raise SystemExit(not result.result.wasSuccessful())
