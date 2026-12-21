"""Run the ordinary checkpoint lifecycle against a source build or exact stock wheel."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
from importlib.metadata import distribution
import json
import os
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

from flow_sdk import local

_WHEEL = os.environ.get("RF_DEFERRAL_WHEEL")
_SITE = Path(local.__file__).absolute().parents[1]
_ENGINE = _SITE / "flow_sdk/_bin/flow-local"
_FORMAT = 106
_CHECKPOINT = b'{"cursor":7,"poll":"pending"}'
# Every wake and retry delay is long enough that the command which records it
# has returned before it elapses, even on a loaded gate host. A shorter delay
# lets that command re-enter the checkpoint or retry itself and races the
# observed state (see gate failures on a45f64a7 and 5ebe3792).
_WAKE_MS = 6000
_RETRY_MS = 4000
_PLACED_RETRY_MS = 6000
_INDEPENDENT_RETRY_MS = 13000

_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "crates/flow-cli/src/bin/local_preview/authored_deferral.py"
).read_text(encoding="utf-8")


def now_ms():
    return time.time_ns() // 1_000_000


def wait_for(at):
    stop = time.monotonic() + 30
    while now_ms() < at + 20:
        if time.monotonic() >= stop:
            raise AssertionError(f"clock did not reach expected bounded wake {at}")
        time.sleep(0.01)


def console():
    if _WHEEL is not None:
        return [Path(sys.prefix) / "bin/flow"]
    return [sys.executable, "-IB", "-m", "flow_sdk._local_cli"]


class OrdinaryDeferralLifecycle(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db, self.source, self.gate = (
            root / "native.sqlite", root / "tasks.py", root / "succeed"
        )
        self.manifest = None

    def author(self, *, delay=_WAKE_MS, budget=30000, mutate=lambda code: code):
        cutoff = now_ms() + budget
        text = (_FIXTURE.replace("PINNED_CUTOFF", str(cutoff))
                .replace("RETRY_GATE", repr(str(self.gate)))
                .replace("def independent", "def z_independent")
                .replace("@task\ndef z_independent", f"@task(deadline_at_ms={cutoff})\ndef z_independent")
                .replace("delay_ms=2000", f"delay_ms={delay}")
                .replace('"delay_ms": 1200,', f'"delay_ms": {_RETRY_MS},'))
        self.source.write_text(mutate(text), encoding="utf-8")
        return cutoff

    def author_yaml(self, *, placed=False, **options):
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
        if not placed:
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

    def cli(self, verb, code, *, frame=None, placement=None):
        if frame is None:
            args = [
                *console(), verb, *([] if verb == "inspect" else [self.source]),
                "--db", self.db,
            ]
            if placement is not None:
                args.extend(("--placement", placement))
            elif verb != "inspect":
                args.extend(("--workers", "1"))
            if self.manifest is not None and verb != "inspect":
                args.extend(("--yaml", self.manifest))
        else:
            args = self.argv(verb)
        result = subprocess.run(
            args, input=frame, capture_output=True, timeout=12,
            check=False,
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

    def incomplete(self, call, *args):
        with self.assertRaises(local.LocalRunIncomplete) as caught:
            call(*args)
        return caught.exception.report["tasks"]

    def placed_source(self, *, loss=False):
        def scalar(code):
            text = re.sub(r"^    deadline_at_ms=\d+,\n", "", code, flags=re.MULTILINE)
            text = re.sub(r"^@task\(deadline_at_ms=\d+\)$", "@task", text, flags=re.MULTILINE)
            text = text.replace(
                f'{{"delay_ms": {_RETRY_MS}, "max_retries": 1, "backoff": "exponential"}}',
                f'{{"delay_ms": {_PLACED_RETRY_MS}}}',
            )
            if loss:
                text = text.replace("        raise RetryTask()", "        __import__('os')._exit(11)")
                text = text.replace(
                    "@task\ndef z_independent():\n    return False",
                    f'@task(retry={{"delay_ms": {_INDEPENDENT_RETRY_MS}}})\ndef z_independent():\n'
                    f"    if not Path({str(self.gate)!r}).exists():\n"
                    "        raise RetryTask()\n    return False",
                )
            return text

        self.author(mutate=scalar)
        return self.source.read_text(encoding="utf-8")

    def placement(self, slot, expected=None):
        config = {
            "profiles": {slot: {"capabilities": ["scalar"]}, "decoy": {}},
            "requires": {task: ["scalar"] for task in ("poll", "dependent", "z_independent")},
        }
        if expected is not None:
            config["expected_revision"] = expected
        path = self.db.with_suffix(".placement.json")
        path.write_text(json.dumps(config), encoding="utf-8")
        return path, config

    def placed_attempts(self):
        return self.read(
            "SELECT a.epoch,a.id,a.state,a.placement_revision,w.logical_id,a.worker "
            "FROM attempt a JOIN worker w ON w.incarnation=a.worker WHERE a.task='poll' ORDER BY a.epoch"
        )

    def test_placed_deferral_survives_early_replacement_and_one_fixed_retry(self):
        self.author()
        path, _ = self.placement("initial")
        self.assertIn(b"DEADLINE_REQUEST_SCOPE",
                      self.cli("run", 2, placement=path))
        self.assertFalse(self.db.exists())
        exact = self.placed_source()
        path, _ = self.placement("initial")
        first = self.cli("run", 1, placement=path)
        [(at, wake, checkpoint)] = self.read(
            "SELECT deferred_at_ms, eligible_at_ms, checkpoint FROM ordinary_deferral"
        )
        self.assertEqual((wake - at, checkpoint), (_WAKE_MS, _CHECKPOINT))
        journal = self.read("SELECT * FROM ordinary_deferral")
        self.assertEqual(first["poll"], {"status": "deferred", "eligible_at_ms": wake})
        self.assertIs(first["z_independent"]["value"], False)
        original = self.placed_attempts()
        self.assertEqual(original[0][2:5], ("deferred", 1, "initial"))
        self.assertEqual(self.read("SELECT * FROM preview_retry_failure"), [])

        path, replacement = self.placement("early", 1)
        self.assertLess(now_ms(), wake)
        with self.assertRaises(local.LocalRunIncomplete) as early:
            local.resume(self.source, self.db, placement=replacement)
        self.assertEqual(early.exception.report["tasks"], first)
        self.assertEqual(early.exception.report["placement_revision"], 2)
        self.assertEqual(self.read("SELECT max(revision) FROM placement_policy"), [(2,)])
        self.assertEqual(self.placed_attempts(), original)
        self.assertEqual(self.read("SELECT * FROM ordinary_deferral"), journal)
        self.assertEqual(self.cli("inspect", 0), first)

        before = self.authority()
        policies = self.read("SELECT * FROM placement_policy ORDER BY revision")
        self.cli("resume", 2)  # Missing the placement CAS.
        self.cli("resume", 2, placement=path)  # Stale CAS.
        path, changed = self.placement("replacement", 2)
        changed["requires"]["poll"] = []
        path.write_text(json.dumps(changed), encoding="utf-8")
        self.cli("resume", 2, placement=path)  # Drift in the bound requirements.
        path, _ = self.placement("replacement", 2)
        self.source.write_text(exact.replace("return 42", "return 91"), encoding="utf-8")
        self.cli("resume", 2, placement=path)
        self.source.write_text(exact, encoding="utf-8")
        self.assertEqual(self.authority(), before)
        self.assertEqual(self.read("SELECT * FROM placement_policy ORDER BY revision"), policies)

        wait_for(wake)
        waiting = self.cli("resume", 1, placement=path)
        [(epoch, failed_at, retry_wake)] = self.read(
            "SELECT epoch,failed_at_ms,eligible_at_ms FROM preview_retry_failure"
        )
        self.assertEqual((epoch, retry_wake - failed_at), (2, _PLACED_RETRY_MS))
        self.assertEqual(waiting["poll"], {"status": "retry_waiting", "eligible_at_ms": retry_wake})
        self.assertEqual(waiting["dependent"], {"status": "pending"})
        path, _ = self.placement("retry", 3)
        wait_for(retry_wake)
        self.gate.touch()
        final = self.cli("resume", 0, placement=path)
        self.assertEqual((final["poll"]["value"], final["dependent"]["value"]), (42, 43))
        attempts = self.placed_attempts()
        self.assertEqual(attempts[:1], original)
        self.assertEqual([(row[0], *row[2:5]) for row in attempts],
                         [(1, "deferred", 1, "initial"), (2, "retry_failed", 3, "replacement"),
                          (3, "accepted", 4, "retry")])
        self.assertEqual(len({row[1] for row in attempts}), 3)
        self.assertEqual(len({row[5] for row in attempts}), 3)
        self.assertEqual(self.read("SELECT * FROM ordinary_deferral"), journal)

    def test_placed_unknown_continuation_is_held_while_independent_retry_progresses(self):
        self.placed_source(loss=True)
        path, _ = self.placement("initial")
        first = self.cli("run", 1, placement=path)
        self.assertEqual(first["z_independent"]["status"], "retry_waiting")
        journal = self.read("SELECT * FROM ordinary_deferral")
        path, _ = self.placement("lost", 1)
        wait_for(first["poll"]["eligible_at_ms"])
        self.cli("resume", 2, placement=path)
        before = self.placed_attempts()
        self.assertEqual([(row[0], *row[2:5]) for row in before],
                         [(1, "deferred", 1, "initial"), (2, "dispatch", 2, "lost")])
        [(lease,)] = self.read("SELECT deadline FROM attempt WHERE task='poll' AND epoch=2")

        wait_for(first["z_independent"]["eligible_at_ms"])
        self.gate.touch()
        path, _ = self.placement("peer", 2)
        with subprocess.Popen(
            [*console(), "resume", self.source, "--db", self.db, "--placement", path],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as runner:
            try:
                limit = time.monotonic() + 8
                while not self.read("SELECT 1 FROM accepted WHERE task='z_independent' AND epoch=2"):
                    self.assertIsNone(runner.poll())
                    self.assertLess(time.monotonic(), limit)
                    time.sleep(0.01)
                self.assertLess(now_ms(), lease)
                stdout, stderr = runner.communicate(timeout=40)
                self.assertEqual(runner.returncode, 1, (stdout, stderr))
            finally:
                if runner.poll() is None:
                    runner.kill()
        tasks = json.loads(stdout)["tasks"]
        self.assertIs(tasks["z_independent"]["value"], False)
        self.assertEqual(tasks["poll"], {"status": "held"})
        self.assertEqual(tasks["dependent"], {"status": "blocked"})
        self.assertEqual(self.placed_attempts(),
                         [before[0], (*before[1][:2], "held", *before[1][3:])])
        self.assertEqual(self.read("SELECT task,epoch FROM preview_retry_failure"),
                         [("z_independent", 1)])
        self.assertEqual(self.read("SELECT * FROM ordinary_deferral"), journal)

    def test_cli_sdk_reopen_independence_exact_pin_and_classified_retry(self):
        cutoff = self.author()
        first = self.cli("run", 1)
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
        self.assertLess(now_ms(), wake, "early resume must exercise a future wake")
        self.assertEqual(self.incomplete(local.resume, self.source, self.db), first)
        self.assertEqual(self.authority(), retained)
        wait_for(wake)
        original = self.source.read_text(encoding="utf-8")
        self.source.write_text(original.replace("return 42", "return 91"), encoding="utf-8")
        before_mismatch = self.authority()
        self.assertIn(b"resume plan does not match the retained DAG", self.cli("resume", 2))
        self.assertEqual(self.authority(), before_mismatch)
        self.source.write_text(original, encoding="utf-8")

        retry = self.incomplete(local.resume, self.source, self.db)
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

    def test_corrupt_missing_or_multiple_witnesses_refuse_before_work(self):
        self.author()
        self.incomplete(local.run, self.source, self.db)
        [(wake,)] = self.read("SELECT eligible_at_ms FROM ordinary_deferral")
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

    def test_changed_retry_wake_refuses_before_registration(self):
        self.author()
        self.cli("run", 1)
        [(wake,)] = self.read("SELECT eligible_at_ms FROM ordinary_deferral")
        wait_for(wake)
        self.cli("resume", 1)
        [(retry_wake,)] = self.read("SELECT eligible_at_ms FROM preview_retry_failure")
        wait_for(retry_wake)
        self.edit_retained("UPDATE preview_retry_failure SET eligible_at_ms=eligible_at_ms+1")
        before = self.authority()
        self.cli("inspect", 2)
        self.cli("resume", 2)
        self.assertEqual(self.authority(), before)

    def test_two_reopened_controllers_share_one_continuation(self):
        self.author(
            mutate=lambda text: "import time\n" + text.replace(
                "    return 42", "    time.sleep(0.2)\n    return 42"
            ),
        )
        self.cli("run", 1)
        [(wake,)] = self.read("SELECT eligible_at_ms FROM ordinary_deferral")
        self.gate.touch()
        wait_for(wake)
        with ThreadPoolExecutor(2) as peers:
            reports = list(peers.map(lambda _: self.cli("resume", 0), range(2)))
        self.assertEqual(reports[0], reports[1])
        self.assertEqual(reports[0]["dependent"]["value"], 43)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred"), (2, "accepted")])
        self.assertEqual(self.read("SELECT 1 FROM preview_retry_failure"), [])

    def test_cutoff_preserves_ended_deferral_without_dispatch(self):
        # Leave room for the first process to report and stop while the
        # continuation is still asleep, including on a loaded build host.
        cutoff = self.author(budget=2 * _WAKE_MS)
        first = self.incomplete(local.run, self.source, self.db)
        self.assertEqual(first["poll"]["status"], "deferred")
        wait_for(cutoff)
        expired = {"status": "deadline_expired", "deadline_at_ms": cutoff}
        self.assertEqual(local.inspect(self.db)["tasks"]["poll"], expired)
        self.assertEqual(self.incomplete(local.resume, self.source, self.db)["poll"], expired)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred")])
        self.assertEqual(self.read("SELECT task FROM accepted"), [("z_independent",)])

    def test_killed_controller_after_private_claim_is_held_not_replayed(self):
        self.check_lost_continuation(self.author)

    def test_yaml_killed_controller_after_private_claim_is_held_not_replayed(self):
        self.check_lost_continuation(self.author_yaml)

    def check_lost_continuation(self, author):
        cutoff = author(
            budget=20000,
            mutate=lambda text: "import time\n" + text.replace("    return 42", "    time.sleep(4)\n    return 42"),
        )
        self.cli("run", 1)
        [(wake,)] = self.read("SELECT eligible_at_ms FROM ordinary_deferral")
        wait_for(wake)
        self.gate.touch()
        with subprocess.Popen(
            self.argv("resume"), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as runner:
            try:
                runner.stdin.write(self.plan())
                runner.stdin.close()
                until = time.monotonic() + 15
                while not self.read("SELECT 1 FROM attempt WHERE task='poll' AND epoch=2 AND state='dispatch'"):
                    self.assertIsNone(runner.poll())
                    self.assertLess(time.monotonic(), until)
                    time.sleep(0.005)
                [(incarnation,)] = self.read("SELECT incarnation FROM deployment")
                with self.assertRaises(local.LocalCommandError):
                    local.recovery_deactivate(incarnation, self.db)
                runner.kill()
                self.assertLess(runner.wait(timeout=5), 0)
            finally:
                if runner.poll() is None:
                    runner.kill()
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

    def test_yaml_exact_pins_and_one_continuation_with_and_without_placement(self):
        for placed in (False, True):
            with self.subTest(placed=placed):
                self.db = self.db.with_name(f"yaml-{placed}.sqlite")
                self.author_yaml(placed=placed)
                self.gate.touch()
                path, policy = self.placement("initial") if placed else (None, None)
                with self.assertRaises(local.LocalRunIncomplete) as initial:
                    local.run(self.source, self.db, yaml=self.manifest, placement=policy)
                first = initial.exception.report["tasks"]
                journal = self.read("SELECT * FROM ordinary_deferral")
                original = self.placed_attempts() if placed else self.read(
                    "SELECT epoch,id,state FROM attempt WHERE task='poll' ORDER BY epoch")
                wake = first["poll"]["eligible_at_ms"]
                self.assertIs(first["z_independent"]["value"], False)
                self.assertLess(now_ms(), wake)
                if placed:
                    path, _ = self.placement("early", 1)
                self.assertEqual(self.cli("resume", 1, placement=path), first)
                if placed:
                    self.assertEqual(self.placed_attempts(), original)
                    path, _ = self.placement("replacement", 2)
                before = self.authority()
                for pinned in (self.source, self.manifest):
                    exact = pinned.read_bytes()
                    pinned.write_bytes(exact + b"\n# crossed bytes\n")
                    self.cli("resume", 2, placement=path)
                    pinned.write_bytes(exact)
                self.assertEqual(self.authority(), before)
                wait_for(wake)
                if placed:
                    final = self.cli("resume", 0, placement=path)
                    attempts = self.placed_attempts()
                    self.assertEqual(attempts[:1], original)
                    self.assertEqual([row[2:5] for row in attempts],
                                     [("deferred", 1, "initial"), ("accepted", 3, "replacement")])
                    path, _ = self.placement("last", 3)
                else:
                    with ThreadPoolExecutor(2) as peers:
                        final, other = peers.map(lambda _: self.cli("resume", 0), range(2))
                    self.assertEqual(final, other)
                    self.assertEqual(self.read(
                        "SELECT epoch,id,state FROM attempt WHERE task='poll' AND epoch=1"), original)
                self.assertEqual(final["dependent"]["value"], 43)
                self.assertEqual(self.cli("resume", 0, placement=path), final)
                self.assertEqual(self.read("SELECT epoch,state FROM attempt WHERE task='poll' ORDER BY epoch"),
                                 [(1, "deferred"), (2, "accepted")])
                self.assertEqual(self.read("SELECT * FROM ordinary_deferral"), journal)
                self.assertEqual(self.read("SELECT 1 FROM preview_retry_failure"), [])
                self.check_passive_copy(final, path)

    def check_passive_copy(self, report, placement):
        source_db = self.db
        target = self.db.with_suffix(".restored")
        retained = self.authority()
        environment = self.read("SELECT * FROM preview_environment")
        if placement is not None:
            admissions = self.placed_attempts()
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
        if placement is not None:
            self.assertEqual(self.placed_attempts(), admissions)
        self.cli("resume", 2, placement=placement)
        self.source.unlink()
        self.manifest.unlink()
        if placement is not None:
            placement.unlink()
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
        self.author_yaml(placed=True)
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
            "from flow_sdk.local import task\n"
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
                for opt in ("yaml", "placement", "artifact-root", "max-attempts", "engine", "python")
            ),
            ["resume", self.source, *sqlite, "--artifact-root", "unused"],
            ["run", self.source, *sqlite, "--deferral"],
            ["inspect", *sqlite, "--deferral"],
        ):
            with self.subTest(args=args):
                result = subprocess.run([*console(), *args], capture_output=True, timeout=5)
                self.assertEqual((result.returncode, result.stdout), (2, b""), result.stderr)
                self.assertFalse(self.db.exists())
        for options in (
            {"postgres": True}, {"placement": {}}, {"artifact_root": ""},
            {"max_attempts": 1}, {"workers": True},
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                local.run(self.source, self.db, **options)
        # Handcrafted frames and an attempt stop flag cannot select the route.
        wrong = subprocess.run(
            [_ENGINE, "run", "--postgres", "--python", sys.executable, "--workers", "1"],
            input=self.plan(), capture_output=True, timeout=5, check=False,
        )
        self.assertEqual((wrong.returncode, wrong.stdout), (2, b""))
        # A handcrafted frame without the deferral facet is an ordinary plan:
        # the engine runs it as declared. An attempt imports the module and
        # calls the task without a checkpoint, so the deferral task fails as
        # a task and nothing of it is accepted; a task the frame declares
        # as the source does runs (the worker no longer re-reads the plan
        # per attempt, recorded in the stage 3 differences).
        fabricated = local._decode(self.plan())
        next(task for task in fabricated["tasks"] if task["name"] == "poll").pop("deferral")
        refused = self.cli("run", 1, frame=local._encode(fabricated))
        self.assertEqual(refused["poll"]["state"], "failed", refused)
        self.assertEqual(refused["poll"]["failure_class"], "task")
        self.assertIn("checkpoint", refused["poll"]["failure_message"])
        self.assertEqual(refused["dependent"]["state"], "upstream_failed")
        self.assertNotIn("value", refused["poll"])
        self.assertNotIn("value", refused["dependent"])
        self.assertEqual(refused["z_independent"]["state"], "succeeded")
        self.db.unlink()
        for sidecar in ("-wal", "-shm"):
            self.db.with_name(self.db.name + sidecar).unlink(missing_ok=True)
        self.author(mutate=lambda text: text.replace('"checkpoint_v1"', 'True'))
        self.assertIn(b'literal "checkpoint_v1"', self.cli("run", 2))
        with self.assertRaisesRegex(ValueError, 'literal "checkpoint_v1"'):
            local.run(self.source, self.db)
        self.assertFalse(self.db.exists())

    def test_missing_worker_refuses_execution_but_inspect_is_passive(self):
        self.author()
        worker = _SITE / "flow_sdk/_local_deferral_worker.py"
        hidden = worker.with_suffix(".hidden")
        first = self.incomplete(local.run, self.source, self.db)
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

    def test_waiting_cut_with_cutoff_restores_passively(self):
        # The cut must still be waiting when run returns (see _WAKE_MS).
        self.author()
        first = self.incomplete(local.run, self.source, self.db)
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

    def test_waiting_deferral_is_cancellable_and_cancelled_continuation_refuses_restore(self):
        self.author()
        first = self.incomplete(local.run, self.source, self.db)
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

    def test_due_reentry_checks_worker_and_runs_with_a_compatible_interpreter(self):
        self.author(
            mutate=lambda text: text.replace(
                '@task(inputs={"answer": "poll"})\ndef dependent(answer):',
                '@task(inputs={"answer": "poll", "also_answer": "poll"}, '
                'after=["z_independent"])\ndef dependent(answer, also_answer):\n'
                '    assert answer == also_answer',
            ),
        )
        # `-I` alone would still execute a venv .pth on every worker spawn.
        marker = self.db.with_name("substitution-ran")
        hook = _SITE / "substitution-test.pth"
        self.addCleanup(hook.unlink, missing_ok=True)
        first = self.incomplete(local.run, self.source, self.db)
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
            timeout=5, check=False,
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
            capture_output=True, timeout=5, check=False,
        )
        self.assertEqual((result.returncode, result.stdout), (2, b""))
        worker = _SITE / "flow_sdk/_local_deferral_worker.py"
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
            capture_output=True, timeout=5, check=True,
        )
        final = json.loads(result.stdout)["tasks"]
        self.assertEqual(final["poll"]["value"], 42)
        self.assertEqual(final["dependent"]["value"], 43)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred"), (2, "accepted")])
        self.assertEqual(self.read("SELECT checkpoint FROM ordinary_deferral"), [(_CHECKPOINT,)])
        self.assertEqual(self.read("SELECT 1 FROM preview_retry_failure"), [])
        self.assertFalse(marker.exists())


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_installed_wheel(wheel):
    dist = distribution("rustflow-local-preview")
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
    tag = f"cp3{sys.version_info.minor}-none-linux_x86_64"
    info = f"rustflow_local_preview-{version}.dist-info"
    direct = json.loads(dist.read_text("direct_url.json"))
    expected_hash = direct["archive_info"]["hashes"]["sha256"]
    if (not wheel.is_absolute() or sha256(wheel) != expected_hash
             or not re.fullmatch(r"[0-9a-f]{40}", commit)
             or prov["profile"] != "release" or "kind" in prov
             or prov["source_archive"] != expected_archive
             or prov["wheel_tag"] != tag or dist.version != version
             or wheel.name != f"rustflow_local_preview-{version}-{tag}.whl"):
        raise AssertionError("expected an exact pip-installed stock wheel")
    with zipfile.ZipFile(wheel) as archive:
        if (archive.read(f"{info}/local-preview-source.json") != provenance.encode()
                or f"Tag: {tag}\n" not in archive.read(f"{info}/WHEEL").decode()):
            raise AssertionError("wheel provenance, tag or membership mismatch")
        payload = {name for name in archive.namelist() if not name.startswith(info + "/")}
        native = "flow_sdk/_bin/flow-local"
        if ({name for name in payload if "/_bin/" in name} != {native}
                or "flow_sdk/_local_deferral_worker.py" not in payload
                or "flow_sdk/_local_deferral_package.py" in payload):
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
            or Path(local.__file__).parent != _SITE / "flow_sdk"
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
