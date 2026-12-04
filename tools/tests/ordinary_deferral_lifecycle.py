"""One CLI/SDK lifecycle for the source fixture and private staged package."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from flow_sdk import _local_deferral as candidate, local

_ENGINE = os.environ.get("RF_DEFERRAL_CANDIDATE_ENGINE")
_STAGED = os.environ.get("RF_DEFERRAL_STAGED") == "1"
if _STAGED:
    from flow_sdk import _local_deferral_package as package

    _SDK = package
    _ENGINE_KW = {}
    _SITE = Path(package.__file__).absolute().parents[1]
    _ENGINE = _SITE / "flow_sdk/_bin/flow-local-deferral"
    _DEFAULT = _SITE / "flow_sdk/_bin/flow-local"
else:
    _SDK = candidate
    _ENGINE_KW = {"engine": _ENGINE}
    _DEFAULT = _ENGINE

_SELECTOR = "__sqlite_deferral_candidate"
_CHECKPOINT = b'{"cursor":7,"poll":"pending"}'
_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "crates/flow-cli/src/bin/local_preview/authored_deferral.py"
).read_text(encoding="utf-8")


def now_ms():
    return time.time_ns() // 1_000_000


def wait_for(at):
    stop = time.monotonic() + 7
    while now_ms() < at + 20:
        if time.monotonic() >= stop:
            raise AssertionError(f"clock did not reach expected bounded wake {at}")
        time.sleep(0.01)


class OrdinaryDeferralLifecycle(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db, self.source, self.gate = (
            root / "native.sqlite", root / "tasks.py", root / "succeed"
        )

    def author(self, *, delay=3000, budget=18000, mutate=lambda code: code):
        cutoff = now_ms() + budget
        text = (_FIXTURE.replace("PINNED_CUTOFF", str(cutoff))
                .replace("RETRY_GATE", repr(str(self.gate)))
                .replace("def independent", "def z_independent")
                .replace("@task\ndef z_independent", f"@task(deadline_at_ms={cutoff})\ndef z_independent")
                .replace("delay_ms=2000", f"delay_ms={delay}"))
        self.source.write_text(mutate(text), encoding="utf-8")
        return cutoff

    def argv(self, verb, *, private=True):
        return [
            _ENGINE if private else _DEFAULT, *([_SELECTOR] if private else []),
            verb, "--db", str(self.db),
            *([] if verb == "inspect" or (_STAGED and private) else ["--python", sys.executable]),
            *([] if verb == "inspect" else ["--workers", "1"]),
        ]

    def plan(self):
        return local._encode(candidate._execution_plan(self.source))

    def cli(self, verb, code, *, private=True, frame=None):
        if frame is None and verb != "inspect":
            frame = self.plan()
        result = subprocess.run(
            self.argv(verb, private=private), input=frame, capture_output=True, timeout=12,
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
            call(*args, **_ENGINE_KW)
        return caught.exception.report["tasks"]

    def test_cli_sdk_reopen_independence_exact_pin_and_classified_retry(self):
        cutoff = self.author()
        self.cli("run", 2, private=False)
        self.assertFalse(self.db.exists())
        first = self.cli("run", 1)
        self.assertEqual(self.read("PRAGMA user_version"), [(72,)])
        [(deferred_at, wake, checkpoint)] = self.read(
            "SELECT deferred_at_ms, eligible_at_ms, checkpoint FROM ordinary_deferral"
        )
        self.assertEqual(checkpoint, _CHECKPOINT)
        self.assertEqual(wake, deferred_at + 3000)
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
        self.assertEqual(_SDK.inspect(self.db, **_ENGINE_KW)["tasks"], first)
        self.cli("inspect", 2, private=False)
        self.assertLess(now_ms(), wake, "early resume must exercise a future wake")
        self.assertEqual(self.incomplete(_SDK.resume, self.source, self.db), first)
        self.assertEqual(self.authority()[:2], retained[:2])
        self.assertEqual(self.authority()[3:], retained[3:])
        wait_for(wake)
        original = self.source.read_text(encoding="utf-8")
        self.source.write_text(original.replace("return 42", "return 91"), encoding="utf-8")
        before_mismatch = self.authority()
        self.assertIn(b"resume plan does not match the retained ordinary DAG", self.cli("resume", 2))
        self.assertEqual(self.authority(), before_mismatch)
        self.source.write_text(original, encoding="utf-8")

        retry = self.incomplete(_SDK.resume, self.source, self.db)
        [(epoch, failed_at, retry_wake)] = self.read(
            "SELECT epoch, failed_at_ms, eligible_at_ms FROM preview_retry_failure"
        )
        self.assertEqual((epoch, retry_wake - failed_at), (2, 1200))
        self.assertEqual(retry["poll"], {"status": "retry_waiting", "eligible_at_ms": retry_wake})
        self.assertEqual(retry["dependent"], {"status": "pending"})
        self.assertEqual(retry["z_independent"], first["z_independent"])
        self.assertEqual(self.cli("inspect", 0), retry)
        wait_for(retry_wake)
        self.gate.touch()
        final = _SDK.resume(self.source, self.db, **_ENGINE_KW)["tasks"]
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
        self.author(delay=500)
        self.incomplete(_SDK.run, self.source, self.db)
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
        self.author(delay=400)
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
            delay=500, mutate=lambda text: "import time\n" + text.replace(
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
        cutoff = self.author(delay=400, budget=2400)
        first = self.incomplete(_SDK.run, self.source, self.db)
        self.assertEqual(first["poll"]["status"], "deferred")
        wait_for(cutoff)
        expired = {"status": "deadline_expired", "deadline_at_ms": cutoff}
        self.assertEqual(_SDK.inspect(self.db, **_ENGINE_KW)["tasks"]["poll"], expired)
        self.assertEqual(self.incomplete(_SDK.resume, self.source, self.db)["poll"], expired)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred")])
        self.assertEqual(self.read("SELECT task FROM accepted"), [("z_independent",)])

    def test_killed_controller_after_private_claim_is_held_not_replayed(self):
        cutoff = self.author(
            delay=500, budget=4500,
            mutate=lambda text: "import time\n" + text.replace("    return 42", "    time.sleep(2)\n    return 42"),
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
                until = time.monotonic() + 3
                while not self.read("SELECT 1 FROM attempt WHERE task='poll' AND epoch=2 AND state='dispatch'"):
                    self.assertIsNone(runner.poll())
                    self.assertLess(time.monotonic(), until)
                    time.sleep(0.005)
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

    @unittest.skipUnless(_STAGED, "package-only control")
    def test_staged_authoring_does_not_activate_default_dispatch(self):
        self.source.write_text("from flow_sdk.local import task\n@task\ndef plain():\n    return False\n")
        with self.assertRaisesRegex(ValueError, "explicit opt-in"):
            _SDK.run(self.source, self.db)
        self.assertFalse(self.db.exists())
        ordinary = local.run(self.source, self.db)
        self.assertIs(ordinary["tasks"]["plain"]["value"], False)
        self.assertEqual(self.read("PRAGMA user_version"), [(70,)])
        result = subprocess.run(
            [_ENGINE, "inspect", "--db", self.db], capture_output=True, timeout=5, check=False,
        )
        self.assertEqual((result.returncode, result.stdout), (2, b""))
        result = subprocess.run(
            [_DEFAULT, _SELECTOR, "inspect", "--db", self.db],
            capture_output=True, timeout=5, check=False,
        )
        self.assertEqual((result.returncode, result.stdout), (2, b""))
        self.author()
        with self.assertRaises(ValueError):
            local.run(self.source, self.db.with_name("refused.sqlite"))
        self.assertFalse(self.db.with_name("refused.sqlite").exists())

    @unittest.skipUnless(_STAGED, "package-only control")
    def test_due_package_reentry_refuses_launcher_and_worker_substitutions_before_claim(self):
        self.author(delay=500)
        # `-I` alone would still execute a venv .pth on every worker spawn.
        marker = self.db.with_name("substitution-ran")
        hook = _SITE / "substitution-test.pth"
        self.addCleanup(hook.unlink, missing_ok=True)
        hook.write_text(f"import pathlib; pathlib.Path({str(marker)!r}).touch()\n")
        first = self.incomplete(_SDK.run, self.source, self.db)
        wait_for(first["poll"]["eligible_at_ms"])
        self.assertFalse(marker.exists())
        before = self.authority()
        self.gate.touch()
        fake = self.db.with_name("fake-launcher")
        fake.write_text(f'#!/bin/sh\n: > "{marker}"\nexit 99\n')
        fake.chmod(0o700)
        frame = self.plan()
        with self.assertRaises(TypeError):
            _SDK.resume(self.source, self.db, engine=fake)
        refusal = subprocess.run(
            [*self.argv("resume"), "--python", fake], input=frame, capture_output=True,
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

        with replaced(_ENGINE, fake.read_bytes()):
            with self.assertRaisesRegex(local.LocalCommandError, "engine binding refused"):
                _SDK.resume(self.source, self.db)
        with replaced(Path(sys.prefix) / "bin/python", fake.read_bytes()):
            self.assertIn(b"package or interpreter binding refused", self.cli("resume", 2))
        worker = _SITE / "flow_sdk/_local_deferral_worker.py"
        # Keep the identical byte count so this must check content, not size.
        with replaced(worker, worker.read_bytes().replace(b"Private", b"Forged ", 1)):
            self.assertIn(b"package or interpreter binding refused", self.cli("resume", 2))
        shadow = worker.with_suffix(".so")
        try:
            shadow.touch(exist_ok=False)
            self.assertIn(b"package or interpreter binding refused", self.cli("resume", 2))
        finally:
            shadow.unlink(missing_ok=True)
        self.assertFalse(marker.exists())
        self.assertEqual(self.authority(), before)
        final = _SDK.resume(self.source, self.db)["tasks"]
        self.assertEqual(final["poll"]["value"], 42)
        self.assertEqual(final["dependent"]["value"], 43)
        self.assertEqual(self.read("SELECT epoch, state FROM attempt WHERE task='poll'"),
                         [(1, "deferred"), (2, "accepted")])
        self.assertEqual(self.read("SELECT checkpoint FROM ordinary_deferral"), [(_CHECKPOINT,)])
        self.assertFalse(marker.exists())


def verify_stage():
    venv = Path(sys.prefix)
    stage = venv.parent
    prov = json.loads((stage / "stage-source.json").read_bytes())
    if (prov["kind"] != "private-deferral-stage-not-a-wheel"
            or _SITE != venv / f"lib/python3.{sys.version_info.minor}/site-packages"
            or Path(local.__file__).parent != _SITE / "flow_sdk"
            or stage.is_relative_to(Path(__file__).resolve().parents[2])
            or Path.cwd().is_relative_to(Path(__file__).resolve().parents[2])):
        raise AssertionError("run with the private staged venv from outside the checkout")
    for path, expected in [
        (stage / prov["source_archive"], prov["source_archive_sha256"]),
        (venv / "bin/python", prov["interpreter_sha256"]),
        *((_SITE / name, digest) for name, digest in prov["payload_sha256"].items()),
    ]:
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                raise AssertionError(f"staged provenance mismatch: {path.name}")


if __name__ == "__main__":
    if _STAGED:
        verify_stage()
    if not _ENGINE or not Path(_ENGINE).is_absolute():
        raise SystemExit("Set RF_DEFERRAL_CANDIDATE_ENGINE to the private flow-local binary")
    result = unittest.main(exit=False)
    if _STAGED:
        verify_stage()
    raise SystemExit(not result.result.wasSuccessful())
