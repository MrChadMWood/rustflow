"""Owner-side faults around a single real Linux timer opportunity."""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
import warnings
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Thread
from unittest.mock import patch

from flow_sdk import schedule_timer as timer


class ScheduleTimerOwnerTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory(prefix="rf-schedule-timer-")
        self.addCleanup(scratch.cleanup)
        self.owner = Path(scratch.name) / "owner"
        handoff = self.owner.parent / "handoff"
        for path in (self.owner, handoff):
            path.mkdir(mode=0o700)
        self.flow = self.owner.parent / "flow"
        self.flow.touch(mode=0o700)
        self.designation = {
            "flow": str(self.flow),
            "not_before_utc": 10,
            "not_after_utc": 12,
            "profile": {
                "commands_dir": str(handoff),
                "wake": {
                    "page_days": 1,
                    "after_revision": 0,
                    "evaluation_limit": 1,
                    "expected_cursor_revision": 0,
                },
            },
        }
        self.designation_file = self.owner / "designation.json"
        self.designation_file.touch(mode=0o600)
        self.designation_file.write_text(json.dumps(self.designation))
        self.profile = self.owner / "wake.json"
        self.launch = self.enterContext(patch.object(timer.subprocess, "run"))
        # A child failure doesn't create authority to retry.
        self.launch.return_value = subprocess.CompletedProcess([], 1)

    def test_timer_races_duplicate_and_revoke_and_spends_even_without_reply(self):
        clock_entered, release = Event(), Event()

        def clock():
            clock_entered.set()
            release.wait()
            return 12_999_999_999

        def on_timer():
            fd = os.timerfd_create(time.CLOCK_MONOTONIC)
            try:
                os.timerfd_settime_ns(fd, initial=1)
                self.assertEqual(int.from_bytes(os.read(fd, 8), sys.byteorder), 1)
                return timer.wake_on_notification(self.owner, clock)
            finally:
                os.close(fd)

        with ThreadPoolExecutor(max_workers=1) as pool:
            original = pool.submit(on_timer)
            try:
                # The timer thread enters the clock or ends without entering it.
                while not clock_entered.wait(0.01) and not original.done():
                    pass
                self.assertTrue(clock_entered.is_set(), original)
                with self.assertRaisesRegex(timer.Refused, "busy"):
                    timer.wake_on_notification(self.owner, self.fail)
                with self.assertRaisesRegex(timer.Refused, "busy"):
                    timer.revoke(self.owner)
                self.assertFalse(self.profile.exists())
            finally:
                release.set()
            self.assertEqual(original.result().returncode, 1)

        self.assertEqual(json.loads(self.profile.read_bytes())["wake"]["observed_utc"], 12)
        self.assertEqual(self.profile.stat().st_mode & 0o777, 0o600)
        self.launch.assert_called_once_with(
            [self.flow, "schedule", "wake-once", self.profile],
            stdin=subprocess.DEVNULL, env={}, check=False,
        )
        with self.assertRaisesRegex(timer.Refused, "spent"):
            timer.wake_on_notification(self.owner, self.fail)
        self.assertEqual(self.launch.call_count, 1)

    def test_unhealthy_early_late_and_clock_rollback(self):
        with self.assertRaisesRegex(timer.Refused, "unhealthy"):
            timer.wake_on_notification(self.owner, lambda: None)
        with self.assertRaisesRegex(timer.Refused, "outside"):
            timer.wake_on_notification(self.owner, lambda: 9_999_999_999)
        with self.assertRaisesRegex(timer.Refused, "expired"):
            timer.wake_on_notification(self.owner, lambda: 13_000_000_000)
        with self.assertRaisesRegex(timer.Refused, "expired"):
            timer.wake_on_notification(self.owner, lambda: 10_000_000_000)
        self.assertFalse(self.profile.exists())
        self.launch.assert_not_called()

    def test_revoked_before_notification(self):
        timer.revoke(self.owner)
        with self.assertRaisesRegex(timer.Refused, "revoked"):
            timer.wake_on_notification(self.owner, self.fail)
        self.assertFalse(self.profile.exists())
        self.launch.assert_not_called()

    def test_interrupted_install_never_resumes(self):
        (self.owner / "wake.json.pending").symlink_to(self.owner / "missing")
        with self.assertRaisesRegex(timer.Refused, "interrupted"):
            timer.wake_on_notification(self.owner, self.fail)
        self.assertFalse(self.profile.exists())
        self.launch.assert_not_called()

    def test_profile_cannot_supply_a_clock_cut_or_omit_the_revision(self):
        wake = self.designation["profile"]["wake"]
        wake["observed_utc"] = 10
        self.designation_file.write_text(json.dumps(self.designation))
        with self.assertRaisesRegex(timer.Refused, "wake fence"):
            timer.wake_on_notification(self.owner, self.fail)
        del wake["observed_utc"]
        del wake["expected_cursor_revision"]
        self.designation_file.write_text(json.dumps(self.designation))
        with self.assertRaisesRegex(timer.Refused, "wake fence"):
            timer.wake_on_notification(self.owner, self.fail)
        self.launch.assert_not_called()

    def test_released_owner_reacquires_beside_spawning_threads(self):
        # A child spawned by another thread holds a copy of the owner FD until
        # its exec. Release must not wait for it, or a free owner is "busy".
        # CPython keeps the GIL through vfork and posix_spawn; preexec_fn takes
        # the fork path, as extension threads and free-threaded builds can.
        stop = Event()
        self.enterContext(warnings.catch_warnings())
        warnings.simplefilter("ignore", DeprecationWarning)

        def spawn():
            while not stop.is_set():
                subprocess.Popen(["/bin/true"], preexec_fn=lambda: None).wait()

        spawners = [Thread(target=spawn) for _ in range(4)]
        for thread in spawners:
            thread.start()
        try:
            refused = 0
            for _ in range(2000):
                try:
                    with timer._owner(self.owner):
                        pass
                except timer.Refused:
                    refused += 1
        finally:
            stop.set()
            for thread in spawners:
                thread.join()
        self.assertEqual(refused, 0, "refused of 2000 uncontended owner cycles")
        with timer._owner(self.owner):
            with self.assertRaisesRegex(timer.Refused, "busy"):
                with timer._owner(self.owner):
                    pass

