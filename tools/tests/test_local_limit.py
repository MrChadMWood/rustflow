"""`rflow.local.limit` (R32-M4-02 item L5): a task that holds a limit with
``slots: 1`` spaces its own calls.

The pacing is local to the task's process, so every case here runs on a
controlled monotonic clock: a wait advances it and no real time passes.
What the engine does with the reply is the engine conformance suite
(``limit_pacing``); a run through the built engine, the refusals of the
project file and a task whose worker is killed are
``tools/tests/test_project_limits.py``.
"""

import os
import threading
import time
import unittest
from unittest.mock import patch

from rflow import _engine_worker, _local_worker, local
from rflow.local import limit

MS = 1_000_000


class Clock:
    """A monotonic clock that only a sleep moves. It remembers the last
    time each thread read: the time ``limit`` took that thread's unit at."""

    def __init__(self, test, start_ms=5_000):
        self.now = start_ms * MS
        self.lock = threading.Lock()
        self.read = {}
        self.sleeps = []
        self.after_sleep = None
        test.enterContext(patch.object(time, "monotonic_ns", self.monotonic_ns))
        test.enterContext(patch.object(time, "sleep", self.sleep))

    def monotonic_ns(self):
        with self.lock:
            self.read[threading.get_ident()] = self.now
            return self.now

    def sleep(self, seconds):
        with self.lock:
            self.sleeps.append(round(seconds * 1_000_000_000))
            self.now += round(seconds * 1_000_000_000)
        if self.after_sleep is not None:
            self.after_sleep()

    def advance(self, ms):
        with self.lock:
            self.now += ms * MS

    def mine(self):
        return self.read[threading.get_ident()]


class Pacing(unittest.TestCase):
    def setUp(self):
        self.clock = Clock(self)
        self.addCleanup(self.hold, None)

    def hold(self, limits, worker=None):
        """Run the following calls as a task whose dispatch holds `limits`."""
        local._HELD_LIMITS = None if limits is None else _engine_worker._limits(limits)
        local._WORKER_PID = worker
        local._BODY_PID = None if limits is None else os.getpid()

    def test_the_first_call_is_the_claims_unit_and_each_later_one_waits_an_interval(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}})
        taken = []
        for _ in range(5):
            limit("api")
            taken.append(self.clock.mine())
        start = taken[0]
        self.assertEqual(taken, [start + at * 1000 * MS for at in range(5)])
        # The first call did not wait; each other waited one interval.
        self.assertEqual(self.clock.sleeps, [1000 * MS] * 4)
        self.clock.advance(250)
        self.assertEqual(local._limit_units(),
                         {"api": {"units": 5, "age_ms": 250, "waited_ms": 4000}})

    def test_time_the_task_spent_itself_is_not_waited_again(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}})
        limit("api")
        self.clock.advance(400)
        limit("api")
        self.clock.advance(2500)
        limit("api")
        self.assertEqual(self.clock.sleeps, [600 * MS])
        self.assertEqual(local._limit_units()["api"], {"units": 3, "age_ms": 0, "waited_ms": 600})

    def test_a_burst_is_saved_while_idle_and_never_exceeded(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 3}})
        taken = []
        for _ in range(6):
            limit("api")
            taken.append((self.clock.mine() - 5_000 * MS) // MS)
        # The claim's unit, two more of the burst at once, then one each
        # interval: never more than burst + window / interval in a window.
        self.assertEqual(taken, [0, 0, 0, 1000, 2000, 3000])
        self.clock.advance(60_000)
        for _ in range(4):
            limit("api")
            taken.append((self.clock.mine() - 5_000 * MS) // MS)
        self.assertEqual(taken[6:], [63_000, 63_000, 63_000, 64_000])

    def test_jitter_lengthens_an_interval_by_at_most_its_share(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 50, "burst": 1}})
        taken = []
        for _ in range(40):
            limit("api")
            taken.append(self.clock.mine())
        gaps = [(later - earlier) // MS for earlier, later in zip(taken, taken[1:])]
        self.assertTrue(all(1000 <= gap <= 1500 for gap in gaps), gaps)
        self.assertGreater(len(set(gaps)), 1)

    def test_a_limit_without_a_rate_spaces_nothing(self):
        self.hold({"db": {"interval_ms": 0, "jitter": 0, "burst": 1}})
        for _ in range(3):
            limit("db")
        self.assertEqual(self.clock.sleeps, [])
        self.assertEqual(local._limit_units()["db"]["units"], 3)

    def test_calls_from_several_threads_are_spaced_in_turn(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}})
        taken, failures = [], []
        # Let the other threads run in the middle of every wait.
        yielding = threading.Event()
        self.clock.after_sleep = lambda: yielding.wait(0.0005)

        def calls():
            try:
                for _ in range(5):
                    limit("api")
                    taken.append(self.clock.mine())
            except BaseException as error:
                failures.append(error)

        threads = [threading.Thread(target=calls) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(failures, [])
        taken.sort()
        self.assertEqual(taken, [taken[0] + at * 1000 * MS for at in range(20)])
        self.assertEqual(local._limit_units()["api"]["units"], 20)

    def test_a_task_that_never_calls_reports_nothing(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}, "pool": None})
        self.assertEqual(local._limit_units(), {})
        self.assertEqual(_engine_worker._with_limits({"version": 1, "status": "succeeded"}),
                         {"version": 1, "status": "succeeded"})
        limit("api")
        for reply in ({"version": 1, "status": "succeeded"}, {"version": 1, "status": "failed"},
                      {"version": 1, "status": "throttled", "retry_after_ms": 3}):
            self.assertEqual(
                _engine_worker._with_limits(reply),
                {**reply, "limits": {"api": {"units": 1, "age_ms": 0, "waited_ms": 0}}})


class Refusals(unittest.TestCase):
    def setUp(self):
        self.clock = Clock(self)
        self.addCleanup(Pacing.hold, self, None)

    hold = Pacing.hold

    def test_a_task_that_does_not_hold_the_limit_is_refused(self):
        # Outside an attempt, in an attempt without limits, and for a limit
        # that does not select the task.
        for held in (None, {}, {"other": {"interval_ms": 1000, "jitter": 0, "burst": 1}}):
            with self.subTest(held=held):
                self.hold(held)
                with self.assertRaisesRegex(RuntimeError, "^LIMIT_NOT_HELD: .*limits.api"):
                    limit("api")
        self.assertEqual(self.clock.sleeps, [])

    def test_a_shared_limit_is_refused(self):
        self.hold({"pool": None})
        with self.assertRaisesRegex(RuntimeError, "^LIMIT_SHARED: .*limits.pool.slots to 1"):
            limit("pool")
        self.assertEqual(local._limit_units(), {})

    def test_a_process_the_task_started_does_not_hold_the_limit(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}})
        with patch.object(os, "getpid", return_value=os.getpid() + 1):
            with self.assertRaisesRegex(RuntimeError, "^LIMIT_NOT_HELD"):
                limit("api")

    def test_the_name_is_a_string(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}})
        for name in (None, 3, b"api"):
            with self.assertRaises(TypeError):
                limit(name)

    def test_a_task_whose_worker_ended_stops_at_its_next_call(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}}, worker=os.getppid())
        limit("api")
        limit("api")
        with patch.object(os, "getppid", return_value=1):
            # Not an Exception: a body's own `except Exception` cannot keep
            # calling the service.
            with self.assertRaises(SystemExit) as stopped:
                try:
                    limit("api")
                except Exception:  # noqa: BLE001
                    self.fail("the stop was caught as an ordinary error")
            self.assertIn("LIMIT_WORKER_GONE", str(stopped.exception))
        self.assertEqual(local._limit_units()["api"]["units"], 2)

    def test_a_worker_that_ends_during_a_wait_stops_the_task_before_its_unit(self):
        self.hold({"api": {"interval_ms": 1000, "jitter": 0, "burst": 1}}, worker=os.getppid())
        limit("api")
        gone = patch.object(os, "getppid", return_value=1)
        self.clock.after_sleep = gone.start
        self.addCleanup(gone.stop)
        with self.assertRaises(SystemExit):
            limit("api")
        self.assertEqual(local._limit_units()["api"]["units"], 1)


class Frames(unittest.TestCase):
    def test_the_request_names_each_held_limit_with_its_pace_or_null(self):
        held = _engine_worker._limits(
            {"api": {"interval_ms": 250, "jitter": 10, "burst": 2}, "pool": None})
        self.assertEqual(sorted(held), ["api", "pool"])
        self.assertIsNone(held["pool"])
        self.assertEqual((held["api"].interval, held["api"].jitter, held["api"].burst),
                         (250 * MS, 10, 2))
        self.assertEqual(_engine_worker._limits({}), {})

    def test_a_malformed_frame_is_refused(self):
        good = {"interval_ms": 250, "jitter": 10, "burst": 2}
        for held in (
            [], {"": good}, {"api": 3}, {"api": {**good, "extra": 1}},
            {"api": {"interval_ms": 250, "jitter": 10}}, {"api": {**good, "interval_ms": -1}},
            {"api": {**good, "jitter": 101}}, {"api": {**good, "burst": 0}},
            {"api": {**good, "burst": True}}, {"api": {**good, "interval_ms": 1.5}},
        ):
            with self.subTest(held=held), self.assertRaisesRegex(ValueError, "limits"):
                _engine_worker._limits(held)

    def test_limit_is_public_and_importable_in_a_task_module(self):
        self.assertIn("limit", local.__all__)
        self.assertIn("limit", local._DECLARATION_IMPORTS)
        self.assertIsNone(_local_worker._REPLY_HOOK[0])


if __name__ == "__main__":
    unittest.main()
