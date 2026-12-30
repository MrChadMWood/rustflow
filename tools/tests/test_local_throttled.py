"""`rflow.local.Throttled` and its ``retry_after`` (R32-M4-02 item L4).

``retry_after`` is seconds or a raw ``Retry-After`` header value, which may
be an HTTP-date; ``retry_after_ms`` is the delay in milliseconds the task's
worker reports. No engine is needed: what the engine does with it is
``tools/tests/test_project_limits.py`` and the engine conformance suite.
"""

import datetime
import unittest

import rflow
from rflow import _engine_worker, local
from rflow.local import Throttled, _retry_after_ms

NOW = datetime.datetime(2026, 10, 21, 7, 28, 0, tzinfo=datetime.timezone.utc)
MONTH_MS = 30 * 24 * 60 * 60 * 1000


class RetryAfter(unittest.TestCase):
    def test_seconds_as_a_number_or_its_text(self):
        for given, expected in (
            (3, 3000), (0, 0), (2.5, 2500), (0.0004, 1), ("3", 3000), (" 120 ", 120000),
            ("1.5", 1500), (b"7", 7000), (-4, 0),
        ):
            with self.subTest(given=given):
                self.assertEqual(_retry_after_ms(given, NOW), expected)

    def test_an_http_date_is_the_time_until_it(self):
        for given, expected in (
            ("Wed, 21 Oct 2026 07:28:03 GMT", 3000),
            ("Wed, 21 Oct 2026 08:28:00 GMT", 3600000),
            # A date that has passed asks for no wait.
            ("Wed, 21 Oct 2026 07:27:00 GMT", 0),
            # The obsolete forms of RFC 9110 are read too.
            ("Wednesday, 21-Oct-26 07:28:10 GMT", 10000),
            ("Wed Oct 21 07:28:01 2026", 1000),
        ):
            with self.subTest(given=given):
                self.assertEqual(_retry_after_ms(given, NOW), expected)

    def test_a_delay_is_at_most_thirty_days(self):
        self.assertEqual(_retry_after_ms(10 ** 12, NOW), MONTH_MS)
        self.assertEqual(_retry_after_ms("Thu, 21 Oct 2027 07:28:00 GMT", NOW), MONTH_MS)
        self.assertEqual(_retry_after_ms(float("inf"), NOW), MONTH_MS)

    def test_anything_else_is_no_delay(self):
        for given in (None, "", "soon", "-3", "3 seconds", True, float("nan"), b"\xff",
                      [3], {"seconds": 3}, "1e3"):
            with self.subTest(given=given):
                self.assertIsNone(_retry_after_ms(given, NOW))


class Raised(unittest.TestCase):
    def test_the_exception_carries_what_was_asked_and_the_delay(self):
        error = Throttled("429 from the vendor", retry_after="3")
        self.assertEqual((str(error), error.retry_after, error.retry_after_ms),
                         ("429 from the vendor", "3", 3000))
        bare = Throttled()
        self.assertEqual((str(bare), bare.retry_after, bare.retry_after_ms), ("", None, None))
        self.assertIsNone(Throttled(retry_after="whenever").retry_after_ms)
        self.assertIsInstance(error, Exception)
        self.assertNotIsInstance(error, local.RetryTask)

    def test_it_is_public_and_importable_in_a_task_module(self):
        self.assertIn("Throttled", local.__all__)
        self.assertIn("Throttled", local._DECLARATION_IMPORTS)
        self.assertIs(_engine_worker.Throttled, Throttled)
        self.assertTrue(hasattr(rflow, "local"))


if __name__ == "__main__":
    unittest.main()
