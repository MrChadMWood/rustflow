"""Independent oracle reproduction and verification-process environment isolation."""

import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prepare_posix_calendar_fixture as fixture


class PosixCalendarFixture(unittest.TestCase):
    def test_current_fixture_retains_libc_and_pinned_zoneinfo_results(self):
        retained = json.loads(fixture.DESTINATION.read_text())
        original = {key: os.environ.get(key) for key in ("TZ", "TZDIR")}
        for case in retained["cases"]:
            self.assertEqual(fixture.case(case["rule"], 1999, 2005), case)
            self.assertEqual({key: os.environ.get(key) for key in original}, original)
        self.assertEqual(
            {case["rule"] for case in retained["cases"] if not case["zoneinfo_agrees"]},
            {"AAA0BBB-1,J59/0,J300/0", "AAA0BBB-1,59/0,300/0"},
        )

    def test_oracle_failure_restores_process_environment_without_replacing_fixture(
        self,
    ):
        before = fixture.DESTINATION.read_bytes()
        original = {key: os.environ.get(key) for key in ("TZ", "TZDIR")}
        with patch.object(
            fixture, "intervals", side_effect=RuntimeError("oracle stop")
        ):
            with self.assertRaisesRegex(RuntimeError, "oracle stop"):
                fixture.case("UTC0", 1999, 2005)
        self.assertEqual({key: os.environ.get(key) for key in original}, original)
        self.assertEqual(fixture.DESTINATION.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
