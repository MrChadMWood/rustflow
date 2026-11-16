"""Task candidates do not silently widen or promote historical profiles."""

import json
from pathlib import Path
import unittest

from test_environment_store import content_id


ROOT = Path(__file__).resolve().parents[2]


class Dx008CandidateEnvelope(unittest.TestCase):
    def test_only_work_and_its_derived_node_bound_change(self):
        for name in ("builder-linux", "prepared-python-linux"):
            with self.subTest(profile=name):
                baseline = json.loads(
                    (ROOT / f"profiles/candidates/{name}.json").read_bytes()
                )
                candidate = json.loads(
                    (ROOT / f"profiles/candidates/{name}-dx008.json").read_bytes()
                )
                self.assertEqual(baseline["limits"]["parser_work"], "100000")
                identity = candidate.pop("profile_id")
                self.assertEqual(identity, content_id("profile", candidate))
                baseline.pop("profile_id")
                self.assertEqual(candidate["limits"].pop("parser_work"), "200000")
                baseline["limits"].pop("parser_work")
                self.assertEqual(candidate, baseline)
                self.assertEqual(candidate["status"], "CANDIDATE_UNQUALIFIED")
                self.assertIsNone(candidate["approval_id"])
                self.assertEqual(candidate["qualification_receipt_ids"], [])


if __name__ == "__main__":
    unittest.main()
