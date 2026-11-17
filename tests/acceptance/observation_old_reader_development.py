"""Matched retained capability-v1 reader: fresh positive and v2 required fence."""
import json
import os
import subprocess
import unittest

import observation_files_development as fixtures


class OldReader(unittest.TestCase):
    def test_matched_v1_positive_and_v2_refusal(self):
        fixture = fixtures.LocalObservation()
        fixture.setUp()
        fixture.call("init-development", intent=fixture.intent())
        current = fixture.workspace
        old = os.environ["OBSERVATION_OLD_FLOW"]
        fixture.flow = old
        fixture.workspace = fixture.root / "legacy-workspace"
        fixture.call("init-development", intent=fixture.intent())
        self.assertEqual(fixture.call("inspect")["data"]["receipts"], [])
        args = [old, "observation", "inspect", "--workspace", str(current),
                "--profile", str(fixtures.ROOT / "profiles/candidates/builder-linux-dx008.json"),
                "--candidate-profile", "--json"]
        result = subprocess.run(args, capture_output=True, timeout=30)
        (fixture.root / "old-reader-command.json").write_text(json.dumps(args))
        (fixture.root / "old-reader-stdout.json").write_bytes(result.stdout)
        (fixture.root / "old-reader-stderr.txt").write_bytes(result.stderr)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT")
        fixture.workspace = current
        fixture.flow = os.environ["FLOW"]
        self.assertEqual(fixture.call("inspect")["data"]["receipts"], [])


if __name__ == "__main__":
    unittest.main()
