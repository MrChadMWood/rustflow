"""Exact archived predecessor, verified against its retained receipt/source seal."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import unittest

import test_journey as fixtures


class Predecessor(unittest.TestCase):
    def test_actual_predecessor_accepts_legacy_and_refuses_effect_capability(self):
        root = fixtures.ROOT
        evidence = root / "ownlogs/management-20261111/external-intents01/controls-successor-result/predecessor"
        proof = json.loads((evidence / "verification.json").read_text())
        binary = Path(proof["owned_binary"])
        self.assertEqual(hashlib.sha256(binary.read_bytes()).hexdigest(), proof["binary"]["sha256"])
        self.assertEqual(hashlib.sha256((evidence / "storage_format.rs").read_bytes()).hexdigest(), proof["format_sha256"])
        self.assertNotIn("external-effect-intents", (evidence / "storage_format.rs").read_text())
        self.workspace = evidence / ("workspace-" + os.urandom(8).hex())
        profile = root / "profiles/candidates/builder-linux.json"
        records = []
        def run(operation):
            args = [str(binary), operation, "--workspace", str(self.workspace), "--profile", str(profile), "--candidate-profile", "--json"]
            if operation == "init":
                args += ["--intent", "command:r128:" + "c" * 32]
            result = subprocess.run(args, capture_output=True, text=True, timeout=20)
            records.append({"args":args,"exit":result.returncode,"stdout":result.stdout,"stderr":result.stderr})
            return result
        try:
            initial = run("init")
            self.assertEqual(initial.returncode, 0, initial.stdout + initial.stderr)
            legacy = run("inspect")
            self.assertEqual(legacy.returncode, 0, legacy.stdout + legacy.stderr)
            fixtures.ExternalEffects.enable_effects(self)
            before = {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in self.workspace.iterdir() if p.name in ("format.json", "metadata.sqlite")}
            refused = run("inspect")
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
            self.assertEqual({p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in self.workspace.iterdir() if p.name in before}, before)
        finally:
            (evidence / (self.workspace.name + "-commands.json")).write_text(json.dumps(records, indent=2))


if __name__ == "__main__":
    unittest.main()
