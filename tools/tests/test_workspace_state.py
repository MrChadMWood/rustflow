from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from workspace_state import render, validate


class WorkspaceStateTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.path = root / ".todo/state.json"
        self.path.parent.mkdir()
        (root / "plan.json").write_text('{"tasks":[{"id":"RS-01"}]}', encoding="utf-8")
        (root / "work-items.json").write_text('{"tasks":[{"task_id":"LF-DX010"}]}', encoding="utf-8")
        self.source = "1" * 40
        self.state = {
            "schema_version": 1,
            "plan": "plan.json",
            "inherited_contracts": ["work-items.json"],
            "updated": "2026-11-24T23:00:00-08:00",
            "selected": {"task_id": "LF-DX010", "increment": "Verify passive inspection."},
            "next_action": "Review the explicit reader's refusal without writing to the store.",
            "integrated_source": {"repository": "rustflow", "commit": self.source},
            "tasks": {"RS-01": {"status": "DONE"}, "LF-DX010": {
                "status": "IN_PROGRESS", "contract_ref": "work-items.json#LF-DX010"}},
            "blockers": [],
            "holds": [{"tasks": ["LF-DX010"], "condition": "Writer remains inactive.",
                       "resolution": "Verify full replay under the original resource profile."}],
            "jobs": [{"id": "build-1", "task_id": "LF-DX010", "base": self.source,
                      "checkout": "worktrees/inspect", "result": "evidence/inspect.log",
                      "owner": "coordinator", "observed": "build running"}],
        }

    def write_state(self):
        self.path.write_text(json.dumps(self.state), encoding="utf-8")

    def test_transition_keeps_parent_and_hold_without_rewriting(self):
        self.write_state()
        first = render(validate(self.path))
        self.assertIn("LF-DX010 (IN_PROGRESS)", first)
        self.assertIn("build running", first)
        self.state["selected"]["increment"] = "Review passive inspection result."
        self.state["jobs"] = []
        self.write_state()
        before = self.path.stat()
        current = render(validate(self.path))
        self.assertIn("Review passive inspection result.", current)
        self.assertIn("Writer remains inactive.", current)
        self.assertNotIn("Verify passive inspection.", current)
        self.assertNotIn("build running", current)
        self.assertEqual(before.st_mtime_ns, self.path.stat().st_mtime_ns)

    def test_duplicate_task_id_rejected(self):
        duplicate = '{"RS-01":{},"RS-01":{}}'
        self.path.write_text('{"tasks":' + duplicate + '}', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "duplicate JSON key: RS-01"):
            validate(self.path)

    def test_invalid_job_owner_and_source_rejected(self):
        job = self.state["jobs"][0]
        job["task_id"] = "RS-99"
        self.write_state()
        with self.assertRaisesRegex(ValueError, "unknown owner task"):
            validate(self.path)
        job["task_id"] = "LF-DX010"
        job["base"] = "HEAD"
        self.write_state()
        with self.assertRaisesRegex(ValueError, "invalid job base"):
            validate(self.path)

    def test_inherited_task_requires_explicit_matching_contract(self):
        del self.state["tasks"]["LF-DX010"]["contract_ref"]
        self.write_state()
        with self.assertRaisesRegex(ValueError, "missing contract_ref"):
            validate(self.path)

    def test_missing_inherited_task_rejected(self):
        del self.state["tasks"]["LF-DX010"]
        self.write_state()
        with self.assertRaisesRegex(ValueError, "missing task IDs: LF-DX010"):
            validate(self.path)


if __name__ == "__main__":
    unittest.main()
