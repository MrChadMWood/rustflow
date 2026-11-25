"""Reject missing or mismatched reader inputs before running any process."""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from reader_fixtures import bind_reader, reader_workspace


class ReaderFixtureInputs(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.flow = self.root / "current-flow"
        self.workspace = self.root / "current-workspace"

    def test_missing_reader_is_a_named_failure_without_current_binary_fallback(self):
        with (
            patch.dict(os.environ, clear=True),
            patch("reader_fixtures.subprocess.run") as run,
        ):
            with self.assertRaisesRegex(AssertionError, "RUSTFLOW_COMPAT_ASSET_GRAPH_1"):
                reader_workspace(self, "asset-graph-1", "old-workspace")
            run.assert_not_called()

    def test_wrong_bytes_never_execute(self):
        wrong = self.root / "wrong-flow"
        # Match the fixture size so this reaches the independent digest check.
        with wrong.open("wb") as output:
            output.truncate(10628528)
        with (
            patch.dict(os.environ, {"RUSTFLOW_COMPAT_ASSET_GRAPH_1": str(wrong)}),
            patch("reader_fixtures.subprocess.run") as run,
        ):
            with self.assertRaisesRegex(AssertionError, "SHA-256 d7d2b99b"):
                reader_workspace(self, "asset-graph-1", "old-workspace")
            run.assert_not_called()

    def test_wrong_size_is_rejected_before_read_or_copy(self):
        oversized = self.root / "oversized-reader"
        with oversized.open("wb") as output:
            output.truncate(10628529)
        real_open = Path.open
        with (
            patch.dict(os.environ, {"RUSTFLOW_COMPAT_ASSET_GRAPH_1": str(oversized)}),
            patch("reader_fixtures.subprocess.run") as run,
            patch.object(Path, "open", autospec=True) as opened,
        ):
            with open(oversized, "rb") as stream:
                handle = opened.return_value.__enter__.return_value
                handle.fileno.return_value = stream.fileno()
                opened.side_effect = lambda path, *a, **kw: (
                    opened.return_value if path == oversized else real_open(path, *a, **kw)
                )
                with self.assertRaisesRegex(AssertionError, "SHA-256 d7d2b99b"):
                    reader_workspace(self, "asset-graph-1", "old-workspace")
                handle.read.assert_not_called()
            run.assert_not_called()
        self.assertFalse((self.root / "compat-asset-graph-1").exists())

    def test_binding_a_compatibility_process_does_not_replace_current_selection(self):
        historical = self.root / "historical-flow"
        old_workspace = self.root / "old-workspace"
        bound = bind_reader(self, historical, old_workspace)
        self.assertEqual((bound.flow, bound.workspace), (historical, old_workspace))
        self.assertEqual(
            (self.flow, self.workspace),
            (self.root / "current-flow", self.root / "current-workspace"),
        )
