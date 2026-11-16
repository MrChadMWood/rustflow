"""Checkpoint-copy authorization boundaries; no manufactured commits or reviewers."""

import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


class CheckpointSnapshot(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "checkpoint_snapshot", ROOT / "tools/checkpoint_snapshot.py"
        )
        cls.module = importlib.util.module_from_spec(spec)
        sys.path.insert(0, str(ROOT / "tools"))
        try:
            spec.loader.exec_module(cls.module)
        finally:
            sys.path.remove(str(ROOT / "tools"))

    def test_source_workspace_cannot_be_its_own_checkpoint_destination(self):
        before = self.module.index_digest(ROOT)
        with self.assertRaisesRegex(
            ValueError, "CHECKPOINT_SEPARATE_TARGET_WORKTREE_REQUIRED"
        ):
            self.module.copy_snapshot(ROOT)
        self.assertEqual(before, self.module.index_digest(ROOT))

    def test_ordinary_scratch_directory_is_not_a_registered_checkpoint(self):
        with tempfile.TemporaryDirectory(
            prefix="checkpoint-deny-", dir=ROOT / "target"
        ) as temporary:
            with self.assertRaisesRegex(
                ValueError, "CHECKPOINT_REGISTERED_WORKTREE_REQUIRED"
            ):
                self.module.copy_snapshot(Path(temporary))
            self.assertEqual(list(Path(temporary).iterdir()), [])

    def test_explicit_descendant_base_preserves_newer_files_and_copies_the_inspected_source(
        self,
    ):
        with tempfile.TemporaryDirectory(
            prefix="checkpoint-base-", dir=ROOT / "target"
        ) as temporary:
            root = Path(temporary)
            destination = root / "target" / "checkpoint"
            destination.mkdir(parents=True)
            (destination / ".git").write_text("gitdir: mocked-owned-test-worktree\n")
            (root / "source.txt").write_text("inspected source\n")
            (destination / "source.txt").write_text("previous checkpoint\n")
            extra = []
            ancestor = True

            def git(where, *args):
                if args == ("rev-parse", "--show-toplevel"):
                    return str(destination).encode()
                if args[0] == "status":
                    return b""
                if args == ("rev-parse", "HEAD"):
                    return (b"a" * 40 if where == root else b"b" * 40) + b"\n"
                if args == ("rev-parse", "--verify", "known-checkpoint^{commit}"):
                    return b"b" * 40 + b"\n"
                if args[0] == "merge-base":
                    if not ancestor:
                        raise self.module.subprocess.CalledProcessError(1, args)
                    return b""
                if args[:2] == ("ls-files", "--stage"):
                    return b"stable source index entries"
                if args == ("ls-files", "-z"):
                    return (
                        "source.txt\0" + "".join(name + "\0" for name in extra)
                    ).encode()
                if args[0] == "ls-files":
                    return b"source.txt\0"
                self.fail(args)

            with (
                patch.object(self.module, "ROOT", root),
                patch.object(self.module, "git", side_effect=git),
            ):
                with self.assertRaisesRegex(ValueError, "CHECKPOINT_BASE_MISMATCH"):
                    self.module.copy_snapshot(destination)
                extra.append("newer.txt")
                (destination / "newer.txt").write_text("preserve me")
                with self.assertRaisesRegex(ValueError, "CHECKPOINT_BASE_EXTRA_SOURCE"):
                    self.module.copy_snapshot(destination, "known-checkpoint")
                self.assertEqual((destination / "newer.txt").read_text(), "preserve me")
                self.assertEqual(
                    (destination / "source.txt").read_text(), "previous checkpoint\n"
                )
                extra.clear()
                ancestor = False
                with self.assertRaisesRegex(
                    ValueError, "CHECKPOINT_BASE_NOT_DESCENDANT"
                ):
                    self.module.copy_snapshot(destination, "known-checkpoint")
                ancestor = True
                result = self.module.copy_snapshot(destination, "known-checkpoint")
                self.assertTrue(result["source_index_preserved"])
                self.assertEqual(result["base_revision"], "b" * 40)
                self.assertEqual(result["source_revision"], "a" * 40)
                self.assertEqual(
                    (destination / "source.txt").read_text(), "inspected source\n"
                )
                self.assertEqual(
                    (root / "source.txt").read_text(), "inspected source\n"
                )


if __name__ == "__main__":
    unittest.main()
