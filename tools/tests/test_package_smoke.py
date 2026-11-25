"""Fast helper controls; the documented command runs the real native smoke."""

import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

from tools import package_smoke as smoke


class PackageSmoke(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_archive_bytes_and_relocation_are_deterministic(self):
        files = {"bin/flow": b"executable", "LICENSE": b"license"}
        first, second = self.root / "first.tar", self.root / "second.tar"
        smoke.pack(first, files)
        smoke.pack(second, dict(reversed(list(files.items()))))
        self.assertEqual(first.read_bytes(), second.read_bytes())
        with tarfile.open(first) as tar:
            self.assertEqual([(m.uid, m.gid, m.mtime) for m in tar], [(0, 0, 0)] * 2)
        destination = self.root / "unrelated"
        smoke.unpack(first, destination, files)
        self.assertEqual((destination / "bin/flow").read_bytes(), files["bin/flow"])
        self.assertEqual((destination / "bin/flow").stat().st_mode & 0o777, 0o755)

    def test_unpack_refuses_extra_paths_and_changed_content(self):
        archive = self.root / "local.tar"
        smoke.pack(archive, {"bin/flow": b"wrong", "web/assets/app.js": b"asset"})
        with self.assertRaisesRegex(ValueError, "member set/order"):
            smoke.unpack(archive, self.root / "subset", {"bin/flow": b"wrong"})
        with self.assertRaisesRegex(ValueError, "unexpected tar content"):
            smoke.unpack(archive, self.root / "mismatch", {
                "bin/flow": b"right", "web/assets/app.js": b"asset",
            })

    def test_clean_source_requires_exact_head_and_rejects_untracked_files(self):
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=self.root, text=True, stderr=subprocess.PIPE)

        git("init", "-q")
        git("-c", "user.name=Test", "-c", "user.email=test@example.test", "-c", "commit.gpgsign=false",
            "commit", "--allow-empty", "-qm", "source cut")
        head = git("rev-parse", "HEAD").strip()
        self.assertEqual(smoke.committed_cut(self.root, head), head)
        with self.assertRaisesRegex(ValueError, "expected exact HEAD"):
            smoke.committed_cut(self.root, head[:12])
        (self.root / "untracked").touch()
        with self.assertRaisesRegex(ValueError, "checkout must be clean"):
            smoke.committed_cut(self.root, head)

    def test_native_elf_policy_refuses_extra_libraries_and_rpath(self):
        report = f"[Requesting program interpreter: {smoke.LOADER}]\n(NEEDED) [libc.so.6]\n"
        self.assertEqual(smoke.elf_needs(report), {"libc.so.6"})
        with self.assertRaisesRegex(ValueError, "unexpected native library"):
            smoke.elf_needs(report + "(NEEDED) [libpython3.so]\n")
        with self.assertRaisesRegex(ValueError, "search path"):
            smoke.elf_needs(report + "(RUNPATH) [/host/path]\n")


if __name__ == "__main__":
    unittest.main()
