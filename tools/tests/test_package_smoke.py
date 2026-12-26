"""Fast helper controls; the documented command runs the real native smoke."""

import io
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
        files = {"bin/rflow": b"executable", "LICENSE": b"license"}
        first, second = self.root / "first.tar", self.root / "second.tar"
        smoke.pack(first, files)
        smoke.pack(second, dict(reversed(list(files.items()))))
        self.assertEqual(first.read_bytes(), second.read_bytes())
        with tarfile.open(first) as tar:
            self.assertEqual([(m.uid, m.gid, m.mtime) for m in tar], [(0, 0, 0)] * 2)
        destination = self.root / "unrelated"
        smoke.unpack(first, destination, files)
        self.assertEqual((destination / "bin/rflow").read_bytes(), files["bin/rflow"])
        self.assertEqual((destination / "bin/rflow").stat().st_mode & 0o777, 0o755)

    def test_unpack_refuses_extra_paths_and_changed_content(self):
        archive = self.root / "local.tar"
        smoke.pack(archive, {"bin/rflow": b"wrong", "web/assets/app.js": b"asset"})
        with self.assertRaisesRegex(ValueError, "member set/order"):
            smoke.unpack(archive, self.root / "subset", {"bin/rflow": b"wrong"})
        with self.assertRaisesRegex(ValueError, "unexpected tar content"):
            smoke.unpack(archive, self.root / "mismatch", {
                "bin/rflow": b"right", "web/assets/app.js": b"asset",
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

    def test_unicode_notice_must_come_from_the_verified_crate(self):
        key = "unicode-ident-1.0.27"
        root = self.root / "registry/src/index" / key
        root.mkdir(parents=True)
        archive = self.root / "registry/cache/index" / f"{key}.crate"
        archive.parent.mkdir(parents=True)
        license_text = "(MIT OR Apache-2.0) AND Unicode-3.0"
        package = {"name": "unicode-ident", "version": "1.0.27", "manifest_path": str(root / "Cargo.toml"),
                   "source": smoke.REGISTRY, "license": license_text, "license_file": None}
        members = {"Cargo.toml": f'[package]\nlicense = "{license_text}"\n'.encode(), "LICENSE-MIT": b"MIT"}

        def write_crate():
            with tarfile.open(archive, "w:gz") as tar:
                for name, data in members.items():
                    (root / name).write_bytes(data)
                    member = tarfile.TarInfo(f"{key}/{name}")
                    member.size = len(data)
                    tar.addfile(member, io.BytesIO(data))
            return smoke.digest(archive.read_bytes())

        with self.assertRaisesRegex(ValueError, "missing required crate notice"):
            smoke.crate_files(package, self.root, write_crate(), {})
        members["LICENSE-UNICODE"] = b"UNICODE LICENSE V3"
        checksum = write_crate()
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            smoke.crate_files(package, self.root, "0" * 64, {})
        files = {}
        smoke.crate_files(package, self.root, checksum, files)
        self.assertEqual(files[f"licenses/crates/{key}/LICENSE-UNICODE"], members["LICENSE-UNICODE"])
        (root / "LICENSE-UNICODE").write_bytes(b"not the original")
        with self.assertRaisesRegex(ValueError, "different cached crate member"):
            smoke.crate_files(package, self.root, checksum, {})

    def test_link_map_requires_a_live_sqlite_object_not_just_a_name(self):
        link_map = self.root / "flow.map"
        link_map.write_text(
            "VMA LMA Size Align Out In Symbol\n"
            "   10 10 4 1 /target/liblive.rlib(obj.o):(.text.x)\n"
            "    0  0 4 1 /target/libdiscarded.rlib(obj.o):(.debug_info)\n"
            "   20 20 0 1 /target/libother.rlib(v-sqlite3.o):(.text.sqlite3_sourceid)\n"
        )
        self.assertEqual(smoke.link_inputs(link_map), ({"/target/liblive.rlib"}, set(), None))
        with link_map.open("a") as stream:
            stream.write("   30 30 4 1 /target/libsqlite.rlib(v-sqlite3.o):(.text.sqlite3_sourceid)\n")
        self.assertEqual(smoke.link_inputs(link_map)[2], "/target/libsqlite.rlib")


if __name__ == "__main__":
    unittest.main()
