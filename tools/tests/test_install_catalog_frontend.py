"""Exercise the standalone catalog frontend installer without a Rust or browser runtime."""

import hashlib
import io
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "web/catalog/install_frontend.py"
COMMIT = "a" * 40
VERSION = f"rustflow_local_preview-0.1.0.dev0+g{COMMIT}"
TAG = "cp314-none-manylinux_2_28_x86_64"
FILES = {name: f"fixture {name}".encode() for name in ("index.html", "catalog.js", "source.js", "catalog.css")}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class InstallCatalogFrontend(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.script = self.root / SCRIPT.name
        shutil.copyfile(SCRIPT, self.script)
        self.export = self.root / "export"
        self.export.mkdir()
        for name, data in FILES.items():
            (self.export / name).write_bytes(data)
        (self.export / ".rustflow-history.lock").touch()
        (self.export / "catalog-v1.json").write_text("not the installer's input")
        self.archive = self.root / f"rustflow-source-{COMMIT}.tar.gz"
        self.wheel = self.root / f"{VERSION}-{TAG}.whl"
        self.out = self.root / "out"
        self.make_archive()
        self.pin = self.make_wheel()

    def make_archive(self, names=tuple(FILES), comment=COMMIT):
        with tarfile.open(self.archive, "w:gz", format=tarfile.PAX_FORMAT,
                          pax_headers={"comment": comment}) as archive:
            for name in names:
                info = tarfile.TarInfo(f"web/catalog/{name}")
                info.size = len(FILES[name])
                archive.addfile(info, io.BytesIO(FILES[name]))

    def make_wheel(self, **overrides):
        provenance = dict(commit=COMMIT, profile="release", wheel_tag=TAG, target="x86_64-unknown-linux-gnu",
                          source_archive=self.archive.name, source_archive_sha256=sha(self.archive))
        provenance.update(overrides)
        with zipfile.ZipFile(self.wheel, "w") as package:
            package.writestr(f"{VERSION}.dist-info/local-preview-source.json", json.dumps(provenance))
            package.writestr("flow_sdk/_bin/flow-local", b"not an executable")
        return sha(self.wheel)

    def run_installer(self, pin=None, options=None):
        if options is None:
            options = ["--export-dir", self.export, "--out", self.out]
        return subprocess.run(
            [sys.executable, "-I", self.script, "--commit", COMMIT, "--wheel", self.wheel,
             "--wheel-sha256", self.pin if pin is None else pin, "--source-archive", self.archive, *options],
            cwd=self.root, capture_output=True, text=True, timeout=10,
        )

    def test_source_preflight_needs_no_export_and_writes_nothing(self):
        shutil.rmtree(self.export)
        before = set(self.root.iterdir())
        options = ["--verify-source-only"]
        result = self.run_installer(options=options)
        self.assertEqual(result.returncode, 0, result)
        self.assertEqual(set(self.root.iterdir()), before)
        result = self.run_installer(options=[*options, "--out", self.out])
        self.assertEqual(result.returncode, 2, result)
        self.assertIn("does not take", result.stderr)
        with self.archive.open("ab") as stream:
            stream.write(b"substituted archive")
        result = self.run_installer(options=options)
        self.assertEqual(result.returncode, 2, result)
        self.assertIn("source archive SHA-256 mismatch", result.stderr)
        self.assertEqual(set(self.root.iterdir()), before)

    def expect_refusal(self, text, *, pin=None):
        result = self.run_installer(pin)
        self.assertEqual(result.returncode, 2, result)
        self.assertIn(text, result.stderr)
        self.assertFalse(result.stdout)

    def installed(self):
        return {path.name: path.read_bytes() for path in self.out.iterdir()}

    def test_installs_only_exact_assets_and_refuses_repeat(self):
        result = self.run_installer()
        self.assertEqual(result.returncode, 0, result)
        self.assertEqual(self.installed(), FILES)
        self.expect_refusal("destination already exists")
        self.assertEqual(self.installed(), FILES)

    def test_reads_the_aarch64_wheel_only_with_its_own_target(self):
        tag = "cp314-none-manylinux_2_28_aarch64"
        self.wheel = self.root / f"{VERSION}-{tag}.whl"
        self.pin = self.make_wheel(wheel_tag=tag)
        self.expect_refusal("stock wheel provenance mismatch")
        self.pin = self.make_wheel(wheel_tag=tag, target="aarch64-unknown-linux-gnu")
        result = self.run_installer()
        self.assertEqual(result.returncode, 0, result)
        self.assertEqual(self.installed(), FILES)

    def test_reads_every_supported_minor_and_no_other(self):
        for minor in ("311", "312", "313"):
            with self.subTest(minor=minor):
                tag = f"cp{minor}-none-manylinux_2_28_x86_64"
                self.wheel = self.root / f"{VERSION}-{tag}.whl"
                self.out = self.root / f"out-{minor}"
                self.pin = self.make_wheel(wheel_tag=tag)
                result = self.run_installer()
                self.assertEqual(result.returncode, 0, result)
                self.assertEqual(self.installed(), FILES)
        for minor in ("310", "315"):
            with self.subTest(minor=minor):
                tag = f"cp{minor}-none-manylinux_2_28_x86_64"
                self.wheel = self.root / f"{VERSION}-{tag}.whl"
                self.out = self.root / f"out-{minor}"
                self.pin = self.make_wheel(wheel_tag=tag)
                self.expect_refusal("expected the exact stock preview wheel")
                self.assertFalse(self.out.exists())

    def test_checks_trusted_wheel_anchor_before_using_provenance(self):
        changed_pin = self.make_wheel(commit="b" * 40)
        self.expect_refusal("wheel SHA-256 mismatch")
        self.expect_refusal("stock wheel provenance mismatch", pin=changed_pin)
        self.assertFalse(self.out.exists())

    def test_refuses_replaced_archive_without_touching_existing_or_fresh_output(self):
        result = self.run_installer()
        self.assertEqual(result.returncode, 0, result)
        self.make_archive(comment="b" * 40)
        self.expect_refusal("source archive SHA-256 mismatch")
        self.assertEqual(self.installed(), FILES)
        self.out = self.root / "fresh"
        self.expect_refusal("source archive SHA-256 mismatch")
        self.assertFalse(self.out.exists())

    def test_refuses_wrong_commit_duplicate_or_missing_archive_member(self):
        for comment, names, error in (
            ("b" * 40, tuple(FILES), "source archive commit mismatch"),
            (COMMIT, (*FILES, "index.html"), "invalid frontend member"),
            (COMMIT, ("index.html",), "source archive is missing frontend assets"),
        ):
            with self.subTest(names=names, comment=comment):
                self.make_archive(names, comment)
                self.expect_refusal(error, pin=self.make_wheel())
                self.assertFalse(self.out.exists())

    def test_refuses_mismatched_or_linked_export_asset(self):
        asset = self.export / "catalog.js"
        asset.write_bytes(b"x" * len(FILES[asset.name]))
        self.expect_refusal("native export frontend mismatch: catalog.js")
        self.assertFalse(self.out.exists())
        asset.unlink()
        original = self.root / "original.js"
        original.write_bytes(FILES[asset.name])
        asset.symlink_to(original)
        self.expect_refusal("native export frontend mismatch: catalog.js")
        self.assertFalse(self.out.exists())

    def test_never_replaces_existing_empty_directory_or_dangling_link(self):
        self.out.mkdir()
        old = self.out.stat()
        self.expect_refusal("destination already exists")
        self.assertEqual(self.out.stat().st_ino, old.st_ino)
        self.assertEqual(self.installed(), {})
        self.out.rmdir()
        absent = self.root / "absent"
        self.out.symlink_to(absent)
        self.expect_refusal("destination already exists")
        self.assertEqual(self.out.readlink(), absent)
        self.assertFalse(absent.exists())
