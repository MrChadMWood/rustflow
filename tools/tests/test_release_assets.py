"""Release-asset collection over fixture builder outputs; the engine checks are stood in for."""

import contextlib
import hashlib
import io
import json
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from tools import build_local_preview as preview
from tools import release_assets

COMMIT = "a" * 40
CONTRACT = {"sqlite_compile_options": ["FIXTURE"]}


def identity(binary, arch):
    return {"arch": arch, "fixture": binary.decode()}


def debug(binary, symbols, name=preview.NATIVE_DEBUG):
    return {"file": name, "sha256": hashlib.sha256(symbols).hexdigest(), "for": binary.decode()}


def sqlite(binary, contract):
    return {"sqlite_compile_options": contract["sqlite_compile_options"], "for": binary.decode()}


class ReleaseAssets(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        for name, fixture in (("native_identity", identity), ("native_debug", debug),
                              ("native_sqlite_build", sqlite)):
            patch = mock.patch.object(preview, name, side_effect=fixture)
            patch.start()
            self.addCleanup(patch.stop)

    def source_archive(self, contents=b"source"):
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
            for name, body in ((preview.SQLITE_CONTRACT, json.dumps(CONTRACT).encode()), ("README.md", contents)):
                entry = tarfile.TarInfo(name)
                entry.size = len(body)
                tar.addfile(entry, io.BytesIO(body))
        return buffer.getvalue()

    def builder_output(self, arch, *, version="0.0.1a1", commit=COMMIT, host=None, source=b"source",
                       ui_version=None):
        """Write what ``build_local_preview.build`` leaves in its output directory."""
        out = self.root / f"build-{arch}-{len(list(self.root.iterdir()))}"
        out.mkdir()
        native = f"engine {arch}".encode()
        symbols = f"symbols {arch}".encode()
        archive_name = f"rustflow-source-{commit if '+g' in version else '0.0.1-alpha.1'}.tar.gz"
        archive = self.source_archive(source)
        (out / archive_name).write_bytes(archive)
        (out / preview.NATIVE_DEBUG).write_bytes(symbols)
        tag = preview.wheel_tag(arch)
        provenance = {
            "commit": commit, "tree": "b" * 40, "cargo_lock_sha256": "c" * 64,
            "native_sha256": preview.digest(native), "target": preview.PLATFORMS[arch].target,
            "native_debug": debug(native, symbols), "native_platform": identity(native, arch),
            "native_sqlite": sqlite(native, CONTRACT), "wheel_tag": tag, "glibc_floor": "2.28",
            "rustc": "rustc fixture", "zig": "zig fixture", "cargo_zigbuild": "zigbuild fixture",
            "source_archive": archive_name, "source_archive_sha256": hashlib.sha256(archive).hexdigest(),
        }
        if host is not None:
            provenance["build_host"] = {"arch": host, "native": host == arch}
        payload = {"rflow/__init__.py": b"", preview.NATIVE: native}
        licenses = {"LICENSE": b"license"}
        info = f"{preview.DIST}-{version}.dist-info"
        preview.package(out / f"{preview.DIST}-{version}-{tag}.whl", info, version, tag, preview.REQUIRES_PYTHON,
                        payload, licenses, provenance, (preview.NATIVE,))
        ui_payload = {"rflow_ui/__init__.py": preview.UI_INIT}
        preview.package_ui(out / preview.ui_wheel_name(ui_version or version), ui_version or version,
                           preview.REQUIRES_PYTHON, ui_payload, licenses)
        return out

    def test_both_platforms_are_collected_with_checksums_and_the_source_commit(self):
        x86 = self.builder_output("x86_64", host="x86_64")
        arm = self.builder_output("aarch64", host="aarch64")
        out = self.root / "assets"
        manifest_path = release_assets.collect([x86, arm], out)
        manifest = json.loads(manifest_path.read_text())
        version = "0.0.1a1"
        expected = {
            f"rflow-{version}-py3-none-manylinux_2_28_x86_64.whl",
            f"rflow-{version}-py3-none-manylinux_2_28_aarch64.whl",
            preview.ui_wheel_name(version), "rustflow-source-0.0.1-alpha.1.tar.gz",
            f"flow-local-{version}-x86_64.debug", f"flow-local-{version}-aarch64.debug",
        }
        self.assertEqual({path.name for path in out.iterdir()}, expected | {"release-manifest.json", "SHA256SUMS"})
        self.assertEqual((manifest["format"], manifest["commit"], manifest["version"], manifest["release"]),
                         ("rflow-release-assets/1", COMMIT, version, True))
        self.assertEqual({asset["name"] for asset in manifest["assets"]}, expected)
        self.assertEqual(manifest["missing_platforms"], [])
        self.assertEqual(manifest["platforms"]["aarch64"]["build_host"], {"arch": "aarch64", "native": True})
        self.assertEqual(manifest["platforms"]["x86_64"]["build_host"], {"arch": "x86_64", "native": True})
        self.assertEqual((out / f"flow-local-{version}-aarch64.debug").read_bytes(), b"symbols aarch64")
        # SHA256SUMS covers every asset and the manifest, in sha256sum's format.
        subprocess.run(["sha256sum", "--check", "--strict", "--quiet", "SHA256SUMS"], cwd=out, check=True)
        listed = [line.split("  ", 1)[1] for line in (out / "SHA256SUMS").read_text().splitlines()]
        self.assertEqual(listed, sorted(expected | {"release-manifest.json"}))
        for asset in manifest["assets"]:
            self.assertEqual(asset["sha256"], release_assets.sha256(out / asset["name"]))
        with self.assertRaisesRegex(ValueError, "not an empty directory"):
            release_assets.collect([x86, arm], out)

    def test_a_cross_built_wheel_without_build_host_provenance_is_recorded_as_cross_linked(self):
        x86 = self.builder_output("x86_64")
        arm = self.builder_output("aarch64")
        manifest = json.loads(release_assets.collect([x86, arm], self.root / "assets").read_text())
        self.assertEqual(manifest["platforms"]["aarch64"]["build_host"], {"arch": "x86_64", "native": False})

    def test_partial_collection_is_explicit(self):
        arm = self.builder_output("aarch64", host="aarch64")
        with self.assertRaisesRegex(ValueError, "no x86_64 wheel; build it or pass --allow-partial"):
            release_assets.collect([arm], self.root / "refused")
        self.assertFalse((self.root / "refused").exists())
        manifest = json.loads(release_assets.collect([arm], self.root / "assets", allow_partial=True).read_text())
        self.assertEqual(manifest["missing_platforms"], ["x86_64"])

    def test_inputs_of_different_cuts_or_platform_duplicates_are_refused(self):
        x86 = self.builder_output("x86_64")
        cases = {
            "two inputs build the x86_64 wheel": self.builder_output("x86_64"),
            "not one source cut and version": self.builder_output("aarch64", commit="d" * 40),
        }
        for message, other in cases.items():
            with self.subTest(message):
                with self.assertRaisesRegex(ValueError, message):
                    release_assets.collect([x86, other], self.root / "refused")
        self.assertFalse((self.root / "refused").exists())

    def test_a_build_that_differs_from_its_provenance_is_refused(self):
        tampered = {
            "native platform differs": lambda out: mock.patch.object(
                preview, "native_identity", return_value={"arch": "x86_64", "other": True}),
            "debug file differs": lambda out: (out / preview.NATIVE_DEBUG).write_bytes(b"other symbols"),
            "differs from the source archive": lambda out: next(out.glob("*.tar.gz")).write_bytes(b"x"),
            "SQLite build differs": lambda out: mock.patch.object(preview, "native_sqlite_build", return_value={}),
            "one rflow and one rflow-ui wheel": lambda out: (out / "extra.whl").write_bytes(b""),
        }
        for message, tamper in tampered.items():
            with self.subTest(message):
                build = self.builder_output("x86_64")
                patch = tamper(build)
                with patch if hasattr(patch, "__enter__") else contextlib.nullcontext():
                    with self.assertRaisesRegex(ValueError, message):
                        release_assets.inspect(build)

    def test_the_command_reports_the_directory_or_the_refusal(self):
        x86 = self.builder_output("x86_64")
        out = self.root / "assets"
        argv = ["release_assets.py", str(x86), "--out-dir", str(out)]
        with mock.patch("sys.argv", argv), mock.patch("sys.stderr", new_callable=io.StringIO) as stderr:
            self.assertEqual(release_assets.main(), 1)
        self.assertIn("no aarch64 wheel", stderr.getvalue())
        with mock.patch("sys.argv", [*argv, "--allow-partial"]), \
                mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            self.assertEqual(release_assets.main(), 0)
        self.assertEqual(stdout.getvalue().strip(), str(out))


if __name__ == "__main__":
    unittest.main()
