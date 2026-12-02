"""Packaging controls only; the tiny fixture has no RustFlow execution logic."""

import base64
import csv
import hashlib
import io
import json
import os
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

from tools import build_local_preview as preview


class LocalPreviewPackage(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_dirty_checkout_refuses_before_build(self):
        repo = self.root / "repo"
        repo.mkdir()
        preview.git(repo, "init", "-q")
        preview.git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "source cut")
        (repo / "untracked.py").touch()
        with mock.patch.object(preview, "platform_policy", return_value=("tag", "version", "libc")):
            with self.assertRaisesRegex(ValueError, "source checkout must be clean"):
                preview.build(repo, self.root / "out", offline=True, jobs=1)
        self.assertFalse((self.root / "out").exists())

    def test_binary_rejects_scripts_and_wrong_architecture(self):
        binary = self.root / "flow-local"
        binary.write_bytes(b"#!/bin/sh\nexit 0\n")
        binary.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "Linux x86_64 ELF"):
            preview.checked_binary(binary)
        data = bytearray(64)
        data[:7] = b"\x7fELF\x02\x01\x01"
        data[16:20] = b"\x02\x00\xb7\x00"  # ET_EXEC/EM_AARCH64
        binary.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "Linux x86_64 ELF"):
            preview.checked_binary(binary)

    def test_registry_license_inventory_requires_locked_crate_bytes(self):
        repo = self.root / "source"
        for name in preview.REPO_NOTICES:
            notice = repo / name
            notice.parent.mkdir(parents=True, exist_ok=True)
            notice.write_text("fixture repository notice")
        name = "test-crate-1.2.3"
        home = self.root / "cargo-home"
        manifest = home / "registry/src/index" / name / "Cargo.toml"
        manifest.parent.mkdir(parents=True)
        manifest.write_text('[package]\nname = "test-crate"\nversion = "1.2.3"\nlicense = "MIT"\n')
        archive = home / "registry/cache/index" / f"{name}.crate"
        archive.parent.mkdir(parents=True)
        with tarfile.open(archive, "w:gz") as tar:
            for path, body in {"Cargo.toml": manifest.read_bytes(), "LICENSE-MIT": b"fixture MIT"}.items():
                entry = tarfile.TarInfo(f"{name}/{path}")
                entry.size = len(body)
                tar.addfile(entry, io.BytesIO(body))
        checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
        (repo / "Cargo.lock").write_text(f'[[package]]\nname = "test-crate"\nversion = "1.2.3"\n'
                                         f'source = "{preview.REGISTRY}"\nchecksum = "{checksum}"\n')
        notices, inventory = preview.native_notices(repo, home, {manifest})
        path = f"crates/{name}/LICENSE-MIT"
        self.assertEqual(notices[path], b"fixture MIT")
        self.assertEqual(inventory[0]["notices"], [path])
        self.assertEqual(inventory[0]["sha256"], checksum)
        archive.write_bytes(b"not the locked crate")
        with self.assertRaisesRegex(ValueError, "Cargo.lock checksum mismatch"):
            preview.native_notices(repo, home, {manifest})

    def test_clean_fixture_builds_and_pip_installs_narrow_wheel(self):
        try:
            tag, _, _ = preview.platform_policy()
        except (OSError, ValueError) as error:
            self.skipTest(str(error))

        repo = self.root / "source"
        repo.mkdir()
        fixture = {
            "Cargo.toml": '[workspace]\nmembers = ["crates/flow-cli"]\nresolver = "3"\n',
            "crates/flow-cli/Cargo.toml": '[package]\nname = "flow-cli"\nversion = "0.0.0"\nedition = "2024"\n',
            "crates/flow-cli/src/bin/flow-local.rs": 'fn main() { println!("fixture native"); }\n',
            "python/flow_sdk/__init__.py": "from .client import protected\n",
            "python/flow_sdk/client.py": "protected = True\n",
            "python/flow_sdk/local.py": "fixture = 'installed'\n",
            "python/flow_sdk/_local_worker.py": "fixture = 'worker'\n",
            "python/flow_sdk/_local_repair.py": "fixture = 'repair'\n",
            "python/flow_sdk/_local_object.py": "fixture = 'object'\n",
            "python/flow_sdk/_local_cli.py": (
                "import subprocess\nfrom pathlib import Path\n"
                "def main():\n    return subprocess.call([Path(__file__).parent / '_bin/flow-local'])\n"
            ),
            ".gitignore": "/ignored.py\n",
        }
        for name, body in [*fixture.items(), *((name, "fixture license\n") for name in preview.REPO_NOTICES)]:
            path = repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body)
        env = {
            k: v for k, v in os.environ.items()
            if not k.startswith(("CARGO_", "RUST")) or k == "RUSTUP_HOME"
        }
        # The fixture has no registry inputs and must not read or write the user's Cargo cache.
        env["CARGO_HOME"] = str(self.root / "empty-cargo-home")
        subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=repo, env=env, check=True)
        (repo / "ignored.py").touch()
        preview.git(repo, "init", "-q")
        preview.git(repo, "add", ".")
        preview.git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "-c", "commit.gpgsign=false", "commit", "-qm", "synthetic source")
        out = self.root / "out"
        with mock.patch.dict(os.environ, env, clear=True):
            wheel = preview.build(repo, out, offline=True, jobs=1)
            with self.assertRaisesRegex(ValueError, "output already exists"):
                preview.build(repo, out, offline=True, jobs=1)

        with zipfile.ZipFile(wheel) as package:
            info = next(name.rpartition("/")[0] for name in package.namelist() if name.endswith("/WHEEL"))
            self.assertEqual({name for name in package.namelist() if not name.startswith(f"{info}/")}, {
                "flow_sdk/__init__.py", preview.NATIVE, *(f"flow_sdk/{name}" for name in preview.PYTHON_MODULES),
            })
            self.assertIn(f"Tag: {tag}\n".encode(), package.read(f"{info}/WHEEL"))
            self.assertEqual(package.read(f"{info}/licenses/LICENSE"), b"fixture license\n")
            self.assertIn(b"\nRequires-Python: >=3.13\n", package.read(f"{info}/METADATA"))
            source = json.loads(package.read(f"{info}/local-preview-source.json"))
            self.assertEqual(source["commit"], preview.git(repo, "rev-parse", "HEAD"))
            self.assertEqual(source["tree"], preview.git(repo, "rev-parse", "HEAD^{tree}"))
            self.assertEqual(source["native_sha256"], hashlib.sha256(package.read(preview.NATIVE)).hexdigest())
            record = list(csv.reader(io.StringIO(package.read(f"{info}/RECORD").decode())))
            self.assertEqual({name for name, _, _ in record}, set(package.namelist()))
            self.assertEqual(record[-1], [f"{info}/RECORD", "", ""])
            for name, checksum, size in record[:-1]:
                data = package.read(name)
                expected = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
                self.assertEqual((checksum, size), (f"sha256={expected}", str(len(data))))
        source_archive = out / source["source_archive"]
        self.assertEqual(source["source_archive_sha256"], hashlib.sha256(source_archive.read_bytes()).hexdigest())
        with tarfile.open(source_archive) as archive:
            self.assertNotIn("ignored.py", archive.getnames())
            self.assertIn("python/flow_sdk/client.py", archive.getnames())  # source, not the wheel

        run_dir = self.root / "unrelated"
        run_dir.mkdir()
        clean_env = {k: v for k, v in env.items() if not k.startswith(("PYTHON", "PIP_"))}

        def run(*args):
            return subprocess.check_output(args, cwd=run_dir, env=clean_env, text=True)

        run(Path(sys.executable).resolve(), "-m", "venv", "env")
        python = run_dir / "env/bin/python"
        run(python, "-m", "pip", "--isolated", "install", "--no-index", "--no-deps", wheel)
        native = Path(run(python, "-c", "from flow_sdk import local; from pathlib import Path; "
                          "print(Path(local.__file__).parent / '_bin/flow-local')").strip())
        self.assertTrue(native.is_relative_to(run_dir / "env"))
        self.assertTrue(native.stat().st_mode & stat.S_IXUSR)
        self.assertEqual(run(run_dir / "env/bin/flow").strip(), "fixture native")


if __name__ == "__main__":
    unittest.main()
