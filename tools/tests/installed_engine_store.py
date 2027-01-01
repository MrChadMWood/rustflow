"""Check an exact installed wheel and its engine store-format refusal.

Run under the test venv's Python with ``-IB`` from outside the checkout.
With ``RF_ENGINE_STORE_WHEEL`` set to the retained wheel, the installed
package must be that exact pip-installed stock wheel, before and after the
tests; the commands then run through its ``rflow`` console script.
"""

from contextlib import closing
import hashlib
from importlib.metadata import distribution
import json
import os
import platform
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
import zipfile

from rflow import local

_WHEEL = os.environ.get("RF_ENGINE_STORE_WHEEL")
_SITE = Path(local.__file__).absolute().parents[1]
_ENGINE = _SITE / "rflow/_bin/flow-local"
# The PreviewStore route's store format and an older one: neither route
# continues an engine deployment restamped with them.
_OLD_FORMATS = (70, 106)


def console():
    if _WHEEL is not None:
        return [Path(sys.prefix) / "bin/rflow"]
    return [sys.executable, "-IB", "-m", "rflow._local_cli"]


class EngineStoreFormat(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db, self.source = root / "native.sqlite", root / "tasks.py"

    def cli(self, verb, code):
        args = [*console(), verb, *([] if verb == "inspect" else [self.source]), "--db", self.db]
        if verb != "inspect":
            args.extend(("--workers", "1"))
        result = subprocess.run(args, capture_output=True, check=False)
        self.assertEqual(result.returncode, code, (result.stdout, result.stderr))
        if code == 2:
            self.assertEqual(result.stdout, b"")
            return result.stderr
        return json.loads(result.stdout)["tasks"]

    def read(self, sql):
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as conn:
            return conn.execute(sql).fetchall()

    def stamp(self, version):
        # Fault injection in this disposable store only.
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute(f"PRAGMA user_version={version}")

    def test_a_restamped_engine_store_is_refused_by_name_and_left_unchanged(self):
        # A plain DAG runs on the execution engine, whose store has its own format.
        self.source.write_text(
            "from rflow.local import task\n"
            "@task\ndef plain(): return False\n"
            "@task(inputs={'value': 'plain'})\ndef downstream(value):\n"
            "    assert value is False\n    return None\n"
        )
        ordinary = local.run(self.source, self.db)
        self.assertEqual(ordinary["route"], "engine")
        self.assertIs(ordinary["tasks"]["plain"]["value"], False)
        self.assertIsNone(ordinary["tasks"]["downstream"]["value"])
        (engine_format,) = self.read("PRAGMA user_version")[0]
        self.assertNotIn(engine_format, _OLD_FORMATS)
        self.assertEqual(self.cli("inspect", 0), ordinary["tasks"])
        self.assertEqual(self.cli("resume", 0), ordinary["tasks"])
        for version in (*_OLD_FORMATS, engine_format + 1):
            with self.subTest(version=version):
                self.stamp(version)
                before = self.db.read_bytes()
                self.cli("inspect", 2)
                for verb in ("run", "resume"):
                    self.assertIn(b"rflow: ENGINE_STORE_FORMAT", self.cli(verb, 2))
                self.assertEqual(self.db.read_bytes(), before)
                self.assertEqual(self.read("PRAGMA user_version"), [(version,)])
        self.stamp(engine_format)
        self.assertEqual(self.cli("inspect", 0), ordinary["tasks"])


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_installed_wheel(wheel):
    dist = distribution("rflow")
    provenance = dist.read_text("local-preview-source.json")
    prov = json.loads(provenance)
    commit = prov["commit"]
    version = f"0.1.0.dev0+g{commit}"
    expected_archive = f"rustflow-source-{commit}.tar.gz"
    release = re.fullmatch(
        r"rustflow-source-(\d+\.\d+\.\d+)-alpha\.(\d+)\.tar\.gz",
        prov["source_archive"],
    )
    if release:
        version = f"{release[1]}a{release[2]}"
        expected_archive = release[0]
    tag = f"py3-none-manylinux_2_28_{platform.machine()}"
    info = f"rflow-{version}.dist-info"
    direct = json.loads(dist.read_text("direct_url.json"))
    expected_hash = direct["archive_info"]["hashes"]["sha256"]
    if (not wheel.is_absolute() or sha256(wheel) != expected_hash
            or not re.fullmatch(r"[0-9a-f]{40}", commit)
            or prov["profile"] != "dist" or "kind" in prov
            or prov["source_archive"] != expected_archive
            or prov["wheel_tag"] != tag or dist.version != version
            or wheel.name != f"rflow-{version}-{tag}.whl"):
        raise AssertionError("expected an exact pip-installed stock wheel")
    with zipfile.ZipFile(wheel) as archive:
        if (archive.read(f"{info}/local-preview-source.json") != provenance.encode()
                or f"Tag: {tag}\n" not in archive.read(f"{info}/WHEEL").decode()):
            raise AssertionError("wheel provenance, tag or membership mismatch")
        payload = {name for name in archive.namelist() if not name.startswith(info + "/")}
        native = "rflow/_bin/flow-local"
        if ({name for name in payload if "/_bin/" in name} != {native}
                or "rflow/_engine_worker.py" not in payload
                or "rflow/_local_deferral_package.py" in payload):
            raise AssertionError("expected one native engine and the stock engine worker")
        for name in payload:
            mode = 0o755 if name == native else 0o644
            expected = sha256(_SITE / name)
            if (stat.S_IMODE(archive.getinfo(name).external_attr >> 16) != mode
                    or hashlib.sha256(archive.read(name)).hexdigest() != expected):
                raise AssertionError(f"wheel payload mismatch: {name}")
    if (not os.access(_ENGINE, os.X_OK) or sha256(_ENGINE) != prov["native_sha256"]
            or sha256(wheel.parent / prov["source_archive"]) != prov["source_archive_sha256"]):
        raise AssertionError("stock native or source-archive provenance mismatch")


def verify_package():
    venv = Path(sys.prefix)
    repo = Path(__file__).resolve().parents[2]
    if (not _SITE.is_relative_to(venv)
            or Path(local.__file__).parent != _SITE / "rflow"
            or venv.is_relative_to(repo) or Path.cwd().is_relative_to(repo)
            or not sys.flags.isolated or not sys.dont_write_bytecode):
        raise AssertionError("run in the test venv with -IB from outside the checkout")
    if _WHEEL is not None:
        verify_installed_wheel(Path(_WHEEL))
    elif not os.access(_ENGINE, os.X_OK):
        raise AssertionError("expected stock source-built flow-local in test venv SDK")


if __name__ == "__main__":
    verify_package()
    result = unittest.main(exit=False)
    verify_package()
    raise SystemExit(not result.result.wasSuccessful())
