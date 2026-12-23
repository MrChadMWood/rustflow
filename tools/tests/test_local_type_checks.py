"""Type-checker witnesses of the typed authoring surface.

These run mypy, which the offline contributor-tools environment (the `docs`
and `tests` groups) does not provide; install the `quality` group to run
them. They skip where mypy is not importable, so the gate's blocking
developer modules leave this one out.
"""

import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from flow_sdk import local

from test_local_structure import _MYPY_BAD, _MYPY_GOOD


@unittest.skipUnless(importlib.util.find_spec("mypy"), "mypy is not installed")
class TypeChecks(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def write(self, name, text):
        path = self.directory / name
        path.write_text(text, encoding="utf-8")
        return path

    def test_bind_type_checks_with_mypy_when_available(self):
        # SC06: a type checker checks names and types of bind arguments
        # against the function.
        good = self.write("good.py", _MYPY_GOOD)
        bad = self.write("bad.py", _MYPY_BAD)
        python = Path(local.__file__).resolve().parents[1]

        def check(path):
            return subprocess.run(
                [sys.executable, "-m", "mypy", "--no-incremental", "--cache-dir", os.devnull,
                 "--follow-imports=silent", str(path)],
                capture_output=True, text=True, cwd=self.directory,
                env={**os.environ, "MYPYPATH": str(python)},
            )

        passed = check(good)
        self.assertEqual(passed.returncode, 0, passed.stdout + passed.stderr)
        failed = check(bad)
        self.assertEqual(failed.returncode, 1, failed.stdout + failed.stderr)
        self.assertIn('Unexpected keyword argument "sorce" for "bind"', failed.stdout)
        self.assertIn('Argument "source" to "bind" of "TaskFunction" has incompatible type "str"; '
                      'expected "AssetView"', failed.stdout)
        self.assertIn('Argument "rows" to "bind" of "TaskFunction" has incompatible type "str"', failed.stdout)

    def test_type_checker_accepts_the_example_and_rejects_a_mismatch(self):
        examples = Path(__file__).parent / "typing_examples"
        env = dict(os.environ, MYPYPATH=str(Path(local.__file__).parents[1]))
        command = [sys.executable, "-m", "mypy", "--strict", "--no-incremental",
                   "--cache-dir", os.devnull, "--follow-imports", "silent"]
        ok = subprocess.run([*command, str(examples / "dependency_defaults_ok.py")],
                            capture_output=True, text=True, env=env, timeout=600)
        self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
        bad = subprocess.run([*command, str(examples / "dependency_defaults_bad.py")],
                             capture_output=True, text=True, env=env, timeout=600)
        self.assertEqual(bad.stdout.count("error:"), 3, bad.stdout)


if __name__ == "__main__":
    unittest.main()
