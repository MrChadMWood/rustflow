"""The size bound of one project YAML file.

``rflow_project.yml``, a ``config-paths`` fragment and the native reader all
apply ``project_yaml_bytes`` from the native limits table: a file of exactly
that many bytes reads, and one byte more is refused with
``PROJECT_YAML_TOO_LARGE``, its path, its size and the limit. Every case uses
a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the current debug
build).
"""

import subprocess
import unittest
from unittest.mock import patch

from rflow import _project, local
from local_plan_check import engine, use_engine
from test_project_schedules import _project_dir

LIMIT = local._LIMITS["project_yaml_bytes"]


def padded(text, size):
    """``text`` and a comment line that make it exactly ``size`` bytes."""
    pad = size - len(text.encode()) - 2
    return text + "#" + "x" * pad + "\n"


def refusal(shown, size, hint):
    return (f"{shown}: PROJECT_YAML_TOO_LARGE: the file is {size} bytes, over the limit of "
            f"{LIMIT} bytes (256 KiB) for one project YAML file; {hint}, each within the "
            "same limit")


FRAGMENTS = "move sections or entries into fragment files in a `config-paths` directory"


class ProjectFileSize(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def sized(self, size):
        project = _project_dir(self, "")
        file = project / "rflow_project.yml"
        file.write_text(padded(file.read_text(encoding="utf-8"), size), encoding="utf-8")
        self.assertEqual(file.stat().st_size, size)
        return project

    def test_the_limit_is_the_native_limit_of_256_kib(self):
        self.assertEqual(LIMIT, 256 * 1024)
        self.assertEqual(_project._YAML_LIMIT, LIMIT)

    def test_a_project_file_of_exactly_the_limit_loads(self):
        document = _project.load(self.sized(LIMIT))
        self.assertEqual(document["project"], "team")

    def test_a_project_file_one_byte_over_is_refused_with_its_size_and_the_limit(self):
        with self.assertRaises(_project.ProjectError) as caught:
            _project.load(self.sized(LIMIT + 1))
        self.assertEqual(str(caught.exception),
                         refusal("rflow_project.yml", LIMIT + 1, FRAGMENTS))

    def test_a_much_larger_file_reports_its_whole_size(self):
        with self.assertRaises(_project.ProjectError) as caught:
            _project.load(self.sized(3 * LIMIT))
        self.assertIn(f"the file is {3 * LIMIT} bytes", str(caught.exception))

    def test_a_fragment_has_the_same_limit(self):
        project = _project_dir(self, "")
        (project / "config").mkdir()
        fragment = project / "config" / "schedules.yml"
        body = "schedules:\n  nightly: {flow: orders, cron: \"0 2 * * *\"}\n"
        fragment.write_text(padded(body, LIMIT), encoding="utf-8")
        self.assertIn("nightly", _project.load(project)["settings"]["schedules"])
        fragment.write_text(padded(body, LIMIT + 1), encoding="utf-8")
        with self.assertRaises(_project.ProjectError) as caught:
            _project.load(project)
        self.assertEqual(str(caught.exception),
                         refusal("config/schedules.yml", LIMIT + 1, "split it into smaller files"))

    def test_the_native_reader_refuses_one_byte_over_by_code(self):
        source = padded("version: 1\nname: team\n", LIMIT).encode()
        ok = subprocess.run([engine(), "project-yaml"], input=source, capture_output=True,
                            check=False)
        self.assertEqual((ok.returncode, ok.stderr), (0, b""))
        over = subprocess.run([engine(), "project-yaml"], input=source + b"\n",
                              capture_output=True, check=False)
        self.assertEqual((over.returncode, over.stdout, over.stderr),
                         (2, b"", b"rflow: PROJECT_YAML_TOO_LARGE\n"))

    def test_a_native_refusal_by_size_reports_the_same_message(self):
        # The SDK reads within the same bound, so only a native reader with
        # another limit reaches this; the message is the same either way.
        project = self.sized(LIMIT)
        with patch.object(_project, "_YAML_LIMIT", LIMIT + 1):
            with patch.object(local, "_native", return_value=subprocess.CompletedProcess(
                    [], 2, b"", b"rflow: PROJECT_YAML_TOO_LARGE\n")):
                with self.assertRaises(_project.ProjectError) as caught:
                    _project.load(project)
        self.assertIn(f"rflow_project.yml: PROJECT_YAML_TOO_LARGE: the file is {LIMIT} bytes",
                      str(caught.exception))


if __name__ == "__main__":
    unittest.main()
