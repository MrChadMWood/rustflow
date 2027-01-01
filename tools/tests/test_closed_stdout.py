"""A command whose stdout reader goes away, as in ``rflow ... | head``.

The command finishes its work, writes nothing more and ends with status
141 (128 plus SIGPIPE, what a shell reports for a process SIGPIPE stopped),
on the Python side and on the native side alike. A run started into a
closed pipe is still worked to its end. The commands run on the current
source's ``flow-local`` in a child interpreter whose stdout is the write end
of a pipe with no reader.
"""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from local_plan_check import body_python, engine

ROOT = Path(__file__).resolve().parents[2]
_LAUNCH = (
    "import sys\nfrom pathlib import Path\nfrom rflow import _local_cli, local\n"
    "local._NATIVE = Path(sys.argv[1])\nsys.exit(_local_cli.main(sys.argv[2:]))\n"
)
_FLOW = (
    "from rflow.local import task\n\n\n@task\ndef extract():\n    return [1, 2]\n\n\n"
    "@task(inputs={'rows': 'extract'})\ndef load(rows):\n    return sum(rows)\n"
)
CLOSED_OUTPUT_STATUS = 141


class ClosedStdout(unittest.TestCase):
    def setUp(self):
        self.engine = engine()
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.dir / "flow.py").write_text(_FLOW, encoding="utf-8")

    def launch(self, *args, stdout):
        return subprocess.run(
            [str(body_python()), "-B", "-c", _LAUNCH, str(self.engine), *args],
            cwd=self.dir, stdout=stdout, stderr=subprocess.PIPE, check=False,
            env={**os.environ, "PYTHONPATH": str(ROOT / "python")},
        )

    def closed(self, *args):
        """``rflow ARGS`` with a stdout whose reader has gone: (status, stderr)."""
        read, write = os.pipe()
        os.close(read)
        try:
            result = self.launch(*args, stdout=write)
        finally:
            os.close(write)
        return result.returncode, result.stderr.decode()

    def read(self, *args):
        result = self.launch(*args, stdout=subprocess.PIPE)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        return json.loads(result.stdout)

    def test_a_python_report_ends_quietly(self):
        self.assertEqual(self.closed("plan", "flow.py"), (CLOSED_OUTPUT_STATUS, ""))

    def test_a_native_report_ends_quietly(self):
        for args in (["limits", "native", "--json"], ["plan", "rules", "--tsv"]):
            with self.subTest(args=args):
                read, write = os.pipe()
                os.close(read)
                try:
                    result = subprocess.run([str(self.engine), *args], stdout=write,
                                            stderr=subprocess.PIPE, check=False)
                finally:
                    os.close(write)
                self.assertEqual((result.returncode, result.stderr),
                                 (CLOSED_OUTPUT_STATUS, b""))

    def test_a_run_whose_report_is_not_read_is_kept(self):
        self.assertEqual(self.closed("run", "flow.py", "--db", "run.sqlite"),
                         (CLOSED_OUTPUT_STATUS, ""))
        runs = self.read("runs", "list", "--db", "run.sqlite")["runs"]
        self.assertEqual([(run["state"], run["task_count"]) for run in runs], [("succeeded", 2)])

    def test_a_scheduled_run_started_into_a_closed_pipe_is_worked_to_its_end(self):
        shutil.copytree(ROOT / "examples/guides/schedules", self.dir / "shop")
        project = ("--project", str(self.dir / "shop"))
        self.read("deploy", "init", "--target", "local", *project)
        tick = ("run", "--target", "local", "orders", "--schedule", "nightly", *project)
        applied = self.launch(*tick, "--apply", "--tick", "2026-12-15T01:30:00Z",
                              stdout=subprocess.PIPE)
        self.assertEqual(applied.returncode, 0, applied.stderr.decode())
        self.assertEqual(self.closed(*tick, "--tick", "2026-12-16T01:30:00Z"),
                         (CLOSED_OUTPUT_STATUS, ""))
        # The worker also runs the schedule's latest due tick.
        runs = self.read("runs", "list", "--target", "local", "--flow", "orders", *project)["runs"]
        states = {run["context"]["key"]: run["state"] for run in runs}
        self.assertEqual((states["20261215T013000Z"], states["20261216T013000Z"]),
                         ("succeeded", "succeeded"))


if __name__ == "__main__":
    unittest.main()
