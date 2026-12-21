"""Static per-task comparison used by linked engine reruns of an edited source."""

import json
import subprocess
import sys
import unittest
from pathlib import Path

from flow_sdk._task_changes import unchanged

ROOT = Path(__file__).resolve().parents[2]

PARENT = '''\
from pathlib import Path

from flow_sdk.local import task

LIMIT = 3


def helper(value):
    return value + 1


@task
def a():
    return 1


@task(inputs={"x": "a"})
def b(x):
    return helper(x)


@task(inputs={"y": "b"})
def c(y):
    return y * 2


@task
def d():
    return a.__name__
'''


def names(result):
    return [name for name, keep in zip(("a", "b", "c", "d"), result) if not keep]


class TaskChanges(unittest.TestCase):
    def changed(self, source):
        return names(unchanged(PARENT, source, ["a", "b", "c", "d"]))

    def test_identical_sources_change_nothing(self):
        self.assertEqual(self.changed(PARENT), [])

    def test_a_body_edit_changes_only_that_task_and_tasks_naming_it(self):
        self.assertEqual(self.changed(PARENT.replace("return y * 2", "return y * 3")), ["c"])
        # d names the function a, so an edit of a changes d as well.
        self.assertEqual(self.changed(PARENT.replace("return 1\n", "return 2\n")), ["a", "d"])

    def test_a_decorator_edit_changes_that_task(self):
        edited = PARENT.replace('@task(inputs={"y": "b"})', '@task(inputs={"y": "b"}, after=["a"])')
        self.assertEqual(self.changed(edited), ["c"])

    def test_shared_bytes_change_every_task(self):
        for old, new in (
            ("return value + 1", "return value + 2"),  # a helper
            ("LIMIT = 3", "LIMIT = 4"),  # a constant
            ("from pathlib import Path\n", "import os\nfrom pathlib import Path\n"),
            ("\n\n@task\ndef a", "\n\n# a comment\n@task\ndef a"),
        ):
            with self.subTest(old=old):
                self.assertEqual(self.changed(PARENT.replace(old, new)), ["a", "b", "c", "d"])

    def test_line_endings_are_bytes_too(self):
        crlf = PARENT.replace("\n", "\r\n")
        self.assertEqual(names(unchanged(crlf, crlf, ["a", "b", "c", "d"])), [])
        self.assertEqual(self.changed(crlf), ["a", "b", "c", "d"])

    def test_unsplittable_or_missing_tasks_change_everything(self):
        self.assertEqual(self.changed("def a(:\n"), ["a", "b", "c", "d"])
        # A requested task without a top-level definition: nothing is kept.
        self.assertEqual(names(unchanged(PARENT, PARENT, ["a", "missing"])), ["a", "b"])
        self.assertEqual(
            names(unchanged(PARENT, PARENT.replace("def d", "def e"), ["a", "b", "c", "d"])),
            ["a", "b", "c", "d"],
        )

    def test_child_protocol(self):
        def call(request):
            return subprocess.run(
                [sys.executable, "-B", "-m", "flow_sdk._task_changes"],
                input=request, capture_output=True, cwd=ROOT / "python", check=False,
            )

        edited = PARENT.replace("return y * 2", "return y * 3")
        request = {"version": 1, "parent": PARENT, "source": edited, "tasks": ["c", "a"]}
        reply = call(json.dumps(request).encode())
        self.assertEqual((reply.returncode, reply.stdout), (0, b"01"))
        self.assertEqual(reply.stderr, b"")
        for bad in (b"", b"{", json.dumps({**request, "version": 2}).encode(),
                    json.dumps({**request, "tasks": "c"}).encode()):
            with self.subTest(bad=bad):
                reply = call(bad)
                self.assertEqual((reply.returncode, reply.stdout), (2, b""))
                self.assertNotIn(b"return y", reply.stderr)


if __name__ == "__main__":
    unittest.main()
