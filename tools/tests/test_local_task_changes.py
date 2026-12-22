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

    def test_role_declarations_change_only_tasks_that_name_them(self):
        declared = PARENT.replace("LIMIT = 3\n", (
            'LIMIT = 3\n'
            'customer = asset("dw:customer", roles={"key": "id"})\n'
            'orders = asset("dw:orders", roles={"key": "id"})\n'
            'Key = Annotated[AssetView, Uses(match="key")]\n'
        )).replace("def c(y):\n    return y * 2", "def c(y, t: Key = customer):\n    return y * 2")

        def changed(source):
            return names(unchanged(declared, source, ["a", "b", "c", "d"]))

        self.assertEqual(changed(declared), [])
        # Only c names customer (and Key); no task names orders.
        self.assertEqual(changed(declared.replace('roles={"key": "id"})\nord', 'roles={"key": "cid"})\nord')), ["c"])
        self.assertEqual(changed(declared.replace('"dw:orders", roles={"key": "id"}', '"dw:orders", roles={"key": "oid"}')), [])
        self.assertEqual(changed(declared.replace('match="key"', 'filter="key"')), ["c"])
        # A shared statement that reads a declaration shares its changes.
        reads = declared.replace("LIMIT = 3\n", "LIMIT = 3\nALL = [orders]\n", 1)
        self.assertEqual(
            names(unchanged(reads, reads.replace('roles={"key": "id"})\nKey', 'roles={"key": "oid"})\nKey'),
                            ["a", "b", "c", "d"])),
            ["a", "b", "c", "d"],
        )
        # A name declared twice is ordinary shared module code.
        twice = declared + 'orders = asset("dw:orders", roles={"key": "id"})\n'
        self.assertEqual(
            names(unchanged(twice, twice.replace('"dw:orders", roles={"key": "id"}', '"dw:orders", roles={"key": "x"}', 1),
                            ["a", "b", "c", "d"])),
            ["a", "b", "c", "d"],
        )
        # Adding or removing a declaration changes the module layout.
        self.assertEqual(changed(PARENT), ["a", "b", "c", "d"])

    def test_one_function_backing_several_tasks(self):
        # SC08: tasks bound from one function share its code; an edit of
        # the function changes every task it backs, an edit of one binding
        # or of the roles of an asset only one task names changes that task.
        shared = (
            "from typing import Annotated\n"
            "from flow_sdk.local import AssetView, Uses, asset, task\n"
            'customers = asset("crm:customers", roles={"key": "id"})\n'
            'products = asset("erp:products", roles={"key": "sku"})\n'
            "\n\n@task\ndef count(source: Annotated[AssetView, Uses(match=\"key\")]):\n"
            '    return len(source.columns("key"))\n'
            "\n\ncustomer_keys = count.bind(source=customers)\n"
            "product_keys = count.bind(source=products)\n"
            "\n\n@task\ndef total(a=customer_keys.output, b=product_keys.output):\n"
            "    return a + b\n"
        )
        tasks = ["customer_keys", "product_keys", "total"]
        functions = {"customer_keys": "count", "product_keys": "count"}

        def changed(source):
            result = unchanged(shared, source, tasks, functions)
            return [name for name, keep in zip(tasks, result) if not keep]

        self.assertEqual(changed(shared), [])
        self.assertEqual(changed(shared.replace("return len(", "return 1 + len(")), tasks)
        self.assertEqual(changed(shared.replace("bind(source=products)", "bind(source=customers)")),
                         ["product_keys", "total"])
        self.assertEqual(changed(shared.replace('"key": "sku"', '"key": "code"')), ["product_keys", "total"])
        self.assertEqual(changed(shared.replace("return a + b", "return a - b")), ["total"])
        # The literal form names its function the same way.
        literal = shared.replace("count.bind(source=products)", 'task(bind={"source": "erp:products"})(count)')
        self.assertEqual(names(unchanged(literal, literal, tasks, functions)), [])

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
        # A function missing from the source keeps nothing, as a missing task.
        reply = call(json.dumps({**request, "functions": {"c": "gone"}}).encode())
        self.assertEqual((reply.returncode, reply.stdout), (0, b"00"))
        for bad in (b"", b"{", json.dumps({**request, "version": 2}).encode(),
                    json.dumps({**request, "tasks": "c"}).encode(),
                    json.dumps({**request, "functions": {"c": "c"}}).encode(),
                    json.dumps({**request, "functions": {"c": "a.b"}}).encode(),
                    json.dumps({**request, "functions": {"z": "a"}}).encode()):
            with self.subTest(bad=bad):
                reply = call(bad)
                self.assertEqual((reply.returncode, reply.stdout), (2, b""))
                self.assertNotIn(b"return y", reply.stderr)


if __name__ == "__main__":
    unittest.main()
