"""A task module that runs itself: ``python orders.py``.

The planner accepts ``from flow_sdk.local import run`` (or any other public
SDK name) and a call to it under ``if __name__ == "__main__":``, and never runs
that block. A call outside the block is refused, because every worker imports
the module. With ``RUSTFLOW_LOCAL_ENGINE`` naming a built ``flow-local``, the
file runs as a program from another directory and the block runs once, in
the caller only: no attempt imports the module as ``__main__``.
"""

import contextlib
import json
import os
from pathlib import Path
import runpy
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from flow_sdk import local

_ORDERS = textwrap.dedent('''\
    from csv import DictReader

    from flow_sdk.local import run, task


    @task
    def read_orders():
        with open("orders.csv", newline="", encoding="utf-8") as source:
            return list(DictReader(source))


    @task(inputs={"orders": "read_orders"})
    def paid_total(orders):
        return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")


    if __name__ == "__main__":
        print(run(__file__, db="orders.sqlite")["tasks"]["paid_total"]["value"])
''')

_CSV = "order_id,status,amount_cents\n101,paid,1250\n102,pending,900\n103,paid,2750\n"


def _plan(source):
    return local._plan(source)[1]


class Planning(unittest.TestCase):
    def test_the_guarded_run_is_planned_with_the_plain_grammar(self):
        tasks = _plan(_ORDERS)
        self.assertEqual(sorted(tasks), ["paid_total", "read_orders"])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "orders.py"
            path.write_text(_ORDERS, encoding="utf-8")
            plan = local._execution_plan(path, code=True)
        # The block is not module code a worker runs, so it opens no scope.
        self.assertEqual(plan["code"], {"module": "orders"})

    def test_any_public_entry_point_may_be_imported_and_aliased(self):
        source = _ORDERS.replace(
            "from flow_sdk.local import run, task",
            "from flow_sdk.local import LocalRunIncomplete, inspect, resume, run as start, task",
        ).replace("print(run(", "print(start(")
        self.assertEqual(sorted(_plan(source)), ["paid_total", "read_orders"])

    def test_planning_never_runs_the_block(self):
        source = _ORDERS.replace(
            'if __name__ == "__main__":\n',
            'if __name__ == "__main__":\n    raise SystemExit("ran")\n',
        )
        with patch.object(local, "run") as started:
            self.assertEqual(sorted(_plan(source)), ["paid_total", "read_orders"])
        started.assert_not_called()

    def test_an_unguarded_call_is_refused(self):
        guarded = '\n\nif __name__ == "__main__":\n    print(run(__file__, db="orders.sqlite")'
        guarded += '["tasks"]["paid_total"]["value"])\n'
        self.assertIn(guarded, _ORDERS)
        for unguarded in (
            'run(__file__, db="orders.sqlite")\n',
            'report = run(__file__, db="orders.sqlite")\n',
            'if __name__ != "__main__":\n    run(__file__, db="o.sqlite")\n',
            'def helper(value=run(__file__, db="o.sqlite")):\n    return value\n',
            'print([run(__file__, db="o.sqlite")])\n',
        ):
            with self.subTest(unguarded=unguarded):
                source = _ORDERS.replace(guarded, "\n\n" + unguarded)
                with self.assertRaisesRegex(
                    ValueError, r"^line 1[78]: ENTRY_POINT_UNGUARDED: run\(\) at module scope"
                    r" would run again each time a worker imports this module",
                ):
                    _plan(source)
                with self.assertRaisesRegex(ValueError, "ENTRY_POINT_UNGUARDED"):
                    local._plan(source, open_scope_out=[])
        # A function body runs only when called, so a helper may call it.
        helper = 'def main():\n    return run(__file__, db="o.sqlite")\n'
        self.assertEqual(
            sorted(_plan(_ORDERS.replace(guarded, "\n\n" + helper))), ["paid_total", "read_orders"],
        )

    def test_the_block_declares_no_tasks_and_has_no_else(self):
        for block, message in (
            ('if __name__ == "__main__":\n    pass\nelse:\n    pass\n',
             r"^line 24: .*cannot have an else branch"),
            ('if __name__ == "__main__":\n    @task\n    def late():\n        return 1\n',
             r"^line 23: declare tasks as synchronous functions at module scope"),
        ):
            with self.subTest(block=block), self.assertRaisesRegex(ValueError, message):
                _plan(_ORDERS + "\n\n" + block)

    def test_other_sdk_names_and_other_conditions_are_still_refused(self):
        for source in (
            _ORDERS.replace("import run, task", "import _native, task"),
            _ORDERS.replace("import run, task", "import task as decorate"),
            _ORDERS.replace('__name__ == "__main__"', '__name__ == "orders"'),
        ):
            with self.subTest(source=source.splitlines()[2]), self.assertRaises(ValueError):
                _plan(source)


@unittest.skipUnless(os.environ.get("RUSTFLOW_LOCAL_ENGINE"), "RUSTFLOW_LOCAL_ENGINE names no built flow-local")
class RunsItself(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(local, "_NATIVE", Path(os.environ["RUSTFLOW_LOCAL_ENGINE"])))
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.code = self.directory / "code"
        self.work = self.directory / "work"
        self.code.mkdir()
        self.work.mkdir()
        (self.work / "orders.csv").write_text(_CSV, encoding="utf-8")
        self.marker = self.directory / "main.log"

    def program(self, call):
        """``python code/orders.py`` from the work directory; the block
        records each process that runs it, and each task its module name."""
        source = _ORDERS.replace(
            '    print(run(__file__, db="orders.sqlite")["tasks"]["paid_total"]["value"])\n',
            f"    with open({str(self.marker)!r}, 'a') as marker:\n"
            "        print(__name__, file=marker)\n"
            f"    print(json.dumps({call}))\n",
        ).replace("from csv import DictReader\n", "from csv import DictReader\nimport json\n")
        source = source.replace(
            '    return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")\n',
            '    return [__name__, sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")]\n',
        )
        path = self.code / "orders.py"
        path.write_text(source, encoding="utf-8")
        stdout = self.enterContext(tempfile.TemporaryFile("w+"))
        with contextlib.chdir(self.work), contextlib.redirect_stdout(stdout):
            # As `python code/orders.py` does: the program's __file__ is absolute.
            runpy.run_path(str(path), run_name="__main__")
        stdout.seek(0)
        return json.loads(stdout.read())

    def test_the_block_runs_once_in_the_caller_whatever_the_directory(self):
        report = self.program('run(__file__, db="orders.sqlite")')
        self.assertEqual(report["route"], "engine")
        self.assertEqual(report["tasks"]["paid_total"]["value"], ["orders", 4000])
        self.assertEqual(self.marker.read_text().splitlines(), ["__main__"])
        # The database is the caller's relative path; the plan is the file.
        self.assertTrue((self.work / "orders.sqlite").is_file())
        self.assertFalse((self.code / "orders.sqlite").exists())

    def test_a_stopped_run_resumes_from_the_same_file(self):
        with self.assertRaises(local.LocalRunIncomplete) as stopped:
            self.program('run(__file__, db="orders.sqlite", max_attempts=1)')
        self.assertEqual(
            {name: row["state"] for name, row in stopped.exception.report["tasks"].items()},
            {"read_orders": "succeeded", "paid_total": "ready"},
        )
        (self.work / "orders.csv").unlink()
        resumed = local.resume(self.code / "orders.py", self.work / "orders.sqlite")
        self.assertEqual(resumed["tasks"]["paid_total"]["value"], ["orders", 4000])
        self.assertEqual(self.marker.read_text().splitlines(), ["__main__"])


if __name__ == "__main__":
    unittest.main()
