"""Deeply nested task bodies plan and run at any depth Python itself compiles.

A body such as ``return a0 + a1 + ... + a999`` is a left-nested tree 1,000
levels deep, and a long ``if/elif`` chain nests the same way. Planning and
the engine worker read and compile such a module without a recursive walk
of their own: they compile its text (with each bare task name in ``inputs``
or ``after`` written as its literal) and use explicit stacks. Past what
CPython's own parser or compiler accepts (it differs by version), planning
and the attempt name the task and say so instead of a bare
``RecursionError``. Whether this interpreter compiles a source is the
oracle: ``compile`` of the text itself.
"""

import ast
import hashlib
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

from rflow import _engine_worker, _values, local

# Deeper than every supported CPython parses (3.14 parses about 47,000).
BEYOND = 100_000


def chain(count, inputs):
    """``a0 + a1 + ...``: ``count`` terms over ``inputs`` parameters."""
    return " + ".join(f"a{at % inputs}" for at in range(count))


def plus_module(count, inputs):
    """``finish`` binds ``inputs`` roots by bare (forward) name and returns
    a ``count``-term sum of them; ``after`` names the first root too."""
    bindings = ", ".join(f'"a{at}": r{at}' for at in range(inputs))
    parameters = ", ".join(f"a{at}" for at in range(inputs))
    lines = ["from rflow.local import task", "",
             f"@task(inputs={{{bindings}}}, after=[r0])", f"def finish({parameters}):",
             f"    return {chain(count, inputs)}", ""]
    for at in range(inputs):
        lines += ["@task", f"def r{at}():", f"    return {at}", ""]
    return "\n".join(lines)


def elif_module(branches):
    """``finish`` reads its one input through a ``branches``-way elif chain."""
    lines = ["from rflow.local import task", "", "@task", "def r0():", "    return 0", "",
             '@task(inputs={"a0": r0})', "def finish(a0):",
             "    if a0 == -1:", "        return -1"]
    for at in range(1, branches):
        lines += [f"    elif a0 == -{at + 1}:", f"        return {-at - 1}"]
    lines += ["    return a0 + 7", ""]
    return "\n".join(lines)


def compiles(source):
    try:
        compile(source, "oracle", "exec", dont_inherit=True)
    except (RecursionError, MemoryError):
        return False
    return True


TOO_DEEP = (f"task finish nests too deeply for Python {sys.version_info[0]}."
            f"{sys.version_info[1]}'s compiler")

# The line of finish's decorator in each module.
PLUS_LINE, ELIF_LINE = 3, 7

# label: (source, inputs, finish's line, finish's value)
SHAPES = {
    "1,000-term + chain over 1,000 inputs":
        (plus_module(1000, 1000), 1000, PLUS_LINE, sum(range(1000))),
    "5,000-term + chain": (plus_module(5000, 100), 100, PLUS_LINE, 50 * sum(range(100))),
    "1,000-branch elif chain": (elif_module(1000), 1, ELIF_LINE, 7),
    "5,000-branch elif chain": (elif_module(5000), 1, ELIF_LINE, 7),
}


class PlanDepth(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def plan(self, source):
        path = self.directory / "deep.py"
        path.write_text(source, encoding="utf-8")
        return local.plan(path)

    def test_deep_bodies_plan_wherever_python_compiles_them(self):
        for label, (source, _, line, _) in SHAPES.items():
            with self.subTest(label):
                if compiles(source):
                    planned = self.plan(source)
                    self.assertIn("finish", {task["name"] for task in planned["tasks"]})
                else:  # Python 3.11 at 5,000 levels.
                    with self.assertRaises(ValueError) as caught:
                        self.plan(source)
                    self.assertTrue(str(caught.exception).startswith(f"line {line}: {TOO_DEEP}"))

    def test_past_pythons_own_limits_the_refusal_names_the_task(self):
        for source, line in ((plus_module(BEYOND, 2), PLUS_LINE),
                             (elif_module(BEYOND // 10), ELIF_LINE)):
            with self.assertRaises(ValueError) as caught:
                self.plan(source)
            message = str(caught.exception)
            self.assertTrue(message.startswith(f"line {line}: {TOO_DEEP}"), message)
            self.assertIn("Python 3.11 accepts about 2,900", message)

    def test_too_many_parentheses_says_so(self):
        source = "from rflow.local import task\n\n@task\ndef f():\n    return " + (
            "(" * 300 + "1" + ")" * 300 + "\n")
        with self.assertRaises(ValueError) as caught:
            self.plan(source)
        self.assertEqual(str(caught.exception),
                         "line 5: too many nested parentheses for Python's compiler")

    def test_long_unions_are_passive_annotations(self):
        union = ast.parse(" | ".join(["int"] * 2000), mode="eval").body
        self.assertTrue(local._passive_annotation(union))
        called = ast.parse(" | ".join(["int"] * 2000) + " | f()", mode="eval").body
        self.assertFalse(local._passive_annotation(called))

    def test_structure_text_is_iterative_and_ignores_positions(self):
        deep = ast.parse("x = " + chain(5000, 3) if compiles("x = " + chain(5000, 3))
                         else "x = " + chain(1000, 3))
        self.assertTrue(local._ast_shape(deep).startswith("Module(body=[Assign("))
        self.assertEqual(local._ast_shape(ast.parse("a = [1, 'b']")),
                         local._ast_shape(ast.parse("\n\na  =  [1,'b']")))
        self.assertNotEqual(local._ast_shape(ast.parse("a = 1")),
                            local._ast_shape(ast.parse("a = '1'")))

    def test_declared_names_become_literals_in_place(self):
        source = 'x = "é"; task(inputs={"v": produce, "n": {"task": prep}}, after=[prep])\r\nz = 1\n'
        tree = ast.parse(source)
        names = _engine_worker._declared_names(tree)
        self.assertEqual(sorted(node.id for node in names), ["prep", "prep", "produce"])
        self.assertEqual(
            local._constant_names(source, names),
            'x = "é"; task(inputs={"v": \'produce\', "n": {"task": \'prep\'}}, '
            "after=['prep'])\r\nz = 1\n",
        )


class WorkerDepth(unittest.TestCase):
    """One engine attempt of ``finish`` from a source bundle."""

    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.count = 0

    def attempt(self, source, inputs):
        self.count += 1
        module = f"deep_body_{self.count}"
        bundle = self.directory / f"bundle-{self.count}"
        bundle.mkdir()
        (bundle / f"{module}.py").write_text(source, encoding="utf-8")
        values = self.directory / f"values-{self.count}"
        values.mkdir()
        files = {}
        for at in range(inputs):
            (values / f"in-{at}").write_bytes(_values.encode(at, _values.DEFAULT))
            files[f"a{at}"] = {"file": f"in-{at}", "codec": _values.DEFAULT}
        self.addCleanup(sys.modules.pop, module, None)
        self.addCleanup(lambda: str(bundle) in sys.path and sys.path.remove(str(bundle)))
        request = {
            "version": 1, "task": "finish", "inputs": files, "retry": False, "trusted": False,
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(values), "code": {"kind": "bundle", "path": str(bundle), "module": module},
        }
        run = _engine_worker._decode_request(local._encode(request))
        return run, values / "out-0", module

    def test_deep_bodies_run_wherever_python_compiles_them(self):
        for label, (source, inputs, line, expected) in SHAPES.items():
            with self.subTest(label):
                run, out, module = self.attempt(source, inputs)
                if compiles(source):
                    self.assertEqual(run(), {"version": 1, "status": "succeeded"})
                    self.assertEqual(_values.decode(out.read_bytes(), _values.DEFAULT), expected)
                else:  # Python 3.11 at 5,000 levels.
                    with self.assertRaises(_engine_worker.SourceNestingError) as caught:
                        run()
                    self.assertIn(f"task finish cannot start: Python cannot compile module "
                                  f"{module}: line {line}: {TOO_DEEP}", str(caught.exception))

    def test_past_pythons_own_limits_the_attempt_names_the_task(self):
        run, out, module = self.attempt(plus_module(BEYOND, 2), 2)
        with self.assertRaises(_engine_worker.SourceNestingError) as caught:
            run()
        self.assertEqual(
            str(caught.exception).split(" (")[0],
            f"task finish cannot start: Python cannot compile module {module}: line {PLUS_LINE}: {TOO_DEEP}",
        )
        self.assertFalse(out.exists())

    def test_an_installed_module_compiles_from_its_text_too(self):
        source, _, _, expected = SHAPES["1,000-term + chain over 1,000 inputs"]
        run, out, module = self.attempt(source, 1000)
        # The same module, imported from the interpreter's path by digest.
        bundle = self.directory / f"bundle-{self.count}"
        sys.path.insert(0, str(bundle))
        digest = hashlib.sha256((bundle / f"{module}.py").read_bytes()).hexdigest()
        self.assertIsNotNone(importlib.util.find_spec(module))
        request = {
            "version": 1, "task": "finish", "retry": False, "trusted": False,
            "inputs": {f"a{at}": {"file": f"in-{at}", "codec": _values.DEFAULT}
                       for at in range(1000)},
            "outputs": {"return": {"file": "out-0", "codec": _values.DEFAULT}},
            "dir": str(out.parent),
            "code": {"kind": "installed", "module": module, "sha256": digest},
        }
        reply = _engine_worker._decode_request(local._encode(request))()
        self.assertEqual(reply, {"version": 1, "status": "succeeded"})
        self.assertEqual(_values.decode(out.read_bytes(), _values.DEFAULT), expected)


if __name__ == "__main__":
    unittest.main()
