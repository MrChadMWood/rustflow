"""`rflow plan` and the native check that apply and run use refuse the same
tasks for their predecessors, with the same `TASK_PREDECESSORS_LIMIT`
sentence: a plan the static check accepts is not refused later for a static
reason (W5). The native side is the built `flow-local` (`local_plan_check`)."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from local_plan_check import engine
from rflow import local

EDGES = local._LIMITS["task_predecessors"]
INPUTS = local._LIMITS["task_inputs"]


def source(after, inputs=(), roots=None):
    """``finish`` after ``after`` roots, with data inputs ``inputs`` as
    (parameter, root index) pairs."""
    roots = max([after, *(at + 1 for _, at in inputs)]) if roots is None else roots
    lines = ["from rflow.local import task", ""]
    for at in range(roots):
        lines += ["@task", f"def p{at}():", f"    return {at}", ""]
    bindings = ", ".join(f'"{parameter}": "p{at}"' for parameter, at in inputs)
    names = [f'"p{at}"' for at in range(after)]
    lines += [
        f"@task(inputs={{{bindings}}}, after=[{', '.join(names)}])",
        f"def finish({', '.join(parameter for parameter, _ in inputs)}):",
        "    return None",
    ]
    return "\n".join(lines) + "\n"


def data(count):
    return [(f"x{at}", at) for at in range(count)]


# (case, after, inputs, expected sentence or None). The engine counts one
# edge per data input and one per `after` entry that no input names.
CASES = (
    ("64 after", 64, (), None),
    ("65 after", 65, (), None),
    ("636 after", 636, (), None),
    ("at the edge bound", EDGES, (), None),
    ("over the edge bound", EDGES + 1, (),
     f"task finish declares {EDGES + 1} predecessors; at most {EDGES}"),
    ("inputs name after entries", EDGES, data(64), None),
    ("two inputs of one producer", EDGES, [("x", 0), ("y", 0)],
     f"task finish declares {EDGES + 1} predecessors; at most {EDGES}"),
    ("65 inputs", 0, data(65), None),
    ("1,000 inputs", 0, data(1000), None),
    ("at the input bound", 0, data(INPUTS), None),
    ("over the input bound", 0, data(INPUTS + 1),
     f"task finish declares {INPUTS + 1} data inputs; at most {INPUTS}"),
)


class PredecessorBounds(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def static(self, path):
        """The `rflow plan` refusal sentence, or None."""
        try:
            local.plan(path)
        except ValueError as refused:
            prefix, _, rest = str(refused).partition(": TASK_PREDECESSORS_LIMIT: ")
            self.assertRegex(prefix, r"\Aline [0-9]+\Z", str(refused))
            return rest
        return None

    def native(self, path):
        """The native check's sentences for the request `rflow run --slots`
        would launch, built with the SDK's own check out of the way."""
        with patch.object(local, "_predecessors_refusal", return_value=None):
            request = local._run_request(path, self.folder / "run.sqlite", 1, slots=1)
        found = []
        for diagnostic in local._plan_diagnostics(engine(), request):
            if diagnostic["code"] == "TASK_PREDECESSORS_LIMIT":
                self.assertEqual(diagnostic["task"], "finish")
                found.append(diagnostic["message"])
        return found

    def test_plan_and_apply_share_the_bounds(self):
        for case, after, inputs, expected in CASES:
            with self.subTest(case):
                path = self.folder / "flow.py"
                path.write_text(source(after, inputs), encoding="utf-8")
                self.assertEqual(self.static(path), expected)
                self.assertEqual(self.native(path), [] if expected is None else [expected])

    def test_limits_name_the_engine_bound(self):
        self.assertEqual((EDGES, INPUTS), (10_000, 10_000))
        self.assertEqual(local._LIMITS["route_task_inputs"], 64)


if __name__ == "__main__":
    unittest.main()
