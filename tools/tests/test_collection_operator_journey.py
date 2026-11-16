"""Small actual-worker diagnostic, not general operator qualification or approval."""

from collections import Counter
import json
import os
import unittest

from test_declared_expansion import DeclaredExpansion
from store_fixtures import database


class SmallOperatorDiagnostic(DeclaredExpansion):
    @classmethod
    def setUpClass(cls):
        if "COLLECTION_PREPARED_BINARIES" not in os.environ:
            raise RuntimeError("This diagnostic requires COLLECTION_PREPARED_BINARIES")
        super().setUpClass()

    def construct_declared(self, rows=None, fail=False, source_only=False, transform=None):
        # construct_two_families supplies its existing transform. Apply it first,
        # without changing either producer, either row stream, or either worker.
        if transform is None:
            raise AssertionError("Expected construct_two_families source transform")

        def add_fixed_consumer(source):
            source = transform(source)
            declaration = "with DAG('declared') as workflow:"
            first_collector = "    gather(template.collect())"
            second_collector = "    gather(second_template.collect())"
            for fragment in (declaration, first_collector, second_collector):
                if source.count(fragment) != 1:
                    raise AssertionError("Fixture source changed: " + fragment)
            consumer = """@task
def consume(left, right):
    mark('consume')
    assert left == ['one', 'two'] and right == ['one', 'two']
    return left + right
"""
            source = source.replace(declaration, consumer + declaration)
            source = source.replace(
                first_collector, "    left = gather(template.collect())"
            )
            return source.replace(
                second_collector,
                "    right = gather(second_template.collect())\n"
                "    consume(left, right)",
            )

        super().construct_declared(
            rows=rows,
            fail=fail,
            source_only=source_only,
            transform=add_fixed_consumer,
        )

    def test_two_original_families_collect_then_fixed_data_consumes_both(self):
        self.construct_two_families(fail_second=False, duplicate_second=False)
        # The ordinary prepared fixture already removes this file.
        self.assertFalse(self.source.exists())
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "SUCCEEDED")
        self.assertEqual(outcome["required_outputs"], "COMPLETE")
        self.assertEqual(outcome["blocked_tasks"], [])
        self.assertEqual(outcome.get("canceled_tasks", {}), {})
        tasks = outcome["tasks"]
        for name in ("rows", "zz_rows", "gather", "gather_2", "consume"):
            self.assertEqual(tasks[name]["execution"], "SUCCEEDED", name)
        for name in ("work", "zz_work"):
            self.assertEqual(len(tasks[name]["children"]), 2, name)
        pair = {
            "tag": "list",
            "items": [{"tag": "text", "value": value} for value in ("one", "two")],
        }
        for name in ("gather", "gather_2"):
            self.assertEqual(
                tasks[name]["outputs"]["result"]["result"]["payload"]["value"],
                pair,
            )
        self.assertEqual(
            tasks["consume"]["outputs"]["result"]["result"]["payload"]["value"],
            {"tag": "list", "items": pair["items"] + pair["items"]},
        )

        marker = self.task_marker.read_text()
        phases = marker.splitlines()
        self.assertEqual(
            Counter(phases),
            Counter({
                "rows": 1,
                "zz_rows": 1,
                "work:one": 1,
                "work:two": 1,
                "zz_work:one": 1,
                "zz_work:two": 1,
                "gather": 2,
                "consume": 1,
            }),
        )
        self.assertEqual(Counter(phases[:2]), Counter({"rows": 1, "zz_rows": 1}))
        self.assertEqual(phases[-1], "consume")
        for prefix in ("work:", "zz_work:"):
            self.assertLess(phases.index(prefix + "one"), phases.index(prefix + "two"))
        family_ends = [phases.index("work:two"), phases.index("zz_work:two")]
        collectors = [index for index, phase in enumerate(phases) if phase == "gather"]
        self.assertGreater(collectors[0], min(family_ends))
        self.assertGreater(collectors[-1], max(family_ends))

        with database(self.workspace / "metadata.sqlite") as connection:
            for kind, count in (
                ("KEYED_DISCOVERY_PUBLISHED", 2),
                ("WORKFLOW_KEYED_EXPANSION_SEALED", 1),
                ("WORKFLOW_EXPANSION_CHILD_ALLOCATED", 4),
            ):
                self.assertEqual(
                    connection.execute(
                        "SELECT count(*) FROM facts WHERE kind=?", (kind,)
                    ).fetchone()[0],
                    count,
                    kind,
                )
            completions = connection.execute(
                "SELECT * FROM task_completions ORDER BY rowid"
            ).fetchall()
        self.assertEqual(len(completions), 9)

        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        replay = self.run_workflow(interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM task_completions ORDER BY rowid"
                ).fetchall(),
                completions,
            )
        self.assertFalse(self.source.exists())
        self.assertEqual(self.task_marker.read_text(), marker)
        self.passed = True


def load_tests(loader, tests, pattern):
    # Do not discover inherited DeclaredExpansion or FileWorkflow test cases.
    return unittest.TestSuite([
        SmallOperatorDiagnostic(
            "test_two_original_families_collect_then_fixed_data_consumes_both"
        )
    ])


if __name__ == "__main__":
    unittest.main()
