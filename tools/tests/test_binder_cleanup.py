"""Malformed builder output must reach native rejection and observed cleanup."""

import json
import unittest

import test_trusted_builder as existing
from trusted_builder_fixture import TrustedBuilderFixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class BinderCleanup(unittest.TestCase):
    setUpClass = classmethod(TrustedBuilderFixture.setUpClass.__func__)
    setUp = TrustedBuilderFixture.setUp
    builder_source = TrustedBuilderFixture.builder_source
    argv = TrustedBuilderFixture.argv
    call = TrustedBuilderFixture.call
    assert_stopped_launch = existing.TrustedBuilder.assert_stopped_launch

    def test_independent_primitive_and_late_batch_rejections_observe_native_cleanup(self):
        cases = ["None", "1", "{'tasks': [1]}"]
        cases += [f"dict(valid, tasks=[valid['tasks'][0], dict(valid['tasks'][0], {field}=1)])"
                  for field in ("implementation", "bindings", "dependency_contract", "effect_contract")]
        for expression in cases:
            with self.subTest(expression=expression):
                self.setUp()
                self.source.write_text(self.builder_source().replace("def build_definition(c):", "def valid_definition(c):")
                                       + "\ndef build_definition(c):\n    valid = valid_definition(c)\n    return " + expression + "\n")
                result = self.call()
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("panicked", result.stderr)
                self.assertFalse(self.task_marker.exists())
                with database(self.workspace / "metadata.sqlite") as connection:
                    launches = [json.loads(row[0]) for row in connection.execute("SELECT body FROM launches")]
                    self.assertEqual(len(launches), 1)
                    # Failed construction has no committed terminal receipt.
                    # Prove actual worker death independently rather than
                    # inventing durable quiescence from the outer error.
                    self.assertEqual(launches[0]["state"], "PERMITTED")
                    self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)
                    constructions = [json.loads(row[0]) for row in connection.execute("SELECT body FROM constructions")]
                    self.assertEqual(len(constructions), 1)
                    self.assertEqual(constructions[0]["state"], "INTENDED")
                self.assert_stopped_launch(self.workspace)


if __name__ == "__main__":
    unittest.main()
