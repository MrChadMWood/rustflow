"""`generate:` in the project file (PC-09).

Parsing (the native YAML reader, then the SDK): every `generate` setting
this build stores is applied, so none carries a not-applied warning; a key
the beta does not support is refused with ``GENERATION_UNSUPPORTED`` at
the deployment and in an override; an override may only reduce, also for
``lineage.events``. Every case uses a built ``flow-local``
(``RUSTFLOW_LOCAL_ENGINE`` or the current debug build). The installed
journey on both backends is ``tests/installed/generation_settings.py``.
"""

import unittest

from rflow import _project
from local_plan_check import use_engine
from test_project_schedules import _project_dir


class Parsing(unittest.TestCase):
    def setUp(self):
        use_engine(self)

    def load(self, body):
        return _project.load(_project_dir(self, body, flows=("orders", "payroll")))

    def refused(self, body, *words):
        with self.assertRaises(_project.ProjectError) as caught:
            self.load(body)
        for word in words:
            self.assertIn(word, str(caught.exception))
        return str(caught.exception)

    def test_every_override_is_stored_with_the_flow_and_none_is_warned(self):
        document = self.load(
            "generate:\n  source-in-exports: true\n  overrides:\n    payroll:\n"
            "      failure-text: {export: class}\n      source-in-exports: false\n"
            "      history: {export: false}\n      lineage: {emit: false, events: [job]}\n"
            "      catalog: {export: false}\n")
        self.assertEqual(document["warnings"], [])
        self.assertIs(document["settings"]["generate"]["source-in-exports"]["value"], True)
        flows = {flow["name"]: flow for flow in document["flows"]}
        generate = flows["payroll"]["generate"]
        self.assertEqual(
            (generate["failure-text"]["export"]["value"], generate["source-in-exports"]["value"],
             generate["history"]["export"]["value"], generate["lineage"]["emit"]["value"],
             generate["lineage"]["events"]["value"], generate["catalog"]["export"]["value"]),
            ("class", False, False, False, ["job"], False))
        self.assertNotIn("generate", flows["orders"])
        self.assertNotIn("contracts", document["settings"]["generate"]["catalog"])
        self.assertNotIn("include-maintenance", document["settings"]["generate"]["lineage"])

    def test_unsupported_keys_are_refused_wherever_they_are_set(self):
        for body, path in (
            ("generate:\n  catalog: {contracts: true}\n", "generate.catalog.contracts"),
            ("generate:\n  lineage:\n    include-maintenance: false\n",
             "generate.lineage.include-maintenance"),
            ("generate:\n  overrides:\n    payroll: {catalog: {contracts: false}}\n",
             "generate.overrides.payroll.catalog.contracts"),
            ("generate:\n  overrides:\n    payroll:\n      lineage: {include-maintenance: false}\n",
             "generate.overrides.payroll.lineage.include-maintenance"),
        ):
            with self.subTest(path=path):
                message = self.refused(body, "GENERATION_UNSUPPORTED: ", path)
                self.assertRegex(message, r"^rflow_project\.yml:\d+: GENERATION_UNSUPPORTED: ")

    def test_an_override_may_only_narrow_the_lineage_event_families(self):
        self.refused("generate:\n  lineage: {events: [run]}\n  overrides:\n"
                     "    payroll: {lineage: {events: [run, job]}}\n",
                     "generate.overrides.payroll.lineage.events may only reduce")
        document = self.load("generate:\n  lineage: {events: [run, job]}\n  overrides:\n"
                             "    payroll: {lineage: {events: [run]}}\n")
        flows = {flow["name"]: flow for flow in document["flows"]}
        self.assertEqual(flows["payroll"]["generate"]["lineage"]["events"]["value"], ["run"])


if __name__ == "__main__":
    unittest.main()
