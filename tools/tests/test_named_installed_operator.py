"""Private installed named orchestration and passive status with wheel provenance."""

import os
import unittest

import test_named_plan_construction as construction


@unittest.skipUnless(
    os.environ.get("RF_NAMED_OPERATOR_WHEEL") and os.environ.get("RF_NAMED_PLAN_PYTHON"),
    "set RF_NAMED_OPERATOR_WHEEL and RF_NAMED_PLAN_PYTHON",
)
class NamedInstalledOperator(unittest.TestCase):
    def test_wheel_installed_named_operator_carries_exact_slot_and_codec(self):
        fixture = construction.NamedPlanConstruction()
        fixture.setUpClass()
        fixture.check_wheel_installed_named_operator()

    def test_wheel_installed_named_status_reads_original_partial_and_complete(self):
        fixture = construction.NamedPlanConstruction()
        fixture.setUpClass()
        fixture.check_wheel_installed_named_operator(inspect_status=True)
