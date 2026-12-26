"""Private installed named orchestration and passive status with wheel provenance."""

import os
from pathlib import Path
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
        fixture.check_named_operator()

    def test_wheel_installed_named_status_reads_original_partial_and_complete(self):
        fixture = construction.NamedPlanConstruction()
        fixture.setUpClass()
        fixture.check_named_operator(inspect_status=True)

    def test_wheel_installed_named_launch_redeems_only_the_exact_approved_execution(self):
        fixture = construction.NamedPlanConstruction()
        fixture.setUpClass()
        fixture.check_named_operator(public_launch=True)


@unittest.skipUnless(
    os.environ.get("RF_NAMED_STATUS_SOURCE_BIN_DIR") and os.environ.get("RF_NAMED_PLAN_PYTHON"),
    "set RF_NAMED_STATUS_SOURCE_BIN_DIR and RF_NAMED_PLAN_PYTHON",
)
class NamedSourceStatus(unittest.TestCase):
    def fixture(self):
        binaries = Path(os.environ["RF_NAMED_STATUS_SOURCE_BIN_DIR"]).resolve(strict=True)
        fixture = construction.NamedPlanConstruction()
        fixture.flow = binaries / "rflow"
        fixture.builder = binaries / "examples/trusted_builder"
        fixture.policy = binaries / "examples/execution_policy"
        return fixture, binaries / "flow-local"

    def test_source_named_status_resolves_only_the_provisioned_reference(self):
        fixture, native = self.fixture()
        fixture.check_named_operator(inspect_status=True, source_native=native)

    def test_source_named_launch_redeems_only_the_exact_approved_execution(self):
        fixture, native = self.fixture()
        fixture.check_named_operator(public_launch=True, source_native=native)
