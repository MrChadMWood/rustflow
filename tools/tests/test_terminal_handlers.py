"""Actual ordinary workers under the unshipped native terminal-handler contract."""

import copy
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import test_collection_data as collection
import test_python_file_workflow as files
import trusted_builder_fixture
from historical_inputs import historical_executable, provisioned_path
from store_fixtures import database
from wall_clock_profile import is_wall_clock_incidental, raise_wall_clock_limits, wall_clock_incidental


# No case here is about elapsed time: each proves handler eligibility, reports
# and fencing. Under host load the candidate's 1024 ms reader lifetime and
# 3 s task deadline were spent before those oracles were reached (a false
# ARTIFACT_DEADLINE or TASK_DEADLINE), so every case binds the raised
# wall-clock lifetimes of wall_clock_profile.py. Subclasses inherit the mark.
@wall_clock_incidental
class TerminalHandlers(files.FileWorkflow):
    setUpClass = classmethod(collection.CollectionData.setUpClass.__func__)

    @classmethod
    def tearDownClass(cls):
        # Emit the actual selected envelope after individual test status lines,
        # before unittest's summary. Preserve inherited optional evidence output.
        for observation in cls.observations:
            if observation.get("scope") == "TEST_OWNED_PARALLEL_2_WORKER_2_CPU_NOT_DEFAULT_CAPACITY_QUALIFICATION":
                print(json.dumps(observation, sort_keys=True), flush=True)
        super().tearDownClass()

    def setUp(self):
        if self._testMethodName in {
            "test_one_failed_real_live_sibling_report_commits_before_slow_exit",
            "test_one_success_real_success_reports_before_live_sibling_exit",
            "test_one_done_real_success_reports_before_live_sibling_exit",
            "test_one_done_real_failure_reports_before_live_sibling_exit",
            "test_one_success_real_failure_waits_for_sibling_success",
        }:
            # Same explicit test-owned reidentification as
            # ParallelWorkflow.select_profile; never edit a checked-in profile.
            from test_environment_store import content_id

            original_path = files.fixtures.PROFILE
            original_bytes = original_path.read_bytes()
            original = json.loads(original_bytes)
            selected = copy.deepcopy(original)
            del selected["profile_id"]
            selected["limits"]["worker_count"] = "2"
            selected["limits"]["cpu_units"] = "2"
            selected["profile_id"] = content_id("profile", selected)
            expected_limits = dict(original["limits"], worker_count="2", cpu_units="2")
            self.assertEqual(selected["limits"], expected_limits)
            expected_profile = copy.deepcopy(original)
            expected_profile["limits"] = expected_limits
            expected_profile["profile_id"] = selected["profile_id"]
            self.assertEqual(selected, expected_profile)
            if is_wall_clock_incidental(self):
                # Only the wall-clock lifetimes are raised (wall_clock_profile.py);
                # the in-task gates and handshakes derive from them.
                selected = raise_wall_clock_limits(selected)
            temporary = tempfile.TemporaryDirectory(prefix="one-failed-parallel-profile-", dir=files.ROOT / "target")
            self.addCleanup(temporary.cleanup)
            profile_path = Path(temporary.name) / "parallel-2-2.json"
            profile_path.write_text(json.dumps(selected))
            # Both globals are consumed by inherited initialization/construction.
            # Install before workspace init, and restore after all test cleanup.
            for module in (files.fixtures, trusted_builder_fixture):
                replacement = patch.object(module, "PROFILE", profile_path)
                replacement.start()
                self.addCleanup(replacement.stop)
            self.addCleanup(lambda: self.assertEqual(original_path.read_bytes(), original_bytes))
            self.parallel_profile_observation = dict(
                scope="TEST_OWNED_PARALLEL_2_WORKER_2_CPU_NOT_DEFAULT_CAPACITY_QUALIFICATION",
                base_profile_id=original["profile_id"], selected_profile_id=selected["profile_id"],
                base_profile_sha256=hashlib.sha256(original_bytes).hexdigest(),
                selected_profile_sha256=hashlib.sha256(profile_path.read_bytes()).hexdigest(),
                selected_profile=selected,
                limits_delta={name: {"before": original["limits"][name], "after": "2"}
                              for name in ("worker_count", "cpu_units")},
            )
        super().setUp()
        self.passed = False
        if hasattr(self, "parallel_profile_observation"):
            # Keep the selected bytes alongside failed task/source evidence.
            (self.root / "selected-parallel-profile.json").write_bytes(files.fixtures.PROFILE.read_bytes())
            self.observations.append(dict(case=self.id(), **self.parallel_profile_observation))

        def preserve_failed():
            if not self.passed:
                destination = (
                    files.ROOT / "target" / ("handler-failed-" + self.root.name)
                )
                shutil.copytree(self.root, destination)
                print("handler_failed_evidence=" + str(destination), file=sys.stderr)

        self.addCleanup(preserve_failed)

    def enable_handlers(self, min_one_success=False, one_failed=False, early_completion=False):
        # A test-owned matched successor, not migration or shipped activation.
        path = self.workspace / "format.json"
        header = json.loads(path.read_bytes()[5:])
        header["record_contracts"]["required_contracts"][
            "workflow-terminal-handlers"
        ] = 1
        if min_one_success:
            header["record_contracts"]["required_contracts"][
                "workflow-all-done-min-one-success"
            ] = 1
        if one_failed:
            header["record_contracts"]["required_contracts"]["workflow-one-failed"] = 1
        if early_completion:
            header["record_contracts"]["required_contracts"]["workflow-early-completion-joins"] = 1
        self.write_handler_header(header)

    def write_handler_header(self, header):
        path = self.workspace / "format.json"

        def encode(value):
            return json.dumps(
                value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ).encode()

        digest = (
            "sha256:" + hashlib.sha256(encode(header["record_contracts"])).hexdigest()
        )
        header["record_contracts_digest"] = digest
        with database(self.workspace / "metadata.sqlite") as connection:
            genesis = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE sequence=1"
                ).fetchone()[0]
            )
            genesis["record_contracts"] = header["record_contracts"]
            genesis["record_contracts_digest"] = digest
            body = encode(genesis)
            connection.execute(
                "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1",
                (body, "sha256:" + hashlib.sha256(body).hexdigest()),
            )
        path.write_bytes(b"lf/2\n" + encode(header))

    def construct_handlers(self, failed=True, capability=True, data_handler=False):
        source = """from pathlib import Path
from rflow import DAG, task
def mark(text):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(text+'\\n')
@task
def produce():
    mark('produce')
    PRODUCER_OUTCOME
@task(trigger_rule='all_failed')
def failure_handler(HANDLER_ARGUMENT):
    mark('failure_handler')
    return 17
@task(trigger_rule='all_done')
def completion_handler():
    mark('completion_handler')
    return 23
@task
def downstream(value):
    mark('downstream')
    assert value == 17
    return value + 1
with DAG('terminal_handlers') as workflow:
    producer = produce()
    failed = failure_handler(HANDLER_BINDING)
    done = completion_handler()
    producer >> [failed, done]
    downstream(failed)
""".replace(
            "PRODUCER_OUTCOME",
            "raise ValueError('deliberate production failure')"
            if failed
            else "return 7",
        )
        source = source.replace(
            "HANDLER_ARGUMENT", "value" if data_handler else ""
        ).replace("HANDLER_BINDING", "producer" if data_handler else "")
        self.construct(source=source)
        if capability:
            self.enable_handlers()

    def test_failed_producer_runs_both_handlers_without_changing_failed_workflow(self):
        self.construct_handlers()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertEqual(outcome["tasks"]["produce"]["execution"], "FAILED")
        for path in ("failure_handler", "completion_handler", "downstream"):
            self.assertEqual(outcome["tasks"][path]["execution"], "SUCCEEDED")
        self.assertEqual(
            outcome["tasks"]["downstream"]["outputs"]["result"]["result"]["payload"][
                "value"
            ],
            {"tag": "int", "decimal": "18"},
        )
        before = self.task_marker.read_text()
        self.assertEqual(
            sorted(before.splitlines()),
            ["completion_handler", "downstream", "failure_handler", "produce"],
        )
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        replay = self.run_workflow()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        self.assertEqual(self.task_marker.read_text(), before)
        self.passed = True

    def test_success_runs_completion_handler_but_does_not_invent_failed_or_skipped_receipts(
        self,
    ):
        self.construct_handlers(failed=False)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(set(outcome["tasks"]), {"produce", "completion_handler"})
        self.assertEqual(outcome["tasks"]["produce"]["execution"], "SUCCEEDED")
        self.assertEqual(
            outcome["tasks"]["completion_handler"]["execution"], "SUCCEEDED"
        )
        self.assertEqual(
            sorted(self.task_marker.read_text().splitlines()),
            ["completion_handler", "produce"],
        )
        self.passed = True

    def test_control_rule_cannot_supply_failed_producer_required_data(self):
        self.construct_handlers(data_handler=True)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertEqual(set(outcome["tasks"]), {"produce", "completion_handler"})
        self.assertEqual(
            sorted(self.task_marker.read_text().splitlines()),
            ["completion_handler", "produce"],
        )
        self.passed = True

    def test_missing_execution_contract_refuses_before_any_worker(self):
        self.construct_handlers(capability=False)
        process, observed = self.paused("before-workflow-prepare")
        self.assertEqual(observed["state"], "BEFORE_WORKFLOW_PREPARE")
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate("release\n")
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.passed = True

    def check_root_refusal(self, data_only, rule="all_failed"):
        self.authoring_source(
            """from pathlib import Path
from rflow import DAG, task
@task
def alpha():
    Path(TASK_MARKER).write_text('must not launch')
    return 7
@task(trigger_rule='all_failed')
def zeta(ARGUMENT):
    Path(TASK_MARKER).write_text('invalid handler must not launch')
    return 11
with DAG('invalid_late_root') as workflow:
    parent = alpha()
    zeta(BINDING)
""".replace("ARGUMENT", "value" if data_only else "").replace(
                "BINDING", "parent" if data_only else ""
            ).replace(
                "trigger_rule='all_failed'", "trigger_rule=" + repr(rule)
            )
        )
        result = self.call()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("INVALID_ROOT_CONTROL_RULE", result.stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
        self.passed = True

    def test_late_invalid_handler_root_refuses_before_ready_neighbor_launch(self):
        self.check_root_refusal(False)

    def test_data_only_parent_does_not_make_failure_handler_a_valid_control_root(self):
        self.check_root_refusal(True)

    def cancel_task(self, path):
        payload = json.loads(self.workflow_input.read_text())
        payload["task_path"] = path
        self.workflow_input.write_text(json.dumps(payload))
        result = self.run_workflow("cancel-unstarted-continue")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED'"
                ).fetchone()[0],
                1,
            )
            for (body,) in connection.execute("SELECT body FROM runtime_admissions"):
                self.assertNotEqual(json.loads(body)["binding"]["task_path"], path)
        return json.loads(result.stdout)

    def test_authenticated_unstarted_cancel_enables_only_completion_handler(self):
        self.construct_handlers()
        outcome = self.cancel_task("produce")
        self.assertEqual(set(outcome["tasks"]), {"completion_handler"})
        self.assertEqual(
            outcome["tasks"]["completion_handler"]["execution"], "SUCCEEDED"
        )
        self.assertEqual(self.task_marker.read_text(), "completion_handler\n")
        self.passed = True

    def test_canceled_handler_command_slot_remains_fenced_despite_eligible_rule(self):
        self.construct_handlers()
        outcome = self.cancel_task("failure_handler")
        self.assertEqual(outcome["execution"], "FAILED")
        self.assertEqual(set(outcome["tasks"]), {"produce", "completion_handler"})
        self.assertEqual(
            sorted(self.task_marker.read_text().splitlines()),
            ["completion_handler", "produce"],
        )
        self.passed = True

    def test_matched_pre_handler_reader_refuses_without_catalog_mutation(self):
        self.construct_handlers()
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        predecessor = provisioned_path("RUSTFLOW_DX009_PRE_HANDLER_READER", directory=True)
        receipt = json.loads((predecessor / "receipt.json").read_text())
        self.assertEqual(
            receipt["product_sha256"],
            "d305dd93ff1c183e96cf95aa93d045d3d73cea2ea895ef140a4f8a5b4bf743c3",
        )
        self.assertEqual(receipt["binaries"]["flow"],
                         "95ba4be6a01ad0fe452acead7b75f7a2e265b85565f328212ecf0bc114b36a18")
        binary = historical_executable(predecessor / "flow", receipt["binaries"]["flow"])
        marker = self.task_marker.read_text()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        refused = subprocess.run(
            [
                str(binary),
                "inspect",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(files.fixtures.PROFILE),
                "--candidate-profile",
                "--json",
            ],
            env={"PATH": "/nonexistent", "HOME": str(self.root)},
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual(self.task_marker.read_text(), marker)
        self.passed = True

    def check_yaml_rule_parity(self, rule):
        sdk = str(files.ROOT / "python")
        sys.path.insert(0, sdk)
        self.addCleanup(lambda: sys.path.remove(sdk))
        import test_handler_authoring as authoring

        source = self.root / "handlers.yaml"
        source.write_text("""schema_version: 1
dag_id: handler_parity
producers:
  producer:
    callable: test_handler_authoring.producer
  completion:
    callable: test_handler_authoring.completion
    trigger_rule: RULE
    after: [producer]
""".replace("RULE", rule))
        checked = subprocess.run(
            [
                str(self.flow),
                "validate-yaml",
                str(source),
                "--asset-workflow",
                "--profile",
                str(files.fixtures.PROFILE),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
        manifest = json.loads(checked.stdout)["data"]["manifest"]
        yaml_definition = authoring.definition_from_manifest(
            manifest, authoring.context()
        )
        report = copy.copy(authoring.completion)
        report.trigger_rule = rule
        with authoring.DAG("handler_parity") as graph:
            authoring.producer() >> report()
        python_definition = graph.definition(authoring.context())
        for definition in (yaml_definition, python_definition):
            definition["tasks"].sort(key=lambda task: task["path"])
        self.assertEqual(yaml_definition, python_definition)
        self.assertEqual(
            next(task for task in yaml_definition["tasks"] if task["path"] == "completion")["control_rule"],
            rule,
        )
        self.passed = True

    def test_native_yaml_and_sdk_declare_identical_terminal_handler_definitions(self):
        self.check_yaml_rule_parity("all_done")

    def test_native_yaml_and_sdk_declare_identical_min_one_success_definitions(self):
        self.check_yaml_rule_parity("all_done_min_one_success")

    def construct_success_join(
        self, left_failed=False, right_failed=True, *,
        capability=True, canceled_parent=False, required_data=False,
    ):
        source = """from pathlib import Path
from rflow import DAG, task
def mark(text):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(text+'\\n')
@task
def a_parent():
    mark('a_parent')
    LEFT_OUTCOME
@task
def z_parent():
    mark('z_parent')
    RIGHT_OUTCOME
@task(trigger_rule='all_done_min_one_success')
def m_report(ARGUMENT):
    assert sorted(Path(TASK_MARKER).read_text().splitlines()) == EXPECTED_MARKERS
    DATA_ASSERTION
    mark('m_report')
    return 17
with DAG('success_join') as workflow:
    left = a_parent()
    right = z_parent()
    report = m_report(BINDING)
    left >> report
    right >> report
"""
        source = source.replace(
            "LEFT_OUTCOME", "raise ValueError('left failed')" if left_failed else "return 7"
        ).replace(
            "RIGHT_OUTCOME", "raise ValueError('right failed')" if right_failed else "return 9"
        ).replace(
            "EXPECTED_MARKERS", repr(["a_parent"] if canceled_parent else ["a_parent", "z_parent"])
        ).replace("ARGUMENT", "value" if required_data else "").replace(
            "BINDING", "right" if required_data else ""
        ).replace("DATA_ASSERTION", "assert value == 9" if required_data else "pass")
        self.construct(source=source)
        self.enable_handlers(min_one_success=capability)
        self.assertFalse(self.source.exists())

    def check_success_join(
        self, outcome, tasks, *, canceled=(), report=False, succeeded=False,
    ):
        self.assertEqual(outcome["execution"], "SUCCEEDED" if succeeded else "FAILED")
        self.assertEqual(outcome["required_outputs"], "COMPLETE" if succeeded else "MISSING")
        self.assertEqual(set(outcome["tasks"]), set(tasks))
        self.assertEqual(set(outcome.get("canceled_tasks", {})), set(canceled))
        self.assertEqual(
            outcome["blocked_tasks"],
            [] if report or "m_report" in canceled else ["m_report"],
        )
        markers = self.task_marker.read_text().splitlines()
        self.assertEqual(sorted(markers), sorted(tasks))
        if report:
            self.assertEqual(markers[-1], "m_report")
            self.assertEqual(outcome["tasks"]["m_report"]["execution"], "SUCCEEDED")
            self.assertEqual(
                outcome["tasks"]["m_report"]["outputs"]["result"]["result"]["payload"]["value"],
                {"tag": "int", "decimal": "17"},
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            completions = connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall()
            self.assertEqual(len(completions), len(tasks))
            admissions = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM runtime_admissions")
            ]
            self.assertEqual(
                sorted(receipt["binding"]["task_path"] for receipt in admissions),
                sorted(tasks),
            )
            if report:
                admitted = next(
                    receipt for receipt in admissions
                    if receipt["binding"]["task_path"] == "m_report"
                )
                for parent in ("a_parent", "z_parent"):
                    terminal = (
                        outcome["tasks"][parent] if parent in outcome["tasks"]
                        else outcome["canceled_tasks"][parent]
                    )
                    self.assertGreater(
                        int(admitted["committed_sequence"]), int(terminal["committed_sequence"])
                    )
        inspected = self.run_workflow("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        replay = self.run_workflow(interpreter="/nonexistent")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT * FROM task_completions ORDER BY rowid").fetchall(),
                completions,
            )
        self.assertEqual(self.task_marker.read_text().splitlines(), markers)
        self.assertFalse(self.source.exists())
        self.passed = True

    def run_success_join(self):
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_min_one_success_waits_for_success_and_failure_then_reports_once(self):
        self.construct_success_join()
        outcome = self.run_success_join()
        self.assertEqual(outcome["tasks"]["a_parent"]["execution"], "SUCCEEDED")
        self.assertEqual(outcome["tasks"]["z_parent"]["execution"], "FAILED")
        self.check_success_join(outcome, ("a_parent", "z_parent", "m_report"), report=True)

    def test_min_one_success_two_successes_report_and_workflow_succeeds(self):
        self.construct_success_join(right_failed=False)
        outcome = self.run_success_join()
        for parent in ("a_parent", "z_parent"):
            self.assertEqual(outcome["tasks"][parent]["execution"], "SUCCEEDED")
        self.check_success_join(
            outcome, ("a_parent", "z_parent", "m_report"), report=True, succeeded=True
        )

    def test_min_one_success_two_failures_block_without_synthetic_report(self):
        self.construct_success_join(left_failed=True)
        outcome = self.run_success_join()
        for parent in ("a_parent", "z_parent"):
            self.assertEqual(outcome["tasks"][parent]["execution"], "FAILED")
        self.check_success_join(outcome, ("a_parent", "z_parent"))

    def test_min_one_success_success_and_authenticated_cancel_report_but_stay_failed(self):
        self.construct_success_join(canceled_parent=True)
        outcome = self.cancel_task("z_parent")
        self.assertEqual(outcome["tasks"]["a_parent"]["execution"], "SUCCEEDED")
        self.check_success_join(outcome, ("a_parent", "m_report"), canceled=("z_parent",), report=True)

    def test_min_one_success_failure_and_authenticated_cancel_block(self):
        self.construct_success_join(left_failed=True, canceled_parent=True)
        outcome = self.cancel_task("z_parent")
        self.assertEqual(outcome["tasks"]["a_parent"]["execution"], "FAILED")
        self.check_success_join(outcome, ("a_parent",), canceled=("z_parent",))

    def test_min_one_success_canceled_report_slot_remains_fenced_when_eligible(self):
        self.construct_success_join()
        outcome = self.cancel_task("m_report")
        self.assertEqual(outcome["tasks"]["a_parent"]["execution"], "SUCCEEDED")
        self.assertEqual(outcome["tasks"]["z_parent"]["execution"], "FAILED")
        self.check_success_join(outcome, ("a_parent", "z_parent"), canceled=("m_report",))

    def test_min_one_success_control_eligibility_cannot_supply_failed_required_data(self):
        self.construct_success_join(required_data=True)
        outcome = self.run_success_join()
        self.assertEqual(outcome["tasks"]["a_parent"]["execution"], "SUCCEEDED")
        self.assertEqual(outcome["tasks"]["z_parent"]["execution"], "FAILED")
        self.check_success_join(outcome, ("a_parent", "z_parent"))

    def check_success_join_capability_refusal(self, optional):
        self.construct_success_join(capability=False)
        path = self.workspace / "format.json"
        header = json.loads(path.read_bytes()[5:])
        required = header["record_contracts"]["required_contracts"]
        self.assertEqual(required["workflow-terminal-handlers"], 1)
        self.assertNotIn("workflow-all-done-min-one-success", required)
        if optional:
            header["record_contracts"]["optional_contracts"]["workflow-all-done-min-one-success"] = 1
            self.write_handler_header(header)
        process, observed = self.paused("before-workflow-prepare")
        self.assertEqual(observed["state"], "BEFORE_WORKFLOW_PREPARE")
        before_header = path.read_bytes()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate("release\n")
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)
        self.assertEqual(path.read_bytes(), before_header)
        self.passed = True

    def test_min_one_success_old_terminal_contract_alone_refuses_before_effects(self):
        self.check_success_join_capability_refusal(False)

    def test_min_one_success_optional_label_is_not_execution_authority(self):
        self.check_success_join_capability_refusal(True)

    def test_min_one_success_root_is_rejected_natively_before_workers(self):
        self.check_root_refusal(False, "all_done_min_one_success")

    def test_min_one_success_data_only_root_is_rejected_natively_before_workers(self):
        self.check_root_refusal(True, "all_done_min_one_success")

    def test_matched_asset_terminal1_reader_refuses_new_required_join_label(self):
        predecessor = provisioned_path("RUSTFLOW_DX009_PRE_MIN_ONE_SUCCESS_READER", directory=True)
        binding = json.loads((predecessor / "binding.json").read_text())
        self.assertEqual(
            binding["scope"],
            "PRESENT_CAPTURE_OF_ACTUAL_MATCHED_ASSET_TERMINAL1_PRE_RULE_READER_NOT_RETROACTIVE_AT_RUN_ATTESTATION",
        )
        self.assertTrue(binding["source_files_matched_main_at_capture"])
        self.assertEqual(
            binding["source_manifest_sha256"],
            "9024a125a83958f92171437d81ed6e16d3c6025ec5358f70278909d696b69222",
        )
        binary = predecessor / "flow"
        self.assertEqual(
            binding["binaries"]["flow"]["sha256"],
            "37a56644a347e8c1b3c0f4109facc7963875d2fc3d7b787375f0db0ea8dbb015",
        )
        for name in ("flow", "python_workflow"):
            historical_executable(predecessor / name, binding["binaries"][name]["sha256"])

        def inspect():
            return subprocess.run(
                [str(binary), "inspect", "--workspace", str(self.workspace),
                 "--profile", str(files.fixtures.PROFILE), "--candidate-profile", "--json"],
                env={"PATH": "/nonexistent", "HOME": str(self.root)},
                capture_output=True, text=True,
            )

        self.enable_handlers()
        accepted = inspect()
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        self.construct_success_join()
        before_header = (self.workspace / "format.json").read_bytes()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        refused = inspect()
        self.assertNotEqual(refused.returncode, 0, refused.stdout)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
        self.assertEqual((self.workspace / "format.json").read_bytes(), before_header)
        self.assertFalse(self.task_marker.exists())
        self.passed = True


    def construct_one_failed(self, *, live=False, both_success=False, required_data=False,
                             capability=True, report_failed=False, rule="one_failed",
                             after_wait=False):
        limits = json.loads(files.fixtures.PROFILE.read_text())["limits"]
        if live:
            # Do not turn a serial execution into an alleged early-join witness.
            self.assertEqual(self.parallel_profile_observation["scope"],
                             "TEST_OWNED_PARALLEL_2_WORKER_2_CPU_NOT_DEFAULT_CAPACITY_QUALIFICATION")
            self.assertGreaterEqual(int(limits["worker_count"]), 2,
                                    "early-worker prerequisite: original profile needs two slots")
            self.assertGreaterEqual(int(limits["cpu_units"]), 2,
                                    "early-worker prerequisite: original profile needs two CPU units")
        source = """from pathlib import Path
import time
from rflow import DAG, task
gate_root = Path(TASK_MARKER).parent
deadline = time.monotonic() + GATE_SECONDS
def gate(name):
    return gate_root / name
def wait(name):
    while not gate(name).exists():
        if time.monotonic() >= deadline:
            raise AssertionError('bounded local gate not released: ' + name)
        time.sleep(0.005)
def mark(name):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(name + '\\n')
@task(resources={'cpu_units': 1, 'memory_bytes': TASK_MEMORY, 'log_bytes': TASK_LOGS})
def a_failfast():
    mark('a_failfast')
    FAIL_HANDSHAKE
    FAIL_OUTCOME
@task(resources={'cpu_units': 1, 'memory_bytes': TASK_MEMORY, 'log_bytes': TASK_LOGS})
def z_slow():
    mark('z_slow')
    SLOW_HANDSHAKE
    return 9
@task(trigger_rule='one_failed', resources={'cpu_units': 1, 'memory_bytes': TASK_MEMORY, 'log_bytes': TASK_LOGS})
def m_report(ARGUMENT):
    REPORT_HANDSHAKE
    mark('m_report')
    REPORT_RELEASE
    REPORT_OUTCOME
with DAG('one_failed_workers') as workflow:
    failed = a_failfast()
    slow = z_slow()
    report = m_report(BINDING)
    failed >> report
    slow >> report
"""
        source = source.replace("GATE_SECONDS", repr(int(limits["task_deadline_ms"]) / 1000 * 0.8))
        source = source.replace("TASK_MEMORY", str(int(limits["memory_reservation_bytes"]) // 2))
        source = source.replace("TASK_LOGS", str(int(limits["log_spool_bytes"]) // 2))
        source = source.replace("FAIL_HANDSHAKE", "wait('slow-started'); gate('fail-ready').write_text('ready'); wait('allow-failure')" if live else "pass")
        source = source.replace("FAIL_OUTCOME", "return 7" if both_success else "raise ValueError('ordinary native production failure')")
        source = source.replace("SLOW_HANDSHAKE", "gate('slow-started').write_text('ready'); wait('report-release'); wait('allow-slow-finish'); gate('slow-finished').write_text('finished')" if live else "pass")
        source = source.replace("REPORT_HANDSHAKE", "assert gate('slow-started').exists() and not gate('slow-finished').exists()" if live else "pass")
        source = source.replace("REPORT_RELEASE", "gate('report-release').write_text('release')" if live else "pass")
        source = source.replace("REPORT_OUTCOME", "raise ValueError('ordinary report failure')" if report_failed else "return 17")
        source = source.replace("ARGUMENT", "value" if required_data else "").replace("BINDING", "failed" if required_data else "")
        source = source.replace("trigger_rule='one_failed'", "trigger_rule=" + repr(rule))
        if after_wait:
            self.assertTrue(live)
            self.assertEqual(rule, "one_success")
            self.assertFalse(both_success)
            # The harness, NOT an ineligible report, releases the slow worker.
            source = source.replace("wait('report-release'); wait('allow-slow-finish')", "wait('allow-slow-finish')")
            source = source.replace(
                "assert gate('slow-started').exists() and not gate('slow-finished').exists()",
                "assert gate('slow-started').exists() and gate('slow-finished').exists()",
            )
        self.construct(source=source)
        self.enable_handlers(one_failed=capability and rule == "one_failed",
                             early_completion=capability and rule in ("one_success", "one_done"))
        if rule in ("one_success", "one_done"):
            required = json.loads((self.workspace / "format.json").read_bytes()[5:])["record_contracts"]["required_contracts"]
            self.assertEqual(required["workflow-terminal-handlers"], 1)
            self.assertEqual(required.get("workflow-early-completion-joins"), 1 if capability else None)
            self.assertNotIn("workflow-one-failed", required)
            self.assertNotIn("workflow-all-done-min-one-success", required)
        self.assertFalse(self.source.exists())

    def check_one_failed(self, outcome, *, report, both_success=False, canceled=(), report_failed=False,
                         workflow_succeeded=False):
        expected = {"a_failfast", "z_slow"} | ({"m_report"} if report else set())
        self.assertEqual(outcome["execution"], "SUCCEEDED" if workflow_succeeded else "FAILED")
        self.assertEqual(outcome["required_outputs"], "COMPLETE" if workflow_succeeded else "MISSING")
        self.assertEqual(set(outcome["tasks"]), expected)
        self.assertEqual(set(outcome.get("canceled_tasks", {})), set(canceled))
        self.assertEqual(outcome["blocked_tasks"], [] if report or canceled else ["m_report"])
        self.assertEqual(outcome["tasks"]["a_failfast"]["execution"], "SUCCEEDED" if both_success else "FAILED")
        self.assertEqual(outcome["tasks"]["z_slow"]["execution"], "SUCCEEDED")
        if report:
            self.assertEqual(outcome["tasks"]["m_report"]["execution"], "FAILED" if report_failed else "SUCCEEDED")
            if not report_failed:
                self.assertEqual(outcome["tasks"]["m_report"]["outputs"]["result"]["result"]["payload"]["value"], {"tag": "int", "decimal": "17"})
        for task in outcome["tasks"].values():
            self.assertTrue(task["resources_released"])
            self.assertEqual(task["shutdown"], "QUIESCENT")
        markers = self.task_marker.read_text()
        self.assertEqual(sorted(markers.splitlines()), sorted(expected))
        with database(self.workspace / "metadata.sqlite") as connection:
            completions = connection.execute("SELECT body FROM task_completions ORDER BY committed_sequence").fetchall()
            self.assertEqual(len(completions), len(expected))
            admissions = [json.loads(row[0]) for row in connection.execute("SELECT body FROM runtime_admissions")]
            self.assertEqual(sorted(row["binding"]["task_path"] for row in admissions), sorted(expected))
            self.assertEqual(connection.execute("SELECT count(*) FROM launches WHERE state!='QUIESCENT'").fetchone()[0], 0)
        for mode in ("inspect", "run"):
            replay = self.run_workflow(mode, interpreter="/nonexistent")
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout), outcome)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(connection.execute("SELECT body FROM task_completions ORDER BY committed_sequence").fetchall(), completions)
        self.assertFalse(self.source.exists())
        self.assertEqual(self.task_marker.read_text(), markers)
        self.passed = True

    # Join order across live sibling workers, not elapsed time, is the oracle:
    # its handshakes hold tasks open, so the run binds raised wall-clock lifetimes.
    @wall_clock_incidental
    def test_one_failed_real_live_sibling_report_commits_before_slow_exit(self):
        self.check_live_join("one_failed")

    def check_live_join(self, rule, *, both_success=False, after_wait=False):
        self.construct_one_failed(live=True, rule=rule, both_success=both_success,
                                  after_wait=after_wait)
        process = subprocess.Popen(
            [str(self.workflow_driver), "run", str(self.workspace), str(files.fixtures.PROFILE), str(self.workflow_input)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        def cleanup():
            # External fixture release, not native cancellation or fake receipts.
            for name in ("allow-failure", "report-release", "allow-slow-finish"):
                (self.root / name).touch()
            if process.poll() is None:
                try:
                    process.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()
        self.addCleanup(cleanup)
        seconds = int(json.loads(files.fixtures.PROFILE.read_text())["limits"]["task_deadline_ms"]) / 1000
        deadline = time.monotonic() + seconds * 0.9
        def until(predicate, boundary):
            while not predicate():
                self.assertIsNone(process.poll(), "driver exited before " + boundary)
                self.assertLess(time.monotonic(), deadline, "bounded handshake: " + boundary)
                time.sleep(0.005)
        def receipts():
            with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as connection:
                return [json.loads(row[0]) for row in connection.execute("SELECT body FROM task_completions")]
        until(lambda: (self.root / "fail-ready").exists(), "both workers ready")
        # W without a native parent outcome is not itself permission to report.
        self.assertTrue((self.root / "slow-started").exists())
        self.assertEqual(receipts(), [])
        self.assertNotIn("m_report", self.task_marker.read_text().splitlines())
        self.assertFalse((self.root / "report-release").exists())
        (self.root / "allow-failure").write_text("release ordinary parent outcome")
        if after_wait:
            until(lambda: len(receipts()) == 1, "failed parent committed without success")
            self.assertIsNone(process.poll())
            self.assertFalse((self.root / "slow-finished").exists())
            self.assertFalse((self.root / "report-release").exists())
            self.assertNotIn("m_report", self.task_marker.read_text().splitlines())
            with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as connection:
                admissions = [json.loads(row[0]) for row in connection.execute("SELECT body FROM runtime_admissions")]
                self.assertEqual(sorted(row["binding"]["task_path"] for row in admissions), ["a_failfast", "z_slow"])
                self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_COMPLETED'").fetchone()[0], 0)
            (self.root / "allow-slow-finish").write_text("harness independently releases W for success")
            stdout, stderr = process.communicate()
            self.observations.append(dict(case=self.id(), mode="real-failed-parent-waits-for-sibling-success",
                                          exit_code=process.returncode, stdout=stdout, stderr=stderr))
            self.assertEqual(process.returncode, 0, stdout + stderr)
            outcome = json.loads(stdout)
            tasks = outcome["tasks"]
            self.assertTrue((self.root / "slow-finished").exists())
            self.assertLess(int(tasks["a_failfast"]["committed_sequence"]), int(tasks["z_slow"]["committed_sequence"]))
            self.assertLess(int(tasks["z_slow"]["committed_sequence"]), int(tasks["m_report"]["admission_sequence"]))
            self.check_one_failed(outcome, report=True)
            return
        until(lambda: (self.root / "report-release").exists(), "report while sibling live")
        until(lambda: len(receipts()) == 2, "parent and report committed")
        self.assertIsNone(process.poll())
        self.assertFalse((self.root / "slow-finished").exists())
        with database(f"file:{self.workspace}/metadata.sqlite?mode=ro", uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM launches WHERE state!='QUIESCENT'").fetchone()[0], 1)
            slow = next(json.loads(row[0]) for row in connection.execute("SELECT body FROM runtime_admissions")
                        if json.loads(row[0])["binding"]["task_path"] == "z_slow")
            self.assertEqual(connection.execute("SELECT state FROM runtime_admissions WHERE command_id=?", (slow["command_id"],)).fetchone()[0], "ADMITTED")
            self.assertNotEqual(connection.execute("SELECT state FROM launches WHERE launch_id=?", (slow["launch_intent_id"],)).fetchone()[0], "QUIESCENT")
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_COMPLETED'").fetchone()[0], 0)
        # Hold W until report publication has actually occurred, avoiding a race
        # between release-file observation and report completion publication.
        (self.root / "allow-slow-finish").write_text("driver observed report commit")
        stdout, stderr = process.communicate()
        self.observations.append(dict(case=self.id(), mode="real-live-sibling",
                                      exit_code=process.returncode, stdout=stdout, stderr=stderr))
        self.assertEqual(process.returncode, 0, stdout + stderr)
        outcome = json.loads(stdout)
        tasks = outcome["tasks"]
        self.assertLess(int(tasks["a_failfast"]["committed_sequence"]), int(tasks["m_report"]["admission_sequence"]))
        self.assertLess(int(tasks["a_failfast"]["committed_sequence"]), int(tasks["m_report"]["committed_sequence"]))
        self.assertLess(int(tasks["m_report"]["committed_sequence"]), int(tasks["z_slow"]["committed_sequence"]))
        self.assertTrue((self.root / "slow-finished").exists())
        self.check_one_failed(outcome, report=True, both_success=both_success,
                              workflow_succeeded=both_success)

    def test_one_failed_all_successes_block_without_inventing_failed_or_skipped_report(self):
        self.construct_one_failed(both_success=True)
        self.check_one_failed(self.run_success_join(), report=False, both_success=True)

    def test_one_failed_failed_required_result_remains_an_independent_data_barrier(self):
        # No live gate: an ineligible report cannot strand a sibling awaiting it.
        self.construct_one_failed(required_data=True)
        self.check_one_failed(self.run_success_join(), report=False)

    def test_one_failed_canceled_report_slot_cannot_admit_when_parent_failed(self):
        self.construct_one_failed()
        self.check_one_failed(self.cancel_task("m_report"), report=False, canceled=("m_report",))

    def test_one_failed_report_failure_does_not_cancel_independent_sibling_or_mask_parent(self):
        # Deliberately ungated: a failed report cannot strand a live wait fixture.
        self.construct_one_failed(report_failed=True)
        self.check_one_failed(self.run_success_join(), report=True, report_failed=True)

    def test_one_failed_old_terminal_only_and_optional_label_refuse_before_effects(self):
        self.construct_one_failed(capability=False)
        path = self.workspace / "format.json"
        for optional in (False, True):
            with self.subTest(optional=optional):
                header = json.loads(path.read_bytes()[5:])
                self.assertEqual(header["record_contracts"]["required_contracts"]["workflow-terminal-handlers"], 1)
                self.assertNotIn("workflow-one-failed", header["record_contracts"]["required_contracts"])
                if optional:
                    header["record_contracts"]["optional_contracts"]["workflow-one-failed"] = 1
                    self.write_handler_header(header)
                process, observed = self.paused("before-workflow-prepare")
                self.assertEqual(observed["state"], "BEFORE_WORKFLOW_PREPARE")
                before_header = path.read_bytes()
                with database(self.workspace / "metadata.sqlite") as connection:
                    before = self.catalog_image(connection)
                stdout, stderr = process.communicate("release\n")
                self.assertNotEqual(process.returncode, 0, stdout)
                self.assertIn("UNSUPPORTED_STORE_CONTRACT", stderr)
                self.assertFalse(self.task_marker.exists())
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(self.catalog_image(connection), before)
                    self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)
                self.assertEqual(path.read_bytes(), before_header)
        self.passed = True

    def test_one_failed_root_and_data_only_parent_refuse_at_native_compiler(self):
        self.check_root_refusal(False, "one_failed")

    def test_one_failed_data_only_parent_refuses_in_fresh_native_compilation(self):
        self.check_root_refusal(True, "one_failed")

    def test_native_yaml_and_sdk_declare_identical_one_failed_definitions(self):
        self.check_yaml_rule_parity("one_failed")

    def test_actual_current_four_rule_reader_accepts_old_join_refuses_one_failed_without_mutation(self):
        predecessor = provisioned_path("RUSTFLOW_DX009_PRE_ONE_FAILED_READER", directory=True)
        binding = json.loads((predecessor / "binding.json").read_text())
        self.assertEqual(binding["scope"], "ACTUAL_MATCHED_FOUR_RULE_PRE_ONE_FAILED_READER_CURRENT_CAPTURE")
        self.assertTrue(binding["source_files_matched_main_at_capture"])
        self.assertEqual(binding["source_manifest_sha256"], "25cf1c16c34d9117d0c40bb376c07000ac71fa1fcf6eec4cb9402386cfc62d36")
        expected = {
            "flow": "8b21097f813f6107d9a374fee877fce0ffc03ae327e9c0790a1ebec894a74176",
            "python_workflow": "406cf7c52574111fa8dc47c938ee573e55653a41b1a2b12a625b82ad14755332",
        }
        for name, digest in expected.items():
            self.assertEqual(binding["binaries"][name]["sha256"], digest)
            historical_executable(predecessor / name, digest)
        def inspect():
            return subprocess.run(
                [str(predecessor / "rflow"), "inspect", "--workspace", str(self.workspace),
                 "--profile", str(files.fixtures.PROFILE), "--candidate-profile", "--json"],
                env={"PATH": "/nonexistent", "HOME": str(self.root)},
                capture_output=True, text=True,
            )
        # Prove this is the actual four-rule reader, not the older pre-join proxy.
        self.enable_handlers(min_one_success=True)
        accepted = inspect()
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        self.construct_one_failed()
        before_header = (self.workspace / "format.json").read_bytes()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        refused = inspect()
        self.assertNotEqual(refused.returncode, 0, refused.stdout)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)
        self.assertEqual((self.workspace / "format.json").read_bytes(), before_header)
        self.assertFalse(self.task_marker.exists())
        self.passed = True


    # Join order across live sibling workers, not elapsed time, is the oracle:
    # its handshakes hold tasks open, so the run binds raised wall-clock lifetimes.
    @wall_clock_incidental
    def test_one_success_real_success_reports_before_live_sibling_exit(self):
        self.check_live_join("one_success", both_success=True)

    # Join order across live sibling workers, not elapsed time, is the oracle:
    # its handshakes hold tasks open, so the run binds raised wall-clock lifetimes.
    @wall_clock_incidental
    def test_one_done_real_success_reports_before_live_sibling_exit(self):
        self.check_live_join("one_done", both_success=True)

    # Join order across live sibling workers, not elapsed time, is the oracle:
    # its handshakes hold tasks open, so the run binds raised wall-clock lifetimes.
    @wall_clock_incidental
    def test_one_done_real_failure_reports_before_live_sibling_exit(self):
        self.check_live_join("one_done")

    # Join order across live sibling workers, not elapsed time, is the oracle:
    # its handshakes hold tasks open, so the run binds raised wall-clock lifetimes.
    @wall_clock_incidental
    def test_one_success_real_failure_waits_for_sibling_success(self):
        self.check_live_join("one_success", after_wait=True)

    def test_one_success_failed_required_data_remains_an_independent_barrier(self):
        self.construct_one_failed(rule="one_success", required_data=True)
        self.check_one_failed(self.run_success_join(), report=False)

    def test_one_done_failed_required_data_remains_an_independent_barrier(self):
        self.construct_one_failed(rule="one_done", required_data=True)
        self.check_one_failed(self.run_success_join(), report=False)

    def test_one_success_canceled_eligible_report_slot_remains_fenced(self):
        self.construct_one_failed(rule="one_success")
        self.check_one_failed(self.cancel_task("m_report"), report=False, canceled=("m_report",))

    def test_one_done_canceled_eligible_report_slot_remains_fenced(self):
        self.construct_one_failed(rule="one_done")
        self.check_one_failed(self.cancel_task("m_report"), report=False, canceled=("m_report",))

    def check_early_completion_capability_refusal(self, rule, *, optional=False):
        self.construct_one_failed(rule=rule, capability=False)
        path = self.workspace / "format.json"
        header = json.loads(path.read_bytes()[5:])
        self.assertEqual(header["record_contracts"]["required_contracts"]["workflow-terminal-handlers"], 1)
        for name in ("workflow-early-completion-joins", "workflow-one-failed", "workflow-all-done-min-one-success"):
            self.assertNotIn(name, header["record_contracts"]["required_contracts"])
        if optional:
            header["record_contracts"]["optional_contracts"]["workflow-early-completion-joins"] = 1
            self.write_handler_header(header)
        process, observed = self.paused("before-workflow-prepare")
        self.assertEqual(observed["state"], "BEFORE_WORKFLOW_PREPARE")
        before_header = path.read_bytes()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        stdout, stderr = process.communicate("release\n")
        self.assertNotEqual(process.returncode, 0, stdout)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", stderr)
        self.assertFalse(self.task_marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)
        self.assertEqual(path.read_bytes(), before_header)
        self.passed = True

    def test_one_success_old_terminal_only_refuses_before_effects(self):
        self.check_early_completion_capability_refusal("one_success")

    def test_one_done_old_terminal_only_refuses_before_effects(self):
        self.check_early_completion_capability_refusal("one_done")

    def test_one_success_optional_label_refuses_before_effects(self):
        self.check_early_completion_capability_refusal("one_success", optional=True)

    def test_one_done_optional_label_refuses_before_effects(self):
        self.check_early_completion_capability_refusal("one_done", optional=True)

    # Each refusal owns a fresh compiler fixture: never reuse a failed launch.
    def test_one_success_root_refuses_at_native_compiler(self):
        self.check_root_refusal(False, "one_success")

    def test_one_success_data_only_root_refuses_at_native_compiler(self):
        self.check_root_refusal(True, "one_success")

    def test_one_done_root_refuses_at_native_compiler(self):
        self.check_root_refusal(False, "one_done")

    def test_one_done_data_only_root_refuses_at_native_compiler(self):
        self.check_root_refusal(True, "one_done")

    def test_native_yaml_and_sdk_declare_identical_one_success_definitions(self):
        self.check_yaml_rule_parity("one_success")

    def test_native_yaml_and_sdk_declare_identical_one_done_definitions(self):
        self.check_yaml_rule_parity("one_done")

    def test_actual_five_rule_reader_accepts_one_failed_refuses_early_pair_without_mutation(self):
        predecessor = provisioned_path("RUSTFLOW_DX009_PRE_EARLY_COMPLETION_READER", directory=True)
        binding = json.loads((predecessor / "binding.json").read_text())
        self.assertEqual(binding["scope"], "ACTUAL_MATCHED_FIVE_RULE_PRE_EARLY_COMPLETION_PAIR_READER_CURRENT_CAPTURE")
        self.assertTrue(binding["source_files_matched_main_at_capture"])
        self.assertEqual(binding["source_manifest_sha256"], "a8e70676c3ba21f1ac4c27e5ee1047dd708c77cd1675a2229362aae7139cdb09")
        for name, digest in {
            "flow": "a8f5a63628d8b4a695030eb03e833401e507461b269ec9d9ce06c3b13fbc2628",
            "python_workflow": "68a71534454eab5b1d4540bdd309fed896e784721fa3c010e07810f26fd5ee90",
        }.items():
            self.assertEqual(binding["binaries"][name]["sha256"], digest)
            historical_executable(predecessor / name, digest)

        def inspect():
            return subprocess.run(
                [str(predecessor / "rflow"), "inspect", "--workspace", str(self.workspace),
                 "--profile", str(files.fixtures.PROFILE), "--candidate-profile", "--json"],
                env={"PATH": "/nonexistent", "HOME": str(self.root)},
                capture_output=True, text=True,
            )

        self.enable_handlers(one_failed=True)
        accepted = inspect()
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        self.enable_handlers(early_completion=True)
        before_header = (self.workspace / "format.json").read_bytes()
        with database(self.workspace / "metadata.sqlite") as connection:
            before = self.catalog_image(connection)
        refused = inspect()
        self.assertNotEqual(refused.returncode, 0, refused.stdout)
        self.assertIn("UNSUPPORTED_STORE_CONTRACT", refused.stdout + refused.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(self.catalog_image(connection), before)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions").fetchone()[0], 0)
        self.assertEqual((self.workspace / "format.json").read_bytes(), before_header)
        self.assertFalse(self.task_marker.exists())
        self.passed = True


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        TerminalHandlers(name)
        for name in sorted(TerminalHandlers.__dict__)
        if name.startswith("test_")
    )
