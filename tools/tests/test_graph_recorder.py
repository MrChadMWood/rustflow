"""Recorder admission controls, not native product qualification."""

from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import native_extension_fixture as native_fixture
import record_graph_progress as recorder
from record_graph_progress import (
    NAMED_OUTPUT_CASES,
    missing_named_cases,
    run_mode,
    completeness_errors,
    suite_timeout,
    unix_socket_path_errors,
    required_binary_errors,
    attach_observations,
    MAPPED_CASES,
    MAPPED_CLASSES,
    MAPPED_SUITES,
    MAPPED_NATIVE_MARKERS,
    MAPPED_PREFLIGHT,
    mapped_commands,
    mapped_evidence_errors,
    WINDOW_SUITES,
    WINDOW_CASES,
    WINDOW_CLASS,
    WINDOW_NATIVE_MARKERS,
    window_commands,
    window_evidence_errors,
    FUTURE_SUITES,
    FUTURE_CASES,
    FUTURE_CLASS,
    FUTURE_NATIVE_MARKERS,
    future_commands,
    future_evidence_errors,
)


class GraphRecorder(unittest.TestCase):
    def _native_fixture_receipt(self, directory, change):
        root = directory / "source"
        wheel = directory / native_fixture.WHEEL
        provenance = root / "historical-provenance.json"
        previous = root / "qualification/progress/LF-T011/rf-a02-final-v2/receipt.json"
        previous.parent.mkdir(parents=True)
        previous.write_text('{"binaries":[{"name":"flow-release"}]}')
        prior_inventory = root / "inventory.json"
        prior_inventory.write_text("{}")
        authoring = root / "python/flow_sdk/authoring.py"
        authoring.parent.mkdir(parents=True)
        authoring.touch()
        wheel_data = b"synthetic wheel bytes for the recorder control"
        wheel_digest = hashlib.sha256(wheel_data).hexdigest()
        provenance_data = json.dumps(
            dict(
                classification=native_fixture.CLASSIFICATION,
                original_record_sha256=native_fixture.RECORD_DIGEST,
                wheel_sha256=wheel_digest,
            )
        ).encode()
        wheel.write_bytes(wheel_data)
        provenance.write_bytes(provenance_data)
        inputs = (
            (native_fixture.WHEEL_ENV, wheel, wheel_data),
            (native_fixture.PROVENANCE_ENV, provenance, provenance_data),
        )
        out = "qualification/progress/LF-T011/recorder-control"
        argv = [
            "record_graph_progress.py",
            "--prepared-native",
            "--historical-replay",
            "--input-scopes",
            "--out",
            out,
            "--inventory",
            str(prior_inventory),
        ]

        def command(args, *, env, **_):
            # Change caller inputs after preflight but before the child consumes them.
            if "tools/dependencies.py" in args:
                if change == "changed":
                    wheel.write_bytes(b"x" * len(wheel_data))
                elif change == "missing":
                    provenance.unlink()
            if "test_prepared_native.py" in args and "-p" in args:
                for variable, original, data in inputs:
                    staged = Path(env[variable])
                    self.assertNotEqual(staged, original)
                    self.assertTrue(staged.is_relative_to(root / "target"))
                    self.assertEqual(staged.read_bytes(), data)
                self.assertEqual(Path(env[native_fixture.WHEEL_ENV]).name, wheel.name)
                Path(env["RUSTFLOW_PREPARED_NATIVE_EVIDENCE"]).write_text(
                    json.dumps(
                        {
                            "observations": [
                                {"case": name}
                                for name in sorted(
                                    recorder.PREPARED_NATIVE_REQUIRED_CASES
                                )
                            ]
                        }
                    )
                )
            return dict(
                argv=args,
                stdout="test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n",
                stderr="completed command stderr\n",
                exit_code=0,
            )

        # Substitute command execution and unrelated historical binaries, not the
        # recorder's fixture loader, input-scope capture, verdict, or receipt writer.
        capture = recorder.capture_scopes
        with (
            patch.object(recorder, "ROOT", root),
            patch.object(recorder, "git", return_value=""),
            patch.object(
                recorder,
                "git_identity",
                return_value=dict(revision="control", index_sha256="control"),
            ),
            patch.object(
                recorder,
                "capture_scopes",
                side_effect=lambda path: capture(path, [provenance.name]),
            ),
            patch.object(recorder, "required_binary_errors", return_value=[]),
            patch.object(recorder, "run_command", side_effect=command),
            patch.object(
                recorder.subprocess, "check_output", return_value="synthetic toolchain"
            ),
            patch.object(native_fixture, "DIGEST", wheel_digest),
            patch.object(
                native_fixture,
                "PROVENANCE_DIGEST",
                hashlib.sha256(provenance_data).hexdigest(),
            ),
            patch.object(sys, "argv", argv),
            patch.dict(os.environ, {key: str(path) for key, path, _ in inputs}),
            redirect_stdout(io.StringIO()),
        ):
            status = recorder.main()

        packet = root / out
        receipt = json.loads((packet / "receipt.json").read_text())
        expected_errors = {
            "unchanged": [],
            "changed": [f"EXPLICIT_INPUT_CHANGED:{native_fixture.WHEEL_ENV}"],
            "missing": [
                f"FINAL_SOURCE_SNAPSHOT_FAILED:MISSING_INPUT:{provenance.name}",
                f"EXPLICIT_INPUT_MISSING:{native_fixture.PROVENANCE_ENV}",
            ],
        }
        self.assertEqual(status, int(change != "unchanged"))
        self.assertEqual(receipt["checks_passed"], change == "unchanged")
        self.assertEqual(receipt["errors"], expected_errors[change])
        self.assertEqual(
            receipt["native_fixture"],
            [
                dict(
                    path=str(path),
                    sha256=hashlib.sha256(data).hexdigest(),
                    size_bytes=len(data),
                )
                for _, path, data in inputs
            ],
        )
        rows = json.loads((packet / "observations.json").read_text())
        row = next(
            row
            for row in rows
            if "test_prepared_native.py" in row["argv"] and "-p" in row["argv"]
        )
        for stream, expected in [
            ("stdout", "test result: ok."),
            ("stderr", "completed command stderr"),
        ]:
            data = (packet / row[stream]["path"]).read_bytes()
            self.assertTrue(data.decode().startswith(expected))
            self.assertEqual(row[stream]["sha256"], hashlib.sha256(data).hexdigest())
        return packet

    def test_prepared_native_receipt_keeps_validated_inputs_and_completed_logs(self):
        for change in ("unchanged", "changed", "missing"):
            with (
                self.subTest(change=change),
                tempfile.TemporaryDirectory() as directory,
            ):
                self._native_fixture_receipt(Path(directory), change)

    def test_socket_path_preflight_counts_encoded_bytes_and_trailing_nul(self):
        suffix = '/target/source-cli-xxxxxxxx/credential.sock'
        exact = Path('/' + 'a' * (107 - 1 - len(suffix)))
        self.assertEqual(unix_socket_path_errors(exact), [])
        self.assertTrue(unix_socket_path_errors(Path(str(exact) + 'a')))
        self.assertTrue(unix_socket_path_errors(Path('/' + 'é' * 40)))

    def test_future_mode_requires_actual_sdk_coordinates_completions_and_original_cut_controls(
        self,
    ):
        import copy

        base = [
            ["dependency-check"],
            ["base-suite"],
            ["cargo", "test", "--workspace", "--all-targets"],
        ]
        original = copy.deepcopy(base)
        commands = future_commands(base)
        self.assertEqual(base, original)
        self.assertEqual(future_commands(commands), commands)
        for name in FUTURE_SUITES:
            self.assertEqual(sum(name in command for command in commands), 1)
        rows = [
            dict(
                argv=["unittest", "-p", name],
                stdout="",
                stderr=f"Ran {3 if i == 0 else 2} tests in 0.1s\nOK\n",
                exit_code=0,
            )
            for i, name in enumerate(FUTURE_SUITES)
        ]
        actual = (
            FUTURE_CLASS
            + ".test_actual_future_fold_workers_persist_exact_coordinates_and_replay_without_source"
        )
        observations = [
            dict(case=FUTURE_CLASS + "." + case, completed=True)
            for case in FUTURE_CASES
        ]
        coordinates = {
            name: dict(
                payload=dict(
                    partition=dict(
                        space_revision_id="space:day"
                        if name == "day_total"
                        else "space:hour",
                        values={
                            "day" if name == "day_total" else "hour": dict(
                                tag="int", decimal=str(index * 3600)
                            )
                        },
                    )
                )
            )
            for index, name in enumerate(("hour_a", "hour_b", "day_total"))
        }
        next(item for item in observations if item["case"] == actual).update(
            source_free_replay=True,
            two_history_future_execution=True,
            exact_persisted_coordinates=coordinates,
            prepared_persisted_coordinates=copy.deepcopy(coordinates),
        )
        observations.append(
            dict(
                case=actual,
                frontend="PYTHON",
                exit_code=0,
                sdk_request=dict(command_id="command:actual"),
                sdk_response=dict(
                    command_id="command:actual",
                    error=None,
                    operation_status="OK",
                    data=dict(workflow=dict(execution="SUCCEEDED")),
                ),
            )
        )
        prepared = copy.deepcopy(observations[-1])
        prepared.update(frontend="PREPARED_YAML")
        prepared["sdk_request"]["command_id"] = "command:prepared"
        prepared["sdk_response"]["command_id"] = "command:prepared"
        observations.append(prepared)
        rows[0]["group_observations"] = dict(observations=observations)
        rows.append(
            dict(
                argv=["cargo", "test", "--workspace", "--all-targets"],
                stdout="\n".join(FUTURE_NATIVE_MARKERS),
                stderr="",
                exit_code=0,
            )
        )
        self.assertEqual(future_evidence_errors(rows), [])
        for case in FUTURE_CASES:
            candidate = copy.deepcopy(rows)
            candidate[0]["group_observations"]["observations"] = [
                item
                for item in observations
                if item["case"] != FUTURE_CLASS + "." + case
            ]
            self.assertIn(
                "INCOMPLETE_FUTURE_WITNESS:" + FUTURE_CLASS + "." + case,
                future_evidence_errors(candidate),
            )
        for field, error in [
            ("sdk_response", "MISSING_FUTURE_ACTUAL_SDK_EXECUTION"),
            (
                "exact_persisted_coordinates",
                "MISSING_FUTURE_PERSISTED_COORDINATES_AND_REPLAY",
            ),
            (
                "prepared_persisted_coordinates",
                "MISSING_FUTURE_PERSISTED_COORDINATES_AND_REPLAY",
            ),
            (
                "two_history_future_execution",
                "MISSING_FUTURE_PERSISTED_COORDINATES_AND_REPLAY",
            ),
        ]:
            candidate = copy.deepcopy(rows)
            for item in candidate[0]["group_observations"]["observations"]:
                item.pop(field, None)
            self.assertIn(error, future_evidence_errors(candidate))
        for frontend in ("PYTHON", "PREPARED_YAML"):
            candidate = copy.deepcopy(rows)
            candidate[0]["group_observations"]["observations"] = [
                item
                for item in candidate[0]["group_observations"]["observations"]
                if item.get("frontend") != frontend
            ]
            self.assertIn(
                "MISSING_FUTURE_ACTUAL_SDK_EXECUTION", future_evidence_errors(candidate)
            )
        for field in ("exact_persisted_coordinates", "prepared_persisted_coordinates"):
            for mutation in ("missing", "same-hour", "wrong-day"):
                candidate = copy.deepcopy(rows)
                completion = next(
                    item
                    for item in candidate[0]["group_observations"]["observations"]
                    if item.get("case") == actual and item.get("completed")
                )
                records = completion[field]
                if mutation == "missing":
                    records["hour_a"]["payload"]["partition"].pop("values")
                elif mutation == "same-hour":
                    records["hour_b"] = copy.deepcopy(records["hour_a"])
                else:
                    records["day_total"]["payload"]["partition"]["values"]["day"][
                        "decimal"
                    ] = "12345"
                self.assertIn(
                    "MISSING_FUTURE_PERSISTED_COORDINATES_AND_REPLAY",
                    future_evidence_errors(candidate),
                )
        candidate = copy.deepcopy(rows)
        candidate[0]["group_observations"]["observations"].append(
            copy.deepcopy(observations[0])
        )
        self.assertTrue(future_evidence_errors(candidate))
        for marker in FUTURE_NATIVE_MARKERS:
            candidate = copy.deepcopy(rows)
            candidate[-1]["stdout"] = "\n".join(
                item for item in FUTURE_NATIVE_MARKERS if item != marker
            )
            self.assertIn(
                "MISSING_FUTURE_NATIVE_ORACLE:" + marker,
                future_evidence_errors(candidate),
            )

    def test_window_recorder_requires_primary_completions_sdk_definitions_and_native_controls(
        self,
    ):
        import copy

        base = [
            ["dependency-check"],
            ["unittest", "test_sdk_bundle.py"],
            ["cargo", "test", "--workspace", "--all-targets"],
        ]
        original = copy.deepcopy(base)
        commands = window_commands(base)
        self.assertEqual(base, original)
        self.assertEqual(window_commands(commands), commands)
        for name in WINDOW_SUITES:
            self.assertEqual(sum(name in command for command in commands), 1)
        rows = [
            dict(
                argv=["unittest", "-p", name],
                stdout="",
                stderr=f"Ran {3 if index == 0 else 2} tests in 0.1s\nOK\n",
                exit_code=0,
            )
            for index, name in enumerate(WINDOW_SUITES)
        ]
        observations = [
            dict(case=WINDOW_CLASS + "." + name, completed=True)
            for name in WINDOW_CASES
        ]
        parity = (
            WINDOW_CLASS
            + ".test_actual_python_yaml_sdk_windows_and_source_free_materializations"
        )
        observations.append(
            dict(
                case=parity,
                exit_code=0,
                sdk_request=dict(command_id="command:actual"),
                sdk_response=dict(
                    command_id="command:actual",
                    error=None,
                    operation_status="OK",
                    data=dict(workflow=dict(execution="SUCCEEDED")),
                ),
            ),
        )
        next(
            item
            for item in observations
            if item.get("completed") and item["case"] == parity
        )["native_window_definitions"] = [{}, {}]
        rows[0]["group_observations"] = dict(observations=observations)
        rows.append(
            dict(
                argv=["cargo", "test", "--workspace", "--all-targets"],
                stdout="\n".join(WINDOW_NATIVE_MARKERS),
                stderr="",
                exit_code=0,
            )
        )
        self.assertEqual(window_evidence_errors(rows), [])
        for name in WINDOW_SUITES:
            self.assertIn(
                "MISSING_WINDOW_AFFECTED_SUITE:" + name,
                window_evidence_errors(
                    [row for row in rows if name not in row["argv"]]
                ),
            )
        for case in WINDOW_CASES:
            candidate = copy.deepcopy(rows)
            candidate[0]["group_observations"]["observations"] = [
                item
                for item in observations
                if item["case"] != WINDOW_CLASS + "." + case
            ]
            self.assertIn(
                "INCOMPLETE_WINDOW_WITNESS:" + WINDOW_CLASS + "." + case,
                window_evidence_errors(candidate),
            )
        for field, error in [
            ("sdk_response", "MISSING_WINDOW_ACTUAL_SDK_EXECUTION"),
            ("native_window_definitions", "MISSING_WINDOW_PERSISTED_DEFINITIONS"),
        ]:
            candidate = copy.deepcopy(rows)
            for item in candidate[0]["group_observations"]["observations"]:
                item.pop(field, None)
            self.assertIn(error, window_evidence_errors(candidate))
        candidate = copy.deepcopy(rows)
        candidate[0]["group_observations"]["observations"].append(
            copy.deepcopy(observations[0])
        )
        self.assertTrue(window_evidence_errors(candidate))
        candidate = copy.deepcopy(rows)
        candidate[0]["stderr"] = "Ran 2 tests in 0.1s\nOK\n"
        self.assertIn(
            "WINDOW_PRIMARY_COUNT_MISMATCH", window_evidence_errors(candidate)
        )
        for marker in WINDOW_NATIVE_MARKERS:
            candidate = copy.deepcopy(rows)
            candidate[-1]["stdout"] = "\n".join(
                item for item in WINDOW_NATIVE_MARKERS if item != marker
            )
            self.assertIn(
                "MISSING_WINDOW_NATIVE_ORACLE:" + marker,
                window_evidence_errors(candidate),
            )

    def test_mapped_mode_extends_prerequisites_once_without_mutating_them(self):
        import copy

        original = [
            ["dependency-check"],
            ["unittest", "test_mixed_declarations.py"],
            ["unittest", "test_output_sets.py"],
            ["cargo", "test", "--workspace", "--all-targets"],
        ]
        before = copy.deepcopy(original)
        commands = mapped_commands(original)
        self.assertEqual(original, before)
        self.assertEqual(commands[:2], original[:2])
        self.assertEqual(commands[-2:], original[-2:])
        for module in MAPPED_SUITES:
            self.assertEqual(sum(module in command for command in commands), 1)
        self.assertEqual(mapped_commands(commands), commands)

    def test_mapped_primary_exports_and_complete_native_meters_cannot_be_masked(self):
        import copy

        rows = [
            dict(
                argv=["unittest", "-p", module],
                stderr=f"Ran {len(MAPPED_CASES.get(module, ())) or 2} tests in 0.1s\n\nOK\n",
                stdout="",
                exit_code=0,
                group_observations=dict(
                    observations=[
                        dict(case=MAPPED_CLASSES[module] + "." + name, completed=True)
                        for name in MAPPED_CASES.get(module, ())
                    ]
                ),
            )
            for module in MAPPED_SUITES
        ]
        rows.append(
            dict(
                argv=["cargo", "test", "--workspace", "--all-targets"],
                stdout="\n".join(MAPPED_NATIVE_MARKERS),
                stderr="",
                exit_code=0,
            )
        )
        parity = (
            MAPPED_CLASSES["test_mapped_execution.py"]
            + ".test_python_and_prepared_yaml_execute_same_mapping_through_thin_sdk"
        )
        actual_sdk = dict(
            case=parity,
            exit_code=0,
            sdk_request=dict(command_id="command:actual"),
            sdk_response=dict(
                command_id="command:actual",
                error=None,
                operation_status="OK",
                data=dict(workflow=dict(execution="SUCCEEDED")),
            ),
        )
        rows[0]["group_observations"]["observations"].append(actual_sdk)
        self.assertEqual(mapped_evidence_errors(rows), [])
        for module, cases in MAPPED_CASES.items():
            for name in cases:
                candidate = copy.deepcopy(rows)
                selected = next(row for row in candidate if module in row["argv"])
                selected["group_observations"]["observations"] = [
                    item
                    for item in selected["group_observations"]["observations"]
                    if item["case"] != MAPPED_CLASSES[module] + "." + name
                ]
                candidate.append(
                    dict(
                        argv=["regression"],
                        group_observations=dict(
                            observations=[dict(case="Mapped." + name)]
                        ),
                    )
                )
                self.assertIn(
                    "MISSING_MAPPED_WITNESS:" + module + ":" + name,
                    mapped_evidence_errors(candidate),
                )
        for module in MAPPED_SUITES:
            missing = [row for row in rows if module not in row["argv"]]
            self.assertIn(
                "MISSING_MAPPED_AFFECTED_SUITE:" + module,
                mapped_evidence_errors(missing),
            )
            empty = copy.deepcopy(rows)
            next(row for row in empty if module in row["argv"])["stderr"] = (
                "Ran 0 tests in 0.0s\nOK\n"
            )
            self.assertIn(
                "INCOMPLETE_MAPPED_AFFECTED_SUITE:" + module,
                mapped_evidence_errors(empty),
            )
        for marker in MAPPED_NATIVE_MARKERS:
            candidate = copy.deepcopy(rows)
            candidate[-1]["stdout"] = "\n".join(
                item for item in MAPPED_NATIVE_MARKERS if item != marker
            )
            self.assertIn(
                "MISSING_MAPPED_NATIVE_ORACLE:" + marker,
                mapped_evidence_errors(candidate),
            )
        setup_only = copy.deepcopy(rows)
        for row in setup_only:
            for item in row.get("group_observations", {}).get("observations", []):
                item.pop("completed", None)
        self.assertTrue(
            any(
                "MISSING_MAPPED_WITNESS" in error
                for error in mapped_evidence_errors(setup_only)
            )
        )
        missing_sdk = copy.deepcopy(rows)
        missing_sdk[0]["group_observations"]["observations"] = [
            item
            for item in missing_sdk[0]["group_observations"]["observations"]
            if "sdk_response" not in item
        ]
        self.assertIn(
            "MISSING_MAPPED_ACTUAL_SDK_EXECUTION", mapped_evidence_errors(missing_sdk)
        )
        wrong_class = copy.deepcopy(rows)
        wrong_class[0]["group_observations"]["observations"][0]["case"] = (
            "WrongClass." + next(iter(MAPPED_CASES["test_mapped_execution.py"]))
        )
        self.assertIn(
            "UNEXPECTED_MAPPED_COMPLETION:test_mapped_execution.py",
            mapped_evidence_errors(wrong_class),
        )
        duplicate = copy.deepcopy(rows)
        first = duplicate[0]["group_observations"]["observations"][0]
        duplicate[0]["group_observations"]["observations"].append(dict(first))
        self.assertIn(
            "DUPLICATE_MAPPED_COMPLETION:" + first["case"],
            mapped_evidence_errors(duplicate),
        )
        wrong_count = copy.deepcopy(rows)
        wrong_count[0]["stderr"] = "Ran 1 test in 0.1s\nOK\n"
        self.assertIn(
            "MAPPED_PRIMARY_COUNT_MISMATCH:test_mapped_execution.py",
            mapped_evidence_errors(wrong_count),
        )
        for damaged in [
            dict(actual_sdk, sdk_response=None),
            dict(actual_sdk, sdk_request=None),
            dict(actual_sdk, exit_code=1),
        ]:
            candidate = copy.deepcopy(missing_sdk)
            candidate[0]["group_observations"]["observations"].append(damaged)
            self.assertIn(
                "MISSING_MAPPED_ACTUAL_SDK_EXECUTION", mapped_evidence_errors(candidate)
            )

    def test_mapped_preflight_adds_consumed_helpers_and_keeps_historical_bytes(self):
        import hashlib
        import json

        root = Path(__file__).resolve().parents[2]
        delta = json.loads((root / MAPPED_PREFLIGHT).read_bytes())
        base = json.loads((root / delta["base_preflight"]).read_bytes())
        current = base["current"] + delta["current"]
        self.assertEqual(len({entry["name"] for entry in current}), len(current))
        self.assertEqual(len({entry["path"] for entry in current}), len(current))
        self.assertEqual(
            {entry["name"] for entry in delta["current"]},
            {"python_workflow-debug", "managed_output"},
        )
        for entry in delta["historical"]:
            body = (root / entry["path"]).read_bytes()
            self.assertEqual(len(body), entry["size_bytes"])
            self.assertEqual(hashlib.sha256(body).hexdigest(), entry["sha256"])
            receipt = json.loads((root / entry["origin_receipt"]).read_bytes())
            selected = next(
                item for item in receipt["binaries"] if item["name"] == "flow-release"
            )
            for field in ("path", "sha256", "size_bytes"):
                self.assertEqual(selected[field], entry[field])

    def test_malformed_observation_preserves_command_and_exact_bytes_without_inventing_pass(
        self,
    ):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "partial.json"
            for raw in (
                b'{"observations":[',
                b"null",
                b'{"observations":[0]}',
                b"\xff",
            ):
                path.write_bytes(raw)
                row = dict(
                    exit_code=1, stdout="completed stdout", stderr="export TypeError"
                )
                errors = []
                attach_observations(path, row, "group_observations", errors)
                self.assertEqual(errors, ["INVALID_OBSERVATION_EXPORT:partial.json"])
                self.assertNotIn("group_observations", row)
                self.assertEqual(
                    bytes.fromhex(row["invalid_observation_exports"][0]["raw_hex"]), raw
                )
                self.assertEqual(
                    (row["exit_code"], row["stdout"], row["stderr"]),
                    (1, "completed stdout", "export TypeError"),
                )

    def test_valid_legacy_and_structured_observations_retain_their_meaning(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "valid.json"
            for raw in (
                '[{"case":"legacy"}]',
                '{"scope":"native","observations":[{"case":"legacy"}]}',
            ):
                path.write_text(raw)
                row = {}
                errors = []
                attach_observations(path, row, "group_observations", errors)
                self.assertFalse(errors)
                self.assertEqual(
                    row["group_observations"]["observations"], [{"case": "legacy"}]
                )

    def test_selected_consumed_binary_cannot_be_silently_missing_from_packet(self):
        required = {"flow", "flow-release"}
        self.assertEqual(
            required_binary_errors(
                required, [{"name": "flow"}, {"name": "flow-release"}]
            ),
            [],
        )
        self.assertEqual(
            required_binary_errors(required, [{"name": "flow"}]),
            ["MISSING_REQUIRED_BINARY:flow-release"],
        )

    def test_aggregate_verification_timeout_is_explicit_finite_and_bounded(self):
        import argparse

        self.assertEqual(suite_timeout("1500"), 1500)
        for value in ("0", "-1", "3601", "unbounded", "1.5"):
            with self.assertRaises(argparse.ArgumentTypeError):
                suite_timeout(value)

    def test_regression_packet_cannot_mask_missing_focused_named_witness(self):
        complete = dict(
            observations=[
                dict(case="NamedOutputs." + name) for name in NAMED_OUTPUT_CASES
            ]
        )
        rows = [
            dict(
                argv=["unittest", "-p", "test_named_outputs.py"],
                group_observations=complete,
            ),
            dict(argv=["tools/project.py", "test-tools"], group_observations=complete),
        ]
        self.assertEqual(missing_named_cases(rows), [])
        for name in NAMED_OUTPUT_CASES:
            rows[0]["group_observations"] = dict(
                observations=[
                    item
                    for item in complete["observations"]
                    if item["case"] != "NamedOutputs." + name
                ]
            )
            self.assertEqual(missing_named_cases(rows), [name])
        self.assertEqual(set(missing_named_cases(rows[1:])), NAMED_OUTPUT_CASES)

    def test_qualification_refuses_dirty_source_or_focused_selection(self):
        for dirty in (" M Cargo.lock", "?? python/new.py", " M todo.md"):
            with self.assertRaisesRegex(ValueError, "CLEAN_GIT_SOURCE"):
                run_mode("qualification", False, dirty)
        with self.assertRaisesRegex(ValueError, "FOCUSED_RUN"):
            run_mode("qualification", True, "")
        self.assertEqual(run_mode("qualification", False, ""), "qualification")
        self.assertEqual(run_mode(None, True, " M Cargo.lock"), "developer")
        self.assertEqual(run_mode(None, False, " M Cargo.lock"), "integration")

    def test_ignored_filtered_failed_and_empty_rust_suites_cannot_pass(self):
        summary = "test result: ok. {} passed; {} failed; {} ignored; 0 measured; {} filtered out; finished in 0.00s\n"

        def rows(counts):
            return [
                dict(
                    argv=["cargo", "test", "--workspace", "--locked", "--offline"],
                    stdout=summary.format(*counts),
                    stderr="",
                )
            ]

        self.assertEqual(completeness_errors(rows((2, 0, 0, 0))), [])
        for counts in ((2, 0, 1, 0), (2, 0, 0, 1), (2, 1, 0, 0), (0, 0, 0, 0)):
            self.assertIn("INCOMPLETE_RUST_SUITE", completeness_errors(rows(counts)))
        self.assertIn(
            "INCOMPLETE_RUST_SUITE",
            completeness_errors(
                [dict(argv=["cargo", "test"], stdout="missing summary", stderr="")]
            ),
        )


if __name__ == "__main__":
    unittest.main()
