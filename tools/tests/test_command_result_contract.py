"""Native operation failures retain honest, schema-valid domain outcomes."""

import copy
import json
import os
from pathlib import Path
import unittest

from jsonschema import Draft202012Validator

import test_source_cli as fixture
from source_journey import build_journey_cli, call_source, setup_workspace, source_argv
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = fixture.ROOT
SCHEMA = ROOT / "schemas/command-result.schema.json"
RETAINED = (
    ROOT
    / "qualification/progress/LF-T011/sdk-asset-client-development-v1/observations.json"
)


def envelopes(value):
    """Find captured envelopes and JSON stdout within the retained observations."""
    if isinstance(value, dict):
        if {
            "schema_version",
            "operation",
            "operation_status",
            "outcomes",
            "data",
            "error",
        } <= value.keys():
            yield value
        else:
            for child in value.values():
                yield from envelopes(child)
    elif isinstance(value, list):
        for child in value:
            yield from envelopes(child)
    elif isinstance(value, str) and value.startswith("{"):
        try:
            parsed = json.loads(value)
        except ValueError:
            return
        yield from envelopes(parsed)


# These tests prove the command result contract, not elapsed time, so each workspace binds the
# candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class CommandResultContract(unittest.TestCase):
    setUpClass = classmethod(build_journey_cli)
    setUp = setup_workspace
    argv = source_argv
    call = call_source

    def validator(self):
        return Draft202012Validator(json.loads(SCHEMA.read_text()))

    def valid(self, envelope):
        errors = [
            dict(path=error.json_path, message=error.message)
            for error in self.validator().iter_errors(envelope)
        ]
        self.assertEqual(errors, [])

    def test_failed_run_correction_source_free_inspection_and_replay_keep_domain_data(
        self,
    ):
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef fail(): raise RuntimeError('expected')\nwith DAG('failure') as workflow: fail()\n"
        )
        intent = "command:r128:" + f"{5600:032x}"
        failed = self.call(intent=intent)
        self.assertEqual(failed.returncode, 5, failed.stdout + failed.stderr)
        envelope = json.loads(failed.stdout)
        self.assertEqual(envelope["operation_status"], "FAILED")
        self.assertEqual(envelope["error"]["code"], "EXECUTION_FAILED")
        self.assertEqual(envelope["outcomes"]["execution"], "FAILED")
        self.assertIsInstance(envelope["data"], dict)
        self.valid(envelope)
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef corrected(): return 7\nwith DAG('corrected') as workflow: corrected()\n"
        )
        corrected = self.call(intent="command:r128:" + f"{5601:032x}")
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        self.valid(json.loads(corrected.stdout))
        # Same invocation replays even if source bytes change. Collision needs
        # a changed request argument, not a changed file behind the same path.
        collided = self.call(intent=intent, interpreter="/nonexistent")
        self.assertEqual(collided.returncode, 7, collided.stdout + collided.stderr)
        self.assertEqual(
            json.loads(collided.stdout)["error"]["code"], "INTENT_COLLISION"
        )
        self.assertIsNone(json.loads(collided.stdout)["data"])
        self.valid(json.loads(collided.stdout))
        self.source.unlink()
        inspected = self.call("inspect", intent=intent)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        inspection = json.loads(inspected.stdout)
        self.assertEqual(inspection["operation_status"], "OK")
        self.assertIsNone(inspection["error"])
        self.assertEqual(inspection["outcomes"]["execution"], "FAILED")
        self.assertEqual(inspection["data"], envelope["data"])
        self.valid(inspection)
        replayed = self.call(intent=intent)
        self.assertEqual(replayed.returncode, 5, replayed.stdout + replayed.stderr)
        self.assertEqual(json.loads(replayed.stdout), envelope)
        self.valid(json.loads(replayed.stdout))
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.observations.append(
            dict(
                case=self.id(),
                failed_run_data_preserved=True,
                successful_inspection_of_failed_domain=True,
                source_free_failed_replay=True,
            )
        )

    def test_retained_public_envelopes_validate_without_rewriting_evidence(self):
        corpus = list(envelopes(json.loads(RETAINED.read_text())))
        validator = self.validator()
        self.assertGreater(len(corpus), 1000)
        failures = []
        for index, envelope in enumerate(corpus):
            errors = [
                dict(path=error.json_path, message=error.message)
                for error in validator.iter_errors(envelope)
            ]
            if errors:
                failures.append(
                    dict(
                        index=index,
                        operation=envelope["operation"],
                        status=envelope["operation_status"],
                        errors=errors,
                    )
                )
        failed_runs = [
            item
            for item in corpus
            if item["operation"] == "run" and item["operation_status"] == "FAILED"
        ]
        failed_inspections = [
            item
            for item in corpus
            if item["operation"] == "inspect"
            and item["outcomes"]["execution"] == "FAILED"
        ]
        self.assertEqual(len(failed_runs), 11)
        self.assertEqual(len(failed_inspections), 3)
        self.assertEqual(failures, [])
        self.observations.append(
            dict(
                case=self.id(),
                retained_packet=str(RETAINED.relative_to(ROOT)),
                checked_envelopes=len(corpus),
                failed_runs=len(failed_runs),
                failed_inspections=len(failed_inspections),
            )
        )

    def test_failed_run_data_exception_cannot_mask_other_command_failures(self):
        corpus = list(envelopes(json.loads(RETAINED.read_text())))
        actual = next(
            item
            for item in corpus
            if item["operation"] == "run" and item["operation_status"] == "FAILED"
        )
        validator = self.validator()
        mutations = []
        for field, value in (
            ("operation", "asset"),
            ("operation", "inspect"),
            ("operation_status", "INVALID"),
            ("command_id", None),
            ("data", []),
            ("data", "not domain data"),
        ):
            changed = copy.deepcopy(actual)
            changed[field] = value
            mutations.append(changed)
        for field, value in (("code", "CHECK_FAILED"), ("category", "INVALID")):
            changed = copy.deepcopy(actual)
            changed["error"][field] = value
            mutations.append(changed)
        changed = copy.deepcopy(actual)
        changed["outcomes"]["execution"] = "SUCCEEDED"
        mutations.append(changed)
        for changed in mutations:
            self.assertFalse(validator.is_valid(changed), changed)
        ordinary = next(
            item
            for item in corpus
            if item["operation_status"] != "OK" and item["data"] is None
        )
        self.assertTrue(validator.is_valid(ordinary))
        changed = copy.deepcopy(ordinary)
        changed["data"] = {"fabricated": True}
        self.assertFalse(validator.is_valid(changed))
        self.observations.append(
            dict(
                case=self.id(),
                refused_inconsistent_envelopes=len(mutations) + 1,
                ordinary_error_null_data_preserved=True,
            )
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_COMMAND_RESULT_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_COMMAND_RESULT_WIRE_CONTRACT",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
