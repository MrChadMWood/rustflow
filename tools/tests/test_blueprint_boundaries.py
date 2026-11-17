"""Adversarial construction controls independent of native process fixtures."""

import copy
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from flow_sdk import DAG, task
from flow_sdk.authoring import AuthoringError
from flow_sdk.blueprint import Registry, prepared_permission
from test_blueprints import manifests


@task
def value_task(value):
    return value


def state(graph):
    return {
        name: copy.copy(value) if type(value) in (dict, list, set) else value
        for name, value in graph.__dict__.items()
    }


class BlueprintBoundaries(unittest.TestCase):
    def test_public_registry_schema_closes_nested_manifests_and_port_contracts(self):
        from jsonschema import Draft202012Validator

        schema = json.loads(
            (
                Path(__file__).resolve().parents[2] / "schemas/blueprint.schema.json"
            ).read_text()
        )
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema)
        original = manifests("sha256:" + "1" * 64)
        validator.validate(original)
        for location, field in (
            ([], "input_contracts"),
            (["builder", "tasks", 0], "bindings"),
        ):
            changed = copy.deepcopy(original)
            selected = changed[0]
            for segment in location:
                selected = selected[segment]
            del selected[field]
            self.assertFalse(validator.is_valid(changed))
        changed = copy.deepcopy(original)
        changed[0]["output_contracts"][0]["unknown"] = True
        self.assertFalse(validator.is_valid(changed))

    def test_python_builder_reentry_cannot_reset_recursion_stack(self):
        registry = Registry([manifests("sha256:" + "1" * 64)[1]])

        def builder(config, inputs, construction_inputs):
            return registry.instantiate(
                "local.python_four@v1",
                instance_id="again",
                config=config,
                inputs=inputs,
                construction_inputs=construction_inputs,
            )

        with DAG("reentry") as graph, prepared_permission({}):
            before = state(graph)
            with patch.object(Registry, "_function", return_value=builder):
                with self.assertRaisesRegex(AuthoringError, "BLUEPRINT_RECURSION"):
                    registry.instantiate(
                        "local.python_four@v1",
                        instance_id="one",
                        config={"seed": 1},
                        inputs={},
                        construction_inputs={},
                    )
            self.assertEqual(state(graph), before)

    def test_failed_expansions_do_not_renew_invocation_work_allowance(self):
        registry = Registry([manifests("sha256:" + "1" * 64)[1]])
        with (
            DAG("work") as graph,
            prepared_permission({}, budget={"depth": "1", "work": "10"}),
        ):
            before = state(graph)
            with patch.object(Registry, "_function", return_value=lambda *args: {}):
                for _ in range(2):
                    with self.assertRaisesRegex(
                        AuthoringError, "BLUEPRINT_OUTPUT_MISMATCH"
                    ):
                        registry.instantiate(
                            "local.python_four@v1",
                            instance_id="one",
                            config={"seed": 1},
                            inputs={},
                            construction_inputs={},
                        )
                with self.assertRaisesRegex(AuthoringError, "AUTHORING_RESOURCE_LIMIT"):
                    registry.instantiate(
                        "local.python_four@v1",
                        instance_id="one",
                        config={"seed": 1},
                        inputs={},
                        construction_inputs={},
                    )
            self.assertEqual(state(graph), before)

    def test_builder_mutation_cannot_replace_original_construction_subject(self):
        manifest = manifests("sha256:" + "1" * 64)[1]
        manifest["inputs"] = ["data"]
        manifest["input_contracts"] = [
            dict(
                name="data",
                optional=False,
                codec="json",
                codec_version="1",
                schema_id=None,
                managed=True,
            )
        ]
        manifest["construction_inputs"] = ["revision"]
        registry = Registry([manifest])

        def builder(config, inputs, construction_inputs):
            config["seed"] = 99
            inputs["data"].append(99)
            construction_inputs["revision"] = 99
            return {"result": value_task(config["seed"])}

        config, inputs, construction_inputs = (
            {"seed": 1},
            {"data": [1]},
            {"revision": 1},
        )
        with DAG("mutation") as graph, prepared_permission({}):
            with patch.object(Registry, "_function", return_value=builder):
                registry.instantiate(
                    "local.python_four@v1",
                    instance_id="one",
                    config=config,
                    inputs=inputs,
                    construction_inputs=construction_inputs,
                )
        subject = graph._blueprint_instances[0]
        self.assertEqual(subject["config"], {"seed": 1})
        self.assertEqual(subject["construction_inputs"], {"revision": 1})
        self.assertEqual(
            subject["inputs"]["data"]["value"],
            {"tag": "list", "items": [{"tag": "int", "decimal": "1"}]},
        )
        self.assertEqual(
            (config, inputs, construction_inputs),
            ({"seed": 1}, {"data": [1]}, {"revision": 1}),
        )

    def test_recursive_component_rejection_preserves_existing_graph(self):
        manifest = manifests("sha256:" + "1" * 64)[0]
        manifest["builder"]["tasks"] = [
            {
                "id": "again",
                "component": "local.four@v1",
                "config": {"seed": 1},
                "inputs": {},
                "construction_inputs": {},
            }
        ]
        registry = Registry([manifest])
        with DAG("recursion") as graph, prepared_permission({}):
            value_task(7)
            before = state(graph)
            with self.assertRaisesRegex(AuthoringError, "BLUEPRINT_RECURSION"):
                registry.instantiate(
                    "local.four@v1",
                    instance_id="one",
                    config={"seed": 1},
                    inputs={},
                    construction_inputs={},
                )
            self.assertEqual(state(graph), before)

    def test_late_invalid_export_rolls_back_tasks_and_occurrence_counters(self):
        manifest = manifests("sha256:" + "1" * 64)[1]
        registry = Registry([manifest])

        def builder(config, inputs, construction_inputs):
            value_task(1)
            return {"wrong": value_task(2)}

        with DAG("rollback") as graph, prepared_permission({}):
            value_task(7)
            before = state(graph)
            with patch.object(Registry, "_function", return_value=builder):
                with self.assertRaisesRegex(
                    AuthoringError, "BLUEPRINT_OUTPUT_MISMATCH"
                ):
                    registry.instantiate(
                        "local.python_four@v1",
                        instance_id="one",
                        config={"seed": 1},
                        inputs={},
                        construction_inputs={},
                    )
            self.assertEqual(state(graph), before)
            self.assertEqual(value_task(8).task_path, "value_task_2")
