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
            prepared_permission({}, budget={"depth": "1", "work": "49"}),
        ):
            before = state(graph)
            with patch.object(Registry, "_function", return_value=lambda *args: {}):
                for _ in range(1):
                    with self.assertRaisesRegex(
                        AuthoringError, "BLUEPRINT_OUTPUT_MISMATCH"
                    ):
                        registry.instantiate(
                            "local.python_four@v1",
                            instance_id="one",
                            config={},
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
            self.assertIs(graph._calls, calls)
            self.assertIs(graph._paths, paths)
            self.assertEqual(state(graph), before)
            self.assertEqual(calls, before["_calls"])
            self.assertEqual(paths, before["_paths"])
            return {"wrong": value_task(2)}

        with DAG("rollback") as graph, prepared_permission({}):
            value_task(7)
            before = state(graph)
            calls, paths = graph._calls, graph._paths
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
            self.assertIs(graph._calls, calls)
            self.assertIs(graph._paths, paths)
            self.assertEqual(value_task(8).task_path, "value_task_2")

    def input_registry(self, names):
        manifest = manifests("sha256:" + "1" * 64)[1]
        manifest["inputs"] = names
        manifest["input_contracts"] = [
            dict(manifest["output_contracts"][0], name=name) for name in names
        ]
        return Registry([manifest])

    def test_aggregate_input_exact_fit_one_over_and_caught_failure(self):
        registry = self.input_registry(["left", "right"])
        # 39 preparation units (21 fields, 15 containers, two map entries,
        # one state allocation) and one retained group handle, in addition to
        # the original 27 literal units. No task handle is built in this case.
        for work in (67, 66):
            with (
                self.subTest(work=work),
                DAG("budget") as graph,
                prepared_permission({}, budget={"depth": "2", "work": str(work)}),
            ):
                before = state(graph)
                with patch.object(Registry, "_function", return_value=lambda *args: {}):
                    with self.assertRaisesRegex(
                        AuthoringError,
                        "BLUEPRINT_OUTPUT_MISMATCH"
                        if work == 67
                        else "AUTHORING_RESOURCE_LIMIT",
                    ):
                        registry.instantiate(
                            "local.python_four@v1",
                            instance_id="one",
                            config={},
                            inputs={"left": [1, 2], "right": [3, 4]},
                            construction_inputs={},
                        )
                    # Function lookup may precede argument copying; execution is
                    # observed separately in the large-input case below.
                    with self.assertRaisesRegex(
                        AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                    ):
                        registry.instantiate(
                            "local.python_four@v1",
                            instance_id="two",
                            config={},
                            inputs={"left": [1, 2], "right": [3, 4]},
                            construction_inputs={},
                        )
                self.assertEqual(state(graph), before)

    def test_large_inputs_cannot_bypass_small_invocation_allowance(self):
        registry = self.input_registry(["left", "right"])
        with (
            DAG("large") as graph,
            prepared_permission({}, budget={"depth": "2", "work": "47"}),
        ):
            before = state(graph)
            with patch.object(Registry, "_function") as load:
                for _ in range(3):
                    with self.assertRaisesRegex(
                        AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                    ):
                        registry.instantiate(
                            "local.python_four@v1",
                            instance_id="one",
                            config={},
                            inputs={"left": [1] * 4000, "right": [2] * 4000},
                            construction_inputs={},
                        )
                load.assert_not_called()
            self.assertEqual(state(graph), before)

    def test_nested_instances_share_input_work_and_install_once(self):
        inner = self.input_registry(["left", "right"]).inspect("local.python_four@v1")[
            "manifest"
        ]
        outer = copy.deepcopy(inner)
        outer["name"] = "outer"
        outer["builder"]["implementation"]["callable"] = "outer"
        registry = Registry([inner, outer])
        from flow_sdk.blueprint import _budget

        required = None
        for iteration in range(3):
            work = 1000 if iteration == 0 else required - (iteration == 2)
            with (
                self.subTest(work=work),
                DAG("nested") as graph,
                prepared_permission({}, budget={"depth": "2", "work": str(work)}),
            ):
                before = state(graph)

                def build_inner(config, inputs, construction_inputs):
                    value = value_task(1)
                    self.assertEqual(state(graph), before)
                    return {"result": value}

                def build_outer(config, inputs, construction_inputs):
                    result = registry.instantiate(
                        "local.python_four@v1",
                        instance_id="inner",
                        config=config,
                        inputs=inputs,
                        construction_inputs=construction_inputs,
                    )
                    self.assertEqual(state(graph), before)
                    return result

                with patch.object(
                    Registry,
                    "_function",
                    side_effect=lambda descriptor: build_outer
                    if descriptor["callable"] == "outer"
                    else build_inner,
                ):
                    if iteration != 2:
                        result = registry.instantiate(
                            "local.outer@v1",
                            instance_id="one",
                            config={},
                            inputs={"left": [1, 2], "right": [3, 4]},
                            construction_inputs={},
                        )["result"]
                        self.assertIs(result._dag, graph)
                        result._validate()
                        self.assertEqual(result.task_path, "one/inner/value_task")
                        if iteration == 0:
                            required = work - _budget.get()["work"]
                            self.assertGreater(required, 54)
                        else:
                            self.assertEqual(_budget.get()["work"], 0)
                    else:
                        for _ in range(2):
                            with self.assertRaisesRegex(
                                AuthoringError, "AUTHORING_RESOURCE_LIMIT"
                            ):
                                registry.instantiate(
                                    "local.outer@v1",
                                    instance_id="one",
                                    config={},
                                    inputs={"left": [1, 2], "right": [3, 4]},
                                    construction_inputs={},
                                )
                        self.assertEqual(state(graph), before)

    def test_local_reference_continuity_and_foreign_same_path_refusal(self):
        registry = self.input_registry(["data"])
        with DAG("foreign"):
            foreign = value_task(1)
        with DAG("local") as graph, prepared_permission({}):
            local = value_task(1)
            self.assertEqual(local.task_path, foreign.task_path)
            before = state(graph)
            with self.assertRaisesRegex(AuthoringError, "BLUEPRINT_INPUT_MISMATCH"):
                registry.instantiate(
                    "local.python_four@v1",
                    instance_id="bad",
                    config={},
                    inputs={"data": foreign},
                    construction_inputs={},
                )
            self.assertEqual(state(graph), before)

            def builder(config, inputs, construction_inputs):
                self.assertIs(inputs["data"], local)
                result = value_task(inputs["data"])
                local >> result
                self.assertEqual(state(graph), before)
                return {"result": result}

            with patch.object(Registry, "_function", return_value=builder):
                result = registry.instantiate(
                    "local.python_four@v1",
                    instance_id="ok",
                    config={},
                    inputs={"data": local},
                    construction_inputs={},
                )["result"]
            self.assertIs(result._dag, graph)
            local._validate()
            result._validate()
            self.assertEqual(value_task(result).task_path, "value_task_2")

    def test_external_input_reexport_is_not_a_component_output(self):
        registry = self.input_registry(["data"])
        with DAG("export") as graph, prepared_permission({}):
            local = value_task(1)
            before = state(graph)

            def builder(config, inputs, construction_inputs):
                value_task(2)
                return {"result": inputs["data"]}

            with patch.object(Registry, "_function", return_value=builder):
                with self.assertRaises(AuthoringError):
                    registry.instantiate(
                        "local.python_four@v1",
                        instance_id="bad",
                        config={},
                        inputs={"data": local},
                        construction_inputs={},
                    )
            self.assertEqual(state(graph), before)
