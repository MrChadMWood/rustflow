"""Local blueprint declarations; construction is ordinary SDK graph building.

Registries contain data, never discovered entry points. Inspection does not import
implementations. Native captured-source binding is required before proposals can
become executable definitions.
"""

import copy
import contextvars
import hashlib
import importlib
import json
from collections.abc import Mapping
from contextlib import contextmanager

from . import authoring as a

_permission = contextvars.ContextVar("blueprint_prepared_permission", default=None)
_registry = contextvars.ContextVar("blueprint_captured_registry", default=None)


@contextmanager
def prepared_permission(modules, registry=None):
    """Bootstrap-only scope after native permission and prepared-byte checks."""
    token = _permission.set(modules)
    registry_token = _registry.set(registry)
    try:
        yield
    finally:
        _permission.reset(token)
        _registry.reset(registry_token)


def validate_requests(definition):
    """Run requested checks in the already-authorized builder, not inspection.

    Results are trusted-Python testimony. Native code independently joins the
    exact manifest, module bytes, config and construction subject before use.
    """
    requests = definition.get("blueprint_requests")
    if requests is None:
        return
    a._require(type(requests) is list)
    for request in requests:
        manifest = request["manifest"]
        results = []
        for validator in manifest["validators"]:
            config = copy.deepcopy(request["config"])
            inputs = copy.deepcopy(request["construction_inputs"])
            function = Registry._function(validator)
            outcome = function(config, inputs)
            a._require(type(outcome) is bool, "INVALID_BLUEPRINT_VALIDATION_RESULT")
            a._require(config == request["config"] and inputs == request["construction_inputs"], "BLUEPRINT_VALIDATOR_MUTATION")
            results.append(dict(validator=copy.deepcopy(validator), status="PASS" if outcome else "FAIL"))
        request["validation_results"] = results


def _json_copy(value, budget):
    # Spend the existing construction value budget before copying caller data.
    a._value(value, budget=budget)
    return copy.deepcopy(value)


def _digest(value):
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _fields(value, expected):
    a._require(type(value) is dict and set(value) == set(expected), "INVALID_BLUEPRINT")


def _callable(value):
    _fields(value, ("module", "callable", "source_digest"))
    a._require(
        type(value["module"]) is str
        and all(part.isascii() and part.isidentifier() for part in value["module"].split("."))
        and type(value["callable"]) is str
        and value["callable"].isascii()
        and value["callable"].isidentifier(),
        "INVALID_BLUEPRINT_CALLABLE",
    )
    digest = value["source_digest"]
    a._require(
        type(digest) is str
        and digest.startswith("sha256:")
        and len(digest) == 71
        and all(char in "0123456789abcdef" for char in digest[7:]),
        "INVALID_BLUEPRINT_LOCK",
    )


class Registry:
    """One explicit local manifest set, shared by Python and YAML assembly.

    Batch registration is atomic. Duplicate coordinates are errors even when
    their bytes agree; registration order never selects an implementation.
    """

    def __init__(self, manifests=()):
        self._manifests = {}
        self.register(manifests)

    @classmethod
    def captured(cls):
        """Use the single registry resource in the native captured project."""
        a._require(_permission.get() is not None, "BLUEPRINT_TRUST_REQUIRED")
        manifests = _registry.get()
        a._require(manifests is not None, "BLUEPRINT_REGISTRY_NOT_CAPTURED")
        return cls(manifests)

    def register(self, manifests):
        a._require(type(manifests) in (list, tuple), "INVALID_BLUEPRINT_REGISTRY")
        limits = a._construction_limits.get()
        a._require(len(self._manifests) + len(manifests) <= limits.nodes, a._LIMIT)
        budget = [4096, 16384]
        pending = {}
        collisions = set()
        for candidate in manifests:
            manifest = _json_copy(candidate, budget)
            _fields(
                manifest,
                ("namespace", "name", "version", "interface_version", "documentation",
                 "config_schema", "inputs", "outputs", "builder", "validators",
                 "construction_inputs"),
            )
            for field in ("namespace", "name", "version"):
                a._identifier(manifest[field])
            a._require(type(manifest["interface_version"]) is int and manifest["interface_version"] == 1)
            a._require(type(manifest["documentation"]) is str)
            a._require(type(manifest["config_schema"]) in (dict, bool))
            for field in ("inputs", "outputs", "construction_inputs"):
                names = manifest[field]
                a._require(type(names) is list and all(type(name) is str for name in names))
                a._require(len(names) == len(set(names)))
                for name in names:
                    a._identifier(name)
            a._require(type(manifest["validators"]) is list)
            for validator in manifest["validators"]:
                _callable(validator)
            builder = manifest["builder"]
            a._require(type(builder) is dict)
            if builder.get("kind") == "python":
                _fields(builder, ("kind", "implementation"))
                _callable(builder["implementation"])
            else:
                _fields(builder, ("kind", "tasks", "outputs"))
                a._require(builder["kind"] == "declarative")
                a._require(type(builder["tasks"]) is list and type(builder["outputs"]) is dict)
                paths = set()
                for task in builder["tasks"]:
                    a._require(type(task) is dict and "id" in task)
                    path = a._identifier(task["id"])
                    a._require(path not in paths, "BLUEPRINT_PATH_COLLISION")
                    paths.add(path)
                    if "component" in task:
                        _fields(task, ("id", "component", "config", "inputs", "construction_inputs"))
                        a._require(type(task["component"]) is str)
                    else:
                        _fields(task, ("id", "implementation", "bindings"))
                        _callable(task["implementation"])
                        a._require(type(task["bindings"]) is dict)
                a._require(set(builder["outputs"]) == set(manifest["outputs"]))
            coordinate = self.coordinate(manifest)
            if coordinate in self._manifests or coordinate in pending:
                collisions.add(coordinate)
            pending[coordinate] = manifest
        if collisions:
            error = a.AuthoringError("BLUEPRINT_COLLISION")
            error.coordinates = tuple(sorted(collisions))
            raise error
        self._manifests.update(pending)

    @staticmethod
    def coordinate(manifest):
        return manifest["namespace"] + "." + manifest["name"] + "@" + manifest["version"]

    def inspect(self, coordinate):
        """Return detached manifest data and honest static validation status."""
        a._require(coordinate in self._manifests, "BLUEPRINT_NOT_FOUND")
        manifest = copy.deepcopy(self._manifests[coordinate])
        return dict(
            manifest=manifest,
            manifest_digest=_digest(manifest),
            builder="NOT_RUN",
            custom_validators=[dict(validator=item, status="NOT_RUN") for item in manifest["validators"]],
            execution_authorized=False,
        )

    def instantiate(self, coordinate, *, instance_id, config, inputs, construction_inputs):
        """Expand into the active graph; restore all graph state on rejection."""
        graph = a._active.get()
        a._require(graph is not None, "BLUEPRINT_REQUIRES_DAG")
        a._identifier(instance_id)
        # Mutable graph containers are copied, not the declarations/references
        # they contain. Existing references retain their original graph identity.
        saved = {
            name: copy.copy(value) if type(value) in (dict, list, set) else value
            for name, value in graph.__dict__.items()
        }
        try:
            return self._expand(graph, coordinate, instance_id, config, inputs, construction_inputs, ())
        except BaseException:
            graph.__dict__.clear()
            graph.__dict__.update(saved)
            raise

    def _expand(self, graph, coordinate, instance, config, inputs, construction_inputs, stack):
        a._require(coordinate not in stack, "BLUEPRINT_RECURSION")
        a._require(len(stack) < 32, a._LIMIT)
        a._require(coordinate in self._manifests, "BLUEPRINT_NOT_FOUND")
        manifest = self._manifests[coordinate]
        a._require(type(config) is dict and type(inputs) is dict and type(construction_inputs) is dict)
        a._require(set(inputs) == set(manifest["inputs"]), "BLUEPRINT_INPUT_MISMATCH")
        a._require(set(construction_inputs) == set(manifest["construction_inputs"]), "BLUEPRINT_INPUT_MISMATCH")
        a._require(_permission.get() is not None, "BLUEPRINT_TRUST_REQUIRED")
        budget = [4096, 16384]
        config = _json_copy(config, budget)
        construction_inputs = _json_copy(construction_inputs, budget)
        before = set(graph._paths)
        # These are proposals only. The native compiler must validate portable
        # schema and captured implementation locks before admitting this graph.
        with a.TaskGroup(instance):
            builder = manifest["builder"]
            if builder["kind"] == "python":
                function = self._function(builder["implementation"])
                outputs = function(config, inputs, construction_inputs)
            else:
                references = {}
                for declaration in builder["tasks"]:
                    if "component" in declaration:
                        outputs = self._expand(
                            graph, declaration["component"], declaration["id"],
                            declaration["config"],
                            self._bindings(declaration["inputs"], config, inputs, references),
                            declaration["construction_inputs"], (*stack, coordinate),
                        )
                    else:
                        task = self._function(declaration["implementation"])
                        a._require(type(task) is a.Task, "BLUEPRINT_TASK_REQUIRED")
                        bindings = self._bindings(declaration["bindings"], config, inputs, references)
                        task = copy.copy(task)
                        task.task_id = declaration["id"]
                        result = task(**bindings)
                        outputs = {name: result.output(name) for name in task.outputs}
                    references[declaration["id"]] = outputs
                outputs = self._bindings(builder["outputs"], config, inputs, references)
            a._require(isinstance(outputs, Mapping) and set(outputs) == set(manifest["outputs"]), "BLUEPRINT_OUTPUT_MISMATCH")
            for result in outputs.values():
                a._require(isinstance(result, a.OutputRef) and result._dag is graph)
                result._validate()
            requests = list(getattr(graph, "_blueprint_instances", ()))
            a._require(len(requests) < graph._budget.nodes, a._LIMIT)
            requests.append(dict(
                coordinate=coordinate, path="/".join(graph._group),
                manifest=copy.deepcopy(manifest), config=config,
                construction_inputs=construction_inputs,
                task_paths=sorted(graph._paths - before),
                inputs={name: self._input(value) for name, value in inputs.items()},
            ))
            graph._blueprint_instances = requests
            return dict(outputs)

    @staticmethod
    def _input(value):
        if isinstance(value, a.OutputRef):
            value._validate()
            return dict(kind="output", task_path=value.task_path, output_name=value.output_name)
        return dict(kind="literal", value=a._value(value))

    @staticmethod
    def _function(descriptor):
        modules = _permission.get()
        a._require(modules is not None, "BLUEPRINT_TRUST_REQUIRED")
        a._require(modules.get(descriptor["module"]) == descriptor["source_digest"], "BLUEPRINT_LOCK_MISMATCH")
        return getattr(importlib.import_module(descriptor["module"]), descriptor["callable"])

    @staticmethod
    def _bindings(bindings, config, inputs, references):
        a._require(type(bindings) is dict)
        result = {}
        for name, binding in bindings.items():
            a._require(type(binding) is dict and len(binding) == 1, "INVALID_BLUEPRINT_BINDING")
            if "literal" in binding:
                result[name] = copy.deepcopy(binding["literal"])
            elif "config" in binding:
                a._require(binding["config"] in config, "BLUEPRINT_CONFIG_MISSING")
                result[name] = config[binding["config"]]
            elif "input" in binding:
                a._require(binding["input"] in inputs, "BLUEPRINT_INPUT_MISMATCH")
                result[name] = inputs[binding["input"]]
            else:
                a._require("output" in binding and type(binding["output"]) is list and len(binding["output"]) == 2)
                task, port = binding["output"]
                a._require(task in references and port in references[task], "BLUEPRINT_OUTPUT_MISMATCH")
                result[name] = references[task][port]
        return result
