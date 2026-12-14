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
_expanding = contextvars.ContextVar("blueprint_expanding", default=())
_budget = contextvars.ContextVar("blueprint_budget", default=None)
_locations = contextvars.ContextVar("blueprint_locations", default=None)


@contextmanager
def prepared_permission(modules, registry=None, budget=None):
    """Bootstrap-only scope after native permission and prepared-byte checks."""
    selected = {"depth": 32, "work": 1024}
    if budget is not None:
        _fields(budget, ("depth", "work"))
        for name, text in budget.items():
            a._require(
                type(text) is str
                and text.isascii()
                and text.isdecimal()
                and 0 < len(text) <= 20
                and 0 < int(text) <= 2**64 - 1
                and str(int(text)) == text,
                "INVALID_BLUEPRINT",
            )
            selected[name] = int(text)
    budget_token = _budget.set(selected)
    token = _permission.set(modules)
    registry_token = _registry.set(registry)
    try:
        yield
    finally:
        _permission.reset(token)
        _registry.reset(registry_token)
        _budget.reset(budget_token)


def _charge(count):
    budget = _budget.get()
    if budget is not None:
        a._require(count <= budget["work"], a._LIMIT)
        budget["work"] -= count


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
            _charge(1)
            config = copy.deepcopy(request["config"])
            inputs = copy.deepcopy(request["construction_inputs"])
            function = Registry._function(validator)
            outcome = function(config, inputs)
            a._require(type(outcome) is bool, "INVALID_BLUEPRINT_VALIDATION_RESULT")
            a._require(
                config == request["config"]
                and inputs == request["construction_inputs"],
                "BLUEPRINT_VALIDATOR_MUTATION",
            )
            results.append(
                dict(
                    validator=copy.deepcopy(validator),
                    status="PASS" if outcome else "FAIL",
                )
            )
        request["validation_results"] = results


def _value(value, budget, *, copies=0):
    # Reserve a conservative traversal/copy share before growing either result.
    # Partial traversal charges survive failure; no input or nested expansion
    # obtains another invocation allowance.
    selected = _budget.get()
    factor = 1 + copies
    admitted = list(budget)
    if selected is not None:
        admitted[0] = min(admitted[0], selected["work"] // factor)
    before = admitted[0]
    try:
        return a._value(value, budget=admitted)
    finally:
        used = before - max(0, admitted[0])
        budget[0] -= used
        budget[1] = admitted[1]
        _charge(used * factor)


def _json_copy(value, budget):
    _value(value, budget, copies=1)
    return copy.deepcopy(value)


class _ExpansionGraph(a.DAG):
    """Private preparation for one expansion, using ordinary DAG operations.

    Only mutable graph containers are detached. Tokens, task declarations and
    existing public references keep their identities. New references are tracked
    by their constructors and rebound once, after successful installation.
    """

    def __init__(self, parent):
        self.__dict__ = {
            name: copy.copy(value) if type(value) in (dict, list, set) else value
            for name, value in parent.__dict__.items()
        }
        self._blueprint_parent = parent
        self._blueprint_references = []

    def _blueprint_track(self, reference):
        # Public selectors may create arbitrarily many handles without tasks.
        # Keep escaped handles strongly reachable for rebinding, but admit every
        # retained entry before growth, even when expansion later fails.
        _charge(1)
        self._blueprint_references.append(reference)

    def _blueprint_check_reference(self, reference):
        owner = self
        while reference._dag is not owner:
            owner = getattr(owner, "_blueprint_parent", None)
            a._require(owner is not None, "BLUEPRINT_INPUT_MISMATCH")
        reference._validate()

    def _blueprint_reference(self, reference):
        self._blueprint_check_reference(reference)
        if reference._dag is self:
            return reference
        _charge(1)
        adapted = copy.copy(reference)
        adapted._dag = self
        adapted._validate()
        return adapted

    def _blueprint_reference_batch(self, references):
        # A collection header and each slot, then each ancestor copy is admitted
        # centrally by _blueprint_reference. No per-input/nested fresh allowance.
        _charge(1 + len(references))
        return [self._blueprint_reference(reference) for reference in references]

    def _call(self, declaration, arguments):
        _charge(
            1 + len(arguments) + len(declaration.input_references)
            + len(declaration.after_references)
            + (len(declaration.signature.parameters) if self._infers(declaration) else 0)
        )
        return super()._call(
            declaration,
            {
                name: self._blueprint_reference(value)
                if isinstance(value, (a.TaskRef, a.CollectionRef))
                else value
                for name, value in arguments.items()
            },
        )

    def install(self):
        parent = self._blueprint_parent
        references = self._blueprint_references
        observer = _locations.get()
        # Admission covers the state dictionary, reference merge and observer
        # association copies. All allocation/validation precedes public install.
        _charge(
            1
            + len(self.__dict__)
            + len(references)
            + len(getattr(parent, "_blueprint_references", ()))
            + (observer.install_work(self, parent) if observer else 0)
        )
        state = dict(self.__dict__)
        state.pop("_blueprint_parent")
        state.pop("_blueprint_references")
        if isinstance(parent, _ExpansionGraph):
            state["_blueprint_parent"] = parent._blueprint_parent
            state["_blueprint_references"] = [
                *parent._blueprint_references,
                *references,
            ]
        locations = observer.prepare_install(self, parent) if observer else None
        parent.__dict__ = state
        for reference in references:
            reference._dag = parent
        if observer:
            observer.calls = locations


def _digest(value):
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _fields(value, expected):
    a._require(type(value) is dict and set(value) == set(expected), "INVALID_BLUEPRINT")


def _callable(value):
    _fields(value, ("module", "callable", "source_digest"))
    a._require(
        type(value["module"]) is str
        and all(
            part.isascii() and part.isidentifier()
            for part in value["module"].split(".")
        )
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
                (
                    "namespace",
                    "name",
                    "version",
                    "interface_version",
                    "documentation",
                    "config_schema",
                    "inputs",
                    "outputs",
                    "builder",
                    "validators",
                    "construction_inputs",
                    "input_contracts",
                    "output_contracts",
                ),
            )
            for field in ("namespace", "name", "version"):
                a._identifier(manifest[field])
                parts = (
                    manifest[field].split(".") if field != "name" else [manifest[field]]
                )
                a._require(
                    all(
                        part and all(char.isalnum() or char in "_-" for char in part)
                        for part in parts
                    ),
                    "INVALID_BLUEPRINT",
                )
            a._require(
                type(manifest["interface_version"]) is int
                and manifest["interface_version"] == 1
            )
            a._require(type(manifest["documentation"]) is str)
            a._require(type(manifest["config_schema"]) in (dict, bool))
            for field in ("inputs", "outputs", "construction_inputs"):
                names = manifest[field]
                a._require(
                    type(names) is list and all(type(name) is str for name in names)
                )
                a._require(len(names) == len(set(names)))
                for name in names:
                    a._identifier(name)
            a._require(type(manifest["validators"]) is list)
            for field, names in (
                ("input_contracts", "inputs"),
                ("output_contracts", "outputs"),
            ):
                contracts = manifest[field]
                a._require(
                    type(contracts) is list and len(contracts) == len(manifest[names]),
                    "INVALID_BLUEPRINT",
                )
                declared = set()
                for contract in contracts:
                    _fields(
                        contract,
                        (
                            "name",
                            "optional",
                            "codec",
                            "codec_version",
                            "schema_id",
                            "managed",
                        ),
                    )
                    a._identifier(contract["name"])
                    a._require(
                        contract["name"] not in declared
                        and type(contract["optional"]) is bool
                        and contract["codec"] in ("json", "file")
                        and contract["codec_version"] == "1"
                        and contract["schema_id"] is None
                        and contract["managed"] is True,
                        "INVALID_BLUEPRINT",
                    )
                    declared.add(contract["name"])
                a._require(declared == set(manifest[names]), "INVALID_BLUEPRINT")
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
                a._require(
                    type(builder["tasks"]) is list and type(builder["outputs"]) is dict
                )
                paths = set()
                for task in builder["tasks"]:
                    a._require(type(task) is dict and "id" in task)
                    path = a._identifier(task["id"])
                    a._require(path not in paths, "BLUEPRINT_PATH_COLLISION")
                    paths.add(path)
                    if "component" in task:
                        _fields(
                            task,
                            (
                                "id",
                                "component",
                                "config",
                                "inputs",
                                "construction_inputs",
                            ),
                        )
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
        return (
            manifest["namespace"] + "." + manifest["name"] + "@" + manifest["version"]
        )

    def inspect(self, coordinate):
        """Return detached manifest data and honest static validation status."""
        a._require(coordinate in self._manifests, "BLUEPRINT_NOT_FOUND")
        manifest = copy.deepcopy(self._manifests[coordinate])
        return dict(
            manifest=manifest,
            manifest_digest=_digest(manifest),
            builder="NOT_RUN",
            custom_validators=[
                dict(validator=item, status="NOT_RUN")
                for item in manifest["validators"]
            ],
            execution_authorized=False,
        )

    def instantiate(
        self, coordinate, *, instance_id, config, inputs, construction_inputs
    ):
        """Prepare privately, then install a fully validated expansion."""
        graph = a._active.get()
        a._require(graph is not None, "BLUEPRINT_REQUIRES_DAG")
        a._identifier(instance_id)
        stack = _expanding.get()
        self._admit(coordinate, config, inputs, construction_inputs, stack)
        # One unit per copied field/container and entry. Containers are shallow:
        # tokens/declarations are shared, not recursively cloned. Nested instances
        # pay again for their actual private preparation from the same allowance.
        _charge(
            1
            + len(graph.__dict__)
            + sum(
                1 + len(value)
                for value in graph.__dict__.values()
                if type(value) in (dict, list, set)
            )
        )
        candidate = _ExpansionGraph(graph)
        token = a._active.set(candidate)
        try:
            outputs = self._expand(
                candidate,
                coordinate,
                instance_id,
                config,
                inputs,
                construction_inputs,
                stack,
                admitted=True,
            )
            candidate.install()
            return outputs
        except BaseException as error:
            if isinstance(error, a.AuthoringError) and hasattr(
                error, "blueprint_origin"
            ):
                error.blueprint_instance = instance_id
            raise
        finally:
            observer = _locations.get()
            if observer:
                observer.calls.pop(candidate, None)
            a._active.reset(token)

    def _expand(
        self,
        graph,
        coordinate,
        instance,
        config,
        inputs,
        construction_inputs,
        stack,
        *,
        admitted=False,
    ):
        if not admitted:
            self._admit(coordinate, config, inputs, construction_inputs, stack)
        manifest = self._manifests[coordinate]
        return self._expand_admitted(
            graph,
            coordinate,
            instance,
            config,
            inputs,
            construction_inputs,
            stack,
            manifest,
        )

    def _admit(self, coordinate, config, inputs, construction_inputs, stack):
        a._require(coordinate not in stack, "BLUEPRINT_RECURSION")
        selected = _budget.get()
        a._require(len(stack) < (selected["depth"] if selected else 32), a._LIMIT)
        _charge(1)
        a._require(coordinate in self._manifests, "BLUEPRINT_NOT_FOUND")
        manifest = self._manifests[coordinate]
        a._require(
            type(config) is dict
            and type(inputs) is dict
            and type(construction_inputs) is dict
        )
        a._require(set(inputs) == set(manifest["inputs"]), "BLUEPRINT_INPUT_MISMATCH")
        a._require(
            set(construction_inputs) == set(manifest["construction_inputs"]),
            "BLUEPRINT_INPUT_MISMATCH",
        )
        a._require(_permission.get() is not None, "BLUEPRINT_TRUST_REQUIRED")

    def _expand_admitted(
        self,
        graph,
        coordinate,
        instance,
        config,
        inputs,
        construction_inputs,
        stack,
        manifest,
    ):
        budget = [4096, 16384]
        config = _json_copy(config, budget)
        construction_inputs = _json_copy(construction_inputs, budget)
        input_subject = {
            name: self._input(value, graph, budget) for name, value in inputs.items()
        }
        before = set(graph._paths)
        # These are proposals only. The native compiler must validate portable
        # schema and captured implementation locks before admitting this graph.
        with a.TaskGroup(instance):
            builder = manifest["builder"]
            if builder["kind"] == "python":
                function = self._function(builder["implementation"])
                # Builder-local mutation must not rewrite the submitted subject.
                # Output references keep their graph identity; literal input
                # containers are detached before handing them to project code.
                builder_inputs = {
                    name: value
                    if isinstance(value, a.OutputRef)
                    else _json_copy(value, budget)
                    for name, value in inputs.items()
                }
                token = _expanding.set((*stack, coordinate))
                try:
                    outputs = function(
                        _json_copy(config, budget),
                        builder_inputs,
                        _json_copy(construction_inputs, budget),
                    )
                finally:
                    _expanding.reset(token)
            else:
                references = {}
                for index, declaration in enumerate(builder["tasks"]):
                    _charge(1)
                    if "component" in declaration:
                        try:
                            outputs = self._expand(
                                graph,
                                declaration["component"],
                                declaration["id"],
                                declaration["config"],
                                self._bindings(
                                    declaration["inputs"],
                                    config,
                                    inputs,
                                    references,
                                    (coordinate, f"/builder/tasks/{index}/inputs"),
                                ),
                                declaration["construction_inputs"],
                                (*stack, coordinate),
                            )
                        except a.AuthoringError as error:
                            if hasattr(error, "blueprint_origin"):
                                error.blueprint_sites.append(
                                    dict(
                                        coordinate=coordinate,
                                        field=f"/builder/tasks/{index}/component",
                                    )
                                )
                            raise
                    else:
                        task = self._function(declaration["implementation"])
                        a._require(type(task) is a.Task, "BLUEPRINT_TASK_REQUIRED")
                        bindings = self._bindings(
                            declaration["bindings"],
                            config,
                            inputs,
                            references,
                            (coordinate, f"/builder/tasks/{index}/bindings"),
                        )
                        task = copy.copy(task)
                        task.task_id = declaration["id"]
                        result = task(**bindings)
                        outputs = {name: result.output(name) for name in task.outputs}
                    references[declaration["id"]] = outputs
                outputs = self._bindings(
                    builder["outputs"],
                    config,
                    inputs,
                    references,
                    (coordinate, "/builder/outputs"),
                )
            a._require(
                isinstance(outputs, Mapping)
                and set(outputs) == set(manifest["outputs"]),
                "BLUEPRINT_OUTPUT_MISMATCH",
            )
            for result in outputs.values():
                a._require(
                    isinstance(result, a.OutputRef) and result._dag is graph,
                    "BLUEPRINT_OUTPUT_MISMATCH",
                )
                result._validate()
                a._require(
                    result.task_path in graph._paths - before,
                    "BLUEPRINT_OUTPUT_MISMATCH",
                )
            requests = list(getattr(graph, "_blueprint_instances", ()))
            a._require(len(requests) < graph._budget.nodes, a._LIMIT)
            requests.append(
                dict(
                    coordinate=coordinate,
                    path="/".join(graph._group),
                    manifest=copy.deepcopy(manifest),
                    config=config,
                    construction_inputs=construction_inputs,
                    task_paths=sorted(graph._paths - before),
                    inputs=input_subject,
                    exports={
                        name: dict(
                            task_path=value.task_path, output_name=value.output_name
                        )
                        for name, value in outputs.items()
                    },
                )
            )
            graph._blueprint_instances = requests
            return dict(outputs)

    @staticmethod
    def _input(value, graph, budget):
        if isinstance(value, a.OutputRef):
            # Subject validation needs identity, not an ephemeral adapted copy.
            graph._blueprint_check_reference(value)
            _charge(1)
            return dict(
                kind="output", task_path=value.task_path, output_name=value.output_name
            )
        return dict(kind="literal", value=_value(value, budget))

    @staticmethod
    def _function(descriptor):
        modules = _permission.get()
        a._require(modules is not None, "BLUEPRINT_TRUST_REQUIRED")
        a._require(
            modules.get(descriptor["module"]) == descriptor["source_digest"],
            "BLUEPRINT_LOCK_MISMATCH",
        )
        return getattr(
            importlib.import_module(descriptor["module"]), descriptor["callable"]
        )

    @staticmethod
    def _bindings(bindings, config, inputs, references, origin=None):
        a._require(type(bindings) is dict)
        result = {}
        for name, binding in bindings.items():
            try:
                result[name] = Registry._binding(binding, config, inputs, references)
            except a.AuthoringError as error:
                if origin is not None and type(binding) is dict and len(binding) == 1:

                    def escape(text):
                        return text.replace("~", "~0").replace("/", "~1")

                    error.blueprint_origin = dict(
                        coordinate=origin[0],
                        field=origin[1]
                        + "/"
                        + escape(name)
                        + "/"
                        + escape(next(iter(binding))),
                    )
                    error.blueprint_sites = []
                raise
        return result

    @staticmethod
    def _binding(binding, config, inputs, references):
        a._require(
            type(binding) is dict and len(binding) == 1, "INVALID_BLUEPRINT_BINDING"
        )
        if "literal" in binding:
            return copy.deepcopy(binding["literal"])
        elif "config" in binding:
            a._require(binding["config"] in config, "BLUEPRINT_CONFIG_MISSING")
            return config[binding["config"]]
        elif "input" in binding:
            a._require(binding["input"] in inputs, "BLUEPRINT_INPUT_MISMATCH")
            return inputs[binding["input"]]
        else:
            a._require(
                "output" in binding
                and type(binding["output"]) is list
                and len(binding["output"]) == 2
            )
            task, port = binding["output"]
            a._require(
                task in references and port in references[task],
                "BLUEPRINT_OUTPUT_MISMATCH",
            )
            return references[task][port]
