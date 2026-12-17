"""Adapt a passive native manifest to the ordinary declaration model.

The public adapter supplies module loading; this module controls when it is used.
"""

import copy
import types
from typing import Any

from .authoring import (
    ABSENT,
    AssetKey,
    AuthoringError,
    BindingRef,
    DAG,
    GraphAsset,
    OutputRef,
    PredecessorGroup,
    RequiredInputWindow,
    Task,
    _CALLABLE,
    _INVALID,
    _LIMIT,
    _asset_scope,
    _construction_limits,
    _identifier,
    _keyed_expansion_specs,
    _require,
    _tagged_value,
    _trigger_rule,
    external_asset,
    registered_asset,
    view_asset,
    virtual_asset,
)


def _predecessor_specs(raw):
    _require(type(raw) is dict and 0 < len(raw) <= _construction_limits.get().nodes)
    result = {}
    for label, group in raw.items():
        _identifier(label)
        _require(type(group) is dict and set(group) == set(PredecessorGroup.__slots__))
        _require(
            type(group["state_tasks"]) is list
            and 0 < len(group["state_tasks"]) <= _construction_limits.get().nodes
        )
        fields = dict(group, state_tasks=tuple(group["state_tasks"]))
        result[label] = PredecessorGroup(**fields)
    return result


def _input_window_specs(raw):
    _require(type(raw) is dict and 0 < len(raw) <= _construction_limits.get().nodes)
    result = {}
    for label, group in raw.items():
        _identifier(label)
        _require(type(group) is dict and set(group) == {"input_names", "window"})
        _require(
            type(group["input_names"]) is list
            and 0 < len(group["input_names"]) <= _construction_limits.get().nodes
        )
        window = group["window"]
        _require(
            type(window) is dict
            and set(window)
            == {"axis_binding_id", "grain", "anchor_local_seconds", "preceding_grains"}
        )
        result[label] = RequiredInputWindow(
            input_names=tuple(group["input_names"]), **window
        )
    return result


def _lower_binding(binding, graph, paths):
    _require(type(binding) is dict)
    kind = binding.get("kind")
    if kind == "literal":
        _require(set(binding) == {"kind", "value"})
        _tagged_value(binding["value"])
        return BindingRef._literal(binding["value"])
    if kind == "asset":
        _require(
            set(binding) == {"kind", "key"}
            and type(binding["key"]) is dict
            and set(binding["key"]) == {"namespace", "path"}
        )
        key = AssetKey(**binding["key"])
        if key in graph._declarations:
            return graph._declarations[key]
        _require(key in graph._symbolic_assets)
        return OutputRef._forward(graph, *graph._symbolic_assets[key])

    fields = {"kind", "task_path", "output_name"}
    if kind == "collection":
        _require(set(binding) == fields)
    else:
        _require(
            set(binding) in (fields, fields | {"mapping_relation_id"})
            and kind == "output"
        )
    path, port = binding["task_path"], binding["output_name"]
    _require(type(path) is str and path in paths)
    _identifier(port)
    reference = OutputRef._forward(graph, path, port)
    if kind == "collection":
        return reference.collect()
    if "mapping_relation_id" in binding:
        return reference.mapped(binding["mapping_relation_id"])
    return reference


def lower_manifest(manifest: dict[str, Any], context: dict[str, Any], *, import_module):
    _require(
        type(manifest) is dict
        and {"dag_id", "producers"}
        <= set(manifest)
        <= {
            "dag_id",
            "producers",
            "asset_graph",
            "partition_predecessors",
            "keyed_expansions",
            "blueprints",
        }
    )
    keyed_expansions = (
        _keyed_expansion_specs(manifest["keyed_expansions"])
        if "keyed_expansions" in manifest
        else None
    )
    producers = manifest["producers"]
    _require(
        type(producers) is list
        and len(producers) <= _construction_limits.get().nodes
        and (producers or manifest.get("asset_graph") or manifest.get("blueprints")),
        _LIMIT,
    )
    paths = set()
    fields = {"path", "module", "callable", "bindings", "assets", "scope"}
    for producer in producers:
        _require(
            type(producer) is dict
            and fields
            <= set(producer)
            <= fields | {"after", "input_windows", "trigger_rule", "branch"}
        )
        if "trigger_rule" in producer:
            _trigger_rule(producer["trigger_rule"])
        if "branch" in producer:
            _require(type(producer["branch"]) is bool)
        path = _identifier(producer["path"], True)
        _require(path not in paths)
        paths.add(path)
        _require(
            type(producer["module"]) is str
            and producer["module"] in context.get("prepared_modules", ()),
            _CALLABLE,
        )
        _require(
            type(producer["callable"]) is str
            and producer["callable"].isascii()
            and producer["callable"].isidentifier(),
            _CALLABLE,
        )
        _require(
            type(producer["bindings"]) is dict and type(producer["assets"]) is dict
        )
    blueprints = manifest.get("blueprints", [])
    _require(
        type(blueprints) is list
        and len(blueprints) + len(paths) <= _construction_limits.get().nodes,
        _LIMIT,
    )
    for instance in blueprints:
        _require(
            type(instance) is dict
            and set(instance)
            == {"path", "component", "config", "inputs", "construction_inputs"}
        )
        path = _identifier(instance["path"], True)
        _require(path not in paths)
        paths.add(path)
    predecessor_groups = ABSENT
    if "partition_predecessors" in manifest:
        predecessor_groups = _predecessor_specs(manifest["partition_predecessors"])
        for specification in predecessor_groups.values():
            _require(all(path in paths for path in specification.state_tasks))
    controls = 0
    for producer in producers:
        after = producer.get("after", [])
        _require(
            type(after) is list
            and all(type(path) is str and path in paths for path in after)
        )
        _require(len(set(after)) == len(after))
        controls += len(after)
        _require(controls <= _construction_limits.get().edges, _LIMIT)
    declarations = []
    if "asset_graph" in manifest:
        graph_data = manifest["asset_graph"]
        _require(
            type(graph_data) is dict
            and {"external", "aliases", "reads"}
            <= set(graph_data)
            <= {"external", "aliases", "reads", "views", "registered"}
        )
        _require(
            type(graph_data["external"]) is list
            and type(graph_data["aliases"]) is list
            and graph_data["reads"] == []
        )
        for item in graph_data["external"]:
            _require(
                type(item) is dict
                and set(item) == {"key", "reference", "scope", "partition"}
                and item["partition"] is None
            )
            _require(
                type(item["key"]) is dict and set(item["key"]) == {"namespace", "path"}
            )
            declarations.append(
                external_asset(
                    key=AssetKey(**item["key"]),
                    reference=item["reference"],
                    scope=item["scope"],
                )
            )
        for item in graph_data["aliases"]:
            _require(type(item) is dict and set(item) == {"key", "target", "scope"})
            _require(
                all(
                    type(item[name]) is dict
                    and set(item[name]) == {"namespace", "path"}
                    for name in ("key", "target")
                )
            )
            declarations.append(
                virtual_asset(
                    key=AssetKey(**item["key"]),
                    target=AssetKey(**item["target"]),
                    scope=item["scope"],
                )
            )
        _require(type(graph_data.get("views", [])) is list)
        for item in graph_data.get("views", []):
            _require(
                type(item) is dict
                and set(item) == {"key", "inputs", "expression", "scope"}
            )
            _require(
                type(item["key"]) is dict
                and set(item["key"]) == {"namespace", "path"}
                and type(item["inputs"]) is list
            )
            _require(
                all(
                    type(key) is dict and set(key) == {"namespace", "path"}
                    for key in item["inputs"]
                )
            )
            declarations.append(
                view_asset(
                    key=AssetKey(**item["key"]),
                    inputs=[AssetKey(**key) for key in item["inputs"]],
                    expression=item["expression"],
                    scope=item["scope"],
                )
            )
        _require(type(graph_data.get("registered", [])) is list)
        for item in graph_data.get("registered", []):
            _require(
                type(item) is dict
                and set(item) == {"key", "target_binding_id", "target_key", "scope"}
            )
            _require(
                all(
                    type(item[name]) is dict
                    and set(item[name]) == {"namespace", "path"}
                    for name in ("key", "target_key")
                )
            )
            declarations.append(
                registered_asset(
                    key=AssetKey(**item["key"]),
                    target_binding_id=item["target_binding_id"],
                    target_key=AssetKey(**item["target_key"]),
                    scope=item["scope"],
                )
            )
    graph = DAG(
        manifest["dag_id"],
        declarations=declarations,
        partition_predecessors=predecessor_groups,
        keyed_expansions_version=(
            keyed_expansions["format_version"] if keyed_expansions is not None else 1
        ),
    )
    graph._symbolic_paths = set(paths)
    graph._symbolic_assets = {
        AssetKey(**key): (producer["path"], port)
        for producer in producers
        for port, key in producer["assets"].items()
    }
    if blueprints:
        from .blueprint import Registry

        registry = Registry.captured()
        references = {}
        with graph:
            for instance in blueprints:
                inputs = Registry._bindings(instance["inputs"], {}, {}, references)
                outputs = registry.instantiate(
                    instance["component"],
                    instance_id=instance["path"],
                    config=instance["config"],
                    inputs=inputs,
                    construction_inputs=instance["construction_inputs"],
                )
                references[instance["path"]] = outputs
                graph._asset_exports[instance["path"]] = types.MappingProxyType(
                    {
                        name: (reference.task_path, reference.output_name)
                        for name, reference in outputs.items()
                    }
                )
    for producer in sorted(producers, key=lambda item: item["path"]):
        module = import_module(producer["module"])
        original = getattr(module, producer["callable"], None)
        if original is None or type(original) not in (Task, GraphAsset):
            raise AuthoringError(_CALLABLE)
        keys = {}
        for port, key in producer["assets"].items():
            _identifier(port)
            _require(type(key) is dict and set(key) == {"namespace", "path"})
            keys[port] = AssetKey(key["namespace"], key["path"])
        _require(set(keys) <= set(original.outputs))
        scope = producer["scope"]
        # The native manifest accepts JSON lists only, unlike the Python API.
        _require(type(scope) is dict and type(scope.get("name")) is list)
        checked_scope = _asset_scope(scope)
        declaration = copy.copy(original)
        if "branch" in producer:
            _require(type(declaration) is Task)
            declaration.branch = producer["branch"]
            _require(
                not declaration.branch
                or (
                    "result" in declaration.outputs
                    and declaration.outputs["result"].codec == "json"
                )
            )
        if "trigger_rule" in producer:
            _require(type(declaration) is Task)
            declaration.trigger_rule = producer["trigger_rule"]
        if "input_windows" in producer:
            _require(type(declaration) is Task)
            declaration.input_windows = types.MappingProxyType(
                _input_window_specs(producer["input_windows"])
            )
        declaration.task_id = producer["path"]
        declaration.asset_keys = types.MappingProxyType(keys)
        declaration.asset_scope = checked_scope
        bindings = {}
        for name, binding in producer["bindings"].items():
            _identifier(name)
            bindings[name] = _lower_binding(binding, graph, paths)
        try:
            arguments = declaration.signature.bind(**bindings)
        except TypeError:
            raise AuthoringError(_INVALID) from None
        arguments.apply_defaults()
        if type(declaration) is GraphAsset:
            _require(set(keys) == set(original.asset_keys))
            graph._compose_asset(declaration, arguments.arguments)
        else:
            graph._call(declaration, arguments.arguments)
        for parent in producer.get("after", []):
            graph._edge(parent, producer["path"], "CONTROL", None, None)
    if keyed_expansions is not None:
        # Resolve only concrete ordinary calls, after all forward references exist.
        # Prepare the entire batch before installing even its first declaration.
        declaration, edges = graph._prepare_keyed_expansions(
            keyed_expansions["templates"]
        )
        graph._keyed_expansions = declaration["templates"]
        graph._edges = edges
    # Preserve both pins as authored. The native Definition validator checks the
    # group against the resolved task binding and reports its semantic refusal.
    return graph._definition(context, check_mapping_pins=False)
