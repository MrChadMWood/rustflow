"""Bounded construction-call observation over captured bytes, never file lookup."""

import ast
import sys
from typing import Any
from itertools import islice


class CallLocations:
    """Observe SDK construction calls; never reopen a project source path."""

    def __init__(self, sdk, grant, tree, raw, call_sources=None):
        self.calls: dict[Any, dict[str, Any]]
        self.calls, self.count, self.selected, self.rejection = {}, 0, None, None
        self.source_id = grant["source_id"]
        self.sources = call_sources or {}
        self.geometries: dict[str, _Geometry | None] = {
            self.source_id: _Geometry(self.source_id, tree, raw)
        }
        self.by_id = dict(self.geometries)
        self.position_left = int(grant["source_work"])
        self.source_left = int(grant["source_bytes"]) - len(raw)
        original_call, original_definition = sdk.Task.__call__, sdk.DAG.definition
        call_limit = sdk._construction_limits.get().nodes
        self.declaration_limit = call_limit
        self.declarations = {}
        self.require, self.limit = sdk._require, sdk._LIMIT

        def call(task, *args, **kwargs):
            frame = sys._getframe(1)
            geometry = self.geometry(frame.f_code.co_filename)
            position = next(
                islice(frame.f_code.co_positions(), frame.f_lasti // 2, None), None
            )
            span = geometry.span(position) if geometry is not None else None
            try:
                # Admission precedes graph mutation even when calls across
                # several draft graphs consume this one construction budget.
                sdk._require(self.count < call_limit, sdk._LIMIT)
                result = original_call(task, *args, **kwargs)
            except sdk._DuplicateTaskPath as error:
                first = self.first(error.graph, error.path)
                if span is not None and first is not None:
                    self.rejection = (
                        error,
                        {
                            "kind": "DUPLICATE_TASK_PATH",
                            "task_path": error.path,
                            "primary": span,
                            "first": first,
                        },
                    )
                raise
            self.count += 1
            if span is not None:
                self.calls.setdefault(result._dag, {})[result.task_path] = span
            return result

        def definition(graph, context):
            try:
                result = original_definition(graph, context)
            except sdk._GeneratedPredecessorConflict as error:
                declarations = []
                for site in error.ranges:
                    observed = self.declarations.get(id(site))
                    if observed is None or observed[0] is not site:
                        break
                    declarations.append(observed[1])
                else:
                    if declarations[0] != declarations[1]:
                        self.rejection = (
                            error,
                            {
                                "kind": "GENERATED_PREDECESSOR_CONFLICT_V1",
                                "label": error.label,
                                "declarations": declarations,
                            },
                        )
                raise
            except sdk._DuplicateAssetProducer as error:
                primary = self.first(graph, error.path)
                first = self.first(graph, error.first_path)
                if primary is not None and first is not None:
                    self.rejection = (
                        error,
                        {
                            "kind": "DUPLICATE_ASSET_PRODUCER",
                            "asset_key": error.key.as_dict(),
                            "task_path": error.path,
                            "related_task_path": error.first_path,
                            "primary": primary,
                            "first": first,
                        },
                    )
                raise
            self.selected = (result, self.calls.get(graph, {}))
            return result

        sdk.Task.__call__, sdk.DAG.definition = call, definition

        from .blueprint import Registry, _locations

        _locations.set(self)

        original_instantiate = Registry.instantiate

        def instantiate(registry, *args, **kwargs):
            frame = sys._getframe(1)
            geometry = self.geometries.get(frame.f_code.co_filename)
            position = next(
                islice(frame.f_code.co_positions(), frame.f_lasti // 2, None), None
            )
            span = geometry.span(position) if geometry is not None else None
            try:
                return original_instantiate(registry, *args, **kwargs)
            except sdk.AuthoringError as error:
                if span is not None and hasattr(error, "blueprint_origin"):
                    self.rejection = (
                        error,
                        {
                            "kind": "BLUEPRINT_EXPANSION_ERROR_V1",
                            "origin": error.blueprint_origin,
                            "instantiations": error.blueprint_sites,
                            "site": span,
                        },
                    )
                raise

        Registry.instantiate = instantiate

    def geometry(self, filename):
        if filename not in self.geometries and filename in self.sources:
            source_id, raw = self.sources[filename]
            geometry = self.by_id.get(source_id)
            # A single decreasing allowance for lazy module geometry, shared
            # by task calls and predecessor declarations.
            if (
                source_id not in self.by_id
                and len(raw) <= self.source_left
                and 4 * len(raw) <= self.position_left
            ):
                tree = ast.parse(raw, filename=filename, mode="exec")
                pending: list[ast.AST] = [tree]
                while pending:
                    self.position_left -= 1
                    self.require(self.position_left >= 0, self.limit)
                    node = pending.pop()
                    for child in ast.iter_child_nodes(node):
                        self.require(len(pending) < self.position_left, self.limit)
                        pending.append(child)
                geometry = _Geometry(source_id, tree, raw)
                self.source_left -= len(raw)
                self.by_id[source_id] = geometry
            self.geometries[filename] = geometry
        return self.geometries.get(filename)

    def observe_predecessor(self, filename, site, label):
        if (
            filename not in self.sources
            or len(self.declarations) >= self.declaration_limit
        ):
            return
        geometry = self.geometry(filename)
        if geometry is None:
            return
        # call_sources keys are `/proc/self/fd/<sealed-fd>/<member>`. Compare
        # the whole member, not a suffix shared by two captured modules.
        member = filename.split("/", 5)[-1]
        stem = site.module.replace(".", "/")
        if member not in (stem + ".py", stem + "/__init__.py"):
            return
        position = (site.line, site.end_line, site.column, site.end_column)
        if geometry.predecessors.get(position) != label:
            return
        try:
            span = geometry.span(position)
        except UnicodeDecodeError:
            return
        if span is None:
            return
        # Keep the actual contribution object alive, not just equal Python
        # coordinates that could have come from a different contribution.
        self.declarations[id(site)] = (
            site,
            {"module": site.module, "span": span},
        )

    def first(self, graph, path):
        while graph is not None:
            first = self.calls.get(graph, {}).get(path)
            if first is not None:
                return first
            graph = getattr(graph, "_blueprint_parent", None)
        return None

    def install_work(self, candidate, parent):
        return (
            3
            + len(self.calls)
            + len(self.calls.get(parent, {}))
            + len(self.calls.get(candidate, {}))
        )

    def prepare_install(self, candidate, parent):
        calls = dict(self.calls)
        merged = dict(calls.get(parent, {}))
        merged.update(calls.pop(candidate, {}))
        calls[parent] = merged
        return calls

    def take_entries(self, definition):
        # Mapping is the sole consumer of this identity witness. The SDK
        # callbacks may outlive construction, so do not leave the tree there.
        selected, self.selected = self.selected, None
        if selected is None or selected[0] is not definition:
            return []
        calls = selected[1]
        return [
            {"semantic_pointer": "/tasks/" + str(index), "span": calls[task["path"]]}
            for index, task in enumerate(
                sorted(definition["tasks"], key=lambda task: task["path"])
            )
            if task["path"] in calls
        ]


class _Geometry:
    def __init__(self, source_id, tree, raw):
        self.source_id, self.raw = source_id, raw
        self.starts = [0]
        for index, byte in enumerate(raw):
            if (
                byte == 10
                or byte == 13
                and (index + 1 == len(raw) or raw[index + 1] != 10)
            ):
                self.starts.append(index + 1)
        self.positions = set()
        self.predecessors = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                self.positions.add(self.position(node))
            if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
                call = node.value
                if (
                    isinstance(call.func, ast.Name)
                    and call.func.id == "_contribute_partition_predecessor"
                    and len(call.args) == 2
                    and not call.keywords
                    and isinstance(call.args[0], ast.Constant)
                    and type(call.args[0].value) is str
                    and 0 < len(call.args[0].value) <= 1024
                    and call.args[0].value.isascii()
                ):
                    literal = call.args[0]
                    start = self.starts[literal.lineno - 1] + literal.col_offset
                    end = self.starts[literal.end_lineno - 1] + literal.end_col_offset
                    token = raw[start:end]
                    if token in (
                        b"'" + literal.value.encode("ascii") + b"'",
                        b'"' + literal.value.encode("ascii") + b'"',
                    ):
                        self.predecessors[self.position(call)] = literal.value

    @staticmethod
    def position(node):
        return node.lineno, node.end_lineno, node.col_offset, node.end_col_offset

    def span(self, position):
        # CPython instruction columns are UTF-8 bytes. Only real captured AST
        # Calls supply ranges; no nearest-token or inferred source geometry.
        if position not in self.positions:
            return None
        line, end_line, column, end_column = position
        start, end = (
            self.starts[line - 1] + column,
            self.starts[end_line - 1] + end_column,
        )
        return {
            "source_id": self.source_id,
            "byte_start": str(start),
            "byte_end": str(end),
            "line": str(line),
            "column": str(
                len(self.raw[self.starts[line - 1] : start].decode("utf-8")) + 1
            ),
            "expansion_sites": [],
        }
