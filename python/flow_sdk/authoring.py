"""Rust-owned declarations."""

import base64
import contextvars
import copy
import inspect
import hashlib
import importlib
import json
import math
import os
import struct
import sys
import types
import unicodedata
from contextlib import contextmanager
from collections.abc import Callable
from graphlib import CycleError, TopologicalSorter
from itertools import islice
from typing import Any, Generic, NamedTuple, overload

from ._dependency import DependencyMarker, P as _P, R as _R, marker_parts

_INVALID = "INVALID_AUTHORING_DEFINITION"
_CALLABLE = "UNSUPPORTED_PYTHON_CALLABLE"
_CODEC = "UNSUPPORTED_AUTHORING_CODEC"
_LIMIT = "AUTHORING_RESOURCE_LIMIT"
_DUPLICATE_ASSET = "DUPLICATE_ASSET_DECLARATION"
ABSENT = Ellipsis
ERROR_CODES = frozenset(
    {
        _INVALID,
        _CALLABLE,
        _CODEC,
        _LIMIT,
        _DUPLICATE_ASSET,
        "DUPLICATE_EXPANSION_KEY",
        "INVALID_EXPANSION_INPUTS",
        "INVALID_EXPANSION_KEY",
        "INVALID_EXPANSION_ROW",
        "INVALID_BLUEPRINT",
        "INVALID_BLUEPRINT_CALLABLE",
        "INVALID_BLUEPRINT_LOCK",
        "INVALID_BLUEPRINT_REGISTRY",
        "BLUEPRINT_PATH_COLLISION",
        "BLUEPRINT_COLLISION",
        "BLUEPRINT_NOT_FOUND",
        "BLUEPRINT_REQUIRES_DAG",
        "BLUEPRINT_RECURSION",
        "BLUEPRINT_INPUT_MISMATCH",
        "BLUEPRINT_TRUST_REQUIRED",
        "BLUEPRINT_TASK_REQUIRED",
        "BLUEPRINT_OUTPUT_MISMATCH",
        "BLUEPRINT_LOCK_MISMATCH",
        "INVALID_BLUEPRINT_BINDING",
        "BLUEPRINT_CONFIG_MISSING",
        "BLUEPRINT_REGISTRY_NOT_CAPTURED",
        "INVALID_BLUEPRINT_VALIDATION_RESULT",
        "BLUEPRINT_VALIDATOR_MUTATION",
    }
)
_active: contextvars.ContextVar["DAG | None"] = contextvars.ContextVar(
    "flow_authoring_dag", default=None
)


class AuthoringError(ValueError):
    def __init__(self, code, detail=None):
        self.code = code if code in ERROR_CODES else _INVALID
        super().__init__(self.code if detail is None else f"{self.code}: {detail}")


class _DuplicateTaskPath(AuthoringError):
    """An occupied task key, before the rejected call changes the graph."""

    def __init__(self, graph, path):
        super().__init__(_INVALID)
        self.graph, self.path = graph, path


class _DuplicateAssetProducer(AuthoringError):
    """Two distinct construction calls declare the same logical asset."""

    def __init__(self, key, path, first_path):
        super().__init__(_DUPLICATE_ASSET)
        self.key, self.path, self.first_path = key, path, first_path


def _require(condition, code=_INVALID, *, detail=None):
    if not condition:
        raise AuthoringError(code, detail)


class _GraphBudget(NamedTuple):
    nodes: int
    edges: int


_construction_limits: contextvars.ContextVar[_GraphBudget] = contextvars.ContextVar(
    "flow_authoring_limits", default=_GraphBudget(1024, 1024)
)


@contextmanager
def _construction_budget(value):
    """Install native-selected graph limits for one verified builder invocation.

    Standalone declarations retain their defaults. This is early admission, not
    authority against trusted project code: native validation remains mandatory.
    """
    _require(
        type(value) is dict
        and set(value) == {"schema_version", "graph_nodes", "graph_edges"}
    )
    _require(type(value["schema_version"]) is int and value["schema_version"] == 1)
    limits = []
    for name in ("graph_nodes", "graph_edges"):
        text = value[name]
        _require(
            type(text) is str
            and 0 < len(text) <= 20
            and text.isascii()
            and text.isdecimal()
        )
        number = int(text)
        _require(str(number) == text and number <= 2**64 - 1)
        limits.append(number)
    token = _construction_limits.set(_GraphBudget(*limits))
    try:
        yield
    finally:
        _construction_limits.reset(token)


def _identifier(value, path=False):
    _require(type(value) is str and len(value) <= 1024)
    for part in value.split("/") if path else [value]:
        _require(
            part
            and part not in (".", "..")
            and part.isascii()
            and all(32 <= ord(char) < 127 and char not in "/\\" for char in part)
        )
    return value


def _value(value, depth=0, budget=None):
    if budget is None:
        budget = [4096, 16384]
    budget[0] -= 1
    _require(depth <= 32 and budget[0] >= 0, _LIMIT)
    if value is None:
        return {"tag": "null"}
    if type(value) is bool:
        return {"tag": "bool", "value": value}
    if type(value) is int:
        _require(abs(value) < 10**4096, _LIMIT)
        return {"tag": "int", "decimal": str(value)}
    if type(value) is float:
        _require(math.isfinite(value))
        return {"tag": "f64", "bits": struct.pack(">d", value).hex()}
    if type(value) in (str, bytes):
        _require(len(value) <= 16384, _LIMIT)
        raw = value.encode("utf-8") if type(value) is str else value
        budget[1] -= len(raw)
        _require(budget[1] >= 0, _LIMIT)
        return (
            {"tag": "text", "value": value}
            if type(value) is str
            else {
                "tag": "bytes",
                "base64url": base64.urlsafe_b64encode(raw).decode().rstrip("="),
            }
        )
    if type(value) is list:
        _require(len(value) <= budget[0], _LIMIT)
        return {
            "tag": "list",
            "items": [_value(item, depth + 1, budget) for item in value],
        }
    if type(value) is dict:
        _require(len(value) <= budget[0], _LIMIT)
        entries = {}
        for key, item in value.items():
            _require(type(key) is str)
            _value(key, depth + 1, budget)
            entries[key] = _value(item, depth + 1, budget)
        return {"tag": "map", "entries": entries}
    raise AuthoringError(_CODEC)


def _tagged_value(value, depth=0, budget=None):
    """Validate an existing Value without changing decimal or float-bit bytes."""
    if budget is None:
        budget = [4096, 16384]
    budget[0] -= 1
    _require(depth <= 32 and budget[0] >= 0, _LIMIT)
    _require(type(value) is dict and type(value.get("tag")) is str, _CODEC)
    tag = value["tag"]
    field = {
        "bool": "value",
        "text": "value",
        "int": "decimal",
        "f64": "bits",
        "bytes": "base64url",
        "list": "items",
        "map": "entries",
    }.get(tag)
    if tag == "null":
        _require(set(value) == {"tag"}, _CODEC)
        return
    if field is None:
        raise AuthoringError(_CODEC)
    _require(set(value) == {"tag", field}, _CODEC)
    item = value[field]
    if tag == "bool":
        _require(type(item) is bool, _CODEC)
    elif tag in ("text", "int", "f64", "bytes"):
        _require(type(item) is str, _CODEC)
        try:
            budget[1] -= len(item.encode("utf-8"))
        except UnicodeEncodeError:
            raise AuthoringError(_CODEC) from None
        _require(budget[1] >= 0, _LIMIT)
        if tag == "int":
            digits = item[1:] if item.startswith("-") else item
            _require(0 < len(digits) <= 4096, _LIMIT)
            _require(
                digits.isascii()
                and digits.isdigit()
                and (digits == "0" or not digits.startswith("0"))
                and item != "-0",
                _CODEC,
            )
        elif tag == "f64":
            _require(
                len(item) == 16 and all(char in "0123456789abcdef" for char in item),
                _CODEC,
            )
            _require((int(item, 16) >> 52) & 0x7FF != 0x7FF, _CODEC)
        elif tag == "bytes":
            try:
                raw = base64.b64decode(
                    item + "=" * (-len(item) % 4), altchars=b"-_", validate=True
                )
            except ValueError:
                raise AuthoringError(_CODEC) from None
            _require(base64.urlsafe_b64encode(raw).decode().rstrip("=") == item, _CODEC)
    elif tag == "list":
        _require(type(item) is list and len(item) <= budget[0], _LIMIT)
        for member in item:
            _tagged_value(member, depth + 1, budget)
    elif tag == "map":
        _require(type(item) is dict and len(item) <= budget[0], _LIMIT)
        for name, member in item.items():
            _require(type(name) is str, _CODEC)
            _tagged_value({"tag": "text", "value": name}, depth + 1, budget)
            _tagged_value(member, depth + 1, budget)


class TaskRef:
    """One computation; data requires an explicit declared output selection."""

    __slots__ = ("_dag", "task_path", "_identity", "_symbolic")

    def __init__(self, graph, path):
        self._dag, self.task_path = graph, path
        self._identity = graph._call_tokens.get(path)
        self._symbolic = False
        if hasattr(graph, "_blueprint_references"):
            graph._blueprint_track(self)

    def _validate(self):
        if self._symbolic:
            _require(self.task_path in self._dag._symbolic_paths)
        else:
            _require(
                self._identity is not None
                and self._dag._call_tokens.get(self.task_path) is self._identity
            )

    @property
    def output_names(self) -> tuple[str, ...]:
        """Names selectable on this live reference, in deterministic order."""
        self._validate()
        if self._symbolic:
            return (self.output_name,)
        return self._dag._output_names[self.task_path]

    def output(self, name):
        self._validate()
        _identifier(name)
        if self._symbolic:
            _require(name == getattr(self, "output_name", None))
            return OutputRef._forward(self._dag, self.task_path, name)
        _require(name in self._dag._output_names[self.task_path])
        return OutputRef(self._dag, self.task_path, name)

    __getitem__ = output

    def __bool__(self):
        raise AuthoringError(_INVALID)

    def __rshift__(self, other):
        self._control(other)
        return other

    def __rrshift__(self, other):
        self._control(other, True)
        return self

    def _control(self, other, reverse=False):
        self._validate()
        refs = other if type(other) in (list, tuple) else (other,)
        active = _active.get()
        graph = active if hasattr(active, "_blueprint_reference") else self._dag
        # Keep the ordinary cardinality gate before endpoint/type processing and
        # before any transaction-owned adaptation list or reference copies.
        _require(len(refs) + graph._edge_count() <= graph._budget.edges, _LIMIT)
        if hasattr(active, "_blueprint_reference"):
            _require(all(isinstance(ref, (TaskRef, TaskGroupRef)) for ref in refs))
            if self._dag is not active or any(ref._dag is not active for ref in refs):
                return active._blueprint_reference(self)._control(
                    active._blueprint_reference_batch(refs), reverse
                )
        _require(
            all(
                isinstance(ref, (TaskRef, TaskGroupRef)) and ref._dag is self._dag
                for ref in refs
            )
        )
        for ref in refs:
            ref._validate()
        endpoints = []
        count = self._dag._edge_count()
        for ref in refs:
            source, target = (ref, self) if reverse else (self, ref)
            if isinstance(source, TaskGroupRef) or isinstance(target, TaskGroupRef):
                source_members = (
                    source.member_paths
                    if isinstance(source, TaskGroupRef)
                    else (source.task_path,)
                )
                target_members = (
                    target.member_paths
                    if isinstance(target, TaskGroupRef)
                    else (target.task_path,)
                )
                _require(not set(source_members).intersection(target_members))
            sources = (
                source._boundary(False)
                if isinstance(source, TaskGroupRef)
                else (source.task_path,)
            )
            targets = (
                target._boundary(True)
                if isinstance(target, TaskGroupRef)
                else (target.task_path,)
            )
            count += len(sources) * len(targets)
            _require(count <= self._dag._budget.edges, _LIMIT)
            endpoints.append((sources, targets))
        for sources, targets in endpoints:
            for source in sources:
                for target in targets:
                    self._dag._edge(source, target, "CONTROL", None, None)


class TaskGroupRef:
    """Closed group's concrete tasks, including nested descendants.

    Membership is fixed on exit; dependency boundaries are computed when wired.
    """

    __slots__ = ("_dag", "group_path", "_members", "_closed")

    def __init__(self, graph, path):
        self._dag, self.group_path = graph, path
        self._members = ()
        self._closed = False
        if hasattr(graph, "_blueprint_references"):
            graph._blueprint_track(self)

    @property
    def member_paths(self):
        self._validate()
        return tuple(member.task_path for member in self._members)

    def _validate(self):
        _require(self._closed and bool(self._members))
        _require(self.group_path in self._dag._groups)
        for member in self._members:
            member._validate()

    def _boundary(self, roots):
        members = self.member_paths
        paths = set(members)
        excluded = set()
        _, authored = self._dag._resolved_dependencies(paths)
        for edge in (*self._dag._edges, *authored):
            if edge["from_task"] in paths and edge["to_task"] in paths:
                excluded.add(edge["to_task"] if roots else edge["from_task"])
        boundary = tuple(path for path in members if path not in excluded)
        _require(bool(boundary))
        return boundary

    __bool__ = TaskRef.__bool__
    __rshift__ = TaskRef.__rshift__
    __rrshift__ = TaskRef.__rrshift__
    _control = TaskRef._control


class OutputRef(TaskRef):
    __slots__ = ("output_name", "mapping_relation_id")

    def __init__(self, graph, path, name="result"):
        super().__init__(graph, path)
        self.output_name = name
        self.mapping_relation_id = None

    @property
    def output_names(self) -> tuple[str, ...]:
        if self.mapping_relation_id is not None:
            self._validate()
            return (self.output_name,)
        return super().output_names

    def collect(self) -> "CollectionRef":
        """Select this output's sealed family as ordered collection DATA.

        Native execution supplies key/presence/value slots in family order.
        PRESENT includes value (even None); ABSENT omits value. Declaration
        neither enumerates children nor reads their results or the workspace.
        """
        return CollectionRef(self)

    def mapped(self, mapping_relation_id: str) -> "OutputRef":
        """Declare this exact output's registered mapping on a consumer input.

        This is not membership, completion or whole-window authority. Native
        invocation admission proves both coordinates and the directed pair.
        """
        self._validate()
        prefix = "partition_mapping:sha256:"
        _require(
            type(mapping_relation_id) is str
            and mapping_relation_id.startswith(prefix)
            and len(mapping_relation_id) == len(prefix) + 64
            and all(
                char in "0123456789abcdef"
                for char in mapping_relation_id[len(prefix) :]
            )
        )
        reference = OutputRef(self._dag, self.task_path, self.output_name)
        reference._symbolic = self._symbolic
        reference.mapping_relation_id = mapping_relation_id
        return reference

    def output(self, name):
        reference = super().output(name)
        if self.mapping_relation_id is not None:
            _require(name == self.output_name)
            return reference.mapped(self.mapping_relation_id)
        return reference

    __getitem__ = output

    @classmethod
    def _forward(cls, graph, path, name):
        """Internal forward declaration, distinct from a concrete call handle."""
        _require(path in graph._symbolic_paths)
        reference = cls(graph, path, name)
        reference._symbolic = True
        return reference


class CollectionRef(TaskRef):
    """An explicit family-output selection, not a scalar or partition mapping."""

    __slots__ = ("output_name",)

    def __init__(self, output: OutputRef):
        _require(type(output) is OutputRef)
        output._validate()
        _require(output.mapping_relation_id is None)
        super().__init__(output._dag, output.task_path)
        self._symbolic = output._symbolic
        self.output_name = _identifier(output.output_name)
        self._validate()

    def _validate(self):
        super()._validate()
        if not self._symbolic:
            _require(self.output_name in self._dag._output_names[self.task_path])

    def output(self, name):
        """Retain this selection; another port requires its own OutputRef."""
        self._validate()
        _require(_identifier(name) == self.output_name)
        return self

    @property
    def output_names(self) -> tuple[str, ...]:
        self._validate()
        return (self.output_name,)

    __getitem__ = output

    def mapped(self, mapping_relation_id: str):
        """Collection selections cannot carry partition mappings."""
        raise AuthoringError(_INVALID)

    def collect(self):
        """Nested collection selections are unsupported."""
        raise AuthoringError(_INVALID)


class _GraphOutputs(TaskRef):
    """Named export view of one real terminal computation, never another task."""

    __slots__ = ("_exports",)

    def __init__(self, graph, path, exports):
        super().__init__(graph, path)
        self._exports = types.MappingProxyType(dict(exports))

    def output(self, name):
        self._validate()
        _identifier(name)
        _require(name in self._exports)
        return OutputRef(self._dag, self.task_path, self._exports[name])

    @property
    def output_names(self) -> tuple[str, ...]:
        self._validate()
        return tuple(self._exports)

    __getitem__ = output


class Output:
    """Builtin output contract. Presence must be reported even when optional."""

    __slots__ = ("codec", "optional")

    def __init__(self, *, codec: str = "json", optional: bool = False) -> None:
        _require(codec in ("json", "file") and type(optional) is bool, _CODEC)
        self.codec, self.optional = codec, optional

    def contract(self, name):
        return dict(
            name=name,
            optional=self.optional,
            codec=self.codec,
            codec_version="1",
            schema_id=None,
            managed=True,
        )


class BindingRef:
    __slots__ = ("binding",)

    def __init__(self, kind, field, name):
        self.binding = dict(kind=kind, **{field: _identifier(name)})

    @classmethod
    def _literal(cls, value):
        reference = cls.__new__(cls)
        reference.binding = dict(kind="literal", value=copy.deepcopy(value))
        return reference


def parameter(name):
    return BindingRef("parameter", "name", name)


def context_ref(field):
    return BindingRef("context", "field", field)


def secret_ref(reference_id, capability_scope):
    reference = BindingRef("secret", "reference_id", reference_id)
    reference.binding["capability_scope"] = _identifier(capability_scope)
    return reference


def _freeze(value):
    if type(value) is dict:
        return types.MappingProxyType(
            {key: _freeze(item) for key, item in value.items()}
        )
    if type(value) is list:
        return tuple(_freeze(item) for item in value)
    return value


class ManagedFile:
    """Staging; returning proposes output."""

    __slots__ = ("_binding",)

    def __init__(self, binding):
        self._binding = binding

    def open(self):
        return _open_bound(self._binding, False)


class ManagedInputFile:
    """Read-only result-bound file."""

    __slots__ = ("_binding",)
    _binding: types.MappingProxyType[str, Any]

    def __init__(self, binding):
        object.__setattr__(self, "_binding", types.MappingProxyType(dict(binding)))

    def __setattr__(self, name, value=None):
        raise AttributeError("read-only ManagedInputFile")

    __delattr__ = __setattr__

    @property
    def result_id(self):
        return self._binding["result_id"]

    @property
    def blob_digest(self):
        return self._binding["blob_digest"]

    @property
    def byte_count(self):
        return int(self._binding["byte_count"])

    def open(self, mode="rb"):
        _require(mode == "rb")
        return _open_bound(self._binding, True)


def _open_bound(binding, read):
    fd = os.open(
        binding["path"],
        (os.O_RDONLY if read else os.O_WRONLY) | os.O_NOFOLLOW | os.O_CLOEXEC,
    )
    try:
        info = os.fstat(fd)
        _require(
            (str(info.st_dev), str(info.st_ino))
            == (binding["device"], binding["inode"])
            and info.st_nlink == 1
        )
        if read:
            _require(
                (str(info.st_size), str(info.st_mtime_ns), str(info.st_ctime_ns))
                == (binding["byte_count"], binding["mtime_ns"], binding["ctime_ns"])
                and info.st_mode & 0o777 == 0o600
            )
        else:
            os.ftruncate(fd, 0)
        return os.fdopen(fd, "rb" if read else "wb")
    except BaseException:
        os.close(fd)
        raise


class TaskContext:
    """Read-only task metadata."""

    __slots__ = (
        "run_id",
        "attempt_id",
        "segment_id",
        "task_path",
        "incarnation",
        "configuration",
        "_files",
        "_runtime",
    )
    run_id: str
    attempt_id: str
    segment_id: str
    task_path: str
    incarnation: str
    configuration: types.MappingProxyType
    _files: types.MappingProxyType[str, ManagedFile]
    _runtime: types.MappingProxyType[str, Any]

    def __init__(self, binding, configuration, file_outputs=None, runtime=None):
        for name in self.__slots__[:-2]:
            object.__setattr__(
                self,
                name,
                _freeze(configuration) if name == "configuration" else binding[name],
            )
        object.__setattr__(
            self,
            "_files",
            types.MappingProxyType(
                {
                    name: ManagedFile(value)
                    for name, value in (file_outputs or {}).items()
                }
            ),
        )
        object.__setattr__(self, "_runtime", _freeze(runtime or {}))

    def field(self, name):
        return self._runtime[name]

    def has_field(self, name):
        return self.field(name)["presence"] == "PRESENT"

    def output_file(self, name="result"):
        _require(type(name) is str and name in self._files, _CODEC)
        return self._files[name]

    def __setattr__(self, name, value=None):
        raise AttributeError("read-only TaskContext")

    __delattr__ = __setattr__


def _sync_function(function):
    return isinstance(function, types.FunctionType) and not any(
        check(function)
        for check in (
            inspect.iscoroutinefunction,
            inspect.isgeneratorfunction,
            inspect.isasyncgenfunction,
        )
    )


def _civil_month_start(index: int) -> int:
    """Local-clock coordinate only, not a timezone interpretation or permission."""
    year, month = divmod(index, 12)
    month += 1
    year -= month <= 2
    era, year_of_era = divmod(year, 400)
    shifted = month + (-3 if month > 2 else 9)
    days = (
        era * 146097 + year_of_era * 365 + year_of_era // 4
        - year_of_era // 100 + (153 * shifted + 2) // 5 - 719468
    )
    return days * 86400


def _local_window_bounds(grain: str, anchor: int, preceding: int) -> tuple[int, int]:
    if grain != "MONTH":
        width = 3600 if grain == "HOUR" else 86400
        aligned = anchor // width * width
        return aligned - preceding * width, aligned + width
    # Wide, constant-work Gregorian calculation; never iterate preceding months
    # or consult datetime/zoneinfo (the native pinned calendar owns offsets).
    era, day = divmod(anchor // 86400 + 719468, 146097)
    year = (day - day // 1460 + day // 36524 - day // 146096) // 365
    ordinal = day - (365 * year + year // 4 - year // 100)
    shifted = (5 * ordinal + 2) // 153
    civil_year = era * 400 + year + (shifted >= 10)
    month = shifted + (3 if shifted < 10 else -9)
    index = civil_year * 12 + month - 1
    return _civil_month_start(index - preceding), _civil_month_start(index + 1)


class RequiredInputWindow:
    """Require named mapped inputs to cover an absolute registered sparse window."""

    __slots__ = ("input_names", "_window")
    input_names: tuple[str, ...]
    _window: types.MappingProxyType[str, str]

    def __init__(
        self,
        *,
        input_names: tuple[str, ...],
        axis_binding_id: str,
        grain: str,
        anchor_local_seconds: str,
        preceding_grains: str = "0",
    ):
        _require(
            type(input_names) is tuple
            and 0 < len(input_names) <= _construction_limits.get().nodes
        )
        names = tuple(_identifier(name) for name in input_names)
        _require(len(set(names)) == len(names))
        _require(
            type(axis_binding_id) is str
            and axis_binding_id.startswith("partition_time_axis:sha256:")
        )
        suffix = axis_binding_id.removeprefix("partition_time_axis:sha256:")
        _require(
            len(suffix) == 64 and all(char in "0123456789abcdef" for char in suffix)
        )
        _require(type(grain) is str and grain in ("HOUR", "DAY", "MONTH"))
        numbers = []
        for text in (anchor_local_seconds, preceding_grains):
            _require(type(text) is str and 0 < len(text) <= 20 and text.isascii())
            digits = text[1:] if text.startswith("-") else text
            _require(digits.isdigit())
            number = int(text)
            _require(str(number) == text and -(2**63) <= number < 2**63)
            numbers.append(number)
        anchor, preceding = numbers
        _require(preceding >= 0)
        start, end = _local_window_bounds(grain, anchor, preceding)
        _require(-(2**63) <= start and end < 2**63)
        object.__setattr__(self, "input_names", names)
        object.__setattr__(
            self,
            "_window",
            types.MappingProxyType(
                dict(
                    axis_binding_id=axis_binding_id,
                    grain=grain,
                    anchor_local_seconds=anchor_local_seconds,
                    preceding_grains=preceding_grains,
                )
            ),
        )

    def __setattr__(self, name, value=None):
        raise AttributeError("read-only RequiredInputWindow")

    __delattr__ = __setattr__

    def as_dict(self) -> dict[str, Any]:
        return dict(input_names=list(self.input_names), window=dict(self._window))


class PredecessorGroup:
    """Assert a finite mapped DAG's native predecessor completeness.

    Paths reference ordinary tasks; this declaration creates no tasks or seeds.
    Native admission independently proves the pinned relation at the original cut.
    Construction alone proves neither registered roots nor execution authority.
    """

    __slots__ = (
        "axis_binding_id",
        "mapping_relation_id",
        "grain",
        "start_local_seconds",
        "end_local_seconds",
        "lag_grains",
        "state_tasks",
        "state_output_name",
        "predecessor_input_name",
    )
    axis_binding_id: str
    mapping_relation_id: str
    grain: str
    start_local_seconds: str
    end_local_seconds: str
    lag_grains: str
    state_tasks: tuple[str, ...]
    state_output_name: str
    predecessor_input_name: str

    def __init__(
        self,
        *,
        axis_binding_id: str,
        mapping_relation_id: str,
        grain: str,
        start_local_seconds: str,
        end_local_seconds: str,
        state_tasks: tuple[str, ...],
        state_output_name: str,
        predecessor_input_name: str,
        lag_grains: str = "1",
    ):
        for text, domain in (
            (axis_binding_id, "partition_time_axis"),
            (mapping_relation_id, "partition_mapping"),
        ):
            prefix = domain + ":sha256:"
            _require(type(text) is str and text.startswith(prefix))
            suffix = text.removeprefix(prefix)
            _require(
                len(suffix) == 64 and all(char in "0123456789abcdef" for char in suffix)
            )
        _require(type(grain) is str and grain in ("HOUR", "DAY"))
        numbers = []
        for text in (start_local_seconds, end_local_seconds, lag_grains):
            _require(type(text) is str and 0 < len(text) <= 20 and text.isascii())
            digits = text[1:] if text.startswith("-") else text
            _require(digits.isdigit())
            number = int(text)
            _require(str(number) == text and -(2**63) <= number < 2**63)
            numbers.append(number)
        start, end, lag = numbers
        width = 3600 if grain == "HOUR" else 86400
        _require(start < end and lag > 0 and start % width == end % width == 0)
        _require(
            type(state_tasks) is tuple
            and 0 < len(state_tasks) <= _construction_limits.get().nodes
        )
        paths = tuple(_identifier(path, True) for path in state_tasks)
        _require(len(set(paths)) == len(paths))
        fields = dict(
            axis_binding_id=axis_binding_id,
            mapping_relation_id=mapping_relation_id,
            grain=grain,
            start_local_seconds=start_local_seconds,
            end_local_seconds=end_local_seconds,
            lag_grains=lag_grains,
            state_tasks=tuple(sorted(paths)),
            state_output_name=_identifier(state_output_name),
            predecessor_input_name=_identifier(predecessor_input_name),
        )
        for name, value in fields.items():
            object.__setattr__(self, name, value)

    def __setattr__(self, name, value=None):
        raise AttributeError("read-only PredecessorGroup")

    __delattr__ = __setattr__

    def as_dict(self) -> dict[str, Any]:
        return {
            name: list(self.state_tasks)
            if name == "state_tasks"
            else getattr(self, name)
            for name in self.__slots__
        }


def _predecessor_groups(groups, tasks=None, *, check_mapping_pins=True):
    _require(
        type(groups) in (dict, types.MappingProxyType)
        and 0 < len(groups) <= _construction_limits.get().nodes
    )
    by_path = {task["path"]: task for task in tasks} if tasks is not None else None
    result = {}
    for label, specification in groups.items():
        _identifier(label)
        _require(type(specification) is PredecessorGroup)
        _require(len(specification.state_tasks) <= _construction_limits.get().nodes)
        if by_path is not None:
            for path in specification.state_tasks:
                _require(path in by_path)
                task = by_path[path]
                _require(
                    sum(
                        output["name"] == specification.state_output_name
                        for output in task["outputs"]
                    )
                    == 1
                )
                bindings = task["bindings"]
                if specification.predecessor_input_name in bindings:
                    binding = bindings[specification.predecessor_input_name]
                    _require(
                        type(binding) is dict
                        and set(binding)
                        == {"kind", "task_path", "output_name", "mapping_relation_id"}
                        and binding["kind"] == "output"
                        and binding["task_path"] in specification.state_tasks
                        and binding["output_name"] == specification.state_output_name
                        and (
                            not check_mapping_pins
                            or binding["mapping_relation_id"]
                            == specification.mapping_relation_id
                        )
                    )
        result[label] = specification.as_dict()
    return result


class _PredecessorDeclarationRange(NamedTuple):
    """Python-local call geometry: one-based lines, zero-based UTF-8 columns."""

    module: str
    line: int
    column: int
    end_line: int
    end_column: int


class _GeneratedPredecessorConflict(AuthoringError):
    def __init__(self, label, first, second):
        super().__init__(_INVALID)
        self.label = label
        self.ranges = (first, second)

    def __str__(self):
        sites = " and ".join(
            f"{site.module}:{site.line}:{site.column}-{site.end_line}:{site.end_column}"
            for site in self.ranges
        )
        return f"{self.code}: predecessor conflict for {self.label!r} at {sites}"


def _contribute_partition_predecessor(label, group):
    """Submit one complete group from a top-level Python Blueprint builder."""
    from .blueprint import _charge, _expanding, _locations

    graph = _active.get()
    if graph is None or len(_expanding.get()) != 1:
        raise AuthoringError(_INVALID)
    _identifier(label)
    _require(type(group) is PredecessorGroup)
    contributions = graph._generated_predecessors
    _require(
        len(contributions) < graph._budget.nodes
        and len(group.state_tasks) <= graph._budget.nodes,
        _LIMIT,
    )
    frame = sys._getframe(1)
    position = next(islice(frame.f_code.co_positions(), frame.f_lasti // 2, None), None)
    if position is None:
        raise AuthoringError(_INVALID)
    line, end_line, column, end_column = position
    if line is None or column is None or end_line is None or end_column is None:
        raise AuthoringError(_INVALID)
    site = _PredecessorDeclarationRange(
        frame.f_globals["__name__"], line, column, end_line, end_column
    )
    _charge(1 + len(group.state_tasks))
    observer = _locations.get()
    if observer is not None:
        observer.observe_predecessor(frame.f_code.co_filename, site, label)
    # Blueprint's existing expansion transaction copies/installs this list.
    contributions.append((label, site, group))


def _merge_generated_predecessors(authored, contributions):
    selected = {}
    for label, site, group in sorted(contributions, key=lambda item: item[:2]):
        previous = selected.setdefault(label, (site, group))
        if previous[1].as_dict() != group.as_dict():
            raise _GeneratedPredecessorConflict(label, previous[0], site)
    groups = dict(authored or {})
    for label, (_, group) in selected.items():
        # Root DAG declarations have no contribution range. Do not replace one.
        _require(label not in groups or groups[label].as_dict() == group.as_dict())
        groups.setdefault(label, group)
    return groups


def _input_windows(windows, bindings=None):
    _require(
        type(windows) in (dict, types.MappingProxyType)
        and 0 < len(windows) <= _construction_limits.get().nodes
    )
    result = {}
    for label, specification in windows.items():
        _identifier(label)
        _require(type(specification) is RequiredInputWindow)
        if bindings is not None:
            for name in specification.input_names:
                _require(name in bindings)
                binding = bindings[name]
                _require(
                    type(binding) is dict
                    and set(binding)
                    == {"kind", "task_path", "output_name", "mapping_relation_id"}
                    and binding["kind"] == "output"
                )
        result[label] = specification.as_dict()
    return result


def _trigger_rule(value):
    _require(type(value) is str and value in (
        "all_success", "all_failed", "all_done", "all_done_min_one_success", "one_failed",
        "one_success", "one_done", "none_failed_min_one_success"
    ))
    return value


def _branch_contract(declaration):
    _require(type(declaration.branch) is bool)
    _require(not declaration.branch or (
        "result" in declaration.outputs and declaration.outputs["result"].codec == "json"
    ))
    return (
        "contract:sha256:aa5321909f6d1e9aa8d1bfe43c28dadf4583f97d0ffb30ebc839d083618e1af3"
        if declaration.branch else None
    )


class Task(Generic[_P, _R]):
    """A declared task. ``Task[P, R]`` wraps a ``Callable[P, R]``.

    ``task.output`` (typed ``R``) and ``task.named_output(name)`` are dependency
    markers for use as a consumer parameter default; see ``task``.
    """

    __wrapped__: Callable[_P, _R]
    provider: dict[str, str]
    asset_keys: "types.MappingProxyType[str, AssetKey]"
    asset_scope: dict[str, Any]
    asset_inputs: types.MappingProxyType[str, Any]
    input_windows: types.MappingProxyType[str, RequiredInputWindow] | None

    def __init__(
        self,
        function: Callable[_P, _R],
        task_id=None,
        codec="json",
        max_bytes=None,
        configuration=None,
        optional=False,
        output_name="result",
        outputs=None,
        resources=None,
        reuse=False,
        input_windows=ABSENT,
        trigger_rule: str = "all_success",
        branch: bool = False,
        inputs=None,
        after=None,
        infer_inputs=None,
    ):
        _require(type(branch) is bool)
        self.branch = branch
        self.trigger_rule = _trigger_rule(trigger_rule)
        _require(
            _sync_function(function)
            and function.__name__ != "<lambda>"
            and "." not in function.__qualname__
            and function.__qualname__.isascii()
            and not function.__closure__,
            _CALLABLE,
        )
        self.explicit_outputs = outputs is not None
        if outputs is None:
            outputs = {_identifier(output_name): Output(codec=codec, optional=optional)}
        else:
            _require(codec == "json" and optional is False and output_name == "result")
            _require(type(outputs) is dict and len(outputs) <= 1024, _LIMIT)
        _require(all(type(spec) is Output for spec in outputs.values()), _CODEC)
        _require(all(type(name) is str for name in outputs))
        self.outputs = types.MappingProxyType(
            {
                _identifier(name): Output(codec=spec.codec, optional=spec.optional)
                for name, spec in sorted(outputs.items())
            }
        )
        file_names = [
            name for name, spec in self.outputs.items() if spec.codec == "file"
        ]
        _require(not branch or ("result" in self.outputs and self.outputs["result"].codec == "json"))
        _require(
            (not file_names and max_bytes is None)
            or (file_names and type(max_bytes) is int and 0 < max_bytes <= 2**63 - 1)
        )
        _require(not file_names or max_bytes * len(file_names) <= 2**63 - 1, _LIMIT)
        self.optional, self.output_name = optional, output_name
        self.codec, self.max_bytes = codec, max_bytes
        _require(configuration is None or type(configuration) is dict)
        self.configuration_request = configuration
        _require(resources is None or type(resources) is dict)
        requested = resources if resources is not None else {}
        _require(
            all(
                type(name) is str and name in ("cpu_units", "memory_bytes", "log_bytes")
                for name in requested
            )
        )
        _require(
            all(
                type(amount) is int and 0 <= amount <= 2**64 - 1
                for amount in requested.values()
            )
        )
        self.resource_requests = types.MappingProxyType(
            {name: str(amount) for name, amount in requested.items()}
        )
        self.__wrapped__, self.task_id = function, task_id
        self.signature = inspect.signature(function)
        _require(
            all(
                parameter.kind
                in (
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    inspect.Parameter.KEYWORD_ONLY,
                )
                for parameter in self.signature.parameters.values()
            ),
            _CALLABLE,
        )
        self.context_parameter = self.signature.parameters.get("context")
        _require(type(reuse) is bool)
        self.reuse = reuse
        self.input_windows = None
        if input_windows is not ABSENT:
            _require(type(input_windows) is dict)
            _input_windows(input_windows)
            self.input_windows = types.MappingProxyType(dict(input_windows))
        if self.context_parameter is not None:
            parameter = self.context_parameter
            _require(
                parameter.kind is inspect.Parameter.KEYWORD_ONLY
                and parameter.default is inspect.Parameter.empty
                and parameter.annotation
                in (TaskContext, "TaskContext", "flow_sdk.TaskContext"),
                _CALLABLE,
            )
            self.signature = self.signature.replace(
                parameters=[
                    p for p in self.signature.parameters.values() if p.name != "context"
                ]
            )
        _require(not file_names or self.context_parameter is not None, _CALLABLE)
        _require(infer_inputs is None or type(infer_inputs) is bool)
        _require(inputs is None or type(inputs) is dict)
        _require(after is None or type(after) in (list, tuple))
        self.infer_inputs = infer_inputs
        references = dict(inputs or {})
        # A parameter default ``producer.output`` (or ``.named_output(name)``)
        # is the same data binding as ``inputs={parameter: producer}``.
        for name, parameter in self.signature.parameters.items():
            parts = marker_parts(parameter.default)
            if parts is None:
                continue
            producer, output = parts
            _require(isinstance(producer, Task), detail="dependency default must name a task")
            _require(name not in references,
                     detail=f"parameter {name} has both a dependency default and an inputs binding")
            references[name] = producer if output is None else parameter.default
        self.input_references = types.MappingProxyType(references)
        self.after_references = tuple(after or ())
        _require(self.input_references.keys() <= self.signature.parameters.keys())
        for reference in (*self.input_references.values(), *self.after_references):
            if type(reference) is str:
                _identifier(reference, True)
            elif type(reference) is not DependencyMarker:
                _require(isinstance(reference, (Task, TaskRef)))
        self._declaration_identity = object()

    @property
    def output(self) -> _R:
        """Dependency marker for this task's one output, typed as its return type.

        Use it only as a consumer parameter default:
        ``def consumer(rows: list[dict] = producer.output)``. Any other use
        raises ``DependencyMarkerError``.
        """
        _require(len(self.outputs) == 1,
                 detail="task declares several outputs; use named_output(name)")
        return DependencyMarker(self)  # type: ignore[return-value]

    def named_output(self, name: str) -> Any:
        """Dependency marker for one declared output, for a parameter default."""
        _require(_identifier(name) in self.outputs, detail="unknown output name")
        return DependencyMarker(self, name)

    def __call__(self, *args, **kwargs):
        graph = _active.get()
        if not isinstance(graph, DAG):
            raise AuthoringError(_INVALID)
        try:
            arguments = self.signature.bind_partial(*args, **kwargs)
        except TypeError:
            raise AuthoringError(_INVALID) from None
        _require(self.input_references.keys().isdisjoint(arguments.arguments),
                 detail="duplicate explicit input")
        arguments.apply_defaults()
        for parameter in self.input_references:
            arguments.arguments.pop(parameter, None)
        if not graph._infers(self):
            _require(
                all(
                    name in arguments.arguments or name in self.input_references
                    for name in self.signature.parameters
                ),
                detail="required parameter needs an input binding",
            )
        return graph._call(self, arguments.arguments)


@overload
def task(function: Callable[_P, _R], /) -> Task[_P, _R]: ...


@overload
def task(
    function: None = None,
    /,
    *,
    task_id: str | None = None,
    codec: str = "json",
    max_bytes: int | None = None,
    configuration: dict[str, Any] | None = None,
    optional: bool = False,
    output_name: str = "result",
    outputs: dict[str, Output] | None = None,
    resources: dict[str, int] | None = None,
    reuse: bool = False,
    input_windows: dict[str, RequiredInputWindow] | types.EllipsisType = ABSENT,
    trigger_rule: str = "all_success",
    branch: bool = False,
    inputs: dict[str, str | Task | TaskRef] | None = None,
    after: list[str | Task | TaskRef] | tuple[str | Task | TaskRef, ...] | None = None,
    infer_inputs: bool | None = None,
) -> Callable[[Callable[_P, _R]], Task[_P, _R]]: ...


def task(
    function: Callable[..., Any] | None = None,
    *,
    task_id: str | None = None,
    codec: str = "json",
    max_bytes: int | None = None,
    configuration: dict[str, Any] | None = None,
    optional: bool = False,
    output_name: str = "result",
    outputs: dict[str, Output] | None = None,
    resources: dict[str, int] | None = None,
    reuse: bool = False,
    input_windows: dict[str, RequiredInputWindow] | types.EllipsisType = ABSENT,
    trigger_rule: str = "all_success",
    branch: bool = False,
    inputs: dict[str, str | Task | TaskRef] | None = None,
    after: list[str | Task | TaskRef] | tuple[str | Task | TaskRef, ...] | None = None,
    infer_inputs: bool | None = None,
) -> Task | Callable[[Callable[..., Any]], Task]:
    """Declare a task; bind data or control using paths, tasks or concrete refs.

    A parameter default can declare a data binding instead of ``inputs``:
    ``def consumer(rows: list[dict] = producer.output)`` is the same as
    ``inputs={"rows": producer}``; ``producer.named_output("slot")`` selects
    one declared output. Define the producer first (Python evaluates defaults
    when the function is defined); use ``inputs`` for a forward reference.
    """

    def decorate(function):
        return Task(
            function,
            task_id=task_id,
            codec=codec,
            max_bytes=max_bytes,
            configuration=configuration,
            resources=resources,
            reuse=reuse,
            optional=optional,
            output_name=output_name,
            outputs=outputs,
            input_windows=input_windows,
            trigger_rule=trigger_rule,
            branch=branch,
            inputs=inputs,
            after=after,
            infer_inputs=infer_inputs,
        )

    return decorate(function) if function is not None else decorate


class AssetKey(tuple):
    """Stable logical identity, independent of producer/function names."""

    def __new__(cls, namespace: str, path: list[str] | tuple[str, ...]):
        _identifier(namespace)
        _require(type(path) in (list, tuple) and 0 < len(path) <= 32)
        return tuple.__new__(
            cls, (namespace, tuple(_identifier(part) for part in path))
        )

    def as_dict(self):
        return dict(namespace=self[0], path=list(self[1]))


class AssetRef:
    """Select one declared output of a multi-asset producer."""

    def __init__(self, producer: "Task | GraphAsset", output_name: str):
        _require(
            type(producer) in (Task, GraphAsset) and hasattr(producer, "asset_keys")
        )
        _identifier(output_name)
        _require(output_name in producer.asset_keys)
        self.producer, self.output_name = producer, output_name


def _asset_scope(scope):
    selected = (
        scope
        if scope is not None
        else dict(name=["local"], account_scope="local", resource_scope="local")
    )
    _require(
        type(selected) is dict
        and set(selected) == {"name", "account_scope", "resource_scope"}
    )
    _require(type(selected["name"]) in (list, tuple) and selected["name"])
    return dict(
        name=[_identifier(part) for part in selected["name"]],
        account_scope=_identifier(selected["account_scope"]),
        resource_scope=_identifier(selected["resource_scope"]),
    )


class _DeclaredAsset:
    """Construction-only declaration. It is not a callable, task or Result."""

    __slots__ = (
        "_key",
        "_scope",
        "_reference",
        "_target",
        "_inputs",
        "_expression",
        "_registered",
    )
    _key: AssetKey
    _scope: dict[str, Any]
    _reference: dict[str, Any] | None
    _target: Any
    _inputs: tuple[Any, ...]
    _expression: str | None
    _registered: dict[str, Any] | None

    def __init__(
        self,
        key,
        scope,
        reference=None,
        target=None,
        inputs=(),
        expression=None,
        registered=None,
    ):
        _require(type(key) is AssetKey)
        object.__setattr__(self, "_key", key)
        object.__setattr__(self, "_scope", _asset_scope(scope))
        object.__setattr__(self, "_reference", copy.deepcopy(reference))
        object.__setattr__(self, "_target", target)
        object.__setattr__(self, "_inputs", tuple(inputs))
        object.__setattr__(self, "_expression", expression)
        object.__setattr__(self, "_registered", copy.deepcopy(registered))

    @property
    def key(self):
        return self._key

    @property
    def scope(self):
        return copy.deepcopy(self._scope)

    @property
    def reference(self):
        return copy.deepcopy(self._reference)

    @property
    def target(self):
        return self._target

    @property
    def inputs(self):
        return self._inputs

    @property
    def expression(self):
        return self._expression

    @property
    def registered(self):
        return copy.deepcopy(self._registered)

    def __setattr__(self, name, value=None):
        raise AttributeError("read-only asset declaration")

    __delattr__ = __setattr__


def external_asset(
    *, key: AssetKey, reference: dict[str, Any], scope: dict[str, Any] | None = None
) -> _DeclaredAsset:
    """Declare external metadata; ordinary authorized task code performs any read."""
    fields = {
        "namespace",
        "account_scope",
        "resource_scope",
        "locator",
        "read_binding",
        "version_id",
        "native_result_id",
        "schema_id",
        "observed_at_ms",
        "expires_at_ms",
        "integrity_digest",
        "observation_ids",
        "read_contract_id",
    }
    _require(type(reference) is dict and set(reference) == fields)
    _value(reference)
    for name in ("namespace", "account_scope", "resource_scope"):
        _identifier(reference[name])
    _require(
        type(reference["locator"]) is str
        and reference["locator"]
        and not any(
            ord(char) < 32 or 127 <= ord(char) < 160 for char in reference["locator"]
        )
    )
    mode = reference["read_binding"]
    _require(mode in ("LOCATION_ONLY", "DECLARED_VERSION", "NATIVE_RESULT"))
    if mode == "LOCATION_ONLY":
        _require(
            all(
                reference[name] is None
                for name in ("version_id", "native_result_id", "read_contract_id")
            )
        )
    elif mode == "DECLARED_VERSION":
        _require(
            type(reference["version_id"]) is str
            and reference["version_id"]
            and type(reference["read_contract_id"]) is str
            and reference["native_result_id"] is None
        )
    else:
        _require(
            type(reference["native_result_id"]) is str
            and reference["version_id"] is None
            and reference["read_contract_id"] is None
        )

    def content_id(value, domain):
        prefix = domain + ":sha256:"
        _require(type(value) is str and value.startswith(prefix))
        suffix = value[len(prefix) :]
        _require(
            len(suffix) == 64 and all(char in "0123456789abcdef" for char in suffix)
        )

    for field, domain in (
        ("native_result_id", "result"),
        ("schema_id", "contract"),
        ("read_contract_id", "contract"),
    ):
        if reference[field] is not None:
            content_id(reference[field], domain)
    observed = reference["observed_at_ms"]
    for text in (observed, reference["expires_at_ms"]):
        if text is not None:
            _require(
                type(text) is str
                and text.isascii()
                and text.isdecimal()
                and 0 < len(text) <= 20
            )
            _require(str(int(text)) == text and int(text) <= 2**64 - 1)
    _require(observed is not None)
    _require(
        reference["expires_at_ms"] is None
        or int(reference["expires_at_ms"]) > int(observed)
    )
    _require(type(reference["observation_ids"]) is list)
    for value in reference["observation_ids"]:
        content_id(value, "observation")
    _require(reference["observation_ids"] == sorted(set(reference["observation_ids"])))
    digest = reference["integrity_digest"]
    if digest is not None:
        _require(
            type(digest) is str
            and digest.startswith("sha256:")
            and len(digest) == 71
            and all(char in "0123456789abcdef" for char in digest[7:])
        )
    value = _DeclaredAsset(key, scope, reference=reference)
    _require(
        all(
            value.scope[name] == reference[name]
            for name in ("account_scope", "resource_scope")
        )
    )
    return value


def _asset_key(value):
    if type(value) is AssetKey:
        return value
    if type(value) is _DeclaredAsset:
        return value.key
    if type(value) is AssetRef:
        return value.producer.asset_keys[value.output_name]
    _require(
        type(value) in (Task, GraphAsset)
        and hasattr(value, "asset_keys")
        and len(value.asset_keys) == 1
    )
    return next(iter(value.asset_keys.values()))


def virtual_asset(
    *,
    key: AssetKey,
    target: "AssetKey | AssetRef | Task | GraphAsset | _DeclaredAsset",
    scope: dict[str, Any] | None = None,
) -> _DeclaredAsset:
    """Declare a local exact alias; no expression evaluation or materialization."""
    _asset_key(target)
    return _DeclaredAsset(key, scope, target=target)


def view_asset(
    *,
    key: AssetKey,
    inputs: list[Any] | tuple[Any, ...],
    expression: str,
    scope: dict[str, Any] | None = None,
) -> _DeclaredAsset:
    """Declare an opaque VIEW and dependency set, never an expression evaluator."""
    _require(type(inputs) in (list, tuple) and type(expression) is str and expression)
    _require(len(inputs) <= _construction_limits.get().edges, _LIMIT)
    _value(expression)
    keys = [_asset_key(value) for value in inputs]
    _require(len(set(keys)) == len(keys))
    ordered = sorted(inputs, key=_asset_key)
    return _DeclaredAsset(key, scope, inputs=ordered, expression=expression)


def registered_asset(
    *,
    key: AssetKey,
    target_binding_id: str,
    target_key: AssetKey,
    scope: dict[str, Any] | None = None,
) -> _DeclaredAsset:
    """Pin exact existing metadata, never select data or execute its producer."""
    prefix = "asset_binding:sha256:"
    _require(type(target_binding_id) is str and target_binding_id.startswith(prefix))
    _require(
        len(target_binding_id) == len(prefix) + 64
        and all(char in "0123456789abcdef" for char in target_binding_id[len(prefix) :])
    )
    _require(type(target_key) is AssetKey)
    return _DeclaredAsset(
        key,
        scope,
        registered=dict(
            target_binding_id=target_binding_id, target_key=target_key.as_dict()
        ),
    )


def _collect_asset(value, declarations, limit):
    pending = [value]
    while pending:
        item = pending.pop()
        if type(item) is not _DeclaredAsset:
            continue
        prior = declarations.get(item.key)
        _require(prior is None or prior is item)
        if prior is not None:
            continue
        _require(len(declarations) < limit, _LIMIT)
        declarations[item.key] = item
        if item.target is not None:
            pending.append(item.target)
        pending.extend(item.inputs)


def _asset_metadata(signature, outputs, keys, inputs, scope):
    _require(type(keys) is dict and 0 < len(keys) <= 1024)
    _require(all(type(key) is AssetKey for key in keys.values()))
    _require(len(set(keys.values())) == len(keys))
    _require(inputs is None or type(inputs) is dict)
    selected_scope = (
        scope
        if scope is not None
        else dict(name=["local"], account_scope="local", resource_scope="local")
    )
    _require(
        type(selected_scope) is dict
        and set(selected_scope) == {"name", "account_scope", "resource_scope"}
    )
    _require(type(selected_scope["name"]) in (list, tuple) and selected_scope["name"])
    checked_scope = dict(
        name=[_identifier(part) for part in selected_scope["name"]],
        account_scope=_identifier(selected_scope["account_scope"]),
        resource_scope=_identifier(selected_scope["resource_scope"]),
    )
    _require(set(keys) <= set(outputs))
    try:
        arguments = (
            signature.bind_partial() if inputs is None else signature.bind(**inputs)
        )
    except TypeError:
        raise AuthoringError(_INVALID) from None
    arguments.apply_defaults()
    bindings: dict[str, Any] = {}
    for name, value in arguments.arguments.items():
        _require(type(value) is not DependencyMarker,
                 detail="dependency defaults apply to @task; assets bind through inputs")
        if type(value) is _DeclaredAsset:
            bindings[name] = value
        elif type(value) in (Task, GraphAsset):
            _require(hasattr(value, "asset_keys") and len(value.outputs) == 1)
            bindings[name] = AssetRef(value, next(iter(value.outputs)))
        elif type(value) is AssetRef:
            bindings[name] = AssetRef(value.producer, value.output_name)
        elif type(value) is BindingRef:
            bindings[name] = copy.deepcopy(value)
        else:
            _value(value)
            bindings[name] = copy.deepcopy(value)
    return (
        types.MappingProxyType(dict(keys)),
        checked_scope,
        types.MappingProxyType(bindings),
    )


def _asset_task(
    function,
    keys,
    inputs,
    scope,
    outputs,
    max_bytes,
    resources,
    task_id,
    input_windows=ABSENT,
):
    declaration = Task(
        function,
        task_id=task_id,
        outputs=outputs,
        max_bytes=max_bytes,
        resources=resources,
        input_windows=input_windows,
    )
    declaration.asset_keys, declaration.asset_scope, declaration.asset_inputs = (
        _asset_metadata(
            declaration.signature,
            declaration.outputs,
            keys,
            inputs,
            scope,
        )
    )
    return declaration


def asset(
    function: Callable[..., Any] | None = None,
    *,
    key: AssetKey,
    task_id: str | None = None,
    inputs: dict[str, Any] | None = None,
    scope: dict[str, Any] | None = None,
    codec: str = "json",
    max_bytes: int | None = None,
    resources: dict[str, int] | None = None,
    input_windows: dict[str, RequiredInputWindow] | types.EllipsisType = ABSENT,
) -> Task | Callable[[Callable[..., Any]], Task]:
    """Declare one asset producer; native construction owns graph validation."""

    def decorate(function):
        declaration = _asset_task(
            function,
            {"result": key},
            inputs,
            scope,
            {"result": Output(codec=codec)},
            max_bytes,
            resources,
            task_id,
            input_windows,
        )
        declaration.explicit_outputs = False
        return declaration

    return decorate(function) if function is not None else decorate


def multi_asset(
    *,
    assets: dict[str, AssetKey],
    task_id: str | None = None,
    inputs: dict[str, Any] | None = None,
    scope: dict[str, Any] | None = None,
    outputs: dict[str, Output] | None = None,
    max_bytes: int | None = None,
    resources: dict[str, int] | None = None,
    input_windows: dict[str, RequiredInputWindow] | types.EllipsisType = ABSENT,
) -> Callable[[Callable[..., Any]], Task]:
    """Bind multiple logical assets to one computation's explicit output ports."""
    _require(type(assets) is dict)
    keys = dict(assets)

    def decorate(function):
        contracts = (
            outputs if outputs is not None else {name: Output() for name in keys}
        )
        return _asset_task(
            function,
            keys,
            inputs,
            scope,
            contracts,
            max_bytes,
            resources,
            task_id,
            input_windows,
        )

    return decorate


class GraphAsset:
    """A construction-time task graph exporting existing terminal outputs.

    The factory is never a worker. All its declared tasks must be ancestors of
    its returned output, so selecting that output cannot hide internal effects.
    """

    def __init__(
        self, function, *, key=None, assets=None, graph_id=None, inputs=None, scope=None
    ):
        _require(_sync_function(function), _CALLABLE)
        _require((key is not None) != (assets is not None))
        _require(assets is None or type(assets) is dict)
        keys = {"result": key} if assets is None else dict(assets)
        for name in keys:
            _identifier(name)
        self._multiple = assets is not None
        if graph_id is not None:
            _identifier(graph_id, True)
        self.__wrapped__ = function
        self.task_id = graph_id
        self.signature = inspect.signature(function)
        _require(
            "context" not in self.signature.parameters
            and all(
                parameter.kind
                in (
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    inspect.Parameter.KEYWORD_ONLY,
                )
                for parameter in self.signature.parameters.values()
            ),
            _CALLABLE,
        )
        self.outputs = types.MappingProxyType({name: Output() for name in keys})
        self.asset_keys, self.asset_scope, self.asset_inputs = _asset_metadata(
            self.signature,
            self.outputs,
            keys,
            inputs,
            scope,
        )

    def __call__(self, *args, **kwargs):
        graph = _active.get()
        if not isinstance(graph, DAG):
            raise AuthoringError(_INVALID)
        try:
            arguments = self.signature.bind(*args, **kwargs)
        except TypeError:
            raise AuthoringError(_INVALID) from None
        arguments.apply_defaults()
        return graph._compose_asset(self, arguments.arguments)


def graph_asset(
    function=None,
    *,
    key: AssetKey,
    graph_id=None,
    inputs=None,
    scope=None,
):
    """Declare one asset produced by a finite ordinary task graph.

    Return an OutputRef owned by the new graph. Multiple terminal task ports
    retain their complete native footprint; this export names only one asset.
    """

    def decorate(function):
        return GraphAsset(
            function, key=key, graph_id=graph_id, inputs=inputs, scope=scope
        )

    return decorate(function) if function is not None else decorate


def graph_multi_asset(
    *, assets: dict[str, AssetKey], graph_id=None, inputs=None, scope=None
):
    """Export distinct ports of one graph's terminal task as named assets.

    Return a dictionary mapping every export name to its concrete OutputRef.
    All refs must belong to the same new terminal computation; native selection
    therefore retains the complete output/effect and ancestor footprint.
    """
    _require(type(assets) is dict)
    keys = dict(assets)

    def decorate(function):
        return GraphAsset(
            function, assets=keys, graph_id=graph_id, inputs=inputs, scope=scope
        )

    return decorate


def _provider_declaration():
    raise RuntimeError("Native driver dispatch required")


def http_version(
    credential=None,
    *,
    resource=None,
    endpoint=None,
    account_scope=None,
    resource_scope=None,
    subject_id=None,
    task_id="http_version",
    resources=None,
):
    if resource is not None:
        _require(
            all(
                value is None
                for value in (
                    credential,
                    endpoint,
                    account_scope,
                    resource_scope,
                    subject_id,
                )
            )
        )
        return provider_operation(
            "rustflow.http-version.v1",
            "read_version",
            resource=resource,
            task_id=task_id,
            resources=resources,
        )
    _require(
        type(credential) is BindingRef and credential.binding.get("kind") == "secret"
    )
    _require(
        all(
            type(value) is str
            for value in (endpoint, account_scope, resource_scope, subject_id)
        )
    )
    return provider_operation(
        "rustflow.http-version.v1",
        "read_version",
        task_id=task_id,
        resources=resources,
        credential=credential,
        endpoint=endpoint,
        account_scope=account_scope,
        resource_scope=resource_scope,
        subject_id=subject_id,
    )


def provider_operation(
    provider_id,
    operation,
    *,
    resource="",
    outputs=("data", "check", "metrics"),
    task_id=None,
    resources=None,
    **bindings,
):
    _require(type(provider_id) is str and type(operation) is str)
    _require(
        type(outputs) in (list, tuple) and all(type(name) is str for name in outputs)
    )
    _require(
        all(
            name.isascii() and name.isidentifier() and name != "context"
            for name in bindings
        )
    )
    declaration = Task(
        _provider_declaration,
        task_id=task_id or operation,
        outputs={name: Output() for name in outputs},
        resources=resources,
    )
    declaration.signature = inspect.Signature(
        [
            inspect.Parameter(name, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            for name in bindings
        ]
    )
    _require(type(resource) is str)
    declaration.provider = dict(
        provider_id=provider_id, operation=operation, resource_ref=resource
    )
    return declaration(**bindings)


def _encode_keyed_rows(
    rows, *, input_names, max_bytes: int, max_rows: int = 1024
) -> bytes:
    """Development encoder for a DAG.keyed_map managed file; not public API.

    Python's NFC keys determine local order and duplicate checks, but the
    accepted file preserves each original spelling. Native normalization and
    profile-dependent admission remain authoritative.
    """
    _require(type(max_bytes) is int and 0 < max_bytes <= 2**63 - 1, _LIMIT)
    _require(type(max_rows) is int and 0 <= max_rows <= 2**63 - 1, _LIMIT)
    _require(
        type(input_names) in (tuple, list), "INVALID_EXPANSION_INPUTS"
    )
    _require(len(input_names) <= 1024, _LIMIT)
    names = {_identifier(name) for name in input_names}
    _require(len(names) == len(input_names), "INVALID_EXPANSION_INPUTS")
    pending: dict[bytes, bytes] = {}
    remaining = max_bytes
    for index, pair in enumerate(rows):
        _require(index < max_rows, _LIMIT)
        _require(type(pair) in (tuple, list) and len(pair) == 2, "INVALID_EXPANSION_ROW")
        key, inputs = pair
        _require(type(key) is str, "INVALID_EXPANSION_KEY")
        _require(len(key) <= 1024, _LIMIT)
        try:
            _require(len(key.encode("utf-8")) <= 1024, _LIMIT)
            key_bytes = unicodedata.normalize("NFC", key).encode("utf-8")
        except UnicodeEncodeError:
            raise AuthoringError("INVALID_EXPANSION_KEY") from None
        _require(len(key_bytes) <= 1024, _LIMIT)
        _require(key_bytes not in pending, "DUPLICATE_EXPANSION_KEY")
        _require(
            type(inputs) is dict
            and len(inputs) == len(names)
            and all(type(name) is str for name in inputs)
            and inputs.keys() == names,
            "INVALID_EXPANSION_INPUTS",
        )
        budget = [4096, 16384]
        try:
            row = {
                "key": key,
                "inputs": {
                    name: _value(value, budget=budget) for name, value in inputs.items()
                },
            }
            encoded = (
                json.dumps(
                    row, ensure_ascii=False, sort_keys=True, separators=(",", ":")
                )
                + "\n"
            ).encode("utf-8")
        except UnicodeEncodeError:
            raise AuthoringError("INVALID_EXPANSION_INPUTS") from None
        remaining -= len(encoded)
        _require(remaining >= 0, _LIMIT)
        pending[key_bytes] = encoded
    return b"".join(pending[key] for key in sorted(pending))


def _keyed_expansion_specs(value):
    """Validate the closed wire declaration without changing its candidates."""
    _require(
        type(value) is dict
        and set(value) == {"format_version", "templates"}
        and type(value["format_version"]) is int
        and value["format_version"] in (1, 2)
        and type(value["templates"]) is list
        and value["templates"]
    )
    _require(len(value["templates"]) <= _construction_limits.get().nodes, _LIMIT)
    templates, paths = [], set()
    for item in value["templates"]:
        _require(
            type(item) is dict and set(item) == {"task_path", "producer", "input_names"}
        )
        path = _identifier(item["task_path"], True)
        _require(path not in paths)
        paths.add(path)
        producer = item["producer"]
        _require(
            type(producer) is dict and set(producer) == {"task_path", "output_name"}
        )
        source = _identifier(producer["task_path"], True)
        port = _identifier(producer["output_name"])
        _require(source != path)
        names = item["input_names"]
        _require(type(names) is list)
        _require(len(names) <= _construction_limits.get().edges, _LIMIT)
        checked_names = [_identifier(name) for name in names]
        _require(len(set(checked_names)) == len(checked_names))
        templates.append(
            dict(
                task_path=path,
                producer=dict(task_path=source, output_name=port),
                input_names=sorted(checked_names),
            )
        )
    return dict(
        format_version=value["format_version"],
        templates=sorted(templates, key=lambda item: item["task_path"]),
    )


class DAG:
    _group: tuple[str, ...]
    _token: contextvars.Token["DAG | None"] | None
    infer_inputs = False

    def __init__(
        self,
        dag_id,
        *,
        parameters=None,
        declarations=(),
        partition_predecessors=ABSENT,
        keyed_expansions_version=1,
        infer_inputs=False,
    ):
        _require(
            type(keyed_expansions_version) is int
            and keyed_expansions_version in (1, 2)
        )
        self._keyed_expansions_version = keyed_expansions_version
        _require(type(infer_inputs) is bool)
        if infer_inputs:
            self.infer_inputs = True
        predecessor_groups = None
        if partition_predecessors is not ABSENT:
            _predecessor_groups(partition_predecessors)
            predecessor_groups = types.MappingProxyType(dict(partition_predecessors))
        self._partition_predecessors = predecessor_groups
        self._generated_predecessors: list[
            tuple[str, _PredecessorDeclarationRange, PredecessorGroup]
        ] = []
        self._budget = _construction_limits.get()
        self.dag_id = _identifier(dag_id)
        _require(parameters is None or type(parameters) is dict)
        for name in parameters or {}:
            _identifier(name)
        self.parameters = _value(parameters or {})
        self._calls, self._edges, self._paths, self._occurrences = [], [], set(), {}
        self._output_names = {}
        self._token = None
        self._group, self._groups = (), set()
        self._asset_exports: dict[
            str, types.MappingProxyType[str, tuple[str, str]]
        ] = {}
        self._call_tokens: dict[str, object] = {}
        self._keyed_expansions: list[dict[str, Any]] = []
        self._symbolic_paths: set[str] = set()
        self._symbolic_assets: dict[AssetKey, tuple[str, str]] = {}
        self._declarations: dict[AssetKey, _DeclaredAsset] = {}
        self._declared_reads: list[dict[str, Any]] = []
        _require(type(declarations) in (list, tuple))
        for declaration in declarations:
            _require(type(declaration) is _DeclaredAsset)
            _collect_asset(declaration, self._declarations, self._budget.nodes)

    def __enter__(self):
        _require(_active.get() is None and self._token is None)
        self._token = _active.set(self)
        return self

    def __exit__(self, *error):
        _require(_active.get() is self)
        token = self._token
        if token is None:
            raise AuthoringError(_INVALID)
        _active.reset(token)
        self._token = None

    def _edge_count(self):
        return len(self._edges) + getattr(self, "_pending_edges", 0)

    def _edge(self, source, target, kind, output, input_name):
        _require(self._edge_count() < self._budget.edges, _LIMIT)
        self._edges.append(
            dict(
                from_task=source,
                to_task=target,
                kind=kind,
                output_name=output,
                input_name=input_name,
            )
        )

    def _prepare_keyed_expansions(self, templates):
        declaration = _keyed_expansion_specs(
            dict(format_version=self._keyed_expansions_version, templates=templates)
        )
        calls = {path: (task, bindings) for path, task, bindings in self._calls}
        template_paths = {item["task_path"] for item in declaration["templates"]}
        edges = list(self._edges)
        for item in declaration["templates"]:
            path, producer = item["task_path"], item["producer"]
            source, port = producer["task_path"], producer["output_name"]
            _require(path in calls and source in calls and source not in template_paths)
            task, bindings = calls[path]
            producer_task, _ = calls[source]
            _require(_trigger_rule(task.trigger_rule) == "all_success")
            _trigger_rule(producer_task.trigger_rule)
            _require(
                all(
                    binding.get("kind") != "collection" for binding in bindings.values()
                )
            )
            for name in item["input_names"]:
                _require(name in bindings)
                binding = bindings[name]
                _require(type(binding) is dict and set(binding) == {"kind", "value"})
                _require(binding["kind"] == "literal")
                _tagged_value(binding["value"])
            # Public Task/Output metadata is mutable: recheck, never repair it.
            for current in (task, producer_task):
                _require(type(current.outputs) in (dict, types.MappingProxyType))
                _require(
                    tuple(current.outputs)
                    == self._output_names[path if current is task else source]
                )
                for name, spec in current.outputs.items():
                    _identifier(name)
                    _require(type(spec) is Output)
                    Output(codec=spec.codec, optional=spec.optional)
                file_count = sum(
                    spec.codec == "file" for spec in current.outputs.values()
                )
                _require(
                    (not file_count and current.max_bytes is None)
                    or (
                        file_count
                        and type(current.max_bytes) is int
                        and 0 < current.max_bytes <= (2**63 - 1) // file_count
                        and current.context_parameter is not None
                    ),
                    _LIMIT,
                )
            _require(port in producer_task.outputs)
            spec = producer_task.outputs[port]
            _require(spec.codec == "file" and spec.optional is False, _CODEC)
            edge = dict(
                from_task=source,
                to_task=path,
                kind="CONTROL",
                output_name=None,
                input_name=None,
            )
            if edge not in edges:
                edges.append(edge)
        _require(len(edges) + getattr(self, "_pending_edges", 0) <= self._budget.edges, _LIMIT)
        return declaration, edges

    def keyed_map(self, template_call, producer_output, *, input_names: list[str]):
        """Declare a keyed role without executing or enumerating it.

        Pass an empty list when discovery supplies only stable child keys.
        Each child then retains all of the template's existing input bindings.
        """
        active = _active.get()
        if hasattr(active, "_blueprint_parent") and active is not self:
            owner = active._blueprint_parent
            while owner is not self and hasattr(owner, "_blueprint_parent"):
                owner = owner._blueprint_parent
            _require(owner is self)
            # Retain the public receiver's reference/type error precedence.
            for reference in (template_call, producer_output):
                _require(type(reference) in (TaskRef, OutputRef))
                owner = active
                while reference._dag is not owner and owner is not self:
                    owner = owner._blueprint_parent
                _require(reference._dag is owner)
                reference._validate()
            active.keyed_map(
                active._blueprint_reference(template_call),
                active._blueprint_reference(producer_output),
                input_names=input_names,
            )
            return template_call
        for reference in (template_call, producer_output):
            _require(type(reference) in (TaskRef, OutputRef) and reference._dag is self)
            reference._validate()
            _require(not reference._symbolic)
            _identifier(reference.task_path, True)
            if type(reference) is OutputRef:
                _require(reference.mapping_relation_id is None)
                _require(
                    reference.output_name in self._output_names[reference.task_path]
                )
        if type(producer_output) is OutputRef:
            port = producer_output.output_name
        else:
            names = self._output_names[producer_output.task_path]
            _require(len(names) == 1)
            port = names[0]
        candidate = dict(
            task_path=template_call.task_path,
            producer=dict(task_path=producer_output.task_path, output_name=port),
            input_names=input_names,
        )
        declaration, edges = self._prepare_keyed_expansions(
            [*self._keyed_expansions, candidate]
        )
        self._keyed_expansions = declaration["templates"]
        self._edges = edges
        return template_call

    def _proposed_path(self, declaration, occurrences):
        name = declaration.__wrapped__.__name__
        key = self._group + (name,)
        occurrence = occurrences.get(key, 0) + 1
        short = _identifier(
            declaration.task_id
            if declaration.task_id is not None
            else name
            if occurrence == 1
            else name + "_" + str(occurrence),
            True,
        )
        path = _identifier("/".join((*self._group, short)), True)
        return key, occurrence, path

    def _infers(self, declaration):
        return self.infer_inputs if declaration.infer_inputs is None else declaration.infer_inputs

    def _resolved_dependencies(self, members=None):
        requests = getattr(self, "_dependency_requests", None)
        if requests is None:
            return {}, []
        by_declaration = {}
        for path, task, _ in self._calls:
            if members is None or path in members:
                by_declaration.setdefault(task._declaration_identity, []).append(path)

        def resolve(reference):
            if isinstance(reference, Task):
                candidates = by_declaration.get(reference._declaration_identity, ())
                _require(len(candidates) <= 1, detail="ambiguous task reference; select an invocation")
                path = candidates[0] if candidates else None
            else:
                path = reference
            if members is not None and path not in members:
                return None
            _require(path in self._paths, detail="unknown upstream task")
            return path

        bindings, edges = {}, []
        for target, (inputs, after) in requests.items():
            if members is not None and target not in members:
                continue
            for name, reference in inputs.items():
                selected = None
                if (parts := marker_parts(reference)) is not None:
                    reference, selected = parts
                source = resolve(reference)
                if source is None:
                    continue
                ports = self._output_names[source]
                if selected is None:
                    _require(len(ports) == 1, detail="upstream task requires an explicit output")
                    port = ports[0]
                else:
                    _require(selected in ports, detail="unknown output reference")
                    port = selected
                bindings.setdefault(target, {})[name] = dict(
                    kind="output", task_path=source, output_name=port,
                )
                edges.append(dict(from_task=source, to_task=target, kind="DATA",
                                  output_name=port, input_name=name))
            for reference in after:
                source = resolve(reference)
                if source is not None:
                    edges.append(dict(from_task=source, to_task=target, kind="CONTROL",
                                      output_name=None, input_name=None))
        return bindings, edges

    def _call(self, declaration, arguments):
        _trigger_rule(declaration.trigger_rule)
        _branch_contract(declaration)
        _require(len(self._calls) < self._budget.nodes, _LIMIT)
        key, occurrence, path = self._proposed_path(declaration, self._occurrences)
        if path in self._paths:
            raise _DuplicateTaskPath(self, path)
        _require(path not in self._asset_exports)
        bindings = {}
        edges = []
        pending_inputs = {}
        after = []
        for reference in declaration.after_references:
            if isinstance(reference, TaskRef):
                if hasattr(self, "_blueprint_reference"):
                    reference = self._blueprint_reference(reference)
                _require(reference._dag is self, detail="task reference belongs to another graph")
                reference._validate()
                reference = reference.task_path
            after.append(reference)
        parameters = declaration.signature.parameters
        # A dependency default that apply_defaults filled in is the binding
        # itself; any other marker passed as an argument is not a value.
        arguments = {
            name: value for name, value in arguments.items()
            if not (type(value) is DependencyMarker and name in declaration.input_references
                    and value is parameters[name].default)
        }
        _require(all(type(value) is not DependencyMarker for value in arguments.values()),
                 detail="a dependency marker is valid only as a task parameter default")
        _require(declaration.input_references.keys().isdisjoint(arguments),
                 detail="duplicate explicit input")
        supplied = {**arguments, **declaration.input_references}
        if self._infers(declaration):
            for name, parameter in declaration.signature.parameters.items():
                if name not in supplied and parameter.default is inspect.Parameter.empty:
                    pending_inputs[name] = "/".join((*self._group, name))
        declarations = (
            dict(self._declarations)
            if any(type(value) is _DeclaredAsset for value in arguments.values())
            else None
        )
        reads = []
        prerequisites: set[str] = set()
        for name, value in supplied.items():
            if (isinstance(value, Task) or type(value) is DependencyMarker
                    or (name in declaration.input_references and type(value) is str)):
                pending_inputs[name] = value
                continue
            if name in declaration.input_references and hasattr(self, "_blueprint_reference"):
                value = self._blueprint_reference(value)
            if type(value) is _DeclaredAsset:
                _collect_asset(value, declarations, self._budget.nodes)
                requested = value.key
                value = self._declared_argument(value, declarations, prerequisites)
                if type(value) is dict:
                    _require(not declaration.reuse)
                reads.append(
                    dict(task_path=path, input_name=name, key=requested.as_dict())
                )
            if type(value) is BindingRef:
                bindings[name] = dict(value.binding)
            elif isinstance(value, (OutputRef, CollectionRef)):
                _require(value._dag is self)
                value._validate()
                if not value._symbolic:
                    _require(value.output_name in self._output_names[value.task_path],
                             detail="unknown output reference")
                bindings[name] = dict(
                    kind="collection" if isinstance(value, CollectionRef) else "output",
                    task_path=value.task_path,
                    output_name=value.output_name,
                )
                if (
                    isinstance(value, OutputRef)
                    and value.mapping_relation_id is not None
                ):
                    checked = value.mapped(value.mapping_relation_id)
                    bindings[name]["mapping_relation_id"] = checked.mapping_relation_id
                edges.append(
                    dict(
                        from_task=value.task_path,
                        to_task=path,
                        kind="DATA",
                        output_name=value.output_name,
                        input_name=name,
                    )
                )
            elif isinstance(value, TaskRef):
                raise AuthoringError(_INVALID, "select an explicit output from the invocation")
            else:
                bindings[name] = dict(kind="literal", value=_value(value))
        if prerequisites:
            pairs = {
                (
                    self._export_task(edge["from_task"]),
                    self._export_task(edge["to_task"]),
                )
                for edge in (*self._edges, *edges)
            }
            for parent in sorted(prerequisites):
                parent = self._export_task(parent)
                if (parent, path) not in pairs:
                    edges.append(
                        dict(
                            from_task=parent,
                            to_task=path,
                            kind="CONTROL",
                            output_name=None,
                            input_name=None,
                        )
                    )
                    pairs.add((parent, path))
        pending_count = len(pending_inputs) + len(after)
        _require(self._edge_count() + len(edges) + pending_count <= self._budget.edges, _LIMIT)
        _require(len(self._declared_reads) + len(reads) <= self._budget.edges, _LIMIT)
        if declaration.input_windows is not None:
            _input_windows(declaration.input_windows, bindings)
        names = tuple(declaration.outputs)
        # All rejection paths above prepare local state only. Commit once every
        # argument, path and aggregate edge budget has been validated.
        self._occurrences[key] = occurrence
        self._edges.extend(edges)
        self._paths.add(path)
        self._calls.append((path, declaration, bindings))
        if pending_count:
            self.__dict__.setdefault("_dependency_requests", {})[path] = pending_inputs, tuple(after)
            self._pending_edges = getattr(self, "_pending_edges", 0) + pending_count
        self._output_names[path] = names
        self._call_tokens[path] = object()
        if declarations is not None:
            self._declarations = declarations
            self._declared_reads.extend(reads)
        return (
            OutputRef(self, path, names[0]) if len(names) == 1 else TaskRef(self, path)
        )

    def _declared_argument(self, value, declarations, prerequisites):
        requested = value.key
        seen = set()
        while True:
            if type(value) is AssetKey and value in declarations:
                value = declarations[value]
            key = _asset_key(value)
            _require(key not in seen)
            seen.add(key)
            if type(value) is _DeclaredAsset and value.registered is not None:
                pin = value.registered
                return dict(
                    asset_key=requested.as_dict(),
                    target_key=key.as_dict(),
                    target_binding_id=pin["target_binding_id"],
                    expected_target_key=pin["target_key"],
                    reference_strength="EXACT_BINDING_METADATA_REFERENCE",
                    resolution_authority="DECLARATION_ONLY",
                    physical_availability="NOT_EVALUATED",
                )
            if type(value) is _DeclaredAsset and value.expression is not None:
                prerequisites.update(self._view_producers(value, declarations))
                return dict(
                    asset_key=requested.as_dict(),
                    target_key=key.as_dict(),
                    expression=value.expression,
                    input_keys=[_asset_key(item).as_dict() for item in value.inputs],
                    reference_strength="OPAQUE_VIEW_NOT_EVALUATED",
                    resolution_authority="DECLARATION_ONLY",
                )
            if type(value) is _DeclaredAsset and value.reference is not None:
                strength = {
                    "LOCATION_ONLY": "MUTABLE_LOCATION_ONLY",
                    "DECLARED_VERSION": "DECLARED_PINNING_UNVERIFIED",
                    "NATIVE_RESULT": "NATIVE_RESULT_REFERENCE_UNVERIFIED",
                }[value.reference["read_binding"]]
                return dict(
                    asset_key=requested.as_dict(),
                    target_key=key.as_dict(),
                    reference=copy.deepcopy(value.reference),
                    reference_strength=strength,
                    resolution_authority="DECLARATION_ONLY",
                )
            if type(value) is _DeclaredAsset:
                value = value.target
                continue
            if type(value) is AssetRef:
                key = value.producer.asset_keys[value.output_name]
            return self._managed_reference(key)

    def _managed_reference(self, key):
        sources = dict(self._symbolic_assets)
        for path, task, _ in self._calls:
            for port, asset_key in getattr(task, "asset_keys", {}).items():
                _require(
                    asset_key not in sources
                    or self._export(*sources[asset_key]) == (path, port)
                )
                sources[asset_key] = (path, port)
        _require(key in sources)
        path, port = sources[key]
        if path in self._call_tokens:
            return OutputRef(self, path, port)
        return OutputRef._forward(self, path, port)

    def _view_producers(self, view, declarations):
        pending = list(view.inputs)
        seen: set[AssetKey] = set()
        producers: set[str] = set()
        while pending:
            value = pending.pop()
            if type(value) is AssetKey and value in declarations:
                value = declarations[value]
            key = _asset_key(value)
            if key in seen:
                continue
            _require(len(seen) < self._budget.nodes, _LIMIT)
            seen.add(key)
            if type(value) is _DeclaredAsset:
                if value.expression is not None:
                    pending.extend(value.inputs)
                elif value.target is not None:
                    pending.append(value.target)
            else:
                producers.add(self._managed_reference(key).task_path)
        return producers

    def definition(self, context):
        return self._definition(context)

    def _definition(self, context, *, check_mapping_pins=True):
        predecessors = self._partition_predecessors
        if self._generated_predecessors:
            predecessors = _merge_generated_predecessors(
                predecessors, self._generated_predecessors
            )
        keyed_expansions = None
        if self._keyed_expansions:
            keyed_expansions, _ = self._prepare_keyed_expansions(self._keyed_expansions)
        inferred, authored_edges = self._resolved_dependencies()
        edges = [*self._edges, *authored_edges] if authored_edges else self._edges
        if self._asset_exports:
            edges = [self._resolved_edge(edge) for edge in edges]
        if authored_edges:
            order = TopologicalSorter()
            seen = set()
            for edge in edges:
                key = (edge["from_task"], edge["to_task"], edge["kind"],
                       edge["output_name"], edge["input_name"])
                _require(key not in seen, detail="duplicate dependency edge")
                seen.add(key)
                order.add(edge["to_task"], edge["from_task"])
            try:
                order.prepare()
            except CycleError:
                raise AuthoringError(_INVALID, "task graph contains a cycle") from None
        tasks = []
        assets = []
        asset_producers = {}
        for path, declaration, bindings in self._calls:
            trigger_rule = _trigger_rule(declaration.trigger_rule)
            if path in inferred:
                bindings = dict(bindings, **inferred[path])
            bindings = (
                {
                    name: dict(binding, **self._resolved_binding(binding))
                    for name, binding in bindings.items()
                }
                if self._asset_exports
                else bindings
            )
            for output_name, key in getattr(declaration, "asset_keys", {}).items():
                first_path = asset_producers.setdefault(key, path)
                if first_path != path:
                    raise _DuplicateAssetProducer(key, path, first_path)
                assets.append(
                    dict(
                        key=key.as_dict(),
                        task_path=path,
                        output_name=output_name,
                        producer_name=(
                            path
                            if "/" not in path
                            else "task-" + hashlib.sha256(path.encode()).hexdigest()
                        ),
                        scope=copy.deepcopy(declaration.asset_scope),
                    )
                )
            function = declaration.__wrapped__
            provider = getattr(declaration, "provider", None)
            _require(
                provider is not None
                or function.__module__ == context["module_name"]
                or function.__module__ in context.get("prepared_modules", ()),
                _CALLABLE,
            )
            implementation = (
                dict(
                    kind="provider_operation",
                    **provider,
                    contract_id=None,
                    implementation_id=None,
                    environment_id=context["environment_id"],
                )
                if provider is not None
                else dict(
                    kind="python",
                    module=function.__module__,
                    qualname=function.__qualname__ + ".__wrapped__",
                    source_identity=context["implementation_identity"],
                    environment_id=context["environment_id"],
                )
            )
            requested_resources = dict(context["resources"])
            requested_resources.update(declaration.resource_requests)
            if any(spec.codec == "file" for spec in declaration.outputs.values()):
                requested_resources["staging_bytes"] = str(
                    declaration.max_bytes
                    * sum(spec.codec == "file" for spec in declaration.outputs.values())
                )
            tasks.append(
                dict(
                    path=path,
                    implementation=implementation,
                    bindings=bindings,
                    outputs=[
                        spec.contract(name)
                        for name, spec in declaration.outputs.items()
                    ],
                    control_rule=trigger_rule,
                    effect_contract=dict(
                        kind="PURE" if declaration.reuse else "OPAQUE",
                        adapter_id=None,
                        scope_id=None,
                        dedup_contract_id=None,
                    ),
                    dependency_contract=dict(
                        mode="DECLARED_TRUSTED"
                        if declaration.reuse
                        else "OPAQUE_NONCACHEABLE",
                        code_ids=[context["implementation_identity"]],
                        environment_id=context["environment_id"],
                        context_fields=["runtime_context"]
                        if declaration.reuse
                        and (
                            declaration.context_parameter is not None
                            or any(
                                binding["kind"] == "context"
                                for binding in bindings.values()
                            )
                        )
                        else [],
                        scope_observation_ids=[],
                    ),
                    configuration={"tag": "map", "entries": {}},
                    execution_policy_id=context["policy_id"],
                    resources=requested_resources,
                    mapping_id=None,
                    partition_policy_id=None,
                    branch_contract_id=_branch_contract(declaration),
                    continuation_contract_id=None,
                    required_validator_ids=[],
                )
            )
            if declaration.input_windows is not None:
                tasks[-1]["input_windows"] = _input_windows(
                    declaration.input_windows, bindings
                )
        result = dict(
            dag_id=self.dag_id,
            tasks=tasks,
            edges=edges,
            component_lock_ids=[],
            construction_observation_ids=[],
            parameters=self.parameters,
            schedule_id=None,
            partition_policy_ids=[],
            required_outputs=[],
            operational_policy_id=context["policy_id"],
        )
        if predecessors is not None:
            result["partition_predecessors"] = _predecessor_groups(
                predecessors, tasks, check_mapping_pins=check_mapping_pins
            )
        if keyed_expansions is not None:
            result["keyed_expansions"] = keyed_expansions
        requests = {
            path: declaration.configuration_request
            for path, declaration, _ in self._calls
            if declaration.configuration_request is not None
        }
        if requests:
            result["configuration_requests"] = requests
        if hasattr(self, "_blueprint_instances"):
            result["blueprint_requests"] = copy.deepcopy(self._blueprint_instances)
        if assets:
            result["assets"] = sorted(
                assets, key=lambda item: (item["key"]["namespace"], item["key"]["path"])
            )
        if self._declarations:
            external, aliases, views, registered = [], [], [], []
            scopes = {AssetKey(**item["key"]): item["scope"] for item in assets}
            _require(len(scopes) == len(assets))
            for key, item in self._declarations.items():
                _require(key not in scopes)
                scopes[key] = item.scope
            for key, item in sorted(self._declarations.items()):
                if item.registered is not None:
                    registered.append(
                        dict(key=key.as_dict(), scope=item.scope, **item.registered)
                    )
                elif item.reference is not None:
                    external.append(
                        dict(
                            key=key.as_dict(),
                            reference=copy.deepcopy(item.reference),
                            scope=copy.deepcopy(item.scope),
                            partition=None,
                        )
                    )
                elif item.expression is not None:
                    keys = [_asset_key(value) for value in item.inputs]
                    _require(
                        all(key in scopes and scopes[key] == item.scope for key in keys)
                    )
                    views.append(
                        dict(
                            key=key.as_dict(),
                            inputs=[key.as_dict() for key in keys],
                            expression=item.expression,
                            scope=item.scope,
                        )
                    )
                else:
                    target_key = _asset_key(item.target)
                    _require(target_key in scopes and scopes[target_key] == item.scope)
                    aliases.append(
                        dict(
                            key=key.as_dict(),
                            target=_asset_key(item.target).as_dict(),
                            scope=copy.deepcopy(item.scope),
                        )
                    )
            result["asset_graph"] = dict(
                external=external,
                aliases=aliases,
                reads=sorted(
                    copy.deepcopy(self._declared_reads),
                    key=lambda item: (item["task_path"], item["input_name"]),
                ),
            )
            if views:
                result["asset_graph"]["views"] = views
            if registered:
                result["asset_graph"]["registered"] = registered
        # Emission is a value boundary: callers must not mutate retained calls,
        # declarations, naming state or context through the returned proposal.
        return copy.deepcopy(result)

    def _export(self, path, output_name):
        if path in self._asset_exports:
            _require(output_name in self._asset_exports[path])
            return self._asset_exports[path][output_name]
        return path, output_name

    def _export_task(self, path):
        if path in self._asset_exports:
            return next(iter(self._asset_exports[path].values()))[0]
        return path

    def _resolved_binding(self, binding):
        if binding["kind"] not in ("output", "collection"):
            return {}
        path, port = self._export(binding["task_path"], binding["output_name"])
        return dict(task_path=path, output_name=port)

    def _resolved_edge(self, edge):
        source, port = (
            self._export(edge["from_task"], edge["output_name"])
            if edge["kind"] == "DATA"
            else (self._export_task(edge["from_task"]), None)
        )
        target = self._export_task(edge["to_task"])
        return dict(
            edge,
            from_task=source,
            to_task=target,
            output_name=port if edge["kind"] == "DATA" else None,
        )

    def _compose_asset(self, declaration, arguments):
        _require(
            len(self._group) < 32 and len(self._groups) < self._budget.nodes, _LIMIT
        )
        key, occurrence, group = self._proposed_path(declaration, self._occurrences)
        _require(len(group.split("/")) <= 32, _LIMIT)
        _require(group not in self._groups and group not in self._paths)
        _require(
            not any(
                asset_key in declaration.asset_keys.values()
                for _, task, _ in self._calls
                for asset_key in getattr(task, "asset_keys", {}).values()
            )
        )
        requests = getattr(self, "_dependency_requests", None)
        snapshot = (
            list(self._calls),
            list(self._edges),
            set(self._paths),
            dict(self._occurrences),
            dict(self._output_names),
            self._group,
            set(self._groups),
            dict(self._asset_exports),
            dict(self._call_tokens),
            dict(self._declarations),
            list(self._declared_reads),
            copy.deepcopy(self._keyed_expansions),
            dict(requests) if requests is not None else None,
            getattr(self, "_pending_edges", 0),
        )
        active = _active.get()
        _require(active is None or active is self)
        token = _active.set(self) if active is None else None
        try:
            self._groups.add(group)
            self._group = tuple(group.split("/"))
            returned = declaration.__wrapped__(**arguments)
            if declaration._multiple:
                _require(
                    type(returned) is dict
                    and len(returned) == len(declaration.asset_keys)
                    and set(returned) == set(declaration.asset_keys)
                )
                exports = dict(returned)
            else:
                exports = {"result": returned}
            _require(
                all(
                    type(reference) is OutputRef and reference._dag is self
                    for reference in exports.values()
                )
            )
            reference = next(iter(exports.values()))
            added = self._calls[len(snapshot[0]) :]
            paths = {path for path, _, _ in added}
            _require(reference.task_path in paths)
            for exported in exports.values():
                exported._validate()
                _require(
                    exported.task_path == reference.task_path
                    and exported.output_name in self._output_names[reference.task_path]
                )
            ports = {name: exported.output_name for name, exported in exports.items()}
            _require(len(set(ports.values())) == len(ports))
            incoming: dict[str, list[str]] = {}
            _, authored = self._resolved_dependencies(paths)
            for edge in (*self._edges, *authored):
                incoming.setdefault(edge["to_task"], []).append(edge["from_task"])
            ancestors, pending = set(), [reference.task_path]
            while pending:
                path = pending.pop()
                if path not in ancestors:
                    ancestors.add(path)
                    pending.extend(incoming.get(path, ()))
            _require(paths <= ancestors)
            for index, (path, task, bindings) in enumerate(self._calls):
                if path == reference.task_path:
                    keys = dict(getattr(task, "asset_keys", {}))
                    _require(not keys or task.asset_scope == declaration.asset_scope)
                    _require(not set(ports.values()) & set(keys))
                    _require(
                        not set(declaration.asset_keys.values()) & set(keys.values())
                    )
                    for name, port in ports.items():
                        keys[port] = declaration.asset_keys[name]
                    task = copy.copy(task)
                    task.asset_keys = types.MappingProxyType(keys)
                    task.asset_scope = copy.deepcopy(declaration.asset_scope)
                    self._calls[index] = (path, task, bindings)
                    break
            self._asset_exports[group] = types.MappingProxyType(
                {name: (reference.task_path, port) for name, port in ports.items()}
            )
            self._occurrences[key] = occurrence
            return (
                _GraphOutputs(self, reference.task_path, ports)
                if declaration._multiple
                else reference
            )
        except BaseException:
            (
                self._calls,
                self._edges,
                self._paths,
                self._occurrences,
                self._output_names,
                self._group,
                self._groups,
                self._asset_exports,
                self._call_tokens,
                self._declarations,
                self._declared_reads,
                self._keyed_expansions,
                requests,
                pending_edges,
            ) = snapshot
            if requests is None:
                self.__dict__.pop("_dependency_requests", None)
                self.__dict__.pop("_pending_edges", None)
            else:
                self._dependency_requests = requests
                self._pending_edges = pending_edges
            raise
        finally:
            self._group = snapshot[5]
            if token is not None:
                _active.reset(token)


@contextmanager
def TaskGroup(group_id):
    graph = _active.get()
    if not isinstance(graph, DAG):
        raise AuthoringError(_INVALID)
    _require(
        len(graph._group) < 32 and len(graph._groups) < graph._budget.nodes, _LIMIT
    )
    parts = (*graph._group, _identifier(group_id))
    _require(sum(map(len, parts)) + len(parts) - 1 <= 1024, _LIMIT)
    path = "/".join(parts)
    _require(path not in graph._groups)
    reference = TaskGroupRef(graph, path)
    graph._groups.add(path)
    start = len(graph._calls)
    previous, graph._group = graph._group, parts
    try:
        yield reference
    finally:
        try:
            reference._members = tuple(
                TaskRef(graph, member) for member, _, _ in graph._calls[start:]
            )
            reference._closed = True
        finally:
            graph._group = previous


def dag(function=None, *, dag_id=None):
    def decorate(function):
        _require(_sync_function(function), _CALLABLE)

        def construct(*args, **kwargs):
            graph = DAG(dag_id or function.__name__)
            with graph:
                function(*args, **kwargs)
            return graph

        return construct

    return decorate(function) if function is not None else decorate


def definition_from_module(module, context):
    graphs = {
        id(value): value for value in module.__dict__.values() if isinstance(value, DAG)
    }
    if not graphs:
        producers = {
            id(value): value
            for value in module.__dict__.values()
            if type(value) in (Task, GraphAsset) and hasattr(value, "asset_keys")
        }
        _require(
            producers
            or any(type(value) is _DeclaredAsset for value in module.__dict__.values())
        )
        _require(len(producers) <= _construction_limits.get().nodes, _LIMIT)
        pending = list(producers.values())
        followed_declarations: set[int] = set()
        while pending:
            declaration = pending.pop()
            if type(declaration) is _DeclaredAsset:
                if id(declaration) in followed_declarations:
                    continue
                _require(
                    len(followed_declarations) < _construction_limits.get().nodes,
                    _LIMIT,
                )
                followed_declarations.add(id(declaration))
                references = (
                    declaration.inputs
                    if declaration.expression is not None
                    else (declaration.target,)
                )
            else:
                references = declaration.asset_inputs.values()
            for reference in references:
                if type(reference) is _DeclaredAsset:
                    pending.append(reference)
                    continue
                producer = (
                    reference.producer if type(reference) is AssetRef else reference
                )
                if (
                    type(producer) in (Task, GraphAsset)
                    and hasattr(producer, "asset_keys")
                    and id(producer) not in producers
                ):
                    _require(len(producers) < _construction_limits.get().nodes, _LIMIT)
                    producers[id(producer)] = producer
                    pending.append(producer)
        graph = DAG("assets")
        for value in module.__dict__.values():
            if type(value) is _DeclaredAsset:
                _collect_asset(value, graph._declarations, graph._budget.nodes)
        ordered = sorted(
            producers.values(),
            key=lambda item: (
                item.task_id or item.__wrapped__.__name__,
                sorted(item.asset_keys.values()),
            ),
        )
        paths: dict[int, str] = {}
        occurrences: dict[tuple[str, ...], int] = {}
        selected_paths = set()
        for declaration in ordered:
            key, occurrence, path = graph._proposed_path(declaration, occurrences)
            occurrences[key] = occurrence
            _require(path not in selected_paths)
            selected_paths.add(path)
            paths[id(declaration)] = path
        graph._symbolic_paths = set(paths.values())
        graph._symbolic_assets = {
            key: (paths[id(declaration)], port)
            for declaration in ordered
            for port, key in declaration.asset_keys.items()
        }
        for declaration in ordered:
            bindings = {}
            for name, value in declaration.asset_inputs.items():
                if type(value) is AssetRef:
                    _require(id(value.producer) in paths)
                    bindings[name] = OutputRef._forward(
                        graph, paths[id(value.producer)], value.output_name
                    )
                elif type(value) is _DeclaredAsset:
                    bindings[name] = value
                else:
                    bindings[name] = copy.deepcopy(value)
            try:
                declaration.signature.bind(**bindings)
            except TypeError:
                raise AuthoringError(_INVALID) from None
            if type(declaration) is GraphAsset:
                graph._compose_asset(declaration, bindings)
            else:
                graph._call(declaration, bindings)
        return graph.definition(context)
    _require(len(graphs) == 1)
    return next(iter(graphs.values())).definition(context)


def definition_from_manifest(manifest: dict[str, Any], context: dict[str, Any]):
    """Lower a passive native manifest using only explicitly retained task modules.

    This constructs proposals. Native graph validation checks predecessor-group
    pins against the resolved inputs; the proposal preserves both exact IDs.
    """
    from ._manifest import lower_manifest

    return lower_manifest(manifest, context, import_module=importlib.import_module)


def _invoke(
    module,
    name,
    inputs,
    binding,
    configuration,
    file_outputs=None,
    file_inputs=None,
    runtime=None,
    secret_inputs=None,
    result_reporting="RESTRICTIVE_V1",
):
    _require(result_reporting in ("RESTRICTIVE_V1", "TRUSTED_PYTHON_V1"), _CODEC)
    declaration = module.__dict__.get(name)
    _require(type(declaration) is Task, _CALLABLE)
    inputs = dict(inputs)
    for key, descriptor in (file_inputs or {}).items():
        _require(key in inputs and inputs[key] == descriptor["result_id"])
        inputs[key] = ManagedInputFile(descriptor)
    context = TaskContext(binding, configuration, file_outputs, runtime)
    if declaration.context_parameter is not None:
        inputs = dict(inputs, context=context)
    returned = declaration.__wrapped__(**inputs)
    if not declaration.outputs:
        _require(
            returned is None
            and (not secret_inputs or result_reporting == "TRUSTED_PYTHON_V1"),
            _CODEC,
        )
        return []
    if declaration.explicit_outputs:
        _require(
            type(returned) is dict and set(returned) == set(declaration.outputs), _CODEC
        )
        values = returned
    else:
        values = {next(iter(declaration.outputs)): returned}
    if secret_inputs and result_reporting == "RESTRICTIVE_V1":
        _require(
            len(values) == 1
            and all(value is None for value in values.values())
            and all(spec.codec == "json" for spec in declaration.outputs.values()),
            _CODEC,
        )
    slots = []
    budget = [4096, 16384]
    for name, spec in declaration.outputs.items():
        returned = values[name]
        entries = _output_metadata(spec.codec, name)
        if returned is ABSENT:
            _require(spec.optional, _CODEC)
            entries["presence"] = _value("ABSENT")
        elif spec.codec == "file":
            _require(
                type(returned) is ManagedFile and returned is context.output_file(name),
                _CODEC,
            )
        else:
            _require(file_outputs is None or declaration.explicit_outputs)
            entries["value"] = _value(returned, budget=budget)
        slots.append({"tag": "map", "entries": entries})
    return slots


def _output_metadata(codec, name="result"):
    return {
        key: _value(value)
        for key, value in (
            ("output_name", name),
            ("presence", "PRESENT"),
            ("codec", codec),
            ("codec_version", "1"),
            ("schema_id", None),
        )
    }
