"""Structural columns: which columns of an asset fill which role.

A role names what a column does (``key``, ``version``, ``valid_from``,
``valid_to``, ``change_type``, ``event_time``, or any other identifier). An
asset declares its roles once::

    dim_customer = asset("dw:dim_customer", roles={"key": "customer_id",
                                                    "valid_from": "valid_from"})

and a task parameter bound to it receives a frozen ``AssetView`` of those
roles: ``target.column("key")`` is ``"customer_id"``. The declaration may
also say what the asset is and who owns it (``description=``, ``owners=``,
``tags=``) and which physical dataset it is (``dataset=``); those fields are
descriptive only and reach the plan, the catalog and lineage, never the
view. ``Uses(...)`` in an
``Annotated`` parameter type may say which roles the task uses for what; each
named role must then be declared.

This module holds the runtime classes and the passive (AST) reading of those
declarations. Nothing here imports or runs task code.
"""

import ast
import json
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Union

MAX_ROLES = 32
MAX_ROLE_COLUMNS = 16
MAX_COLUMN_BYTES = 256
MAX_KEY_BYTES = 128
MAX_NAME_BYTES = 64
USE_CLAUSES = ("filter", "group", "match", "order", "requires", "write")
MAX_DESCRIPTION_BYTES = 4096
MAX_OWNERS = 16
MAX_TAGS = 32
MAX_LABEL_BYTES = 256
MAX_OWNER_TYPE_BYTES = 64
MAX_DATASET_NAMESPACE_BYTES = 256
MAX_DATASET_NAME_BYTES = 1024
# The OpenLineage export's own namespaces (jobs, values and assets).
RESERVED_DATASET_NAMESPACES = ("rflow://", "rflow-value://")
METADATA_KEYS = ("description", "owners", "tags", "dataset")
# The partition declaration of an asset (``_partitions.normalize``'s order).
PARTITION_KEYS = ("partitions", "start", "end", "exclude", "include_open")


def _identifier(value):
    return (
        type(value) is str and 0 < len(value) <= MAX_NAME_BYTES and value.isascii()
        and value.isidentifier()
    )


def valid_key(value):
    """``namespace:path[/part...]`` of ASCII identifiers, at most 128 bytes."""
    if type(value) is not str or len(value.encode()) > MAX_KEY_BYTES:
        return False
    namespace, colon, path = value.partition(":")
    return bool(colon) and _identifier(namespace) and all(
        _identifier(part) for part in path.split("/")
    )


def _valid_column(value):
    return (
        type(value) is str and value != "" and len(value.encode()) <= MAX_COLUMN_BYTES
        and not any(ord(char) < 32 or 127 <= ord(char) < 160 for char in value)
    )


def normalize_roles(key, roles):
    """The canonical role map: role -> tuple of columns. Raises ``ValueError``."""
    if not valid_key(key):
        raise ValueError(
            f"INVALID_ASSET_STRUCTURE: asset key {key!r} is not namespace:path of ASCII "
            "identifiers (at most 128 bytes)"
        )
    if roles is None:
        roles = {}
    if not isinstance(roles, Mapping) or len(roles) > MAX_ROLES:
        raise ValueError(
            f"INVALID_ASSET_STRUCTURE: asset {key}: roles must map at most {MAX_ROLES} "
            "role names to columns"
        )
    out = {}
    for role, columns in roles.items():
        if not _identifier(role):
            raise ValueError(
                f"INVALID_ASSET_STRUCTURE: asset {key}: role {role!r} is not an ASCII "
                "identifier of at most 64 characters"
            )
        if type(columns) is str:
            columns = (columns,)
        elif isinstance(columns, Sequence) and not isinstance(columns, (bytes, bytearray)):
            columns = tuple(columns)
        else:
            columns = None
        if (
            columns is None or not 1 <= len(columns) <= MAX_ROLE_COLUMNS
            or not all(_valid_column(column) for column in columns)
            or len(set(columns)) != len(columns)
        ):
            raise ValueError(
                f"INVALID_ASSET_STRUCTURE: asset {key}: role {role} needs one to "
                f"{MAX_ROLE_COLUMNS} distinct column names (nonempty, at most "
                f"{MAX_COLUMN_BYTES} bytes, no control characters)"
            )
        out[role] = columns
    return dict(sorted(out.items()))


def _control(char, allowed=""):
    return (ord(char) < 32 or 127 <= ord(char) < 160) and char not in allowed


def _label(value, limit):
    return (
        type(value) is str and value.strip() != "" and len(value.encode()) <= limit
        and not any(_control(char) for char in value)
    )


def _entries(value):
    """The items of a list or tuple, else ``None`` (a string is not a list)."""
    return list(value) if isinstance(value, (list, tuple)) else None


def normalize_metadata(key, description=None, owners=None, tags=None, dataset=None):
    """The declared descriptive fields of asset ``key`` in canonical form.

    Returns a dict holding only the declared fields: ``description`` (text),
    ``owners`` (``[{"name", "type"?}]``), ``tags`` (``[{"key",
    "value"?}]``), each in declared order, and ``dataset`` (``{"namespace",
    "name"}``, the asset's physical dataset as OpenLineage names it). An owner is a name or ``{"name":
    ..., "type": ...}`` (``type`` optional, as in the OpenLineage ownership
    facet); a tag is a key or a one-entry mapping ``{key: value}``. ``None``
    means not declared. Raises ``ValueError`` naming the asset and the key.
    """
    def invalid(message):
        return ValueError(f"INVALID_ASSET_METADATA: asset {key}: {message}")

    out = {}
    if description is not None:
        if (
            type(description) is not str or description.strip() == ""
            or len(description.encode()) > MAX_DESCRIPTION_BYTES
            or any(_control(char, "\n\t") for char in description)
        ):
            raise invalid(
                f"description must be nonempty text of at most {MAX_DESCRIPTION_BYTES} "
                "bytes, without control characters other than newline and tab"
            )
        out["description"] = description
    if owners is not None:
        items = _entries(owners)
        if not items or len(items) > MAX_OWNERS:
            raise invalid(
                f"owners must be a list of one to {MAX_OWNERS} owners, each a name or "
                '{"name": ..., "type": ...}'
            )
        found = []
        for at, owner in enumerate(items, 1):
            if type(owner) is str:
                owner = {"name": owner}
            if (
                not isinstance(owner, Mapping) or not {"name"} <= owner.keys() <= {"name", "type"}
                or not _label(owner["name"], MAX_LABEL_BYTES)
                or ("type" in owner and not _label(owner["type"], MAX_OWNER_TYPE_BYTES))
            ):
                raise invalid(
                    f"owners entry {at} must be a name of 1 to {MAX_LABEL_BYTES} bytes or "
                    f'{{"name": ..., "type": ...}} with a type of 1 to {MAX_OWNER_TYPE_BYTES} '
                    "bytes, without control characters"
                )
            if any(seen["name"] == owner["name"] for seen in found):
                raise invalid(f"owners names {json.dumps(owner['name'], ensure_ascii=False)} twice")
            found.append({"name": owner["name"], **({"type": owner["type"]} if "type" in owner else {})})
        out["owners"] = found
    if tags is not None:
        items = _entries(tags)
        if not items or len(items) > MAX_TAGS:
            raise invalid(
                f"tags must be a list of one to {MAX_TAGS} tags, each a key or a "
                "{key: value} pair"
            )
        found = []
        for at, tag in enumerate(items, 1):
            if type(tag) is str:
                entry = {"key": tag}
            elif isinstance(tag, Mapping) and len(tag) == 1:
                [(name, value)] = tag.items()
                entry = {"key": name, "value": value}
            else:
                entry = None
            if entry is None or not all(
                _label(part, MAX_LABEL_BYTES) for part in entry.values()
            ):
                raise invalid(
                    f"tags entry {at} must be a key or a {{key: value}} pair of texts of 1 to "
                    f"{MAX_LABEL_BYTES} bytes, without control characters"
                )
            if any(seen["key"] == entry["key"] for seen in found):
                raise invalid(f"tags names {json.dumps(entry['key'], ensure_ascii=False)} twice")
            found.append(entry)
        out["tags"] = found
    if dataset is not None:
        if (
            not isinstance(dataset, Mapping) or set(dataset) != {"namespace", "name"}
            or not _label(dataset["namespace"], MAX_DATASET_NAMESPACE_BYTES)
            or not _label(dataset["name"], MAX_DATASET_NAME_BYTES)
        ):
            raise invalid(
                f'dataset must be {{"namespace": ..., "name": ...}} with a namespace of 1 to '
                f"{MAX_DATASET_NAMESPACE_BYTES} bytes and a name of 1 to "
                f"{MAX_DATASET_NAME_BYTES} bytes, without control characters"
            )
        if dataset["namespace"].startswith(RESERVED_DATASET_NAMESPACES):
            raise invalid(
                f"dataset namespace {json.dumps(dataset['namespace'], ensure_ascii=False)} is "
                "RustFlow's own; name the physical dataset's namespace"
            )
        out["dataset"] = {"namespace": dataset["namespace"], "name": dataset["name"]}
    return out


def dataset_conflict(structure):
    """The refusal when two assets of one plan's ``structure`` (key ->
    entry) name the same physical dataset, else ``None``: lineage would
    merge them into one dataset."""
    seen = {}
    for key, entry in sorted(structure.items()):
        if "dataset" not in entry:
            continue
        identity = (entry["dataset"]["namespace"], entry["dataset"]["name"])
        if identity in seen:
            return (
                f"INVALID_ASSET_METADATA: assets {seen[identity]} and {key} both name the "
                f"dataset {json.dumps(identity[1], ensure_ascii=False)} in namespace "
                f"{json.dumps(identity[0], ensure_ascii=False)}; each physical dataset is "
                "one asset"
            )
        seen[identity] = key
    return None


class UndeclaredRole(LookupError):
    """A task asked an ``AssetView`` for a role its asset does not declare."""


class AssetView:
    """The declared structure of one asset: its key and its roles.

    ``roles`` maps each role to its columns (a tuple, in declared order).
    ``columns(role)`` returns them; ``column(role)`` returns the one column
    of a single-column role. Asking for a role the asset does not declare
    raises ``UndeclaredRole`` naming the role and the asset. Views are
    frozen and compare equal when key and roles are equal, so a view built
    by hand gives a plain function call the same input a run gives.
    """

    __slots__ = ("_key", "_roles")

    def __init__(self, key: str, roles: Mapping[str, Union[str, Sequence[str]]] | None = None):
        normalized = normalize_roles(key, roles)
        object.__setattr__(self, "_key", key)
        object.__setattr__(self, "_roles", MappingProxyType(normalized))

    @property
    def key(self) -> str:
        return self._key

    @property
    def roles(self) -> Mapping[str, tuple[str, ...]]:
        return self._roles

    def columns(self, role: str) -> tuple[str, ...]:
        try:
            return self._roles[role]
        except (KeyError, TypeError):
            declared = ", ".join(self._roles) or "none"
            raise UndeclaredRole(
                f"asset {self._key} declares no role {role!r}; declared roles: {declared}"
            ) from None

    def column(self, role: str) -> str:
        columns = self.columns(role)
        if len(columns) != 1:
            raise ValueError(
                f"role {role!r} of asset {self._key} has {len(columns)} columns; "
                "use columns(role)"
            )
        return columns[0]

    def data(self, mapping=None, missing: str = "fail", from_=None) -> "AssetData":
        """Read this asset's data: as a task parameter's default, an input
        port. An unpartitioned asset arrives as its current value (``None``
        when it is empty or, under ``missing="allow"``, missing). A
        partitioned one arrives as ``Slices``, the slices the task's own
        partitions map to: a mapping of partition key to value.

        Which slices are read is inferred (the same domain key by key, an
        hourly asset into a daily task by window, a whole asset whole);
        declare only what inference cannot know: ``mapping=`` (``window(
        offset=-1)``, ``latest(3)``, ``"all"``, a static relation ``{"eu":
        ["de", "fr"]}`` or ``dimensions(...)`` for a multi asset),
        ``missing=`` (``"fail"``, the default, fails the task before its
        body when a slice has no record; ``"wait"`` waits for it; ``"allow"``
        runs without it and lists it in ``Slices.missing``) and ``from_=``
        (the one output asset whose partitions the mapping starts from)."""
        from . import _partitions

        return AssetData(self._key, _partitions.port_document(self._key, mapping, missing, from_))

    def unconsumed(self, limit=None, *, versions=None, order=None, start=None, name=None,
                   allow_empty=False) -> "AssetData":
        """Read the versions of this asset the task has not consumed yet: as a
        task parameter's default, a consumer port. The parameter receives
        ``Batches``, the oldest pending versions (at most ``limit``, 32 by
        default), each with its partition key, commit and value; its
        success confirms them, and a failure leaves them pending.

        Everything has a default: ``versions="latest"`` (only the newest
        version of each partition; ``"all"`` every version in arrival
        order), ``order="arrival"`` (one invocation at a time, oldest
        first; ``"independent"`` lets runs take disjoint versions at once),
        ``start=`` (a UTC date or instant before which versions are never
        pending; by default every retained version is), ``name=`` (the
        consumer, ``FLOW.TASK.PARAMETER`` by default; give one to keep its
        progress across a rename) and ``allow_empty=`` (run with no
        versions instead of skipping the task)."""
        from . import _partitions

        return AssetData(self._key, _partitions.consumer_document(
            self._key, limit, versions, order, start, name, allow_empty,
        ))

    def __setattr__(self, name, value):
        raise AttributeError("AssetView is frozen")

    __delattr__ = __setattr__

    def __eq__(self, other):
        if type(other) is not AssetView:
            return NotImplemented
        return self._key == other._key and dict(self._roles) == dict(other._roles)

    def __hash__(self):
        return hash((self._key, tuple(self._roles.items())))

    def __repr__(self):
        return f"AssetView({self._key!r}, {dict(self._roles)!r})"

    def __reduce__(self):
        return (AssetView, (self._key, dict(self._roles)))


class AssetData:
    """The default of a task parameter that reads an asset
    (``ASSET.data(...)``): the task's input port. The parameter receives the
    asset's value or its ``Slices`` when the task runs."""

    __slots__ = ("_key", "_port")

    def __init__(self, key, port):
        object.__setattr__(self, "_key", key)
        object.__setattr__(self, "_port", port)

    @property
    def key(self) -> str:
        return self._key

    @property
    def port(self) -> dict:
        return json.loads(json.dumps(self._port))

    def __setattr__(self, name, value):
        raise AttributeError("AssetData is frozen")

    __delattr__ = __setattr__

    def __repr__(self):
        if "unconsumed" in self._port:
            return f"{self._key}.unconsumed()"
        return f"{self._key}.data()"


def data_default(node, names):
    """``(key, port)`` when a parameter default ``node`` is
    ``NAME.data(...)`` of a module ``asset(...)`` declaration ``NAME``
    (literal arguments), else ``None``. Raises ``ValueError`` for such a
    call with arguments that are not literal."""
    if not (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr in ("data", "unconsumed") and isinstance(node.func.value, ast.Name)
        and node.func.value.id in names
    ):
        return None
    from . import _partitions

    key = names[node.func.value.id]
    if node.func.attr == "unconsumed":
        return key, _unconsumed_default(node, key)
    message = ('ASSET.data() takes literal mapping=, missing= and from_= (an asset key or '
               'asset(...) name)')
    keywords = [keyword.arg for keyword in node.keywords]
    if node.args or None in keywords or len(set(keywords)) != len(keywords) or not set(
        keywords
    ) <= {"mapping", "missing", "from_"}:
        raise _error(node, message)
    given = {}
    for keyword in node.keywords:
        if keyword.arg == "mapping":
            given["mapping"] = _partitions.mapping_from_ast(keyword.value)
        elif keyword.arg == "from_" and isinstance(keyword.value, ast.Name):
            if keyword.value.id not in names:
                raise _error(node, message)
            given["from_"] = names[keyword.value.id]
        else:
            given[keyword.arg] = _literal(keyword.value, message)
    try:
        return key, _partitions.port_document(key, **given)
    except ValueError as exc:
        raise _error(node, str(exc)) from None


def _unconsumed_default(node, key):
    """The consumer port of a literal ``NAME.unconsumed(...)`` default."""
    from . import _partitions

    message = ("ASSET.unconsumed() takes a literal limit (or limit=) and literal versions=, "
               "order=, start=, name= and allow_empty=")
    allowed = {"limit", "versions", "order", "start", "name", "allow_empty"}
    keywords = [keyword.arg for keyword in node.keywords]
    if (
        len(node.args) > 1 or None in keywords or len(set(keywords)) != len(keywords)
        or not set(keywords) <= allowed or (node.args and "limit" in keywords)
    ):
        raise _error(node, message)
    given = {keyword.arg: _literal(keyword.value, message) for keyword in node.keywords}
    if node.args:
        given["limit"] = _literal(node.args[0], message)
    try:
        return _partitions.consumer_document(key, **given)
    except ValueError as exc:
        raise _error(node, str(exc)) from None


def asset(
    key: str,
    *,
    roles: Mapping[str, Union[str, Sequence[str]]] | None = None,
    description: str | None = None,
    owners: Sequence[Union[str, Mapping[str, str]]] | None = None,
    tags: Sequence[Union[str, Mapping[str, str]]] | None = None,
    dataset: Mapping[str, str] | None = None,
    order: Union[bool, Mapping[str, object], None] = None,
    partitions=None,
    start: str | None = None,
    end: str | None = None,
    exclude: Sequence[str] | None = None,
    include_open: bool | None = None,
) -> AssetView:
    """Declare the roles of one asset and return its view.

    Use the result as the default of a task parameter, ``target: AssetView =
    dim_customer``, or name the key in ``@task(bind={"target": key})``. Each
    role maps to one column name or a list of them; column names are exact
    strings. The declaration counts once some task binds it.

    ``description``, ``owners`` and ``tags`` are optional and descriptive
    only: the plan records them, the catalog shows them on the asset page
    and lineage exports them as declared. An owner is a name such as
    ``"team:data"`` or ``{"name": "user:jdoe", "type": "MAINTAINER"}``; a
    tag is a key such as ``"pii"`` or a pair such as ``{"tier": "gold"}``.
    An omitted field is absent everywhere. The view a task receives holds
    the key and roles only.

    ``dataset`` names the physical dataset the asset is, as OpenLineage
    identifies datasets: ``{"namespace": "s3://lake", "name":
    "orders/part-0.json"}``. Lineage then names the asset by it (with the
    asset key as a symlink), and the plan records it, so changing it is a
    new plan revision. Two assets of one plan cannot name the same dataset.

    ``order=True`` (or an ``order`` mapping, as ``@task(order=...)`` takes)
    makes every task that produces this asset (``assets=[key]``) ordered on
    the stream ``asset:KEY``: each waits for the previous position's
    evidence. It is declared once here; no producer restates it, and a
    producer's own ``order`` fields refine it.

    ``partitions`` binds the asset to one partition domain for life:
    ``hourly()``, ``daily()``, ``weekly(week_start=...)``, ``monthly()``,
    ``static([...])``, ``dynamic("name")`` or ``multi(...)``. ``start`` and
    ``end`` (keys of a time domain, inclusive), ``exclude`` (keys) and
    ``include_open`` (whether a window that has not ended is a partition)
    are the asset's extent in that domain. A task that records the asset
    (``assets=[key], record_assets=True``) then runs per partition: a run
    names its partitions (``rflow run --partition KEY``).
    """
    normalize_metadata(key, description, owners, tags, dataset)
    from . import _partitions

    _partitions.normalize(key, partitions, start, end, exclude, include_open)
    if order is not None:
        from . import _order

        _order.fields(order)
    return AssetView(key, roles)


def normalize_uses(clauses):
    """``{clause: sorted unique roles}``; raises ``ValueError``."""
    out = {}
    for clause, roles in clauses.items():
        if clause not in USE_CLAUSES:
            raise ValueError(
                f"INVALID_ASSET_BINDING: {clause!r} is not one of {', '.join(USE_CLAUSES)}"
            )
        if roles is None:
            continue
        if type(roles) is str:
            roles = [roles]
        elif isinstance(roles, Sequence) and not isinstance(roles, (bytes, bytearray)):
            roles = list(roles)
        else:
            roles = None
        if not roles or not all(_identifier(role) for role in roles):
            raise ValueError(
                f"INVALID_ASSET_BINDING: {clause} needs one or more role names"
            )
        out[clause] = sorted(set(roles))
    return dict(sorted(out.items()))


class Uses:
    """Which roles a task uses for what, as ``Annotated`` metadata.

    ``target: Annotated[AssetView, Uses(match="key", order="valid_from")]``
    says the task matches on the ``key`` role and orders by ``valid_from``.
    Each value is one role name or a list of them. With it, every named role
    must be declared by the bound asset (``MISSING_STRUCTURAL_ROLE``).
    """

    __slots__ = ("_clauses",)

    def __init__(
        self, *, match=None, filter=None, order=None, group=None, write=None, requires=None,
    ):
        clauses = normalize_uses({
            "match": match, "filter": filter, "order": order, "group": group, "write": write,
            "requires": requires,
        })
        object.__setattr__(self, "_clauses", MappingProxyType(clauses))

    @property
    def clauses(self) -> Mapping[str, list[str]]:
        return self._clauses

    def __setattr__(self, name, value):
        raise AttributeError("Uses is frozen")

    def __eq__(self, other):
        return type(other) is Uses and dict(self._clauses) == dict(other._clauses)

    def __hash__(self):
        return hash(tuple((clause, tuple(roles)) for clause, roles in self._clauses.items()))

    def __repr__(self):
        return f"Uses({', '.join(f'{c}={r!r}' for c, r in self._clauses.items())})"


# ---------------------------------------------------------------------------
# Passive reading of the declarations (no code runs).


def _error(node, message):
    return ValueError(f"line {node.lineno}: {message}")


def _literal(node, message):
    try:
        if any(isinstance(part, ast.Call) for part in ast.walk(node)):
            raise ValueError
        return ast.literal_eval(node)
    except (ValueError, TypeError, RecursionError, SyntaxError):
        raise _error(node, message) from None


def _call_of(node, name):
    return (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == name
    )


def asset_declaration(node):
    """``(key, roles, metadata)`` for ``asset("ns:key", roles={...},
    description=..., owners=[...], tags=[...], dataset={...}, order=...,
    partitions=...)``,
    else ``None``. ``metadata`` holds only the declared descriptive fields
    (``normalize_metadata``) and, when declared, the asset's ``order``
    fields (``_order.fields``) and ``partitions`` (``_partitions.normalize``)."""
    if not _call_of(node, "asset"):
        return None
    message = (
        "asset(...) takes a literal key and optional literal roles=, description=, "
        "owners=, tags=, dataset=, order=, start=, end=, exclude=, include_open= and a "
        "partitions= constructor call"
    )
    names = [keyword.arg for keyword in node.keywords]
    unknown = sorted(
        str(name) for name in set(names) - {"roles", "order", *METADATA_KEYS, *PARTITION_KEYS}
    )
    if unknown:
        raise _error(node, f"{message}, not {', '.join(unknown)}")
    if len(node.args) != 1 or len(set(names)) != len(names):
        raise _error(node, message)
    key = _literal(node.args[0], message)
    from . import _partitions

    given = {
        keyword.arg: (
            _partitions.from_ast(keyword.value) if keyword.arg == "partitions"
            else _literal(keyword.value, message)
        )
        for keyword in node.keywords
    }
    try:
        partitioned = _partitions.normalize(
            key, *(given.pop(name, None) for name in PARTITION_KEYS)
        )
        roles = normalize_roles(key, given.pop("roles", None))
        order = given.pop("order", None)
        metadata = normalize_metadata(key, **given)
        if order is not None:
            from . import _order

            # Not descriptive: the planner takes it out of the metadata.
            metadata["order"] = _order.fields(order)
        if partitioned is not None:
            # Not descriptive either: the plan's partitions facet.
            metadata["partitions"] = partitioned
        return key, roles, metadata
    except ValueError as exc:
        raise _error(node, str(exc)) from None


def _annotated_parts(node):
    """``(base, metadata)`` of ``Annotated[base, *metadata]``, else ``None``."""
    if not isinstance(node, ast.Subscript):
        return None
    value = node.value
    name = value.id if isinstance(value, ast.Name) else (
        value.attr if isinstance(value, ast.Attribute) else None
    )
    if name != "Annotated" or not isinstance(node.slice, ast.Tuple) or len(node.slice.elts) < 2:
        return None
    return node.slice.elts[0], node.slice.elts[1:]


def uses_annotation(node):
    """The uses of ``Annotated[AssetView, Uses(...)]``: ``(clauses, node)`` or
    ``None`` when the expression has no ``Uses(...)``; raises for a ``Uses``
    call that is not literal."""
    parts = _annotated_parts(node)
    if parts is None:
        return None
    found = None
    for item in parts[1]:
        if _call_of(item, "Uses"):
            if found is not None or item.args:
                raise _error(item, "Uses(...) takes keyword role names, once per annotation")
            clauses = {}
            for keyword in item.keywords:
                if keyword.arg is None or keyword.arg in clauses:
                    raise _error(item, "Uses(...) takes each clause at most once")
                clauses[keyword.arg] = _literal(
                    keyword.value, "Uses(...) values are literal role names"
                )
            try:
                found = (normalize_uses(clauses), item)
            except ValueError as exc:
                raise _error(item, str(exc)) from None
    return found


def passive_structural_annotation(node):
    """A type expression whose only calls are literal ``Uses(...)``."""
    for child in ast.walk(node):
        if isinstance(child, ast.Call) and not _call_of(child, "Uses"):
            return False
        if isinstance(child, (ast.Lambda, ast.NamedExpr, ast.Await, ast.Yield, ast.YieldFrom)):
            return False
    return True


def alias_declaration(node):
    """The uses of a module alias ``Name = Annotated[AssetView, Uses(...)]``."""
    found = uses_annotation(node)
    if found is None or not passive_structural_annotation(node):
        return None
    return found


def bind_option(node):
    """``{parameter: (key-or-name, stated uses or None, node)}`` of ``bind={...}``.

    A value is an asset key (``"dw:dim_customer"``), the name of a module
    ``asset(...)`` declaration, or ``{"asset": key-or-name, "uses": {...}}``.
    """
    message = (
        'bind must map parameter names to an asset key, an asset(...) name, or '
        '{"asset": key, "uses": {clause: roles}}'
    )
    if not isinstance(node, ast.Dict) or not node.keys:
        raise _error(node, message)
    bound = {}
    for name, value in zip(node.keys, node.values):
        if not isinstance(name, ast.Constant) or not _identifier(name.value):
            raise _error(node, message)
        if name.value in bound:
            raise _error(node, f"INVALID_ASSET_BINDING: parameter {name.value} is bound twice")
        stated = None
        if isinstance(value, ast.Dict):
            fields = {}
            for field, item in zip(value.keys, value.values):
                if (
                    not isinstance(field, ast.Constant) or field.value not in ("asset", "uses")
                    or field.value in fields
                ):
                    raise _error(value, message)
                fields[field.value] = item
            if "asset" not in fields:
                raise _error(value, message)
            if "uses" in fields:
                clauses = _literal(fields["uses"], message)
                if type(clauses) is not dict:
                    raise _error(value, message)
                try:
                    stated = normalize_uses(clauses)
                except ValueError as exc:
                    raise _error(value, str(exc)) from None
                if not stated:
                    raise _error(value, "INVALID_ASSET_BINDING: uses names no role")
            value = fields["asset"]
        if isinstance(value, ast.Name):
            target = ("name", value.id)
        elif isinstance(value, ast.Constant) and type(value.value) is str:
            if not valid_key(value.value):
                raise _error(value, f"INVALID_ASSET_BINDING: {value.value!r} is not an asset key")
            target = ("key", value.value)
        else:
            raise _error(value, message)
        bound[name.value] = (target, stated, value)
    return bound


def backing(node):
    """``(function name, kind, call)`` when ``node`` (a statement's value)
    declares one more task backed by an existing function, else ``None``:

    - ``function.bind(parameter=value, ...)``: kind ``"bind"``;
    - ``task(...)(function)`` or ``task(function)``: kind ``"task"``.

    Only the shape is read here; the planner checks the arguments.
    """
    if not isinstance(node, ast.Call):
        return None
    func = node.func
    if (
        isinstance(func, ast.Attribute) and func.attr == "bind"
        and isinstance(func.value, ast.Name)
    ):
        return func.value.id, "bind", node
    if len(node.args) == 1 and not node.keywords and isinstance(node.args[0], ast.Name):
        if _call_of(func, "task") or (isinstance(func, ast.Name) and func.id == "task"):
            return node.args[0].id, "task", node
    return None


def bind_arguments(call, asset_names, dependency):
    """The arguments of ``function.bind(...)``: ``(assets, inputs)``.

    ``assets`` is ``{parameter: (("name", declaration), None, node)}`` in the
    form ``bind_option`` returns; ``inputs`` is ``{parameter: (producer,
    output, node)}`` for ``producer.output`` and
    ``producer.named_output("slot")``. ``dependency`` reads such a marker
    (the planner's own reader). Anything else is refused: a bound value is an
    ``asset(...)`` declaration of this module or an upstream output.
    """
    if call.args:
        raise _error(call, "bind takes keyword arguments: parameter=asset or parameter=task.output")
    assets, inputs = {}, {}
    for keyword in call.keywords:
        parameter, value = keyword.arg, keyword.value
        if parameter is None or not _identifier(parameter):
            raise _error(call, "bind takes keyword arguments: parameter=asset or parameter=task.output")
        if parameter in assets or parameter in inputs:
            raise _error(value, f"INVALID_ASSET_BINDING: parameter {parameter} is bound twice")
        if isinstance(value, ast.Name) and value.id in asset_names:
            assets[parameter] = (("name", value.id), None, value)
            continue
        marker = dependency(value)
        if marker is not None:
            inputs[parameter] = (*marker, value)
            continue
        raise _error(value, (
            f"bind argument {parameter} must name an asset(...) declaration of this module "
            "or an upstream task's output (task.output or task.named_output(\"slot\"))"
        ))
    if not assets and not inputs:
        raise _error(call, "bind needs at least one argument")
    return assets, inputs


def check(function, bind, roles, *, where=None, task=None, at=None):
    """Refuse a binding whose asset or stated roles are not declared.

    Called only where every declaration place is known (planning and
    submission), not when a worker re-reads the source. ``where`` names the
    YAML location of a manifest binding; otherwise the line of ``at`` (the
    statement that declares the task, by default the function) is used.
    ``task`` is the task's name when it differs from the function's.
    """
    name = task or function.name

    def error(message):
        return ValueError(f"{where}: {message}") if where else _error(at or function, message)

    for parameter, entry in sorted(bind.items()):
        key = entry["asset"]
        declared = roles.get(key)
        if declared is None:
            raise error(
                f"UNKNOWN_BOUND_ASSET: parameter {parameter} of {name} is bound to "
                f"{key}, which no asset(...), assets: entry or assets file declares"
            )
        for clause, used in entry.get("uses", {}).items():
            for role in used:
                if role not in declared:
                    raise error(
                        f"MISSING_STRUCTURAL_ROLE: parameter {parameter} of {name} "
                        f"uses role {role} ({clause}) of asset {key}, which declares "
                        f"{', '.join(declared) or 'no roles'}"
                    )


def resolve(function, bound, names, roles, aliases, *, stated_in, stated_where=None, skip=()):
    """The wire ``bind`` of one task: ``{parameter: {"asset", "uses"?, "uses_origin"}}``.

    ``bound`` is the decorator's ``bind`` (``bind_option``) or empty;
    parameters whose default names a module ``asset(...)`` declaration are
    bound too. ``names`` maps declaration names to keys, ``roles`` every
    declared key (module, YAML or assets file) to its roles, and ``aliases``
    module aliases to their uses. A parameter in ``skip`` is bound to
    something else (an upstream output), so its default does not bind it.
    """
    args = function.args
    positional = args.posonlyargs + args.args
    defaults = [None] * (len(positional) - len(args.defaults)) + list(args.defaults)
    parameters = {
        arg.arg: (arg, default)
        for arg, default in (*zip(positional, defaults), *zip(args.kwonlyargs, args.kw_defaults))
    }
    targets = {}
    for parameter, (target, stated, node) in bound.items():
        if parameter not in parameters:
            raise _error(node, f"INVALID_ASSET_BINDING: bind names {parameter}, which is not a "
                               f"parameter of {function.name}")
        kind, value = target
        if kind == "name":
            if value not in names:
                raise _error(node, f"UNKNOWN_BOUND_ASSET: {value} is not an asset(...) "
                                   "declaration of this module")
            value = names[value]
        targets[parameter] = (value, stated, node)
    for parameter, (arg, default) in parameters.items():
        if parameter in skip:
            continue
        if isinstance(default, ast.Name) and default.id in names:
            key = names[default.id]
            if parameter in targets and targets[parameter][0] != key:
                raise _error(default, f"INVALID_ASSET_BINDING: parameter {parameter} is bound "
                                      "to two assets")
            if parameter not in targets:
                targets[parameter] = (key, None, default)
    out = {}
    for parameter, (key, stated, node) in sorted(targets.items()):
        arg = parameters[parameter][0]
        annotated = None
        if arg.annotation is not None:
            annotation = arg.annotation
            if isinstance(annotation, ast.Name) and annotation.id in aliases:
                annotated = aliases[annotation.id]
            else:
                annotated = uses_annotation(annotation)
        entry = {"asset": key}
        if annotated is not None and stated is not None and annotated[0] != stated:
            raise _error(annotated[1], (
                f"CONFLICTING_USES: parameter {parameter} of {function.name} uses "
                f"{annotated[0]} here and {stated} where it is bound "
                f"({stated_where or ('in the YAML manifest' if stated_in == 'yaml' else f'line {node.lineno}')}); "
                "make them equal or remove one"
            ))
        if annotated is not None:
            entry["uses"] = annotated[0]
            entry["uses_origin"] = "python"
            declared = roles.get(key)
            if declared is not None:
                for clause, used in annotated[0].items():
                    for role in used:
                        if role not in declared:
                            raise _error(annotated[1], (
                                f"MISSING_STRUCTURAL_ROLE: parameter {parameter} of "
                                f"{function.name} uses role {role} ({clause}) of asset {key}, "
                                f"which declares {', '.join(declared) or 'no roles'}"
                            ))
        elif stated is not None:
            entry["uses"] = stated
            entry["uses_origin"] = stated_in
        else:
            entry["uses_origin"] = "none"
        out[parameter] = entry
    return out

