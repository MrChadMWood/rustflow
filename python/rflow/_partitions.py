"""Partition domains of assets: the constructors an asset
declares its partitions with, and their lowering into the plan's
``partitions`` facet.

An asset declares its domain once::

    days = asset("sales:daily", partitions=daily(timezone="America/New_York"),
                 start="2024-01-01")

A domain is a named key space. ``hourly``, ``daily``, ``weekly`` and
``monthly`` are time domains, ``static`` an ordered key list, ``dynamic`` a
domain whose members are operational state (``rflow partitions add``), and
``multi`` named dimensions of other domains. Each has a name; omitted, it is
derived from the definition (``daily`` for ``daily()``,
``daily.America.New_York`` for that timezone), so two assets that declare
the same definition share one domain. ``start``, ``end``, ``exclude`` and
``include_open`` are the asset's extent in its domain, not the domain's.

This module holds the frozen ``Partitions`` value, the passive (AST and
YAML) reading of the constructors and the facet a plan carries. Nothing
here imports or runs task code.
"""

import ast
import datetime
import hashlib
import json
import re
from collections.abc import Mapping, Sequence

# flow_core::slices::key: the key charset, 128 bytes; a domain name is a
# key of at most 63 bytes (partition_domain.name).
_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")


def valid_key(value):
    """Whether ``value`` is a partition key: a key, or a multi key of keys
    joined by ``|``."""
    return type(value) is str and len(value) <= 1024 and all(
        _KEY.fullmatch(part) for part in value.split("|")
    )
_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,63}")
_DIMENSION = re.compile(r"[A-Za-z0-9_.:-]{1,63}")
_TIMEZONE = re.compile(r"[A-Za-z0-9_+./-]{1,64}")
_OFFSET = re.compile(r"(?:([0-9]{1,2})h)?(?:([0-9]{1,4})m)?")
MAX_STATIC_KEYS = 4096
MAX_DIMENSIONS = 8
GRAINS = {"hourly": "hour", "daily": "day", "weekly": "week", "monthly": "month"}
WEEK_STARTS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
CONSTRUCTORS = (*GRAINS, "static", "dynamic", "multi")


def _invalid(message):
    return ValueError(f"PARTITION_DOMAIN_INVALID: {message}")


def _name(name, what):
    if name is not None and (type(name) is not str or not _NAME.fullmatch(name)):
        raise _invalid(f"{what}: name {name!r} is not a domain name (1 to 63 letters, "
                       "digits, _, ., : or -)")
    return name


def _digest(definition):
    text = json.dumps(definition, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()[:12]


class Partitions:
    """A partition domain: what ``hourly()``, ``daily()``, ``weekly()``,
    ``monthly()``, ``static()``, ``dynamic()`` and ``multi()`` return, for
    ``asset(partitions=...)``.

    ``name`` is the domain's name; ``definition`` its key-space definition
    as the plan names it; ``domains()`` every domain it needs by name (a
    multi domain's dimensions too). Frozen; equal when both are equal.
    """

    __slots__ = ("_name", "_definition", "_dimensions", "_derived")

    def __init__(self, name, definition, dimensions=(), derived=False):
        object.__setattr__(self, "_name", name)
        object.__setattr__(self, "_definition", definition)
        object.__setattr__(self, "_dimensions", tuple(dimensions))
        # The name was derived, not given (a multi dimension renames an
        # unnamed static domain after itself).
        object.__setattr__(self, "_derived", derived)

    @property
    def name(self) -> str:
        return self._name

    @property
    def definition(self) -> dict:
        return json.loads(json.dumps(self._definition))

    @property
    def kind(self) -> str:
        return self._definition["kind"]

    def domains(self) -> dict:
        """Every domain this one needs, by name: itself and, for a multi
        domain, its dimensions' domains. Raises ``ValueError`` when two of
        them share a name with different definitions."""
        out = {}
        for dimension in self._dimensions:
            _merge(out, dimension.domains(), f"domain {self._name}")
        _merge(out, {self._name: self.definition}, f"domain {self._name}")
        return out

    def __setattr__(self, name, value):
        raise AttributeError("Partitions is frozen")

    __delattr__ = __setattr__

    def __eq__(self, other):
        return (
            type(other) is Partitions and self._name == other._name
            and self._definition == other._definition
        )

    def __hash__(self):
        return hash((self._name, json.dumps(self._definition, sort_keys=True)))

    def __repr__(self):
        return f"Partitions({self._name!r}, {self._definition!r})"


def _merge(into, domains, where):
    for name, definition in domains.items():
        if name in into and into[name] != definition:
            raise _invalid(
                f"{where}: two definitions are both named {name}; give one another name="
            )
        into[name] = definition


def _offset_seconds(offset, grain):
    """``offset`` (``"6h"``, ``"30m"``, ``"6h30m"``) in seconds: where a
    period starts after its civil boundary, in whole minutes below one
    period of the grain below (an hour for hourly, a day otherwise)."""
    if offset is None:
        return 0
    match = _OFFSET.fullmatch(offset) if type(offset) is str and offset else None
    if match is None or not any(match.groups()):
        raise _invalid(f"offset {offset!r} is a duration such as \"6h\", \"30m\" or \"6h30m\"")
    seconds = int(match[1] or 0) * 3600 + int(match[2] or 0) * 60
    limit = 3600 if grain == "hour" else 86400
    if seconds >= limit:
        raise _invalid(f"offset {offset!r} must be below {'an hour' if limit == 3600 else 'a day'} "
                       f"for a {grain} domain")
    return seconds


def _time(word, timezone, offset, week_start, day, name):
    grain = GRAINS[word]
    if type(timezone) is not str or not _TIMEZONE.fullmatch(timezone) or ".." in timezone:
        raise _invalid(f"{word}: timezone {timezone!r} is not an IANA zone name such as "
                       "\"UTC\" or \"America/New_York\"")
    definition = {"kind": "time", "grain": grain, "timezone": timezone}
    seconds = _offset_seconds(offset, grain)
    if seconds:
        definition["offset_s"] = seconds
    if grain == "week":
        if week_start not in WEEK_STARTS:
            raise _invalid(f"weekly needs week_start, one of {', '.join(WEEK_STARTS)}")
        definition["week-start"] = week_start
    if day is not None:
        if type(day) is not int or not 1 <= day <= 31:
            raise _invalid("monthly day is 1 to 31 (clamped to each month's last day)")
        if day != 1:
            definition["day"] = day
    if _name(name, word) is None:
        parts = [word]
        if timezone != "UTC":
            parts.append(timezone.replace("/", "."))
        if grain == "week":
            parts.append(week_start)
        if "day" in definition:
            parts.append(f"day{day}")
        if seconds:
            parts.append(f"at{seconds // 3600:02d}{seconds % 3600 // 60:02d}")
        name = ".".join(parts)
        if not _NAME.fullmatch(name):
            name = f"{word}.{_digest(definition)}"
    return Partitions(name, definition)


def hourly(timezone: str = "UTC", *, offset: str | None = None,
           name: str | None = None) -> Partitions:
    """Hour partitions of ``timezone``: each the longest UTC interval in which
    civil hour and offset are constant. Keys are UTC instants
    (``2024-11-03T05:00Z``), so a repeated civil hour gives two keys and a
    skipped one none. ``offset`` (minutes, such as ``"30m"``) starts each hour
    that far past the civil hour."""
    return _time("hourly", timezone, offset, None, None, name)


def daily(timezone: str = "UTC", *, offset: str | None = None,
          name: str | None = None) -> Partitions:
    """Civil-day partitions of ``timezone`` (23, 24 or 25 hours); keys are
    dates (``2024-11-03``). ``offset`` (such as ``"6h"``) starts each day at
    that time of day."""
    return _time("daily", timezone, offset, None, None, name)


def weekly(timezone: str = "UTC", *, week_start: str, offset: str | None = None,
           name: str | None = None) -> Partitions:
    """Week partitions of ``timezone`` starting on ``week_start`` (``"monday"``
    to ``"sunday"``; there is no default); keys are each week's first date."""
    return _time("weekly", timezone, offset, week_start, None, name)


def monthly(timezone: str = "UTC", *, day: int | None = None, offset: str | None = None,
            name: str | None = None) -> Partitions:
    """Month partitions of ``timezone``; keys are ``YYYY-MM``. ``day`` (1 to
    31, clamped to each month's last day) starts each month on that day."""
    return _time("monthly", timezone, offset, None, day, name)


def static(keys: Sequence[str], *, name: str | None = None) -> Partitions:
    """A fixed, ordered key list (1 to 4096 keys): a key's order is its
    position. Changing the list changes the domain."""
    if isinstance(keys, (str, bytes)) or not isinstance(keys, Sequence):
        raise _invalid("static takes a list of keys")
    keys = list(keys)
    if not 1 <= len(keys) <= MAX_STATIC_KEYS:
        raise _invalid(f"static takes 1 to {MAX_STATIC_KEYS} keys")
    for key in keys:
        if type(key) is not str or not _KEY.fullmatch(key):
            raise _invalid(f"static key {key!r} is not a key (1 to 128 letters, digits, "
                           "_, ., : or -)")
    repeated = sorted({key for key in keys if keys.count(key) > 1})
    if repeated:
        raise _invalid(f"static repeats {', '.join(repeated)}")
    definition = {"kind": "static", "keys": keys}
    if _name(name, "static") is not None:
        return Partitions(name, definition)
    return Partitions(f"static.{_digest(definition)}", definition, derived=True)


def dynamic(name: str) -> Partitions:
    """A domain whose members are operational state: added and retired with
    ``rflow partitions add|retire`` (or by the project that declares it),
    never by code. ``name`` names it."""
    if name is None:
        raise _invalid("dynamic needs the domain's name")
    return Partitions(_name(name, "dynamic"), {"kind": "dynamic"})


def multi(*, name: str | None = None, **dimensions: Partitions) -> Partitions:
    """Named dimensions, in declared order, each a domain of another kind:
    ``multi(date=daily(), region=static(["us", "eu"]))``. A key joins the
    dimension keys with ``|`` (``2024-01-01|eu``). A static dimension
    without a name is named after its dimension."""
    if not 2 <= len(dimensions) <= MAX_DIMENSIONS:
        raise _invalid(f"multi takes 2 to {MAX_DIMENSIONS} dimensions")
    pairs, parts = [], []
    for dimension, domain in dimensions.items():
        if not _DIMENSION.fullmatch(dimension):
            raise _invalid(f"multi dimension {dimension!r} is not a valid name")
        if type(domain) is not Partitions or domain.kind == "multi":
            raise _invalid(f"multi dimension {dimension} is a domain of another kind, such as "
                           "daily() or static([...])")
        if domain.kind == "static" and domain._derived:
            domain = Partitions(dimension, domain.definition)
        parts.append(domain)
        pairs.append({"name": dimension, "domain": domain.name})
    definition = {"kind": "multi", "dimensions": pairs}
    name = _name(name, "multi") or ".".join(dimensions)
    if not _NAME.fullmatch(name):
        name = f"multi.{_digest(definition)}"
    result = Partitions(name, definition, parts)
    result.domains()
    return result


def normalize(key, partitions, start=None, end=None, exclude=None, include_open=None):
    """The partitions declaration of asset ``key``: ``{"domains": {name:
    definition}, "binding": {"domain": name, "extent": {...}}}``, or
    ``None`` when the asset declares none. Raises ``ValueError``."""
    def refused(message):
        return ValueError(f"PARTITION_DOMAIN_INVALID: asset {key}: {message}")

    if partitions is None:
        if any(value is not None for value in (start, end, exclude, include_open)):
            raise refused("start, end, exclude and include_open need partitions=")
        return None
    if type(partitions) is not Partitions:
        raise refused("partitions= takes a domain such as daily(), static([...]) or "
                      "dynamic(\"name\")")
    try:
        domains = partitions.domains()
    except ValueError as exc:
        raise refused(str(exc).removeprefix("PARTITION_DOMAIN_INVALID: ")) from None
    timed = partitions.kind == "time" or any(
        domains[pair["domain"]]["kind"] == "time"
        for pair in partitions.definition.get("dimensions", ())
    )
    extent = {}
    for field, value in (("start", start), ("end", end)):
        if value is None:
            continue
        if not timed:
            raise refused(f"{field} is for a time domain or a multi domain with one")
        if type(value) is not str or not _KEY.fullmatch(value):
            raise refused(f"{field} {value!r} is a key of the asset's domain, such as "
                          "\"2024-01-01\"")
        extent[field] = value
    if exclude is not None:
        if isinstance(exclude, (str, bytes)) or not isinstance(exclude, Sequence) or not all(
            type(item) is str and re.fullmatch(r"[A-Za-z0-9_.:|-]{1,128}", item)
            for item in exclude
        ):
            raise refused("exclude is a list of keys")
        if len(set(exclude)) != len(exclude):
            raise refused("exclude lists a key twice")
        if exclude:
            extent["exclude"] = sorted(exclude)
    if include_open is not None:
        if type(include_open) is not bool:
            raise refused("include_open is True or False")
        if include_open and not timed:
            raise refused("include_open is for a time domain or a multi domain with one")
        if include_open:
            extent["include_open"] = True
    binding = {"domain": partitions.name}
    if extent:
        binding["extent"] = extent
    return {"domains": domains, "binding": binding}


# ---------------------------------------------------------------------------
# Passive reading (no code runs).


_ARGUMENTS = {
    "hourly": ("timezone", {"timezone", "offset", "name"}),
    "daily": ("timezone", {"timezone", "offset", "name"}),
    "weekly": ("timezone", {"timezone", "week_start", "offset", "name"}),
    "monthly": ("timezone", {"timezone", "day", "offset", "name"}),
    "static": ("keys", {"keys", "name"}),
    "dynamic": ("name", {"name"}),
}


def _build(word, arguments):
    """Call constructor ``word`` with keyword ``arguments``."""
    constructors = {
        "hourly": hourly, "daily": daily, "weekly": weekly, "monthly": monthly,
        "static": static, "dynamic": dynamic, "multi": multi,
    }
    if word == "dynamic" and "name" not in arguments:
        raise _invalid("dynamic needs the domain's name")
    if word == "weekly" and "week_start" not in arguments:
        raise _invalid(f"weekly needs week_start, one of {', '.join(WEEK_STARTS)}")
    return constructors[word](**arguments)


def from_ast(node):
    """The domain a literal constructor call builds (``daily(timezone="UTC")``,
    ``multi(date=daily(), region=static(["us", "eu"]))``), read without
    running anything. Raises ``ValueError`` with the node's line."""
    return _from_ast(node)


def _error(node, message):
    return ValueError(f"line {node.lineno}: {message}")


def _from_ast(node):
    message = ("partitions= takes a literal domain constructor call: hourly(), daily(), "
               "weekly(week_start=...), monthly(), static([...]), dynamic(\"name\") or "
               "multi(DIMENSION=..., ...)")
    if not (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and node.func.id in CONSTRUCTORS
    ):
        raise _error(node, message)
    word = node.func.id
    names = [keyword.arg for keyword in node.keywords]
    if None in names or len(set(names)) != len(names):
        raise _error(node, message)
    arguments = {}
    if word == "multi":
        if node.args:
            raise _error(node, "multi takes its dimensions as keywords: multi(date=daily(), ...)")
        for keyword in node.keywords:
            if keyword.arg == "name":
                arguments["name"] = _literal(keyword.value, node, message)
            else:
                arguments[keyword.arg] = _from_ast(keyword.value)
    else:
        positional, allowed = _ARGUMENTS[word]
        if len(node.args) > 1 or (node.args and positional in names):
            raise _error(node, message)
        unknown = sorted(set(names) - allowed)
        if unknown:
            raise _error(node, f"{word}() takes {', '.join(sorted(allowed))}, not "
                         f"{', '.join(unknown)}")
        if node.args:
            arguments[positional] = _literal(node.args[0], node, message)
        for keyword in node.keywords:
            arguments[keyword.arg] = _literal(keyword.value, node, message)
    try:
        return _build(word, arguments)
    except TypeError:
        raise _error(node, message) from None
    except ValueError as exc:
        raise _error(node, str(exc)) from None


def _literal(value, node, message):
    try:
        if any(isinstance(part, ast.Call) for part in ast.walk(value)):
            raise ValueError
        return ast.literal_eval(value)
    except (ValueError, TypeError, RecursionError, SyntaxError):
        raise _error(node, message) from None


def from_plain(value):
    """The domain of a YAML ``partitions:`` value, as the bundled parser
    reports it: a constructor word (``daily``), or a mapping of one
    constructor to its arguments (``{daily: {timezone: UTC}}``, ``{weekly:
    {week-start: monday}}``, ``{static: [us, eu]}``, ``{dynamic: customers}``,
    ``{multi: {date: daily, region: {static: [us, eu]}}}``) with an optional
    ``name``. Raises ``ValueError``."""
    return _from_plain(value)


def _from_plain(value):
    message = ("partitions is a domain: hourly, daily, monthly, or one of {hourly: {...}}, "
               "{daily: {...}}, {weekly: {week-start: ...}}, {monthly: {...}}, "
               "{static: [KEY, ...]}, {dynamic: NAME}, {multi: {DIMENSION: DOMAIN, ...}}, "
               "with an optional name")
    if type(value) is str and value in ("hourly", "daily", "monthly"):
        return _build(value, {})
    if not isinstance(value, Mapping):
        raise _invalid(message)
    entry = dict(value)
    name = entry.pop("name", None)
    if len(entry) != 1 or next(iter(entry)) not in CONSTRUCTORS:
        raise _invalid(message)
    [(word, given)] = entry.items()
    arguments = {} if name is None else {"name": name}
    if word in GRAINS:
        if given is None:
            given = {}
        if not isinstance(given, Mapping):
            raise _invalid(message)
        allowed = {"timezone", "offset", "week-start", "day"}
        unknown = sorted(set(given) - allowed)
        if unknown:
            raise _invalid(f"{word} takes {', '.join(sorted(allowed))}, not {', '.join(unknown)}")
        for field, field_value in given.items():
            arguments[field.replace("-", "_")] = field_value
    elif word == "static":
        if isinstance(given, Mapping):
            if set(given) - {"keys"} or "keys" not in given:
                raise _invalid("static takes a list of keys, or {keys: [...]}")
            given = given["keys"]
        arguments["keys"] = given
    elif word == "dynamic":
        if name is not None:
            raise _invalid("dynamic takes its name: {dynamic: NAME}")
        arguments["name"] = given
    else:
        if not isinstance(given, Mapping):
            raise _invalid("multi takes a mapping of dimensions to domains")
        for dimension, domain in given.items():
            if dimension == "name":
                raise _invalid("a multi dimension is not called name")
            arguments[dimension] = _from_plain(domain)
    try:
        return _build(word, arguments)
    except TypeError:
        raise _invalid(message) from None


def facet(tasks, declared, where, ports=None):
    """The plan's ``partitions`` facet: the domains and bindings of every
    partitioned asset a task of ``tasks`` records or reads through an input
    port, and the input ports. ``declared`` maps an asset key to its
    ``normalize`` result, ``where`` to its declaration's place, ``ports`` a
    task to its input ports (``{parameter: port}``, ``port_document``). A
    partitioned asset needs ``record_assets=True`` on its producer:
    partitions run on the execution engine, which records assets. Returns
    ``{}`` when no recorded asset is partitioned and no task reads one."""
    domains, assets, named = {}, {}, {}
    ports = ports or {}
    for task, options in tasks.items():
        read = [port["asset"] for port in ports.get(task, {}).values()]
        for key in (*options.get("assets", ()), *read):
            if key not in declared:
                continue
            produces = key in options.get("assets", ())
            if produces and "record_assets" not in options:
                raise ValueError(
                    f"PARTITIONS_NEED_RECORD_ASSETS: task {task} produces partitioned asset "
                    f"{key}; partitioned assets are recorded on the execution engine, so set "
                    "record_assets=True"
                )
            entry = declared[key]
            for name, definition in entry["domains"].items():
                if name in domains and domains[name] != definition:
                    raise ValueError(
                        f"PARTITION_DOMAIN_CONFLICT: domain {name} is declared as "
                        f"{_describe(domains[name])} for asset {named[name]} "
                        f"({where[named[name]]}) and as {_describe(definition)} for asset "
                        f"{key} ({where[key]}); give one another name="
                    )
                domains[name] = definition
                named.setdefault(name, key)
            assets[key] = entry["binding"]
    declared_ports = {}
    for task, found in sorted(ports.items()):
        entry = {}
        inputs = [
            {"parameter": parameter, **port} for parameter, port in sorted(found.items())
            if "unconsumed" not in port
        ]
        consumes = [
            {"parameter": parameter, "asset": port["asset"], **port["unconsumed"]}
            for parameter, port in sorted(found.items()) if "unconsumed" in port
        ]
        if inputs:
            entry["inputs"] = inputs
        if consumes:
            entry["consumes"] = consumes
        if entry:
            declared_ports[task] = entry
    if not assets and not declared_ports:
        return {}
    out = {}
    if domains:
        out["domains"] = dict(sorted(domains.items()))
    if assets:
        out["assets"] = dict(sorted(assets.items()))
    if declared_ports:
        out["ports"] = declared_ports
    return out


# ---------------------------------------------------------------------------
# Input ports: ``ASSET.data(mapping=None, missing="fail", from_=None)``.

MISSING_POLICIES = ("fail", "wait", "allow")
MAX_RELATION_PAIRS = 1024


class PortMapping:
    """How an input port's slices follow from the task's output slices,
    when inference would not give it: ``window(offset=, span=)``,
    ``latest(n)``, ``dimensions(...)``, or (as ``mapping=``) ``"all"``,
    ``"identity"`` or a static relation ``{downstream: [upstream, ...]}``.
    Frozen; ``document`` is the plan's mapping document."""

    __slots__ = ("_document",)

    def __init__(self, document):
        object.__setattr__(self, "_document", document)

    @property
    def document(self) -> dict:
        return json.loads(json.dumps(self._document))

    def __setattr__(self, name, value):
        raise AttributeError("PortMapping is frozen")

    __delattr__ = __setattr__

    def __eq__(self, other):
        return type(other) is PortMapping and self._document == other._document

    def __hash__(self):
        return hash(json.dumps(self._document, sort_keys=True))

    def __repr__(self):
        return f"PortMapping({self._document!r})"


def _mapping_invalid(message):
    return ValueError(f"PARTITION_MAPPING_INVALID: {message}")


def window(offset: int = 0, span: int = 1) -> PortMapping:
    """Every upstream window that intersects the downstream window, shifted
    by ``offset`` downstream periods and widened to ``span`` of them:
    ``window(offset=-1)`` reads the previous period, ``window(span=7)`` the
    last seven."""
    if type(offset) is not int or type(span) is not int or not 1 <= span <= 4096:
        raise _mapping_invalid("window takes integers offset= and span= (1 to 4096)")
    return PortMapping({"kind": "window", "offset": offset, "span": span})


def latest(n: int) -> PortMapping:
    """The last ``n`` upstream members at the run's pin."""
    if type(n) is not int or not 1 <= n <= 4096:
        raise _mapping_invalid("latest takes a count of 1 to 4096")
    return PortMapping({"kind": "latest", "n": n})


def dimensions(**dimensions) -> PortMapping:
    """A mapping onto a ``multi`` upstream asset, per upstream dimension:
    ``"all"`` (every member: a broadcast), a mapping (``"identity"``,
    ``window(...)``, ``latest(n)`` or a static relation) from the downstream
    dimension of the same name, or ``(DOWNSTREAM_DIMENSION, mapping)``."""
    if not 1 <= len(dimensions) <= MAX_DIMENSIONS:
        raise _mapping_invalid(f"dimensions takes 1 to {MAX_DIMENSIONS} dimensions")
    out = {}
    for name, value in dimensions.items():
        if not _DIMENSION.fullmatch(name):
            raise _mapping_invalid(f"dimension {name!r} is not a valid name")
        if value == "all":
            out[name] = {"kind": "all"}
            continue
        source = name
        if type(value) is tuple:
            if len(value) != 2 or type(value[0]) is not str or not _DIMENSION.fullmatch(value[0]):
                raise _mapping_invalid(f"dimension {name}: (DOWNSTREAM_DIMENSION, mapping)")
            source, value = value
        inner = mapping_document(value)
        if inner["kind"] in ("multi", "whole", "all"):
            raise _mapping_invalid(f"dimension {name}: a mapping of one dimension")
        out[name] = {"kind": "match", "from": source, "mapping": inner}
    return PortMapping({"kind": "multi", "dimensions": out})


def mapping_document(value):
    """The plan's mapping document of a ``mapping=`` value. Raises
    ``ValueError``."""
    if type(value) is PortMapping:
        return value.document
    if value in ("all", "identity"):
        return {"kind": value}
    if isinstance(value, Mapping):
        relation = {}
        pairs = 0
        for down, ups in value.items():
            if isinstance(ups, str):
                ups = [ups]
            if (
                type(down) is not str or not _KEY.fullmatch(down)
                or isinstance(ups, (bytes, bytearray)) or not isinstance(ups, Sequence)
                or not ups or not all(type(up) is str and _KEY.fullmatch(up) for up in ups)
                or len(set(ups)) != len(ups)
            ):
                raise _mapping_invalid(
                    "a static relation maps each downstream key to a list of upstream keys"
                )
            pairs += len(ups)
            relation[down] = sorted(ups)
        if not relation or pairs > MAX_RELATION_PAIRS:
            raise _mapping_invalid(f"a static relation has 1 to {MAX_RELATION_PAIRS} pairs")
        return {"kind": "static", "relation": dict(sorted(relation.items()))}
    raise _mapping_invalid(
        "mapping= takes window(...), latest(n), dimensions(...), \"all\", \"identity\" or a "
        "static relation {downstream: [upstream, ...]}"
    )


def port_document(key, mapping=None, missing="fail", from_=None):
    """One input port of asset ``key``, as the plan's ``ports`` names it
    (without its parameter): only what differs from the defaults."""
    port = {"asset": key}
    if mapping is not None:
        port["mapping"] = mapping_document(mapping)
    if missing not in MISSING_POLICIES:
        raise ValueError(
            f"PARTITION_MISSING_INVALID: asset {key}: missing= is one of "
            f"{', '.join(MISSING_POLICIES)}"
        )
    if missing != "fail":
        port["missing"] = missing
    if from_ is not None:
        if type(from_) is not str:
            from_ = getattr(from_, "key", from_)
        if type(from_) is not str or not from_:
            raise ValueError(f"PARTITION_MAPPING_INVALID: asset {key}: from_= names an output asset")
        port["from"] = from_
    return port


CONSUMER_VERSIONS = ("latest", "all")
CONSUMER_ORDERS = ("arrival", "independent")
DEFAULT_CONSUMER_LIMIT = 32
MAX_CONSUMER_LIMIT = 256
_START = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(T[0-9]{2}:[0-9]{2}:[0-9]{2}Z)?")


def consumer_document(key, limit=None, versions=None, order=None, start=None, name=None,
                      allow_empty=False):
    """One consumer port of asset ``key`` (``ASSET.unconsumed(...)``), as the
    plan's ``ports.TASK.consumes`` names it without its parameter: only what
    differs from the defaults. Raises ``ValueError``."""
    def invalid(message):
        return ValueError(f"INVALID_CONSUMER: asset {key}: {message}")

    policy = {}
    if limit is not None:
        if type(limit) is not int or not 1 <= limit <= MAX_CONSUMER_LIMIT:
            raise invalid(f"limit= is 1 to {MAX_CONSUMER_LIMIT}")
        if limit != DEFAULT_CONSUMER_LIMIT:
            policy["limit"] = limit
    if versions is not None:
        if versions not in CONSUMER_VERSIONS:
            raise invalid("versions= is latest (the default) or all")
        if versions != "latest":
            policy["versions"] = versions
    if order is not None:
        if order not in CONSUMER_ORDERS:
            raise invalid("order= is arrival (the default) or independent")
        if order != "arrival":
            policy["order"] = order
    if start is not None:
        if isinstance(start, datetime.datetime):
            if start.tzinfo is None:
                raise invalid("start= is a UTC date, instant or aware datetime")
            start = start.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        elif isinstance(start, datetime.date):
            start = start.isoformat()
        if type(start) is not str or not _START.fullmatch(start):
            raise invalid("start= is a UTC date YYYY-MM-DD or instant YYYY-MM-DDTHH:MM:SSZ")
        policy["start"] = start
    if name is not None:
        if type(name) is not str or not _KEY.fullmatch(name):
            raise invalid("name= is a consumer name of letters, digits, '.', '_' and '-'")
        policy["consumer"] = name
    if type(allow_empty) is not bool:
        raise invalid("allow_empty= is True or False")
    if allow_empty:
        policy["allow_empty"] = True
    return {"asset": key, "unconsumed": policy}


_CONSUMER_FIELDS = ("limit", "versions", "order", "start", "name", "allow_empty")


def consumer_from_plain(entry):
    """The consumer port of a YAML ``inputs`` entry ``{asset: KEY,
    unconsumed: true, limit?, versions?, order?, start?, name?,
    allow_empty?}``: the document ``KEY.unconsumed(...)`` gives. Raises
    ``ValueError``."""
    if entry.get("unconsumed") is not True:
        raise ValueError(f"INVALID_CONSUMER: asset {entry['asset']}: unconsumed is true")
    given = {field: entry[field] for field in _CONSUMER_FIELDS if field in entry}
    if "start" in given and isinstance(given["start"], datetime.date):
        given["start"] = given["start"].isoformat()
    return consumer_document(entry["asset"], **given)


_PLAIN_MAPPING = ("mapping is all, identity, window, or one of {window: {offset: N, span: N}}, "
                  "{latest: N}, {static: {DOWNSTREAM: [UPSTREAM, ...]}}, "
                  "{dimensions: {DIMENSION: all | MAPPING | {from: DIMENSION, mapping: MAPPING}}}")


def mapping_from_plain(value):
    """The ``mapping=`` value of a YAML input port's ``mapping``, as the
    bundled parser reports it: ``all``, ``identity``, ``window``, or a
    mapping of one constructor to its arguments (``{window: {offset: -1,
    span: 7}}``, ``{latest: 3}``, ``{static: {eu: [de, fr]}}``,
    ``{dimensions: {date: identity, region: all, area: {from: date, mapping:
    {static: {...}}}}}``). Built with the constructors ``ASSET.data()``
    takes, so both give one document. Raises ``ValueError``."""
    if value in ("all", "identity"):
        return value
    if value == "window":
        return window()
    if not isinstance(value, Mapping) or len(value) != 1:
        raise _mapping_invalid(_PLAIN_MAPPING)
    [(word, given)] = value.items()
    if word == "window":
        if given is None:
            given = {}
        if not isinstance(given, Mapping) or not set(given) <= {"offset", "span"}:
            raise _mapping_invalid("window takes {offset: N, span: N}")
        return window(**given)
    if word == "latest":
        return latest(given)
    if word == "static":
        if not isinstance(given, Mapping):
            raise _mapping_invalid(
                "a static relation maps each downstream key to a list of upstream keys"
            )
        return dict(given)
    if word == "dimensions":
        if not isinstance(given, Mapping):
            raise _mapping_invalid("dimensions maps each upstream dimension to its mapping")
        out = {}
        for name, entry in given.items():
            if type(name) is not str:
                raise _mapping_invalid("dimensions maps each upstream dimension to its mapping")
            if entry == "all":
                out[name] = "all"
            elif isinstance(entry, Mapping) and "from" in entry:
                if set(entry) != {"from", "mapping"}:
                    raise _mapping_invalid(
                        f"dimension {name}: {{from: DOWNSTREAM_DIMENSION, mapping: MAPPING}}"
                    )
                out[name] = (entry["from"], mapping_from_plain(entry["mapping"]))
            else:
                out[name] = mapping_from_plain(entry)
        return dimensions(**out)
    raise _mapping_invalid(_PLAIN_MAPPING)


def port_from_plain(entry):
    """The input port of a YAML ``inputs`` entry ``{asset: KEY, mapping?,
    missing?, from?}``: the document ``KEY.data(mapping=, missing=,
    from_=)`` gives. Raises ``ValueError``."""
    key = entry["asset"]
    given = {}
    if "mapping" in entry:
        given["mapping"] = mapping_from_plain(entry["mapping"])
    if "missing" in entry:
        given["missing"] = entry["missing"]
    if "from" in entry:
        given["from_"] = entry["from"]
    return port_document(key, **given)


def mapping_from_ast(node):
    """The mapping a literal ``mapping=`` value builds, read without running
    anything. Raises ``ValueError`` with the node's line."""
    message = ("mapping= takes a literal window(...), latest(n), dimensions(...), \"all\", "
               "\"identity\" or a static relation {downstream: [upstream, ...]}")
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in (
        "window", "latest", "dimensions"
    ):
        word = node.func.id
        names = [keyword.arg for keyword in node.keywords]
        if None in names or len(set(names)) != len(names):
            raise _error(node, message)
        try:
            if word == "dimensions":
                if node.args:
                    raise _error(node, message)
                values = {}
                for keyword in node.keywords:
                    value = keyword.value
                    if isinstance(value, ast.Tuple) and len(value.elts) == 2:
                        values[keyword.arg] = (
                            _literal(value.elts[0], node, message), mapping_from_ast(value.elts[1]),
                        )
                    elif isinstance(value, ast.Call):
                        values[keyword.arg] = mapping_from_ast(value)
                    else:
                        values[keyword.arg] = _literal(value, node, message)
                return dimensions(**values)
            arguments = [_literal(arg, node, message) for arg in node.args]
            keywords = {keyword.arg: _literal(keyword.value, node, message) for keyword in node.keywords}
            return (window if word == "window" else latest)(*arguments, **keywords)
        except TypeError:
            raise _error(node, message) from None
        except ValueError as exc:
            if str(exc).startswith("line "):
                raise
            raise _error(node, str(exc)) from None
    value = _literal(node, node, message)
    try:
        mapping_document(value)
    except ValueError as exc:
        raise _error(node, str(exc)) from None
    return value


def _describe(definition):
    if definition["kind"] == "time":
        return f"{definition['grain']} ({definition['timezone']})"
    if definition["kind"] == "static":
        return f"static ({len(definition['keys'])} keys)"
    if definition["kind"] == "multi":
        return "multi (" + ", ".join(
            f"{pair['name']}={pair['domain']}" for pair in definition["dimensions"]
        ) + ")"
    return definition["kind"]
