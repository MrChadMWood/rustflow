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
import hashlib
import json
import re
from collections.abc import Mapping, Sequence

# flow_core::slices::key: the key charset, 128 bytes; a domain name is a
# key of at most 63 bytes (partition_domain.name).
_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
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


def facet(tasks, declared, where):
    """The plan's ``partitions`` facet: the domains and bindings of every
    partitioned asset a task of ``tasks`` records. ``declared`` maps an
    asset key to its ``normalize`` result, ``where`` to its declaration's
    place. A partitioned asset needs ``record_assets=True`` on its producer:
    partitions run on the execution engine, which records assets. Returns
    ``{}`` when no recorded asset is partitioned."""
    domains, assets, named = {}, {}, {}
    for task, options in tasks.items():
        for key in options.get("assets", ()):
            if key not in declared:
                continue
            if "record_assets" not in options:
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
    if not assets:
        return {}
    return {
        "domains": dict(sorted(domains.items())),
        "assets": dict(sorted(assets.items())),
    }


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
