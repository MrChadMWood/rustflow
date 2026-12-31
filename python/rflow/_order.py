"""Ordered admission and evidence gates as authored.

A task is **ordered** when its code says it depends on the previous unit of
a stream: ``@task(order=True)``, an ``order`` mapping, or an ``order`` on an
asset it produces. Everything else is derived or defaulted:

========== ===================================== =================================
Field      Accepts                               Default
========== ===================================== =================================
by         ``interval``                          ``interval``
after      ``previous`` (dense), ``recorded``    ``previous``
requires   a fact, ``{any: [...]}``,             ``succeeded``
           ``{all: [...]}``
otherwise  ``wait``, ``skip``, ``fail``          ``wait``
stream     a stream name                         ``asset:KEY`` when the task
                                                 produces exactly one asset (or
                                                 the asset declares the order),
                                                 else ``task:FLOW.TASK``
unit       ``strict``, ``group``                 ``strict``: a run covering several
                                                 positions is refused; ``group``
                                                 checks only the predecessor of
                                                 the first and accepts them all
                                                 with its one success
start      a date or UTC instant                 derived when the stream is made
========== ===================================== =================================

A **gate** (``@task(gate=...)``) is a three-valued expression over stored
evidence: leaves ``{task: T, is: FACT}`` (a task of the same flow; the
lowering adds the control edge) and ``{asset: KEY, is: materialized |
checked}``, each with ``otherwise`` (default ``wait``), combined by ``all``,
``any`` and ``not``.

These functions validate declared values and return their canonical form.
They read literal values only; nothing here runs task code. The engine
(claim guard 9) is what admits, waits, skips or fails.
"""

import re
from datetime import datetime, timezone

# Facts a requirement may name today; the reserved facts have no writer yet
# (``flow_engine::evidence::Fact``), and a mark is never required.
FACTS = ("succeeded", "materialized", "checked", "covered", "changed")
RESERVED_FACTS = ("consumed",)
RESPONSES = ("wait", "skip", "fail")
RELATIONS = ("previous", "recorded")
UNITS = ("strict", "group")
SOURCES = ("interval",)
FIELDS = ("by", "after", "requires", "otherwise", "stream", "group", "unit", "start")
# What a project file may set or override for an ordered task.
OVERRIDES = ("requires", "otherwise", "start")
DEFAULTS = {
    "by": "interval", "after": "previous", "requires": "succeeded", "otherwise": "wait",
    "unit": "strict",
}
# Facts a gate leaf may ask of its subject.
TASK_IS = ("succeeded", "materialized", "checked", "covered", "changed")
ASSET_IS = ("materialized", "checked")
# The bounds of ``flow_engine::evidence::Expr``.
MAX_NODES = 32
MAX_DEPTH = 8
_PARTITION_KEYS = ("partition", "partitions", "mapping", "slice", "slices")
_STREAM = re.compile(r"[A-Za-z][A-Za-z0-9_.:/=-]{0,127}")
_TASK = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_DATE = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})")
_INSTANT = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})Z")
_POSITION = re.compile(r"[0-9]{8}T[0-9]{6}Z")


def _order_error(message):
    return ValueError(f"ORDER_INVALID: {message}")


def _gate_error(message):
    return ValueError(f"GATE_INVALID: {message}")


def requirement(value, error=_order_error):
    """The canonical requirement: a fact, or ``{any|all: [facts]}`` in fact
    order without duplicates."""
    def fact(item):
        if type(item) is not str or item not in FACTS + RESERVED_FACTS:
            raise error(
                f"{item!r} is not a fact; a requirement names {', '.join(FACTS)}"
            )
        if item in RESERVED_FACTS:
            raise error(f"{item} has no writer yet; a requirement names {', '.join(FACTS)}")
        return item

    if type(value) is str:
        return fact(value)
    if type(value) is not dict or len(value) != 1 or next(iter(value)) not in ("any", "all"):
        raise error("requires is a fact, {any: [facts]} or {all: [facts]}")
    (op, items), = value.items()
    if type(items) not in (list, tuple) or not items:
        raise error(f"{op} takes a non-empty list of facts")
    facts = {fact(item) for item in items}
    return {op: [name for name in FACTS if name in facts]}


def start_position(value, error=_order_error):
    """The stream position of a declared start: ``YYYY-MM-DD`` (midnight UTC),
    ``YYYY-MM-DDTHH:MM:SSZ`` or the position itself, as ``YYYYMMDDTHHMMSSZ``."""
    if type(value) is str and _POSITION.fullmatch(value):
        # The shown form (``rflow project show``) reads back as itself.
        value = (f"{value[0:4]}-{value[4:6]}-{value[6:8]}T{value[9:11]}:{value[11:13]}:"
                 f"{value[13:15]}Z")
    match = _INSTANT.fullmatch(value) if type(value) is str else None
    match = match or (_DATE.fullmatch(value) if type(value) is str else None)
    if match is None:
        raise error("start is a date YYYY-MM-DD or a UTC instant YYYY-MM-DDTHH:MM:SSZ")
    parts = [int(part) for part in match.groups()] + [0, 0, 0][: 6 - len(match.groups())]
    try:
        instant = datetime(*parts, tzinfo=timezone.utc)
    except ValueError:
        raise error(f"start {value} is not a real date or time") from None
    return instant.strftime("%Y%m%dT%H%M%SZ")


def fields(value):
    """The declared fields of ``order=``: ``True`` declares none (everything
    derived or defaulted); a mapping declares some. Raises ``ValueError``."""
    if value is True:
        return {}
    if type(value) is not dict:
        raise _order_error("order is True or a literal mapping of " + ", ".join(FIELDS))
    unknown = sorted(str(key) for key in value if key not in FIELDS)
    if unknown:
        raise _order_error(f"order accepts {', '.join(FIELDS)}, not {', '.join(unknown)}")
    out = {}
    for field, item in value.items():
        if field == "by":
            if item not in SOURCES:
                raise _order_error(
                    "by accepts interval: ordering by a partition dimension is not "
                    "available yet"
                )
        elif field == "after":
            if item not in RELATIONS:
                raise _order_error("after is previous (every position) or recorded "
                                   "(the nearest earlier recorded position)")
        elif field == "requires":
            item = requirement(item)
        elif field == "otherwise":
            if item not in RESPONSES:
                raise _order_error("otherwise is wait, skip or fail")
        elif field == "stream":
            if type(item) is not str or not _STREAM.fullmatch(item):
                raise _order_error(
                    "stream is a name of at most 128 letters, digits and _ . : / = -, "
                    "starting with a letter"
                )
        elif field == "group":
            raise _order_error("group names partition dimensions, and ordering by a "
                               "partition dimension is not available yet")
        elif field == "unit":
            if item not in UNITS:
                raise _order_error("unit is strict or group")
        else:
            item = start_position(item)
        out[field] = item
    return out


def overrides(value):
    """Project-file order values (``flows.settings.F.tasks.T.order``): only
    ``requires``, ``otherwise`` and ``start``."""
    if type(value) is not dict or not value:
        raise _order_error("an order override is a mapping of " + ", ".join(OVERRIDES))
    unknown = sorted(str(key) for key in value if key not in OVERRIDES)
    if unknown:
        raise _order_error(
            f"the project file may set {', '.join(OVERRIDES)} of an order, not "
            f"{', '.join(unknown)}: the rest is the code's"
        )
    return fields(value)


def resolve(declared, assets=(), asset=None):
    """The plan document's order of a task: every defaulted field, the
    declared ones, and the stream when it is derivable without the flow
    name. ``asset`` is the asset whose declaration made the task ordered;
    ``assets`` are the keys the task produces."""
    out = {**DEFAULTS, **{key: value for key, value in declared.items()}}
    if "stream" not in out:
        if asset is not None:
            out["stream"] = f"asset:{asset}"
        elif len(assets) == 1:
            out["stream"] = f"asset:{assets[0]}"
    return dict(sorted(out.items()))


def gate(value):
    """The canonical gate: leaves keep their authored order and gain
    ``otherwise`` (default ``wait``). Raises ``ValueError``."""
    count = [0]

    def node(item, depth):
        count[0] += 1
        if count[0] > MAX_NODES:
            raise _gate_error(f"a gate has at most {MAX_NODES} nodes")
        if depth >= MAX_DEPTH:
            raise _gate_error(f"a gate nests at most {MAX_DEPTH} levels")
        if type(item) is not dict:
            raise _gate_error(
                "a gate is {task: T, is: FACT}, {asset: KEY, is: FACT}, {all: [...]}, "
                "{any: [...]} or {not: ...}"
            )
        for key in _PARTITION_KEYS:
            if key in item:
                raise _gate_error(
                    f"{key}: gates over partitions (mapped slices) are not available yet; "
                    "a gate names a task or a whole asset"
                )
        keys = set(item)
        if keys in ({"all"}, {"any"}):
            (op, items), = item.items()
            if type(items) not in (list, tuple) or not items:
                raise _gate_error(f"{op} takes a non-empty list")
            return {op: [node(child, depth + 1) for child in items]}
        if keys == {"not"}:
            return {"not": node(item["not"], depth + 1)}
        response = item.get("otherwise", "wait")
        if response not in RESPONSES:
            raise _gate_error("otherwise is wait, skip or fail")
        keys.discard("otherwise")
        if keys == {"task", "is"}:
            subject = item["task"]
            if type(subject) is not str or not _TASK.fullmatch(subject):
                raise _gate_error("task names a task of the same flow")
            if item["is"] not in TASK_IS:
                raise _gate_error(f"a task gate is one of {', '.join(TASK_IS)}")
            return {"task": subject, "is": item["is"], "otherwise": response}
        if keys == {"asset", "is"}:
            from ._structure import valid_key

            if not valid_key(item["asset"]):
                raise _gate_error("asset names an asset key namespace:path")
            if item["is"] not in ASSET_IS:
                raise _gate_error(f"an asset gate is one of {', '.join(ASSET_IS)}")
            return {"asset": item["asset"], "is": item["is"], "otherwise": response}
        raise _gate_error(
            "a gate is {task: T, is: FACT}, {asset: KEY, is: FACT}, {all: [...]}, "
            f"{{any: [...]}} or {{not: ...}}; found keys {sorted(map(str, item))}"
        )

    return node(value, 0)


def gate_tasks(expr):
    """The task subjects a canonical gate names, sorted."""
    found = set()

    def walk(item):
        if "task" in item:
            found.add(item["task"])
        for op in ("all", "any"):
            for child in item.get(op, ()):
                walk(child)
        if "not" in item:
            walk(item["not"])

    walk(expr)
    return sorted(found)


def is_position(value):
    return type(value) is str and _POSITION.fullmatch(value) is not None
