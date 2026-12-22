"""Task values: the default codec registry and the declared codecs.

A task returns an ordinary Python value. Without a declaration it is encoded
by the **default registry**, chosen by the value's exact type; a value of no
registered type is refused (``ValueError``), never encoded another way:

==========================================  ============  ======================================
Value                                       Codec         Preserves
==========================================  ============  ======================================
``None``, ``bool``, ``int`` (any size),     ``value/1``   type and value exactly; ``float`` by
``float`` (incl. nan, inf, -0.0), ``str``,                bits, ``Decimal`` with its exponent,
``bytes``, ``list``, ``tuple``, ``dict``                  ``set`` members, ``dict`` order and
(any supported key), ``set``,                             key types, ``datetime`` with
``frozenset``, ``datetime``, ``date``,                    microseconds, ``fold`` and a fixed
``time``, ``timedelta``, ``Decimal``,                     offset or IANA zone
``UUID``, ``complex``
a dataclass instance (importable class)     ``value/1``   class by import path, every field
                                                          value; no ``__init__`` is called
an ``Enum`` member (importable class)       ``value/1``   class by import path and member
``numpy.ndarray`` (no object dtype)         ``npy/1``     dtype, shape, memory order, values
``pyarrow.Table`` / ``RecordBatch``         ``arrow/1``   schema, metadata, nulls
``pandas.DataFrame`` / ``Series``           ``arrow/1``   as ``pyarrow.Table.from_pandas``
                                                          preserves (index, dtypes, timezone);
                                                          needs pyarrow
``polars.DataFrame``                        ``arrow/1``   schema, nulls (Polars IPC)
==========================================  ============  ======================================

The encoded bytes describe themselves, so one contract decodes every
default value: ``value/1`` is JSON text, where plain JSON is the value
itself (``null``, booleans, integers in the signed 64-bit range, finite
floats, strings, lists and objects with string keys none of which is
``"$"``) and anything else is a tagged object ``{"$": tag, ...}``; the binary
codecs start with ``\\x00rustflow:npy/1\\x00`` or ``\\x00rustflow:arrow/1\\x00``.

Reconstructing a dataclass or enum imports its module, as running the task
does, and nothing else: the class must be a dataclass (or ``Enum``) at its
recorded import path, the instance is created without calling ``__init__``
and receives exactly the recorded field values. No ``__reduce__``,
``__setstate__`` or other pickle protocol runs.

Declared codecs (``output_codec=`` or ``outputs={slot: codec}``):

- ``"json"``: standard JSON of dicts, lists, strings, numbers, booleans
  and ``None``; tuples come back as lists.
- ``"pickle"``: the pickle protocol, which runs arbitrary code on decode.
- ``{"id": "custom", "module": "pkg.codec", "version": N}``: a packaged
  codec module providing ``encode(value, file, version)`` and
  ``decode(file, version)``.

``pickle`` and custom codecs run only under an explicit trust policy
(``flow run --trust-codecs``); without it the run is refused with
``TRUST_POLICY_FORBIDS_CODEC`` before anything is written.
"""

import base64
import dataclasses
import datetime
import decimal
import enum
import importlib
import io
import json
import math
import pickle
import re
import sys
import uuid

DEFAULT_MAX_BYTES = 16 * 1024 * 1024
MAX_BYTES = 64 * 1024 * 1024
DEFAULT = {"id": "default", "version": 1}
TRUSTED_IDS = frozenset({"pickle", "custom"})
NPY_MAGIC = b"\x00rustflow:npy/1\x00"
ARROW_MAGIC = b"\x00rustflow:arrow/1\x00"
# Nesting bound of value/1, far inside the interpreter's recursion limit.
MAX_DEPTH = 256

_CODEC_ERROR = "invalid output_codec descriptor"
_MODULE = re.compile(r"[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)*")
_QUALNAME = re.compile(r"[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)*")
_I64 = (-(2**63), 2**63 - 1)


class UntrustedCodec(ValueError):
    """A pickle or custom codec without the trust policy."""


def descriptor(value, *, normalized=False):
    """Normalize an author declaration, or require the exact normalized shape.

    ``"json"`` and ``"pickle"`` stand for ``{"id": ...}``. The normalized
    descriptor states every field: ``id``, ``version`` and ``max_bytes``,
    and ``module`` for a custom codec. The default registry is
    ``{"id": "default", "version": 1}`` and is never declared.
    """
    if normalized and value == DEFAULT:
        return dict(DEFAULT)
    if not normalized and type(value) is str and value in ("json", "pickle"):
        value = {"id": value}
    if type(value) is not dict or not value.keys() <= {"id", "version", "max_bytes", "module"}:
        raise ValueError(_CODEC_ERROR)
    codec_id = value.get("id")
    version = value.get("version", 1)
    max_bytes = value.get("max_bytes", DEFAULT_MAX_BYTES)
    if (
        type(codec_id) is not str or codec_id not in ("json", "pickle", "custom")
        or type(version) is not int or not 1 <= version < 2**32
        or type(max_bytes) is not int or not 1 <= max_bytes <= MAX_BYTES
    ):
        raise ValueError(_CODEC_ERROR)
    result = {"id": codec_id, "version": version, "max_bytes": max_bytes}
    if codec_id == "custom":
        module = value.get("module")
        if type(module) is not str or len(module) > 128 or not _MODULE.fullmatch(module):
            raise ValueError(_CODEC_ERROR)
        result["module"] = module
    elif version != 1 or "module" in value:
        raise ValueError(_CODEC_ERROR)
    if normalized and value.keys() != result.keys():
        raise ValueError(_CODEC_ERROR)
    return result


def descriptor_text(codec):
    """The canonical text of a normalized descriptor; its digest is the contract."""
    return json.dumps(codec, sort_keys=True, separators=(",", ":"))


def _limit(codec):
    return codec.get("max_bytes", MAX_BYTES)


def _require_trust(codec, trusted):
    if codec["id"] in TRUSTED_IDS and not trusted:
        raise UntrustedCodec(
            f"TRUST_POLICY_FORBIDS_CODEC: the {codec['id']} codec needs the trust policy"
        )


def encode(value, codec, *, trusted=False):
    """The bytes of ``value`` under ``codec``; ``ValueError`` if it has none."""
    _require_trust(codec, trusted)
    kind = codec["id"]
    if kind == "default":
        data = encode_default(value)
    elif kind == "json":
        data = json.dumps(value, allow_nan=False, separators=(",", ":")).encode()
    elif kind == "pickle":
        data = pickle.dumps(value, protocol=5)
    else:
        sink = io.BytesIO()
        importlib.import_module(codec["module"]).encode(value, sink, codec["version"])
        data = sink.getvalue()
    if type(data) is not bytes or len(data) > _limit(codec):
        raise ValueError("the encoded value exceeds the codec's max_bytes")
    return data


def decode(data, codec, *, trusted=False):
    """The value ``encode`` encoded as ``data`` under ``codec``."""
    _require_trust(codec, trusted)
    if len(data) > _limit(codec):
        raise ValueError("the stored value exceeds the codec's max_bytes")
    kind = codec["id"]
    if kind == "default":
        return decode_default(data)
    if kind == "json":
        return json.loads(data.decode("utf-8"), parse_constant=_no_constant)
    if kind == "pickle":
        return pickle.loads(data)
    return importlib.import_module(codec["module"]).decode(io.BytesIO(data), codec["version"])


def _no_constant(name):
    raise ValueError(f"JSON constant {name} is not a value")


# ---------------------------------------------------------------- default


def encode_default(value):
    module = type(value).__module__
    if module == "numpy" and type(value).__name__ == "ndarray":
        return _encode_npy(value)
    if module.partition(".")[0] in ("pyarrow", "pandas", "polars"):
        arrow = _encode_arrow(value)
        if arrow is not None:
            return arrow
    return json.dumps(
        _tree(value, 0), ensure_ascii=False, allow_nan=False, separators=(",", ":"),
    ).encode("utf-8", "surrogatepass")


def decode_default(data):
    if data.startswith(NPY_MAGIC):
        return _decode_npy(data[len(NPY_MAGIC):])
    if data.startswith(ARROW_MAGIC):
        return _decode_arrow(data[len(ARROW_MAGIC):])
    return _value(
        json.loads(data.decode("utf-8", "surrogatepass"), parse_constant=_no_constant), 0
    )


def plain_json(data):
    """Whether default-registry bytes are plain JSON (shown as ``value``)."""
    return not data.startswith(b"\x00") and b'"$"' not in data


def _unsupported(value):
    return ValueError(
        f"no codec for a value of type {type(value).__module__}.{type(value).__qualname__}; "
        "return a supported value, or declare output_codec"
    )


def _float(number):
    if math.isfinite(number):
        return number
    return {"$": "float", "v": number.hex()}


def _tzinfo(tz):
    if tz is None:
        return None
    if type(tz) is datetime.timezone:
        offset = tz.utcoffset(None)
        name = tz.tzname(None)
        default = datetime.timezone(offset).tzname(None)
        out = {"offset": [offset.days, offset.seconds, offset.microseconds]}
        if name != default:
            out["name"] = name
        return out
    key = getattr(tz, "key", None)
    if type(tz).__module__ == "zoneinfo" and type(key) is str:
        return {"zone": key}
    raise ValueError(f"no codec for the time zone {type(tz).__qualname__}")


def _zone(tz):
    if tz is None:
        return None
    if type(tz) is not dict:
        raise ValueError("invalid time zone")
    if tz.keys() == {"zone"}:
        import zoneinfo

        return zoneinfo.ZoneInfo(tz["zone"])
    if tz.keys() <= {"offset", "name"} and "offset" in tz:
        offset = datetime.timedelta(*tz["offset"])
        return datetime.timezone(offset, tz["name"]) if "name" in tz else datetime.timezone(offset)
    raise ValueError("invalid time zone")


def _class_path(cls):
    qualname = cls.__qualname__
    if "<" in qualname or not _QUALNAME.fullmatch(qualname) or not _MODULE.fullmatch(cls.__module__):
        raise ValueError(f"{qualname} is not importable by its module and name")
    if cls.__module__ == "__main__":
        raise ValueError(f"{qualname} is defined in __main__, which a reader cannot import")
    try:
        found = _resolve(cls.__module__, qualname)
    except (ImportError, AttributeError):
        found = None
    if found is not cls:
        raise ValueError(f"{cls.__module__}:{qualname} does not name this class")
    return f"{cls.__module__}:{qualname}"


def _resolve(module, qualname):
    found = importlib.import_module(module)
    for part in qualname.split("."):
        found = getattr(found, part)
    return found


def _class(path, check):
    module, _, qualname = path.partition(":")
    if not _MODULE.fullmatch(module) or not _QUALNAME.fullmatch(qualname):
        raise ValueError("invalid class path")
    cls = _resolve(module, qualname)
    if not isinstance(cls, type) or not check(cls):
        raise ValueError(f"{path} is not the class kind that was recorded")
    return cls


def _is_dataclass_type(cls):
    return dataclasses.is_dataclass(cls) and isinstance(cls, type)


def _tree(value, depth):
    if depth > MAX_DEPTH:
        raise ValueError("the value nests too deeply")
    depth += 1
    kind = type(value)
    if value is None or kind is bool or kind is str:
        return value
    if kind is int:
        return value if _I64[0] <= value <= _I64[1] else {"$": "int", "v": str(value)}
    if kind is float:
        return _float(value)
    if kind is list:
        return [_tree(item, depth) for item in value]
    if kind is dict:
        if all(type(key) is str for key in value) and "$" not in value:
            return {key: _tree(item, depth) for key, item in value.items()}
        return {"$": "dict", "v": [[_tree(k, depth), _tree(v, depth)] for k, v in value.items()]}
    if kind is tuple:
        return {"$": "tuple", "v": [_tree(item, depth) for item in value]}
    if kind is set or kind is frozenset:
        members = [_tree(item, depth) for item in value]
        # A set has no order: its encoding sorts the members' encodings.
        members.sort(key=lambda item: json.dumps(item, sort_keys=True, ensure_ascii=False))
        return {"$": "set" if kind is set else "frozenset", "v": members}
    if kind is bytes:
        return {"$": "bytes", "v": base64.b64encode(value).decode("ascii")}
    if kind is complex:
        return {"$": "complex", "v": [value.real.hex(), value.imag.hex()]}
    if kind is decimal.Decimal:
        return {"$": "decimal", "v": str(value)}
    if kind is uuid.UUID:
        return {"$": "uuid", "v": str(value)}
    if kind is datetime.datetime:
        out = {"$": "datetime", "v": value.replace(tzinfo=None).isoformat(timespec="microseconds"),
               "tz": _tzinfo(value.tzinfo)}
        if value.fold:
            out["fold"] = 1
        return out
    if kind is datetime.date:
        return {"$": "date", "v": value.isoformat()}
    if kind is datetime.time:
        out = {"$": "time", "v": value.replace(tzinfo=None).isoformat(timespec="microseconds"),
               "tz": _tzinfo(value.tzinfo)}
        if value.fold:
            out["fold"] = 1
        return out
    if kind is datetime.timedelta:
        return {"$": "timedelta", "v": [value.days, value.seconds, value.microseconds]}
    if isinstance(value, enum.Enum):
        return {"$": "enum", "cls": _class_path(kind), "v": _tree(value.value, depth)}
    if _is_dataclass_type(kind):
        names = [field.name for field in dataclasses.fields(value)]
        extra = set(getattr(value, "__dict__", {})) - set(names)
        if extra:
            raise ValueError(
                f"{kind.__qualname__} has attributes outside its fields: {sorted(extra)}"
            )
        return {
            "$": "dataclass", "cls": _class_path(kind),
            "fields": {name: _tree(getattr(value, name), depth) for name in names},
        }
    raise _unsupported(value)


def _value(node, depth):
    if depth > MAX_DEPTH:
        raise ValueError("the value nests too deeply")
    depth += 1
    if type(node) is list:
        return [_value(item, depth) for item in node]
    if type(node) is not dict:
        return node
    if "$" not in node:
        return {key: _value(item, depth) for key, item in node.items()}
    tag = node["$"]
    if tag == "int":
        return int(node["v"])
    if tag == "float":
        return float.fromhex(node["v"])
    if tag == "dict":
        return {_value(k, depth): _value(v, depth) for k, v in node["v"]}
    if tag == "tuple":
        return tuple(_value(item, depth) for item in node["v"])
    if tag == "set":
        return {_value(item, depth) for item in node["v"]}
    if tag == "frozenset":
        return frozenset(_value(item, depth) for item in node["v"])
    if tag == "bytes":
        return base64.b64decode(node["v"], validate=True)
    if tag == "complex":
        real, imag = node["v"]
        return complex(float.fromhex(real), float.fromhex(imag))
    if tag == "decimal":
        return decimal.Decimal(node["v"])
    if tag == "uuid":
        return uuid.UUID(node["v"])
    if tag == "datetime":
        value = datetime.datetime.fromisoformat(node["v"])
        return value.replace(tzinfo=_zone(node["tz"]), fold=node.get("fold", 0))
    if tag == "date":
        return datetime.date.fromisoformat(node["v"])
    if tag == "time":
        value = datetime.time.fromisoformat(node["v"])
        return value.replace(tzinfo=_zone(node["tz"]), fold=node.get("fold", 0))
    if tag == "timedelta":
        return datetime.timedelta(*node["v"])
    if tag == "enum":
        cls = _class(node["cls"], lambda cls: issubclass(cls, enum.Enum))
        member = cls(_value(node["v"], depth))
        if type(member) is not cls:
            raise ValueError("the enum value does not name a member of its class")
        return member
    if tag == "dataclass":
        cls = _class(node["cls"], _is_dataclass_type)
        fields = node["fields"]
        if type(fields) is not dict or list(fields) != [f.name for f in dataclasses.fields(cls)]:
            raise ValueError(f"{node['cls']} no longer has the recorded fields")
        instance = object.__new__(cls)
        for name, item in fields.items():
            # Frozen and slotted dataclasses alike; no __init__ runs.
            object.__setattr__(instance, name, _value(item, depth))
        return instance
    raise ValueError(f"unknown value tag {tag!r}")


def _encode_npy(array):
    import numpy as np

    if array.dtype.hasobject:
        raise ValueError("a NumPy array of Python objects has no default codec; declare pickle")
    sink = io.BytesIO()
    np.lib.format.write_array(sink, array, allow_pickle=False)
    return NPY_MAGIC + sink.getvalue()


def _decode_npy(data):
    import numpy as np

    return np.lib.format.read_array(io.BytesIO(data), allow_pickle=False)


# The first byte after the Arrow magic names the Python type to rebuild.
_ARROW_TABLE, _ARROW_BATCH, _ARROW_PANDAS_FRAME, _ARROW_PANDAS_SERIES, _ARROW_POLARS = b"tbdsp"


def _encode_arrow(value):
    name = f"{type(value).__module__.partition('.')[0]}.{type(value).__name__}"
    if name == "polars.DataFrame":
        sink = io.BytesIO()
        value.write_ipc_stream(sink)
        return ARROW_MAGIC + bytes([_ARROW_POLARS]) + sink.getvalue()
    if name not in ("pyarrow.Table", "pyarrow.RecordBatch", "pandas.DataFrame", "pandas.Series"):
        return None
    try:
        import pyarrow as pa
    except ImportError:
        raise ValueError(f"{name} values need pyarrow installed for the Arrow codec") from None
    if name == "pandas.DataFrame":
        kind, table = _ARROW_PANDAS_FRAME, pa.Table.from_pandas(value, preserve_index=True)
    elif name == "pandas.Series":
        frame = value.to_frame(name="__series__" if value.name is None else value.name)
        kind, table = _ARROW_PANDAS_SERIES, pa.Table.from_pandas(frame, preserve_index=True)
    elif name == "pyarrow.RecordBatch":
        kind, table = _ARROW_BATCH, pa.Table.from_batches([value])
    else:
        kind, table = _ARROW_TABLE, value
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return ARROW_MAGIC + bytes([kind]) + sink.getvalue().to_pybytes()


def _decode_arrow(data):
    kind, payload = data[0], data[1:]
    if kind == _ARROW_POLARS:
        import polars as pl

        return pl.read_ipc_stream(io.BytesIO(payload))
    import pyarrow as pa

    table = pa.ipc.open_stream(payload).read_all()
    if kind == _ARROW_TABLE:
        return table
    if kind == _ARROW_BATCH:
        return table.combine_chunks().to_batches()[0]
    frame = table.to_pandas()
    if kind == _ARROW_PANDAS_FRAME:
        return frame
    if kind == _ARROW_PANDAS_SERIES:
        series = frame.iloc[:, 0]
        return series.rename(None) if series.name == "__series__" else series
    raise ValueError("unknown Arrow value kind")


def _main():  # pragma: no cover - a debugging aid: decode a file to repr
    with open(sys.argv[1], "rb") as source:
        print(repr(decode_default(source.read())))


if __name__ == "__main__":  # pragma: no cover
    _main()
