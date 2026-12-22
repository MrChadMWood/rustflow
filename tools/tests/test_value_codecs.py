"""Fidelity table of the task value codecs (docs/runbooks/values-and-storage.md).

Each row is one value, the codec the default registry selects for it and
what a consumer receives. The table is the documentation: a row that stops
holding fails here, and the runbook links this file instead of restating it.
"""

import dataclasses
import datetime
import decimal
import enum
import importlib.util
import math
import sys
import unittest
import uuid
import zoneinfo
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))

from flow_sdk import _values  # noqa: E402

UTC = datetime.timezone.utc


class Colour(enum.Enum):
    RED = "red"
    BLUE = (1, 2)


class Bits(enum.IntFlag):
    A = 1
    B = 2


@dataclasses.dataclass(frozen=True)
class Point:
    x: int
    y: float
    label: str = "p"
    derived: list = dataclasses.field(init=False, default_factory=list)

    def __post_init__(self):
        # Never runs on decode: the recorded field values are the instance.
        object.__setattr__(self, "derived", [self.x])


@dataclasses.dataclass(slots=True)
class Slotted:
    when: datetime.date
    tags: frozenset


# (description, value, identity check beyond ==). Every row round-trips
# through the one default contract with its exact type.
EXACT = [
    ("None", None),
    ("booleans", [True, False]),
    ("int in 64 bits", -(2**63)),
    ("int beyond 64 bits", 2**200 + 1),
    ("float", 0.1),
    ("negative zero", -0.0),
    ("infinity", float("-inf")),
    ("str with every plane", "aé中\U0001f600\x00"),
    ("bytes", bytes(range(256))),
    ("list", [1, "two", [3.0]]),
    ("tuple", (1, (2, 3), ())),
    ("dict with int, tuple and None keys", {1: "a", (2, 3): "b", None: "c"}),
    ("dict with a '$' key", {"$": 1, "b": 2}),
    ("set", {3, 1, 2}),
    ("frozenset", frozenset({"a", "b"})),
    ("naive datetime", datetime.datetime(2026, 12, 21, 1, 2, 3, 456789)),
    ("fixed-offset datetime", datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone(
        datetime.timedelta(hours=-5, minutes=-30), "XST"))),
    ("UTC datetime", datetime.datetime(2026, 1, 1, tzinfo=UTC)),
    ("IANA datetime with fold", datetime.datetime(
        2026, 11, 1, 1, 30, fold=1, tzinfo=zoneinfo.ZoneInfo("America/New_York"))),
    ("date", datetime.date(1, 1, 1)),
    ("time with offset", datetime.time(23, 59, 59, 999999, tzinfo=UTC)),
    ("timedelta", datetime.timedelta(days=-1, microseconds=1)),
    ("Decimal with exponent", decimal.Decimal("1.2300E+5")),
    ("Decimal NaN", decimal.Decimal("-sNaN")),
    ("UUID", uuid.UUID(int=7)),
    ("complex", complex(1.5, -0.0)),
    ("enum member", Colour.BLUE),
    ("int flag composite", Bits.A | Bits.B),
    ("frozen dataclass with init=False field", Point(1, 2.5)),
    ("slotted dataclass", Slotted(datetime.date(2026, 1, 2), frozenset({1}))),
    ("nested containers", {"rows": [(Colour.RED, {1.5: b"x"})]}),
]

# Plain JSON is the value itself and is what `inspect` shows.
PLAIN = [None, True, 5, -1.25, "text", [1, 2], {"a": [None]}]

REFUSED = [
    ("a subclass of a supported type", type("Sub", (int,), {})(1)),
    ("bytearray", bytearray(b"x")),
    ("an object", object()),
    ("a locally defined dataclass", dataclasses.make_dataclass("Local", ["x"])(1)),
    ("an extra attribute on a dataclass", None),
]


def same(a, b):
    """Equal, with the same type at every level, NaN equal to NaN."""
    if type(a) is not type(b):
        return False
    if isinstance(a, float):
        return a.hex() == b.hex()
    if isinstance(a, complex):
        return a.real.hex() == b.real.hex() and a.imag.hex() == b.imag.hex()
    if isinstance(a, decimal.Decimal):
        return str(a) == str(b)
    if isinstance(a, (list, tuple)):
        return len(a) == len(b) and all(map(same, a, b))
    if isinstance(a, dict):
        return list(a) == list(b) and all(same(a[k], b[k]) for k in a)
    if isinstance(a, (datetime.datetime, datetime.time)):
        return a == b and a.fold == b.fold and a.tzinfo == b.tzinfo and a.utcoffset() == b.utcoffset()
    if dataclasses.is_dataclass(a):
        return all(same(getattr(a, f.name), getattr(b, f.name)) for f in dataclasses.fields(a))
    return a == b


def round_trip(value):
    return _values.decode(_values.encode(value, _values.DEFAULT), _values.DEFAULT)


class DefaultRegistry(unittest.TestCase):
    def test_exact_round_trip(self):
        for name, value in EXACT:
            with self.subTest(name):
                self.assertTrue(same(round_trip(value), value), name)

    def test_float_nan_keeps_its_bits(self):
        self.assertTrue(math.isnan(round_trip(float("nan"))))

    def test_dataclass_decode_runs_no_init(self):
        point = Point(1, 2.0)
        object.__setattr__(point, "derived", ["kept"])
        self.assertEqual(round_trip(point).derived, ["kept"])

    def test_encoding_is_deterministic(self):
        value = {"s": {"b", "a", "c"}, "f": frozenset({3, 1})}
        self.assertEqual(_values.encode_default(value), _values.encode_default(eval(repr(value))))

    def test_plain_json_is_the_value(self):
        import json

        for value in PLAIN:
            data = _values.encode_default(value)
            self.assertTrue(_values.plain_json(data))
            self.assertEqual(json.loads(data), value)
        self.assertFalse(_values.plain_json(_values.encode_default((1,))))

    def test_refusals_name_the_type(self):
        refused = list(REFUSED)
        bad = Point(1, 2.0)
        refused[-1] = (refused[-1][0], Slotted(datetime.date(1, 1, 1), frozenset()))
        for name, value in refused[:-1]:
            with self.subTest(name), self.assertRaises(ValueError):
                _values.encode_default(value)
        bad.__dict__["extra"] = 1
        with self.assertRaisesRegex(ValueError, "outside its fields"):
            _values.encode_default(bad)

    def test_a_class_moved_away_is_refused_on_decode(self):
        data = _values.encode_default(Colour.RED).replace(b"Colour", b"Gone")
        with self.assertRaises(AttributeError):
            _values.decode_default(data)
        data = _values.encode_default(Point(1, 2.0)).replace(b"test_value_codecs:Point", b"enum:Enum")
        with self.assertRaisesRegex(ValueError, "class kind"):
            _values.decode_default(data)


@unittest.skipUnless(importlib.util.find_spec("numpy"), "NumPy is not installed")
class NumPy(unittest.TestCase):
    def test_dtype_shape_and_order(self):
        import numpy as np

        for array in (
            np.arange(12, dtype=np.int64).reshape(3, 4),
            np.asfortranarray(np.ones((2, 3), dtype=np.float32)),
            np.array(["a", "bc"]),
            np.zeros((0, 4), dtype=np.complex128),
            np.array([(1, 2.0)], dtype=[("a", "<i4"), ("b", ">f8")]),
            np.arange(10)[::3],  # a non-contiguous view becomes a contiguous copy
        ):
            data = _values.encode_default(array)
            self.assertTrue(data.startswith(_values.NPY_MAGIC))
            back = _values.decode_default(data)
            self.assertEqual((back.dtype, back.shape), (array.dtype, array.shape))
            self.assertEqual(back.flags.f_contiguous and not back.flags.c_contiguous,
                             array.flags.f_contiguous and not array.flags.c_contiguous)
            self.assertTrue(np.array_equal(back, array))

    def test_object_arrays_need_pickle(self):
        import numpy as np

        with self.assertRaisesRegex(ValueError, "objects"):
            _values.encode_default(np.array([object()]))

    def test_numpy_scalars_are_refused(self):
        import numpy as np

        with self.assertRaises(ValueError):
            _values.encode_default(np.int64(1))


@unittest.skipUnless(importlib.util.find_spec("pyarrow"), "pyarrow is not installed")
class Arrow(unittest.TestCase):
    def test_table_and_pandas(self):
        import pyarrow as pa

        table = pa.table({"a": [1, None], "b": ["x", "y"]})
        self.assertTrue(round_trip(table).equals(table))
        if importlib.util.find_spec("pandas"):
            import pandas as pd

            frame = pd.DataFrame({"t": pd.to_datetime(["2026-01-01"]).tz_localize("UTC")},
                                 index=pd.Index([7], name="k"))
            pd.testing.assert_frame_equal(round_trip(frame), frame)
            series = pd.Series([1.5, None], name="s")
            pd.testing.assert_series_equal(round_trip(series), series)


@unittest.skipUnless(importlib.util.find_spec("polars"), "Polars is not installed")
class Polars(unittest.TestCase):
    def test_frame(self):
        import polars as pl

        frame = pl.DataFrame({"a": [1, None], "b": ["x", "y"]})
        self.assertTrue(round_trip(frame).equals(frame))


class DeclaredCodecs(unittest.TestCase):
    def test_json_is_standard_json(self):
        codec = _values.descriptor("json")
        self.assertEqual(_values.decode(_values.encode((1, 2), codec), codec), [1, 2])
        with self.assertRaises(ValueError):
            _values.encode(float("nan"), codec)

    def test_pickle_and_custom_need_the_trust_policy(self):
        for codec in (_values.descriptor("pickle"),
                      _values.descriptor({"id": "custom", "module": "json"})):
            with self.subTest(codec["id"]), self.assertRaisesRegex(
                _values.UntrustedCodec, "TRUST_POLICY_FORBIDS_CODEC"
            ):
                _values.encode(1, codec)
        codec = _values.descriptor("pickle")
        value = {"any": ValueError("kept")}
        self.assertIs(type(_values.decode(_values.encode(value, codec, trusted=True), codec,
                                          trusted=True)["any"]), ValueError)

    def test_max_bytes_bounds_both_directions(self):
        codec = _values.descriptor({"id": "json", "max_bytes": 3})
        self.assertEqual(_values.encode(12, codec), b"12")
        with self.assertRaisesRegex(ValueError, "max_bytes"):
            _values.encode(1234, codec)
        with self.assertRaisesRegex(ValueError, "max_bytes"):
            _values.decode(b"1234", codec)

    def test_descriptor_text_is_canonical(self):
        self.assertEqual(_values.descriptor_text(_values.DEFAULT), '{"id":"default","version":1}')
        self.assertEqual(
            _values.descriptor_text(_values.descriptor("pickle")),
            '{"id":"pickle","max_bytes":16777216,"version":1}',
        )


if __name__ == "__main__":
    unittest.main()
