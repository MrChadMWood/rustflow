"""Source-only tests of the isolated configuration lowerer."""

import ast
import tempfile
import unittest
from dataclasses import FrozenInstanceError
from pathlib import Path

from _ordinary_typed_config import ConfigError, lower, parse_snapshot


class OrdinaryTypedConfig(unittest.TestCase):
    def test_identity_is_canonical_value_sensitive_and_immutable(self):
        source = 'CONFIG = {"enabled": False, "count": -1, "label": "Café"}'
        snapshot = parse_snapshot(source)
        equivalent = parse_snapshot(
            '# reordered\nCONFIG = {"label": "Caf\\u00e9", "count": -0x1, "enabled": False}'
        )
        self.assertEqual(equivalent.identity, snapshot.identity)
        self.assertEqual(lower(equivalent, "# tasks"), lower(snapshot, "# tasks"))
        for original, changed in (("False", "True"), ("-1", "-2"), ("é", "e\u0301")):
            with self.subTest(field=original):
                other = parse_snapshot(source.replace(original, changed))
                self.assertNotEqual(other.identity, snapshot.identity)
                self.assertNotEqual(lower(other, "# tasks"), lower(snapshot, "# tasks"))
        with self.assertRaises(FrozenInstanceError):
            snapshot.count = 2
        snapshot.values()["count"] = 99
        self.assertEqual(snapshot.count, -1)

    def test_value_escapes_lower_as_data_not_code(self):
        label = '\'"\\\nCafé\u0301\n"; not_python()'
        snapshot = parse_snapshot(
            f'CONFIG = {{"enabled": False, "count": {-2**63}, "label": {label!r}}}'
        )
        [producer] = ast.parse(lower(snapshot, "# tasks")).body
        [returned] = producer.body
        values = ast.literal_eval(returned.value)
        self.assertIs(type(values["enabled"]), bool)
        self.assertIs(type(values["count"]), int)
        self.assertIs(type(values["label"]), str)
        self.assertEqual(values, {"enabled": False, "count": -2**63, "label": label})

    def test_refuses_untyped_incomplete_or_executable_config(self):
        for record, message in (
            ('"enabled": 0, "count": 1, "label": ""', "CONFIG.enabled requires bool"),
            ('"enabled": True, "count": False, "label": ""', "CONFIG.count requires int"),
            ('"enabled": True, "count": "1", "label": ""', "CONFIG.count requires int"),
            ('"enabled": True, "count": 1.0, "label": ""', "CONFIG.count requires int"),
            ('"enabled": True, "count": 1, "label": None', "CONFIG.label requires str"),
            ('"enabled": True, "count": 1', "missing CONFIG fields: label"),
            ('"enabled": True, "enabled": False', "duplicate CONFIG.enabled"),
            ('"secret": "not-for-diagnostics"', "unknown or nonliteral CONFIG field"),
            ('"label": {"env": "not-for-diagnostics"}', "CONFIG.label requires a literal"),
            ('"label": read_env("not-for-diagnostics")', "CONFIG.label requires a literal"),
            ('**{"label": "not-for-diagnostics"}', "unknown or nonliteral CONFIG field"),
        ):
            with self.subTest(message=message):
                with self.assertRaises(ConfigError) as refusal:
                    parse_snapshot(f"CONFIG = {{{record}}}")
                self.assertEqual(str(refusal.exception), f"line 1: {message}")
        for source in (
            'import os\nCONFIG = {}',
            'CONFIG = {}; open("effect", "w")',
            'ＣＯＮＦＩＧ = {}',
            'CONFIG = "not-for-diagnostics',
        ):
            with self.assertRaises(ConfigError) as refusal:
                parse_snapshot(source)
            self.assertNotIn("not-for-diagnostics", str(refusal.exception))

    def test_integer_and_utf8_bounds(self):
        def config(count, label):
            return f'CONFIG = {{"enabled": True, "count": {count}, "label": {label}}}'

        self.assertEqual(parse_snapshot(config(2**63 - 1, repr("é" * 128))).count, 2**63 - 1)
        for count in (-2**63 - 1, 2**63):
            with self.assertRaisesRegex(ConfigError, "signed 64-bit"):
                parse_snapshot(config(count, '""'))
        with self.assertRaisesRegex(ConfigError, "strict UTF-8"):
            parse_snapshot(config(0, r'"\ud800"'))
        with self.assertRaisesRegex(ConfigError, "256 UTF-8 bytes"):
            parse_snapshot(config(0, repr("é" * 129)))
        with self.assertRaisesRegex(ConfigError, "up to 4096 bytes"):
            parse_snapshot("#" * 4097)

    def test_rejected_value_expression_has_no_effect(self):
        with tempfile.TemporaryDirectory() as directory:
            effect = Path(directory) / "entered"
            source = (
                'CONFIG = {"enabled": False, "count": 1,'
                f' "label": __import__("pathlib").Path({str(effect)!r}).touch()}}'
            )
            with self.assertRaisesRegex(ConfigError, "CONFIG.label requires a literal"):
                parse_snapshot(source)
            self.assertFalse(effect.exists())
