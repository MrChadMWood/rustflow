import json
from pathlib import Path
import unittest

from flow_sdk import encode_keyed_rows
from flow_sdk.authoring import AuthoringError


class ExactKeyedRows(unittest.TestCase):
    def test_opposite_discovery_orders_match_native_fixture(self):
        fixture = (
            Path(__file__).resolve().parents[2]
            / "tests/fixtures/keyed_expansion/exact_rows.jsonl"
        ).read_bytes()
        rows = [("a", {"label": "one"}), ("b", {"label": "two"})]
        for order in (rows, reversed(rows)):
            self.assertEqual(
                encode_keyed_rows(order, input_names=["label"], max_bytes=len(fixture)),
                fixture,
            )

    def test_duplicate_identity_with_changed_or_equal_payload_fails_in_both_orders(self):
        # Both spellings name the same native NFC key; case is not folded.
        first = ("e\u0301", {"label": True})
        for later in (("é", {"label": 1}), ("é", {"label": True})):
            for order in ((first, later), (later, first)):
                with self.assertRaisesRegex(AuthoringError, "^DUPLICATE_EXPANSION_KEY$"):
                    encode_keyed_rows(order, input_names=["label"], max_bytes=4096)
        encoded = encode_keyed_rows(
            [first, ("É", {"label": 1})], input_names=["label"], max_bytes=4096
        )
        self.assertEqual(
            [json.loads(line)["key"] for line in encoded.splitlines()], ["É", "é"]
        )

    def test_batch_limits_and_exact_inputs(self):
        row = ("a", {"label": "one"})
        for bounds in ({"max_rows": 0}, {"max_rows": 1}, {"max_bytes": 1}):
            with self.assertRaisesRegex(AuthoringError, "^AUTHORING_RESOURCE_LIMIT$"):
                encode_keyed_rows(
                    iter([row, ("b", row[1])]),
                    input_names=["label"],
                    **({"max_bytes": 4096} | bounds),
                )
        with self.assertRaisesRegex(AuthoringError, "^INVALID_EXPANSION_INPUTS$"):
            encode_keyed_rows([row], input_names=["wrong"], max_bytes=4096)
        self.assertEqual(
            encode_keyed_rows([], input_names=["label"], max_bytes=1, max_rows=0), b""
        )
