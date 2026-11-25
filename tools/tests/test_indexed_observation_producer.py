"""Ordinary producer semantics; these do not qualify native receipts."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from flow_sdk.observations import publish_indexed_segment


class IndexedProducer(unittest.TestCase):
    def registration(self, profile="INDEXED_BATCHES/1"):
        return dict(source=dict(profile=profile, source_id="s", privacy_policy_id="EXACT_NONSECRET_OBSERVATION_V1"),
                    wire="rf-local-indexed-observation-dev/1", head_policy="exclusive-owner-replace/1",
                    producer_id="p", generation_id="g", head_locator="head.json")

    def test_durable_order_chain_and_generation_closure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration()
            first = publish_indexed_segment(root, reg, [(b"{}", None, 2)], locator="one.bin")
            manifest = root / (first["manifest_digest"][7:] + ".manifest.json")
            self.assertEqual(first["manifest_digest"], "sha256:" + hashlib.sha256(manifest.read_bytes()).hexdigest())
            second = publish_indexed_segment(root, reg, [(b"{}", "same", 1)], locator="two.bin", previous_head=first, seal=True)
            final = json.loads((root / (second["manifest_digest"][7:] + ".manifest.json")).read_bytes())
            self.assertEqual(final["previous_manifest_digest"], first["manifest_digest"])
            self.assertEqual(final["publication_sequence"], "1")
            self.assertTrue(final["seal"])
            before = {p.name: p.read_bytes() for p in root.iterdir()}
            with self.assertRaisesRegex(ValueError, "GENERATION_CLOSED"):
                publish_indexed_segment(root, reg, [(b"{}", None, 3)], locator="late.bin", previous_head=second)
            self.assertEqual(before, {p.name: p.read_bytes() for p in root.iterdir()})

    def test_stale_head_refuses_before_segment_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration()
            publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="one.bin")
            with self.assertRaisesRegex(ValueError, "HEAD_CONFLICT"):
                publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="two.bin")
            self.assertFalse((root / "two.bin").exists())

    def test_sealed_attempt_is_final_manifest_not_completed_list(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration("SEALED_ATTEMPT/1")
            with self.assertRaisesRegex(ValueError, "INVALID_OBSERVATION_SEAL"):
                publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="one.bin")
            head = publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="one.bin", seal=True)
            final = json.loads((root / (head["manifest_digest"][7:] + ".manifest.json")).read_bytes())
            self.assertEqual(final["profile"], "SEALED_ATTEMPT/1")
            self.assertIsNone(final["previous_manifest_digest"])
            self.assertEqual(set(final), {"profile", "source_id", "producer_id", "generation_id", "publication_sequence", "previous_manifest_digest", "segments", "seal"})

    def test_frame_counts_and_pre_growth_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration()
            head = publish_indexed_segment(root, reg, [(b"{\"n\":1e999}", None, 0), (b"{}", "id", 1)], locator="one.bin")
            final = json.loads((root / (head["manifest_digest"][7:] + ".manifest.json")).read_bytes())
            self.assertEqual(final["segments"][0]["frame_count"], "2")
            raw = (root / "one.bin").read_bytes()
            at = 0
            for expected in [b"{\"n\":1e999}", b"{}"]:
                size = int.from_bytes(raw[at:at + 4], "big")
                envelope = json.loads(raw[at + 4:at + 4 + size])
                at += 4 + size
                count = int(envelope["event_byte_count"])
                self.assertEqual(raw[at:at + count], expected)
                at += count
            self.assertEqual(at, len(raw))
            with self.assertRaisesRegex(ValueError, "RESOURCE_LIMIT"):
                publish_indexed_segment(root, reg, [(b"x" * 1024, None, None)], locator="too-big.bin", previous_head=head)
            self.assertFalse((root / "too-big.bin").exists())


if __name__ == "__main__":
    unittest.main()
