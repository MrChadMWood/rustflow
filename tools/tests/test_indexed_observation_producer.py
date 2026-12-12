"""Ordinary producer semantics; these do not qualify native receipts."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import observations
from flow_sdk.observations import _canonical, publish_indexed_segment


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
            owner = root / ".head.json.owner"
            inode = owner.stat().st_ino
            before = {p.name: p.read_bytes() for p in root.iterdir() if p != owner}
            with self.assertRaisesRegex(ValueError, "GENERATION_CLOSED"):
                publish_indexed_segment(root, reg, [(b"{}", None, 3)], locator="late.bin", previous_head=second)
            self.assertEqual(before, {p.name: p.read_bytes() for p in root.iterdir() if p != owner})
            self.assertEqual(owner.stat().st_ino, inode)

    def test_stale_head_refuses_before_segment_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration()
            publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="one.bin")
            with self.assertRaisesRegex(ValueError, "HEAD_CONFLICT"):
                publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="two.bin")
            self.assertFalse((root / "two.bin").exists())

    def test_legacy_and_unsafe_owner_entries_are_never_adopted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration()
            marker = root / ".head.json.owner"
            marker.touch(mode=0o600)

            def refuse(error):
                before = marker.lstat()
                with self.assertRaisesRegex(ValueError, error):
                    publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="one.bin")
                self.assertEqual(marker.lstat().st_ino, before.st_ino)
                self.assertFalse((root / "head.json").exists())
                self.assertFalse((root / "one.bin").exists())

            refuse("OBSERVATION_LEGACY_OWNER_MARKER")
            marker.unlink()
            marker.symlink_to(root, target_is_directory=True)
            refuse("UNSAFE_OBSERVATION_OWNER_LOCK")
            marker.unlink()
            marker.mkdir(mode=0o700)
            (marker / "foreign").touch()
            refuse("UNSAFE_OBSERVATION_OWNER_LOCK")
            (marker / "foreign").unlink()
            marker.chmod(0o755)
            refuse("UNSAFE_OBSERVATION_OWNER_LOCK")

    def test_marker_is_rechecked_before_head_replacement(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration()
            retained = publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="one.bin")
            real_publish = observations._publish
            foreign = root / ".head.json.owner" / "foreign"

            def cross_owner(fd, name, raw):
                real_publish(fd, name, raw)
                if name.startswith(".rf-head-"):
                    foreign.write_bytes(b"occupied")

            with patch.object(observations, "_publish", cross_owner):
                with self.assertRaisesRegex(ValueError, "UNSAFE_OBSERVATION_OWNER_LOCK"):
                    publish_indexed_segment(root, reg, [(b"{}", None, None)],
                                            locator="two.bin", previous_head=retained)
            self.assertEqual((root / reg["head_locator"]).read_text(), _canonical(retained))
            self.assertEqual(foreign.read_bytes(), b"occupied")

    def test_recovery_refuses_corrupt_or_crossed_predecessor_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reg = self.registration()
            head = publish_indexed_segment(root, reg, [(b"{}", None, None)], locator="one.bin")
            original = root / (head["manifest_digest"][7:] + ".manifest.json")
            raw = original.read_bytes()
            original.write_bytes(raw + b" ")
            with self.assertRaisesRegex(ValueError, "OBSERVATION_SOURCE_CORRUPT"):
                publish_indexed_segment(root, reg, [(b"{}", None, None)],
                                        locator="two.bin", previous_head=head)
            original.write_bytes(raw)

            crossed = _canonical(dict(json.loads(raw), generation_id="crossed")).encode()
            crossed_digest = hashlib.sha256(crossed).hexdigest()
            (root / (crossed_digest + ".manifest.json")).write_bytes(crossed)
            forged = dict(head, manifest_digest="sha256:" + crossed_digest)
            head_path = root / reg["head_locator"]
            head_path.write_text(_canonical(forged))
            with self.assertRaisesRegex(ValueError, "OBSERVATION_SOURCE_CORRUPT"):
                publish_indexed_segment(root, reg, [(b"{}", None, None)],
                                        locator="two.bin", previous_head=forged)
            self.assertEqual(json.loads(head_path.read_bytes()), forged)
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
