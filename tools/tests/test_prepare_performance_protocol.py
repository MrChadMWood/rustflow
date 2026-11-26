"""Create-only proposal controls using the selected, current native xtask."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools'))
import prepare_performance_protocol as prepare  # noqa: E402


class PreparePerformanceProtocol(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target') / 'debug/xtask'
        if not cls.binary.is_file():
            raise AssertionError('Build the current xtask before running this suite')
        decision = json.loads((ROOT / 'docs/decisions/B01.json').read_bytes())
        cls.files = {Path(decision['direction_source']['path']), Path('benchmarks/protocols/analysis-v9.json')}
        manifests = [prepare.native(ROOT, cls.binary, 'performance', 'analysis-identity')]
        for command in prepare.FIXTURE_COMMANDS.values():
            manifest = prepare.native(ROOT, cls.binary, 'performance-fixture', command)
            manifests.append(manifest)
            if command == 'startup-identity':
                cls.startup_manifest = manifest
        for manifest in manifests:
            cls.files.update(Path(row['path']) for row in manifest['source_files'])
            if 'artifact_path' in manifest:
                cls.files.add(Path(manifest['artifact_path']))

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        for path in self.files:
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / path, self.root / path)
        self.decision_path = self.root / 'docs/decisions/B01.json'
        self.decision_path.parent.mkdir(parents=True, exist_ok=True)
        decision = json.loads((ROOT / 'docs/decisions/B01.json').read_bytes())
        self.previous_path = self.root / decision['protocol']['path']
        previous = json.loads((ROOT / decision['protocol']['path']).read_bytes())
        # Synthetic, independently pinned exclusion for a control, not a claim
        # about actual historical pilot bytes or approval.
        self.pilot = Path('explicit/pilot.raw')
        (self.root / self.pilot).parent.mkdir()
        raw = b'document control: no performance evidence'
        (self.root / self.pilot).write_bytes(raw)
        previous['excluded_pilots'] = [dict(path='not-present/old-pilot.raw',
            sha256=hashlib.sha256(raw).hexdigest(), size_bytes=len(raw))]
        previous_bytes = prepare.encode(previous)
        self.previous_path.write_bytes(previous_bytes)
        decision['protocol'] = prepare.reference(self.previous_path.relative_to(self.root), previous_bytes)
        self.decision_path.write_bytes(prepare.encode(decision))
        self.original = {p: p.read_bytes() for p in (self.decision_path, self.previous_path)}
        self.revision = int(self.previous_path.stem.removeprefix('performance-v')) + 1
        self.output = self.root / prepare.PROTOCOLS / f'performance-v{self.revision}.json'
        self.output_decision = self.output.with_suffix('.draft-decision.json')

    def run_prepare(self, pilots=None):
        return prepare.prepare(self.root, self.binary, self.revision,
                               prepare.PROTOCOLS / 'analysis-v9.json',
                               [self.pilot] if pilots is None else pilots)

    def assert_no_proposal(self):
        self.assertFalse(self.output.exists())
        self.assertFalse(self.output_decision.exists())
        self.assertEqual(self.original, {p: p.read_bytes() for p in self.original})

    def test_draft_binds_current_manifests_and_relocated_exclusion(self):
        result = self.run_prepare()
        decision = json.loads(self.output_decision.read_bytes())
        protocol = json.loads(self.output.read_bytes())
        self.assertEqual(result['status'], 'DRAFT_NOT_APPROVED')
        self.assertIsNone(decision['approval'])
        self.assertIsNone(protocol['target_profile'])
        self.assertIsNone(protocol['reference_machine'])
        self.assertEqual(protocol['excluded_pilots'][0]['path'], self.pilot.as_posix())
        self.assertEqual(self.original, {p: p.read_bytes() for p in self.original})
        report = prepare.native(self.root, self.binary, 'performance', 'check', '--decision',
                                str(self.output_decision), '--evidence-root', str(self.root), '--draft')
        self.assertTrue(report['joins_valid'])
        self.assertFalse(report['b01_closed'])
        with self.assertRaisesRegex(ValueError, 'immutable'):
            self.run_prepare()

    def test_missing_and_stale_exclusions_refuse_before_proposal(self):
        with self.assertRaisesRegex(ValueError, 'Missing excluded pilot bytes'):
            self.run_prepare([])
        with self.assertRaises(FileNotFoundError):
            self.run_prepare([Path('no-pilot.raw')])
        (self.root / self.pilot).write_bytes(b'wrong bytes')
        with self.assertRaisesRegex(ValueError, 'stale or duplicate pilot'):
            self.run_prepare()
        self.assert_no_proposal()

    def test_stale_fixture_artifact_and_compiled_source_refuse(self):
        path = self.root / self.startup_manifest['artifact_path']
        original = path.read_bytes()
        path.write_text('{}')
        with self.assertRaisesRegex(ValueError, 'startup fixture differs'):
            self.run_prepare()
        path.write_bytes(original)
        path = self.root / 'benchmarks/fixtures/distribution-reference-cases-v1.json'
        path.write_bytes(path.read_bytes() + b'\n')
        with self.assertRaisesRegex(ValueError, 'INVALID_PERFORMANCE_BINDING'):
            self.run_prepare()
        self.assert_no_proposal()
