"""Fail-closed dependency incorporation controls, independent of remote availability."""
import copy
import importlib.util
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[2]


class IncorporationGate(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location('dependency_gate', ROOT / 'tools/dependencies.py')
        self.gate = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.gate)
        self.record = {
            'name': 'synthetic-package', 'version': '1.0.0',
            'source_url': 'https://example.invalid/source', 'sha256': 'a' * 64,
            'license': 'MIT', 'license_decision': 'ALLOW_INTERNAL_BUILD',
            'advisory_status': 'REVIEWED_NO_KNOWN_FINDINGS',
            'advisory_source': 'synthetic-negative-control',
            'build_scripts_reviewed': True,
        }

    def test_complete_decision_is_eligible(self):
        self.assertEqual(self.gate.incorporation_errors([self.record]), [])

    def test_missing_source_license_or_advisory_blocks(self):
        for field in ('sha256', 'source_url', 'license_decision', 'advisory_status', 'advisory_source'):
            with self.subTest(field=field):
                bad = copy.deepcopy(self.record)
                del bad[field]
                self.assertTrue(self.gate.incorporation_errors([bad]))

    def test_unreviewed_build_script_blocks(self):
        self.record['build_scripts_reviewed'] = False
        self.assertTrue(self.gate.incorporation_errors([self.record]))

    def test_unknown_advisory_and_duplicate_package_block(self):
        self.record['advisory_status'] = 'UNKNOWN'
        self.assertTrue(self.gate.incorporation_errors([self.record]))
        self.assertTrue(self.gate.incorporation_errors([self.record, self.record]))

    def test_wrapper_version_never_substitutes_for_linked_identity(self):
        self.assertTrue(self.gate.linked_sqlite_errors({'wrapper_version': '0.40.2'}))
        self.assertTrue(self.gate.linked_sqlite_errors({
            'sqlite_version': '3.0.0', 'sqlite_source_id': 'unknown', 'sqlite_compile_options': [],
        }))
