"""LF-T001 process-boundary tests; never product qualification."""
from __future__ import annotations

import csv
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


class NativeBaselineGate(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        result = subprocess.run(
            ['cargo', 'build', '--locked', '--offline', '-p', 'xtask'], cwd=ROOT,
            env=dict(os.environ, CARGO_HOME=str(ROOT / '.cargo-home')),
            capture_output=True, text=True, check=False,
        )
        if result.returncode:
            raise AssertionError('LF-T001 native gate must build: ' + result.stderr)
        cls.binary = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target') / 'debug/xtask'

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='rustflow-baseline-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        shutil.copytree(ROOT / 'docs/baseline', self.root / 'docs/baseline')
        for name in ('PROJECT_SOURCE.json', 'todo.md'):
            shutil.copy2(ROOT / name, self.root / name)

    def gate(self):
        return subprocess.run(
            [str(self.binary), 'baseline', '--root', str(self.root)],
            cwd=self.root, capture_output=True, text=True, check=False,
        )

    def test_clean_baseline_passes_without_source_writes(self):
        before = {p.relative_to(self.root): p.read_bytes()
                  for p in self.root.rglob('*') if p.is_file()}
        result = self.gate()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['status'], 'PASS')
        self.assertEqual(report['product_qualification'], 'NOT_RUN')
        after = {p.relative_to(self.root): p.read_bytes()
                 for p in self.root.rglob('*') if p.is_file()}
        self.assertEqual(before, after)

    def test_corrupt_authority_is_rejected(self):
        authority = self.root / 'docs/baseline/authority/trs/TRS_FINAL.md'
        authority.write_bytes(authority.read_bytes() + b'\ncorrupt-authority\n')
        result = self.gate()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('MANIFEST_HASH: authority/trs/TRS_FINAL.md', result.stdout)

    def test_duplicate_requirement_is_rejected(self):
        registry = self.root / 'docs/baseline/authority/trs/requirements_FINAL.csv'
        with registry.open(newline='', encoding='utf-8') as stream:
            rows = list(csv.reader(stream))
        with registry.open('a', newline='', encoding='utf-8') as stream:
            csv.writer(stream).writerow(rows[1])
        result = self.gate()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('MANIFEST_HASH: authority/trs/requirements_FINAL.csv', result.stdout)
        # Independently exercise the semantic oracle, not only the changed seal.
        semantic = subprocess.run(
            ['python3', '-B', str(ROOT / 'docs/baseline/validation/validate_package.py'),
             '--root', str(self.root / 'docs/baseline')],
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(semantic.returncode, 1, semantic.stderr)
        self.assertIn('SOURCE_DUPLICATE', {e['code'] for e in json.loads(semantic.stdout)['failures']})

    def test_unknown_command_fails(self):
        result = subprocess.run([str(self.binary), 'qualify'], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('unsupported xtask command', result.stderr)
