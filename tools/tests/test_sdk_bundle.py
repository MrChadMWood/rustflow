"""SDK loader refusal precedes module execution; no ambient project imports."""
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import sys
import tempfile
import types
import unittest

ROOT = Path(__file__).resolve().parents[2]


def fingerprint(payload):
    raw = json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
    return 'fingerprint:sha256:' + hashlib.sha256(b'localflow\0' + struct.pack('>HH', 1, 11) + b'fingerprint' + struct.pack('>Q', len(raw)) + raw).hexdigest()


def manifest(sources):
    value = dict(schema_version=1, protocol_major=1,
        modules=[dict(path=path, sha256='sha256:' + hashlib.sha256(raw).hexdigest(), size_bytes=str(len(raw))) for path, raw in sources],
        entrypoints=dict(installed='flow_sdk', builder='flow_sdk.authoring', worker='flow_sdk.authoring'))
    value['bundle_id'] = fingerprint(value)
    return value


def reseal(value):
    value = copy.deepcopy(value)
    value.pop('bundle_id', None)
    value['bundle_id'] = fingerprint(value)
    return value


class SdkBundle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('sdk_bundle_loader_test', ROOT / 'python/flow_sdk/_bundle.py')
        cls.loader = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.loader)

    def setUp(self):
        if os.environ.get('RUSTFLOW_SDK_FIXTURE_ROOT'):
            self.root = Path(tempfile.mkdtemp(dir=os.environ['RUSTFLOW_SDK_FIXTURE_ROOT'], prefix='sdk-bundle-'))
        else:
            self.temp = tempfile.TemporaryDirectory()
            self.addCleanup(self.temp.cleanup)
            self.root = Path(self.temp.name)
        self.marker = self.root / 'loaded'
        self.sources = [('flow_sdk/__init__.py', b'from .authoring import answer\n'),
            ('flow_sdk/authoring.py', ('from pathlib import Path\nPath(' + repr(str(self.marker)) + ').write_text("loaded")\nanswer=42\n' + '#' * 20000).encode())]
        self.budget = dict(modules=8, module_bytes=32768, total_bytes=65536, manifest_bytes=4096, path_bytes=256)

    def verify(self, value=None, sources=None, budget=None):
        sources = self.sources if sources is None else sources
        return self.loader.verify(manifest(sources) if value is None else value, sources, budget or self.budget)

    def isolated(self, body, sources=None):
        sources = self.sources if sources is None else sources
        code = (ROOT / 'python/flow_sdk/_bundle.py').read_text()
        code += '\ntrusted_paths=tuple(sys.path)\nsources=' + repr(sources) + '\nvalue=' + repr(manifest(sources))
        code += '\nbudget=' + repr(self.budget) + '\n' + body
        result = subprocess.run([sys.executable,'-I','-S','-c',code],cwd=self.root,capture_output=True,text=True,timeout=5)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)

    def test_multi_module_over_old_ceiling_loads_only_after_complete_verification(self):
        self.isolated('''
bundle=verify(value,sources,budget,trusted_paths)
assert not os.path.exists('loaded')
with bundle.install('builder') as sdk:
    assert sdk.answer==42 and sys.modules['flow_sdk'].answer==42
assert 'flow_sdk' not in sys.modules and 'flow_sdk.authoring' not in sys.modules
''')
        self.assertEqual(self.marker.read_text(),'loaded')

    def test_shipped_observations_module_admission_and_changed_bytes_refusal(self):
        # The modules the native handle ships, in its order (sdk_bundle.rs SOURCES).
        shipped = (ROOT/'crates/flow-runtime/src/sdk_bundle.rs').read_text()
        shipped = shipped[shipped.index('const SOURCES'):]
        shipped = shipped[:shipped.index('];')]
        sources = [(name, (ROOT/'python'/name).read_bytes())
                   for name in re.findall(r'"(flow_sdk/\w+\.py)"', shipped)]
        self.assertIn('flow_sdk/observations.py', [name for name, _ in sources])
        budget = json.loads((ROOT/'contracts/sdk-bundle-budget.json').read_text())['limits']
        value = manifest(sources)
        self.verify(value, sources, budget)
        index = next(i for i, (name, _) in enumerate(sources) if name == 'flow_sdk/observations.py')
        for mode in ('changed', 'missing', 'order'):
            with self.subTest(mode=mode):
                changed = list(sources)
                if mode == 'changed': changed[index] = (changed[index][0], b'raise AssertionError("executed")\n')
                if mode == 'missing': changed.pop(index)
                if mode == 'order': changed[index], changed[index+1] = changed[index+1], changed[index]
                with self.assertRaises(ValueError):
                    self.verify(value, changed, budget)

    def test_wrong_version_identity_order_duplicate_length_and_content_refuse_before_code(self):
        original = manifest(self.sources)
        for mutation in ('version', 'protocol', 'identity', 'order', 'duplicate', 'length', 'missing', 'changed', 'oversized'):
            with self.subTest(mutation=mutation):
                value, sources = copy.deepcopy(original), list(self.sources)
                if mutation == 'version': value['schema_version'] = 2
                if mutation == 'protocol': value['protocol_major'] = True
                if mutation == 'identity': value['bundle_id'] = 'fingerprint:sha256:' + '0' * 64
                if mutation == 'order': value['modules'].reverse()
                if mutation == 'duplicate': value['modules'].append(copy.deepcopy(value['modules'][0]))
                if mutation == 'length': value['modules'][1]['size_bytes'] = '01'
                if mutation == 'missing': sources.pop()
                if mutation == 'changed': sources[1] = (sources[1][0], b'x' * len(sources[1][1]))
                if mutation == 'oversized': sources[1] = (sources[1][0], sources[1][1] + b'x')
                if mutation != 'identity': value = reseal(value)
                with self.assertRaises(ValueError): self.verify(value, sources)
                self.assertFalse(self.marker.exists())

    def test_resealed_non_utf8_and_syntax_failure_in_later_module_precede_any_execution(self):
        for raw in (b'\xff', b'if :\n'):
            sources = list(self.sources) + [('flow_sdk/z.py', raw)]
            with self.assertRaises((ValueError, SyntaxError)): self.verify(sources=sources)
            self.assertFalse(self.marker.exists())

    def test_package_budgets_are_independent_and_not_boolean(self):
        for field in self.budget:
            for maximum in (0, True, 1):
                budget = dict(self.budget, **{field: maximum})
                with self.subTest(field=field, maximum=maximum):
                    with self.assertRaises(ValueError): self.verify(budget=budget)
        self.assertFalse(self.marker.exists())

    def test_ambient_sdk_substitution_is_refused_and_preserved(self):
        self.isolated('''
import types
existing=types.ModuleType('flow_sdk')
sys.modules['flow_sdk']=existing
try:
    with verify(value,sources,budget,trusted_paths).install('builder'):raise AssertionError('ambient SDK admitted')
except ValueError:pass
assert sys.modules['flow_sdk'] is existing
assert not os.path.exists('loaded')
''')

    def test_undeclared_sdk_and_project_imports_are_not_satisfied_by_ambient_paths(self):
        (self.root / 'flow_sdk').mkdir()
        (self.root / 'flow_sdk/undeclared.py').write_text('raise AssertionError("ambient SDK")')
        (self.root / 'ambient.py').write_text('raise AssertionError("ambient project")')
        for code in (b'import flow_sdk.undeclared\n', b'import ambient\n'):
            sources = [('flow_sdk/__init__.py', b''), ('flow_sdk/authoring.py', code)]
            self.isolated('''
try:
    with verify(value,sources,budget,trusted_paths).install('builder'):raise AssertionError('ambient import admitted')
except ImportError:pass
assert 'flow_sdk' not in sys.modules
''',sources)

    def test_transitive_stdlib_project_shadow_is_refused_before_sdk_evaluation(self):
        marker = self.root / 'ambient-ran'
        (self.root / 'traceback.py').write_text('from pathlib import Path\nPath('+repr(str(marker))+').write_text("ran")\n')
        sources=[('flow_sdk/__init__.py',b''),('flow_sdk/authoring.py',b'import logging\n')]
        self.isolated('''
sys.path.insert(0,os.getcwd())
try:
    with verify(value,sources,budget,trusted_paths).install('builder'):raise AssertionError('ambient path admitted')
except ValueError:pass
assert not os.path.exists('ambient-ran')
assert 'flow_sdk' not in sys.modules
''',sources)

    def test_poisoned_stdlib_cache_and_custom_finder_refuse_before_evaluation(self):
        for mode in ('cache','finder'):
            self.isolated('''
import types
if '''+repr(mode)+'''=='cache':
    fake=types.ModuleType('traceback')
    fake.__spec__=importlib.util.spec_from_file_location('traceback',os.getcwd()+'/traceback.py')
    sys.modules['traceback']=fake
else:
    sys.meta_path.insert(0,object())
try:
    with verify(value,sources,budget,trusted_paths).install('builder'):raise AssertionError('ambient environment admitted')
except ValueError:pass
assert not os.path.exists('loaded')
''')

    def test_verification_alone_does_not_authorize_an_unselected_interpreter_environment(self):
        with self.assertRaises(ValueError):
            with self.verify().install('builder'): self.fail('unselected environment admitted')
        self.assertFalse(self.marker.exists())

    def test_container_eof_extra_bytes_and_reordered_payload_reject_before_execution(self):
        value = manifest(self.sources)
        encoded = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
        raw = b'RFSKD001' + struct.pack('>I', len(encoded)) + encoded + b''.join(data for _, data in self.sources)
        digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
        self.loader.decode(raw, digest, value['bundle_id'], self.budget)
        for changed in (raw[:-1], raw + b'x', raw[:12] + encoded + b''.join(data for _, data in reversed(self.sources))):
            expected = 'sha256:' + hashlib.sha256(changed).hexdigest()
            with self.assertRaises(ValueError): self.loader.decode(changed, expected, value['bundle_id'], self.budget)
            self.assertFalse(self.marker.exists())


if __name__ == '__main__':
    unittest.main()
