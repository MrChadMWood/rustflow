"""LF-T013 exact identity conformance; no projection erases provenance fields."""

import copy
import base64
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import random
import select
import shutil
import subprocess
import struct
import sys
import tempfile
import unittest

from flow_sdk import DAG, definition_from_manifest
from flow_sdk.prepare import prepare, prepare_yaml

import test_blueprints as blueprints
from historical_inputs import historical_executable, provisioned_path
from test_identity_cli import reference

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / 'profiles/candidates/prepared-python-linux-dx008.json'
TASKS = ROOT / 'tests/fixtures/minimal/identity_tasks.py'


class FrontendIdentity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = Path(os.environ['CARGO_TARGET_DIR'])
        cls.flow = cls.build / 'debug/flow'
        cls.adapter = cls.build / 'debug/examples/frontend_identity'
        # Prebuild explicitly, outside timed native calls. No hidden build or install.
        for binary in (cls.flow, cls.adapter):
            if not binary.is_file():
                raise AssertionError(f'Prebuild required: {binary}')

    def setUp(self):
        parent = Path(os.environ['FRONTEND_IDENTITY_FIXTURES'])
        parent.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix='id-', dir=parent))
        self.sequence = 0
        self.context = dict(
            module_name='identity_tasks', prepared_modules=['identity_tasks'],
            implementation_identity='source_snapshot:sha256:' + '1' * 64,
            environment_id='environment:sha256:' + '2' * 64,
            policy_id='policy:sha256:' + '3' * 64,
            resources=dict(workers='1', cpu_units='1', memory_bytes='1000',
                           staging_bytes='0', log_bytes='0', external={}))
        spec = importlib.util.spec_from_file_location('identity_tasks', TASKS)
        self.module = importlib.util.module_from_spec(spec)
        previous = sys.modules.get('identity_tasks')
        sys.modules['identity_tasks'] = self.module
        self.addCleanup(lambda: sys.modules.pop('identity_tasks', None) if previous is None
                        else sys.modules.__setitem__('identity_tasks', previous))
        spec.loader.exec_module(self.module)

    def invoke(self, argv, raw=None, passive=False, environment=None):
        result = subprocess.run([str(arg) for arg in argv], input=raw, text=True,
                                capture_output=True, timeout=40,
                                env=environment if environment is not None else
                                ({'PATH': '/nonexistent', 'HOME': str(self.root)} if passive else None))
        self.sequence += 1
        (self.root / f'command-{self.sequence:03}.json').write_text(json.dumps(dict(
            argv=[str(arg) for arg in argv], stdin=raw, exit_code=result.returncode,
            stdout=result.stdout, stderr=result.stderr), indent=2))
        return result

    def successful(self, argv, raw=None, passive=False):
        result = self.invoke(argv, raw, passive)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def normalize(self, proposal, context=None):
        envelope = self.successful([self.adapter, 'normalize', PROFILE], json.dumps(
            dict(definition=proposal, context=context or self.context)))
        self.assertEqual(envelope['schema_version'], 1)
        self.assertEqual(envelope['record_type'], 'definition')
        self.assertEqual(envelope['record_id'], reference.content_id('definition', envelope['payload']))
        # Actual typed native standalone reader, independent seal supplied by Python.
        record = self.root / f'definition-{self.sequence}.lf'
        record.write_bytes(b'lf/1\n' + reference.canonical(envelope))
        inspected = self.successful([self.flow, 'inspect', record, '--profile', PROFILE,
                                     '--candidate-profile'], passive=True)
        self.assertEqual(inspected, envelope)
        return envelope

    def yaml_manifest(self, text):
        source = self.root / f'workflow-{self.sequence}.yaml'
        source.write_text(text)
        result = self.successful([self.flow, 'validate-yaml', source, '--asset-workflow',
                                  '--profile', PROFILE, '--candidate-profile', '--json'], passive=True)
        self.assertIs(result['data']['execution_authorized'], False)
        return result['data']['manifest']

    def python_graph(self, reverse=False, value=1):
        with DAG('identity') as graph:
            if reverse:
                b = self.module.b_extra()
                a = self.module.a_seed(value=value)
            else:
                a = self.module.a_seed(value=value)
                b = self.module.b_extra()
            self.module.c_finish(a, b)
        return graph.definition(self.context)

    def yaml_graph(self, order):
        producers = {
            'a_seed': '    callable: identity_tasks.a_seed\n    inputs: {value: {literal: 1}}\n',
            'b_extra': '    callable: identity_tasks.b_extra\n',
            'c_finish': '    callable: identity_tasks.c_finish\n    inputs: {x: {task: a_seed, output: result}, "y": {task: b_extra, output: result}}\n',
        }
        return '# formatting is not a semantic field\nschema_version: 1\ndag_id: identity\nproducers:\n' + ''.join(
            f'  {name}:\n{producers[name]}' for name in order)

    def test_same_bound_context_declaration_order_and_yaml_have_full_identity_equality(self):
        expected = self.normalize(self.python_graph())
        self.assertEqual(self.normalize(self.python_graph(reverse=True)), expected)
        order = ['a_seed', 'b_extra', 'c_finish']
        random.Random(13017).shuffle(order)
        for names in (order, list(reversed(order))):
            proposal = definition_from_manifest(self.yaml_manifest(self.yaml_graph(names)), self.context)
            self.assertEqual(self.normalize(proposal), expected)
        (self.root / 'same-context-identity.json').write_text(json.dumps(expected, indent=2))
        def decode(value):
            tag = value['tag']
            if tag == 'null':
                return None
            if tag in ('bool', 'text'):
                return value['value']
            if tag == 'int':
                return int(value['decimal'])
            if tag == 'f64':
                return struct.unpack('>d', bytes.fromhex(value['bits']))[0]
            if tag == 'bytes':
                return base64.urlsafe_b64decode(value['base64url'] + '=' * (-len(value['base64url']) % 4))
            if tag == 'list':
                return [decode(item) for item in value['items']]
            return {key: decode(item) for key, item in value['entries'].items()}
        corpus = json.loads((ROOT / 'tests/fixtures/yaml/identity-conformance-v1.json').read_text())
        for vector in corpus['vectors']:
            with self.subTest(typed=vector['name']):
                proposal = self.python_graph(value=decode(vector['typed']))
                value = proposal['tasks'][0]['bindings']['value']['value']
                self.assertEqual(value, vector['typed'])
                self.assertEqual(reference.canonical(value), vector['canonical_utf8'].encode())
                self.assertEqual(reference.content_id('result', value), vector['record_id'])
                self.normalize(proposal)

    def test_nonequivalent_inputs_effects_code_environment_outputs_and_checks_change_full_id(self):
        baseline = self.normalize(self.python_graph())
        variants = {'input': self.python_graph(value=2)}
        for name in ('effect', 'code', 'environment', 'output', 'check'):
            value = copy.deepcopy(baseline['payload'])
            task = value['tasks'][0]
            if name == 'effect':
                task['effect_contract']['kind'] = 'PURE'
            elif name == 'code':
                task['implementation']['qualname'] = 'b_extra.__wrapped__'
            elif name == 'environment':
                for item in value['tasks']:
                    item['implementation']['environment_id'] = 'environment:sha256:' + '4' * 64
                    item['dependency_contract']['environment_id'] = 'environment:sha256:' + '4' * 64
            elif name == 'output':
                task['outputs'][0]['optional'] = True
            else:
                task['required_validator_ids'] = ['check:sha256:' + '5' * 64]
            variants[name] = value
        records = {}
        for name, payload in variants.items():
            with self.subTest(change=name):
                # A typed record may describe a held capability. Inspecting it does
                # not normalize/admit it or activate an optional-output/check path.
                envelope = dict(schema_version=1, record_type='definition', payload=payload,
                                record_id=reference.content_id('definition', payload))
                path = self.root / f'{name}.lf'
                path.write_bytes(b'lf/1\n' + reference.canonical(envelope))
                actual = self.successful([self.flow, 'inspect', path, '--profile', PROFILE,
                                          '--candidate-profile'], passive=True)
                self.assertEqual(actual, envelope)
                self.assertNotEqual(actual['record_id'], baseline['record_id'])
                records[name] = actual
        self.assertEqual(len({record['record_id'] for record in records.values()}), len(records))
        (self.root / 'nonequivalent-records.json').write_text(json.dumps(records, indent=2))

    def test_shipped_native_sdk_manifest_matches_independent_exact_package_identity(self):
        actual = self.successful([self.adapter, 'bundle', PROFILE])
        manifest = actual['manifest']
        self.assertEqual(manifest['schema_version'], 1)
        self.assertEqual(manifest['protocol_major'], 1)
        expected = dict(schema_version=1, protocol_major=1, modules=[], entrypoints=dict(
            installed='flow_sdk', builder='flow_sdk.authoring', worker='flow_sdk.authoring'))
        for path in sorted((ROOT / 'python/flow_sdk').glob('*.py')):
            raw = path.read_bytes()
            expected['modules'].append(dict(path='flow_sdk/' + path.name,
                sha256='sha256:' + hashlib.sha256(raw).hexdigest(), size_bytes=str(len(raw))))
        expected['bundle_id'] = reference.content_id('fingerprint', expected)
        self.assertEqual(manifest, expected)
        body = reference.canonical(expected)
        container = b'RFSKD001' + len(body).to_bytes(4, 'big') + body
        container += b''.join((ROOT / 'python' / module['path']).read_bytes() for module in expected['modules'])
        self.assertEqual(actual['description']['sha256'], 'sha256:' + hashlib.sha256(container).hexdigest())
        self.assertEqual(actual['description']['bundle_id'], expected['bundle_id'])
        (self.root / 'sdk-identity.json').write_text(json.dumps(actual, indent=2))

    def captured(self, name, yaml=None, entry=None, module=None, registry=None):
        root = self.root / name
        root.mkdir()
        source = root / 'project.rfpy'
        module_path = root / 'identity_tasks.py'
        module_path.write_bytes(TASKS.read_bytes() if module is None else module.encode())
        # Preparation deliberately refuses ambient modules with captured names.
        # The installed-SDK graph fixture above is local to this test process.
        previous = sys.modules.pop('identity_tasks', None)
        try:
            self.prepare_source(root, source, module_path, yaml, entry, registry)
        finally:
            if previous is not None:
                sys.modules['identity_tasks'] = previous
        # Native workers must resolve captured modules, not the preparation file.
        module_path.unlink()
        if getattr(self, 'ambient_shadow', False):
            module_path.write_text(
                'from pathlib import Path\n'
                f'Path({str(root / "ambient-executed")!r}).write_text("ambient import")\n'
                'from flow_sdk import task\n'
                '@task\ndef a_seed(value=1):\n    return 999\n')
        workspace = root / 'workspace'
        initialized = self.successful([self.adapter, 'init-layout' if getattr(self, 'callable_layout_binding', False) else 'init-semantic', PROFILE], json.dumps(dict(
            workspace=str(workspace), intent='command:r128:' + 'a' * 32)))
        command = dict(schema_version=1, command_id='command:r128:' + 'b' * 32,
                       workspace=initialized['data']['workspace_id'], operation='run_source',
                       expected_incarnation=initialized['data']['incarnation'], trust_grants=[],
                       profile_id=json.loads(PROFILE.read_text())['profile_id'],
                       arguments=dict(source=str(source), interpreter=sys.executable, cwd=str(root),
                                      trust_project=True, prepared_project=True))
        native = self.successful([self.adapter, 'run', PROFILE], json.dumps(dict(
            workspace=str(workspace), command=command)))
        executed = {'data': native['outcome']}
        (root / 'native-run.json').write_text(json.dumps(executed, indent=2))
        report = native['construction']
        definition = report['definition']
        self.assertEqual(definition['record_id'], reference.content_id('definition', definition['payload']))
        self.assertEqual(report['construction_status'], 'OPAQUE_NONCACHEABLE')
        self.assertTrue(all(task['dependency_contract']['mode'] == 'OPAQUE_NONCACHEABLE'
                            for task in definition['payload']['tasks']))
        (root / 'native-construction.json').write_text(json.dumps(report, indent=2))
        return report

    def prepare_source(self, root, source, module_path, yaml, entry, registry):
        if yaml is not None:
            path = root / 'workflow.yaml'
            path.write_text(yaml)
            prepare_yaml(path, [('identity_tasks', module_path)], [], source,
                          native_executable=self.flow, profile=PROFILE, candidate_profile=True,
                          blueprint_registry=registry,
                          semantic_code_binding=getattr(self, 'semantic_code_binding', True),
                          callable_layout_binding=getattr(self, 'callable_layout_binding', False))
        else:
            path = root / 'entry.py'
            path.write_text(entry)
            prepare(path, [('identity_tasks', module_path)], [], source, blueprint_registry=registry,
                    semantic_code_binding=getattr(self, 'semantic_code_binding', True),
                    callable_layout_binding=getattr(self, 'callable_layout_binding', False))

    def test_captured_reformat_counterexample_retains_full_ids(self):
        self.callable_layout_binding = True
        first = self.captured('yaml-original', yaml=self.yaml_graph(['a_seed', 'b_extra', 'c_finish']))
        second = self.captured('yaml-reordered', yaml=self.yaml_graph(['c_finish', 'b_extra', 'a_seed']))
        entry = "from flow_sdk import DAG\nfrom identity_tasks import a_seed, b_extra, c_finish\nwith DAG('identity') as graph:\n    a = a_seed(value=1)\n    b = b_extra()\n    c_finish(a, b)\n"
        python = self.captured('python-original', entry=entry)
        reordered = self.captured('python-reordered', entry=entry.replace(
            '    a = a_seed(value=1)\n    b = b_extra()', '    b = b_extra()\n    a = a_seed(value=1)'))
        layout = self.captured('python-layout', entry=entry,
                               module='\n# Callable source layout only\n' + TASKS.read_text())
        # This is a failing contract vector, not an expected-failure decorator:
        # retain both exact records before asserting the promised semantic equality.
        for name, left, right in (('yaml-order', first, second), ('python-order', python, reordered),
                                  ('python-yaml', python, first), ('callable-layout', python, layout)):
            with self.subTest(equivalence=name):
                if name != 'callable-layout':
                    self.assertEqual(left['definition'], right['definition'])
                    self.assertNotEqual(left['bindings']['source_id'], right['bindings']['source_id'])
                    self.assertNotEqual(left['source_map']['record_id'], right['source_map']['record_id'])
                    self.assertEqual(left['implementation_descriptor']['kind'],
                                     'PYTHON_PREPARED_MODULE_LAYOUT_V2')
                self.assertEqual(left['definition']['record_id'], right['definition']['record_id'],
                                 'VT-AUT-011 / VT-YAM-008 / D03.2 and D04.3: '
                                  f'full native records retained at {self.root}')

    def test_native_semantic_descriptor_forgeries_and_retained_source_changes(self):
        root = self.root / 'binding'
        root.mkdir()
        module = root / 'identity_tasks.py'
        module.write_bytes(TASKS.read_bytes())
        entry = root / 'entry.py'
        entry.write_text("from flow_sdk import DAG\nfrom identity_tasks import a_seed\nwith DAG('identity') as graph:\n    a_seed(value=1)\n")
        source = root / 'project.rfpy'
        previous = sys.modules.pop('identity_tasks', None)
        try:
            prepare(entry, [('identity_tasks', module)], [], source, semantic_code_binding=True)
        finally:
            if previous is not None:
                sys.modules['identity_tasks'] = previous
        request = dict(source=source.read_text(), interpreter_identity='fingerprint:sha256:' + '7' * 64)
        descriptor = self.successful([self.adapter, 'semantic-binding', PROFILE], json.dumps(request))['descriptor']
        self.assertEqual(descriptor['kind'], 'PYTHON_PREPARED_MODULE_CLOSURE_V1')
        callable = dict(module='identity_tasks', qualname='a_seed.__wrapped__')
        self.successful([self.adapter, 'semantic-binding', PROFILE], json.dumps(dict(request, descriptor=descriptor, callable=callable)))
        variants = []
        for value in (None, False, True, 0, 2, '1'):
            changed = copy.deepcopy(descriptor)
            changed['version'] = value
            variants.append(changed)
        for key in ('version', 'closure_digest', 'callables', 'interpreter_identity'):
            changed = copy.deepcopy(descriptor)
            del changed[key]
            variants.append(changed)
        changed = copy.deepcopy(descriptor)
        changed['closure_digest'] = 'sha256:' + '0' * 64
        variants.append(changed)
        changed = copy.deepcopy(descriptor)
        changed['callables'] = [dict(module='other', qualname='a_seed.__wrapped__')]
        variants.append(changed)
        for changed in variants:
            with self.subTest(descriptor=changed):
                result = self.invoke([self.adapter, 'semantic-binding', PROFILE], json.dumps(dict(request, descriptor=changed)))
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stderr.strip(), 'IMPLEMENTATION_BINDING_MISMATCH')
        for altered in (request['source'] + 'a_seed.__wrapped__.__defaults__ = (2,)\n',
                        request['source'].replace('# rustflow-semantic-module-identity/1', '# legacy')):
            result = self.invoke([self.adapter, 'semantic-binding', PROFILE], json.dumps(dict(request, source=altered, descriptor=descriptor)))
            self.assertEqual(result.stderr.strip(), 'IMPLEMENTATION_BINDING_MISMATCH')
        result = self.invoke([self.adapter, 'semantic-binding', PROFILE], json.dumps(dict(request, descriptor=descriptor, callable=dict(module='identity_tasks', qualname='missing.__wrapped__'))))
        self.assertEqual(result.stderr.strip(), 'IMPLEMENTATION_BINDING_MISMATCH')
        # The selected callable is byte-identical, but the whole prepared manifest
        # gains another finite module. It cannot borrow the first closure binding.
        other = root / 'other.py'
        other.write_text('from flow_sdk import task\n@task\ndef extra():\n    return 7\n')
        second = root / 'other-closure.rfpy'
        previous = sys.modules.pop('identity_tasks', None)
        try:
            prepare(entry, [('identity_tasks', module), ('other', other)], [], second,
                    semantic_code_binding=True)
        finally:
            if previous is not None:
                sys.modules['identity_tasks'] = previous
        alternate = dict(request, source=second.read_text())
        alternate_descriptor = self.successful([self.adapter, 'semantic-binding', PROFILE], json.dumps(alternate))['descriptor']
        self.assertNotEqual(alternate_descriptor['closure_digest'], descriptor['closure_digest'])
        refusal = self.invoke([self.adapter, 'semantic-binding', PROFILE], json.dumps(dict(
            alternate, descriptor=descriptor, callable=callable)))
        self.assertEqual(refusal.stderr.strip(), 'IMPLEMENTATION_BINDING_MISMATCH')

    def test_dynamic_globals_and_default_preparation_keep_legacy_binding(self):
        entry = "from flow_sdk import DAG\nfrom identity_tasks import a_seed, b_extra, c_finish\nwith DAG('identity') as graph:\n    a = a_seed(value=1)\n    b = b_extra()\n    c_finish(a, b)\n"
        self.semantic_code_binding = False
        legacy = self.captured('default-legacy', entry=entry)
        self.assertEqual(legacy['implementation_descriptor']['kind'], 'PYTHON_PREPARED_AST_V1')
        self.semantic_code_binding = True
        module = TASKS.read_text().replace('from flow_sdk import task', 'from flow_sdk import task\nshared = [2]').replace('return 2', 'return shared[0]')
        before = self.captured('global-before', entry=entry, module=module)
        after = self.captured('global-after', entry='import identity_tasks\nidentity_tasks.shared[0] = 3\n' + entry, module=module)
        for record in (before, after):
            self.assertEqual(record['implementation_descriptor']['kind'], 'PYTHON_PREPARED_AST_V1')
            self.assertEqual(record['construction_status'], 'OPAQUE_NONCACHEABLE')
        self.assertEqual(before['bindings']['environment_id'], after['bindings']['environment_id'])
        self.assertNotEqual(before['definition']['record_id'], after['definition']['record_id'])
        for name, expected in (('global-before', '3'), ('global-after', '4')):
            data = json.loads((self.root / name / 'native-run.json').read_text())['data']
            self.assertEqual(data['workflow']['tasks']['c_finish']['outputs']['result']['result']['payload']['value'],
                             {'tag': 'int', 'decimal': expected})

    def test_preparation_default_is_byte_identical_to_explicit_false_and_rejects_nonbool(self):
        root = self.root / 'default-option'
        root.mkdir()
        entry, module = root / 'entry.py', root / 'identity_tasks.py'
        entry.write_text("from flow_sdk import DAG\nfrom identity_tasks import a_seed\nwith DAG('identity') as graph:\n    a_seed(value=1)\n")
        module.write_bytes(TASKS.read_bytes())
        previous = sys.modules.pop('identity_tasks', None)
        try:
            default, explicit = root / 'default.rfpy', root / 'false.rfpy'
            prepare(entry, [('identity_tasks', module)], [], default)
            prepare(entry, [('identity_tasks', module)], [], explicit, semantic_code_binding=False,
                    callable_layout_binding=False)
            self.assertEqual(default.read_bytes(), explicit.read_bytes())
            self.assertNotIn(b'# rustflow-semantic-module-identity/1', default.read_bytes())
            for index, invalid in enumerate((None, 0, 1, 'true', {}, [])):
                output = root / f'invalid-{index}.rfpy'
                with self.assertRaisesRegex(ValueError, 'INVALID_SEMANTIC_CODE_BINDING_OPTION'):
                    prepare(entry, [('identity_tasks', module)], [], output, semantic_code_binding=invalid)
                self.assertFalse(output.exists())
            for index, invalid in enumerate((None, 0, 1, 'true', {}, [])):
                output = root / f'invalid-layout-{index}.rfpy'
                with self.assertRaisesRegex(ValueError, 'INVALID_CALLABLE_LAYOUT_BINDING_OPTION'):
                    prepare(entry, [('identity_tasks', module)], [], output, callable_layout_binding=invalid)
                self.assertFalse(output.exists())
        finally:
            if previous is not None:
                sys.modules['identity_tasks'] = previous

    def test_predecessor_records_replay_and_predecessor_reader_refuses_successor(self):
        # Exact delivered pre-repair reader, not a rebuilt imitation of old code.
        digest = '561ee74bd8eac1dd138a70ace9323cdb3dc6733cd28debb58d987f3fb8a2d814'
        if 'FRONTEND_IDENTITY_PREDECESSOR_BINDING' in os.environ:
            binding_path = provisioned_path('FRONTEND_IDENTITY_PREDECESSOR_BINDING')
            binding = json.loads(binding_path.read_text())
            self.assertEqual([sha for name, sha in binding['artifacts'].items()
                              if name.endswith('/debug/flow')], [digest])
        previous = historical_executable(provisioned_path('FRONTEND_IDENTITY_PREDECESSOR_FLOW'), digest)
        old = self.root / 'prior-flow'
        old.write_bytes(previous.read_bytes())
        old.chmod(0o700)
        source = self.root / 'legacy.py'
        source.write_text("from flow_sdk import DAG, task\n@task\ndef unit(): return 7\nwith DAG('legacy') as graph:\n    unit()\n")
        common = ['--profile', PROFILE, '--candidate-profile', '--json']
        receipts = {}
        for name, binary in (('old', old), ('new', self.flow), ('default', self.flow)):
            workspace = self.root / (name + '-workspace')
            if name == 'new':
                self.successful([self.adapter, 'init-semantic', PROFILE], json.dumps(dict(
                    workspace=str(workspace), intent='command:r128:' + 'a' * 32)))
            else:
                self.successful([binary, 'init', '--workspace', workspace, '--intent', 'command:r128:' + 'a' * 32, *common])
            receipts[name] = self.successful([binary, 'run', source, '--workspace', workspace,
                '--interpreter', sys.executable, '--trust-project', '--intent', 'command:r128:' + 'b' * 32, *common])
        source.unlink()
        default_read = self.successful([old, 'inspect', '--workspace', self.root / 'default-workspace',
            '--intent', 'command:r128:' + 'b' * 32, *common], passive=True)
        self.assertEqual(default_read['data'], receipts['default']['data'])
        unchanged = {str(path): hashlib.sha256(path.read_bytes()).hexdigest()
                     for path in (self.root / 'default-workspace').rglob('*') if path.is_file()}
        collision = self.invoke([self.adapter, 'init-semantic', PROFILE], json.dumps(dict(
            workspace=str(self.root / 'default-workspace'), intent='command:r128:' + 'a' * 32)))
        self.assertEqual(collision.stderr.strip(), 'INTENT_COLLISION')
        self.assertEqual(unchanged, {str(path): hashlib.sha256(path.read_bytes()).hexdigest()
                                    for path in (self.root / 'default-workspace').rglob('*') if path.is_file()})
        old_workspace = self.root / 'old-workspace'
        inspected = self.successful([self.flow, 'inspect', '--workspace', old_workspace,
            '--intent', 'command:r128:' + 'b' * 32, *common], passive=True)
        self.assertEqual(inspected['data'], receipts['old']['data'])
        replay = self.successful([self.flow, 'run', source, '--workspace', old_workspace,
            '--interpreter', sys.executable, '--trust-project', '--intent', 'command:r128:' + 'b' * 32, *common])
        self.assertEqual(replay['data'], receipts['old']['data'])
        workspace = self.root / 'new-workspace'
        before = {str(path.relative_to(workspace)): hashlib.sha256(path.read_bytes()).hexdigest()
                  for path in workspace.rglob('*') if path.is_file()}
        refusal = self.invoke([old, 'inspect', '--workspace', workspace,
            '--intent', 'command:r128:' + 'b' * 32, *common], passive=True)
        self.assertEqual(json.loads(refusal.stdout)['error']['code'], 'UNSUPPORTED_STORE_CONTRACT')
        self.assertEqual(before, {str(path.relative_to(workspace)): hashlib.sha256(path.read_bytes()).hexdigest()
                                 for path in workspace.rglob('*') if path.is_file()})

    def test_successor_fresh_worker_uses_retained_bytes_and_refuses_corrupt_clone(self):
        report = self.captured('worker-proof', yaml=self.yaml_graph(['a_seed', 'b_extra', 'c_finish']))
        self.assertEqual(report['implementation_descriptor']['kind'],
                         'PYTHON_PREPARED_MODULE_LAYOUT_V2' if getattr(self, 'callable_layout_binding', False)
                         else 'PYTHON_PREPARED_MODULE_CLOSURE_V1')
        project = self.root / 'worker-proof/project.rfpy'
        original = project.read_bytes()
        project.unlink()
        outcome = json.loads((self.root / 'worker-proof/native-run.json').read_text())['data']
        command = dict(schema_version=1, command_id='command:r128:' + 'd' * 32,
                       workspace=outcome['definition_ref']['workspace'], operation='run',
                       expected_incarnation=report['incarnation'], trust_grants=[],
                       profile_id=report['profile_id'], arguments=dict(
                           construction_id=report['intent_id'],
                           construction_request_digest=report['request_digest'], task_path='a_seed'))
        request = self.root / 'task-request.json'
        request.write_text(json.dumps(dict(command=command, interpreter=sys.executable)))
        driver = self.build / 'debug/examples/task_context'
        workspace = self.root / 'worker-proof/workspace'
        from store_fixtures import database
        def execution_tables(path):
            with database(f'file:{path}/metadata.sqlite?mode=ro', uri=True) as connection:
                return {name: sorted(map(repr, connection.execute('SELECT * FROM ' + name).fetchall()))
                        for name in ('runtime_admissions', 'task_completions', 'launches')}
        for name, corrupt in (('retained-positive', False), ('retained-corrupt', True)):
            clone = self.root / name
            shutil.copytree(workspace, clone)
            if corrupt:
                capture, = [path for path in clone.glob('source-*.utf8') if path.read_bytes() == original]
                # Same-size byte corruption, preserving native file mode and all
                # immutable records. Only this fresh private negative clone changes.
                capture.write_bytes(original.replace(b'return value', b'return False', 1))
            before = execution_tables(clone)
            result = self.invoke([driver, 'run-task', clone, PROFILE, request])
            if corrupt:
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stderr.strip(), 'CORRUPT_SOURCE_BYTES')
                self.assertEqual(execution_tables(clone), before)
                (self.root / 'worker-capture-refusal.json').write_text(json.dumps(dict(
                    before=before, after=execution_tables(clone), error=result.stderr.strip(),
                    claim='No task admission/completion/launch; owner bookkeeping excluded'), indent=2))
                capture.write_bytes(original)
                restored = self.invoke([driver, 'run-task', clone, PROFILE, request])
                self.assertEqual(restored.returncode, 0, restored.stdout + restored.stderr)
                self.assertEqual(json.loads(restored.stdout)['receipt']['execution'], 'SUCCEEDED')
                self.assertIs(json.loads(restored.stdout)['replayed'], False)
            else:
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(json.loads(result.stdout)['receipt']['execution'], 'SUCCEEDED')
                self.assertIs(json.loads(result.stdout)['replayed'], False)

    def test_real_supervised_proposal_native_store_refuses_identity_forgeries_atomically(self):
        from store_fixtures import database

        def tables(workspace):
            with database(f'file:{workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
                names = [row[0] for row in connection.execute(
                    "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
                return {name: hashlib.sha256(repr(sorted(map(repr, connection.execute(
                    'SELECT * FROM "' + name.replace('"', '""') + '"').fetchall()))).encode()).hexdigest()
                        for name in names}

        observations = []
        for selected in getattr(self, 'semantic_control_selected', (True, False)):
            root = self.root / ('native-forgery' if selected else 'native-missing-capability')
            root.mkdir()
            source, module, entry = root / 'project.rfpy', root / 'identity_tasks.py', root / 'entry.py'
            module.write_bytes(TASKS.read_bytes())
            entry.write_text("from flow_sdk import DAG\nfrom identity_tasks import a_seed\nwith DAG('identity') as graph:\n    a_seed(value=1)\n")
            previous = sys.modules.pop('identity_tasks', None)
            try:
                prepare(entry, [('identity_tasks', module)], [], source, semantic_code_binding=True,
                        callable_layout_binding=getattr(self, 'callable_layout_binding', False))
            finally:
                if previous is not None:
                    sys.modules['identity_tasks'] = previous
            module.unlink()
            workspace = root / 'workspace'
            if selected:
                self.successful([self.adapter, 'init-layout' if getattr(self, 'callable_layout_binding', False) else 'init-semantic', PROFILE], json.dumps(dict(
                    workspace=str(workspace), intent='command:r128:' + 'a' * 32)))
            else:
                self.successful([self.flow, 'init', '--workspace', workspace, '--profile', PROFILE,
                    '--candidate-profile', '--intent', 'command:r128:' + 'a' * 32, '--json'])
            policy = self.successful([self.build / 'debug/examples/execution_policy',
                'describe-capture', workspace, PROFILE, 'command:r128:' + '0' * 32, root / 'unused'])
            request = root / 'request.json'
            request.write_text(json.dumps(dict(interpreter=sys.executable, source_path=str(source),
                cwd=str(root), capture_policy_id=policy['record_id'])))
            mode = 'semantic-identity-controls' if selected else 'semantic-identity-missing-capability'
            argv = [str(self.build / 'debug/examples/trusted_builder'), mode, str(workspace),
                    str(PROFILE), str(request), '--trust-project']
            process = subprocess.Popen(argv, text=True, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                def ready(expected):
                    self.assertTrue(select.select([process.stdout], [], [], 40)[0], 'missing pause')
                    line = process.stdout.readline()
                    self.assertTrue(line, process.stderr.read() if process.poll() is not None else 'empty pause')
                    value = json.loads(line)
                    self.assertEqual(value['state'], expected)
                    return value
                ready('SEMANTIC_CONTROLS_READY')
                before = tables(workspace)
                process.stdin.write('release\n')
                process.stdin.flush()
                ready('SEMANTIC_CONTROLS_REFUSED')
                after = tables(workspace)
                self.assertEqual(before, after)
                process.stdin.write('release\n')
                process.stdin.flush()
                stdout, stderr = process.communicate(timeout=15)
                self.assertEqual(process.returncode, 0, stdout + stderr)
                result = json.loads(stdout)
                expected = ({'missing-capability': 'UNSUPPORTED_STORE_CONTRACT'} if not selected else {
                    **{name: 'IMPLEMENTATION_BINDING_MISMATCH' for name in (
                        'missing-version', 'null-version', 'bool-version', 'unknown-version',
                        'member', 'manifest', 'unknown-callable', 'alias-callable')},
                    'mode': 'CORRUPT_STORE', 'interpreter': 'CORRUPT_STORE'})
                self.assertEqual(result['errors'], expected)
                observations.append(dict(argv=argv, result=result, before=before, after=after,
                    claim='Late construction rejection only; real builder setup precedes snapshot'))
            finally:
                if process.poll() is None:
                    process.kill()
                    process.communicate()
        (self.root / 'native-store-identity-controls.json').write_text(json.dumps(observations, indent=2))

    def test_captured_code_and_input_changes_have_different_id_and_observable_results(self):
        yaml = self.yaml_graph(['a_seed', 'b_extra', 'c_finish'])
        records = [self.captured('baseline', yaml=yaml),
                   self.captured('changed-code', yaml=yaml,
                                 module=TASKS.read_text().replace('return value', 'return value + 1')),
                   self.captured('changed-input', yaml=yaml.replace('literal: 1', 'literal: 2'))]
        self.assertEqual(len({record['definition']['record_id'] for record in records}), 3)
        for name, expected in (('baseline', '3'), ('changed-code', '4'), ('changed-input', '4')):
            data = json.loads((self.root / name / 'native-run.json').read_text())['data']
            self.assertEqual(data['workflow']['tasks']['c_finish']['outputs']['result']['result']['payload']['value'],
                             {'tag': 'int', 'decimal': expected})

    def test_source_free_history_requires_exact_capability_without_mutation(self):
        from store_fixtures import database
        report = self.captured('history-capability', yaml=self.yaml_graph(['a_seed', 'b_extra', 'c_finish']))
        root = self.root / 'history-capability'
        (root / 'project.rfpy').unlink()
        original = root / 'workspace'
        self.assertEqual(report['implementation_descriptor']['kind'],
                         'PYTHON_PREPARED_MODULE_LAYOUT_V2' if getattr(self, 'callable_layout_binding', False)
                         else 'PYTHON_PREPARED_MODULE_CLOSURE_V1')
        observations = []
        for name, version in (('absent', 'remove'), ('null', None), ('bool', True), ('unknown', 2)):
            clone = self.root / ('history-' + name)
            shutil.copytree(original, clone)
            header = clone / 'format.json'
            prefix, raw = header.read_bytes().split(b'\n', 1)
            data = json.loads(raw)
            required = data['record_contracts']['required_contracts']
            if version == 'remove':
                del required[getattr(self, 'semantic_capability', 'prepared-module-identity')]
            else:
                required[getattr(self, 'semantic_capability', 'prepared-module-identity')] = version
            data['record_contracts_digest'] = 'sha256:' + hashlib.sha256(reference.canonical(data['record_contracts'])).hexdigest()
            header.write_bytes(prefix + b'\n' + reference.canonical(data))
            # Coherent fixture-only header/genesis alteration, never original
            # evidence or an upgrade. Other records and captured bytes stay exact.
            with database(clone / 'metadata.sqlite') as connection:
                genesis = json.loads(connection.execute('SELECT canonical_body FROM facts WHERE sequence=1').fetchone()[0])
                genesis['record_contracts'] = data['record_contracts']
                genesis['record_contracts_digest'] = data['record_contracts_digest']
                encoded = reference.canonical(genesis)
                digest = 'sha256:' + hashlib.sha256(encoded).hexdigest()
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=1', (encoded, digest))
                connection.execute("UPDATE read_projection_versions SET body=?,body_digest=? WHERE projection_name='metadata' AND valid_from=1 AND entity_key=?", (encoded, digest, data['workspace_id']))
            def image():
                return {str(path.relative_to(clone)): hashlib.sha256(path.read_bytes()).hexdigest()
                        for path in clone.rglob('*') if path.is_file()
                        and path.name not in ('metadata.sqlite-shm', 'metadata.sqlite-wal')}
            before = image()
            if name == 'absent':
                case = self.root / 'history-native-case.json'
                case.write_text(json.dumps(dict(workspace=str(clone), profile=str(PROFILE),
                    construction=report['intent_id'], expected='UNSUPPORTED_STORE_CONTRACT')))
                binaries = [path for path in (self.build / 'debug/deps').glob('flow_store-*')
                            if path.is_file() and os.access(path, os.X_OK) and not path.suffix]
                self.assertEqual(len(binaries), 1)
                direct = self.invoke([binaries[0], 'semantic_identity_real_retained_history_boundary',
                    '--ignored', '--nocapture', '--test-threads=1'], environment={
                    'PATH': '/nonexistent', 'RF_IDENTITY_HISTORY_CASE': str(case)})
                self.assertEqual(direct.returncode, 0, direct.stdout + direct.stderr)
                self.assertIn('tables unchanged', direct.stdout)
            result = self.invoke([self.flow, 'inspect', '--workspace', clone, '--profile', PROFILE,
                '--candidate-profile', '--intent', 'command:r128:' + 'b' * 32, '--json'], passive=True)
            self.assertNotEqual(result.returncode, 0)
            # The SOURCE terminal join classifies the impossible completed child
            # as corruption; the direct native history reader above proves the
            # required-capability gate rather than claiming an earlier refusal.
            self.assertEqual(json.loads(result.stdout)['error']['code'],
                'CORRUPT_STORE' if name == 'absent' else 'UNSUPPORTED_STORE_CONTRACT')
            self.assertEqual(before, image())
            observations.append(dict(case=name, before=before, after=image(), stdout=json.loads(result.stdout)))
        positive = self.successful([self.flow, 'inspect', '--workspace', original, '--profile', PROFILE,
            '--candidate-profile', '--intent', 'command:r128:' + 'b' * 32, '--json'], passive=True)
        self.assertEqual(positive['data'], json.loads((root / 'native-run.json').read_text())['data'])
        case = self.root / 'history-native-positive.json'
        case.write_text(json.dumps(dict(workspace=str(original), profile=str(PROFILE),
            construction=report['intent_id'], expected='PASS')))
        direct = self.invoke([binaries[0], 'semantic_identity_real_retained_history_boundary',
            '--ignored', '--nocapture', '--test-threads=1'], environment={
                'PATH': '/nonexistent', 'RF_IDENTITY_HISTORY_CASE': str(case)})
        self.assertEqual(direct.returncode, 0, direct.stdout + direct.stderr)
        self.assertIn('tables unchanged', direct.stdout)
        (self.root / 'history-capability-controls.json').write_text(json.dumps(observations, indent=2))

    def test_fourway_mixed_blueprint_exact_records_and_validator_provenance(self):
        module = '''from flow_sdk import task
@task
def inc(x): return x + 1
def valid(config, inputs): return config['seed'] >= 0
def build(config, inputs, construction_inputs):
    value = config['seed']
    for _ in range(4): value = inc(value)
    return {'result': value}
'''
        manifests = blueprints.manifests('sha256:' + hashlib.sha256(module.encode()).hexdigest())
        for manifest in manifests:
            for validator in manifest['validators']:
                validator['module'] = 'identity_tasks'
            builder = manifest['builder']
            if builder['kind'] == 'python':
                builder['implementation']['module'] = 'identity_tasks'
            else:
                for task in builder['tasks']:
                    task['implementation']['module'] = 'identity_tasks'
        registry = self.root / 'registry.json'
        registry.write_text(json.dumps(manifests))
        records = []
        for form in ('four', 'python_four'):
            for language in ('python', 'yaml'):
                with self.subTest(form=form, language=language):
                    name = form + '-' + language
                    entry = f'''from flow_sdk import DAG
from flow_sdk.blueprint import Registry
from identity_tasks import inc
def build_definition(context):
    with DAG('mixed') as graph:
        outputs = Registry.captured().instantiate('local.{form}@v1', instance_id='component', config={{'seed': 1}}, inputs={{}}, construction_inputs={{}})
        inc(outputs['result'])
    return graph.definition(context)
'''
                    yaml = f'''schema_version: 1
dag_id: mixed
producers:
  inc:
    callable: identity_tasks.inc
    inputs: {{x: {{task: component, output: result}}}}
blueprints:
  component:
    component: local.{form}@v1
    config: {{seed: 1}}
    inputs: {{}}
    construction_inputs: {{}}
'''
                    report = self.captured(name, yaml=yaml if language == 'yaml' else None,
                                           entry=entry, module=module, registry=registry)
                    definition = report['definition']
                    self.assertEqual(report['implementation_descriptor']['kind'], 'PYTHON_PREPARED_AST_V1')
                    records.append(definition)
                    payload = definition['payload']
                    self.assertEqual([task['path'] for task in payload['tasks']],
                                     ['component/inc', 'component/inc_2', 'component/inc_3', 'component/inc_4', 'inc'])
                    self.assertTrue(payload['component_lock_ids'])
                    self.assertTrue(payload['construction_observation_ids'])
                    self.assertTrue(all(task['required_validator_ids'] for task in payload['tasks'][:4]))
                    # Actual public execution/Plan and source-free replay; no SQL oracle.
                    root = self.root / name
                    executed = json.loads((root / 'native-run.json').read_text())
                    data = executed['data']
                    plan = data['workflow']['plan']
                    self.assertEqual(plan['record_id'], reference.content_id('plan', plan['payload']))
                    self.assertEqual(data['workflow']['tasks']['inc']['outputs']['result']['result']['payload']['value'],
                                     {'tag': 'int', 'decimal': '6'})
                    (root / 'project.rfpy').unlink()
                    replay = self.successful([self.flow, 'inspect', '--workspace', root / 'workspace',
                                              '--profile', PROFILE, '--candidate-profile', '--intent',
                                              'command:r128:' + 'b' * 32, '--json'], passive=True)
                    self.assertEqual(replay['data'], data)
        self.assertEqual(len(records), 4)
        # Capture locks and validator subjects really differ. Never claim these
        # whole DefinitionIDs equal after removing required provenance fields.
        self.assertEqual(len({record['record_id'] for record in records}), 4)
        (self.root / 'fourway-full-definitions.json').write_text(json.dumps(records, indent=2))


if __name__ == '__main__':
    unittest.main()
