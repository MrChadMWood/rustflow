"""Explicit V2 controls; V1/default tests remain in test_frontend_identity."""
import hashlib
import json
import os
from pathlib import Path
import sys
import unittest

import test_frontend_identity as frontend
from flow_sdk.prepare import prepare


class CallableLayout(frontend.FrontendIdentity):
    def setUp(self):
        super().setUp()
        self.callable_layout_binding = True
        self.semantic_capability = 'prepared-module-layout-identity'

    def test_layout_native_store_atomic_forgeries(self):
        self.semantic_control_selected = (True,)
        super().test_real_supervised_proposal_native_store_refuses_identity_forgeries_atomically()

    def test_layout_fresh_worker_corrupt_capture_refusal(self):
        super().test_successor_fresh_worker_uses_retained_bytes_and_refuses_corrupt_clone()

    def test_layout_retained_history_capability_refusal_without_mutation(self):
        super().test_source_free_history_requires_exact_capability_without_mutation()

    def test_layout_execution_and_passive_inspection_ignore_ambient_lookalike(self):
        self.ambient_shadow = True
        report = self.captured('ambient-shadow', yaml=self.yaml_graph(['a_seed', 'b_extra', 'c_finish']))
        root = self.root / 'ambient-shadow'
        outcome = json.loads((root / 'native-run.json').read_text())['data']
        self.assertEqual(outcome['workflow']['tasks']['c_finish']['outputs']['result']['result']['payload']['value'],
                         dict(tag='int', decimal='3'))
        self.assertFalse((root / 'ambient-executed').exists())
        (root / 'project.rfpy').unlink()
        read = self.successful([self.flow, 'inspect', '--workspace', root / 'workspace',
            '--profile', frontend.PROFILE, '--candidate-profile', '--intent',
            'command:r128:' + 'b' * 32, '--json'], passive=True)
        self.assertEqual(read['data'], outcome)
        self.assertFalse((root / 'ambient-executed').exists())
        self.assertEqual(report['implementation_descriptor']['kind'], 'PYTHON_PREPARED_MODULE_LAYOUT_V2')

    def binding(self, name, module, *, layout=True):
        root = self.root / name
        root.mkdir()
        entry = root / 'entry.py'
        entry.write_text("from flow_sdk import DAG\nfrom identity_tasks import a_seed\nwith DAG('identity') as graph:\n    a_seed(value=1)\n")
        member = root / 'identity_tasks.py'
        member.write_text(module)
        source = root / 'project.rfpy'
        previous = sys.modules.pop('identity_tasks', None)
        try:
            prepare(entry, [('identity_tasks', member)], [], source,
                    semantic_code_binding=True, callable_layout_binding=layout)
        finally:
            if previous is not None:
                sys.modules['identity_tasks'] = previous
        request = dict(source=source.read_text(), interpreter_identity='fingerprint:sha256:' + '7' * 64)
        return request, self.successful([self.adapter, 'semantic-binding', frontend.PROFILE],
                                        json.dumps(request))['descriptor']

    def test_layout_lexical_vectors_keep_values_and_v1_meaning(self):
        module = frontend.TASKS.read_text()
        request, baseline = self.binding('baseline', module)
        self.assertEqual(baseline['kind'], 'PYTHON_PREPARED_MODULE_LAYOUT_V2')
        for index, changed in enumerate((
                '\n# leading comment\n' + module,
                module.replace('return value', 'return  value  # trailing comment'),
                module.replace('value=1', 'value = 1'))):
            with self.subTest(layout=index):
                _, descriptor = self.binding('layout-' + str(index), changed)
                self.assertEqual(baseline, descriptor)
        for index, changed in enumerate((
                module.replace('return value', 'return value + 1'),
                module.replace('return 2', 'return 3'),
                module.replace('value=1', 'value=2'),
                module.replace('Deliberately supplied', 'Changed documentation for'))):
            with self.subTest(semantic=index):
                _, descriptor = self.binding('semantic-' + str(index), changed)
                self.assertNotEqual(baseline['closure_digest'], descriptor['closure_digest'])
        _, string_before = self.binding('string-before', module.replace('return value', "return 'a  # b'"))
        _, string_after = self.binding('string-after', module.replace('return value', "return 'a # b'"))
        self.assertNotEqual(string_before['closure_digest'], string_after['closure_digest'])
        _, exact = self.binding('v1', module, layout=False)
        _, exact_layout = self.binding('v1-layout', '\n# offset\n' + module, layout=False)
        self.assertEqual(exact['kind'], 'PYTHON_PREPARED_MODULE_CLOSURE_V1')
        self.assertNotEqual(exact, exact_layout)
        for index, changed in enumerate((
                module.replace('return value', 'return value.__class__'),
                module.replace('return value', 'return globals()'),
                module.replace('value=1', 'value=make()'),
                module.replace('@task', '@custom'),
                module.replace('def a_seed(value=1)', 'def a_seed(value: int=1)'),
                'import inspect\n' + module,
                'shared = [1]\n' + module,
                'f = lambda x: x\n' + module)):
            with self.subTest(unsupported=index):
                _, descriptor = self.binding('unsupported-' + str(index), changed)
                self.assertIsNone(descriptor)
        for malformed in (None, False, 2, [], {}, dict(baseline, version=None),
                          dict(baseline, version=True), dict(baseline, version=1),
                          dict(baseline, closure_digest='sha256:' + '0' * 64)):
            refusal = self.invoke([self.adapter, 'semantic-binding', frontend.PROFILE],
                                  json.dumps(dict(request, descriptor=malformed)))
            self.assertEqual(refusal.returncode, 2)
            self.assertEqual(refusal.stderr.strip(), 'IMPLEMENTATION_BINDING_MISMATCH')

    def test_layout_native_changes_and_cold_replay(self):
        yaml = self.yaml_graph(['a_seed', 'b_extra', 'c_finish'])
        records = []
        for name, member, expected in (
                ('base', frontend.TASKS.read_text(), '3'),
                ('offset', '\n# offset\n' + frontend.TASKS.read_text(), '3'),
                ('code', frontend.TASKS.read_text().replace('return value', 'return value + 1'), '4'),
                ('docstring', frontend.TASKS.read_text().replace('Deliberately supplied', 'Changed documentation'), '3')):
            report = self.captured(name, yaml=yaml, module=member)
            root = self.root / name
            outcome = json.loads((root / 'native-run.json').read_text())['data']
            self.assertEqual(outcome['workflow']['tasks']['c_finish']['outputs']['result']['result']['payload']['value'],
                             dict(tag='int', decimal=expected))
            (root / 'project.rfpy').unlink()
            inspected = self.successful([self.flow, 'inspect', '--workspace', root / 'workspace',
                '--profile', frontend.PROFILE, '--candidate-profile', '--intent',
                'command:r128:' + 'b' * 32, '--json'], passive=True)
            self.assertEqual(inspected['data'], outcome)
            replay = self.successful([self.flow, 'run', root / 'project.rfpy', '--workspace', root / 'workspace',
                '--profile', frontend.PROFILE, '--candidate-profile', '--intent',
                'command:r128:' + 'b' * 32, '--interpreter', sys.executable, '--trust-project', '--prepared-project', '--json'])
            self.assertEqual(replay['data'], outcome)
            records.append(report)
        self.assertEqual(records[0]['definition'], records[1]['definition'])
        self.assertNotEqual(records[0]['bindings']['source_id'], records[1]['bindings']['source_id'])
        self.assertNotEqual(records[0]['source_map'], records[1]['source_map'])
        self.assertEqual(len({record['definition']['record_id'] for record in records}), 3)

    def test_layout_backup_inactive_and_actual_v1_reader_refusal(self):
        yaml = 'schema_version: 1\ndag_id: identity\nproducers:\n  a_seed:\n    callable: identity_tasks.a_seed\n    inputs: {value: {literal: 1}}\n'
        report = self.captured('backup', yaml=yaml)
        root = self.root / 'backup'
        workspace = root / 'workspace'
        (root / 'project.rfpy').unlink()
        common = ['--profile', frontend.PROFILE, '--candidate-profile', '--json']
        self.successful([self.flow, 'backup', '--workspace', workspace, '--output', root / 'backup', *common])
        restored = self.successful([self.flow, 'restore', '--input', root / 'backup', '--output', root / 'restored', *common])
        self.assertNotEqual(restored['data']['restoration']['incarnation'], restored['data']['historical_incarnation'])
        inspected = self.successful([self.flow, 'inspect', '--workspace', root / 'restored', '--intent',
                                    'command:r128:' + 'b' * 32, *common], passive=True)
        self.assertEqual(inspected['data'], json.loads((root / 'native-run.json').read_text())['data'])
        refused = self.invoke([self.flow, 'run', root / 'project.rfpy', '--workspace', root / 'restored',
                               '--intent', 'command:r128:' + 'c' * 32, '--trust-project',
                               '--interpreter', sys.executable, *common])
        self.assertEqual(json.loads(refused.stdout)['error']['code'], 'INACTIVE_WORKSPACE')
        binding = json.loads((frontend.ROOT / 'ownlogs/management-20261111/semantic-identity-integration01/result/binding-after.json').read_text())
        name, expected = next((name, digest) for name, digest in binding['artifacts'].items()
                              if name.endswith('/debug/flow'))
        predecessor = Path(os.environ.get('FRONTEND_LAYOUT_V1_READER', name))
        self.assertEqual(hashlib.sha256(predecessor.read_bytes()).hexdigest(), expected)
        def image():
            return {str(path.relative_to(workspace)): hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in workspace.rglob('*') if path.is_file()}
        before = image()
        refused = self.invoke([predecessor, 'inspect', '--workspace', workspace, '--intent',
                               'command:r128:' + 'b' * 32, *common], passive=True)
        self.assertEqual(json.loads(refused.stdout)['error']['code'], 'UNSUPPORTED_STORE_CONTRACT')
        self.assertEqual(before, image())
        self.assertEqual(report['implementation_descriptor']['kind'], 'PYTHON_PREPARED_MODULE_LAYOUT_V2')


def load_tests(loader, tests, pattern):
    # Do not rediscover the inherited V1 suite under a second class name.
    return unittest.TestSuite(loader.loadTestsFromName('CallableLayout.' + name, sys.modules[__name__])
                              for name in CallableLayout.__dict__ if name.startswith('test_layout_'))
