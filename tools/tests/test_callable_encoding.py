"""R1: byte-source encodings must not collide through Unicode token erasure."""
import io
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tokenize
import unittest
import zipfile

import test_frontend_identity as frontend
from flow_sdk.prepare import prepare

MODULE = "from flow_sdk import task\n@task\ndef unit():\n    return 'é'\n"
ENTRY = "from flow_sdk import DAG\nfrom tasks import unit\nwith DAG('encoding') as graph:\n    unit()\n"


class CallableEncoding(frontend.FrontendIdentity):
    def prepared(self, name, module, *, layout=True, semantic=True):
        root = self.root / name
        root.mkdir()
        member, entry, source = root / 'tasks.py', root / 'entry.py', root / 'project.rfpy'
        raw = module.encode('utf-8')
        member.write_bytes(raw)
        entry.write_text(ENTRY)
        manifest = prepare(entry, [('tasks', member)], [], source,
                           semantic_code_binding=semantic, callable_layout_binding=layout)
        with zipfile.ZipFile(io.BytesIO(bytes.fromhex(manifest['archive_hex']))) as archive:
            self.assertEqual(archive.read('tasks.py'), raw)
        self.assertEqual(manifest['modules'][0]['source'].encode('utf-8'), raw)
        request = dict(source=source.read_text(), interpreter_identity='fingerprint:sha256:' + '7' * 64)
        descriptor = self.successful([self.adapter, 'semantic-binding', frontend.PROFILE],
                                     json.dumps(request))['descriptor']
        return dict(root=root, source=source, member=member, request=request,
                    descriptor=descriptor, encoding=tokenize.detect_encoding(io.BytesIO(raw).readline)[0])

    def execute(self, case, *, layout=True):
        root, source = case['root'], case['source']
        case['member'].unlink()
        workspace = root / 'workspace'
        initialized = self.successful([self.adapter, 'init-layout' if layout else 'init-semantic', frontend.PROFILE],
            json.dumps(dict(workspace=str(workspace), intent='command:r128:' + 'a' * 32)))
        command = dict(schema_version=1, command_id='command:r128:' + 'b' * 32,
            workspace=initialized['data']['workspace_id'], operation='run_source',
            expected_incarnation=initialized['data']['incarnation'], trust_grants=[],
            profile_id=json.loads(frontend.PROFILE.read_text())['profile_id'],
            arguments=dict(source=str(source), interpreter=sys.executable, cwd=str(root),
                           trust_project=True, prepared_project=True))
        native = self.successful([self.adapter, 'run', frontend.PROFILE],
                                 json.dumps(dict(workspace=str(workspace), command=command)))
        (root / 'native-records.json').write_text(json.dumps(native, indent=2))
        report = native['construction']
        self.assertEqual(report['construction_status'], 'OPAQUE_NONCACHEABLE')
        self.assertTrue(all(task['dependency_contract']['mode'] == 'OPAQUE_NONCACHEABLE'
                            for task in report['definition']['payload']['tasks']))
        value = native['outcome']['workflow']['tasks']['unit']['outputs']['result']['result']['payload']['value']
        self.assertEqual(value['tag'], 'text')
        return native, value['value']

    def test_cookie_pair_exact_binding_and_actual_archive_execution(self):
        cases = [self.prepared('utf8-cookie', '# coding: utf-8\n' + MODULE),
                 self.prepared('latin1-cookie', '# coding: latin-1\n' + MODULE)]
        observations = []
        for case in cases:
            native, value = self.execute(case)
            observations.append(dict(encoding=case['encoding'], returned=value,
                codepoints=[ord(char) for char in value], descriptor=case['descriptor'],
                construction=native['construction']))
        (self.root / 'cookie-pair-observed.json').write_text(json.dumps(observations, indent=2))
        self.assertEqual([row['codepoints'] for row in observations], [[0xE9], [0xC3, 0xA9]])
        # Retain both full native records and actual return values before testing
        # the repair. The old candidate fails here with equal V2 identities.
        self.assertNotEqual(observations[0]['construction']['definition']['record_id'],
                            observations[1]['construction']['definition']['record_id'])
        self.assertTrue(all(row['descriptor'] is None for row in observations))
        self.assertTrue(all(row['construction']['implementation_descriptor']['kind'] ==
                            'PYTHON_PREPARED_AST_V1' for row in observations))
        for case, row in zip(cases, observations):
            case['source'].unlink()
            inspected = self.successful([self.flow, 'inspect', '--workspace', case['root'] / 'workspace',
                '--profile', frontend.PROFILE, '--candidate-profile', '--intent',
                'command:r128:' + 'b' * 32, '--json'], passive=True)
            self.assertEqual(inspected['data']['workflow']['tasks']['unit']['outputs']['result']['result']['payload']['value']['value'], row['returned'])

    def test_cookie_physical_lines_spelling_and_non_cookie_unicode_controls(self):
        ordinary = self.prepared('ordinary', MODULE)
        self.assertEqual(ordinary['descriptor']['kind'], 'PYTHON_PREPARED_MODULE_LAYOUT_V2')
        positive = ['\n# ordinary comment\n', '# CODING: latin-1\n', '# coding : latin-1\n']
        for index, prefix in enumerate(positive):
            with self.subTest(ordinary=index):
                case = self.prepared('ordinary-' + str(index), prefix + MODULE)
                self.assertEqual(case['descriptor'], ordinary['descriptor'])
                _, value = self.execute(case)
                self.assertEqual(value, 'é')
        variants = [
            ('#coding=utf_8\n', 'é'),
            ('# -*- coding: latin-1 -*-\n', 'Ã©'),
            ('\n# coding: latin-1\n', 'Ã©'),
            ('# note\n# fileencoding=latin_1\n', 'Ã©'),
            (' \t# coding: latin-1\n', 'Ã©'),
            ('# note\r# coding: latin-1\r', 'Ã©'),
            ('\n\n# coding: latin-1\n', 'é'),
        ]
        for index, (prefix, expected) in enumerate(variants):
            with self.subTest(cookie=index):
                case = self.prepared('cookie-' + str(index), prefix + MODULE)
                self.assertIsNone(case['descriptor'])
                native, value = self.execute(case)
                self.assertEqual(native['construction']['implementation_descriptor']['kind'], 'PYTHON_PREPARED_AST_V1')
                self.assertEqual(value, expected)
                forged = dict(case['request'], descriptor=ordinary['descriptor'])
                refused = self.invoke([self.adapter, 'semantic-binding', frontend.PROFILE], json.dumps(forged))
                self.assertEqual(refused.returncode, 2)
                self.assertEqual(refused.stderr.strip(), 'IMPLEMENTATION_BINDING_MISMATCH')
        unicode_case = self.prepared('unicode', MODULE.replace('é', 'éΩ雪🙂'))
        self.assertEqual(unicode_case['descriptor']['kind'], 'PYTHON_PREPARED_MODULE_LAYOUT_V2')
        _, value = self.execute(unicode_case)
        self.assertEqual(value, 'éΩ雪🙂')
        for name, semantic in [('v1', True), ('default', False)]:
            pair = [self.prepared(name + '-utf8', '# coding: utf-8\n' + MODULE, layout=False, semantic=semantic),
                    self.prepared(name + '-latin1', '# coding: latin-1\n' + MODULE, layout=False, semantic=semantic)]
            records = [self.execute(case, layout=False) for case in pair]
            self.assertEqual([value for _, value in records], ['é', 'Ã©'])
            self.assertNotEqual(records[0][0]['construction']['definition']['record_id'], records[1][0]['construction']['definition']['record_id'])
            expected = 'PYTHON_PREPARED_MODULE_CLOSURE_V1' if semantic else 'PYTHON_PREPARED_AST_V1'
            self.assertTrue(all(native['construction']['implementation_descriptor']['kind'] == expected for native, _ in records))

    def test_cookie_worker_normalization_rejects_before_ast_or_token_growth(self):
        spec = importlib.util.spec_from_file_location('encoding_worker_predicate', frontend.ROOT / 'python/rustflow_worker/task.py')
        worker = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(worker)
        for prefix in ('# coding: utf-8\n', '\n# coding=latin-1\n', '# note\r# coding: latin-1\r',
                       '\n\n# coding: latin-1\n', '\ufeff# coding: utf-8\n', '\f# coding: utf-8\n'):
            with self.subTest(prefix=prefix):
                with self.assertRaisesRegex(ValueError, 'BOOTSTRAP_PROTOCOL_REJECTED'):
                    worker._require_layout_source(prefix + MODULE)
        for source in (MODULE, '\n# ordinary\n' + MODULE, '# coding : latin-1\n' + MODULE,
                       '# CODING: latin-1\n' + MODULE, MODULE.replace("'é'", "'# coding: latin-1'")):
            self.assertIsNone(worker._require_layout_source(source))

    def test_cookie_forged_v2_native_refusal_preserves_authoritative_tables(self):
        from store_fixtures import database
        ordinary = self.prepared('forgery-ordinary', MODULE)
        cookie = self.prepared('forgery-cookie', '# coding: latin-1\n' + MODULE)
        self.assertIsNone(cookie['descriptor'])
        root = cookie['root']
        workspace = root / 'workspace'
        self.successful([self.adapter, 'init-layout', frontend.PROFILE], json.dumps(dict(
            workspace=str(workspace), intent='command:r128:' + 'a' * 32)))
        policy = self.successful([self.build / 'debug/examples/execution_policy', 'describe-capture',
            workspace, frontend.PROFILE, 'command:r128:' + '0' * 32, root / 'unused'])
        request = root / 'request.json'
        request.write_text(json.dumps(dict(interpreter=sys.executable, source_path=str(cookie['source']),
            cwd=str(root), capture_policy_id=policy['record_id'])))
        alleged = root / 'alleged-v2.json'
        alleged.write_text(json.dumps(ordinary['descriptor']))
        argv = [str(self.build / 'debug/examples/trusted_builder'), 'semantic-identity-encoding-cookie',
                str(workspace), str(frontend.PROFILE), str(request), '--trust-project']
        process = subprocess.Popen(argv, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, env=dict(os.environ, RF_ENCODING_FORGED_DESCRIPTOR=str(alleged)))
        def tables():
            with database(f'file:{workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
                names = [row[0] for row in connection.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
                return {name: hashlib.sha256(repr(sorted(map(repr, connection.execute(
                    'SELECT * FROM "' + name.replace('"', '""') + '"').fetchall()))).encode()).hexdigest() for name in names}
        def ready(expected):
            self.assertTrue(select.select([process.stdout], [], [], 40)[0], 'missing native pause')
            line = process.stdout.readline()
            self.assertTrue(line)
            self.assertEqual(json.loads(line)['state'], expected)
        try:
            ready('SEMANTIC_CONTROLS_READY')
            before = tables()
            process.stdin.write('release\n')
            process.stdin.flush()
            ready('SEMANTIC_CONTROLS_REFUSED')
            after = tables()
            self.assertEqual(before, after)
            process.stdin.write('release\n')
            process.stdin.flush()
            stdout, stderr = process.communicate(timeout=20)
            self.assertEqual(process.returncode, 0, stdout + stderr)
            result = json.loads(stdout)
            self.assertEqual(result['errors'], {'encoding-cookie': 'IMPLEMENTATION_BINDING_MISMATCH'})
            (root / 'forgery-observed.json').write_text(json.dumps(dict(argv=argv, result=result,
                before=before, after=after, claim='No task execution/admission or new authoritative row after the supervised builder setup'), indent=2))
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(loader.loadTestsFromName('CallableEncoding.' + name, sys.modules[__name__])
                              for name in CallableEncoding.__dict__ if name.startswith('test_cookie_'))
