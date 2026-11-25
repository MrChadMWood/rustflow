"""LF-T003 independent bytes and native passive-process boundary tests."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]

# Independent, frozen E0 implementation, not the SDK or a wrapper around Rust.
_spec = importlib.util.spec_from_file_location(
    'identity_reference', Path(__file__).with_name('identity_reference.py'))
assert hashlib.sha256(Path(_spec.origin).read_bytes()).hexdigest() == (
    'c8fc09f1e0cafbe24a11dddf7629d2c45c0ea2c527520e3c3b24e567c61e8351')
reference = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(reference)


class NativeIdentity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if selected := os.environ.get('FLOW_BINARY'):
            cls.binary = Path(selected).resolve(strict=True)
            with cls.binary.open('rb') as stream:
                actual = hashlib.file_digest(stream, 'sha256').hexdigest()
            if actual != os.environ.get('FLOW_BINARY_SHA256'):
                raise AssertionError('Explicit FLOW_BINARY must match FLOW_BINARY_SHA256')
            return
        environment = dict(os.environ)
        if (ROOT / '.cargo-home').is_dir():
            environment.setdefault('CARGO_HOME', str(ROOT / '.cargo-home'))
        result = subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'flow-cli'],
                                cwd=ROOT, env=environment,
                                capture_output=True, text=True)
        if result.returncode:
            raise AssertionError('Native inspector must build: ' + result.stderr)
        cls.binary = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target') / 'debug/flow'

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='rustflow-identity-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def call(self, operation, raw, profile='native-read.json'):
        source = self.root / 'input'
        source.write_bytes(raw)
        before = source.read_bytes()
        result = subprocess.run([str(self.binary), operation, str(source), '--profile',
                                 str(ROOT / 'profiles/candidates' / profile), '--candidate-profile'],
                                 cwd=self.root, env={'PATH': '/nonexistent'}, capture_output=True)
        evidence = os.environ.get('FRONTEND_IDENTITY_VALUE_EVIDENCE')
        if evidence:
            with Path(evidence).open('a') as stream:
                stream.write(json.dumps(dict(case=self.id(), operation=operation, profile=profile,
                    input_hex=raw.hex(), exit_code=result.returncode,
                    stdout=result.stdout.decode(), stderr=result.stderr.decode())) + '\n')
        self.assertEqual(source.read_bytes(), before)
        self.assertEqual(set(self.root.iterdir()), {source})
        return result

    def test_independent_golden_bytes(self):
        vectors = json.loads((ROOT / 'contracts/identity-vectors.json').read_text())['vectors']
        for vector in vectors:
            with self.subTest(vector=vector['name']):
                self.assertEqual(reference.canonical(vector['input']).hex(), vector['canonical_utf8_hex'])
                self.assertEqual(reference.content_id(vector['domain'], vector['input']), vector['content_id'])
                request = {'domain': vector['domain'], 'payload': vector['input']}
                result = self.call('identity', json.dumps(request, ensure_ascii=False).encode())
                self.assertEqual(result.returncode, 0, result.stderr)
                actual = json.loads(result.stdout)
                self.assertEqual(actual['record_id'], vector['content_id'])
                self.assertEqual(actual['canonical_utf8_hex'], vector['canonical_utf8_hex'])

    def test_typed_python_yaml_rust_exact_bytes_and_hashes(self):
        """Join scalar parsing to identity, rather than comparing Rust wrappers."""
        corpus = json.loads((ROOT / 'tests/fixtures/yaml/identity-conformance-v1.json').read_text())
        for vector in corpus['vectors']:
            with self.subTest(vector=vector['name']):
                expected = vector['typed']
                canonical = vector['canonical_utf8'].encode()
                self.assertTrue(reference.validate_value(expected))
                self.assertEqual(reference.canonical(expected), canonical)
                self.assertEqual(reference.content_id('result', expected), vector['record_id'])
                native = self.call('value', json.dumps(expected, ensure_ascii=False).encode())
                self.assertEqual(native.returncode, 0, native.stderr)
                actual = json.loads(native.stdout)
                self.assertEqual(actual['canonical_utf8_hex'], canonical.hex())
                self.assertEqual(actual['record_id'], vector['record_id'])
                if vector['yaml'] is not None:
                    source = ('schema_version: 1\ndag_id: parity\nsteps: {}\nparameters:\n  v: '
                              + vector['yaml'] + '\n').encode()
                    parsed = self.call('validate-yaml', source, 'builder-linux.json')
                    self.assertEqual(parsed.returncode, 0, parsed.stderr)
                    value = json.loads(parsed.stdout)['value']['entries']['parameters']['entries']['v']
                    self.assertEqual(value, expected)
                    # Independent Python encoder consumes the native typed parse,
                    # never a native digest as its expected value.
                    self.assertEqual(reference.canonical(value), canonical)
                    self.assertEqual(reference.content_id('result', value), vector['record_id'])

    def test_structural_numeric_domain_and_typed_digit_boundaries(self):
        for number in (2**53 - 1, -(2**53 - 1)):
            payload = {'domain': 'result', 'payload': number}
            result = self.call('identity', json.dumps(payload).encode())
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout)['record_id'], reference.content_id('result', number))
        for number in (2**53, -(2**53), 1.0):
            result = self.call('identity', json.dumps({'domain': 'result', 'payload': number}).encode())
            self.assertEqual(result.returncode, 2, result.stdout)
        for domain in ('unknown', 'Result', 'workspace'):
            result = self.call('identity', json.dumps({'domain': domain, 'payload': None}).encode())
            self.assertNotEqual(result.returncode, 0, result.stdout)
        profile = json.loads((ROOT / 'profiles/candidates/native-read.json').read_text())
        digits = int(profile['limits']['integer_digits'])
        for count, status in ((digits, 0), (digits + 1, 2)):
            result = self.call('value', json.dumps({'tag': 'int', 'decimal': '9' * count}).encode())
            self.assertEqual(result.returncode, status, result.stderr)

    def test_typed_null_absence_and_numbers_stay_distinct(self):
        values = [{'tag': 'null'}, {'tag': 'int', 'decimal': '1'},
                  {'tag': 'f64', 'bits': '3ff0000000000000'},
                  {'tag': 'f64', 'bits': '0000000000000000'},
                  {'tag': 'f64', 'bits': '8000000000000000'},
                  {'tag': 'bytes', 'base64url': ''}, {'tag': 'text', 'value': ''}]
        ids = []
        for value in values:
            result = self.call('value', json.dumps(value).encode())
            self.assertEqual(result.returncode, 0, result.stderr)
            ids.append(json.loads(result.stdout)['record_id'])
        self.assertEqual(len(set(ids)), len(values))
        # Absence is an outer slot state and cannot impersonate a Value.
        self.assertEqual(self.call('value', b'{"presence":"ABSENT"}').returncode, 2)

    def test_malformed_and_coerced_values_reject(self):
        for raw in [b'{"tag":"null","tag":"null"}', b'{"tag":"null","extra":1}',
                    b'{"tag":"int","decimal":"-0"}', b'{"tag":"int","decimal":"01"}',
                    b'{"tag":"f64","bits":"7ff0000000000000"}',
                    b'{"tag":"bytes","base64url":"AB"}', b'{"tag":"bytes","base64url":"YQ="}',
                    b'{"tag":"text","value":"\\ud800"}', b'{"tag":"int","decimal":1}',
                    b'{"tag":"bool","value":1}', b'{"tag":"text","value":NaN}']:
            with self.subTest(raw=raw):
                result = self.call('value', raw)
                self.assertEqual(result.returncode, 2, result.stdout)

    def test_identifiers_normalize_before_uniqueness(self):
        result = self.call('identifiers', '["é","é"]'.encode())
        self.assertEqual(result.returncode, 2)
        self.assertIn(b'IDENTIFIER_COLLISION', result.stderr)

    def test_sealed_definition_without_python_and_unknown_major(self):
        payload = {'dag_id': 'empty', 'tasks': [], 'edges': [], 'component_lock_ids': [],
                   'construction_observation_ids': [], 'parameters': {'tag': 'map', 'entries': {}},
                   'schedule_id': None, 'partition_policy_ids': [], 'required_outputs': [],
                   'operational_policy_id': 'policy:sha256:' + '1' * 64}
        body = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
        preimage = b'localflow\0' + struct.pack('>HH', 1, 10) + b'definition' + struct.pack('>Q', len(body)) + body
        envelope = {'schema_version': 1, 'record_type': 'definition',
                    'record_id': 'definition:sha256:' + hashlib.sha256(preimage).hexdigest(), 'payload': payload}
        raw = b'lf/1\n' + json.dumps(envelope).encode()
        result = self.call('inspect', raw)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), envelope)
        self.assertEqual(self.call('inspect', raw.replace(b'empty', b'changed')).returncode, 2)
        # The unsupported header wins even over an invalid/deep body.
        future = self.call('inspect', b'lf/2\n' + b'[' * 10000)
        self.assertEqual(future.returncode, 3)
        self.assertIn(b'UNSUPPORTED_FORMAT', future.stderr)

    def test_depth_and_node_limits_fail_before_success(self):
        raw = b'{"domain":"result","payload":' + b'[' * 70 + b'0' + b']' * 70 + b'}'
        self.assertEqual(self.call('identity', raw).returncode, 8)

    def test_nonempty_python_definition_is_passive_and_strict(self):
        def ref(domain):
            return domain + ':sha256:' + '1' * 64
        task = {'path': 'group/task', 'implementation': {'kind': 'python', 'module': 'must_not_import',
                'qualname': 'must_not_run', 'source_identity': ref('source_snapshot'), 'environment_id': ref('environment')},
                'bindings': {'x': {'kind': 'literal', 'value': {'tag': 'int', 'decimal': '9'}}},
                'outputs': [], 'control_rule': 'all_success',
                'effect_contract': {'kind': 'OPAQUE', 'adapter_id': None, 'scope_id': None, 'dedup_contract_id': None},
                'dependency_contract': {'mode': 'OPAQUE_NONCACHEABLE', 'code_ids': [], 'environment_id': ref('environment'),
                                        'context_fields': [], 'scope_observation_ids': []},
                'configuration': {'tag': 'map', 'entries': {}}, 'execution_policy_id': ref('policy'),
                'resources': {'workers': '1', 'cpu_units': '1', 'memory_bytes': '1000', 'staging_bytes': '0', 'log_bytes': '0', 'external': {}},
                'mapping_id': None, 'partition_policy_id': None, 'branch_contract_id': None,
                'continuation_contract_id': None, 'required_validator_ids': []}
        payload = {'dag_id': 'passive', 'tasks': [task], 'edges': [], 'component_lock_ids': [],
                   'construction_observation_ids': [], 'parameters': {'tag': 'null'}, 'schedule_id': None,
                   'partition_policy_ids': [], 'required_outputs': [], 'operational_policy_id': ref('policy')}

        def sealed():
            body = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
            preimage = b'localflow\0' + struct.pack('>HH', 1, 10) + b'definition' + struct.pack('>Q', len(body)) + body
            return b'lf/1\n' + json.dumps({'schema_version': 1, 'record_type': 'definition',
                'record_id': 'definition:sha256:' + hashlib.sha256(preimage).hexdigest(), 'payload': payload}).encode()

        result = self.call('inspect', sealed())
        self.assertEqual(result.returncode, 0, result.stderr)
        task['implementation']['surprise_callback'] = 'not allowed'
        self.assertEqual(self.call('inspect', sealed()).returncode, 2)


class ImportProvenance(unittest.TestCase):
    def test_imported_contracts_match_source_or_approved_adaptation(self):
        provenance = json.loads((ROOT / 'contracts/provenance.json').read_text())
        self.assertEqual(set(provenance), {
            'contracts/identity-vectors.json', 'schemas/message-payload-contracts.json',
            'schemas/operational-profile.schema.json', 'schemas/record-domains.json',
            'schemas/records.schema.json', 'schemas/value.schema.json',
            'schemas/worker-envelope.schema.json',
        })
        for destination, binding in provenance.items():
            raw = (ROOT / destination).read_bytes()
            historical = ('examples/identity-vectors.json'
                          if destination == 'contracts/identity-vectors.json' else destination)
            self.assertEqual(binding['source'], 'docs/baseline/' + historical)
            # Independently resolve maintained inputs, not the archive lineage label.
            source_path = (Path('schemas/import-inputs') / Path(destination).name
                           if 'adaptation' in binding else Path(destination))
            source = (ROOT / source_path).read_bytes()
            if 'adaptation' in binding:
                if destination == 'schemas/record-domains.json':
                    self.assertEqual(binding['adaptation'], 'docs/decisions/RF-SDK-FIRST-002/ASSET_IDENTITIES.md')
                    original = json.loads(source)
                    successor = json.loads(raw)
                    self.assertEqual(binding['workflow_expansions_adaptation_version'], 1)
                    original['content_domains'].insert(
                        original['content_domains'].index('expansion') + 1, 'discovery')
                    self.assertEqual(successor['content_domains'][:len(original['content_domains'])], original['content_domains'])
                    self.assertEqual(successor['event_domains'], original['event_domains'])
                elif destination == 'schemas/message-payload-contracts.json':
                    self.assertEqual(binding['adaptation'],'docs/decisions/RF-SDK-FIRST-002/PARTITION_INVOCATION.md')
                    successor = json.loads(raw)
                    self.assertEqual(successor['messages']['EXECUTE_PERMISSION'].pop('optional_field_types'),{'partition_key':'map'})
                    self.assertEqual(successor['messages']['COMPLETION_PROPOSED'].pop('optional_field_types'),{'failure':'map'})
                    self.assertEqual(successor,json.loads(source))
                else:
                    self.assertEqual(destination, 'schemas/records.schema.json')
                    self.assertEqual(binding['adaptation'], 'docs/decisions/genesis-candidate-null-context.md')
                    self.assertEqual(binding['successor_adaptations'],[
                        'docs/decisions/RF-DATAOPS-001/output-set-schema-adaptation.md',
                         'docs/decisions/RF-DATAOPS-001/PROVIDER_OPERATION_CORRECTION.md',
                         'docs/decisions/RF-SDK-FIRST-002/ASSET_IDENTITIES.md',
                         'docs/decisions/RF-SDK-FIRST-002/NATIVE_CHECKS.md',
                         'docs/decisions/RF-SDK-FIRST-002/PERSISTENT_PUBLICATION.md',
                          'docs/decisions/RF-SDK-FIRST-002/ASSET_AUTHORING.md',
                           'docs/decisions/RF-SDK-FIRST-002/PARTITION_RELATIONS.md',
                           'docs/decisions/RF-SDK-FIRST-002/ASSET_GRAPH.md',
                           'docs/decisions/RF-SDK-FIRST-002/ASSET_VIEWS.md',
                            'docs/decisions/RF-SDK-FIRST-002/ASSET_REGISTERED_TARGETS.md',
                            'docs/decisions/RF-SDK-FIRST-002/MAPPED_DATA_INPUTS.md',
                             'docs/decisions/RF-SDK-FIRST-002/REQUIRED_WINDOW_INPUTS.md',
                             'docs/decisions/RF-SDK-FIRST-002/PREDECESSOR_INPUTS.md',
                             'docs/formats/declared-expansion-generations-model-v2.md',
                             'docs/formats/expansion-cohort-contract-model-v3.md',
                              'docs/decisions/RF-SDK-FIRST-002/BLUEPRINT_SCHEMA_LINEAGE.md',
                              'docs/formats/monthly-calendar-windows.md'])
                    self.assertTrue(all((ROOT/path).is_file() for path in binding['successor_adaptations']))
                self.assertEqual(hashlib.sha256(source).hexdigest(), binding['source_sha256'])
                for path, digest in binding.get('adaptation_inputs', {}).items():
                    if path == 'docs/baseline/schemas/value.schema.json':
                        path = 'schemas/value.schema.json'
                    self.assertEqual(hashlib.sha256((ROOT / path).read_bytes()).hexdigest(), digest)
                self.assertTrue((ROOT / binding['adaptation']).is_file())
            else:
                self.assertEqual(raw, source)
            self.assertEqual(hashlib.sha256(raw).hexdigest(), binding['sha256'])
