"""Actual product passive frontend: no Python, workspace, import or apply authority."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import hashlib
import socket
import resource
import unittest
from current_cli import build_current_cli

ROOT=Path(__file__).resolve().parents[2]
from wall_clock_profile import bound_profile, wall_clock_incidental
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


# Frontend validation oracles, not elapsed time: every profile these cases bind
# starts from the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py).
@wall_clock_incidental
class FrontendCli(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary=build_current_cli(ROOT,release=True);cls.observations=[]

    def setUp(self):
        temporary=tempfile.TemporaryDirectory(prefix='frontend-cli-');self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name);self.source=self.root/'input.yaml'
        profiles=tempfile.TemporaryDirectory(prefix='frontend-cli-profile-');self.addCleanup(profiles.cleanup)
        self.profile=self.candidate=bound_profile(self,PROFILE,profiles.name)
        self.source.write_text('schema_version: 1\ndag_id: report\nsteps:\n  report:\n    python: unavailable.module:generate\n')

    def call(self,operation='validate-yaml',*,asset_workflow=False):
        argv=[str(self.binary),operation,str(self.source),'--profile',str(self.profile),'--candidate-profile','--json']
        if asset_workflow:argv.append('--asset-workflow')
        result=subprocess.run(argv,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        return result

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FRONTEND_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_PASSIVE_FRONTEND_IMPORT_PROGRESS',observations=cls.observations),stream,indent=2);stream.write('\n')

    def rejects(self,code,operation='validate-yaml'):
        result=self.call(operation);self.assertNotEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['error']['code'],code,result.stdout)
        self.assertEqual(result.stderr,'')

    def bounded(self,**limits):
        from test_environment_store import content_id
        profile=json.loads(self.candidate.read_text());profile.pop('profile_id');profile['limits'].update({key:str(value) for key,value in limits.items()})
        profile['profile_id']=content_id('profile',profile);self.profile=self.root/'bounded-profile.json';self.profile.write_text(json.dumps(profile))

    def test_public_yaml_validation_is_native_passive_and_creates_no_workspace(self):
        before=self.source.read_bytes();result=self.call()
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        envelope=json.loads(result.stdout);data=envelope['data']
        self.assertFalse(data['execution_authorized']);self.assertFalse(data['apply_authorized'])
        self.assertEqual(data['normalized_definition'],'NOT_CREATED');self.assertEqual(data['structure']['status'],'PASS_CANDIDATE_PROFILE')
        self.assertEqual(self.source.read_bytes(),before);self.assertEqual(set(self.root.iterdir()),{self.source})
        self.assertEqual(data['source_sha256'],'sha256:'+hashlib.sha256(before).hexdigest())
        self.assertEqual(data['helper']['shutdown'],'QUIESCENT');self.assertEqual(data['helper']['memory_mechanism'],'RLIMIT_AS')

    def test_duplicate_key_is_rejected_at_yaml_gate(self):
        self.source.write_text('schema_version: 1\nschema_version: 1\n');self.rejects('YAML_DUPLICATE_KEY')

    def diagnostic(self,operation,code,*,asset_workflow=False):
        result=self.call(operation,asset_workflow=asset_workflow);envelope=json.loads(result.stdout)
        self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],code)
        self.assertIsNone(envelope['data']);error=envelope['error']
        self.assertEqual(error['details']['source_sha256'],'sha256:'+hashlib.sha256(self.source.read_bytes()).hexdigest())
        self.assertEqual(error['details']['source_path'],str(self.source))
        self.assertEqual(error['details']['diagnostic_status'],'AVAILABLE')
        from jsonschema import Draft202012Validator
        Draft202012Validator(json.loads((ROOT/'schemas/command-result.schema.json').read_text())).validate(envelope)
        return error

    def test_duplicate_error_preserves_both_original_unicode_key_ranges(self):
        self.source.write_bytes('\ufeff"café": one\r\n"café": two\r\n'.encode())
        error=self.diagnostic('validate-yaml','YAML_DUPLICATE_KEY');spans=error['source_spans'];raw=self.source.read_bytes()
        self.assertEqual([span['role'] for span in spans],['ERROR','FIRST_DEFINITION'])
        self.assertEqual([span['line'] for span in spans],[2,1])
        for span in spans:self.assertEqual(raw[span['start_byte']:span['end_byte']],b'"caf\xc3\xa9"')

    def test_structural_error_preserves_field_pointer_and_exact_value_range(self):
        self.source.write_text('schema_version: 2\ndag_id: a\nsteps: {}\n')
        error=self.diagnostic('validate-yaml','UNSUPPORTED_YAML_SCHEMA_VERSION')
        self.assertEqual(error['details']['pointer'],'/schema_version')
        span=error['source_spans'][0];self.assertEqual(self.source.read_bytes()[span['start_byte']:span['end_byte']],b'2')

    def test_invalid_dag_identifier_locates_value_in_both_yaml_routes(self):
        for asset in (False, True):
            with self.subTest(asset_workflow=asset):
                tail='producers:\n  a: {callable: unavailable.a}\n' if asset else 'steps: {}\n'
                self.source.write_text('# café\nschema_version: 1\ndag_id: "bad/name"\n'+tail)
                result=self.call(asset_workflow=asset)
                self.assertNotEqual(result.returncode,0)
                error=json.loads(result.stdout)['error']
                self.assertEqual(error['code'],'UNSUPPORTED_IDENTIFIER_PROFILE')
                self.assertEqual(error['details']['pointer'],'/dag_id')
                self.assertEqual(len(error['source_spans']),1)
                span=error['source_spans'][0]
                self.assertEqual(self.source.read_bytes()[span['start_byte']:span['end_byte']],b'"bad/name"')
                self.assertEqual((span['line'],span['column'],span['role']),(3,9,'ERROR'))
                self.source.write_text('schema_version: 1\ndag_id: valid\n'+tail)
                result=self.call(asset_workflow=asset)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)

    def test_runnable_yaml_unknown_field_locates_original_key_without_authority(self):
        prefix='# café\r\nschema_version: 1\r\ndag_id: assets\r\nproducers:\r\n  a:\r\n    callable: unavailable.a\r\n'
        for raw_key,pointer,value in [('credentials','credentials','token'),("'é/~'",'é~1~0','{private: token}')]:
            with self.subTest(key=raw_key):
                raw=(prefix+f'    {raw_key}: {value}\r\n').encode()
                self.source.write_bytes(raw)
                error=self.diagnostic('validate-yaml','YAML_UNKNOWN_FIELD',asset_workflow=True)
                self.assertEqual(error['details']['pointer'],f'/producers/a/{pointer}')
                self.assertEqual(len(error['source_spans']),1)
                span=error['source_spans'][0]
                self.assertEqual(raw[span['start_byte']:span['end_byte']],raw_key.encode())
                self.assertEqual((span['line'],span['column'],span['role']),(7,5,'ERROR'))
                self.assertEqual(self.source.read_bytes(),raw)
                self.assertEqual(set(self.root.iterdir()),{self.source})
        self.source.write_bytes(prefix.encode())
        valid=self.call(asset_workflow=True)
        self.assertEqual(valid.returncode,0,valid.stdout+valid.stderr)
        report=json.loads(valid.stdout)['data']
        self.assertFalse(report['execution_authorized']);self.assertFalse(report['apply_authorized'])
        self.assertEqual(set(self.root.iterdir()),{self.source})

    def test_schema_error_preserves_constraint_and_instance_origins(self):
        self.source.write_text('schema: {type: integer}\ninstance: "café"\n')
        error=self.diagnostic('validate-schema','SCHEMA_TYPE_MISMATCH')
        self.assertEqual(error['details']['schema_pointer'],'/schema/type');self.assertEqual(error['details']['instance_pointer'],'/instance')
        spans=error['source_spans'];self.assertEqual([span['role'] for span in spans],['SCHEMA','INSTANCE'])
        raw=self.source.read_bytes();self.assertEqual([raw[span['start_byte']:span['end_byte']] for span in spans],[b'integer',b'"caf\xc3\xa9"'])

    def test_missing_field_does_not_invent_a_source_token(self):
        self.source.write_text('dag_id: a\nsteps: {}\n');error=self.diagnostic('validate-yaml','YAML_REQUIRED_FIELD')
        self.assertEqual(error['source_spans'],[]);self.assertEqual(error['details']['source_location_status'],'UNAVAILABLE')

    def test_syntax_eof_is_a_point_without_a_fabricated_token_end(self):
        self.source.write_text('schema_version: [\n');error=self.diagnostic('validate-yaml','YAML_SYNTAX')
        span=error['source_spans'][0];self.assertEqual(span['coverage'],'POINT_ONLY');self.assertIsNone(span['end_byte'])
        self.assertEqual(span['start_byte'],len(self.source.read_bytes()));self.assertEqual(span['line'],2);self.assertEqual(span['column'],1)

    def test_control_cycle_uses_a_labeled_key_anchor_not_a_container_range(self):
        self.source.write_text('schema_version: 1\ndag_id: a\nsteps:\n  alpha: {python: a:alpha, depends_on: [beta]}\n  beta: {python: a:beta, depends_on: [alpha]}\n')
        error=self.diagnostic('validate-yaml','YAML_CONTROL_CYCLE');span=error['source_spans'][0]
        self.assertEqual(error['details']['pointer'],'/steps');self.assertEqual(span['coverage'],'KEY_ANCHOR')
        self.assertEqual(self.source.read_bytes()[span['start_byte']:span['end_byte']],b'steps')

    def test_small_response_budget_preserves_failure_code_and_marks_diagnostic_loss(self):
        self.bounded(query_bytes=32);self.source.write_text('schema_version: 2\ndag_id: a\nsteps: {}\n')
        result=self.call();envelope=json.loads(result.stdout);self.assertEqual(envelope['error']['code'],'UNSUPPORTED_YAML_SCHEMA_VERSION')
        self.assertNotEqual(result.returncode,0);self.assertIsNone(envelope['data']);self.assertEqual(envelope['error']['source_spans'],[])
        self.assertEqual(envelope['error']['cause_codes'],['DIAGNOSTIC_RESOURCE_LIMIT']);self.assertNotIn('details',envelope['error'])

    def test_alias_and_anchor_cannot_expand(self):
        self.source.write_text('value: &a [*a]\n');self.rejects('YAML_REFERENCE_FORBIDDEN')

    def test_object_construction_tag_cannot_execute(self):
        self.source.write_text('value: !!python/object/apply:os.system [touch, canary]\n');self.rejects('YAML_TAG_FORBIDDEN')
        self.assertFalse((self.root/'canary').exists())

    def test_merge_keys_are_refused(self):
        self.source.write_text('<<: {unsafe: true}\n');self.rejects('YAML_MERGE_FORBIDDEN')

    def test_multiple_documents_are_refused(self):
        self.source.write_text('a: b\n---\nc: d\n');self.rejects('YAML_MULTIPLE_DOCUMENTS')

    def test_unknown_version_and_field_are_not_silently_ignored(self):
        self.source.write_text('schema_version: 2\ndag_id: a\nsteps: {}\n');self.rejects('UNSUPPORTED_YAML_SCHEMA_VERSION')
        self.source.write_text('schema_version: 1\ndag_id: a\nsteps: {}\ninclude: https://127.0.0.1/secret\n');self.rejects('YAML_UNKNOWN_FIELD')

    def test_ambiguous_plain_scalar_rejects_but_quoted_text_stays_text(self):
        base=self.source.read_text();self.source.write_text(base+'parameters: {flag: yes}\n');self.rejects('YAML_AMBIGUOUS_SCALAR')
        self.source.write_text(base+'parameters: {flag: "yes", count: "42", zero: -0.0}\n')
        result=self.call();self.assertEqual(result.returncode,0,result.stdout)
        values=json.loads(result.stdout)['data']['value']['entries']['parameters']['entries']
        self.assertEqual(values['flag'],dict(tag='text',value='yes'));self.assertEqual(values['count'],dict(tag='text',value='42'))
        self.assertEqual(values['zero'],dict(tag='f64',bits='8000000000000000'))

    def test_utf8_original_scalar_byte_ranges_include_bom_and_crlf(self):
        text=self.source.read_text().replace('report\n','report\nparameters: {name: "café"}\n').replace('\n','\r\n')
        self.source.write_bytes(('\ufeff'+text).encode());result=self.call();self.assertEqual(result.returncode,0,result.stdout)
        data=json.loads(result.stdout)['data'];raw=self.source.read_bytes()
        self.assertTrue(any(raw[row['source']['start_byte']:row['source']['end_byte']]==b'"caf\xc3\xa9"' for row in data['scalar_sources']))

    def test_required_custom_validator_remains_not_run(self):
        self.source.write_text(self.source.read_text()+'    required_validator_ids: [validator:sha256:'+64*'a'+']\n');result=self.call();self.assertEqual(result.returncode,0,result.stdout)
        data=json.loads(result.stdout)['data'];self.assertEqual(data['structure']['required_validators'][0]['status'],'NOT_RUN')
        self.assertIn('REQUIRED_VALIDATORS_NOT_RUN',data['apply_blockers']);self.assertFalse(data['apply_authorized'])

    def test_local_schema_refs_assert_without_default_mutation(self):
        self.source.write_text('schema:\n  $defs:\n    count: {type: integer, minimum: 1}\n  type: object\n  properties:\n    count: {$ref: "#/$defs/count", default: 5}\n  additionalProperties: false\ninstance: {}\nrequired_validator_ids: [validator:sha256:'+64*'a'+']\n')
        result=self.call('validate-schema');self.assertEqual(result.returncode,0,result.stdout)
        data=json.loads(result.stdout)['data'];self.assertEqual(data['instance'],dict(tag='map',entries={}))
        self.assertEqual(data['required_validators'][0]['status'],'NOT_RUN');self.assertFalse(data['apply_authorized'])
        exported=json.loads(data['editor_schema_json']);self.assertEqual(exported['properties']['count']['default'],5)

    def test_schema_numeric_assertions_preserve_integers_beyond_u64(self):
        number=18446744073709551616001
        self.source.write_text(f'schema: {{type: integer, minimum: {number}}}\ninstance: {number}\n')
        result=self.call('validate-schema');self.assertEqual(result.returncode,0,result.stdout)
        data=json.loads(result.stdout)['data'];self.assertEqual(json.loads(data['editor_schema_json'])['minimum'],number)
        self.source.write_text(f'schema: {{type: integer, minimum: {number}}}\ninstance: {number-1}\n');self.rejects('SCHEMA_NUMBER_MISMATCH','validate-schema')

    def test_schema_remote_refs_unknown_assertions_and_cycles_refuse(self):
        for schema,code in [('{"$ref": "http://127.0.0.1/secret"}','SCHEMA_REMOTE_REFERENCE_FORBIDDEN'),('{"$ref": "file:///canary"}','SCHEMA_REMOTE_REFERENCE_FORBIDDEN'),('{type: string, pattern: x}','UNSUPPORTED_SCHEMA_KEYWORD'),('{"$defs": {a: {"$ref": "#/$defs/a"}}, "$ref": "#/$defs/a"}','SCHEMA_REFERENCE_CYCLE')]:
            with self.subTest(code=code,schema=schema):
                self.source.write_text('schema: '+schema+'\ninstance: anything\n');self.rejects(code,'validate-schema')

    def test_each_admitted_parser_tree_schema_and_response_limit_is_enforced(self):
        for limits in [dict(source_bytes=1),dict(source_tokens=1),dict(source_depth=1,value_depth=1),dict(parser_work=1),dict(metadata_document_bytes=256,inline_value_bytes=256),dict(graph_nodes=1),dict(schema_work=1),dict(query_bytes=1)]:
            with self.subTest(limits=limits):self.bounded(**limits);self.rejects('RESOURCE_LIMIT')

    def test_exact_source_byte_limit_is_accepted_and_one_more_refused(self):
        cap=len(self.source.read_bytes());self.bounded(source_bytes=cap)
        result=self.call();self.assertEqual(result.returncode,0,result.stdout)
        self.source.write_bytes(self.source.read_bytes()+b' ');self.rejects('RESOURCE_LIMIT')

    def test_fifo_and_symlink_source_cannot_block_or_redirect(self):
        self.source.unlink();os.mkfifo(self.source);self.rejects('UNSUPPORTED_INPUT');self.source.unlink()
        self.source.symlink_to(PROFILE);self.rejects('READ_FAILED')

    def test_profile_requires_explicit_candidate_selection(self):
        argv=[str(self.binary),'validate-yaml',str(self.source),'--profile',str(self.candidate),'--json']
        result=subprocess.run(argv,capture_output=True,text=True,env={'PATH':'/nonexistent'})
        self.assertEqual(json.loads(result.stdout)['error']['code'],'UNSUPPORTED_PROFILE')

    def test_unavailable_inherited_memory_cap_is_refused(self):
        # The parent CLI must start before it can reject the helper's cap.
        # A much lower inherited limit can stop the ELF in the loader; the
        # optimized build loads below this cap, an unoptimized one does not.
        required=int(json.loads(self.candidate.read_text())['limits']['parser_memory_bytes'])
        cap=required-os.sysconf('SC_PAGE_SIZE')
        def lower():resource.setrlimit(resource.RLIMIT_AS,(cap,cap))
        argv=[str(self.binary),'validate-yaml',str(self.source),'--profile',str(self.candidate),'--candidate-profile','--json']
        result=subprocess.run(argv,capture_output=True,text=True,env={'PATH':'/nonexistent'},preexec_fn=lower)
        self.assertTrue(result.stdout,(result.returncode,result.stderr))
        self.assertEqual(json.loads(result.stdout)['error']['code'],'UNSUPPORTED_PARSER_ENFORCEMENT')
        self.observations.append(dict(case=self.id(),argv=argv,inherited_hard_address_space_bytes=cap,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))

    def test_fractional_second_cpu_limit_is_refused_instead_of_rounded_up(self):
        self.bounded(parser_cpu_ms=1);self.rejects('UNSUPPORTED_PARSER_ENFORCEMENT')

    def test_python_top_level_canary_is_not_imported(self):
        (self.root/'unavailable.py').write_text('from pathlib import Path\nPath("import-canary").write_text("executed")\nraise RuntimeError("imported")\n')
        result=self.call();self.assertEqual(result.returncode,0,result.stdout);self.assertFalse((self.root/'import-canary').exists())

    def test_invalid_utf8_is_rejected(self):
        self.source.write_bytes(b'key: \xff\n');self.rejects('INVALID_UTF8')

    def test_actual_helper_sets_hard_limits_before_reading_body_and_exits_on_eof(self):
        profile=json.loads(self.candidate.read_text())['limits'];keys=['source_bytes','source_depth','source_tokens','map_key_bytes','inline_value_bytes','parser_work','integer_digits','metadata_document_bytes','graph_nodes']
        numbers=[profile[key] for key in keys]+['10000',profile['parser_cpu_ms'],profile['parser_memory_bytes'],profile['schema_work'],profile['query_rows']]
        control,peer=socket.socketpair();self.addCleanup(control.close)
        with self.binary.open('rb') as image:
            child=subprocess.Popen([str(self.binary),'__frontend_helper',str(os.getpid()),'yaml',*numbers],stdin=image,stdout=peer,stderr=subprocess.PIPE,env={})
        peer.close();self.addCleanup(lambda:child.poll() is None and child.kill())
        self.assertEqual(control.recv(5),b'YAML1')
        limits=Path(f'/proc/{child.pid}/limits').read_text();self.assertIn('67108864',limits)
        cpu=next(line for line in limits.splitlines() if line.startswith('Max cpu time'));self.assertEqual(cpu.split()[3:5],['1','1'])
        control.shutdown(socket.SHUT_WR);self.assertEqual(child.wait(),125);self.assertEqual(control.recv(1),b'')
        self.assertEqual(child.stderr.read(),b'');child.stderr.close()
        self.observations.append(dict(case=self.id(),native_helper_pid=child.pid,observed_limits=limits,exit_code=child.returncode,eof=True,body_sent=False))
