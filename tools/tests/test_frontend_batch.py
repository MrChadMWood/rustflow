"""One native invocation, shared validation budgets, no partial batch success."""
import json
import hashlib
import socket
import select
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from current_cli import build_current_cli
ROOT=Path(__file__).resolve().parents[2]
from wall_clock_profile import bound_profile, wall_clock_incidental
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


# Batch validation oracles, not elapsed time: every profile these cases bind
# starts from the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py).
@wall_clock_incidental
class FrontendBatch(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary=build_current_cli(ROOT);cls.observations=[]

    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix='frontend-batch-');self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        profiles=tempfile.TemporaryDirectory(prefix='frontend-batch-profile-');self.addCleanup(profiles.cleanup)
        self.profile=self.candidate=bound_profile(self,PROFILE,profiles.name)
        self.paths=[]
        for index in range(8):
            path=self.root/f'{index}.yaml';path.write_text('{"schema":true,"instance":1}');self.paths.append(path)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FRONTEND_BATCH_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_MULTI_INPUT_AGGREGATE_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def bounded(self,**limits):
        from test_environment_store import content_id
        profile=json.loads(self.candidate.read_text());profile.pop('profile_id');profile['limits'].update({key:str(value) for key,value in limits.items()})
        profile['profile_id']=content_id('profile',profile);self.profile=self.root/'profile.json';self.profile.write_text(json.dumps(profile))

    def call(self,paths,operation='validate-schema'):
        argv=[str(self.binary),operation,str(paths[0])]
        for path in paths[1:]:argv+=['--input',str(path)]
        argv+=['--profile',str(self.profile),'--candidate-profile','--json']
        result=subprocess.run(argv,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        return result,json.loads(result.stdout)

    def test_individually_legal_inputs_cannot_reset_invocation_schema_work(self):
        self.bounded(schema_work=12)
        for path in self.paths:
            result,_=self.call([path]);self.assertEqual(result.returncode,0,result.stdout)
        result,envelope=self.call(self.paths)
        self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],'RESOURCE_LIMIT',envelope)
        self.assertIsNone(envelope['data'])

    def succeeds(self,paths,operation='validate-schema'):
        result,envelope=self.call(paths,operation);self.assertEqual(result.returncode,0,envelope)
        return envelope['data']

    def rejects(self,paths,code='RESOURCE_LIMIT',operation='validate-schema'):
        result,envelope=self.call(paths,operation);self.assertNotEqual(result.returncode,0)
        self.assertEqual(envelope['error']['code'],code,envelope);self.assertIsNone(envelope['data'])
        return envelope['error']

    def test_batch_is_atomic_ordered_and_bound_to_each_original_input(self):
        data=self.succeeds(self.paths[:2]);self.assertFalse(data['execution_authorized']);self.assertFalse(data['apply_authorized'])
        self.assertEqual(data['normalized_definition'],'NOT_CREATED');self.assertEqual(data['admission']['inputs'],2)
        self.assertEqual(data['admission']['events_used'],20);self.assertEqual(data['admission']['nodes_used'],6)
        self.assertEqual(data['admission']['decoded_scalar_bytes_used'],38)
        for index,result in enumerate(data['results']):
            self.assertEqual(result['input_index'],index);self.assertEqual(result['source_sha256'],'sha256:'+hashlib.sha256(self.paths[index].read_bytes()).hexdigest())
            self.assertEqual(result['report']['instance'],{'tag':'int','decimal':'1'})

    def test_aggregate_source_framing_exact_limit_and_one_more_input(self):
        encoded=4+sum(4+path.stat().st_size for path in self.paths[:2]);self.bounded(source_bytes=encoded)
        data=self.succeeds(self.paths[:2]);self.assertEqual(data['admission']['encoded_source_bytes'],encoded)
        self.rejects(self.paths[:3])

    def test_count_admission_precedes_opening_forbidden_extra_input(self):
        self.bounded(query_rows=2);fifo=self.root/'forbidden-input.fifo';os.mkfifo(fifo)
        self.rejects([*self.paths[:2],fifo])

    def test_event_and_node_allowances_are_not_refilled_per_item(self):
        for limits in (dict(source_tokens=15),dict(graph_nodes=4)):
            with self.subTest(limits=limits):
                self.bounded(**limits);self.succeeds([self.paths[0]]);self.rejects(self.paths[:2])

    def test_parser_work_and_response_budgets_are_shared(self):
        for limits in (dict(parser_work=1000),dict(query_bytes=800)):
            with self.subTest(limits=limits):
                self.bounded(**limits);self.succeeds([self.paths[0]]);self.rejects(self.paths)

    def test_decoded_scalar_bytes_are_shared(self):
        for path in self.paths:path.write_text(json.dumps({'schema':{'type':'string'},'instance':'a'*80}))
        self.bounded(inline_value_bytes=256);self.succeeds([self.paths[0]]);self.rejects(self.paths[:3])

    def test_logical_retained_bytes_exact_then_over_without_refund(self):
        data=self.succeeds(self.paths[:2]);initial=int(json.loads(self.candidate.read_text())['limits']['metadata_document_bytes'])
        cost=initial-data['admission']['retained_bytes_remaining'];self.assertGreater(cost,0)
        self.bounded(metadata_document_bytes=cost,inline_value_bytes=cost)
        self.succeeds(self.paths[:2]);self.rejects(self.paths[:3])

    def test_late_failure_returns_only_error_with_the_correct_input_source(self):
        self.paths[1].write_text('{"schema":{"type":"integer"},"instance":"bad"}')
        error=self.rejects(self.paths[:2],'SCHEMA_TYPE_MISMATCH')
        self.assertEqual(error['details']['input_index'],1);self.assertEqual(error['details']['source_path'],str(self.paths[1]))
        self.assertEqual(error['details']['source_sha256'],'sha256:'+hashlib.sha256(self.paths[1].read_bytes()).hexdigest())
        source=self.paths[1].read_bytes();span=next(span for span in error['source_spans'] if span['role']=='INSTANCE')
        self.assertEqual(source[span['start_byte']:span['end_byte']],b'"bad"')
        from jsonschema import Draft202012Validator
        # The same extended command-error contract applies to batch failures.
        _,envelope=self.call(self.paths[:2]);Draft202012Validator(json.loads((ROOT/'schemas/command-result.schema.json').read_text())).validate(envelope)

    def test_yaml_structure_and_required_validators_stay_passive_in_every_item(self):
        validator='validator:sha256:'+'a'*64
        for path in self.paths[:2]:path.write_text('schema_version: 1\ndag_id: report\nsteps:\n  report:\n    python: unavailable.module:generate\n    required_validator_ids: ['+validator+']\n')
        data=self.succeeds(self.paths[:2],'validate-yaml')
        for item in data['results']:
            self.assertEqual(item['report']['structure']['required_validators'][0]['status'],'NOT_RUN');self.assertFalse(item['report']['apply_authorized'])

    def test_empty_and_invalid_utf8_inputs_do_not_publish_earlier_success(self):
        self.paths[1].write_text('');self.rejects(self.paths[:2],'BATCH_EMPTY_FRAME')
        self.paths[1].write_bytes(b'key: \xff\n');self.rejects(self.paths[:2],'INVALID_UTF8')

    def test_actual_batch_uses_one_supervised_helper_and_no_post_ready_access(self):
        import sys
        sys.path.insert(0,str(ROOT/'tools'))
        from frontend_faults import observe
        protected=self.root/'protected';protected.mkdir();canary=protected/'canary';canary.write_text('FAKE_CANARY')
        self.paths[1].write_text(json.dumps({'schema':{'$ref':canary.as_uri()},'instance':1}))
        argv=[str(self.binary),'validate-schema',str(self.paths[0]),'--input',str(self.paths[1]),'--profile',str(self.candidate),'--candidate-profile','--json']
        descriptors=set(os.listdir('/proc/self/fd'))
        report=observe(argv,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},protected_root=protected)
        self.observations.append(dict(case=self.id(),batch_access_observation=report))
        self.assertEqual(report['status'],'OBSERVED',report);self.assertEqual(report['access']['violations'],[])
        self.assertEqual(set(os.listdir('/proc/self/fd')),descriptors);self.assertTrue(report['access']['complete'])
        self.assertEqual(report['helper_input_body_bytes'],4+sum(4+path.stat().st_size for path in self.paths[:2]))
        self.assertEqual(sum(row['role']=='HELPER' for row in report['execs']),1)
        self.assertTrue(report['native_parent_control_eof']);self.assertTrue(report['native_parent_reaps'])
        self.assertTrue(report['cleanup']['all_known_terminal']);self.assertTrue(all(report['cleanup']['pidfd_dead'].values()));self.assertTrue(all(report['cleanup']['processes_absent'].values()))
        self.assertTrue(report['cleanup']['output_eof'])
        self.assertEqual(json.loads(report['stdout'])['error']['code'],'SCHEMA_REMOTE_REFERENCE_FORBIDDEN')
        self.assertEqual(canary.read_text(),'FAKE_CANARY')

    def private_helper(self):
        profile=json.loads(self.candidate.read_text())['limits'];keys=['source_bytes','source_depth','source_tokens','map_key_bytes','inline_value_bytes','parser_work','integer_digits','metadata_document_bytes','graph_nodes']
        numbers=[profile[key] for key in keys]+['10000',profile['parser_cpu_ms'],profile['parser_memory_bytes'],profile['schema_work'],profile['query_rows']]
        control,peer=socket.socketpair()
        with self.binary.open('rb') as image:
            child=subprocess.Popen([str(self.binary),'__frontend_helper',str(os.getpid()),'schema-batch',*numbers],stdin=image,stdout=peer,stderr=subprocess.DEVNULL,env={})
        peer.close();handle=os.pidfd_open(child.pid)
        def cleanup():
            if child.poll() is None:child.kill()
            child.wait();control.close();os.close(handle)
        self.addCleanup(cleanup);self.assertEqual(self.receive(control,5),b'YAML1')
        return child,control,handle

    @staticmethod
    def receive(control,length):
        result=bytearray()
        while len(result)<length:
            part=control.recv(length-len(result))
            if not part:raise AssertionError('Truncated private response')
            result.extend(part)
        return bytes(result)

    def test_huge_outer_length_refuses_before_withheld_body_or_eof(self):
        child,control,handle=self.private_helper();control.sendall((2**32-1).to_bytes(4,'big'))
        self.assertEqual(control.recv(1),b'');self.assertEqual(child.wait(),125)
        self.assertTrue(select.select([handle],[],[],0)[0])
        self.observations.append(dict(case=self.id(),helper_pid=child.pid,announced_outer_length=2**32-1,body_sent=False,write_half_kept_open=True,exit_code=child.returncode,pidfd_dead=True,output_eof=True))

    def test_huge_item_count_refuses_without_any_item_header_or_body(self):
        child,control,handle=self.private_helper();control.sendall((4).to_bytes(4,'big')+(2**32-1).to_bytes(4,'big'))
        header=self.receive(control,5);self.assertEqual(header[0],2)
        size=int.from_bytes(self.receive(control,4),'big');self.assertLessEqual(size,10000)
        report=json.loads(self.receive(control,size));self.assertEqual(report['error']['code'],'RESOURCE_LIMIT')
        self.assertEqual(report['error']['admission_phase'],'ITEM_COUNT_BEFORE_PARSE')
        self.assertEqual(control.recv(1),b'');self.assertEqual(child.wait(),0);self.assertTrue(select.select([handle],[],[],0)[0])
        self.observations.append(dict(case=self.id(),helper_pid=child.pid,announced_count=2**32-1,item_headers_sent=False,write_half_kept_open=True,report=report,exit_code=child.returncode,pidfd_dead=True,output_eof=True))
