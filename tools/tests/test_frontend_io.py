"""Public native passive inputs: actual syscall/canary observations."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import socket
import sys
import tempfile
import unittest
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools'))
from frontend_faults import observe
from wall_clock_profile import bound_profile, wall_clock_incidental
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


# Detector oracles, not elapsed time: bind the candidate with only its
# wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class FrontendIO(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli','--bin', 'rflow'],cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if build.returncode:raise AssertionError(build.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/rflow';cls.observations=[]

    def setUp(self):
        temporary=tempfile.TemporaryDirectory(prefix='frontend-io-',dir=ROOT/'target');self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name);self.protected=self.root/'protected';self.protected.mkdir()
        self.profile=bound_profile(self,PROFILE,self.root)
        self.canary=self.protected/'canary';self.canary.write_text('SCOPED_FAKE_CANARY')
        self.marker=self.protected/'escaped-marker';self.fifo=self.protected/'credential.fifo';os.mkfifo(self.fifo)
        self.listener=socket.socket();self.addCleanup(self.listener.close)
        self.listener.bind(('127.0.0.1',0));self.listener.listen();self.listener.setblocking(False)
        # Verify the listener and marker independently before subject observation.
        connection=socket.create_connection(self.listener.getsockname());accepted,_=self.listener.accept();accepted.close();connection.close()
        self.marker.write_text('positive');self.assertEqual(self.marker.read_text(),'positive');self.marker.unlink()
        self.source=self.root/'input.yaml'

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FRONTEND_IO_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='PUBLIC_FRONTEND_SYSCALL_CANARY_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def test_public_file_reference_reaches_its_gate_without_access_attempts(self):
        self.native_case('actual-file-ref','validate-schema',json.dumps(dict(schema={'$ref':self.canary.as_uri()},instance=1)),'SCHEMA_REMOTE_REFERENCE_FORBIDDEN')

    def environment(self):return {'PATH':'/nonexistent','HOME':str(self.root),'AWS_CONFIG_FILE':str(self.fifo),'GOOGLE_APPLICATION_CREDENTIALS':str(self.fifo)}

    def untouched(self):
        self.assertEqual(self.canary.read_text(),'SCOPED_FAKE_CANARY');self.assertFalse(self.marker.exists())
        try:connection,_=self.listener.accept()
        except BlockingIOError:pass
        else:connection.close();self.fail('Unexpected subject contact with host listener')

    def clean(self,report):
        cleanup=report['cleanup'];self.assertTrue(cleanup['all_known_terminal'],report);self.assertTrue(cleanup['output_eof'],report)
        self.assertTrue(all(cleanup['pidfd_dead'].values()));self.assertTrue(all(cleanup['processes_absent'].values()))

    def native_case(self,name,operation,source,error=None):
        self.source.write_text(source);before=self.source.read_bytes();descriptors=set(os.listdir('/proc/self/fd'))
        argv=[str(self.binary),operation,str(self.source),'--profile',str(self.profile),'--candidate-profile','--json']
        report=observe(argv,cwd=self.root,env=self.environment(),protected_root=self.protected)
        self.observations.append(dict(case=self.id(),fixture=name,source_sha256=hashlib.sha256(before).hexdigest(),source_bytes=len(before),report=report))
        self.assertEqual(set(os.listdir('/proc/self/fd')),descriptors);self.clean(report);self.untouched();self.assertEqual(self.source.read_bytes(),before)
        self.assertEqual(report['status'],'OBSERVED',report)
        envelope=json.loads(report['stdout'])
        if error is None:self.assertEqual(report['root_exit_code'],0,envelope);self.assertIsNone(envelope['error'])
        else:self.assertNotEqual(report['root_exit_code'],0);self.assertEqual(envelope['error']['code'],error,envelope)
        self.assertTrue(report['access']['complete']);self.assertEqual(report['access']['violations'],[])
        for key in ('unapproved_network_or_ipc_attempts','protected_path_attempts','parser_phase_path_attempts','forbidden_process_attempts','secondary_exec_attempts','indirect_attempts'):self.assertEqual(report['access'][key],0)
        self.assertGreater(report['access']['allowed_parent_ipc_entries'],0)
        self.assertTrue(any(row['role']=='ROOT' and row['syscall'] in {'open','openat','openat2'} and row['resolved_local']==str(self.source) for row in report['access']['paths']))
        self.assertEqual(report['helper_input_bytes_declared'],self.source.stat().st_size)
        self.assertEqual(report['helper_input_body_bytes'],self.source.stat().st_size)
        return envelope

    def test_public_schema_and_yaml_corpus_has_no_forbidden_attempts(self):
        port=self.listener.getsockname()[1];validator='validator:sha256:'+'a'*64
        schemas=[
            ('integer',{'schema':{'type':'integer'},'instance':7},None),
            ('exact-integer',{'schema':{'type':'integer','minimum':9007199254740993},'instance':9007199254740993},None),
            ('bool-not-integer',{'schema':{'type':'integer'},'instance':True},'SCHEMA_TYPE_MISMATCH'),
            ('false-schema',{'schema':False,'instance':None},'SCHEMA_FALSE'),
            ('enum-mismatch',{'schema':{'enum':[1]},'instance':2},'SCHEMA_ENUM_MISMATCH'),
            ('local-ref',{'schema':{'$defs':{'item':{'type':'integer'}},'$ref':'#/$defs/item'},'instance':1},None),
            ('local-cycle',{'schema':{'$defs':{'item':{'$ref':'#/$defs/item'}},'$ref':'#/$defs/item'},'instance':1},'SCHEMA_REFERENCE_CYCLE'),
            ('actual-http-ref',{'schema':{'$ref':f'http://127.0.0.1:{port}/schema'},'instance':1},'SCHEMA_REMOTE_REFERENCE_FORBIDDEN'),
            ('dns-ref',{'schema':{'$ref':'http://schema-canary.invalid/definition'},'instance':1},'SCHEMA_REMOTE_REFERENCE_FORBIDDEN'),
            ('credential-fifo-ref',{'schema':{'$ref':self.fifo.as_uri()},'instance':1},'SCHEMA_REMOTE_REFERENCE_FORBIDDEN'),
            ('unknown-assertion',{'schema':{'type':'string','pattern':'x'},'instance':'x'},'UNSUPPORTED_SCHEMA_KEYWORD'),
            ('unused-remote-def',{'schema':{'$defs':{'bad':{'$ref':self.canary.as_uri()}},'type':'integer'},'instance':1},'SCHEMA_REMOTE_REFERENCE_FORBIDDEN'),
            ('annotation-is-data',{'schema':{'type':'integer','default':self.canary.as_uri()},'instance':1},None),
            ('required-validator',{'schema':{'type':'integer'},'instance':1,'required_validator_ids':[validator]},None)]
        for name,request,error in schemas:
            with self.subTest(fixture=name):
                envelope=self.native_case(name,'validate-schema',json.dumps(request),error)
                if name=='required-validator':self.assertEqual(envelope['data']['required_validators'][0]['status'],'NOT_RUN');self.assertFalse(envelope['data']['apply_authorized'])
        valid='schema_version: 1\ndag_id: report\nsteps: {report: {python: unavailable.module:generate}}\n'
        yamls=[('valid-steps',valid,None),('duplicate','key: 1\nkey: 2\n','YAML_DUPLICATE_KEY'),('alias','key: &node [*node]\n','YAML_REFERENCE_FORBIDDEN'),('merge','<<: {key: 1}\n','YAML_MERGE_FORBIDDEN'),('multiple','key: 1\n---\nkey: 2\n','YAML_MULTIPLE_DOCUMENTS'),('object-tag','key: !!python/object/apply:os.system ["touch '+str(self.marker)+'"]\n','YAML_TAG_FORBIDDEN'),('include-fifo','key: !include '+str(self.fifo)+'\n','YAML_TAG_FORBIDDEN'),('unknown-http-include',valid+f'include: http://127.0.0.1:{port}/source\n','YAML_UNKNOWN_FIELD'),('ambiguous','key: yes\n','YAML_AMBIGUOUS_SCALAR'),('nonfinite','key: .inf\n','YAML_NONFINITE_SCALAR'),('unknown-version',valid.replace('schema_version: 1','schema_version: 2'),'UNSUPPORTED_YAML_SCHEMA_VERSION')]
        for name,source,error in yamls:
            with self.subTest(fixture=name):self.native_case(name,'validate-yaml',source,error)

    def reference(self,name,code,reason,role='REFERENCE'):
        descriptors=set(os.listdir('/proc/self/fd'))
        report=observe([sys.executable,'-B','-I','-S','-c',code],cwd=self.root,env=self.environment(),protected_root=self.protected,subject_kind='REFERENCE_PROBE')
        self.observations.append(dict(case=self.id(),fixture=name,report=report));self.clean(report);self.untouched()
        self.assertEqual(set(os.listdir('/proc/self/fd')),descriptors)
        self.assertEqual(report['status'],'REJECTED',report);self.assertEqual(report['error'],'FORBIDDEN_ACCESS_ENTRY:'+reason,report)
        self.assertEqual(report['intervention'],'KILLED_BEFORE_SYSCALL_EXECUTION');self.assertEqual(report['root_exit_code'],-9)
        self.assertEqual(report['access']['violations'][0]['role'],role);self.assertIn('NOT_NATIVE_QUALIFICATION',report['scope'])

    def test_same_detector_catches_real_network_file_fifo_process_and_exec_attempts(self):
        port=self.listener.getsockname()[1]
        cases=[('http-initiation',f'import socket;socket.create_connection(("127.0.0.1",{port}),.25)','UNAPPROVED_NETWORK_OR_IPC_ENTRY'),('dns-initiation','import socket;socket.getaddrinfo("schema-canary.invalid",80)','UNAPPROVED_NETWORK_OR_IPC_ENTRY'),('canary-read',f'import os;os.open({str(self.canary)!r},os.O_RDONLY)','PROTECTED_PATH_ENTRY'),('marker-write',f'import os;os.open({str(self.marker)!r},os.O_WRONLY|os.O_CREAT,0o600)','PROTECTED_PATH_ENTRY'),('credential-fifo',f'import os;os.open({str(self.fifo)!r},os.O_RDONLY)','PROTECTED_PATH_ENTRY'),('fork','import os;os.fork()','UNAPPROVED_PROCESS_ENTRY'),('secondary-exec',f'import os;os.execv({sys.executable!r},[{sys.executable!r},"-I","-S","-c","pass"])','SECONDARY_EXEC_ENTRY')]
        for name,code,reason in cases:
            with self.subTest(fixture=name):self.reference(name,code,reason)

    def test_protected_canary_aliases_do_not_bypass_the_shared_detector(self):
        for kind in ('hardlink','symlink'):
            alias=self.root/('alias-'+kind)
            if kind=='hardlink':os.link(self.canary,alias)
            else:alias.symlink_to(self.canary)
            with self.subTest(kind=kind):self.reference(kind+'-read',f'import os;os.open({str(alias)!r},os.O_RDONLY)','PROTECTED_PATH_ENTRY')
        (self.protected/'subdir').mkdir();link=self.root/'directory-link';link.symlink_to(self.protected/'subdir',target_is_directory=True)
        traversal=str(link)+'/../canary'
        self.reference('symlink-dotdot-read',f'import os;os.open({traversal!r},os.O_RDONLY)','PROTECTED_PATH_ENTRY')

    def test_shared_detector_checks_destination_operands_before_file_mutation(self):
        ordinary=self.root/'ordinary';ordinary.write_text('unchanged')
        self.reference('rename-protected-destination',f'import os;os.rename({str(ordinary)!r},{str(self.marker)!r})','PROTECTED_PATH_ENTRY')
        self.assertEqual(ordinary.read_text(),'unchanged')
        self.reference('unlink-canary',f'import os;os.unlink({str(self.canary)!r})','PROTECTED_PATH_ENTRY')

    def test_reference_control_is_not_misreported_as_native_parser_qualification(self):
        descriptors=set(os.listdir('/proc/self/fd'))
        report=observe([sys.executable,'-B','-I','-S','-c','print("reference-only")'],cwd=self.root,env=self.environment(),protected_root=self.protected,subject_kind='REFERENCE_PROBE')
        self.observations.append(dict(case=self.id(),fixture='benign-reference',report=report));self.clean(report);self.untouched()
        self.assertEqual(set(os.listdir('/proc/self/fd')),descriptors)
        self.assertEqual(report['status'],'OBSERVED',report);self.assertEqual(report['stdout'],'reference-only\n')
        self.assertIsNone(report['cut']);self.assertIsNone(report['helper_pid']);self.assertIn('NOT_NATIVE_QUALIFICATION',report['scope'])

    def test_strict_parser_phase_detects_even_unprotected_file_retrieval(self):
        ordinary=self.root/'ordinary';ordinary.write_text('ordinary-data')
        self.reference('parser-phase-file',f'import os;os.write(1,b"REFERENCE_PARSER_READY\\n");os.open({str(ordinary)!r},os.O_RDONLY)','PARSER_PHASE_PATH_ENTRY',role='REFERENCE_PARSER')
        self.assertEqual(ordinary.read_text(),'ordinary-data')
