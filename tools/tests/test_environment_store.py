"""Real metadata boundary; declared environment fixtures are not runtime qualification."""
import hashlib
import json
import os
from pathlib import Path
import select
from store_fixtures import database
import struct
import subprocess
import tempfile
import unittest
from wall_clock_profile import bound_profile, wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT/'profiles/candidates/storage-linux.json'


def content_id(domain, payload):
    body = json.dumps(payload,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
    prefix = b'localflow\0'+struct.pack('>HH',1,len(domain))+domain.encode()+struct.pack('>Q',len(body))
    return domain+':sha256:'+hashlib.sha256(prefix+body).hexdigest()


# Environment registration, resolution and corruption oracles, not elapsed time:
# each workspace binds the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py).
@wall_clock_incidental
class EnvironmentStore(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []
        env = dict(os.environ)
        build = subprocess.run(['cargo','build','--locked','--offline','-p','flow-store','--example','environment_registry',
            '-p','flow-cli','--bin', 'rflow'],cwd=ROOT,env=env,capture_output=True,text=True)
        if build.returncode: raise AssertionError('Environment registry must build: '+build.stderr)
        target = ROOT/os.environ.get('CARGO_TARGET_DIR','target')
        cls.driver = target/'debug/examples/environment_registry'
        cls.flow = target/'debug/rflow'

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_ENVIRONMENT_EVIDENCE')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT/'target'):
                raise AssertionError('Environment evidence must remain inside target')
            with Path(destination).open('x',encoding='utf-8') as stream:
                json.dump({'scope':'ENVIRONMENT_METADATA_ONLY','observations':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='environment-store-',dir=ROOT/'target')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.workspace = self.root/'workspace'
        self.input = self.root/'input.json'
        self.profile = bound_profile(self, PROFILE, self.root)
        init = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True)
        self.assertEqual(init.returncode,0,init.stdout+init.stderr)
        payload = {'interpreter_identity':content_id('fingerprint',{'fixture':'declared interpreter identity'}),
            'interpreter_digest':'sha256:'+hashlib.sha256(b'declared interpreter fixture').hexdigest(),
            'abi':'fixture-abi','platform_profile_id':json.loads(self.profile.read_text())['profile_id'],
            'dependency_files':[{'path':'requirements.lock','digest':'sha256:'+hashlib.sha256(b'lock fixture').hexdigest(),
                'size_bytes':'12','role':'LOCK'}], 'editable_source_ids':[], 'relevant_context_fields':['logical_date'],
            'preparation':{'tag':'map','entries':{}},'closure_status':'OPAQUE_NONCACHEABLE'}
        self.record = {'schema_version':1,'record_type':'environment','record_id':content_id('environment',payload),'payload':payload}

    def call(self, mode, value, intent='b'):
        self.input.write_text(json.dumps(value))
        result = subprocess.run([str(self.driver),mode,str(self.workspace),str(self.profile),'command:r128:'+intent*32,str(self.input)],
            capture_output=True,text=True)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def selection(self, record=None):
        record = record or self.record
        return dict(environment_id=record['record_id'], **{key:record['payload'][key]
            for key in ('interpreter_identity','interpreter_digest','abi')})

    def test_register_resolve_and_same_intent_replay_preserve_record(self):
        first = self.call('register',self.record)
        self.assertEqual(first.returncode,0,first.stderr)
        replay = self.call('register',self.record)
        self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(json.loads(first.stdout),json.loads(replay.stdout))
        resolved = self.call('resolve',self.selection())
        self.assertEqual(resolved.returncode,0,resolved.stderr)
        self.assertEqual(json.loads(resolved.stdout),self.record)
        duplicate = self.call('register',self.record,'c')
        self.assertEqual(duplicate.returncode,0,duplicate.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='environment'").fetchone()[0],1)
            self.assertEqual(connection.execute('SELECT record_count FROM workspace_header').fetchone()[0],5)
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)

    def test_changed_selected_interpreter_or_abi_cannot_resolve_old_environment(self):
        self.assertEqual(self.call('register',self.record).returncode,0)
        for field,changed in [('interpreter_identity',content_id('fingerprint',{'different':'fixture'})),
                              ('interpreter_digest','sha256:'+'0'*64),('abi','different-abi')]:
            with self.subTest(field=field):
                selected = self.selection(); selected[field] = changed
                result = self.call('resolve',selected)
                self.assertNotEqual(result.returncode,0)
                self.assertIn('ENVIRONMENT_MISMATCH',result.stderr)
        missing = self.selection(); missing['environment_id'] = 'environment:sha256:'+'0'*64
        result = self.call('resolve',missing)
        self.assertIn('ENVIRONMENT_NOT_FOUND',result.stderr)

    def test_schema_hash_profile_and_stale_owner_fail_before_registration(self):
        variants = []
        for name in ('integer-size','extra-field','future-version','bad-blob-digest','wrong-record-id','wrong-profile','duplicate-path','batch-bytes'):
            record = json.loads(json.dumps(self.record))
            if name == 'integer-size': record['payload']['dependency_files'][0]['size_bytes'] = 12
            elif name == 'extra-field': record['payload']['unknown'] = True
            elif name == 'future-version': record['schema_version'] = 2
            elif name == 'bad-blob-digest': record['payload']['interpreter_digest'] = 'sha256:'+'G'*64
            elif name == 'wrong-profile': record['payload']['platform_profile_id'] = 'profile:sha256:'+'0'*64
            elif name == 'duplicate-path': record['payload']['dependency_files'].append(dict(record['payload']['dependency_files'][0]))
            elif name == 'batch-bytes': record['payload']['preparation'] = {'tag':'text','value':'x'*40000}
            record['record_id'] = content_id('environment',record['payload'])
            if name == 'wrong-record-id': record['record_id'] = 'environment:sha256:'+'0'*64
            variants.append((name,record))
        for name,record in variants:
            with self.subTest(name=name):
                result = self.call('register',record)
                self.assertNotEqual(result.returncode,0,result.stdout)
                if name == 'batch-bytes': self.assertIn('RESOURCE_LIMIT',result.stderr)
        stale = self.call('register-stale',self.record)
        self.assertIn('STALE_OWNER',stale.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='environment'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='ENVIRONMENT_REGISTERED'").fetchone()[0],0)

    def test_changed_declared_dependency_digest_changes_identity_and_collides_with_intent(self):
        original = self.call('register',self.record)
        self.assertEqual(original.returncode,0,original.stderr)
        changed = json.loads(json.dumps(self.record))
        changed['payload']['dependency_files'][0]['digest'] = 'sha256:'+hashlib.sha256(b'new contents').hexdigest()
        invalid = self.call('register',changed,'c')
        self.assertIn('IDENTITY_MISMATCH',invalid.stderr)
        changed['record_id'] = content_id('environment',changed['payload'])
        collision = self.call('register',changed)
        self.assertIn('INTENT_COLLISION',collision.stderr)
        self.assertNotEqual(changed['record_id'],self.record['record_id'])
        registered = self.call('register',changed,'c')
        self.assertEqual(registered.returncode,0,registered.stderr)

    def test_missing_closure_is_retained_for_inspection_but_not_resolved(self):
        self.record['payload']['closure_status'] = 'MISSING'
        self.record['record_id'] = content_id('environment',self.record['payload'])
        result = self.call('register',self.record)
        self.assertEqual(result.returncode,0,result.stderr)
        resolved = self.call('resolve',self.selection())
        self.assertIn('ENVIRONMENT_UNAVAILABLE',resolved.stderr)

    def test_lost_registration_ack_replays_once_after_actual_owner_death(self):
        self.input.write_text(json.dumps(self.record))
        process = subprocess.Popen([str(self.driver),'register-drop-ack',str(self.workspace),str(self.profile),
            'command:r128:'+'b'*32,str(self.input)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line = process.stdout.readline()
        self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        self.assertEqual(json.loads(line)['ready'],'ENVIRONMENT_COMMITTED')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            original = json.loads(connection.execute('SELECT receipt_body FROM intents WHERE intent_id=?',('command:r128:'+'b'*32,)).fetchone()[0])
        process.kill(); process.wait()
        self.observations.append({'case':self.id(),'event':'owner_killed_after_registration_commit',
            'pid':process.pid,'wait_return_code':process.returncode,'original_receipt':original})
        replay = self.call('register',self.record)
        self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(json.loads(replay.stdout),original)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='ENVIRONMENT_REGISTERED'").fetchone()[0],1)

    def test_creation_fact_and_body_corruption_are_not_resolved(self):
        self.assertEqual(self.call('register',self.record).returncode,0)
        with database(self.workspace/'metadata.sqlite') as connection:
            sequence = connection.execute("SELECT created_sequence FROM records WHERE domain='environment'").fetchone()[0]
            fact_digest = connection.execute('SELECT body_digest FROM facts WHERE sequence=?',(sequence,)).fetchone()[0]
        for variant in ('wrong-created-sequence','corrupt-fact-digest','corrupt-body-digest'):
            with self.subTest(variant=variant):
                with database(self.workspace/'metadata.sqlite') as connection:
                    if variant == 'wrong-created-sequence': connection.execute("UPDATE records SET created_sequence=1 WHERE domain='environment'")
                    elif variant == 'corrupt-fact-digest': connection.execute('UPDATE facts SET body_digest=? WHERE sequence=?',('sha256:'+'0'*64,sequence))
                    else: connection.execute("UPDATE records SET body_digest=? WHERE domain='environment'",('sha256:'+'0'*64,))
                result = self.call('resolve',self.selection())
                self.assertNotEqual(result.returncode,0)
                self.assertIn('CORRUPT_STORE',result.stderr)
                repeated = self.call('register',self.record,'c')
                self.assertNotEqual(repeated.returncode,0)
                self.assertIn('CORRUPT_STORE',repeated.stderr)
                payload_bytes = json.dumps(self.record['payload'],sort_keys=True,separators=(',',':')).encode()
                with database(self.workspace/'metadata.sqlite') as connection:
                    connection.execute("UPDATE records SET created_sequence=?,body_digest=? WHERE domain='environment'",(sequence,'sha256:'+hashlib.sha256(payload_bytes).hexdigest()))
                    connection.execute('UPDATE facts SET body_digest=? WHERE sequence=?',(fact_digest,sequence))

    def test_corrupt_record_metadata_cannot_be_reregistered_under_a_new_intent(self):
        self.assertEqual(self.call('register',self.record).returncode,0)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute("UPDATE records SET domain='definition' WHERE domain='environment'")
        result = self.call('register',self.record,'c')
        self.assertNotEqual(result.returncode,0)
        self.assertIn('CORRUPT_STORE',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='ENVIRONMENT_REGISTERED'").fetchone()[0],1)

    def test_oversized_persisted_environment_body_rejects_before_decode(self):
        self.assertEqual(self.call('register',self.record).returncode,0)
        profile = json.loads(self.profile.read_text())['limits']
        cap = int(profile['metadata_document_bytes'])
        query_cap = int(profile['query_bytes'])
        with database(self.workspace/'metadata.sqlite') as connection:
            original = connection.execute("SELECT canonical_body,body_digest FROM records WHERE domain='environment'").fetchone()

        def image():
            with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
                return {table: connection.execute(f'SELECT * FROM {table} ORDER BY rowid').fetchall()
                        for table in ('workspace_header','records','facts','intents','read_projection_versions','launches')}

        large_payload = dict(self.record['payload'], preparation={'tag':'text','value':'x'*cap})
        valid_json = json.dumps(large_payload,sort_keys=True,separators=(',',':')).encode()
        for name,raw,expected in (
            ('within-metadata-malformed', b'x'*(query_cap+1), 'CORRUPT_STORE'),
            ('over-metadata-malformed', b'x'*(cap+1), 'RESOURCE_LIMIT'),
            ('over-metadata-json-shape', valid_json, 'RESOURCE_LIMIT'),
        ):
            with self.subTest(boundary=name):
                # No resolver query has run: opening, fencing and acquisition
                # happen against the intact native registration, not a bypass.
                self.input.write_text(json.dumps(self.selection()))
                process = subprocess.Popen([str(self.driver),'resolve-open',str(self.workspace),str(self.profile),
                    'command:r128:'+'b'*32,str(self.input)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                def cleanup(process=process):
                    if process.poll() is None: process.kill()
                    process.communicate()
                self.addCleanup(cleanup)
                self.assertTrue(select.select([process.stdout],[],[])[0])
                self.assertEqual(json.loads(process.stdout.readline()),{'ready':'ENVIRONMENT_STORE_OPEN'})
                try:
                    with database(self.workspace/'metadata.sqlite') as connection:
                        connection.execute("UPDATE records SET canonical_body=?,body_digest=? WHERE domain='environment'",
                            (raw,'sha256:'+hashlib.sha256(raw).hexdigest()))
                    before = image()
                    output,error = process.communicate(input='release\n')
                    self.assertNotEqual(process.returncode,0,output)
                    self.assertEqual(error.strip(),expected)
                    self.assertEqual(image(),before)
                    self.observations.append({'case':self.id(),'boundary':name,'raw_bytes':len(raw),
                        'metadata_cap':cap,'query_response_cap':query_cap,'expected':expected,
                        'stdout':output,'stderr':error,'exit_code':process.returncode,'no_mutation_after_open':True})
                finally:
                    with database(self.workspace/'metadata.sqlite') as connection:
                        connection.execute("UPDATE records SET canonical_body=?,body_digest=? WHERE domain='environment'",original)
                restored = self.call('resolve',self.selection())
                self.assertEqual(restored.returncode,0,restored.stderr)
                self.assertEqual(json.loads(restored.stdout),self.record)
        resolved = self.call('resolve',self.selection())
        self.assertEqual(resolved.returncode,0,resolved.stderr)
        self.assertEqual(json.loads(resolved.stdout),self.record)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)
