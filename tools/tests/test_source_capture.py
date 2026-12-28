"""Actual retained UTF-8 bytes and source-map joins; never compiler authorization."""
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import unittest
from store_fixtures import database
from test_environment_store import content_id, PROFILE
from wall_clock_profile import bound_profile, wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


# Capture and recovery oracles, not elapsed time: bind the candidate with only
# its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class SourceCapture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []
        build = subprocess.run(['cargo','build','--locked','--offline','-p','flow-store','--example','source_capture',
            '--example','plan_context','-p','flow-cli','--bin', 'rflow'],cwd=ROOT,
            env=dict(os.environ),capture_output=True,text=True)
        if build.returncode: raise AssertionError('Source capture must build: '+build.stderr)
        target = ROOT/os.environ.get('CARGO_TARGET_DIR','target')
        cls.driver = target/'debug/examples/source_capture'
        cls.plan = target/'debug/examples/plan_context'
        cls.flow = target/'debug/rflow'

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_SOURCE_EVIDENCE')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT/'target'): raise AssertionError('Evidence path')
            with Path(destination).open('x') as stream:
                json.dump({'scope':'RETAINED_SOURCE_BYTES_NOT_COMPILER_AUTHORITY','observations':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='source-capture-',dir=ROOT/'target')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name); self.workspace = self.root/'workspace'; self.input = self.root/'input.json'
        self.profile=bound_profile(self,PROFILE,self.root)
        self.source = self.root/'input.py'; self.marker = self.root/'must-not-run'
        self.original = ('# é\nfrom pathlib import Path\nPath('+repr(str(self.marker))+').write_text("executed")\n').encode()
        self.source.write_bytes(self.original)
        init = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True)
        self.assertEqual(init.returncode,0,init.stdout+init.stderr)
        self.config = {'source_path':str(self.source),'language':'python','capture_policy_id':'policy:sha256:'+'8'*64}

    def argv(self, mode, intent='b'):
        return [str(self.driver),mode,str(self.workspace),str(self.profile),'command:r128:'+intent*32,str(self.input)]

    def call(self, mode, value=None, intent='b'):
        self.input.write_text(json.dumps(value or self.config))
        result = subprocess.run(self.argv(mode,intent),capture_output=True,text=True)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def paused(self, mode):
        self.input.write_text(json.dumps(self.config))
        process = subprocess.Popen(self.argv(mode),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
            self.observations.append({'case':self.id(),'event':'source_owner_reaped','pid':process.pid,'returncode':process.returncode})
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line = process.stdout.readline()
        self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        ready = json.loads(line)
        self.observations.append({'case':self.id(),'mode':mode,'owner_pid':process.pid,'ready':ready})
        return process,ready

    def blob(self, record):
        return self.workspace/('source-'+record['payload']['original_digest'].split(':')[1]+'.utf8')

    def test_exact_bytes_are_retained_before_reference_and_never_imported(self):
        result = self.call('capture'); self.assertEqual(result.returncode,0,result.stderr)
        data = json.loads(result.stdout); record = data['record']
        self.assertEqual(record['payload']['original_digest'],'sha256:'+hashlib.sha256(self.original).hexdigest())
        self.assertEqual(record['payload']['byte_count'],str(len(self.original)))
        self.assertEqual(record['payload']['source_blob'],record['payload']['original_digest'])
        self.assertEqual(record['record_id'],content_id('source_snapshot',record['payload']))
        self.assertEqual(self.blob(record).read_bytes(),self.original)
        self.assertEqual(self.blob(record).stat().st_mode & 0o777,0o600)
        self.assertFalse(self.marker.exists())
        replay = self.call('capture'); self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(json.loads(replay.stdout),data)
        pending = self.workspace/'source.capture.pending'; pending.write_bytes(b'unrelated partial'); pending.chmod(0o600)
        replay = self.call('capture'); self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(pending.read_bytes(),b'unrelated partial')

    def test_changing_original_after_buffer_capture_does_not_change_consumed_bytes(self):
        process,_ = self.paused('after-buffer')
        self.source.write_bytes(b'changed after capture\n')
        output,error = process.communicate(input='release\n')
        self.assertEqual(process.returncode,0,error)
        record = json.loads(output)['record']
        self.assertEqual(self.blob(record).read_bytes(),self.original)
        self.observations.append({'case':self.id(),'event':'captured_buffer_retained','record':record,
            'observed_blob_digest':'sha256:'+hashlib.sha256(self.blob(record).read_bytes()).hexdigest()})
        self.assertFalse(self.marker.exists())

    def test_durable_intent_rejects_changed_request_after_owner_death(self):
        process,_ = self.paused('after-intent')
        process.kill(); process.wait()
        self.source.write_bytes(b'different source\n')
        changed = self.call('capture')
        self.assertIn('INTENT_COLLISION',changed.stderr)
        self.source.write_bytes(self.original)
        retried = self.call('capture'); self.assertEqual(retried.returncode,0,retried.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='SOURCE_CAPTURE_INTENDED'").fetchone()[0],1)

    def test_owner_death_after_install_recovers_without_duplicate_payload_or_fact(self):
        process,ready = self.paused('after-install')
        self.assertEqual(ready['state'],'SOURCE_INSTALLED')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='source_snapshot'").fetchone()[0],0)
        process.kill(); process.wait()
        replay = self.call('capture'); self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(len(list(self.workspace.glob('source-*.utf8'))),1)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='SOURCE_SNAPSHOT_REGISTERED'").fetchone()[0],1)

    def test_metadata_commit_cannot_precede_byte_installation(self):
        result = self.call('commit-before-install')
        self.assertIn('SOURCE_NOT_INSTALLED',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='source_snapshot'").fetchone()[0],0)
        self.assertFalse(list(self.workspace.glob('source-*.utf8')))
        self.assertEqual(self.call('capture').returncode,0)

    def test_lost_commit_ack_returns_original_receipt(self):
        process,_ = self.paused('after-commit')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            receipt = json.loads(connection.execute('SELECT receipt_body FROM intents WHERE intent_id=?',('command:r128:'+'b'*32,)).fetchone()[0])
        process.kill(); process.wait()
        replay = self.call('capture'); self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['receipt'],receipt)

    def test_invalid_utf8_oversize_and_incomplete_staging_do_not_create_references(self):
        for raw,code in [(b'\xff','INVALID_SOURCE_ENCODING'),(b'x'*1025,'RESOURCE_LIMIT')]:
            self.source.write_bytes(raw)
            result = self.call('capture'); self.assertIn(code,result.stderr)
        self.source.write_bytes(self.original)
        pending = self.workspace/'source.capture.pending'; pending.write_bytes(b'partial'); pending.chmod(0o600)
        result = self.call('capture'); self.assertIn('INCOMPLETE_SOURCE_CAPTURE',result.stderr)
        self.assertEqual(pending.read_bytes(),b'partial')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='source_snapshot'").fetchone()[0],0)

    def make_map(self, source_id, pointer='/dag_id', start='0'):
        payload = {'source_snapshot_ids':[source_id],'entries':[{'semantic_pointer':pointer,'span':{
            'source_id':source_id,'byte_start':start,'byte_end':str(len(self.original)),
            'line':'1','column':'1','expansion_sites':[]}}]}
        return {'schema_version':1,'record_type':'source_map','record_id':content_id('source_map',payload),'payload':payload}

    def test_maps_join_retained_bytes_and_semantic_pointers_without_original_file(self):
        captured = self.call('capture'); self.assertEqual(captured.returncode,0,captured.stderr)
        record = json.loads(captured.stdout)['record']; mapping = self.make_map(record['record_id'])
        registered = self.call('register-map',{'record':mapping},'c'); self.assertEqual(registered.returncode,0,registered.stderr)
        definition_payload = {'dag_id':'source-probe','tasks':[],'edges':[],'component_lock_ids':[],
            'construction_observation_ids':[],'parameters':{'tag':'map','entries':{}},'schedule_id':None,
            'partition_policy_ids':[],'required_outputs':[],'operational_policy_id':'policy:sha256:'+'8'*64}
        definition = {'schema_version':1,'record_type':'definition','record_id':content_id('definition',definition_payload),'payload':definition_payload}
        self.input.write_text(json.dumps({'record':definition,'intent_id':'command:r128:'+'d'*32}))
        result = subprocess.run([str(self.plan),'register-definition',str(self.workspace),str(self.profile),str(self.input)],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr)
        self.source.unlink()
        view = self.call('inspect-map',{'source_map_id':mapping['record_id'],'definition_id':definition['record_id']})
        self.assertEqual(view.returncode,0,view.stderr)
        report = json.loads(view.stdout)
        self.assertTrue(report['retained_bytes_verified']); self.assertFalse(report['semantic_mapping_verified'])
        self.assertFalse(report['capture_policy_authorized']); self.assertFalse(self.marker.exists())
        for bad in [self.make_map(record['record_id'],'/bad~2escape'),self.make_map(record['record_id'],start='3')]:
            rejected = self.call('register-map',{'record':bad},'e')
            self.assertNotEqual(rejected.returncode,0)
        bad_target = self.make_map(record['record_id'],'/does-not-exist')
        self.assertEqual(self.call('register-map',{'record':bad_target},'f').returncode,0)
        rejected = self.call('inspect-map',{'source_map_id':bad_target['record_id'],'definition_id':definition['record_id']})
        self.assertIn('SOURCE_POINTER_NOT_FOUND',rejected.stderr)

    def test_deleted_or_corrupt_capture_intent_blocks_reuse(self):
        process,_ = self.paused('after-intent'); process.kill(); process.wait()
        with database(self.workspace/'metadata.sqlite') as connection:
            digest = connection.execute('SELECT body_digest FROM source_capture_intents').fetchone()[0]
            connection.execute('UPDATE source_capture_intents SET body_digest=?',('sha256:'+'0'*64,))
        self.assertIn('CORRUPT_STORE',self.call('capture').stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE source_capture_intents SET body_digest=?',(digest,))
            connection.execute('DELETE FROM source_capture_intents')
        result = self.call('capture')
        self.assertIn('CORRUPT_STORE',result.stderr)
        self.assertFalse(list(self.workspace.glob('source-*.utf8')))

    def test_missing_corrupt_or_symlinked_retained_bytes_are_not_repaired_silently(self):
        result = self.call('capture'); self.assertEqual(result.returncode,0,result.stderr)
        record = json.loads(result.stdout)['record']; path = self.blob(record); original_stat = path.stat()
        path.write_bytes(b'!'+self.original[1:]); os.utime(path,ns=(original_stat.st_atime_ns,original_stat.st_mtime_ns))
        self.assertIn('CORRUPT_SOURCE_BYTES',self.call('capture').stderr)
        path.unlink(); path.symlink_to(self.source)
        self.assertIn('UNSAFE_WORKSPACE_PATH',self.call('capture').stderr)
        path.unlink()
        self.assertIn('SOURCE_BYTES_UNAVAILABLE',self.call('capture').stderr)
