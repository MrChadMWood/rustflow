"""Real native staged-file/orphan installation; no reusable result reference claim."""
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import unittest
from store_fixtures import database

ROOT=Path(__file__).resolve().parents[2]
from wall_clock_profile import bound_profile, wall_clock_incidental, wall_clock_subject
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


# Install and digest oracles, not elapsed time: bind the candidate with only
# its wall-clock lifetimes raised (wall_clock_profile.py). The expired
# snapshot case keeps the candidate deadline.
@wall_clock_incidental
class ManagedBlob(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','managed_blob','-p','flow-cli','--bin', 'rflow'],
            cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        target=ROOT/os.environ.get('CARGO_TARGET_DIR','target');cls.driver=target/'debug/examples/managed_blob';cls.flow=target/'debug/rflow'
        cls.observations=[]

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_ARTIFACT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep artifact packets inside target')
            with path.open('x') as stream:json.dump({'scope':'NATIVE_DURABLE_UNREFERENCED_BLOB_NOT_RESULT_SUCCESS','observations':cls.observations},stream,indent=2);stream.write('\n')

    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='managed-blob-',dir=ROOT/'target');self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);self.workspace=self.root/'workspace';self.input=self.root/'input.json'
        self.profile=bound_profile(self,PROFILE,self.root)
        result=subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile',
            '--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)

    def configure(self,mode='stable',size=1048576,intent='b'):
        self.expected='sha256:'+hashlib.sha256(b'a'*size).hexdigest()
        self.input.write_text(json.dumps({'interpreter':sys.executable,'producer':str(ROOT/'tests/fixtures/artifacts/blob_producer.py'),
            'size_bytes':str(size),'mode':mode,'expected_digest':self.expected,'intent_id':'command:r128:'+intent*32}))

    def call(self,mode='run'):
        result=subprocess.run([str(self.driver),mode,str(self.workspace),str(self.profile),str(self.input)],capture_output=True,text=True)
        self.observations.append({'test':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def no_result_records(self):
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_final_writer_mutation_cannot_install_under_the_early_digest(self):
        self.configure('mutate');result=self.call()
        self.assertNotEqual(result.returncode,0)
        self.assertIn('ARTIFACT_DIGEST_MISMATCH',result.stderr)
        self.assertEqual(list(self.workspace.glob('blob-*')),[])
        self.assertTrue((self.workspace/'artifact.stage.pending').is_file())
        self.no_result_records()

    def test_native_one_mib_install_reopens_without_python_and_is_not_a_result_reference(self):
        self.configure();result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        data=json.loads(result.stdout);self.assertTrue(data['process_result']['quiescent'])
        self.assertEqual(data['blob']['blob_digest'],self.expected);self.assertEqual(data['blob']['byte_count'],'1048576')
        self.assertEqual(data['blob']['content_state'],'DURABLE_UNREFERENCED');self.assertEqual(data['output_commit'],'NOT_COMMITTED')
        self.assertFalse(data['reusable_result']);self.assertFalse((self.workspace/'artifact.stage.pending').exists())
        blob=self.workspace/('blob-'+self.expected[7:]);self.assertEqual(hashlib.sha256(blob.read_bytes()).hexdigest(),self.expected[7:])
        self.input.write_text(json.dumps({'digest':self.expected}))
        inspected=subprocess.run([str(self.driver),'inspect',str(self.workspace),str(self.profile),str(self.input)],
            env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
        self.assertEqual(inspected.returncode,0,inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['integrity'],'VERIFIED_NOW')
        self.assertEqual(json.loads(inspected.stdout)['metadata_reference'],'NOT_IMPLEMENTED');self.no_result_records()
        self.observations.append({'test':self.id(),'native_passive_inspect':inspected.stdout,'exit_code':inspected.returncode})

    def test_no_install_before_real_writer_quiescence(self):
        self.configure();result=self.call('before-exit');self.assertEqual(result.returncode,0,result.stderr)
        data=json.loads(result.stdout);self.assertEqual(data['early_install_error'],'ARTIFACT_WRITERS_NOT_QUIESCENT')
        self.assertEqual(data['cleanup']['state'],'QUIESCENT');self.assertEqual(list(self.workspace.glob('blob-*')),[])
        self.no_result_records()

    def test_validation_and_hash_share_one_stable_owned_file_interval(self):
        self.configure(size=64)
        result = self.call('validate-mutate')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('ARTIFACT_CHANGED_DURING_VERIFY', result.stderr)
        self.assertEqual(list(self.workspace.glob('blob-*')), [])
        self.no_result_records()

    def test_owned_validation_neighbor_installs_unchanged_bytes(self):
        self.configure(size=64)
        result = self.call('validate-stable')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['blob_digest'], self.expected)

    def test_equal_existing_object_is_reverified_and_not_replaced(self):
        self.configure();first=self.call();self.assertEqual(first.returncode,0,first.stderr)
        path=self.workspace/('blob-'+self.expected[7:]);inode=path.stat().st_ino
        self.configure(intent='c');second=self.call();self.assertEqual(second.returncode,0,second.stderr)
        blob=json.loads(second.stdout)['blob'];self.assertTrue(blob['existing_object_verified'])
        self.assertEqual(blob['existing_bytes_hashed'],'1048576');self.assertEqual(path.stat().st_ino,inode);self.no_result_records()

    def test_unequal_existing_object_is_never_overwritten(self):
        self.configure();first=self.call();self.assertEqual(first.returncode,0,first.stderr)
        path=self.workspace/('blob-'+self.expected[7:]);path.write_bytes(b'corrupt retained bytes')
        self.configure(intent='c');second=self.call();self.assertIn('ARTIFACT_OBJECT_COLLISION',second.stderr)
        self.assertEqual(path.read_bytes(),b'corrupt retained bytes');self.assertTrue((self.workspace/'artifact.stage.pending').exists())
        self.input.write_text(json.dumps({'digest':self.expected}));inspected=self.call('inspect')
        self.assertIn('CORRUPT_ARTIFACT',inspected.stderr);self.no_result_records()

    def test_producer_stage_path_replacement_cannot_install_a_different_inode(self):
        self.configure('replace');result=self.call();self.assertIn('ARTIFACT_STAGE_REPLACED',result.stderr)
        self.assertEqual(list(self.workspace.glob('blob-*')),[]);self.no_result_records()

    def test_path_symlink_replacement_after_exit_cannot_read_or_install_outside_bytes(self):
        self.configure();process=subprocess.Popen([str(self.driver),'before-install',str(self.workspace),str(self.profile),str(self.input)],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0]);ready=json.loads(process.stdout.readline())
        self.assertEqual(ready['state'],'WRITER_EXIT_OBSERVED')
        path=self.workspace/'artifact.stage.pending';path.rename(self.workspace/'retained-stage')
        outside=self.root/'outside';outside.write_bytes(b'outside must remain unchanged');outside.chmod(0o600);path.symlink_to(outside)
        _,error=process.communicate(input='release\n')
        self.assertNotEqual(process.returncode,0);self.assertIn('UNSAFE_WORKSPACE_PATH',error)
        self.assertEqual(outside.read_bytes(),b'outside must remain unchanged');self.assertEqual(list(self.workspace.glob('blob-*')),[])
        self.no_result_records();self.observations.append({'test':self.id(),'ready':ready,'rejection':error,'outside_unchanged':True})

    def test_empty_native_blob_has_exact_digest_and_retains_no_result_fact(self):
        self.configure(size=0);result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['blob']['byte_count'],'0');self.no_result_records()

    @wall_clock_subject
    def test_expired_snapshot_cannot_renew_its_artifact_read_window(self):
        self.input.write_text(json.dumps({'digest':'sha256:'+'0'*64}))
        result=self.call('inspect-expired');self.assertNotEqual(result.returncode,0)
        self.assertIn('ARTIFACT_DEADLINE',result.stderr)


if __name__=='__main__':unittest.main()
