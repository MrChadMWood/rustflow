"""Real policy provenance, replay and role checks; no worker launch authority."""
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import unittest
from store_fixtures import database
from test_environment_store import content_id

ROOT = Path(__file__).resolve().parents[2]
from wall_clock_profile import bound_profile, wall_clock_incidental
PROFILE = ROOT/'profiles/candidates/builder-linux.json'


# Registration and replay oracles, not elapsed time: bind the candidate with
# only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class ExecutionPolicy(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        build=subprocess.run(['cargo','build','--locked','--offline','-p','flow-store','--example','execution_policy',
            '-p','flow-cli','--bin', 'rflow'],cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if build.returncode: raise AssertionError('Execution policy fixture must build: '+build.stderr)
        target=ROOT/os.environ.get('CARGO_TARGET_DIR','target')
        cls.driver=target/'debug/examples/execution_policy'; cls.flow=target/'debug/rflow'

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_POLICY_EVIDENCE')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT/'target'): raise AssertionError('Evidence path')
            with Path(destination).open('x') as stream:
                json.dump({'scope':'FINITE_POLICY_PREREQUISITES_NOT_EXECUTION_AUTHORITY','observations':cls.observations},stream,indent=2); stream.write('\n')

    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='execution-policy-',dir=ROOT/'target'); self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name); self.workspace=self.root/'workspace'; self.input=self.root/'input.json'
        self.profile=bound_profile(self,PROFILE,self.root)
        result=subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        description=self.call('describe',{})
        self.assertEqual(description.returncode,0,description.stderr)
        self.record=json.loads(description.stdout)

    def argv(self, mode, intent='b'):
        return [str(self.driver),mode,str(self.workspace),str(self.profile),'command:r128:'+intent*32,str(self.input)]

    def call(self, mode, value, intent='b'):
        self.input.write_text(json.dumps(value))
        result=subprocess.run(self.argv(mode,intent),capture_output=True,text=True)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def test_profile_bound_record_registers_replays_and_matches_only_its_role(self):
        self.assertEqual(self.record['record_id'],content_id('policy',self.record['payload']))
        first=self.call('register',self.record); self.assertEqual(first.returncode,0,first.stderr)
        repeated=self.call('register',self.record); self.assertEqual(repeated.returncode,0,repeated.stderr)
        self.assertEqual(json.loads(first.stdout),json.loads(repeated.stdout))
        for role in ('TASK_EXECUTION','PLAN_EXPIRY','SOURCE_CAPTURE','PUBLICATION'):
            report=self.call('inspect',{'policy_id':self.record['record_id'],'role':role})
            self.assertEqual(report.returncode,0,report.stderr)
            body=json.loads(report.stdout)
            self.assertFalse(body['authorized'])
            self.assertEqual(body['status'],'POLICY_PREREQUISITES_MATCHED' if role=='TASK_EXECUTION' else 'POLICY_ROLE_MISMATCH')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT record_count FROM workspace_header').fetchone()[0],5)
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)

    def test_rehashed_unbounded_or_unsupported_policy_does_not_register(self):
        changes=[('task_deadline_ms','0'),('retry_count','1'),('worker_mode','REUSABLE'),
                 ('publication_authority',True),('profile_id','profile:sha256:'+'0'*64),('unknown_allow_flag',True)]
        for field,value in changes:
            with self.subTest(field=field):
                record=json.loads(json.dumps(self.record)); record['payload'][field]=value
                record['record_id']=content_id('policy',record['payload'])
                result=self.call('register',record)
                self.assertNotEqual(result.returncode,0,result.stdout)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_EXECUTION_POLICY_REGISTERED'").fetchone()[0],0)

    def test_stale_owner_and_bad_identity_do_not_append(self):
        stale=self.call('register-stale',self.record)
        self.assertIn('STALE_OWNER',stale.stderr)
        changed=json.loads(json.dumps(self.record)); changed['record_id']='policy:sha256:'+'0'*64
        self.assertIn('IDENTITY_MISMATCH',self.call('register',changed).stderr)

    def test_actual_owner_death_before_reply_replays_original_registration(self):
        self.input.write_text(json.dumps(self.record))
        process=subprocess.Popen(self.argv('register-drop-ack'),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line=process.stdout.readline(); self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        self.assertEqual(json.loads(line)['state'],'POLICY_COMMITTED')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            original=json.loads(connection.execute('SELECT receipt_body FROM intents WHERE intent_id=?',('command:r128:'+'b'*32,)).fetchone()[0])
        process.kill(); process.wait()
        repeated=self.call('register',self.record); self.assertEqual(repeated.returncode,0,repeated.stderr)
        self.assertEqual(json.loads(repeated.stdout),original)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TASK_EXECUTION_POLICY_REGISTERED'").fetchone()[0],1)
        self.observations.append({'case':self.id(),'event':'policy_owner_reaped_before_reply','pid':process.pid,'returncode':process.returncode,'receipt':original})

    def test_corrupt_creation_provenance_or_body_cannot_match_prerequisites(self):
        registered=self.call('register',self.record); self.assertEqual(registered.returncode,0,registered.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            sequence=connection.execute('SELECT created_sequence FROM records WHERE record_id=?',(self.record['record_id'],)).fetchone()[0]
            connection.execute('UPDATE records SET created_sequence=1 WHERE record_id=?',(self.record['record_id'],))
        result=self.call('inspect',{'policy_id':self.record['record_id'],'role':'TASK_EXECUTION'})
        self.assertIn('CORRUPT_STORE',result.stderr)
        self.assertIn('CORRUPT_STORE',self.call('register',self.record,'c').stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE records SET created_sequence=?,body_digest=? WHERE record_id=?',
                (sequence,'sha256:'+'0'*64,self.record['record_id']))
        self.assertIn('CORRUPT_STORE',self.call('inspect',{'policy_id':self.record['record_id'],'role':'TASK_EXECUTION'}).stderr)

    def test_identical_policy_bytes_without_registration_fact_are_not_authority(self):
        raw=json.dumps(self.record['payload'],sort_keys=True,separators=(',',':')).encode()
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('INSERT INTO records VALUES(?,?,1,?,?,1)',
                (self.record['record_id'],'policy',raw,'sha256:'+hashlib.sha256(raw).hexdigest()))
        result=self.call('inspect',{'policy_id':self.record['record_id'],'role':'TASK_EXECUTION'})
        self.assertIn('CORRUPT_STORE',result.stderr)
        self.assertIn('CORRUPT_STORE',self.call('register',self.record).stderr)

    def test_policy_registered_after_snapshot_cut_stays_unavailable_to_old_reader(self):
        query={'policy_id':self.record['record_id'],'role':'TASK_EXECUTION'}
        held=self.root/'held.json'; held.write_text(json.dumps(query))
        args=[str(self.driver),'hold-inspect',str(self.workspace),str(self.profile),'command:r128:'+'c'*32,str(held)]
        process=subprocess.Popen(args,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line=process.stdout.readline(); self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        ready=json.loads(line)
        registered=self.call('register',self.record); self.assertEqual(registered.returncode,0,registered.stderr)
        output,error=process.communicate(input='release\n')
        self.assertEqual(process.returncode,0,error)
        self.assertEqual(json.loads(output)['status'],'POLICY_NOT_FOUND')
        current=self.call('inspect',query); self.assertEqual(current.returncode,0,current.stderr)
        self.assertEqual(json.loads(current.stdout)['status'],'POLICY_PREREQUISITES_MATCHED')
        self.observations.append({'case':self.id(),'event':'old_cut_policy_exclusion','held_cut':ready['read_cut'],'old_view':json.loads(output)})

    def test_nonsecret_source_policy_cannot_substitute_for_execution_role(self):
        description=self.call('describe-capture',{})
        self.assertEqual(description.returncode,0,description.stderr)
        record=json.loads(description.stdout)
        rejected=self.call('register',record)
        self.assertIn('UNSUPPORTED_POLICY_ROLE',rejected.stderr)
        registered=self.call('register-capture',record)
        self.assertEqual(registered.returncode,0,registered.stderr)
        for role,status in [('SOURCE_CAPTURE','POLICY_PREREQUISITES_MATCHED'),('TASK_EXECUTION','POLICY_ROLE_MISMATCH')]:
            result=self.call('inspect',{'policy_id':record['record_id'],'role':role})
            self.assertEqual(result.returncode,0,result.stderr)
            report=json.loads(result.stdout); self.assertEqual(report['status'],status); self.assertFalse(report['authorized'])
        repeated=self.call('register-capture',record)
        self.assertEqual(repeated.returncode,0,repeated.stderr)
        self.assertEqual(json.loads(repeated.stdout),json.loads(registered.stdout))

    def test_registration_replay_cannot_acknowledge_a_deleted_policy_record(self):
        first=self.call('register',self.record); self.assertEqual(first.returncode,0,first.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('DELETE FROM records WHERE record_id=?',(self.record['record_id'],))
        replay=self.call('register',self.record)
        self.assertNotEqual(replay.returncode,0)
        self.assertIn('CORRUPT_STORE',replay.stderr)
