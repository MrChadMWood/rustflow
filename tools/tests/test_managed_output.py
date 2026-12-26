"""Native file-output commit/replay boundaries; full workflow publication stays separate."""
import hashlib
import importlib.util
import errno
import json
import os
from pathlib import Path
import select
import resource
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from process_waits import observe_while_alive
from store_fixtures import database
from wall_clock_profile import (is_wall_clock_incidental, wall_clock_incidental, wall_clock_subject,
                                 write_wall_clock_profile)

ROOT=Path(__file__).resolve().parents[2]
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


# Output custody, refusal and replay oracles. The expired reader window and
# the unreleased-stream task deadline are the wall-clock subjects.
@wall_clock_incidental
class ManagedOutput(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','managed_output','-p','flow-cli','--bin', 'rflow'],
            cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        target=ROOT/os.environ.get('CARGO_TARGET_DIR','target');cls.driver=target/'debug/examples/managed_output';cls.flow=target/'debug/rflow'
        cls.observations=[]

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_OUTPUT_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep output packets inside target')
            with path.open('x') as stream:json.dump({'scope':'NATIVE_OPAQUE_ARGV_OUTPUT_NOT_WORKFLOW_PUBLICATION','observations':cls.observations},stream,indent=2);stream.write('\n')

    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='managed-output-',dir=ROOT/'target');self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);self.workspace=self.root/'workspace';self.input=self.root/'input.json'
        self.profile=(write_wall_clock_profile(PROFILE,self.root/'wall-clock-profile.json')
                      if is_wall_clock_incidental(self) else PROFILE)
        result=subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),'--candidate-profile',
            '--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.producer=self.root/'producer.py';self.counter=self.root/'producer-count'
        source=(ROOT/'tests/fixtures/artifacts/blob_producer.py').read_text()
        source=source.replace('import sys','import sys\nif int(sys.argv[2])>0: Path('+repr(str(self.counter))+').open("a").write("run\\n")')
        self.producer.write_text(source)
        self.config={'interpreter':sys.executable,'producer':str(self.producer),'size_bytes':'1048576','mode':'stable',
            'expected_digest':'sha256:'+hashlib.sha256(b'a'*1048576).hexdigest(),'launch_intent_id':'command:r128:'+'b'*32,
            'output_intent_id':'command:r128:'+'d'*32,'codec':'opaque.bytes','codec_version':'1'}
        self.input.write_text(json.dumps(self.config))

    def paused(self,mode,restore_signals=True):
        process=subprocess.Popen([str(self.driver),mode,str(self.workspace),str(self.profile),str(self.input)],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,restore_signals=restore_signals)
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate()
        self.addCleanup(cleanup);self.assertTrue(select.select([process.stdout],[],[])[0])
        line=process.stdout.readline();self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'no readiness')
        return process,json.loads(line)

    def call(self,mode='run',env=None):
        result=subprocess.run([str(self.driver),mode,str(self.workspace),str(self.profile),str(self.input)],env=env,
            capture_output=True,text=True)
        self.observations.append({'test':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def write_config(self):self.input.write_text(json.dumps(self.config))

    def test_owner_death_after_output_intent_before_stage_retains_only_pending_metadata(self):
        process,ready=self.paused('after-output-intent');self.assertEqual(ready['state'],'OUTPUT_INTENDED_BEFORE_STAGE')
        process.kill();process.communicate()
        self.assertFalse((self.workspace/'artifact.stage.pending').exists());self.assertFalse(self.counter.exists())
        self.no_early_output('INTENT')
        self.observations.append({'test':self.id(),'cut':'AFTER_OUTPUT_INTENT_BEFORE_STAGE','owner_reaped':True,'no_producer':True})

    def stage_creation_boundary(self,intervention):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        process,_=self.paused('after-output-intent')
        report=faults.release_with_fault(process,self.workspace,'stage-create',intervention=intervention,observe_stage_create=True)
        self.observations.append({'test':self.id(),'stage_creation_boundary':report})
        self.assertEqual(report['status'],'OBSERVED',report);self.assertTrue(all(report['cleanup'].values()),report)
        self.assertEqual([event['boundary'] for event in report['events']],['stage-create'])
        if intervention=='error':
            self.assertEqual(report['stderr'].strip(),'RESOURCE_LIMIT');self.assertEqual(len(report['injected']),1)
            self.assertFalse((self.workspace/'artifact.stage.pending').exists())
        else:
            self.assertEqual(report['exit_code'],-signal.SIGKILL);self.assertGreaterEqual(report['cut']['kernel_return'],0)
            self.assertTrue(report['cut']['kill_sent_at_exit_stop']);self.assertEqual(report['injected'],[])
            self.assertEqual((self.workspace/'artifact.stage.pending').stat().st_size,0)
        self.assertFalse(self.counter.exists());self.no_early_output('INTENT')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'").fetchone()[0],0)

    def test_exclusive_stage_create_enospc_never_releases_producer(self):
        self.stage_creation_boundary('error')

    def test_death_at_stage_create_exit_before_directory_sync_retains_unbound_file(self):
        self.stage_creation_boundary('kill-after')

    def test_early_digest_with_live_detached_writer_cannot_commit_before_quiescence(self):
        self.config['mode']='proposal-child-hold';self.write_config();process,_=self.paused('after-release')
        marker=self.producer.with_suffix('.proposal-ready');handles=[]
        def cleanup():
            for handle in handles:
                try:
                    if not select.select([handle],[],[],0)[0]:signal.pidfd_send_signal(handle,signal.SIGKILL)
                finally:os.close(handle)
        self.addCleanup(cleanup)
        def writers():
            try:found=[json.loads(line) for line in marker.read_text().splitlines()]
            except (FileNotFoundError,json.JSONDecodeError):return []
            return found if len(found)==2 else []
        # Both writers report themselves while the paused owner runs them.
        records=observe_while_alive(writers,lambda:process.poll() is None)
        self.assertEqual({record['role'] for record in records},{'producer','detached-writer'})
        info=(self.workspace/'artifact.stage.pending').stat();self.assertEqual(info.st_size,1048576)
        for record in records:
            handle=os.pidfd_open(record['pid']);handles.append(handle);self.assertFalse(select.select([handle],[],[],0)[0])
            text=Path(f'/proc/{record["pid"]}/stat').read_text();self.assertEqual(text[text.rfind(')')+2:].split()[19],record['start_ticks'])
            self.assertEqual(Path(f'/proc/{record["pid"]}/fd/{record["stage_fd"]}').stat().st_ino,info.st_ino)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],'PERMITTED')
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='FILE_OUTPUT_COMMITTED'").fetchone()[0],0)
        self.producer.with_suffix('.proposal-release').write_text('release\n')
        output,error=process.communicate();self.assertEqual(process.returncode,0,error);result=json.loads(output)
        for handle in handles:self.assertTrue(select.select([handle],[],[])[0])
        self.assertTrue(result['process_result']['quiescent']);self.assertEqual(result['receipt']['result']['payload']['blob_digest'],self.config['expected_digest'])
        self.assertIn('EARLY_DIGEST',bytes.fromhex(result['process_result']['log_hex']).decode())
        self.observations.append({'test':self.id(),'writers':records,'no_result_while_writers_live':True,
            'all_writer_pidfds_dead_at_ack':True,'receipt':result['receipt']})

    def quarantine_fixture(self,boundary='before-install',kill=True):
        process,_=self.paused(boundary)
        if kill:process.kill();process.communicate()
        return process,self.quarantine_request()

    def quarantine_request(self):
        report=self.pending_report();self.assertEqual(report.returncode,0,report.stderr)
        pending=json.loads(report.stdout)['pending'];binding=pending['stage_registration']
        request={'intent_id':'command:r128:'+'c'*32,'operation':'retain_pending_stage',
            'output_intent_id':self.config['output_intent_id'],'workspace_id':pending['workspace_id'],
            'incarnation':binding['incarnation'] if binding else pending['incarnation'],
            'registration_digest':'sha256:'+hashlib.sha256(json.dumps(binding,sort_keys=True,separators=(',',':')).encode()).hexdigest() if binding else 'sha256:'+'0'*64}
        self.input.write_text(json.dumps(request));return request

    def failed_producer(self,mode):
        if mode=='launcher-signal':
            process,_,handles,_,_=self.stream_fixture(True)
            launcher=next((record,handle) for record,handle in handles if record['role']=='launcher')
            gate=next(handle for record,handle in handles if record['role']=='gate')
            signal.pidfd_send_signal(launcher[1],signal.SIGSTOP)
            def launcher_stopped():
                try:text=Path(f'/proc/{launcher[0]["pid"]}/stat').read_text()
                except FileNotFoundError:return False
                return text[text.rfind(')')+2:].split()[0]=='T'
            # The stop is observed while the launcher lives, however long the host takes.
            stopped=observe_while_alive(launcher_stopped,lambda:not select.select([launcher[1]],[],[],0)[0],interval=.001)
            self.assertTrue(stopped,'actual launcher stop must precede the signal fault')
            signal.pidfd_send_signal(gate,signal.SIGKILL);signal.pidfd_send_signal(launcher[1],signal.SIGKILL)
            output,error=process.communicate()
            self.assertEqual(output,'');self.assertEqual(error.strip(),'OUTPUT_PRODUCER_FAILED')
            for _,handle in handles:self.assertTrue(select.select([handle],[],[])[0])
            expected_code=None;expected_signal=signal.SIGKILL;size=65536
        else:
            self.config['mode']=mode;self.write_config();result=self.call()
            self.assertNotEqual(result.returncode,0);self.assertEqual(result.stderr.strip(),'OUTPUT_PRODUCER_FAILED')
            expected_code={'partial-fail':7,'partial-signal':128+signal.SIGTERM,'overrun':1}[mode]
            expected_signal=None;size=1048576 if mode=='overrun' else 65536
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            sequence,raw,digest=connection.execute("SELECT sequence,canonical_body,body_digest FROM facts WHERE kind='LAUNCH_TRANSITION' ORDER BY sequence DESC LIMIT 1").fetchone()
            receipt=json.loads(raw);self.assertEqual(receipt['state'],'QUIESCENT')
            self.assertEqual(receipt['observed_exit']['exit_code'],expected_code);self.assertEqual(receipt['observed_exit']['signal'],expected_signal)
        stage=self.workspace/'artifact.stage.pending';self.assertEqual(stage.stat().st_size,size)
        self.assertEqual(self.counter.read_text(),'run\n')
        return receipt,sequence,raw,digest,stage.stat()

    def retain_failed_producer(self,mode,crash=False):
        producer,sequence,raw,digest,before=self.failed_producer(mode)
        request=self.quarantine_request()
        if crash:
            process,_=self.paused('quarantine-before-commit');process.kill();process.communicate()
        result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['quarantine']
        self.assertEqual(receipt['producer_receipt'],producer)
        self.assertEqual(receipt['producer_outcome'],'LOCAL_EXIT_SIGNAL' if mode=='launcher-signal' else 'LOCAL_EXIT_NONZERO')
        self.assertEqual(receipt['output_commit'],'NOT_COMMITTED');self.assertEqual(receipt['status'],'RETAINED_AT_COMMIT')
        retained=self.workspace/receipt['destination'];self.assertEqual(retained.stat().st_ino,before.st_ino)
        self.assertEqual(retained.read_bytes(),b'a'*before.st_size)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT canonical_body,body_digest FROM facts WHERE sequence=?',(sequence,)).fetchone(),(raw,digest))
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertIsNone(connection.execute('SELECT terminal_body FROM file_outputs').fetchone()[0])
        self.write_config();self.assertIn('OUTPUT_RECOVERY_REQUIRED',self.call().stderr)
        self.assertEqual(self.counter.read_text(),'run\n');self.producer.unlink();self.input.write_text(json.dumps(request))
        replay=self.call('quarantine',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(replay.returncode,0,replay.stderr);self.assertEqual(json.loads(replay.stdout)['quarantine'],receipt)
        self.observations.append({'test':self.id(),'failed_producer_retention':receipt,'original_failure_unchanged':True,
            'retained_bytes':before.st_size,'producer_invocations':1,'recovered_after_retention_crash':crash})

    def test_failed_quota_producer_can_be_retained_without_output_success(self):
        self.retain_failed_producer('overrun')

    def test_partial_nonzero_producer_can_be_retained_without_rewriting_failure(self):
        self.retain_failed_producer('partial-fail')

    def test_partial_target_signal_retention_preserves_normalized_lane_exit(self):
        self.retain_failed_producer('partial-signal')

    def test_observed_launcher_signal_retention_preserves_signal_receipt(self):
        self.retain_failed_producer('launcher-signal')

    def test_failed_producer_retention_crash_replays_original_failure(self):
        self.retain_failed_producer('partial-fail',crash=True)

    def test_failed_producer_retention_still_rejects_replaced_stage(self):
        self.failed_producer('partial-fail');self.quarantine_request()
        stage=self.workspace/'artifact.stage.pending';stage.rename(self.root/'failed-original-stage')
        stage.write_bytes(b'replacement');stage.chmod(0o600)
        result=self.call('quarantine');self.assertIn('ARTIFACT_STAGE_BINDING',result.stderr)
        self.assertEqual(stage.read_bytes(),b'replacement')

    def test_failed_producer_retention_still_rejects_corrupt_registration(self):
        self.failed_producer('partial-fail');self.quarantine_request()
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute("UPDATE facts SET body_digest=? WHERE kind='ARTIFACT_STAGE_REGISTERED'",('sha256:'+'0'*64,))
        result=self.call('quarantine');self.assertIn('CORRUPT_STORE',result.stderr)
        self.assertTrue((self.workspace/'artifact.stage.pending').exists())

    def test_changed_failed_exit_receipt_invalidates_prepared_retention(self):
        _,sequence,raw,_,_=self.failed_producer('partial-fail');self.quarantine_request()
        process,_=self.paused('quarantine-before-rename')
        changed=json.loads(raw);changed['observed_exit']['exit_code']=0
        encoded=json.dumps(changed,sort_keys=True,separators=(',',':')).encode();digest='sha256:'+hashlib.sha256(encoded).hexdigest()
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(encoded,digest,sequence))
            connection.execute('UPDATE launches SET body=?,body_digest=? WHERE launch_id=?',(encoded,digest,self.config['launch_intent_id']))
        _,error=process.communicate(input='release\n');self.assertIn('QUARANTINE_BINDING',error)
        self.assertTrue((self.workspace/'artifact.stage.pending').exists());self.assertEqual(list(self.workspace.glob('stage-quarantine-*')),[])

    def test_quarantine_retains_stage_and_replays_without_clearing_output_barrier(self):
        _,request=self.quarantine_fixture();stage=self.workspace/'artifact.stage.pending';before=stage.stat()
        result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)['quarantine']
        destination=self.workspace/receipt['destination'];self.assertFalse(stage.exists());self.assertEqual(destination.stat().st_ino,before.st_ino)
        with destination.open('rb') as stream:self.assertEqual('sha256:'+hashlib.file_digest(stream,'sha256').hexdigest(),self.config['expected_digest'])
        self.assertEqual(receipt['output_commit'],'NOT_COMMITTED');self.assertEqual(receipt['status'],'RETAINED_AT_COMMIT')
        self.assertEqual(receipt['producer_outcome'],'LOCAL_EXIT_ZERO')
        self.assertEqual(receipt['producer_receipt']['observed_exit']['exit_code'],0)
        self.producer.unlink();again=self.call('quarantine',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(again.returncode,0,again.stderr);self.assertEqual(json.loads(again.stdout)['quarantine'],receipt)
        changed=dict(request,registration_digest='sha256:'+'e'*64);self.input.write_text(json.dumps(changed))
        self.assertIn('INTENT_COLLISION',self.call('quarantine').stderr)
        self.write_config();self.assertIn('OUTPUT_RECOVERY_REQUIRED',self.call().stderr);self.assertEqual(self.counter.read_text(),'run\n')
        report=self.pending_report();self.assertEqual(json.loads(report.stdout)['pending']['quarantine']['status'],'RETAINED_AT_COMMIT')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertIsNone(connection.execute('SELECT terminal_body FROM file_outputs').fetchone()[0])

    def test_quarantine_refuses_live_owner_without_moving_stage(self):
        process,_=self.quarantine_fixture(kill=False)
        result=self.call('quarantine');self.assertIn('WORKSPACE_BUSY',result.stderr)
        self.assertTrue((self.workspace/'artifact.stage.pending').exists());process.kill();process.communicate()

    def test_quarantine_refuses_unknown_unregistered_launch_state(self):
        self.quarantine_fixture('before-stage-registration')
        result=self.call('quarantine');self.assertIn('UNFINISHED_LAUNCH',result.stderr)
        self.assertTrue((self.workspace/'artifact.stage.pending').exists());self.assertFalse(self.counter.exists())

    def test_quarantine_refuses_reader_guard_and_releases_owner_on_refusal(self):
        _,request=self.quarantine_fixture()
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}));reader,_=self.paused('inspect-pending-hold')
        self.input.write_text(json.dumps(request));result=self.call('quarantine');self.assertIn('GC_BUSY',result.stderr)
        reader.kill();reader.communicate()
        result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr)

    def test_quarantine_refuses_replaced_registered_stage(self):
        self.quarantine_fixture();stage=self.workspace/'artifact.stage.pending';stage.rename(self.root/'original-stage')
        stage.write_bytes(b'replacement');stage.chmod(0o600)
        result=self.call('quarantine');self.assertIn('ARTIFACT_STAGE_BINDING',result.stderr)
        self.assertEqual(stage.read_bytes(),b'replacement');self.assertTrue((self.root/'original-stage').exists())

    def test_quarantine_never_overwrites_preexisting_destination(self):
        _,request=self.quarantine_fixture();destination=self.workspace/('stage-quarantine-'+request['intent_id'].split(':')[-1])
        destination.write_bytes(b'existing retained bytes');destination.chmod(0o600)
        result=self.call('quarantine');self.assertIn('QUARANTINE_DESTINATION_EXISTS',result.stderr)
        self.assertEqual(destination.read_bytes(),b'existing retained bytes');self.assertTrue((self.workspace/'artifact.stage.pending').exists())

    def quarantine_crash(self,mode):
        _,request=self.quarantine_fixture();process,ready=self.paused(mode)
        process.kill();process.communicate()
        self.input.write_text(json.dumps(request));result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr)
        receipt=json.loads(result.stdout)['quarantine'];self.assertTrue((self.workspace/receipt['destination']).exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            for kind in ('STAGE_QUARANTINE_INTENDED','STAGE_QUARANTINE_RETAINED'):
                self.assertEqual(connection.execute('SELECT count(*) FROM facts WHERE kind=?',(kind,)).fetchone()[0],1)
            self.assertIsNone(connection.execute('SELECT terminal_body FROM file_outputs').fetchone()[0])
        self.assertEqual(self.counter.read_text(),'run\n')
        self.observations.append({'test':self.id(),'quarantine_crash_boundary':ready,'recovered_receipt':receipt})

    def test_quarantine_owner_death_after_intent_replays_same_retention(self):
        self.quarantine_crash('quarantine-before-rename')

    def test_quarantine_owner_death_after_retention_replays_same_retention(self):
        self.quarantine_crash('quarantine-before-commit')

    def test_quarantine_changed_retained_file_cannot_commit_old_capability(self):
        self.quarantine_fixture();process,_=self.paused('quarantine-before-commit')
        destination=next(self.workspace.glob('stage-quarantine-*'));destination.write_bytes(b'changed')
        _,error=process.communicate(input='release\n');self.assertIn('QUARANTINE_STAGE_CHANGED',error)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='STAGE_QUARANTINE_RETAINED'").fetchone()[0],0)
        self.assertEqual(destination.read_bytes(),b'changed')

    def test_quarantine_commit_write_denial_retains_bytes_and_pending_intent(self):
        _,request=self.quarantine_fixture();old=signal.signal(signal.SIGXFSZ,signal.SIG_IGN)
        try:process,_=self.paused('quarantine-before-commit',restore_signals=False)
        finally:signal.signal(signal.SIGXFSZ,old)
        limit=(self.workspace/'metadata.sqlite-wal').stat().st_size
        resource.prlimit(process.pid,resource.RLIMIT_FSIZE,(limit,limit))
        _,error=process.communicate(input='release\n');self.assertNotEqual(process.returncode,0)
        self.assertTrue(next(self.workspace.glob('stage-quarantine-*')).exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='STAGE_QUARANTINE_RETAINED'").fetchone()[0],0)
        self.input.write_text(json.dumps(request));result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr)
        self.observations.append({'test':self.id(),'quarantine_wal_limit':limit,'write_denial':error,'retained_bytes_recovered':True})

    def test_quarantine_refuses_replaced_content_guard_before_rename(self):
        self.quarantine_fixture();process,_=self.paused('quarantine-before-rename')
        guard=self.workspace/'retention.lock';guard.rename(self.root/'held-retention-lock')
        guard.write_bytes(b'');guard.chmod(0o600)
        _,error=process.communicate(input='release\n');self.assertIn('CONTENT_GUARD_LOST',error)
        self.assertTrue((self.workspace/'artifact.stage.pending').exists());self.assertEqual(list(self.workspace.glob('stage-quarantine-*')),[])

    def test_quarantine_preserves_existing_shared_blob_and_original_result(self):
        first=self.call();self.assertEqual(first.returncode,0,first.stderr);original=json.loads(first.stdout)['receipt']
        blob=next(self.workspace.glob('blob-*'));before=blob.stat()
        self.config.update(launch_intent_id='command:r128:'+'e'*32,output_intent_id='command:r128:'+'f'*32,codec='opaque.other');self.write_config()
        self.quarantine_fixture();result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual((blob.stat().st_ino,blob.stat().st_size),(before.st_ino,before.st_size))
        self.input.write_text(json.dumps({'intent_id':'command:r128:'+'d'*32}))
        inspected=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertEqual(json.loads(inspected.stdout)['receipt'],original)
        self.assertEqual(self.counter.read_text(),'run\nrun\n')

    def test_quarantine_deleted_projection_cannot_duplicate_retention(self):
        self.quarantine_fixture();result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute('DELETE FROM stage_quarantines')
        result=self.call('quarantine');self.assertIn('CORRUPT_STORE',result.stderr)
        self.assertEqual(len(list(self.workspace.glob('stage-quarantine-*'))),1)
        self.assertEqual(self.counter.read_text(),'run\n')

    def test_quarantine_closes_sqlite_before_releasing_either_lock(self):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        self.quarantine_fixture();process,_=self.paused('quarantine-before-commit')
        report=faults.release_with_fault(process,self.workspace,'control',observe_lock_close=True)
        self.observations.append({'test':self.id(),'quarantine_lock_close_order':report})
        self.assertEqual(report['status'],'OBSERVED',report);self.assertEqual(report['exit_code'],0,report)
        self.assertTrue(all(report['cleanup'].values()),report)
        self.assertEqual({event['lock'] for event in report['lock_release_observations']},{'owner.lock','retention.lock'})
        for event in report['lock_release_observations']:self.assertEqual(event['open_database_descriptors'],[])

    def quarantine_syscall_boundary(self,boundary,intervention='error',resume=False):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        first=self.call();self.assertEqual(first.returncode,0,first.stderr);original=json.loads(first.stdout)['receipt']
        blob=next(self.workspace.glob('blob-*'));blob_info=blob.stat()
        self.config.update(launch_intent_id='command:r128:'+'e'*32,output_intent_id='command:r128:'+'f'*32,codec='opaque.other');self.write_config()
        _,request=self.quarantine_fixture();destination='stage-quarantine-'+request['intent_id'].split(':')[-1]
        stage=self.workspace/'artifact.stage.pending';stage_info=stage.stat()
        if resume:
            retained,_=self.paused('quarantine-before-commit');retained.kill();retained.communicate()
        process,_=self.paused('quarantine-before-rename')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            sequence=connection.execute('SELECT max(sequence) FROM facts').fetchone()[0]
        report=faults.release_with_fault(process,self.workspace,boundary,intervention=intervention,quarantine_destination=destination)
        self.observations.append({'test':self.id(),'quarantine_syscall_boundary':report,'resumed_destination':resume})
        self.assertEqual(report['status'],'OBSERVED',report);self.assertTrue(all(report['cleanup'].values()),report)
        order=['file-sync','directory-sync'] if resume else ['file-sync','install','directory-sync']
        expected=order if boundary=='control' else order[:order.index(boundary)+1]
        self.assertEqual([event['boundary'] for event in report['events']],expected)
        self.assertEqual(report['events'][0]['path'],str(self.workspace/destination) if resume else str(stage))
        self.assertEqual((report['events'][0]['device'],report['events'][0]['inode']),(stage_info.st_dev,stage_info.st_ino))
        for event in report['events']:
            injected=boundary!='control' and intervention=='error' and event['boundary']==boundary
            self.assertEqual(event['kernel_return'],-errno.ENOSYS if injected else 0)
        if boundary=='control':
            self.assertEqual(report['exit_code'],0,report);self.assertEqual(report['injected'],[]);self.assertIsNone(report['cut'])
            receipt=json.loads(report['stdout'])['quarantine']
        else:
            self.assertEqual(report['stdout'],'')
            if intervention=='kill-after':
                self.assertEqual(report['exit_code'],-signal.SIGKILL);self.assertEqual(report['injected'],[])
                self.assertEqual(report['cut']['boundary'],boundary);self.assertTrue(report['cut']['kill_sent_at_exit_stop'])
            else:
                self.assertEqual(len(report['injected']),1);self.assertIsNone(report['cut'])
                self.assertEqual(report['injected'][0]['delivered_return'],-errno.ENOSPC if boundary=='install' else -errno.EIO)
                self.assertEqual(report['stderr'].strip(),{'file-sync':'ARTIFACT_IO','install':'RESOURCE_LIMIT','directory-sync':'STORAGE_IO'}[boundary])
            with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
                self.assertEqual(connection.execute('PRAGMA quick_check').fetchall(),[('ok',)])
                self.assertEqual(connection.execute('SELECT max(sequence) FROM facts').fetchone()[0],sequence)
                self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='STAGE_QUARANTINE_RETAINED'").fetchone()[0],0)
                self.assertIsNone(connection.execute('SELECT terminal_sequence FROM stage_quarantines').fetchone()[0])
            moved=resume or boundary=='directory-sync' or (boundary=='install' and intervention=='kill-after')
            self.assertEqual(stage.exists(),not moved);retained=self.workspace/destination if moved else stage
            self.assertEqual((retained.stat().st_dev,retained.stat().st_ino,retained.stat().st_size),(stage_info.st_dev,stage_info.st_ino,stage_info.st_size))
            with retained.open('rb') as stream:self.assertEqual('sha256:'+hashlib.file_digest(stream,'sha256').hexdigest(),self.config['expected_digest'])
            result=self.call('quarantine');self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)['quarantine']
        self.assertEqual(receipt['status'],'RETAINED_AT_COMMIT');self.assertEqual(receipt['destination'],destination)
        self.assertFalse(stage.exists());self.assertTrue((self.workspace/destination).exists())
        self.assertEqual((blob.stat().st_ino,blob.stat().st_size),(blob_info.st_ino,blob_info.st_size))
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='STAGE_QUARANTINE_INTENDED'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='STAGE_QUARANTINE_RETAINED'").fetchone()[0],1)
            self.assertIsNone(connection.execute('SELECT terminal_body FROM file_outputs WHERE intent_id=?',(self.config['output_intent_id'],)).fetchone()[0])
        self.assertEqual(self.counter.read_text(),'run\nrun\n');self.write_config();self.assertIn('OUTPUT_RECOVERY_REQUIRED',self.call().stderr)
        self.producer.unlink();self.input.write_text(json.dumps({'intent_id':'command:r128:'+'d'*32}))
        original_read=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(original_read.returncode,0,original_read.stderr);self.assertEqual(json.loads(original_read.stdout)['receipt'],original)
        self.observations.append({'test':self.id(),'same_intent_retention_receipt':receipt,'original_result_preserved':original['result']['record_id'],
            'producer_invocations':2,'pending_output_barrier_preserved':True,'power_loss_qualified':False})

    def test_quarantine_syscall_control_completes_in_durability_order(self):
        self.quarantine_syscall_boundary('control')

    def test_quarantine_file_sync_eio_has_no_false_completion(self):
        self.quarantine_syscall_boundary('file-sync')

    def test_quarantine_noreplace_enospc_has_no_false_completion(self):
        self.quarantine_syscall_boundary('install')

    def test_quarantine_directory_sync_eio_has_no_false_completion(self):
        self.quarantine_syscall_boundary('directory-sync')

    def test_quarantine_death_at_file_sync_exit_recovers_same_intent(self):
        self.quarantine_syscall_boundary('file-sync','kill-after')

    def test_quarantine_death_at_rename_exit_before_directory_sync_recovers_same_intent(self):
        self.quarantine_syscall_boundary('install','kill-after')

    def test_quarantine_death_at_directory_sync_exit_recovers_same_intent(self):
        self.quarantine_syscall_boundary('directory-sync','kill-after')

    def test_quarantine_resumed_destination_file_sync_eio_has_no_false_completion(self):
        self.quarantine_syscall_boundary('file-sync',resume=True)

    def test_quarantine_resumed_destination_directory_sync_eio_has_no_false_completion(self):
        self.quarantine_syscall_boundary('directory-sync',resume=True)

    def test_quarantine_resumed_destination_control_resyncs_before_completion(self):
        self.quarantine_syscall_boundary('control',resume=True)

    def test_quarantine_wrong_observer_destination_is_not_a_reached_fault(self):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        self.quarantine_fixture();process,_=self.paused('quarantine-before-rename')
        report=faults.release_with_fault(process,self.workspace,'install',quarantine_destination='stage-quarantine-'+'0'*32)
        self.observations.append({'test':self.id(),'misbound_quarantine_observer_negative_control':report})
        self.assertEqual(report['status'],'FAILED',report);self.assertEqual(report['error'],'UNEXPECTED_INSTALL_ARGUMENTS')
        self.assertTrue(all(report['cleanup'].values()),report);self.assertEqual(report['injected'],[]);self.assertIsNone(report['cut'])
        self.assertTrue((self.workspace/'artifact.stage.pending').exists());self.assertEqual(list(self.workspace.glob('stage-quarantine-*')),[])
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='STAGE_QUARANTINE_RETAINED'").fetchone()[0],0)

    def test_stage_registration_is_durable_before_any_producer_starts(self):
        process,_=self.paused('after-stage');stage=self.workspace/'artifact.stage.pending';info=stage.stat()
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            raw=connection.execute("SELECT canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'").fetchone()
            self.assertIsNotNone(raw,'stage identity must be durable before producer start');binding=json.loads(raw[0])
        self.assertEqual(binding['launch_id'],self.config['launch_intent_id'])
        self.assertEqual((binding['device'],binding['inode']),(str(info.st_dev),str(info.st_ino)))
        self.assertEqual(binding['locator'],'artifact.stage.pending');self.assertFalse(self.counter.exists())
        process.kill();process.communicate()
        inspected=self.pending_report();self.assertEqual(inspected.returncode,0,inspected.stderr)
        report=json.loads(inspected.stdout)['pending'];self.assertEqual(report['stage_identity'],'MATCHES_REGISTRATION')
        self.assertEqual(report['stage_registration'],binding);self.assertEqual(report['recovery_authority'],'NONE')

    def test_owner_death_before_stage_registration_retains_unbound_stage(self):
        process,_=self.paused('before-stage-registration');stage=self.workspace/'artifact.stage.pending';inode=stage.stat().st_ino
        process.kill();process.communicate()
        inspected=self.pending_report();self.assertEqual(inspected.returncode,0,inspected.stderr)
        report=json.loads(inspected.stdout)['pending'];self.assertIsNone(report['stage_registration'])
        self.assertEqual(report['stage_identity'],'NO_REGISTRATION_AT_CUT');self.assertEqual(stage.stat().st_ino,inode)
        self.assertFalse(self.counter.exists());self.write_config();self.assertIn('UNFINISHED_LAUNCH',self.call().stderr)

    def test_output_permission_requires_registered_stage_identity(self):
        result=self.call('skip-stage-registration');self.assertNotEqual(result.returncode,0)
        self.assertIn('ARTIFACT_STAGE_UNREGISTERED',result.stderr);self.assertFalse(self.counter.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],'REGISTERED')
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'").fetchone()[0],0)

    def stage_replacement_before_permission(self,registered):
        process,_=self.paused('after-stage' if registered else 'before-stage-registration')
        stage=self.workspace/'artifact.stage.pending';retained=self.root/'retained-original-stage';stage.rename(retained)
        stage.write_bytes(b'');stage.chmod(0o600)
        _,error=process.communicate(input='release\n')
        self.assertNotEqual(process.returncode,0);self.assertIn('ARTIFACT_STAGE_BINDING' if registered else 'ARTIFACT_STAGE_REPLACED',error)
        self.assertFalse(self.counter.exists());self.assertTrue(retained.exists())
        if registered:
            report=self.pending_report();self.assertEqual(report.returncode,0,report.stderr)
            self.assertEqual(json.loads(report.stdout)['pending']['stage_identity'],'DIFFERS_FROM_REGISTRATION')
        self.observations.append({'test':self.id(),'stage_registered':registered,'replacement_rejection':error})

    def test_stage_registration_rejects_replaced_creation_handle(self):
        self.stage_replacement_before_permission(False)

    def test_output_permission_rejects_replaced_registered_stage(self):
        self.stage_replacement_before_permission(True)

    def test_install_rechecks_rehashed_stage_registration_against_actual_handle(self):
        process,_=self.paused('before-install')
        with database(self.workspace/'metadata.sqlite') as connection:
            sequence,raw=connection.execute("SELECT sequence,canonical_body FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'").fetchone()
            binding=json.loads(raw);binding['inode']=str(int(binding['inode'])+1)
            encoded=json.dumps(binding,sort_keys=True,separators=(',',':')).encode()
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(encoded,'sha256:'+hashlib.sha256(encoded).hexdigest(),sequence))
        _,error=process.communicate(input='release\n')
        self.assertIn('ARTIFACT_STAGE_BINDING',error)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
        self.observations.append({'test':self.id(),'rehashed_stage_inode_rejected':True,'rejection':error})

    def test_stage_registration_metadata_write_denial_retains_unbound_stage(self):
        old=signal.signal(signal.SIGXFSZ,signal.SIG_IGN)
        try:process,_=self.paused('before-stage-registration',restore_signals=False)
        finally:signal.signal(signal.SIGXFSZ,old)
        wal_limit=(self.workspace/'metadata.sqlite-wal').stat().st_size
        resource.prlimit(process.pid,resource.RLIMIT_FSIZE,(wal_limit,wal_limit))
        _,error=process.communicate(input='release\n');self.assertNotEqual(process.returncode,0)
        self.assertFalse(self.counter.exists());self.assertEqual((self.workspace/'artifact.stage.pending').stat().st_size,0)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='ARTIFACT_STAGE_REGISTERED'").fetchone()[0],0)
        report=self.pending_report();self.assertEqual(report.returncode,0,report.stderr)
        self.assertIsNone(json.loads(report.stdout)['pending']['stage_registration'])
        self.observations.append({'test':self.id(),'registration_wal_limit':wal_limit,'registration_rejection':error,'unbound_stage_retained':True})

    def pending_report(self):
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}))
        return self.call('inspect-pending',env={'PATH':'/nonexistent','HOME':str(self.root)})

    def test_pending_inspection_of_empty_stage_is_passive_and_not_recovery_authority(self):
        process,_=self.paused('after-stage');process.kill();process.communicate()
        self.producer.unlink()
        files=[self.workspace/'metadata.sqlite',self.workspace/'metadata.sqlite-wal',self.workspace/'artifact.stage.pending']
        before={path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in files}
        inspected=self.pending_report();self.assertEqual(inspected.returncode,0,inspected.stderr)
        report=json.loads(inspected.stdout)['pending'];self.assertEqual(report['launch_state'],'INTENT')
        self.assertEqual(report['output_commit'],'NOT_COMMITTED');self.assertEqual(report['recovery_authority'],'NONE')
        self.assertEqual(report['files']['stage']['state'],'PRESENT_UNVERIFIED')
        self.assertEqual(report['files']['stage']['byte_count'],'0');self.assertEqual(report['files']['expected_blob']['state'],'ABSENT')
        self.assertEqual(report['files']['stage']['attribution'],'UNPROVEN_CURRENT_SLOT')
        self.assertEqual(before,{path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in files})
        self.assertFalse(self.counter.exists());self.write_config();self.assertIn('UNFINISHED_LAUNCH',self.call().stderr)

    def test_pending_installed_blob_observation_does_not_claim_verified_availability(self):
        process,_=self.paused('before-commit');process.kill();process.communicate()
        blob=next(self.workspace.glob('blob-*'));blob.write_bytes(b'corrupt')
        inspected=self.pending_report();self.assertEqual(inspected.returncode,0,inspected.stderr)
        report=json.loads(inspected.stdout)['pending'];self.assertEqual(report['launch_state'],'QUIESCENT')
        self.assertEqual(report['files']['stage']['state'],'ABSENT')
        self.assertEqual(report['files']['expected_blob']['state'],'PRESENT_UNVERIFIED')
        self.assertEqual(report['files']['expected_blob']['byte_count'],'7')
        self.assertEqual(report['files']['expected_blob']['content_verification'],'NOT_RUN')
        self.assertEqual(report['expected_bytes'],'1048576');self.write_config()
        self.assertIn('OUTPUT_RECOVERY_REQUIRED',self.call().stderr)

    def test_pending_inspection_joins_launch_at_old_cut_but_labels_files_as_current(self):
        result=self.call('pending-old-cut');self.assertEqual(result.returncode,0,result.stderr)
        report=json.loads(result.stdout)
        self.assertIsNone(report['current_pending']);old=report['prior_pending']
        self.assertEqual(old['launch_state'],'INTENT');self.assertEqual(old['output_commit'],'NOT_COMMITTED')
        self.assertEqual(old['filesystem_scope'],'CURRENT_NONATOMIC_HANDLE_OBSERVATIONS')
        self.assertEqual(old['files']['expected_blob']['state'],'PRESENT_UNVERIFIED')

    def test_pending_inspection_rejects_unsafe_stage_aliases_without_following_them(self):
        process,_=self.paused('after-stage');process.kill();process.communicate()
        stage=self.workspace/'artifact.stage.pending';retained=self.root/'retained-stage';stage.rename(retained)
        outside=self.root/'outside-secret';outside.write_bytes(b'outside secret');outside.chmod(0o600)
        for kind in ('symlink','hardlink','fifo'):
            with self.subTest(kind=kind):
                if kind=='symlink':stage.symlink_to(outside)
                elif kind=='hardlink':os.link(outside,stage)
                else:os.mkfifo(stage,0o600)
                try:
                    result=self.pending_report();self.assertNotEqual(result.returncode,0)
                    self.assertIn('UNSAFE_WORKSPACE_PATH',result.stderr)
                    self.assertEqual(outside.read_bytes(),b'outside secret');self.assertTrue(retained.exists())
                finally:stage.unlink()

    def test_pending_inspection_rejects_inconsistent_launch_projection(self):
        process,_=self.paused('before-install');process.kill();process.communicate()
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("UPDATE launches SET state='INTENT'")
        result=self.pending_report();self.assertIn('CORRUPT_STORE',result.stderr)

    @wall_clock_subject
    def test_pending_inspection_does_not_renew_expired_reader_window(self):
        result=self.call('intent-only');self.assertEqual(result.returncode,0,result.stderr)
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}))
        result=self.call('inspect-pending-expired');self.assertIn('ARTIFACT_DEADLINE',result.stderr)

    def test_pending_inspection_unknown_or_committed_intent_is_not_pending(self):
        self.config['output_intent_id']='command:r128:'+'e'*32
        result=self.pending_report();self.assertEqual(result.returncode,0,result.stderr);self.assertIsNone(json.loads(result.stdout)['pending'])
        self.write_config();result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        result=self.pending_report();self.assertEqual(result.returncode,0,result.stderr);self.assertIsNone(json.loads(result.stdout)['pending'])

    def test_pending_inspection_rejects_rehashed_historical_launch_binding(self):
        process,ready=self.paused('pending-cut-pause');self.assertEqual(ready['state'],'OUTPUT_COMMITTED_BEFORE_PENDING_READ')
        with database(self.workspace/'metadata.sqlite') as connection:
            sequence,raw=connection.execute("SELECT sequence,canonical_body FROM facts WHERE entity_id=? AND kind='LAUNCH_TRANSITION' ORDER BY sequence LIMIT 1",(self.config['launch_intent_id'],)).fetchone()
            body=json.loads(raw);self.assertEqual(body['state'],'INTENT');body['request_digest']='sha256:'+'c'*64
            encoded=json.dumps(body,sort_keys=True,separators=(',',':')).encode()
            connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(encoded,'sha256:'+hashlib.sha256(encoded).hexdigest(),sequence))
        output,error=process.communicate(input='release\n')
        self.assertEqual(output,'');self.assertEqual(error.strip(),'CORRUPT_STORE');self.assertNotEqual(process.returncode,0)
        self.observations.append({'test':self.id(),'historical_launch_binding_rehashed':True,'rejection':error.strip()})

    def test_pending_live_stream_observation_does_not_establish_quiescence(self):
        process,_,handles,_,_=self.stream_fixture()
        result=self.pending_report();self.assertEqual(result.returncode,0,result.stderr)
        report=json.loads(result.stdout)['pending'];self.assertEqual(report['launch_state'],'PERMITTED')
        self.assertEqual(report['files']['stage']['byte_count'],'65536');self.assertEqual(report['recovery_authority'],'NONE')
        for _,handle in handles:self.assertFalse(select.select([handle],[],[],0)[0])
        process.kill();process.communicate()
        for _,handle in handles:self.assertTrue(select.select([handle],[],[])[0])

    def no_early_output(self,launch_state):
        self.assertEqual(list(self.workspace.glob('blob-*')),[])
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('PRAGMA quick_check').fetchall(),[('ok',)])
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],launch_state)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind IN ('BLOB_AVAILABLE_VERIFIED','FILE_OUTPUT_COMMITTED')").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT terminal_body,terminal_sequence FROM file_outputs').fetchone(),(None,None))
        retry=self.call();self.assertIn('UNFINISHED_LAUNCH',retry.stderr)
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}))
        inspected=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertIsNone(json.loads(inspected.stdout)['receipt'])

    def test_owner_death_after_stage_creation_retains_empty_unreferenced_stage(self):
        process,ready=self.paused('after-stage')
        self.assertEqual(ready['state'],'STAGE_CREATED_BEFORE_SPAWN')
        self.assertEqual(Path(f'/proc/{process.pid}/task/{process.pid}/children').read_text().strip(),'')
        stage=self.workspace/'artifact.stage.pending';before=stage.stat();self.assertEqual(before.st_size,0)
        handle=os.pidfd_open(process.pid);self.addCleanup(os.close,handle)
        process.kill();output,error=process.communicate()
        self.assertEqual(process.returncode,-signal.SIGKILL);self.assertTrue(select.select([handle],[],[],0)[0])
        self.assertEqual(output,'');self.assertEqual(error,'');self.assertFalse(self.counter.exists())
        self.assertEqual((stage.stat().st_ino,stage.stat().st_size),(before.st_ino,0))
        self.no_early_output('INTENT')
        self.assertFalse(self.counter.exists())
        self.observations.append({'test':self.id(),'cut':'AFTER_STAGE_BEFORE_SPAWN','owner_reaped':True,'owner_pidfd_dead':True,
            'producer_invocations':0,'retained_stage_bytes':0,'passive_receipt':None})

    def stream_fixture(self,tree=False):
        self.config['mode']='stream-tree-pause' if tree else 'stream-pause';self.write_config()
        process,ready=self.paused('after-release');self.assertEqual(ready['state'],'RELEASED')
        handles=[];records=[]
        def cleanup():
            for record,handle in handles:
                try:
                    if not select.select([handle],[],[],0)[0]:signal.pidfd_send_signal(handle,signal.SIGKILL)
                finally:os.close(handle)
        self.addCleanup(cleanup)
        for role,pid in [('launcher',ready['launcher_pid']),('gate',int(ready['process']['pid']))]:
            handle=os.pidfd_open(pid);handles.append(({'role':role,'pid':pid},handle))
            self.assertFalse(select.select([handle],[],[],0)[0])
        marker=self.producer.with_suffix('.stream-ready')
        def writers():
            try:found=[json.loads(line) for line in marker.read_text().splitlines()]
            except (FileNotFoundError,json.JSONDecodeError):return []
            return found if len(found)==(2 if tree else 1) else []
        # The streaming writers report themselves while the paused owner runs them.
        records=observe_while_alive(writers,lambda:process.poll() is None)
        self.assertEqual({record['role'] for record in records},{'producer','detached-writer'} if tree else {'producer'})
        stage=self.workspace/'artifact.stage.pending';before=stage.stat();self.assertEqual(before.st_size,65536)
        for record in records:
            pid=record['pid'];handle=os.pidfd_open(pid);handles.append((record,handle))
            text=Path(f'/proc/{pid}/stat').read_text()
            self.assertEqual(text[text.rfind(')')+2:].split()[19],record['start_ticks'])
            if record['role']=='detached-writer':
                self.assertEqual(text[text.rfind(')')+2:].split()[3],str(pid))
            self.assertFalse(select.select([handle],[],[],0)[0])
            fd=Path(f'/proc/{pid}/fd/{record["stage_fd"]}');metadata=fd.stat()
            self.assertEqual((metadata.st_dev,metadata.st_ino),(before.st_dev,before.st_ino))
            fdinfo=Path(f'/proc/{pid}/fdinfo/{record["stage_fd"]}').read_text()
            flags=int(next(line.split()[1] for line in fdinfo.splitlines() if line.startswith('flags:')),8)
            self.assertEqual(flags&os.O_ACCMODE,os.O_RDWR)
        return process,ready,handles,stage,before

    def stream_death(self,tree=False):
        process,ready,handles,stage,before=self.stream_fixture(tree)
        process.kill();output,error=process.communicate()
        self.assertEqual(process.returncode,-signal.SIGKILL);self.assertEqual(output,'');self.assertEqual(error,'')
        for _,handle in handles:self.assertTrue(select.select([handle],[],[])[0],'writer/gate/launcher shutdown must be observed')
        self.assertEqual((stage.stat().st_ino,stage.stat().st_size),(before.st_ino,65536))
        self.assertEqual(stage.read_bytes(),b'a'*65536);self.assertEqual(self.counter.read_text(),'run\n')
        self.no_early_output('PERMITTED');self.assertEqual(self.counter.read_text(),'run\n')
        self.observations.append({'test':self.id(),'cut':'DURING_STREAM_WITH_WRITABLE_FDS','processes':[record for record,_ in handles],
            'all_observed_pidfds_dead':True,'owner_reaped':True,'owner_output_eof':True,'retained_stage_bytes':65536,
            'retained_stage_sha256':hashlib.sha256(stage.read_bytes()).hexdigest(),'passive_receipt':None,'durable_launch_state':'PERMITTED'})

    def test_owner_death_during_stream_retains_partial_stage_without_output(self):
        self.stream_death()

    def test_owner_death_during_stream_stops_detached_stage_writer(self):
        self.stream_death(True)

    def test_stream_pause_control_releases_to_real_committed_output(self):
        process,_,handles,_,_=self.stream_fixture()
        self.producer.with_suffix('.stream-release').write_text('release\n')
        output,error=process.communicate();self.assertEqual(process.returncode,0,error)
        result=json.loads(output);self.assertEqual(result['receipt']['result']['payload']['blob_digest'],self.config['expected_digest'])
        for _,handle in handles:self.assertTrue(select.select([handle],[],[])[0])
        self.observations.append({'test':self.id(),'committed_receipt':result['receipt'],'all_observed_pidfds_dead':True})

    @wall_clock_subject
    def test_unreleased_partial_stream_hits_native_deadline_without_output(self):
        process,_,handles,stage,before=self.stream_fixture(True)
        output,error=process.communicate()
        self.assertNotEqual(process.returncode,0);self.assertEqual(error.strip(),'TASK_DEADLINE');self.assertEqual(output,'')
        for _,handle in handles:self.assertTrue(select.select([handle],[],[])[0])
        self.assertEqual((stage.stat().st_ino,stage.stat().st_size),(before.st_ino,65536))
        self.assertEqual(stage.read_bytes(),b'a'*65536);self.no_early_output('PERMITTED')
        self.assertEqual(self.counter.read_text(),'run\n')
        self.observations.append({'test':self.id(),'native_deadline_error':error.strip(),'all_observed_pidfds_dead':True,
            'owner_reaped':True,'owner_output_eof':True,'partial_stage_bytes':65536,'passive_receipt':None})

    def verification_read_boundary(self,intervention,control=False,empty=False):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        if empty:
            self.config.update(size_bytes='0',expected_digest='sha256:'+hashlib.sha256(b'').hexdigest());self.write_config()
        process,ready=self.paused('before-install');self.assertEqual(ready['state'],'WRITERS_QUIESCENT_BEFORE_INSTALL')
        stage=self.workspace/'artifact.stage.pending';before=stage.stat()
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            sequence=connection.execute('SELECT max(sequence) FROM facts').fetchone()[0]
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],'QUIESCENT')
        report=faults.release_with_fault(process,self.workspace,'control' if control else 'verify-read',
            intervention=intervention,observe_reads=True)
        self.observations.append({'test':self.id(),'verification_read_control':report})
        self.assertTrue(all(report['cleanup'].values()),report)
        self.assertEqual(report['status'],'FAILED' if empty else 'OBSERVED',report)
        expected=['verify-read','file-sync','install','directory-sync'] if control else ['verify-read']
        self.assertEqual([event['boundary'] for event in report['events']],expected)
        event=report['events'][0];self.assertEqual(event['syscall'],'read');self.assertEqual(event['requested_bytes'],65536)
        self.assertEqual(event['offset_before'],0);self.assertEqual((event['device'],event['inode']),(before.st_dev,before.st_ino))
        if control:
            self.assertEqual(event['kernel_return'],65536);self.assertEqual(report['exit_code'],0,report)
            self.assertEqual(report['injected'],[]);self.assertIsNone(report['cut'])
            self.assertEqual(json.loads(report['stdout'])['receipt']['result']['payload']['blob_digest'],self.config['expected_digest'])
            return
        if empty:
            self.assertEqual(event['kernel_return'],0);self.assertEqual(report['error'],'CUT_BOUNDARY_NOT_SUCCESSFUL')
            self.assertIsNone(report['cut']);self.assertEqual(report['injected'],[])
            self.assertEqual(report['exit_code'],-signal.SIGKILL)
        elif intervention=='error':
            self.assertEqual(report['exit_code'],1);self.assertEqual(report['stderr'].strip(),'ARTIFACT_IO')
            self.assertEqual(event['kernel_return'],-errno.ENOSYS);self.assertEqual(event['delivered_return'],-errno.EIO)
            self.assertEqual(len(report['injected']),1);self.assertIsNone(report['cut'])
        else:
            self.assertEqual(event['kernel_return'],65536);self.assertEqual(report['exit_code'],-signal.SIGKILL)
            self.assertEqual(report['cut']['boundary'],'verify-read');self.assertTrue(report['cut']['kill_sent_at_exit_stop'])
            self.assertEqual(report['injected'],[]);self.assertNotIn('cancelled_before_execution',event)
        self.assertEqual(report['stdout'],'');self.assertEqual(list(self.workspace.glob('blob-*')),[])
        current=stage.stat();self.assertEqual((current.st_dev,current.st_ino,current.st_size),(before.st_dev,before.st_ino,before.st_size))
        with stage.open('rb') as stream:digest='sha256:'+hashlib.file_digest(stream,'sha256').hexdigest()
        self.assertEqual(digest,self.config['expected_digest'])
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('PRAGMA quick_check').fetchall(),[('ok',)])
            self.assertEqual(connection.execute('SELECT max(sequence) FROM facts').fetchone()[0],sequence)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind IN ('BLOB_AVAILABLE_VERIFIED','FILE_OUTPUT_COMMITTED')").fetchone()[0],0)
            self.assertIsNone(connection.execute('SELECT terminal_body FROM file_outputs').fetchone()[0])
        retry=self.call();self.assertIn('OUTPUT_RECOVERY_REQUIRED',retry.stderr)
        self.producer.unlink();self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}))
        inspected=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertIsNone(json.loads(inspected.stdout)['receipt'])
        self.assertEqual(self.counter.read_text() if self.counter.exists() else '', '' if empty else 'run\n')
        self.observations.append({'test':self.id(),'retained_stage_bytes':current.st_size,'retained_digest':digest,
            'fact_sequence_unchanged':sequence,'passive_receipt':None,'launch_state':'QUIESCENT'})

    def test_final_verification_read_eio_cannot_commit_output(self):
        self.verification_read_boundary('error')

    def test_death_after_first_final_verification_read_cannot_commit_output(self):
        self.verification_read_boundary('kill-after')

    def test_final_verification_read_observer_control_reaches_real_commit(self):
        self.verification_read_boundary('error',control=True)

    def test_empty_stage_eof_cannot_count_as_successful_data_read_crash_cut(self):
        self.verification_read_boundary('kill-after',empty=True)

    def durability_boundary(self,boundary):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        process,ready=self.paused('before-install')
        self.assertEqual(ready['state'],'WRITERS_QUIESCENT_BEFORE_INSTALL')
        report=faults.release_with_fault(process,self.workspace,boundary)
        self.observations.append({'test':self.id(),'durability_syscall_control':report})
        self.assertEqual(report['status'],'OBSERVED',report)
        self.assertTrue(all(report['cleanup'].values()),report)
        if boundary=='control':
            self.assertEqual(report['exit_code'],0,report)
            self.assertEqual([event['boundary'] for event in report['events']],['file-sync','install','directory-sync'])
            self.assertFalse(report['injected'])
            self.assertIsNotNone(json.loads(report['stdout'])['receipt'])
            return
        self.assertEqual(len(report['injected']),1,report)
        self.assertNotEqual(report['exit_code'],0,report)
        self.assertEqual(report['stderr'].strip(),{'file-sync':'ARTIFACT_IO','install':'RESOURCE_LIMIT','directory-sync':'STORAGE_IO'}[boundary])
        self.assertEqual(report['stdout'],'',report)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind IN ('FILE_OUTPUT_COMMITTED','BLOB_AVAILABLE_VERIFIED')").fetchone()[0],0)
            self.assertIsNone(connection.execute('SELECT terminal_sequence FROM file_outputs').fetchone()[0])
        self.assertEqual((self.workspace/'artifact.stage.pending').exists(),boundary!='directory-sync')
        self.assertEqual(len(list(self.workspace.glob('blob-*'))),int(boundary=='directory-sync'))
        retry=self.call();self.assertIn('OUTPUT_RECOVERY_REQUIRED',retry.stderr)
        self.assertEqual(self.counter.read_text(),'run\n')
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}))
        inspected=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(inspected.returncode,0,inspected.stderr)
        self.assertIsNone(json.loads(inspected.stdout)['receipt'])

    def test_syscall_observer_control_commits_only_after_file_install_directory_order(self):
        self.durability_boundary('control')

    def test_file_sync_syscall_error_cannot_commit_output(self):
        self.durability_boundary('file-sync')

    def test_noreplace_install_syscall_error_cannot_commit_output(self):
        self.durability_boundary('install')

    def test_post_install_directory_sync_syscall_error_cannot_commit_output(self):
        self.durability_boundary('directory-sync')

    def observer_stop_limit(self,intervention):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        process,_=self.paused('before-install')
        report=faults.release_with_fault(process,self.workspace,'file-sync',intervention=intervention,max_stops=1)
        self.observations.append({'test':self.id(),'durability_observer_negative_control':report})
        self.assertEqual(report['status'],'FAILED',report)
        self.assertEqual(report['error'],'FAULT_TRACE_STOP_LIMIT',report)
        self.assertTrue(all(report['cleanup'].values()),report)
        self.assertEqual(report['exit_code'],-signal.SIGKILL)
        self.assertEqual(report['injected'],[])
        self.assertIsNone(report['cut'])
        self.assertTrue((self.workspace/'artifact.stage.pending').exists())
        retry=self.call();self.assertIn('OUTPUT_RECOVERY_REQUIRED',retry.stderr)
        self.assertEqual(self.counter.read_text(),'run\n')

    def test_durability_observer_stop_limit_fails_closed_and_reaps_child(self):
        self.observer_stop_limit('error')

    def test_process_death_observer_limit_is_not_a_reached_crash_cut(self):
        self.observer_stop_limit('kill-after')

    def post_syscall_death(self,boundary):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        process,ready=self.paused('before-install')
        self.assertEqual(ready['state'],'WRITERS_QUIESCENT_BEFORE_INSTALL')
        stage=self.workspace/'artifact.stage.pending';original=stage.stat()
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            before=connection.execute('SELECT max(sequence) FROM facts').fetchone()[0]
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],'QUIESCENT')
        report=faults.release_with_fault(process,self.workspace,boundary,intervention='kill-after')
        self.observations.append({'test':self.id(),'post_syscall_process_death':report})
        self.assertEqual(report['status'],'OBSERVED',report)
        self.assertTrue(all(report['cleanup'].values()),report)
        self.assertEqual(report['exit_code'],-signal.SIGKILL,report)
        self.assertEqual(report['injected'],[])
        self.assertEqual(report['cut']['boundary'],boundary)
        self.assertEqual(report['cut']['kernel_return'],0)
        self.assertTrue(report['cut']['kill_sent_at_exit_stop'])
        order=['file-sync','install','directory-sync'];expected=order[:order.index(boundary)+1]
        self.assertEqual([event['boundary'] for event in report['events']],expected)
        for event in report['events']:
            self.assertEqual(event['kernel_return'],0)
            self.assertNotIn('cancelled_before_execution',event)
            self.assertNotIn('delivered_return',event)
        self.assertEqual(report['stdout'],'');self.assertEqual(report['stderr'],'')
        blobs=list(self.workspace.glob('blob-*'))
        self.assertEqual(stage.exists(),boundary=='file-sync')
        self.assertEqual(len(blobs),int(boundary!='file-sync'))
        retained=stage if boundary=='file-sync' else blobs[0];current=retained.stat()
        self.assertEqual((original.st_dev,original.st_ino,original.st_size),(current.st_dev,current.st_ino,current.st_size))
        digest=hashlib.sha256();count=0
        with retained.open('rb') as stream:
            while chunk:=stream.read(65536):digest.update(chunk);count+=len(chunk)
        self.assertEqual('sha256:'+digest.hexdigest(),self.config['expected_digest'])
        self.assertEqual(count,int(self.config['size_bytes']))
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('PRAGMA quick_check').fetchall(),[('ok',)])
            self.assertEqual(connection.execute('PRAGMA foreign_key_check').fetchall(),[])
            self.assertEqual(connection.execute('SELECT max(sequence) FROM facts').fetchone()[0],before)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind IN ('FILE_OUTPUT_COMMITTED','BLOB_AVAILABLE_VERIFIED')").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT terminal_body, terminal_sequence FROM file_outputs').fetchone(),(None,None))
        retry=self.call();self.assertIn('OUTPUT_RECOVERY_REQUIRED',retry.stderr)
        self.assertEqual(self.counter.read_text(),'run\n');self.producer.unlink()
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}))
        inspected=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertIsNone(json.loads(inspected.stdout)['receipt'])
        self.observations.append({'test':self.id(),'retained_bytes':count,'retained_digest':'sha256:'+digest.hexdigest(),
            'retained_inode':current.st_ino,'fact_sequence_unchanged':before,'passive_receipt':None,'producer_invocations':1,
            'retained_state':'STAGED' if boundary=='file-sync' else 'INSTALLED_UNREFERENCED',
            'durability_claim':'PROCESS_DEATH_ONLY_NOT_POWER_LOSS'})

    def test_process_death_after_successful_file_sync_has_no_output_reference(self):
        self.post_syscall_death('file-sync')

    def test_process_death_after_successful_noreplace_install_has_no_output_reference(self):
        self.post_syscall_death('install')

    def test_process_death_after_successful_directory_sync_has_no_output_reference(self):
        self.post_syscall_death('directory-sync')

    def equal_object_boundary(self,boundary,intervention='error'):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        first=self.call();self.assertEqual(first.returncode,0,first.stderr)
        original=json.loads(first.stdout)['receipt'];original_intent=self.config['output_intent_id']
        blob=next(self.workspace.glob('blob-*'));original_blob=blob.stat()
        self.config.update(launch_intent_id='command:r128:'+'c'*32,output_intent_id='command:r128:'+'f'*32,codec='opaque.other')
        self.write_config();process,_=self.paused('before-install')
        stage=self.workspace/'artifact.stage.pending';original_stage=stage.stat()
        self.assertNotEqual(original_stage.st_ino,original_blob.st_ino)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            before=connection.execute('SELECT max(sequence) FROM facts').fetchone()[0]
        report=faults.release_with_fault(process,self.workspace,boundary,intervention=intervention)
        self.observations.append({'test':self.id(),'equal_object_syscall_control':report})
        self.assertEqual(report['status'],'OBSERVED',report);self.assertTrue(all(report['cleanup'].values()),report)
        order=['file-sync','install','existing-file-sync','stage-unlink','directory-sync']
        expected=order if boundary=='control' else order[:order.index(boundary)+1]
        self.assertEqual([event['boundary'] for event in report['events']],expected)
        self.assertEqual(report['events'][1]['kernel_return'],-errno.EEXIST)  # Real collision, not injected.
        self.assertNotIn('cancelled_before_execution',report['events'][1])
        for event in report['events']:
            if event['boundary']=='install':continue
            self.assertEqual(event['kernel_return'],-errno.ENOSYS if boundary!='control' and intervention=='error' and event['boundary']==boundary else 0)
            if event['boundary']=='existing-file-sync':
                self.assertEqual((event['device'],event['inode']),(original_blob.st_dev,original_blob.st_ino))
            if intervention=='kill-after':
                self.assertNotIn('cancelled_before_execution',event);self.assertNotIn('delivered_return',event)
        if boundary=='control':
            self.assertEqual(report['exit_code'],0,report);self.assertEqual(report['injected'],[])
            second=json.loads(report['stdout']);self.assertTrue(second['blob']['existing_object_verified'])
            self.assertNotEqual(second['receipt']['result']['record_id'],original['result']['record_id'])
        elif intervention=='kill-after':
            self.assertEqual(report['exit_code'],-signal.SIGKILL,report);self.assertEqual(report['injected'],[])
            self.assertEqual(report['cut']['boundary'],boundary);self.assertEqual(report['cut']['kernel_return'],0)
            self.assertTrue(report['cut']['kill_sent_at_exit_stop']);self.assertEqual(report['stdout'],'');self.assertEqual(report['stderr'],'')
        else:
            self.assertNotEqual(report['exit_code'],0,report);self.assertEqual(len(report['injected']),1)
            self.assertEqual(report['injected'][0]['boundary'],boundary)
            self.assertEqual(report['injected'][0]['delivered_return'],-errno.EIO)
            self.assertEqual(report['stderr'].strip(),'STORAGE_IO' if boundary=='directory-sync' else 'ARTIFACT_IO')
            self.assertEqual(report['stdout'],'')
        current=blob.stat()
        self.assertEqual((current.st_dev,current.st_ino,current.st_size,current.st_mtime_ns),
            (original_blob.st_dev,original_blob.st_ino,original_blob.st_size,original_blob.st_mtime_ns))
        with blob.open('rb') as stream:digest='sha256:'+hashlib.file_digest(stream,'sha256').hexdigest()
        self.assertEqual(digest,self.config['expected_digest']);self.assertEqual(len(list(self.workspace.glob('blob-*'))),1)
        stage_remains=boundary=='existing-file-sync' or (boundary=='stage-unlink' and intervention=='error')
        self.assertEqual(stage.exists(),stage_remains)
        if stage_remains:
            self.assertEqual(stage.stat().st_ino,original_stage.st_ino)
            with stage.open('rb') as stream:self.assertEqual('sha256:'+hashlib.file_digest(stream,'sha256').hexdigest(),digest)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('PRAGMA quick_check').fetchall(),[('ok',)])
            self.assertEqual(connection.execute('PRAGMA foreign_key_check').fetchall(),[])
            self.assertEqual(json.loads(connection.execute('SELECT terminal_body FROM file_outputs WHERE intent_id=?',(original_intent,)).fetchone()[0]),original)
            completed=2 if boundary=='control' else 1
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],completed)
            for kind in ('BLOB_AVAILABLE_VERIFIED','FILE_OUTPUT_COMMITTED'):
                self.assertEqual(connection.execute('SELECT count(*) FROM facts WHERE kind=?',(kind,)).fetchone()[0],completed)
            if boundary!='control':
                self.assertEqual(connection.execute('SELECT max(sequence) FROM facts').fetchone()[0],before)
                self.assertEqual(connection.execute('SELECT terminal_body,terminal_sequence FROM file_outputs WHERE intent_id=?',(self.config['output_intent_id'],)).fetchone(),(None,None))
        if boundary!='control':
            retry=self.call();self.assertIn('OUTPUT_RECOVERY_REQUIRED',retry.stderr)
        self.assertEqual(self.counter.read_text(),'run\nrun\n');self.producer.unlink()
        for intent,expected_receipt in ((original_intent,original),(self.config['output_intent_id'],second['receipt'] if boundary=='control' else None)):
            self.input.write_text(json.dumps({'intent_id':intent}))
            inspected=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
            self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertEqual(json.loads(inspected.stdout)['receipt'],expected_receipt)
        self.observations.append({'test':self.id(),'original_result_preserved':original['result']['record_id'],
            'original_blob_inode_preserved':original_blob.st_ino,'verified_digest':digest,'stage_retained':stage_remains,
            'new_output_committed':boundary=='control','producer_invocations':2,'power_loss_qualified':False})

    def test_equal_object_observer_control_commits_after_sync_unlink_directory_order(self):
        self.equal_object_boundary('control')

    def test_equal_object_file_sync_error_preserves_original_result(self):
        self.equal_object_boundary('existing-file-sync')

    def test_equal_object_stage_unlink_error_preserves_original_result(self):
        self.equal_object_boundary('stage-unlink')

    def test_equal_object_directory_sync_error_preserves_original_result(self):
        self.equal_object_boundary('directory-sync')

    def test_equal_object_death_after_file_sync_preserves_original_result(self):
        self.equal_object_boundary('existing-file-sync','kill-after')

    def test_equal_object_death_after_stage_unlink_preserves_original_result(self):
        self.equal_object_boundary('stage-unlink','kill-after')

    def test_equal_object_death_after_directory_sync_preserves_original_result(self):
        self.equal_object_boundary('directory-sync','kill-after')

    def test_unequal_existing_blob_cannot_count_as_reached_equal_sync_fault(self):
        spec=importlib.util.spec_from_file_location('rustflow_artifact_faults',ROOT/'tools/artifact_faults.py')
        faults=importlib.util.module_from_spec(spec);spec.loader.exec_module(faults)
        first=self.call();self.assertEqual(first.returncode,0,first.stderr)
        original=json.loads(first.stdout)['receipt'];original_intent=self.config['output_intent_id']
        blob=next(self.workspace.glob('blob-*'));blob.write_bytes(b'corrupt existing bytes')
        self.config.update(launch_intent_id='command:r128:'+'c'*32,output_intent_id='command:r128:'+'f'*32,codec='opaque.other')
        self.write_config();process,_=self.paused('before-install')
        report=faults.release_with_fault(process,self.workspace,'existing-file-sync')
        self.observations.append({'test':self.id(),'equal_sync_not_reached_negative_control':report})
        self.assertEqual(report['status'],'FAILED',report);self.assertEqual(report['error'],'FAULT_NOT_REACHED')
        self.assertTrue(all(report['cleanup'].values()),report);self.assertEqual(report['injected'],[]);self.assertIsNone(report['cut'])
        self.assertEqual(report['stderr'].strip(),'ARTIFACT_OBJECT_COLLISION')
        self.assertEqual([event['boundary'] for event in report['events']],['file-sync','install'])
        self.assertEqual(blob.read_bytes(),b'corrupt existing bytes');self.assertTrue((self.workspace/'artifact.stage.pending').exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(json.loads(connection.execute('SELECT terminal_body FROM file_outputs WHERE intent_id=?',(original_intent,)).fetchone()[0]),original)
            self.assertIsNone(connection.execute('SELECT terminal_body FROM file_outputs WHERE intent_id=?',(self.config['output_intent_id'],)).fetchone()[0])
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='FILE_OUTPUT_COMMITTED'").fetchone()[0],1)
        retry=self.call();self.assertIn('OUTPUT_RECOVERY_REQUIRED',retry.stderr);self.assertEqual(self.counter.read_text(),'run\nrun\n')

    def test_durable_blob_before_metadata_commit_never_creates_a_result_reference(self):
        process,ready=self.paused('before-commit');self.assertEqual(ready['state'],'DURABLE_BLOB_BEFORE_OUTPUT_COMMIT')
        self.assertEqual(ready['replacement_error'],'OUTPUT_RECOVERY_REQUIRED')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM file_outputs WHERE terminal_sequence IS NOT NULL').fetchone()[0],0)
        self.assertEqual(len(list(self.workspace.glob('blob-*'))),1)
        process.kill();process.wait()
        retry=subprocess.run([str(self.driver),'run',str(self.workspace),str(self.profile),str(self.input)],capture_output=True,text=True)
        self.assertIn('OUTPUT_RECOVERY_REQUIRED',retry.stderr);self.assertEqual(self.counter.read_text(),'run\n')
        self.observations.append({'test':self.id(),'before_commit':ready,'owner_returncode':process.returncode,'retry_error':retry.stderr})

    def test_intent_is_durable_before_any_stage_or_result_exists(self):
        result=self.call('intent-only');self.assertEqual(result.returncode,0,result.stderr)
        self.assertFalse((self.workspace/'artifact.stage.pending').exists());self.assertEqual(list(self.workspace.glob('blob-*')),[])
        self.assertFalse(self.counter.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='FILE_OUTPUT_INTENDED'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_lost_ack_replays_original_result_without_producer_or_python_path(self):
        process,ready=self.paused('after-commit');self.assertEqual(ready['state'],'OUTPUT_COMMIT_BEFORE_ACK');original=ready['receipt']
        process.kill();process.wait();self.producer.unlink()
        for _ in range(2):
            result=self.call(env={'PATH':'/nonexistent','HOME':str(self.root)})
            self.assertEqual(result.returncode,0,result.stderr);data=json.loads(result.stdout)
            self.assertTrue(data['replayed']);self.assertEqual(data['receipt'],original)
        self.assertEqual(self.counter.read_text(),'run\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='FILE_OUTPUT_COMMITTED'").fetchone()[0],1)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='BLOB_AVAILABLE_VERIFIED'").fetchone()[0],1)
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],1)
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}));inspected=self.call('inspect',env={'PATH':'/nonexistent','HOME':str(self.root)})
        self.assertEqual(inspected.returncode,0,inspected.stderr);self.assertEqual(json.loads(inspected.stdout)['receipt'],original)
        self.observations.append({'test':self.id(),'original_receipt':original,'producer_invocations':1})

    def test_result_identity_binds_codec_and_old_cut_cannot_see_new_output(self):
        from test_environment_store import content_id
        first=self.call();self.assertEqual(first.returncode,0,first.stderr);one=json.loads(first.stdout)
        self.assertFalse(one['prior_cut_has_output']);record=one['receipt']['result']
        self.assertEqual(set(record['payload']),{'codec','codec_version','schema_id','value','blob_digest','byte_count'})
        self.assertEqual(record['record_id'],content_id('result',record['payload']))
        self.assertEqual(record['payload']['blob_digest'],self.config['expected_digest'])
        self.config.update(launch_intent_id='command:r128:'+'c'*32,output_intent_id='command:r128:'+'f'*32,codec='opaque.other');self.write_config()
        second=self.call();self.assertEqual(second.returncode,0,second.stderr);two=json.loads(second.stdout)
        self.assertNotEqual(record['record_id'],two['receipt']['result']['record_id']);self.assertTrue(two['blob']['existing_object_verified'])
        self.assertEqual(two['receipt']['checks'],'NOT_RUN');self.assertEqual(two['receipt']['publication'],'NOT_PUBLISHED')
        self.assertEqual(two['receipt']['workflow_lineage'],'ARGV_LAUNCH_ONLY');self.assertEqual(two['receipt']['reuse_eligibility'],'NOT_EVALUATED')

    def test_changed_same_output_intent_is_a_collision_not_another_execution(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        self.config['codec']='opaque.changed';self.write_config();changed=self.call()
        self.assertIn('INTENT_COLLISION',changed.stderr);self.assertEqual(self.counter.read_text(),'run\n')

    def test_content_changed_after_install_cannot_use_an_old_install_capability(self):
        process,_=self.paused('before-commit');blob=next(self.workspace.glob('blob-*'));blob.write_bytes(b'changed after sync')
        _,error=process.communicate(input='release\n')
        self.assertNotEqual(process.returncode,0);self.assertIn('ARTIFACT_INSTALL_REPLACED',error)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='FILE_OUTPUT_COMMITTED'").fetchone()[0],0)
        self.observations.append({'test':self.id(),'rejection':error,'result_not_committed':True})

    def test_stale_owner_cannot_commit_durable_content(self):
        process,_=self.paused('before-commit')
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute('UPDATE workspace_header SET generation=generation+1')
        _,error=process.communicate(input='release\n');self.assertIn('STALE_OWNER',error)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
        self.observations.append({'test':self.id(),'rejection':error,'result_not_committed':True})

    def test_metadata_failure_rolls_back_result_availability_and_completion_together(self):
        old=signal.signal(signal.SIGXFSZ,signal.SIG_IGN)
        try:process,_=self.paused('before-commit',restore_signals=False)
        finally:signal.signal(signal.SIGXFSZ,old)
        wal_limit=(self.workspace/'metadata.sqlite-wal').stat().st_size
        resource.prlimit(process.pid,resource.RLIMIT_FSIZE,(wal_limit,wal_limit))
        _,error=process.communicate(input='release\n')
        self.assertNotEqual(process.returncode,0)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind IN ('FILE_OUTPUT_COMMITTED','BLOB_AVAILABLE_VERIFIED')").fetchone()[0],0)
            self.assertIsNone(connection.execute('SELECT terminal_sequence FROM file_outputs').fetchone()[0])
        self.assertEqual(len(list(self.workspace.glob('blob-*'))),1)
        self.observations.append({'test':self.id(),'injection':'ACTUAL_RLIMIT_FSIZE_WAL_GROWTH_DENIAL','wal_limit_bytes':wal_limit,
            'rejection':error,'all_output_facts_rolled_back':True})

    def test_corrupt_blob_blocks_passive_read_without_rewriting_old_receipt(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)['receipt']
        blob=next(self.workspace.glob('blob-*'));blob.write_bytes(b'corrupt')
        self.input.write_text(json.dumps({'intent_id':self.config['output_intent_id']}));read=self.call('inspect')
        self.assertIn('CORRUPT_ARTIFACT',read.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(json.loads(connection.execute('SELECT terminal_body FROM file_outputs').fetchone()[0]),receipt)

    def test_deleted_output_projection_cannot_turn_a_committed_result_into_reexecution(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute('DELETE FROM file_outputs')
        repeated=self.call();self.assertIn('CORRUPT_STORE',repeated.stderr);self.assertEqual(self.counter.read_text(),'run\n')

    def test_result_birth_sequence_must_join_its_immutable_availability_fact(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute("UPDATE records SET created_sequence=1 WHERE domain='result'")
        repeated=self.call();self.assertIn('CORRUPT_STORE',repeated.stderr);self.assertEqual(self.counter.read_text(),'run\n')

    def test_producer_cannot_write_one_byte_past_the_committed_file_size_bound(self):
        self.config['mode']='overrun';self.write_config();result=self.call()
        self.assertNotEqual(result.returncode,0)
        self.assertLessEqual((self.workspace/'artifact.stage.pending').stat().st_size,int(self.config['size_bytes']))
        self.assertIn('OUTPUT_PRODUCER_FAILED',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_native_limit_is_exact_at_user_entry_and_cannot_be_raised(self):
        self.config['mode']='limit-probe';self.write_config();result=self.call()
        self.assertEqual(result.returncode,0,result.stderr);data=json.loads(result.stdout)
        log=bytes.fromhex(data['process_result']['log_hex']).decode()
        probe=json.loads(next(line.removeprefix('FILE_LIMIT_PROBE ') for line in log.splitlines() if line.startswith('FILE_LIMIT_PROBE ')))
        self.assertEqual(probe,{'soft':1048576,'hard':1048576,'raise_denied':True,'after':[1048576,1048576]})
        self.assertEqual(data['receipt']['producer_file_size_limit_bytes'],'1048576')
        self.observations.append({'test':self.id(),'kernel_limit_probe':probe})

    def test_descendant_inherits_hard_limit_and_cannot_extend_the_staging_file(self):
        self.config['mode']='limit-child-probe';self.write_config();result=self.call()
        self.assertEqual(result.returncode,0,result.stderr);data=json.loads(result.stdout)
        log=bytes.fromhex(data['process_result']['log_hex']).decode()
        probe=json.loads(next(line.removeprefix('CHILD_FILE_LIMIT_PROBE ') for line in log.splitlines() if line.startswith('CHILD_FILE_LIMIT_PROBE ')))
        self.assertEqual(probe,{'soft':1048576,'hard':1048576,'raise_denied':True,'overrun_denied':True})
        self.assertEqual(data['receipt']['result']['payload']['byte_count'],'1048576')
        self.observations.append({'test':self.id(),'descendant_kernel_limit_probe':probe})

    def test_zero_limit_means_empty_output_not_unlimited_growth(self):
        self.config.update(size_bytes='0',expected_digest='sha256:'+hashlib.sha256(b'').hexdigest());self.write_config()
        result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['receipt']['result']['payload']['byte_count'],'0')

    def test_zero_limit_rejects_even_the_first_output_byte(self):
        self.config.update(size_bytes='0',expected_digest='sha256:'+hashlib.sha256(b'').hexdigest(),mode='overrun');self.write_config()
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertIn('OUTPUT_PRODUCER_FAILED',result.stderr)
        self.assertEqual((self.workspace/'artifact.stage.pending').stat().st_size,0)

    def test_infinite_or_noncanonical_limit_requests_fail_before_producer_start(self):
        for value,error in (('18446744073709551615','INVALID_FILE_SIZE_LIMIT'),('9223372036854775808','INVALID_FILE_SIZE_LIMIT'),
            ('0100','INVALID_COUNTER'),('-1','INVALID_COUNTER')):
            self.config['size_bytes']=value;self.write_config();result=self.call()
            self.assertNotEqual(result.returncode,0);self.assertIn(error,result.stderr)
            self.assertFalse(self.counter.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)

    def test_output_intent_rejects_a_launch_without_a_bound_file_limit(self):
        result=self.call('missing-limit');self.assertIn('OUTPUT_FILE_LIMIT_REQUIRED',result.stderr)
        self.assertFalse(self.counter.exists());self.assertFalse((self.workspace/'artifact.stage.pending').exists())

    def test_output_intent_rejects_a_different_committed_file_limit(self):
        result=self.call('mismatched-limit');self.assertIn('OUTPUT_FILE_LIMIT_REQUIRED',result.stderr)
        self.assertFalse(self.counter.exists());self.assertFalse((self.workspace/'artifact.stage.pending').exists())

    def test_lower_inherited_hard_limit_is_explicitly_unavailable_before_user_code(self):
        wrapper='import os,resource,sys; resource.setrlimit(resource.RLIMIT_FSIZE,(524288,524288)); os.execv(sys.argv[1],sys.argv[1:])'
        result=subprocess.run([sys.executable,'-I','-S','-B','-c',wrapper,str(self.driver),'run',str(self.workspace),str(self.profile),str(self.input)],
            capture_output=True,text=True)
        self.assertNotEqual(result.returncode,0);self.assertIn('FILE_SIZE_LIMIT_UNAVAILABLE',result.stderr)
        self.assertFalse(self.counter.exists());self.assertEqual((self.workspace/'artifact.stage.pending').stat().st_size,0)
        self.observations.append({'test':self.id(),'inherited_hard_bytes':524288,'requested_bytes':1048576,
            'exit_code':result.returncode,'stderr':result.stderr,'user_code_started':False})

    def test_ftruncate_cannot_grow_a_managed_stage_past_the_bound(self):
        self.config['mode']='truncate-overrun';self.write_config();result=self.call()
        self.assertNotEqual(result.returncode,0);self.assertIn('OUTPUT_PRODUCER_FAILED',result.stderr)
        self.assertEqual((self.workspace/'artifact.stage.pending').stat().st_size,1048576)

    def test_file_limit_above_selected_staging_capacity_fails_before_launch(self):
        self.config['size_bytes']=str(int(json.loads(PROFILE.read_text())['limits']['staging_bytes'])+1);self.write_config()
        result=self.call();self.assertIn('RESOURCE_LIMIT',result.stderr);self.assertFalse(self.counter.exists())
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)


if __name__=='__main__':unittest.main()
