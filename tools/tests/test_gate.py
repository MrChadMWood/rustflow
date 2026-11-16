"""Native gate/store integration: actual namespace processes and effect sentinels."""
import json
import hashlib
import os
from pathlib import Path
import select
from store_fixtures import database
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / 'profiles/candidates/gate-linux.json'


class NativeGate(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []
        env = dict(os.environ, CARGO_HOME=str(ROOT / '.cargo-home'))
        build = subprocess.run(['cargo','build','--locked','--offline','-p','flow-runtime','--example','gated_command','--example','python_bootstrap',
                                '-p','flow-cli','--bin','flow'],cwd=ROOT,env=env,capture_output=True,text=True)
        if build.returncode:
            raise AssertionError('Native durable gate must build: ' + build.stderr)
        target = ROOT / os.environ.get('CARGO_TARGET_DIR','target')
        cls.driver = target / 'debug/examples/gated_command'
        cls.python_driver = target / 'debug/examples/python_bootstrap'
        cls.flow = target / 'debug/flow'

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_GATE_EVIDENCE')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT/'target'):
                raise AssertionError('Gate evidence must remain inside target')
            with Path(destination).open('x',encoding='utf-8') as stream:
                json.dump(cls.observations,stream,indent=2)
                stream.write('\n')

    def observe(self, event, **data):
        self.observations.append({'case':self.id(), 'event':event, **data})

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='native-gate-',dir=ROOT/'target')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.workspace = self.root / 'workspace'
        init = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(PROFILE),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(init.returncode,0,init.stdout+init.stderr)
        self.marker = self.root/'effect.json'
        self.request = self.root/'request.json'
        self.args = ['space argument','$(not-a-shell)','; not interpreted','--json']
        self.handles = {}
        self.request.write_text(json.dumps({'argv':[sys.executable,'-I','-S',str(ROOT/'tests/fixtures/process_tree/argv_target.py'),str(self.marker),*self.args],
            'cwd':str(self.root),'environment':{}}))

    def argv(self, mode):
        return [str(self.driver),mode,str(self.workspace),str(PROFILE),str(self.request)]

    def paused(self,mode):
        process = subprocess.Popen(self.argv(mode),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
                                   text=True,env=dict(os.environ,RF_GATE_CANARY='must-not-reach-target'))
        launcher = {}
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=10)
            self.observe('owner_reaped',pid=process.pid,returncode=process.returncode)
            if launcher:
                try:
                    dead = bool(select.select([launcher['handle']],[],[],2)[0])
                    self.observe('launcher_exit_observed',pid=launcher['pid'],dead=dead)
                    self.assertTrue(dead, 'trusted namespace launcher must not remain alive')
                finally:
                    os.close(launcher['handle'])
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[],10)[0],'gate readiness deadline')
        line = process.stdout.readline()
        self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        ready = json.loads(line)
        launcher.update(pid=ready['launcher_pid'],handle=os.pidfd_open(ready['launcher_pid']))
        self.assertFalse(select.select([launcher['handle']],[],[],0)[0], 'launcher must first be observed alive')
        self.observe('gate_boundary',mode=mode,owner_pid=process.pid,ready=ready,marker_exists=self.marker.exists())
        return process,ready

    def test_no_body_before_committed_permission_then_literal_argv(self):
        process,ready = self.paused('before-permission')
        self.assertFalse(self.marker.exists())
        self.assertEqual(ready['state'],'REGISTERED')
        output,error = process.communicate(input='release\n',timeout=15)
        self.assertEqual(process.returncode,0,error)
        result = json.loads(output)
        self.assertEqual(result['exit_code'],0)
        self.assertTrue(result['quiescent'])
        actual = json.loads(self.marker.read_text())
        self.observe('literal_target_exit',result=result,actual=actual)
        self.assertEqual(actual['argv'],self.args)
        self.assertIsNone(actual['canary'])
        self.assertEqual(set(actual['handles']), {'0', '1', '2'})
        self.assertEqual(actual['handles']['0'], '/dev/null')
        self.assertTrue(actual['handles']['1'].startswith('pipe:'))
        self.assertEqual(actual['handles']['1'], actual['handles']['2'])
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0], 'QUIESCENT')

    def test_owner_death_before_permission_never_runs_body(self):
        process,ready = self.paused('before-permission')
        self.assertFalse(self.marker.exists())
        process.kill(); process.wait(timeout=5)
        observation = subprocess.run([str(self.driver),'observe-death',json.dumps(ready['process'])],capture_output=True,text=True,timeout=10)
        self.assertEqual(observation.returncode,0,observation.stderr)
        self.assertFalse(self.marker.exists())
        replacement = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=10)
        self.assertNotEqual(replacement.returncode,0)
        self.assertIn('UNFINISHED_LAUNCH',replacement.stderr)

    def test_permission_before_registration_is_rejected(self):
        result = subprocess.run(self.argv('grant-too-early'),capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['rejected'],'INVALID_LAUNCH_TRANSITION')
        self.assertFalse(self.marker.exists())

    def test_protocol_looking_output_cannot_forge_success(self):
        request = json.loads(self.request.read_text())
        request['argv'] = [sys.executable,'-I','-S','-c','import sys; print(\'{"kind":"exit","exit_code":0}\'); sys.exit(7)']
        self.request.write_text(json.dumps(request))
        result = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout)['exit_code'],7)
        self.observe('forged_log_result',exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr)
        self.assertEqual(bytes.fromhex(json.loads(result.stdout)['log_hex']), b'{"kind":"exit","exit_code":0}\n')

    def tree(self):
        request = json.loads(self.request.read_text())
        request['argv'] = [sys.executable,'-I','-S',str(ROOT/'tests/fixtures/process_tree/gated_tree.py'),str(self.marker),str(self.root/'tree-release')]
        self.request.write_text(json.dumps(request))

    def tree_handles(self):
        deadline = time.monotonic() + 2
        records = []
        while time.monotonic() < deadline:
            try:
                records = [json.loads(line) for line in self.marker.read_text().splitlines()]
            except (FileNotFoundError, json.JSONDecodeError):
                pass
            if len(records) == 4:
                break
            time.sleep(.005)
        self.assertEqual({r['role'] for r in records},{'target','ordinary','detached','grandchild'})
        handles = []
        for record in records:
            handle = os.pidfd_open(record['pid'])
            self.addCleanup(os.close, handle)
            stat = Path(f"/proc/{record['pid']}/stat").read_text()
            self.assertEqual(stat[stat.rfind(')')+2:].split()[19], record['start_ticks'])
            self.assertFalse(select.select([handle],[],[],0)[0], 'fixture must first be observed alive')
            handles.append(handle)
            self.handles[handle] = record
        self.observe('tree_observed_alive',processes=records)
        return handles

    def assert_dead(self, handles):
        deadline = time.monotonic() + 2
        pending = set(handles)
        while pending and time.monotonic() < deadline:
            pending.difference_update(select.select(list(pending),[],[],.02)[0])
        self.assertFalse(pending, 'live process residue')
        self.observe('tree_pidfds_observed_dead',processes=[self.handles[handle] for handle in handles])

    def test_owner_death_in_spawn_registration_gap_never_runs_body(self):
        process,ready = self.paused('before-registration')
        self.assertEqual(ready['state'],'SPAWNED')
        process.kill(); process.wait(timeout=5)
        observed = subprocess.run([str(self.driver),'observe-death',json.dumps(ready['process'])],capture_output=True,text=True,timeout=5)
        self.assertEqual(observed.returncode,0,observed.stderr)
        self.assertFalse(self.marker.exists())
        replacement = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertIn('UNFINISHED_LAUNCH',replacement.stderr)

    def test_committed_permission_without_release_does_not_run_body(self):
        process,ready = self.paused('before-release')
        self.assertEqual(ready['state'],'PERMITTED')
        self.assertFalse(self.marker.exists())
        process.kill(); process.wait(timeout=5)
        observed = subprocess.run([str(self.driver),'observe-death',json.dumps(ready['process'])],capture_output=True,text=True,timeout=5)
        self.assertEqual(observed.returncode,0,observed.stderr)
        self.assertFalse(self.marker.exists())

    def test_owner_death_after_release_stops_entire_live_tree(self):
        self.tree()
        process,ready = self.paused('after-release')
        self.assertEqual(ready['state'],'RELEASED')
        handles = self.tree_handles()
        process.kill(); process.wait(timeout=5)
        self.assert_dead(handles)
        observed = subprocess.run([str(self.driver),'observe-death',json.dumps(ready['process'])],capture_output=True,text=True,timeout=5)
        self.assertEqual(observed.returncode,0,observed.stderr)
        replacement = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertIn('UNFINISHED_LAUNCH',replacement.stderr)

    def test_success_waits_for_namespace_descendant_death(self):
        self.tree()
        process,_ = self.paused('after-release')
        handles = self.tree_handles()
        (self.root/'tree-release').touch()
        output,error = process.communicate(timeout=10)
        self.assertEqual(process.returncode,0,error)
        self.assertTrue(json.loads(output)['quiescent'])
        self.assert_dead(handles)

    def test_deadline_stops_live_tree_and_retains_replacement_barrier(self):
        self.tree()
        process,_ = self.paused('after-release')
        handles = self.tree_handles()
        _,error = process.communicate(timeout=10)
        self.assertNotEqual(process.returncode,0)
        self.assertIn('TASK_DEADLINE',error)
        self.observe('deadline_exit',exit_code=process.returncode,stderr=error)
        self.assert_dead(handles)
        replacement = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertIn('UNFINISHED_LAUNCH',replacement.stderr)

    def test_output_budget_fails_closed(self):
        request = json.loads(self.request.read_text())
        request['argv'] = [sys.executable,'-I','-S','-c','import os; os.write(1,b"x"*1000000)']
        self.request.write_text(json.dumps(request))
        result = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=10)
        self.assertNotEqual(result.returncode,0)
        self.assertIn('RESOURCE_LIMIT',result.stderr)
        self.observe('output_limit_exit',exit_code=result.returncode,stderr=result.stderr)

    def test_isolated_interpreter_skips_real_startup_hooks(self):
        environment = self.root/'hook-env'
        created = subprocess.run([sys.executable,'-I','-m','venv','--without-pip',str(environment)],capture_output=True,text=True,timeout=15)
        self.assertEqual(created.returncode,0,created.stderr)
        interpreter = environment/'bin/python'
        site = environment/'lib'/f'python{sys.version_info.major}.{sys.version_info.minor}'/'site-packages'
        pth_marker, site_marker = self.root/'pth-effect', self.root/'site-effect'
        (site/'canary.pth').write_text(f'import pathlib; pathlib.Path({str(pth_marker)!r}).write_text("unexpected pth")\n')
        (site/'sitecustomize.py').write_text(f'import pathlib; pathlib.Path({str(site_marker)!r}).write_text("unexpected site")\n')
        control = subprocess.run([str(interpreter),'-c','pass'],capture_output=True,text=True,timeout=5)
        self.assertEqual(control.returncode,0,control.stderr)
        self.assertTrue(pth_marker.exists(), 'negative control must actually execute .pth')
        self.assertTrue(site_marker.exists(), 'negative control must actually execute sitecustomize')
        pth_marker.unlink(); site_marker.unlink()
        request = json.loads(self.request.read_text())
        request['argv'][0] = str(interpreter)
        self.request.write_text(json.dumps(request))
        process,_ = self.paused('before-permission')
        self.assertFalse(pth_marker.exists()); self.assertFalse(site_marker.exists()); self.assertFalse(self.marker.exists())
        _,error = process.communicate(input='release\n',timeout=10)
        self.assertEqual(process.returncode,0,error)
        self.assertTrue(self.marker.exists())
        self.assertFalse(pth_marker.exists()); self.assertFalse(site_marker.exists())
        self.observe('startup_hooks',negative_control_executed_pth_and_site=True,after_isolated_grant_pth=pth_marker.exists(),after_isolated_grant_site=site_marker.exists())

    def prepare_python_worker(self):
        self.driver = self.python_driver
        self.request.write_text(json.dumps({'interpreter':sys.executable,'cwd':str(self.root)}))
        for module in ('json','socket','sitecustomize','usercustomize','task'):
            (self.root/f'{module}.py').write_text(f'open({str(self.marker)!r},"w").write("unauthorized import")\nraise RuntimeError("untrusted import")\n')

    def test_native_python_worker_hello_is_bound_and_shutdown_is_observed(self):
        self.prepare_python_worker()
        process,ready = self.paused('before-permission')
        self.assertEqual(ready['state'],'REGISTERED')
        self.assertFalse(self.marker.exists())
        gate_pid = ready['process']['pid']
        children = Path(f'/proc/{gate_pid}/task/{gate_pid}/children').read_text().strip()
        self.assertEqual(children,'','no interpreter process may start before durable permission')
        self.observe('python_prepermission_children',gate_pid=gate_pid,children=children)
        output,error = process.communicate(input='release\n',timeout=10)
        self.assertEqual(process.returncode,0,error)
        result = json.loads(output)
        self.assertEqual(result['exit_code'],0)
        self.assertTrue(result['quiescent'])
        self.assertTrue(result['bootstrap_build_id'].startswith('sha256:'))
        self.assertFalse(self.marker.exists())
        self.observe('native_python_bootstrap_exit',result=result)

    def test_native_python_accept_is_not_task_permission_and_owner_loss_stops_worker(self):
        self.prepare_python_worker()
        process,ready = self.paused('after-accept')
        self.assertEqual(ready['state'],'ACCEPT_SENT')
        self.assertFalse(self.marker.exists())
        gate_pid = ready['process']['pid']
        children = Path(f'/proc/{gate_pid}/task/{gate_pid}/children').read_text().split()
        self.assertEqual(len(children),1)
        handle = os.pidfd_open(int(children[0]))
        self.addCleanup(os.close,handle)
        stat = Path(f'/proc/{children[0]}/stat').read_text()
        self.handles[handle] = {'role':'python-bootstrap','pid':int(children[0]),'start_ticks':stat[stat.rfind(')')+2:].split()[19]}
        self.assertFalse(select.select([handle],[],[],0)[0])
        self.observe('python_worker_observed_alive',process=self.handles[handle])
        process.kill(); process.wait(timeout=5)
        self.assert_dead([handle])
        observed = subprocess.run([str(type(self).driver),'observe-death',json.dumps(ready['process'])],capture_output=True,text=True,timeout=5)
        self.assertEqual(observed.returncode,0,observed.stderr)
        self.assertFalse(self.marker.exists())
        replacement = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertIn('UNFINISHED_LAUNCH',replacement.stderr)

    def test_native_python_rejects_unreviewed_interpreter_before_launch(self):
        self.prepare_python_worker()
        self.request.write_text(json.dumps({'interpreter':'/bin/true','cwd':str(self.root)}))
        result = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertNotEqual(result.returncode,0)
        self.assertIn('UNREVIEWED_INTERPRETER',result.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],0)
        self.assertFalse(self.marker.exists())
        self.observe('unreviewed_interpreter_rejected',exit_code=result.returncode,stderr=result.stderr)

    def test_native_python_deadline_is_not_reset_after_accept(self):
        self.prepare_python_worker()
        process,_ = self.paused('after-accept')
        time.sleep(3.2)
        _,error = process.communicate(input='release\n',timeout=5)
        self.assertNotEqual(process.returncode,0)
        self.assertIn('IPC_DEADLINE',error)
        self.assertFalse(self.marker.exists())
        replacement = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertIn('UNFINISHED_LAUNCH',replacement.stderr)
        self.observe('python_absolute_deadline',exit_code=process.returncode,stderr=error)

    def terminal_paused(self, mode):
        request = json.loads(self.request.read_text())
        request['argv'] = [sys.executable,'-I','-S','-c',
            'import sys; f=open(sys.argv[1],"a"); f.write("effect\\n"); f.close(); print("receipt-log"); sys.exit(7)',str(self.marker)]
        self.request.write_text(json.dumps(request))
        process = subprocess.Popen(self.argv(mode),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=5)
            self.observe('terminal_owner_reaped',pid=process.pid,returncode=process.returncode)
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[],10)[0],'terminal readiness deadline')
        line = process.stdout.readline()
        self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing terminal readiness')
        ready = json.loads(line)
        self.observe('terminal_boundary',mode=mode,ready=ready)
        self.assertEqual(self.marker.read_text(),'effect\n')
        return process,ready

    def test_lost_terminal_ack_replays_receipt_without_reexecuting(self):
        process,ready = self.terminal_paused('after-terminal-commit')
        self.assertEqual(ready['state'],'TERMINAL_COMMITTED')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            original = json.loads(connection.execute('SELECT body FROM launches').fetchone()[0])
            facts = connection.execute("SELECT count(*) FROM facts WHERE kind='LAUNCH_TRANSITION'").fetchone()[0]
        self.assertEqual(facts,4,'intent, registration, permission and terminal fact must each be appended once')
        process.kill(); process.wait(timeout=5)
        for _ in range(2):
            replay = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
            self.assertEqual(replay.returncode,0,replay.stderr)
            result = json.loads(replay.stdout)
            self.assertTrue(result['replayed'])
            self.assertEqual(result['receipt'],original)
            self.assertEqual(result['exit_code'],7)
            self.assertIsNone(result['log_hex'],'transient logs must not be fabricated on replay')
            self.assertEqual(self.marker.read_text(),'effect\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='LAUNCH_TRANSITION'").fetchone()[0],facts)
            self.assertEqual(connection.execute('SELECT count(*) FROM launches').fetchone()[0],1)
        self.observe('terminal_receipt_replayed',receipt=original,launch_facts=facts,effects=1)
        changed = json.loads(self.request.read_text())
        changed['argv'][-1] = str(self.root/'different-effect')
        self.request.write_text(json.dumps(changed))
        collision = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertNotEqual(collision.returncode,0)
        self.assertIn('INTENT_COLLISION',collision.stderr)
        self.assertFalse((self.root/'different-effect').exists())

    def test_owner_death_before_terminal_commit_retains_barrier(self):
        process,ready = self.terminal_paused('before-terminal-commit')
        self.assertEqual(ready['state'],'EXIT_OBSERVED')
        process.kill(); process.wait(timeout=5)
        replay = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertNotEqual(replay.returncode,0)
        self.assertIn('UNFINISHED_LAUNCH',replay.stderr)
        self.assertEqual(self.marker.read_text(),'effect\n')
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT state FROM launches').fetchone()[0],'PERMITTED')

    def test_forged_quiescent_index_cannot_clear_unfinished_barrier(self):
        process,_ = self.terminal_paused('before-terminal-commit')
        process.kill(); process.wait(timeout=5)
        with database(self.workspace/'metadata.sqlite') as connection:
            generation = connection.execute('SELECT generation FROM workspace_header').fetchone()[0]
            connection.execute("UPDATE launches SET state='QUIESCENT'")
        replay = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertNotEqual(replay.returncode,0)
        self.assertIn('CORRUPT_STORE',replay.stderr)
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            self.assertEqual(connection.execute('SELECT generation FROM workspace_header').fetchone()[0],generation)
        self.assertEqual(self.marker.read_text(),'effect\n')

    def test_digest_valid_malformed_terminal_receipt_is_not_replayed(self):
        process,_ = self.terminal_paused('after-terminal-commit')
        process.kill(); process.wait(timeout=5)
        with database(self.workspace/'metadata.sqlite') as connection:
            original,sequence = connection.execute('SELECT body,last_sequence FROM launches').fetchone()
            generation = connection.execute('SELECT generation FROM workspace_header').fetchone()[0]
        original = json.loads(original)
        limits = json.loads(PROFILE.read_text())['limits']
        metadata_cap = int(limits['metadata_document_bytes'])
        query_cap = int(limits['query_bytes'])

        def image():
            with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
                return {table: connection.execute(f'SELECT * FROM {table} ORDER BY rowid').fetchall()
                        for table in ('workspace_header','facts','intents','launches','records','runtime_admissions',
                                      'task_completions','read_projection_versions')}

        def replace(body):
            raw = json.dumps(body,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
            digest = 'sha256:'+hashlib.sha256(raw).hexdigest()
            with database(self.workspace/'metadata.sqlite') as connection:
                connection.execute('UPDATE launches SET body=?,body_digest=?',(raw,digest))
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',(raw,digest,sequence))
            return len(raw)

        variants = []
        for name in ('exit-type','extra-field','sequence','process-identity','unknown-padding','over-metadata'):
            body = json.loads(json.dumps(original))
            error = 'CORRUPT_STORE'
            if name == 'exit-type': body['observed_exit']['exit_code'] = '7'
            elif name == 'extra-field': body['observed_exit']['worker_said_success'] = True
            elif name == 'sequence': body['committed_sequence'] = str(sequence+1)
            elif name == 'process-identity':
                body['process']['start_ticks'] = '001'
                body['observed_exit']['process']['start_ticks'] = '001'
            elif name == 'unknown-padding':
                body['padding'] = 'x'*(query_cap+1)
                # Store opening authenticates the terminal head before its
                # getter: a query response cap cannot mask this schema error.
            else:
                body['padding'] = 'x'*(metadata_cap+1)
                error = 'RESOURCE_LIMIT'
            variants.append((name,body,error))
        for name,body,error in variants:
            with self.subTest(name=name):
                try:
                    size = replace(body)
                    if name == 'unknown-padding':
                        self.assertGreater(size,query_cap)
                        self.assertLessEqual(size,metadata_cap)
                    if name == 'over-metadata': self.assertGreater(size,metadata_cap)
                    before = image()
                    replay = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
                    self.assertNotEqual(replay.returncode,0)
                    self.assertEqual(replay.stderr.strip(),error)
                    self.observe('malformed_terminal_rejected',variant=name,error=replay.stderr.strip(),
                        raw_bytes=size,metadata_cap=metadata_cap,query_response_cap=query_cap,no_mutation=True)
                    self.assertEqual(image(),before)
                    self.assertEqual(self.marker.read_text(),'effect\n')
                    with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
                        self.assertEqual(connection.execute('SELECT generation FROM workspace_header').fetchone()[0],generation)
                finally:
                    replace(original)

        # Reach the native getter separately, with its ordinary opening already
        # successful against valid history. No preflight/owner fence is bypassed.
        process = subprocess.Popen(self.argv('receipt-open'),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate(timeout=5)
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[],10)[0])
        self.assertEqual(json.loads(process.stdout.readline()),{'state':'RECEIPT_STORE_OPEN'})
        try:
            size = replace(dict(original,padding='x'*(metadata_cap+1)))
            before = image()
            output,error = process.communicate(input='release\n',timeout=5)
            self.assertNotEqual(process.returncode,0,output)
            self.assertEqual(error.strip(),'RESOURCE_LIMIT')
            self.assertEqual(image(),before)
            self.observe('already_open_terminal_metadata_rejected',raw_bytes=size,metadata_cap=metadata_cap,
                stdout=output,stderr=error,exit_code=process.returncode,no_mutation_after_open=True)
        finally:
            replace(original)
        before = image()
        replay = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertTrue(json.loads(replay.stdout)['replayed'])
        self.assertEqual(json.loads(replay.stdout)['receipt'],original)
        self.assertEqual(self.marker.read_text(),'effect\n')
        after = image()
        self.assertEqual({key: value for key,value in after.items() if key not in ('workspace_header','facts','read_projection_versions')},
                         {key: value for key,value in before.items() if key not in ('workspace_header','facts','read_projection_versions')})
        added = set(after['facts'])-set(before['facts'])
        self.assertTrue(set(before['facts']).issubset(set(after['facts'])))
        self.assertEqual(len(added),1)
        self.assertEqual({row[4] for row in added},{'OWNER_ACQUIRED'})
        self.observe('restored_terminal_replayed',receipt=json.loads(replay.stdout)['receipt'],effect_count=1,
            owner_acquired_facts=1)

    def test_missing_launch_projection_cannot_hide_terminal_history(self):
        process,_ = self.terminal_paused('after-terminal-commit')
        process.kill(); process.wait(timeout=5)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('DELETE FROM launches')
        replay = subprocess.run(self.argv('run'),capture_output=True,text=True,timeout=5)
        self.assertNotEqual(replay.returncode,0)
        self.assertIn('CORRUPT_STORE',replay.stderr)
        self.assertEqual(self.marker.read_text(),'effect\n')

    def test_explicit_abort_reports_actual_gate_death_launcher_reap_and_log_eof(self):
        process,ready=self.paused('stop-registered')
        self.assertFalse(self.marker.exists())
        output,error=process.communicate(input='release\n',timeout=10)
        self.assertEqual(process.returncode,0,error)
        report=json.loads(output)
        self.assertEqual(report['state'],'QUIESCENT')
        self.assertTrue(report['gate_exited']); self.assertTrue(report['launcher_reaped']); self.assertTrue(report['log_eof'])
        observed=subprocess.run([str(self.driver),'observe-death',json.dumps(ready['process'])],capture_output=True,text=True,timeout=5)
        self.assertEqual(observed.returncode,0,observed.stderr)
        self.assertFalse(self.marker.exists())
        self.observe('explicit_abort_observed',report=report)

    def test_expired_invocation_cannot_release_a_previously_committed_native_permit(self):
        process,ready=self.paused('before-release')
        self.assertEqual(ready['state'],'PERMITTED')
        time.sleep(10.1)
        _,error=process.communicate(input='release\n',timeout=8)
        self.assertNotEqual(process.returncode,0)
        self.assertIn('INVOCATION_DEADLINE',error)
        self.assertFalse(self.marker.exists())
        self.observe('expired_native_permit_rejected',stderr=error)

    def test_native_exit_wait_keeps_original_invocation_deadline(self):
        began=self.root/'began'
        request=json.loads(self.request.read_text())
        request['argv']=[sys.executable,'-I','-S','-c',
            'from pathlib import Path; import time,sys; Path(sys.argv[1]).write_text("started"); time.sleep(2); Path(sys.argv[2]).write_text("late")',str(began),str(self.marker)]
        self.request.write_text(json.dumps(request))
        process,_=self.paused('before-release')
        time.sleep(9.1)
        _,error=process.communicate(input='release\n',timeout=8)
        self.assertNotEqual(process.returncode,0)
        self.assertIn('DEADLINE',error)
        self.assertTrue(began.exists(),'fixture must start before the original invocation deadline')
        self.assertFalse(self.marker.exists(),'task deadline cannot extend the remaining invocation budget')
        self.observe('native_invocation_deadline_preserved',started=began.exists(),late_effect=self.marker.exists(),stderr=error)

    def test_native_permit_rechecks_actual_owner_generation_before_release(self):
        process,_=self.paused('before-release')
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE workspace_header SET generation=generation+1')
        _,error=process.communicate(input='release\n',timeout=8)
        self.assertNotEqual(process.returncode,0)
        self.assertIn('STALE_OWNER',error)
        self.assertFalse(self.marker.exists())
        self.observe('native_permit_generation_rechecked',stderr=error)
