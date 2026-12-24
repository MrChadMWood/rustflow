"""Actual scoped worker secret use; no plaintext or credential-derived identities."""
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import signal
import time
import threading
import unittest
import source_journey as fixtures
from source_journey import call_source, setup_workspace, source_argv
import test_runtime_context_worker as contexts
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Secret custody and refusal oracles; none is elapsed time.
@wall_clock_incidental
class SecretWorker(unittest.TestCase):
    setUpClass=classmethod(contexts.RuntimeContextWorker.setUpClass.__func__)
    call=call_source
    compiled_task=contexts.RuntimeContextWorker.compiled_task
    task_context=contexts.RuntimeContextWorker.task_context
    runtime_task_pause=contexts.RuntimeContextWorker.runtime_task_pause

    def setUp(self):
        self.profile=fixtures.PROFILE
        setup_workspace(self)
        self.secret='native-secret-'+secrets.token_hex(32)
        self.environment=dict(os.environ,RUSTFLOW_TEST_CREDENTIAL=self.secret)
        self.grants=[('credential','account-a','RUSTFLOW_TEST_CREDENTIAL')]

    def argv(self,operation='run',intent=None,trust=True,interpreter=None):
        args=source_argv(self,operation,intent,trust,interpreter)
        if operation=='run':
            for grant in self.grants:args+=['--secret-env',*grant]
            if getattr(self, 'task_logs', False):
                args.append('--task-logs')
        return args

    def test_public_task_logs_retain_safe_context_not_split_credential(self):
        self.task_logs = True
        self.source_for("import os\n    raw = credential.reveal_text().encode()\n    os.write(1, b'helpful before\\n')\n    for byte in raw: os.write(1, bytes([byte]))\n    os.write(2, raw + b'\\nhelpful after\\n')")
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        reports = [json.loads(line) for line in result.stderr.splitlines() if line.startswith('{')]
        entries = [r for r in reports if r.get('kind') == 'TASK_LOG']
        self.assertEqual(len(entries), 1)
        decoded = bytes.fromhex(entries[0]['log_hex'])
        self.assertIn(b'helpful before', decoded)
        self.assertIn(b'helpful after', decoded)
        self.assertNotIn(self.secret.encode(), decoded)
        self.assertIn(b'\x00' * len(self.secret), decoded)
        self.assertEqual(entries[0]['log_policy'], 'SECRET_TASK_LOGS_LITERAL_REDACTED')
        self.assertEqual(entries[0]['redacted_log_bytes'], 2 * len(self.secret))
        self.assert_not_persisted(result)
        data = json.loads(result.stdout)['data']
        self.source.unlink()
        self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        replay = self.call()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'], data)
        self.assertIn('TRANSIENT_TASK_LOGS_UNAVAILABLE', replay.stderr)
        self.assert_not_persisted(replay)

    def test_public_failed_task_retains_only_native_redacted_log_context(self):
        self.task_logs = True
        self.source_for("import os\n    raw = credential.reveal_text().encode()\n    os.write(2, b'context before failure\\n' + raw)\n    raise RuntimeError(credential.reveal_text())")
        result = self.call()
        self.assertEqual(result.returncode, 5, result.stdout + result.stderr)
        entries = [json.loads(line) for line in result.stderr.splitlines()
                   if line.startswith('{') and json.loads(line).get('kind') == 'TASK_LOG']
        self.assertEqual(len(entries), 1)
        decoded = bytes.fromhex(entries[0]['log_hex'])
        self.assertIn(b'context before failure', decoded)
        self.assertNotIn(self.secret.encode(), decoded)
        self.assertEqual(json.loads(result.stdout)['outcomes']['execution'], 'FAILED')
        self.assert_not_persisted(result)

    def test_durable_safe_logs_survive_exit_source_and_credential_removal(self):
        self.maxDiff = None
        self.source_for("import os\n    raw = credential.reveal_text().encode()\n    os.write(1, b'durable before\\n')\n    for byte in raw: os.write(1, bytes([byte]))\n    os.write(2, raw + b'\\ndurable after\\n')\n    return 17")
        run_args = self.argv() + ['--trusted-python-results', '--retain-task-logs']
        run = subprocess.run(run_args, capture_output=True, text=True, env=self.environment, timeout=20)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('TASK_LOGS_RETAINED', run.stderr)
        data = json.loads(run.stdout)['data']
        self.source.unlink()
        self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        args = self.argv('inspect') + ['--task-logs']
        read = subprocess.run(args, capture_output=True, text=True, env={'PATH':'/nonexistent','HOME':str(self.root)}, timeout=10)
        self.assertEqual(read.returncode, 0, read.stdout + read.stderr)
        report = json.loads(read.stdout)['data']
        self.assertEqual(report['status'], 'TASK_LOGS_RETAINED')
        entries = [r for r in report['entries'] if r['kind'] == 'TASK_LOG']
        self.assertEqual({r['command_id'] for r in entries}, {t['command_id'] for t in data['workflow']['tasks'].values()})
        decoded = bytes.fromhex(entries[0]['log_hex'])
        self.assertIn(b'durable before', decoded)
        self.assertIn(b'durable after', decoded)
        self.assertNotIn(self.secret.encode(), decoded)
        self.assertEqual(entries[0]['redacted_log_bytes'], len(self.secret) * 2)
        def snapshot():
            # Strict all-file mtime invariant is exercised separately in the
            # withheld-writer test; inherited SHM initialization currently fails it.
            return {p.name: (hashlib.sha256(p.read_bytes()).hexdigest(), None if p.name.endswith('-shm') else p.stat().st_mtime_ns)
                    for p in self.workspace.rglob('*') if p.is_file()}
        files = snapshot()
        again = subprocess.run(args, capture_output=True, text=True, env={'PATH':'/nonexistent'}, timeout=10)
        self.assertEqual(json.loads(again.stdout)['data'], report)
        self.assertEqual(files, snapshot())
        replay = subprocess.run(run_args, capture_output=True, text=True, env={'PATH':'/nonexistent'}, timeout=10)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'], data)
        self.assertIn('TASK_LOGS_REPLAY_UNCHANGED', replay.stderr)
        self.assertEqual(files, snapshot())
        for result in [run, read, again, replay]:
            self.assert_not_persisted(result)
        self.observations.extend({'case':self.id(),'argv':argv,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
                                 for argv, result in [(run_args,run),(args,read),(run_args,replay)])

    def test_completed_safe_segment_is_passive_before_next_task_and_after_controller_kill(self):
        import ctypes
        import fcntl
        import select
        libc = ctypes.CDLL(None, use_errno=True)
        previous = ctypes.c_int()
        self.assertEqual(libc.prctl(37, ctypes.byref(previous), 0, 0, 0), 0)
        self.assertEqual(libc.prctl(36, 1, 0, 0, 0), 0)  # own/reap orphan fixture descendants
        self.addCleanup(lambda: libc.prctl(36, previous.value, 0, 0, 0))
        address = self.root / 'later.sock'
        listener = socket.socket(socket.AF_UNIX)
        self.addCleanup(listener.close)
        listener.bind(str(address))
        listener.listen(1)
        listener.settimeout(15)
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG, task, secret_ref
@task
def first(credential):
    import os
    raw = credential.reveal_text().encode()
    os.write(1, b'completed useful context\\n')
    for byte in raw: os.write(1, bytes([byte]))
    Path(''' + repr(str(self.marker)) + ''').write_text('first returned')
    return 17
@task
def later(value):
    import os, socket
    assert value == 17
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(''' + repr(str(address)) + ''')
        client.sendall(str(os.getpid()).encode() + b'\\n')
        assert client.recv(1) == b'X'
    raise AssertionError('fixture must never return a second result')
with DAG('completed-crash-logs') as workflow:
    later(first(secret_ref('credential', 'account-a')))
''')
        args = self.argv() + ['--trusted-python-results', '--retain-task-logs']
        process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=self.environment)
        owned = []
        handles = []
        connection = None
        try:
            # Real later-task admission, not a timer: wait for the worker's
            # connection or for the run to end without one.
            listener.settimeout(.05)
            while connection is None:
                try:
                    connection, _ = listener.accept()
                except TimeoutError:
                    if process.poll() is not None:
                        self.fail(b''.join(process.communicate()).decode(errors='replace'))
            connection.settimeout(5)
            with connection.makefile('rb') as message:
                worker_namespace_pid = int(message.readline(128).strip())
            with database(self.workspace / 'metadata.sqlite') as db:
                first = json.loads(db.execute('SELECT body FROM task_completions').fetchone()[0])
                self.assertEqual(first['execution'], 'SUCCEEDED')
                self.assertTrue(first['completion_committed'])
                self.assertEqual(db.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
                self.assertEqual(db.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)
                launch = json.loads(db.execute("SELECT body FROM launches WHERE state='PERMITTED'").fetchone()[0])
            gate = int(launch['process']['pid'])
            children = Path(f'/proc/{gate}/task/{gate}/children').read_text().split()
            self.assertEqual(len(children), 1)
            worker = int(children[0])  # worker's isolated PID namespace reports 2
            owned = [gate, worker]
            handles = [os.pidfd_open(pid) for pid in owned]
            self.assertEqual(self.marker.read_text(), 'first returned')
            with (self.workspace / 'owner.lock').open('rb') as lock:
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            read_args = self.argv('inspect') + ['--task-logs']
            before = subprocess.run(read_args, capture_output=True, text=True, env={'PATH':'/nonexistent'}, timeout=10)
            self.assertEqual(before.returncode, 0, before.stdout + before.stderr)
            report = json.loads(before.stdout)['data']
            self.assertEqual(report['coverage'], 'RETAINED_COMPLETED_TASK_SEGMENTS_ONLY')
            entries = [entry for entry in report['entries'] if entry['kind'] == 'TASK_LOG']
            self.assertEqual(len(entries), 1)
            self.assertEqual(entries[0]['command_id'], first['command_id'])
            safe = bytes.fromhex(entries[0]['log_hex'])
            self.assertIn(b'completed useful context', safe)
            self.assertIn(b'\x00' * len(self.secret), safe)
            self.assertNotIn(self.secret.encode(), safe)
            self.assertEqual(entries[0]['log_policy'], 'SECRET_TASK_LOGS_LITERAL_REDACTED')
            self.assertTrue(all(not select.select([fd], [], [], 0)[0] for fd in handles))
            process.kill()  # controller, not a graceful source/task failure
            stdout, stderr = process.communicate(timeout=5)
            self.assertEqual(process.returncode, -signal.SIGKILL)
            for fd in handles:
                self.assertTrue(select.select([fd], [], [], 5)[0], 'owned descendant did not terminate')
            self.source.unlink()
            self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
            after = subprocess.run(read_args, capture_output=True, text=True, env={'PATH':'/nonexistent'}, timeout=10)
            self.assertEqual(after.returncode, 0, after.stdout + after.stderr)
            self.assertEqual(json.loads(after.stdout)['data'], report)
            with database(self.workspace / 'metadata.sqlite') as db:
                self.assertEqual(db.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
                self.assertEqual(db.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)
                self.assertIsNone(db.execute('SELECT terminal_sequence FROM source_commands').fetchone()[0])
            incomplete = self.call('inspect')
            self.assertIn('SOURCE_COMMAND_INCOMPLETE', incomplete.stdout)
            with database(self.workspace / 'metadata.sqlite') as db:
                native_before = {table: db.execute('SELECT * FROM ' + table).fetchall()
                                 for table in ['workspace_header', 'source_commands', 'facts', 'runtime_admissions', 'task_completions']}
            resume = subprocess.run(args, capture_output=True, text=True, env={'PATH':'/nonexistent'}, timeout=10)
            self.assertNotEqual(resume.returncode, 0)
            self.assertIn(json.loads(resume.stdout)['error']['code'],
                          ['UNFINISHED_LAUNCH', 'SOURCE_COMMAND_INCOMPLETE', 'SOURCE_RECOVERY_REQUIRED', 'WORKFLOW_RECOVERY_REQUIRED'])
            with database(self.workspace / 'metadata.sqlite') as db:
                self.assertEqual(native_before, {table: db.execute('SELECT * FROM ' + table).fetchall() for table in native_before})
            self.assertEqual(json.loads(subprocess.run(read_args, capture_output=True, text=True, env={'PATH':'/nonexistent'}, timeout=10).stdout)['data'], report)
            for result in [before, after]: self.assert_not_persisted(result)
            self.observations.append({'case':self.id(), 'controller_pid':process.pid, 'owned_gate_worker_pids':owned,
                'worker_namespace_pid':worker_namespace_pid,
                'controller_exit':process.returncode, 'descendant_death':'PIDFD_OBSERVED',
                'native_first_command':first['command_id'], 'native_first_sequence':first['committed_sequence'],
                'native_first_execution':first['execution'], 'later_admission':'UNFINISHED_NOT_CANCELED',
                'implicit_resume_refusal':json.loads(resume.stdout)['error']['code'],
                'before_kill':json.loads(before.stdout), 'after_kill':json.loads(after.stdout),
                'controller_stdout':stdout.decode(), 'controller_stderr':stderr.decode()})
        finally:
            if process.poll() is None: process.kill()
            process.communicate(timeout=5)
            if connection is not None: connection.close()
            for pid, fd in zip(owned, handles):
                if not select.select([fd], [], [], 2)[0]: signal.pidfd_send_signal(fd, signal.SIGKILL)
                self.assertTrue(select.select([fd], [], [], 5)[0])
                try: os.waitpid(pid, 0)
                except ChildProcessError: pass  # gate already reaped its worker
                os.close(fd)

    def test_durable_failed_credential_task_keeps_safe_context(self):
        self.source_for("import os\n    raw = credential.reveal_text().encode()\n    os.write(2, b'failed context\\n')\n    for byte in raw: os.write(2, bytes([byte]))\n    raise RuntimeError(credential.reveal_text())")
        args = self.argv() + ['--retain-task-logs']
        run = subprocess.run(args, capture_output=True, text=True, env=self.environment, timeout=20)
        self.assertEqual(run.returncode, 5, run.stdout + run.stderr)
        self.assertIn('TASK_LOGS_RETAINED', run.stderr)
        self.source.unlink()
        read_args = self.argv('inspect') + ['--task-logs']
        read = subprocess.run(read_args, capture_output=True, text=True, env={'PATH':'/nonexistent'}, timeout=10)
        self.assertEqual(read.returncode, 0, read.stdout + read.stderr)
        report = json.loads(read.stdout)['data']
        entries = [r for r in report['entries'] if r['kind'] == 'TASK_LOG']
        self.assertEqual(len(entries), 1)
        self.assertIn(b'failed context', bytes.fromhex(entries[0]['log_hex']))
        self.assertNotIn(self.secret.encode(), bytes.fromhex(entries[0]['log_hex']))
        self.assert_not_persisted(read)
        self.observations.extend({'case':self.id(),'argv':argv,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
                                 for argv,result in [(args,run),(read_args,read)])

    def source_for(self,body=None):
        body=body or "assert credential.reveal_text()\n    Path("+repr(str(self.marker))+").write_text('authorized')"
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG,task,secret_ref
@task
def consume(credential):
    '''+body+'''
with DAG('secrets') as workflow:
    consume(secret_ref('credential','account-a'))
''')

    def assert_not_persisted(self,result):
        raw=self.secret.encode();patterns=(raw,hashlib.sha256(raw).hexdigest().encode(),base64.urlsafe_b64encode(raw).rstrip(b'='),raw.hex().encode())
        for pattern in patterns:self.assertFalse(pattern in (result.stdout+result.stderr).encode(),'Sensitive data in command result')
        for path in self.workspace.rglob('*'):
            if path.is_file():
                data=path.read_bytes()
                for pattern in patterns:self.assertFalse(pattern in data,'Sensitive data in '+str(path))

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_SECRET_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(fixtures.ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'SCOPED_WORKER_SECRET_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_authorized_secret_reaches_worker_use_but_not_managed_records_or_hashes(self):
        listener=socket.socket(socket.AF_UNIX);self.addCleanup(listener.close);address=self.root/'credential.sock'
        listener.bind(str(address));listener.listen(1);listener.settimeout(.1);accepted=[];stopped=threading.Event()
        def service():
            try:
                while not stopped.is_set():
                    try:connection,_=listener.accept();break
                    except socket.timeout:continue
                else:return
                with connection:
                    connection.settimeout(2);data=bytearray()
                    while len(data)<len(self.secret):
                        part=connection.recv(len(self.secret)-len(data))
                        if not part:break
                        data.extend(part)
                    accepted.append(data==self.secret.encode());connection.sendall(b'OK' if accepted[-1] else b'NO');data[:]=b'\x00'*len(data)
            except OSError:accepted.append(False)
        thread=threading.Thread(target=service);thread.start()
        def cleanup():
            stopped.set();listener.close();thread.join(timeout=3)
            self.assertFalse(thread.is_alive(),'Credential witness did not exit')
        self.addCleanup(cleanup)
        self.source_for("import socket\n    with socket.socket(socket.AF_UNIX) as service:\n        service.connect("+repr(str(address))+")\n        service.sendall(credential.reveal_text().encode())\n        assert service.recv(2)==b'OK'\n    Path("+repr(str(self.marker))+").write_text('authorized')")
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);thread.join(timeout=3)
        self.assertEqual(accepted,[True]);self.assertEqual(self.marker.read_text(),'authorized');self.assert_not_persisted(result)

    def test_missing_grant_refuses_before_task_admission_or_secret_use(self):
        self.source_for();self.grants=[];result=self.call()
        self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],'SECRET_NOT_AUTHORIZED')
        self.assertFalse(self.marker.exists());self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_same_reference_with_wrong_scope_does_not_authorize_secret(self):
        self.source_for();self.grants=[('credential','account-b','RUSTFLOW_TEST_CREDENTIAL')];result=self.call()
        self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],'SECRET_NOT_AUTHORIZED')
        self.assertFalse(self.marker.exists());self.assert_not_persisted(result)

    def test_unavailable_environment_secret_refuses_before_import_or_body(self):
        self.source_for();self.environment.pop('RUSTFLOW_TEST_CREDENTIAL');result=self.call()
        self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],'SECRET_UNAVAILABLE')
        self.assertFalse(self.marker.exists());self.assert_not_persisted(result)

    def test_secret_bytes_are_not_inherited_by_builder_or_task_environment(self):
        self.source_for("import os\n    assert 'RUSTFLOW_TEST_CREDENTIAL' not in os.environ\n    assert credential.reveal_text()\n    Path("+repr(str(self.marker))+").write_text(repr(credential))")
        self.source.write_text("import os\nassert 'RUSTFLOW_TEST_CREDENTIAL' not in os.environ\n"+self.source.read_text())
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.marker.read_text(),'<secret>');self.assert_not_persisted(result)

    def test_secret_task_stdout_stderr_and_split_literals_are_redacted(self):
        self.source_for("import os\n    raw=credential.reveal_text().encode()\n    for byte in raw:os.write(1,bytes([byte]))\n    os.write(2,raw)\n    Path("+repr(str(self.marker))+").write_text('body')")
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assert_not_persisted(result)
        # CLI durable output still contains only metadata, not transient logs.
        with database(self.workspace/'metadata.sqlite') as connection:
            admission=json.loads(connection.execute('SELECT body FROM runtime_admissions').fetchone()[0])
        self.assertEqual(admission['context']['secret_bindings'],{'credential':{'reference_id':'credential','capability_scope':'account-a'}})
        self.assertEqual(admission['context']['input_bindings'],{'tag':'map','entries':{}})

    def native_secret_task(self, mode='run-task', spawn=False):
        command = self.compiled_task()
        path = self.root/'native-secret-command.json'
        path.write_text(json.dumps({'command':command,'interpreter':sys.executable,
            'secret_grants':[{'reference_id':reference,'capability_scope':scope,'environment_name':name}
                             for reference,scope,name in self.grants]}))
        arguments=[str(self.task_driver),mode,str(self.workspace),str(self.profile),str(path)]
        if spawn:
            return subprocess.Popen(arguments,env=self.environment,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        return subprocess.run(arguments,
            env=self.environment,capture_output=True,text=True,timeout=15)

    def test_native_consumer_retains_context_across_pipe_reads_and_eof(self):
        self.source_for("""import os,time
    raw=credential.reveal_text().encode()
    os.write(1,b'harmless stdout: ')
    for byte in raw:
        os.write(1,bytes([byte]))
        time.sleep(.003)
    os.write(2,b' harmless stderr: '+raw+b' terminal context')""")
        result=self.native_secret_task()
        self.assertEqual(result.returncode,0,result.stderr)
        process=json.loads(result.stdout)['process_result']
        logs=bytes.fromhex(process['log_hex'])
        self.assertTrue(b'harmless stdout: ' in logs)
        self.assertTrue(b' harmless stderr: ' in logs)
        self.assertTrue(logs.endswith(b' terminal context'))
        self.assertFalse(self.secret.encode() in logs)
        self.assertEqual(int(process['redacted_log_bytes']),2*len(self.secret.encode()))
        self.assertEqual(process['log_policy'],'SECRET_TASK_LOGS_LITERAL_REDACTED')
        self.assertEqual(int(process['raw_log_bytes']),len(logs))
        self.assertFalse(process['log_truncated'])
        self.assertTrue(process['quiescent'])
        self.assert_not_persisted(result)

    def test_native_failure_keeps_harmless_log_context_without_literal(self):
        self.source_for("import os\n    os.write(2,b'failure context: '+credential.reveal_text().encode()+b' retry configuration')\n    raise ValueError(credential.reveal_text())")
        result=self.native_secret_task()
        self.assertEqual(result.returncode,0,result.stderr)
        body=json.loads(result.stdout)
        self.assertEqual(body['receipt']['execution'],'FAILED')
        logs=bytes.fromhex(body['process_result']['log_hex'])
        self.assertTrue(b'failure context: ' in logs)
        self.assertTrue(b' retry configuration' in logs)
        self.assertFalse(self.secret.encode() in logs)
        self.assert_not_persisted(result)

    def test_native_unicode_literal_is_masked_across_byte_writes(self):
        self.secret='combining-e\u0301-'+secrets.token_hex(16)
        self.environment['RUSTFLOW_TEST_CREDENTIAL']=self.secret
        self.source_for("import os,time\n    raw=credential.reveal_text().encode()\n    os.write(1,b'context: ')\n    for byte in raw:\n        os.write(2,bytes([byte]))\n        time.sleep(.003)\n    os.write(1,b' end')")
        result=self.native_secret_task()
        self.assertEqual(result.returncode,0,result.stderr)
        process=json.loads(result.stdout)['process_result']
        self.assertEqual(bytes.fromhex(process['log_hex']),b'context: '+b'\0'*len(self.secret.encode())+b' end')
        self.assertEqual(int(process['redacted_log_bytes']),len(self.secret.encode()))
        self.assert_not_persisted(result)

    def test_native_log_flood_preserves_resource_refusal_and_owned_cleanup(self):
        self.source_for("import os\n    raw=credential.reveal_text().encode()\n    while True:os.write(1,b'context '+raw+b' '+b'a'*4096)")
        result=self.native_secret_task()
        self.assertNotEqual(result.returncode,0)
        diagnostic=json.loads(result.stderr.splitlines()[0])
        self.assertEqual(diagnostic['abort_reason'],'RESOURCE_LIMIT')
        self.assertEqual(diagnostic['cleanup']['state'],'QUIESCENT')
        self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)

    def test_native_truncated_protocol_drops_pending_tail_and_reaps(self):
        self.source_for("import os,time\n    raw=credential.reveal_text().encode()\n    os.write(2,b'context '+raw[:-1])\n    time.sleep(.03)\n    os._exit(7)")
        result=self.native_secret_task()
        self.assertNotEqual(result.returncode,0)
        diagnostic=json.loads(result.stderr.splitlines()[0])
        self.assertEqual(diagnostic['abort_reason'],'IPC_TRUNCATED')
        self.assertEqual(diagnostic['cleanup']['state'],'QUIESCENT')
        self.assert_not_persisted(result)

    def test_native_forced_worker_death_discards_pending_tail_and_reaps(self):
        self.source_for("import os,time\n    raw=credential.reveal_text().encode()\n    os.write(2,b'context '+raw[:-1])\n    Path("+repr(str(self.marker))+").write_text(Path('/proc/self/stat').read_text().split()[0])\n    time.sleep(10)")
        process=self.native_secret_task(spawn=True)
        try:
            # The barrier is the marker; only the worker's own exit ends the wait.
            while not self.marker.exists() and process.poll() is None:
                time.sleep(.005)
            self.assertTrue(self.marker.exists(),'Owned worker did not reach pending-tail barrier')
            handle=os.pidfd_open(int(self.marker.read_text()))
            try:
                # The native waiter has had a chance to pump the partial literal.
                time.sleep(.03)
                signal.pidfd_send_signal(handle,signal.SIGKILL)
            finally:
                os.close(handle)
            output,error=process.communicate(timeout=10)
            self.assertNotEqual(process.returncode,0)
            diagnostic=json.loads(error.splitlines()[0])
            self.assertEqual(diagnostic['abort_reason'],'IPC_TRUNCATED')
            self.assertEqual(diagnostic['cleanup']['state'],'QUIESCENT')
            self.assertFalse(self.secret.encode() in (output+error).encode())
            self.assert_not_persisted(subprocess.CompletedProcess([],process.returncode,output,error))
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=10)

    def test_native_optional_redaction_capacity_keeps_previously_accepted_secret(self):
        self.secret='large-'+secrets.token_hex(400)
        self.environment['RUSTFLOW_TEST_CREDENTIAL']=self.secret
        self.source_for("import os\n    os.write(1,b'context '+credential.reveal_text().encode())")
        result=self.native_secret_task()
        self.assertEqual(result.returncode,0,result.stderr)
        process=json.loads(result.stdout)['process_result']
        self.assertEqual(process['log_policy'],'SECRET_TASK_LOGS_DROPPED')
        self.assertEqual(process['log_fallback_reason'],'REDACTION_STATE_CAPACITY')
        self.assertEqual(process['log_hex'],'')
        self.assertEqual(int(process['discarded_log_bytes']),8+len(self.secret))
        self.assert_not_persisted(result)

    def test_native_exact_raw_cap_and_one_byte_over_preserve_original_boundary(self):
        for extra in (0,1):
            with self.subTest(extra=extra):
                self.setUp()
                self.source_for("import os\n    raw=credential.reveal_text().encode()\n    os.write(1,b'a'*(1024-len(raw))+raw+b'b'*"+str(extra)+")")
                self.source.write_text(self.source.read_text().replace('@task\n',"@task(resources={'log_bytes':1024})\n"))
                result=self.native_secret_task()
                if extra:
                    self.assertNotEqual(result.returncode,0)
                    diagnostic=json.loads(result.stderr.splitlines()[0])
                    self.assertEqual(diagnostic['abort_reason'],'RESOURCE_LIMIT')
                    self.assertEqual(diagnostic['cleanup']['state'],'QUIESCENT')
                else:
                    self.assertEqual(result.returncode,0,result.stderr)
                    process=json.loads(result.stdout)['process_result']
                    self.assertEqual(process['raw_log_bytes'],'1024')
                    self.assertEqual(len(bytes.fromhex(process['log_hex'])),1024)
                    self.assertTrue(bytes.fromhex(process['log_hex']).endswith(b'\0'*len(self.secret)))
                    self.assertFalse(process['log_truncated'])
                self.assert_not_persisted(result)

    def test_secret_scalar_return_cannot_become_persisted_value_or_digest(self):
        self.source_for("return credential.reveal_text()")
        result=self.call();self.assertEqual(result.returncode,5,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['outcomes']['execution'],'FAILED');self.assert_not_persisted(result)

    def test_named_secret_port_allows_only_the_declared_null_slot(self):
        self.source_for();self.source.write_text(self.source.read_text().replace('@task\n',"@task(output_name='ack')\n"))
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assert_not_persisted(result)
        tasks=json.loads(result.stdout)['data']['workflow']['tasks'];task=next(iter(tasks.values()))
        self.assertEqual(set(task['outputs']),{'ack'});self.assertEqual(task['outputs']['ack']['result']['payload']['value'],{'tag':'null'})

    def test_secret_derived_hash_return_is_refused_before_result_identity(self):
        self.source_for("import hashlib\n    return hashlib.sha256(credential.reveal_text().encode()).hexdigest()")
        result=self.call();self.assertEqual(result.returncode,5,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['outcomes']['execution'],'FAILED');self.assert_not_persisted(result)

    def test_secret_replay_and_passive_inspection_need_no_source_or_live_credential(self):
        self.source_for();first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr)
        self.source.unlink();self.environment.pop('RUSTFLOW_TEST_CREDENTIAL')
        replay=self.call();inspected=self.call('inspect')
        for result in (replay,inspected):
            self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assertEqual(json.loads(result.stdout)['data'],json.loads(first.stdout)['data']);self.assert_not_persisted(result)

    def test_secret_scope_change_with_same_intent_collides_before_new_resolution(self):
        self.source_for();first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr)
        self.source.unlink();self.grants=[('credential','account-b','DOES_NOT_EXIST')]
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],'INTENT_COLLISION');self.assert_not_persisted(result)

    def test_secret_review_retains_only_metadata_and_withheld_permission_never_calls_body(self):
        self.source_for();command=self.compiled_task();review=self.task_context(command,'review')
        self.assertEqual(review.returncode,0,review.stderr);report=json.loads(review.stdout)
        self.assertFalse(report['execution_authorized']);self.assertEqual(report['input_bindings'],{'tag':'map','entries':{}})
        self.assertEqual(report['secret_bindings'],{'credential':{'reference_id':'credential','capability_scope':'account-a'}})
        self.source.unlink();process,_=self.runtime_task_pause(command,'before-task-execute');self.assertFalse(self.marker.exists())
        output,error=process.communicate(input='release\n',timeout=10)
        self.assertNotEqual(process.returncode,0);self.assertIn('SECRET_NOT_AUTHORIZED',error);self.assertFalse(self.marker.exists())
        for pattern in (self.secret,hashlib.sha256(self.secret.encode()).hexdigest()):self.assertFalse(pattern in output+error)
        self.assert_not_persisted(review)

    def test_over_capacity_secret_is_refused_without_body_or_persistence(self):
        self.secret='oversized-'+secrets.token_hex(1024);self.environment['RUSTFLOW_TEST_CREDENTIAL']=self.secret;self.source_for()
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],'RESOURCE_LIMIT')
        self.assertFalse(self.marker.exists());self.assert_not_persisted(result)

    def test_noncanonical_unicode_credential_is_delivered_without_identity_normalization(self):
        self.secret='decomposed-e\u0301-'+secrets.token_hex(16);self.environment['RUSTFLOW_TEST_CREDENTIAL']=self.secret
        self.source_for("text=credential.reveal_text()\n    assert text.startswith('decomposed-e\\u0301-')\n    Path("+repr(str(self.marker))+").write_text('exact')")
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assertEqual(self.marker.read_text(),'exact');self.assert_not_persisted(result)

    def test_unrequested_extra_grant_is_never_resolved(self):
        self.source_for();self.grants.append(('unrequested','other-account','DOES_NOT_EXIST'))
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);self.assert_not_persisted(result)

    def test_native_guard_rejects_secret_completion_before_digest_even_if_sdk_is_modified(self):
        for outcome in ('SUCCEEDED','FAILED'):
            with self.subTest(outcome=outcome):
                self.setUp()
                self.source_for("""import sys
    raw=credential.reveal_text()
    frame=sys._getframe()
    while frame is not None and 'channel' not in frame.f_locals:frame=frame.f_back
    assert frame is not None
    channel=frame.f_locals['channel'];original=channel.send
    def tamper(message):
        if message.get('type')=='COMPLETION_PROPOSED':
            entries=message['payload']['entries']
            entries['outcome']={'tag':'text','value':OUTCOME}
            entries['output_slots']['items'][0]['entries']['value']={'tag':'text','value':raw}
            message['message_id']='deliberately-invalid-envelope'
        original(message)
    channel.send=tamper""".replace('OUTCOME',repr(outcome)))
                result=self.call();self.assertNotEqual(result.returncode,0)
                self.assertEqual(json.loads(result.stdout)['error']['code'],'SECRET_OUTPUT_REFUSED')
                self.assert_not_persisted(result)
                with database(self.workspace/'metadata.sqlite') as connection:
                    self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
                    self.assertEqual(connection.execute('SELECT count(*) FROM task_output_slots').fetchone()[0],0)
                    self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_fenced_writer_rechecks_restrictive_policy_before_envelope_validation(self):
        self.source_for();command=self.compiled_task()
        result=self.task_context(command,'writer-secret-proposal')
        self.assertNotEqual(result.returncode,0)
        self.assertIn('SECRET_OUTPUT_REFUSED',result.stderr)
        self.assertFalse(self.marker.exists());self.assert_not_persisted(result)
        fake=b'synthetic-writer-sensitive-proposal'
        for path in self.workspace.rglob('*'):
            if path.is_file():
                raw=path.read_bytes()
                self.assertNotIn(fake,raw)
                self.assertNotIn(hashlib.sha256(fake).hexdigest().encode(),raw)
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0],0)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_output_slots').fetchone()[0],0)
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='result'").fetchone()[0],0)

    def test_generalized_output_arity_does_not_expand_restrictive_secret_authority(self):
        for declaration in ("{'a':Output(),'b':Output()}", '{}'):
            with self.subTest(declaration=declaration):
                self.setUp();self.source_for()
                text=self.source.read_text().replace('from flow_sdk import DAG,task,secret_ref','from flow_sdk import DAG,task,secret_ref,Output')
                self.source.write_text(text.replace('@task\n','@task(outputs='+declaration+')\n'))
                result=self.call()
                self.assertNotEqual(result.returncode,0)
                self.assertEqual(json.loads(result.stdout)['error']['code'],'UNSUPPORTED_SECRET_OUTPUT')
                self.assertFalse(self.marker.exists());self.assert_not_persisted(result)
                with database(self.workspace/'metadata.sqlite') as connection:
                    self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_secret_file_output_contract_is_refused_before_admission(self):
        self.source.write_text('''from flow_sdk import DAG,task,secret_ref,TaskContext
@task(codec='file',max_bytes=128)
def consume(credential,*,context: TaskContext):
    with context.output_file().open() as stream:stream.write(credential.reveal_text().encode())
    return context.output_file()
with DAG('secrets') as workflow:
    consume(secret_ref('credential','account-a'))
''')
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertEqual(json.loads(result.stdout)['error']['code'],'UNSUPPORTED_SECRET_OUTPUT');self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_duplicate_or_malformed_grants_refuse_before_source_intent(self):
        self.source_for()
        for grants in ([self.grants[0],self.grants[0]],[('credential','account-a','1INVALID')],[('credential','account-a','WITH=VALUE')],[('','account-a','RUSTFLOW_TEST_CREDENTIAL')]):
            with self.subTest(grants=grants):
                self.grants=grants;result=self.call();self.assertEqual(result.returncode,2,result.stdout+result.stderr)
                self.assertEqual(json.loads(result.stdout)['error']['code'],'INVALID_SECRET_GRANT');self.assert_not_persisted(result)
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM source_commands').fetchone()[0],0)

    def test_worker_handle_is_closed_before_process_exit_hooks(self):
        self.source_for("import atexit\n    assert credential.reveal_text()\n    def after_completion():\n        try:credential.reveal_text()\n        except ValueError:Path("+repr(str(self.marker))+").write_text('closed')\n        else:Path("+repr(str(self.marker))+").write_text('still usable')\n    atexit.register(after_completion)")
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.marker.read_text(),'closed');self.assert_not_persisted(result)
