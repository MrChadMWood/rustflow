"""Public native SOURCE commands, durable identity and passive replay."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import shutil
import select
import time
import hashlib
from store_fixtures import database

ROOT=Path(__file__).resolve().parents[2]
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


class SourceCli(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        built=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli','--bin','flow'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if built.returncode:raise AssertionError(built.stderr)
        cls.flow=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/flow'

    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix='source-cli-',dir=os.environ.get('FLOW_NATIVE_TEST_FIXTURE_ROOT', ROOT/'target'));self.addCleanup(temp.cleanup)
        self.root=Path(temp.name);self.workspace=self.root/'workspace';self.source=self.root/'ordinary source.py';self.marker=self.root/'body'
        initialized=subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(getattr(self,'profile',PROFILE)),'--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True,timeout=10)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG,task
@task
def produce():
    Path('''+repr(str(self.marker))+''').open('a').write('produce\\n')
    return 7
@task
def consume(value):
    Path('''+repr(str(self.marker))+''').open('a').write('consume\\n')
    return value+1
with DAG('ordinary') as workflow:
    consume(produce())
''')

    def argv(self,operation='run',intent=None,trust=True,interpreter=None):
        argv=[str(self.flow),operation]
        if operation!='inspect':argv += [str(self.source),'--interpreter',interpreter or sys.executable]
        argv += ['--workspace',str(self.workspace),'--profile',str(getattr(self,'profile',PROFILE)),'--candidate-profile','--intent',intent or 'command:r128:'+'b'*32,'--json']
        if trust and operation!='inspect':argv += ['--trust-project']
        return getattr(self,'command_prefix',[])+argv

    def call(self,operation='run',intent=None,trust=True,interpreter=None):
        argv=self.argv(operation,intent,trust,interpreter)
        result=subprocess.run(argv,capture_output=True,text=True,timeout=20,
            env={'PATH':'/nonexistent','HOME':str(self.root)} if operation=='inspect' else getattr(self,'environment',None))
        self.observations.append({'case':self.id(),'argv':argv,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_SOURCE_COMMAND_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump({'scope':'PUBLIC_SOURCE_COMMAND_CANDIDATE','observations':cls.observations},stream,indent=2);stream.write('\n')

    def test_public_run_source_emits_one_result_and_survives_native_inspection(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        envelope=json.loads(result.stdout);self.assertEqual(envelope['command_id'],'command:r128:'+'b'*32)
        self.assertEqual(envelope['outcomes']['execution'],'SUCCEEDED');self.assertEqual(self.marker.read_text(),'produce\nconsume\n')
        receipt=envelope['data'];self.assertEqual(receipt['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        self.source.unlink();inspected=self.call('inspect',interpreter='/nonexistent')
        self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr);self.assertEqual(json.loads(inspected.stdout)['data'],receipt)

    def task_log_run(self, *extra):
        return subprocess.run(self.argv() + ['--task-logs', *extra],
                              capture_output=True, text=True, timeout=20)

    def task_log_reports(self, result):
        return [json.loads(line) for line in result.stderr.splitlines()
                if line.startswith('{') and json.loads(line).get('kind', '').startswith(('TASK_LOG', 'TRANSIENT_TASK_LOGS'))]

    def test_task_logs_are_opt_in_transient_and_replay_keeps_canonical_result(self):
        self.source.write_text(self.source.read_text().replace('return 7', "print('helpful ' + 'context')\n    return 7"))
        run = self.task_log_run()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        reports = self.task_log_reports(run)
        entries = [r for r in reports if r['kind'] == 'TASK_LOG']
        self.assertEqual(len(entries), 2)
        self.assertIn(b'helpful context', b''.join(bytes.fromhex(r['log_hex']) for r in entries))
        self.assertTrue(all(r['log_policy'] == 'RAW_BOUNDED_NO_CREDENTIAL_PATTERNS' for r in entries))
        data = json.loads(run.stdout)['data']
        self.assertEqual({r['command_id'] for r in entries}, {t['command_id'] for t in data['workflow']['tasks'].values()})
        self.source.unlink()
        inspected = self.call('inspect')
        self.assertEqual(json.loads(inspected.stdout)['data'], data)
        replay = self.task_log_run()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'], data)
        self.assertEqual(json.loads(replay.stdout)['outcomes'], json.loads(run.stdout)['outcomes'])
        self.assertEqual(self.task_log_reports(replay)[0]['reason'], 'REPLAY_OR_NO_NEW_WORK')
        no_flag = self.call()
        self.assertEqual(json.loads(no_flag.stdout)['data'], data)
        self.assertEqual(self.task_log_reports(no_flag), [])
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 2)
        for path in self.workspace.rglob('*'):
            if path.is_file():
                self.assertNotIn(b'helpful context', path.read_bytes())

    def test_task_log_aggregate_loss_is_explicit_without_failing_tasks(self):
        self.source.write_text('''from flow_sdk import DAG, task
@task
def noisy():
    print('x' * 20000)
with DAG('aggregate-logs') as workflow:
    noisy()
    noisy()
    noisy()
''')
        run = self.task_log_run()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        reports = self.task_log_reports(run)
        summary = reports[-1]
        self.assertEqual(summary['observed_tasks'], 3)
        self.assertEqual(summary['dropped_entries'], 2)
        self.assertEqual(summary['dropped_log_bytes'], 40002)
        self.assertTrue(summary['truncated'])
        self.assertLessEqual(summary['retained_report_bytes'], 65536)
        self.assertEqual(summary['report_byte_limit'], 65536)
        self.assertEqual(len([r for r in reports if r['kind'] == 'TASK_LOG']), 1)
        self.assertEqual(json.loads(run.stdout)['outcomes']['execution'], 'SUCCEEDED')

    def test_task_logs_no_flag_does_not_capture_or_enable_replay_history(self):
        self.source.write_text(self.source.read_text().replace('return 7', "print('ordinary context')\n    return 7"))
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(self.task_log_reports(run), [])
        self.assertNotIn('ordinary context', run.stderr)
        self.source.unlink()
        replay = self.task_log_run()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'], json.loads(run.stdout)['data'])
        self.assertEqual(self.task_log_reports(replay)[0]['reason'], 'REPLAY_OR_NO_NEW_WORK')

    def test_task_log_switch_spelling_remains_a_literal_source_positional(self):
        literal = self.root / '--task-logs'
        self.source.rename(literal)
        args = self.argv()
        args[2] = '--task-logs'
        run = subprocess.run(args, cwd=self.root, capture_output=True, text=True, timeout=20)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(self.task_log_reports(run), [])

    def test_task_log_flag_misuse_refuses_before_writer(self):
        for operation, extra in [('compile', ['--task-logs']), ('inspect', ['--task-logs', '--task-logs']),
                                 ('run', ['--task-logs', '--task-logs']),
                                 ('compile', ['--retain-task-logs']), ('inspect', ['--retain-task-logs']),
                                 ('run', ['--retain-task-logs', '--retain-task-logs']),
                                 ('run', ['--task-logs', '--retain-task-logs'])]:
            args = self.argv(operation) + extra
            result = subprocess.run(args, capture_output=True, text=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('INVALID_ARGUMENTS', result.stdout)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 0)

    def retained_logs(self, intent=None):
        result = subprocess.run(self.argv('inspect', intent=intent) + ['--task-logs'],
                                capture_output=True, text=True, timeout=10, env={'PATH':'/nonexistent'})
        self.observations.append({'case':self.id(),'argv':result.args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def retain_logs(self, intent=None):
        result = subprocess.run(self.argv(intent=intent) + ['--retain-task-logs'],
                                capture_output=True, text=True, timeout=20)
        self.observations.append({'case':self.id(),'argv':result.args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def test_retained_silent_logs_and_missing_opt_in_are_distinct(self):
        plain = self.call()
        self.assertEqual(plain.returncode, 0, plain.stdout + plain.stderr)
        missing = self.retained_logs()
        self.assertEqual(json.loads(missing.stdout)['data']['status'], 'TASK_LOGS_NOT_RETAINED')
        second = 'command:r128:' + 'c' * 32
        retained = self.retain_logs(second)
        self.assertEqual(retained.returncode, 0, retained.stdout + retained.stderr)
        self.assertIn('TASK_LOGS_RETAINED', retained.stderr)
        report = json.loads(self.retained_logs(second).stdout)['data']
        entries = [r for r in report['entries'] if r['kind'] == 'TASK_LOG']
        self.assertEqual(len(entries), 2)
        self.assertTrue(all(e['log_hex'] == '' for e in entries))
        self.assertEqual(report['coverage'], 'RETAINED_COMPLETED_TASK_SEGMENTS_ONLY')
        self.assertEqual([r['observed_tasks'] for r in report['entries'] if r['kind'] == 'TASK_LOG_SUMMARY'], [1, 1])
        sequences = [a['completion_sequence'] for a in report['associations']]
        self.assertEqual(sequences, sorted(set(sequences)))
        self.assertTrue(all(not r['truncated'] for r in report['entries'] if r['kind'] == 'TASK_LOG_SUMMARY'))
        tasks = json.loads(retained.stdout)['data']['workflow']['tasks']
        self.assertEqual({entry['command_id'] for entry in entries}, {task['command_id'] for task in tasks.values()})
        files = {p.name: p.read_bytes() for p in (self.workspace / 'task-logs-v2').iterdir()}
        self.source.unlink()
        replay = self.retain_logs(second)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertIn('TASK_LOGS_REPLAY_UNCHANGED', replay.stderr)
        self.assertEqual(json.loads(replay.stdout)['data'], json.loads(retained.stdout)['data'])
        self.assertEqual(files, {p.name: p.read_bytes() for p in (self.workspace / 'task-logs-v2').iterdir()})

    def test_passive_retained_logs_with_withheld_writer_preserve_durable_state_and_reports(self):
        import fcntl
        run = self.retain_logs()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        with (self.workspace / 'owner.lock').open('rb') as lock, database(self.workspace / 'metadata.sqlite') as connection:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # Also exercise an already-open WAL index while writer is withheld.
            connection.execute('SELECT count(*) FROM facts').fetchone()
            def state():
                return {str(p.relative_to(self.workspace)): (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns)
                        for p in self.workspace.rglob('*') if p.is_file()}
            def tables():
                return {name: connection.execute('SELECT * FROM ' + name).fetchall()
                        for name in ['workspace_header', 'source_commands', 'facts',
                                     'runtime_admissions', 'task_completions', 'intents']}
            native_before = tables()
            before = state()
            self.assertIn('metadata.sqlite', before)
            self.assertIn('metadata.sqlite-wal', before)
            self.assertTrue(any(name.startswith('task-logs-v2/') for name in before))
            self.source.unlink()
            read = self.retained_logs()
            self.assertEqual(read.returncode, 0, read.stdout + read.stderr)
            self.assertEqual(json.loads(read.stdout)['data']['status'], 'TASK_LOGS_RETAINED')
            after = state()
            # TDD D07.1 permits SQLite read-only bookkeeping in approved
            # workspace paths. Only SHM coordination bytes/time are volatile;
            # DB/WAL, native facts/intent data and report bytes/mtimes are not.
            self.assertEqual(before.keys(), after.keys())
            if before.get('metadata.sqlite-shm') != after.get('metadata.sqlite-shm'):
                sys.stderr.write('\n' + json.dumps({
                    'kind': 'PASSIVE_SQLITE_SHM_BOOKKEEPING',
                    'before_hash_mtime': before.get('metadata.sqlite-shm'),
                    'after_hash_mtime': after.get('metadata.sqlite-shm'),
                }, sort_keys=True) + '\n')
            changed = {name: (before.get(name), after.get(name))
                       for name in before.keys() | after.keys()
                       if name != 'metadata.sqlite-shm' and before.get(name) != after.get(name)}
            self.assertFalse(changed, 'Passive durable file mutation: ' + repr(changed))
            self.assertEqual(native_before, tables())

    def test_retained_aggregate_flood_and_workspace_exhaustion_preserve_prior_report(self):
        self.source.write_text('''from flow_sdk import DAG, task
@task
def noisy():
    print('x' * 20000)
with DAG('retention-flood') as workflow:
    noisy()
    noisy()
    noisy()
''')
        run = self.retain_logs()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        first = self.retained_logs()
        report = json.loads(first.stdout)['data']
        summary = next(json.loads(line) for line in run.stderr.splitlines()
                       if line.startswith('{') and json.loads(line).get('kind') == 'TASK_LOG_RETENTION')
        self.assertEqual(summary['observed_tasks'], 3)
        self.assertEqual(summary['dropped_entries'], 2)
        self.assertEqual(summary['dropped_log_bytes'], 40002)
        self.assertEqual(summary['retained_segments'], 1)
        self.assertEqual(report['coverage'], 'RETAINED_COMPLETED_TASK_SEGMENTS_ONLY')
        self.assertEqual(len(report['associations']), 1)
        directory = self.workspace / 'task-logs-v2'
        self.assertLessEqual(sum(max(512,p.stat().st_size) for p in directory.iterdir()), 65536)
        second = 'command:r128:' + 'c' * 32
        again = self.retain_logs(second)
        self.assertEqual(again.returncode, 0, again.stdout + again.stderr)
        self.assertIn('TASK_LOGS_SPOOL_FULL', again.stderr)
        self.assertEqual(json.loads(again.stdout)['outcomes']['execution'], 'SUCCEEDED')
        self.assertEqual(json.loads(self.retained_logs(second).stdout)['data']['status'], 'TASK_LOGS_NOT_RETAINED')
        self.assertEqual(json.loads(self.retained_logs().stdout)['data'], report)
        self.source.unlink()
        replay = self.retain_logs()
        self.assertEqual(json.loads(replay.stdout)['data'], json.loads(run.stdout)['data'])
        self.assertEqual(json.loads(self.retained_logs().stdout)['data'], report)

    def test_retention_refuses_symlink_directory_without_touching_external_target(self):
        external = self.root / 'outside'
        external.mkdir(mode=0o700)
        sentinel = external / 'sentinel'
        sentinel.write_bytes(b'untouched')
        (self.workspace / 'task-logs-v1').symlink_to(external, target_is_directory=True)
        run = self.retain_logs()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn('TASK_LOGS_RETENTION_UNAVAILABLE', run.stderr)
        self.assertEqual(list(external.iterdir()), [sentinel])
        self.assertEqual(sentinel.read_bytes(), b'untouched')
        self.assertNotEqual(self.retained_logs().returncode, 0)

    def test_retained_report_digest_and_complete_framing_reject_modification(self):
        run = self.retain_logs()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        target = next((self.workspace / 'task-logs-v2').iterdir())
        good = target.read_bytes()
        for bad in [good[:-1], good[:10], good.replace(b'TASK_LOG', b'TASK_BAD', 1), good + b'x']:
            with self.subTest(size=len(bad)):
                target.write_bytes(bad)
                result = self.retained_logs()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('CORRUPT_TASK_LOGS', result.stdout)
                self.assertEqual(target.read_bytes(), bad)
        target.write_bytes(good)
        self.assertEqual(json.loads(self.retained_logs().stdout)['data']['status'], 'TASK_LOGS_RETAINED')

    def test_existing_unsafe_or_partial_reports_are_never_overwritten(self):
        external = self.root / 'outside'
        external.write_bytes(b'untouched')
        external.chmod(0o600)
        for version in [1, 2]:
            directory = self.workspace / f'task-logs-v{version}'
            directory.mkdir(mode=0o700, exist_ok=True)
            for n, kind in enumerate(['symlink','fifo','directory','partial','oversize','unlisted','readonly']):
                with self.subTest(version=version, kind=kind):
                    intent = 'command:r128:' + format(100*version+n,'032x')
                    stem = intent if version == 1 else intent + '.command:r128:' + 'f' * 32
                    name = 'unlisted' if kind == 'unlisted' else stem + '.report'
                    target = directory / name
                    if kind == 'symlink': target.symlink_to(external)
                    elif kind == 'fifo': os.mkfifo(target, 0o600)
                    elif kind == 'directory': target.mkdir(mode=0o700)
                    else:
                        target.write_bytes(b'x' * (65537 if kind == 'oversize' else 17))
                        target.chmod(0o600)
                    if kind == 'readonly': directory.chmod(0o500)
                    before = target.lstat()
                    run = self.retain_logs(intent)
                    self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
                    self.assertEqual(target.lstat().st_ino, before.st_ino)
                    self.assertEqual(target.lstat().st_size, before.st_size)
                    self.assertEqual(target.lstat().st_mtime_ns, before.st_mtime_ns)
                    self.assertIn('TASK_LOG', run.stderr)
                    read = self.retained_logs(intent)
                    self.assertNotEqual(read.returncode, 0, read.stdout + read.stderr)
                    self.assertEqual(external.read_bytes(), b'untouched')
                    directory.chmod(0o700)
                    if kind == 'directory': target.rmdir()
                    else: target.unlink()

    def test_task_log_output_backpressure_holds_no_native_writer(self):
        self.check_task_log_backpressure('--task-logs', 11)

    def test_retention_status_backpressure_holds_no_native_writer(self):
        self.check_task_log_backpressure('--retain-task-logs', 12)

    def check_task_log_backpressure(self, flag, number):
        import fcntl
        self.source.write_text(self.source.read_text().replace('return 7', "print('x' * 20000)\n    return 7"))
        read_fd, write_fd = os.pipe()
        fcntl.fcntl(write_fd, fcntl.F_SETPIPE_SZ, 4096)
        if flag == '--retain-task-logs':
            os.write(write_fd, b'x' * 4096)  # fixed status alone is smaller than a pipe
        output = (self.root / 'blocked-output.json').open('w')
        self.addCleanup(output.close)
        child = subprocess.Popen(self.argv(intent='command:r128:' + format(number, '032x')) + [flag], stdout=output, stderr=write_fd)
        os.close(write_fd)
        try:
            deadline = time.monotonic() + 15
            while True:
                with database(self.workspace / 'metadata.sqlite') as connection:
                    finished = connection.execute('SELECT terminal_sequence FROM source_commands').fetchone()
                if finished and finished[0] is not None:
                    break
                self.assertIsNone(child.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.05)
            self.assertIsNone(child.poll(), 'report should be blocked on the unread pipe')
            # A second ordinary writer succeeds while the first CLI is still
            # blocked delivering its optional report, not running native work.
            next_run = self.call(intent='command:r128:' + 'c' * 32)
            self.assertEqual(next_run.returncode, 0, next_run.stdout + next_run.stderr)
            self.assertIsNone(child.poll())
            with database(self.workspace / 'metadata.sqlite') as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 0)
            os.close(read_fd)
            read_fd = None
            self.assertEqual(child.wait(timeout=10), 0)
            output.flush()
            self.assertEqual(json.loads((self.root / 'blocked-output.json').read_text())['outcomes']['execution'], 'SUCCEEDED')
        finally:
            if read_fd is not None:
                os.close(read_fd)
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)

    def test_completed_task_logs_survive_later_native_resource_error(self):
        self.source.write_text('''from flow_sdk import DAG, task
@task
def first():
    print('completed before error')
    return 1
@task(resources={'log_bytes': 16})
def flood(value):
    print('x' * 100)
with DAG('partial-logs') as workflow:
    flood(first())
''')
        run = self.task_log_run()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn('RESOURCE_LIMIT', run.stdout)
        entries = [r for r in self.task_log_reports(run) if r['kind'] == 'TASK_LOG']
        self.assertEqual(len(entries), 1)
        self.assertIn(b'completed before error', bytes.fromhex(entries[0]['log_hex']))
        self.assertNotIn(b'xxxxx', bytes.fromhex(entries[0]['log_hex']))

    def test_durable_logs_survive_later_native_resource_error(self):
        self.source.write_text('''from flow_sdk import DAG, task
@task
def first():
    print('completed before error')
    return 1
@task(resources={'log_bytes': 16})
def flood(value):
    print('x' * 100)
with DAG('partial-retained-logs') as workflow:
    flood(first())
''')
        run = self.retain_logs()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn('RESOURCE_LIMIT', run.stdout)
        self.assertIn('TASK_LOGS_RETAINED', run.stderr)
        self.source.unlink()
        read = self.retained_logs()
        self.assertEqual(read.returncode, 0, read.stdout + read.stderr)
        entries = [r for r in json.loads(read.stdout)['data']['entries'] if r['kind'] == 'TASK_LOG']
        self.assertEqual(len(entries), 1)
        self.assertIn(b'completed before error', bytes.fromhex(entries[0]['log_hex']))

    def test_native_failure_propagates_against_lexical_order_without_admitting_blocked_tasks(self):
        blocked_marker = self.root / 'blocked-child-ran'
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG, task
@task(task_id='aa_failed')
def fail():
    raise RuntimeError('expected native failure')
@task(task_id='zz_safe')
def safe():
    return 7
def child(value):
    Path(MARKER).write_text('must not execute')
    return value
with DAG('failure-frontier') as workflow:
    previous = fail()
    safe()
    for index in range(4):
        previous = task(task_id=f'n{3-index:02d}')(child)(previous)
'''.replace('MARKER', repr(str(blocked_marker))))
        run = self.call()
        self.assertEqual(run.returncode, 5, run.stdout + run.stderr)
        data = json.loads(run.stdout)['data']
        self.assertEqual(data['workflow']['blocked_tasks'], ['n00', 'n01', 'n02', 'n03'])
        self.assertEqual(set(data['workflow']['tasks']), {'zz_safe', 'aa_failed'})
        self.assertEqual(data['workflow']['tasks']['zz_safe']['execution'], 'SUCCEEDED')
        self.assertEqual(data['workflow']['tasks']['aa_failed']['execution'], 'FAILED')
        self.assertLess(int(data['workflow']['tasks']['aa_failed']['admission_sequence']),
                        int(data['workflow']['tasks']['zz_safe']['admission_sequence']))
        self.assertLess(int(data['workflow']['tasks']['aa_failed']['committed_sequence']),
                        int(data['workflow']['tasks']['zz_safe']['admission_sequence']))
        for task in data['workflow']['tasks'].values():
            self.assertEqual(task['shutdown'], 'QUIESCENT')
            self.assertTrue(task['resources_released'])
        self.assertFalse(blocked_marker.exists())
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0], 2)
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 2)
        self.source.unlink()
        inspected = self.call('inspect')
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['outcomes']['execution'], 'FAILED')
        self.assertEqual(json.loads(inspected.stdout)['data'], data)
        self.assertFalse(blocked_marker.exists())
        # A failed but quiescent native history must not fence an ordinary
        # correction, and verifying it must not rewrite the original outcome.
        self.source.write_text('''from flow_sdk import DAG, task
@task
def corrected():
    return 9
with DAG('corrected-after-failure') as workflow:
    corrected()
''')
        corrected = self.call(intent='command:r128:'+'c'*32)
        self.assertEqual(corrected.returncode, 0, corrected.stdout + corrected.stderr)
        self.assertEqual(json.loads(corrected.stdout)['outcomes']['execution'], 'SUCCEEDED')
        self.source.unlink()
        historical = self.call('inspect')
        self.assertEqual(historical.returncode, 0, historical.stdout + historical.stderr)
        self.assertEqual(json.loads(historical.stdout)['data'], data)
        self.assertFalse(blocked_marker.exists())

    def test_public_compile_returns_definition_ref_without_running_task_bodies(self):
        result=self.call('compile');self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)['data'];self.assertTrue(data['definition_ref']['definition_id'].startswith('definition:sha256:'))
        self.assertIsNone(data['workflow']);self.assertFalse(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)

    def test_declared_task_log_quota_is_enforced_without_enlarging_profile_limits(self):
        template = '''from flow_sdk import DAG, task
@task(resources={'memory_bytes': 33554432, 'log_bytes': 16})
def produce():
    print(TEXT)
    return 7
with DAG('bounded-logs') as workflow:
    produce()
'''
        self.source.write_text(template.replace('TEXT', repr('short')))
        positive = self.call()
        self.assertEqual(positive.returncode, 0, positive.stdout + positive.stderr)
        task = json.loads(positive.stdout)['data']['workflow']['tasks']['produce']
        with database(self.workspace / 'metadata.sqlite') as connection:
            admission = json.loads(connection.execute('SELECT body FROM runtime_admissions WHERE command_id=?', (task['command_id'],)).fetchone()[0])
        self.assertEqual(admission['resources']['memory_bytes'], '33554432')
        self.assertEqual(admission['resources']['log_bytes'], '16')
        self.source.write_text(template.replace('TEXT', repr('x' * 32)))
        refused = self.call(intent='command:r128:' + 'c' * 32)
        self.assertEqual(refused.returncode, 8, refused.stdout + refused.stderr)
        self.assertEqual(json.loads(refused.stdout)['error']['code'], 'RESOURCE_LIMIT')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM task_completions').fetchone()[0], 1)
            self.assertEqual(connection.execute("SELECT count(*) FROM runtime_admissions WHERE state='ADMITTED'").fetchone()[0], 1)

    def test_untrusted_source_never_imports_or_creates_source_intent(self):
        self.source.write_text('from pathlib import Path\nPath('+repr(str(self.marker))+').write_text("untrusted import")\n')
        result=self.call(trust=False);self.assertEqual(result.returncode,4,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'TRUST_REQUIRED')
        self.assertFalse(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM source_commands').fetchone()[0],0)

    def test_source_lost_ack_replays_with_deleted_source_and_no_reexecution(self):
        first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr);receipt=json.loads(first.stdout)['data']
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = list(connection.iterdump())
        self.source.unlink();second=self.call();self.assertEqual(second.returncode,0,second.stdout+second.stderr)
        self.assertEqual(json.loads(second.stdout)['data'],receipt);self.assertEqual(self.marker.read_text(),'produce\nconsume\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(list(connection.iterdump()), before)

    def test_changed_interpreter_argument_collides_before_source_or_interpreter_use(self):
        first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr);self.source.unlink()
        with database(self.workspace / 'metadata.sqlite') as connection:
            before = list(connection.iterdump())
        second=self.call(interpreter='/nonexistent');self.assertEqual(second.returncode,7,second.stdout+second.stderr)
        self.assertEqual(json.loads(second.stdout)['error']['code'],'INTENT_COLLISION');self.assertEqual(self.marker.read_text(),'produce\nconsume\n')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(list(connection.iterdump()), before)

    def test_changed_editable_code_with_same_prepared_environment_gets_new_identity(self):
        first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr);a=json.loads(first.stdout)['data']
        self.source.write_text(self.source.read_text().replace('return 7','return 17'))
        second=self.call(intent='command:r128:'+'c'*32);self.assertEqual(second.returncode,0,second.stdout+second.stderr);b=json.loads(second.stdout)['data']
        self.assertNotEqual(a['definition_ref']['source_id'],b['definition_ref']['source_id'])
        self.assertNotEqual(a['definition_ref']['definition_id'],b['definition_ref']['definition_id'])
        self.assertEqual(a['definition_ref']['environment_id'],b['definition_ref']['environment_id'])
        self.assertEqual(b['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'18'})

    def test_unqualified_interpreter_copy_is_rejected_without_running_code(self):
        image=self.root/'python-copy';shutil.copyfile(sys.executable,image);image.chmod(0o700)
        result=self.call(interpreter=str(image));self.assertNotEqual(result.returncode,0)
        self.assertFalse(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM source_commands').fetchone()[0],0)

    def test_failed_domain_run_has_exit_five_and_inspection_preserves_failed_outcome(self):
        self.source.write_text(self.source.read_text().replace('return 7','return object()'))
        result=self.call();self.assertEqual(result.returncode,5,result.stdout+result.stderr)
        value=json.loads(result.stdout);self.assertEqual(value['operation_status'],'FAILED');self.assertEqual(value['outcomes']['execution'],'FAILED')
        inspected=self.call('inspect');self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['operation_status'],'OK');self.assertEqual(json.loads(inspected.stdout)['outcomes']['execution'],'FAILED')

    def test_deleted_source_projection_is_corruption_not_permission_to_reexecute(self):
        first=self.call();self.assertEqual(first.returncode,0,first.stdout+first.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:connection.execute('DELETE FROM source_commands')
        result=self.call();self.assertEqual(json.loads(result.stdout)['error']['code'],'CORRUPT_STORE')
        self.assertEqual(self.marker.read_text(),'produce\nconsume\n')

    def test_thin_sdk_client_compiles_and_runs_with_literal_native_invocations(self):
        script='''import json,sys
sys.path.insert(0,sys.argv[1])
from flow_sdk import compile_definition,run
from dataclasses import asdict
source,workspace,profile,native=sys.argv[2:]
ref=compile_definition(source,True,profile,workspace=workspace,native_executable=native,candidate_profile=True,command_id='command:r128:'+'b'*32)
result=run(dict(source=source,workspace=workspace,profile=profile,native_executable=native,candidate_profile=True,trust_project=True,command_id='command:r128:'+'c'*32))
print(json.dumps(dict(definition=asdict(ref),result=result)))
'''
        result=subprocess.run([sys.executable,'-I','-S','-c',script,str(ROOT/'python'),str(self.source),str(self.workspace),str(PROFILE),str(self.flow)],capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stderr);data=json.loads(result.stdout)
        self.assertEqual(data['definition']['definition_id'],data['result']['data']['definition_ref']['definition_id'])
        self.assertEqual(data['result']['outcomes']['execution'],'SUCCEEDED');self.assertEqual(self.marker.read_text(),'produce\nconsume\n')
        self.observations.append({'case':self.id(),'sdk_result':data,'exit_code':result.returncode})

    def test_public_file_source_runs_under_verified_network_denial(self):
        from test_python_workflow import PythonWorkflow
        source=PythonWorkflow.offline_source(self)
        source=source.replace('from flow_sdk import DAG,task','from flow_sdk import DAG,task,TaskContext')
        source=source.replace('@task\ndef produce():',"@task(codec='file',max_bytes=8192)\ndef produce(*,context: TaskContext):")
        source=source.replace('    return 7',"    output=context.output_file()\n    with output.open() as stream:stream.write(b'payload')\n    return output")
        source=source.replace('    return value+1','    with value.open() as stream:return len(stream.read())')
        self.source.write_text(source);PythonWorkflow.isolate_network(self);self.command_prefix=self.network_prefix
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['outcomes']['execution'],'SUCCEEDED')
        observations=[json.loads(line) for line in self.network_log.read_text().splitlines()]
        self.assertEqual(len([item for item in observations if 'external_errno' in item]),5)
        self.observations.append({'case':self.id(),'network_observations':observations})
        self.source.unlink();inspected=self.call('inspect');self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)

    def test_broken_terminal_ack_replays_committed_source_without_reexecution(self):
        process=subprocess.Popen(self.argv(),stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        process.stdout.close();self.addCleanup(lambda:process.kill() if process.poll() is None else None)
        self.assertEqual(process.wait(timeout=20),10);error=process.stderr.read().decode();process.stderr.close()
        self.source.unlink();result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(self.marker.read_text(),'produce\nconsume\n')
        self.observations.append({'case':self.id(),'lost_ack_exit':process.returncode,'stderr':error})

    def test_owner_death_during_source_task_stops_workers_and_never_silently_restarts(self):
        self.source.write_text(self.source.read_text().replace('    return 7','    import time\n    while True:time.sleep(0.01)'))
        process=subprocess.Popen(self.argv(),stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate(timeout=5)
        self.addCleanup(cleanup);deadline=time.monotonic()+8
        while not self.marker.exists() and process.poll() is None and time.monotonic()<deadline:time.sleep(0.01)
        self.assertTrue(self.marker.exists())
        with database(self.workspace/'metadata.sqlite') as connection:
            launch=json.loads(connection.execute("SELECT body FROM launches WHERE state='PERMITTED'").fetchone()[0])
        gate=launch['process']['pid'];children=Path(f'/proc/{gate}/task/{gate}/children').read_text().split();self.assertEqual(len(children),1)
        handles=[os.pidfd_open(int(pid)) for pid in (gate,children[0])]
        for handle in handles:
            self.addCleanup(os.close,handle);self.assertFalse(select.select([handle],[],[],0)[0])
        process.kill();process.communicate(timeout=5)
        for handle in handles:self.assertTrue(select.select([handle],[],[],2)[0])
        result=self.call();self.assertNotEqual(result.returncode,0);self.assertEqual(self.marker.read_text(),'produce\n')
        self.assertIn(json.loads(result.stdout)['error']['code'],('UNFINISHED_LAUNCH','SOURCE_RECOVERY_REQUIRED','WORKFLOW_RECOVERY_REQUIRED'))
        inspected=self.call('inspect');self.assertEqual(json.loads(inspected.stdout)['error']['code'],'SOURCE_COMMAND_INCOMPLETE')
        self.observations.append({'case':self.id(),'gate_and_worker_death':'OBSERVED','owner_exit':process.returncode})

    def test_source_profile_fifo_rejects_without_blocking_or_importing(self):
        self.profile=self.root/'profile.fifo';os.mkfifo(self.profile,0o600)
        result=self.call();self.assertEqual(result.returncode,3,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['error']['code'],'UNSUPPORTED_INPUT');self.assertFalse(self.marker.exists())

    def test_interpreter_byte_change_is_refused_with_unchanged_selection_and_profile(self):
        image=self.root/'selected-python';shutil.copyfile(sys.executable,image);image.chmod(0o700)
        inputs={str(path):hashlib.sha256(path.read_bytes()).hexdigest() for path in (PROFILE,ROOT/'Cargo.lock',self.source)}
        original=hashlib.sha256(image.read_bytes()).hexdigest()
        first=self.call(interpreter=str(image));self.assertEqual(json.loads(first.stdout)['error']['code'],'INTERPRETER_LOCATION_MISMATCH')
        with image.open('ab') as stream:stream.write(b'\x00rustflow-interpreter-byte-control\x00')
        changed=hashlib.sha256(image.read_bytes()).hexdigest();self.assertNotEqual(original,changed)
        second=self.call(interpreter=str(image));self.assertEqual(json.loads(second.stdout)['error']['code'],'UNREVIEWED_INTERPRETER')
        self.assertFalse(self.marker.exists())
        for name,digest in inputs.items():self.assertEqual(hashlib.sha256(Path(name).read_bytes()).hexdigest(),digest)
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM source_commands').fetchone()[0],0)
        self.observations.append({'case':self.id(),'selected_path':str(image),'original_image_sha256':original,'changed_image_sha256':changed,
            'unchanged_inputs':inputs,'interpretation':'BYTE_GUARD_REFUSAL_NOT_QUALIFICATION_OF_COPIED_INTERPRETER'})

    def test_source_edit_after_capture_consumes_retained_bytes_not_reopened_path(self):
        entered=self.root/'builder-entered';release=self.root/'release-builder'
        prefix='import time\nfrom pathlib import Path\nif not Path('+repr(str(release))+').exists():\n    Path('+repr(str(entered))+').write_text("entered")\n    while not Path('+repr(str(release))+').exists():time.sleep(0.01)\n'
        self.source.write_text(prefix+self.source.read_text());captured=self.source.read_bytes()
        process=subprocess.Popen(self.argv(),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate(timeout=5)
        self.addCleanup(cleanup);deadline=time.monotonic()+8
        while not entered.exists() and process.poll() is None and time.monotonic()<deadline:time.sleep(0.01)
        self.assertTrue(entered.exists())
        self.source.write_text(self.source.read_text().replace('return 7','return 17'));release.write_text('release')
        output,error=process.communicate(timeout=10);self.assertEqual(process.returncode,0,output+error)
        data=json.loads(output)['data'];self.assertEqual(data['workflow']['tasks']['consume']['outputs']['result']['result']['payload']['value'],{'tag':'int','decimal':'8'})
        source_id=data['definition_ref']['source_id']
        with database(self.workspace/'metadata.sqlite') as connection:
            payload=json.loads(connection.execute('SELECT canonical_body FROM records WHERE record_id=?',(source_id,)).fetchone()[0])
        self.assertEqual(payload['original_digest'],'sha256:'+hashlib.sha256(captured).hexdigest())
        self.assertNotEqual(payload['original_digest'],'sha256:'+hashlib.sha256(self.source.read_bytes()).hexdigest())
        self.observations.append({'case':self.id(),'exit_code':process.returncode,'source_id':source_id,'captured_digest':payload['original_digest'],
            'current_digest':'sha256:'+hashlib.sha256(self.source.read_bytes()).hexdigest(),'stdout':output,'stderr':error})

    def manager_probe_environment(self):
        executable=self.root/'uv';marker=self.root/'manager-invoked'
        executable.write_text('#!/bin/sh\nprintf invoked > '+str(marker)+'\n');executable.chmod(0o700)
        probe=subprocess.run([str(executable)],capture_output=True,timeout=2);self.assertEqual(probe.returncode,0)
        self.assertEqual(marker.read_text(),'invoked');marker.unlink()
        self.environment=dict(os.environ,PATH=str(self.root)+os.pathsep+os.environ['PATH'],UV_PROJECT_ENVIRONMENT=str(self.root/'unrequested-env'),UV_PYTHON_DOWNLOADS='automatic')
        self.observations.append({'case':self.id(),'manager_probe_positive_control':'OBSERVED'})
        return marker

    def test_prepared_source_run_never_invokes_ambient_environment_manager(self):
        marker=self.manager_probe_environment();result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertFalse(marker.exists());self.assertFalse((self.root/'unrequested-env').exists())
        self.assertEqual(self.marker.read_text(),'produce\nconsume\n')

    def test_missing_prepared_interpreter_never_falls_back_to_environment_acquisition(self):
        marker=self.manager_probe_environment();result=self.call(interpreter=str(self.root/'missing-python'))
        self.assertNotEqual(result.returncode,0);self.assertFalse(self.marker.exists());self.assertFalse(marker.exists())
        self.assertFalse((self.root/'unrequested-env').exists())
        with database(self.workspace/'metadata.sqlite') as connection:self.assertEqual(connection.execute('SELECT count(*) FROM source_commands').fetchone()[0],0)

    def test_public_inspection_visibly_labels_opaque_tasks_noncacheable(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        contracts=json.loads(result.stdout)['data']['task_contracts']
        self.assertEqual(set(contracts),{'produce','consume'})
        for item in contracts.values():
            self.assertEqual(item['dependency_mode'],'OPAQUE_NONCACHEABLE')
            self.assertEqual(item['reuse_eligibility'],'NONCACHEABLE')
            self.assertEqual(item['effect_contract_kind'],'OPAQUE')
        inspected=self.call('inspect');self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)['data']['task_contracts'],contracts)
