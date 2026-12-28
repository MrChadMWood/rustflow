"""LF-T005 actual private workspace and separate-process mutation boundary."""
import json
import hashlib
import os
from pathlib import Path
import stat
import select
import struct
import subprocess
import tempfile
import unittest
from store_fixtures import database
from wall_clock_profile import bound_profile, wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / 'profiles/candidates/storage-linux.json'


# Store genesis, locking, snapshot and refusal oracles, not elapsed time: each
# workspace binds the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py), so a held reader outlives a loaded host.
@wall_clock_incidental
class NativeStore(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []
        result = subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'flow-cli'], cwd=ROOT,
            env=dict(os.environ), capture_output=True, text=True)
        if result.returncode:
            raise AssertionError(result.stderr)
        cls.binary = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target') / 'debug/rflow'
        result = subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'flow-store', '--example', 'qualification'], cwd=ROOT,
            env=dict(os.environ), capture_output=True, text=True)
        if result.returncode:
            raise AssertionError(result.stderr)
        cls.probe = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target') / 'debug/examples/qualification'

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_TEST_EVIDENCE')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT / 'target'):
                raise AssertionError('Native test evidence must stay in the repository target directory')
            with Path(destination).open('x', encoding='utf-8') as stream:
                json.dump(cls.observations, stream, indent=2)
                stream.write('\n')

    def observe(self, event, **data):
        self.observations.append({'case': self.id(), 'event': event, **data})

    def changed_profile(self, field, value):
        profile = json.loads(self.profile.read_text())
        del profile['profile_id']
        profile['limits'][field] = str(value)
        body = json.dumps(profile, sort_keys=True, separators=(',', ':')).encode()
        preimage = b'localflow\0' + struct.pack('>HH', 1, 7) + b'profile' + struct.pack('>Q', len(body)) + body
        profile['profile_id'] = 'profile:sha256:' + hashlib.sha256(preimage).hexdigest()
        path = Path(self.temp.name) / 'changed-profile.json'
        path.write_text(json.dumps(profile))
        argv = self.argv()
        argv[argv.index('--profile') + 1] = str(path)
        return argv

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='rustflow-store-', dir=ROOT / 'target')
        self.addCleanup(self.temp.cleanup)
        self.workspace = Path(self.temp.name) / 'workspace'
        self.intent = 'command:r128:' + 'a' * 32
        self.profile = bound_profile(self, PROFILE, self.temp.name)

    def argv(self, operation='init', intent=None):
        argv = [str(self.binary), operation, '--workspace', str(self.workspace), '--profile', str(self.profile),
                '--candidate-profile', '--json']
        if operation == 'init':
            argv += ['--intent', intent or self.intent]
        return argv

    def call(self, operation='init', intent=None):
        result = subprocess.run(self.argv(operation, intent), cwd=self.temp.name,
                                capture_output=True, text=True)
        body = json.loads(result.stdout)
        observed = dict(body)
        if isinstance(observed.get('data'), dict):
            observed['data'] = dict(observed['data'])
            engine = observed['data'].pop('engine', None)
            if engine:
                observed['data']['linked_source_id'] = engine['sqlite_source_id']
        self.observe('native_command', operation=operation, exit_code=result.returncode, result=observed)
        return result, body

    def probe_call(self, mode, intent=None, name='alpha'):
        result = subprocess.run([str(self.probe), mode, str(self.workspace), str(self.profile), intent or self.intent, name],
                                capture_output=True, text=True)
        self.observe('native_probe', mode=mode, exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr)
        return result

    def paused(self, mode, intent=None, path=None):
        process = subprocess.Popen([str(self.probe), mode, str(path or self.workspace), str(self.profile), intent or self.intent],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()
            self.observe('process_reaped', pid=process.pid, return_code=process.returncode)
        self.addCleanup(cleanup)
        ready, _, _ = select.select([process.stdout], [], [])
        self.assertTrue(ready, 'native fixture did not reach the observed boundary')
        line = process.stdout.readline()
        self.assertTrue(line, process.stderr.read() if process.poll() is not None else 'fixture exited before ready')
        self.assertIsNone(process.poll(), 'fixture must still be alive at the held boundary')
        observed = json.loads(line)['ready']
        self.observe('held_process_boundary', mode=mode, pid=process.pid, alive=process.poll() is None, observation=observed)
        return process, observed

    def test_private_genesis_reopens_with_same_identity(self):
        result, first = self.call()
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertEqual(first['command_id'], self.intent)
        self.assertEqual(stat.S_IMODE(self.workspace.stat().st_mode), 0o700)
        for file in self.workspace.iterdir():
            if file.is_file():
                self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600, file)
        filesystem = os.statvfs(self.workspace)
        self.observe('private_workspace_observed', uid=self.workspace.stat().st_uid, device=self.workspace.stat().st_dev,
                     directory_mode=stat.S_IMODE(self.workspace.stat().st_mode), mount_flags=filesystem.f_flag,
                     file_modes={p.name:stat.S_IMODE(p.stat().st_mode) for p in self.workspace.iterdir() if p.is_file()})
        result, reopened = self.call('inspect')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(first['data']['workspace_id'], reopened['data']['workspace_id'])
        self.assertEqual(first['data']['genesis_event_id'], reopened['data']['head_acceptance'])
        self.assertEqual(reopened['data']['selected_store'], 'SQLITE_WAL')
        self.assertEqual(reopened['data']['accepted_event_count'], '1')
        self.assertEqual(reopened['data']['candidate_output_count'], '0')
        self.assertIn('engine', reopened['data'])
        pinned = json.loads((ROOT / 'contracts/sqlite-build.json').read_text())
        engine = dict(reopened['data']['engine'])
        # The C compiler is toolchain provenance, reported once beside the
        # pinned functional identity rather than compared with it.
        compiler = engine.pop('sqlite_provenance_options')
        self.assertEqual(len(compiler), 1, compiler)
        self.assertRegex(compiler[0], r'^COMPILER=\S+$')
        self.assertEqual(engine, {
            field: pinned[field]
            for field in ('sqlite_version', 'sqlite_source_id', 'sqlite_compile_options')
        })

    def test_repeated_init_intent_returns_original_receipt(self):
        result, first = self.call()
        self.assertEqual(result.returncode, 0, result.stdout)
        result, second = self.call()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(first['data'], second['data'])
        result, conflict = self.call(intent='command:r128:' + 'b' * 32)
        self.assertEqual(result.returncode, 7, conflict)

    def test_two_init_processes_have_one_genesis(self):
        first = subprocess.Popen(self.argv(), cwd=self.temp.name, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        second = subprocess.Popen(self.argv(intent='command:r128:' + 'c' * 32), cwd=self.temp.name,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            a = first.communicate()
            b = second.communicate()
        finally:
            for process in (first, second):
                if process.poll() is None:
                    process.kill()
                    process.wait()
        self.assertEqual(sorted([first.returncode, second.returncode]), [0, 7], (a, b))
        self.observe('competing_initializers_reaped', pids=[first.pid, second.pid], exits=[first.returncode, second.returncode], outputs=[a,b])
        result, inspected = self.call('inspect')
        self.assertEqual(result.returncode, 0, inspected)
        self.assertEqual(inspected['data']['accepted_event_count'], '1')

    def test_existing_directory_permissions_and_symlinks_reject(self):
        self.workspace.mkdir(mode=0o700)
        # Set the unsafe mode explicitly: a private test umask can mask mkdir's mode.
        self.workspace.chmod(0o755)
        result, body = self.call()
        self.assertEqual(body['error']['code'], 'UNSAFE_WORKSPACE_PATH')
        self.assertEqual(list(self.workspace.iterdir()), [])
        self.workspace.rmdir()
        target = Path(self.temp.name) / 'outside'
        target.mkdir(mode=0o700)
        self.workspace.symlink_to(target, target_is_directory=True)
        result, body = self.call()
        self.assertEqual(body['error']['code'], 'UNSAFE_WORKSPACE_PATH')
        self.assertEqual(list(target.iterdir()), [])

    def test_future_workspace_header_is_rejected_without_writes(self):
        result, body = self.call()
        self.assertEqual(result.returncode, 0, body)
        header = self.workspace / 'format.json'
        header.write_bytes(b'lf/9\nmalformed future data')
        before = {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        result, output = self.call('inspect')
        self.assertEqual(result.returncode, 3, output)
        after = {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        self.assertEqual(before, after)

    def test_owner_lock_excludes_mutator_but_allows_native_reader(self):
        self.assertEqual(self.call()[0].returncode, 0)
        process, ready = self.paused('hold-owner')
        self.assertEqual(ready['settings']['journal_mode'], 'wal')
        self.assertEqual(ready['settings']['synchronous'], 2)
        self.assertEqual(ready['settings']['foreign_keys'], 1)
        self.assertEqual(ready['settings']['busy_timeout_ms'], 0)
        self.assertTrue(ready['settings']['defensive'])
        self.assertFalse(ready['settings']['trusted_schema'])
        result, busy = self.call()
        self.assertEqual(result.returncode, 7, busy)
        self.assertEqual(busy['error']['code'], 'WORKSPACE_BUSY')
        result, read = self.call('inspect')
        self.assertEqual(result.returncode, 0, read)
        process.kill()
        process.wait()
        self.assertEqual(process.returncode, -9)
        self.assertEqual(self.call()[0].returncode, 0)

    def test_owner_death_before_commit_and_after_commit_recovers_same_genesis(self):
        for mode in ('init-before-commit', 'init-after-commit'):
            with self.subTest(mode=mode):
                self.workspace = Path(self.temp.name) / mode
                process, _ = self.paused(mode)
                original = json.loads((self.workspace / 'init-request.json').read_text())
                self.assertFalse((self.workspace / 'format.json').exists())
                process.kill()
                process.wait()
                self.assertEqual(process.returncode, -9)
                result, recovered = self.call()
                self.assertEqual(result.returncode, 0, recovered)
                self.assertEqual(recovered['data']['genesis_event_id'], original['genesis_event_id'])
                self.assertEqual(self.call('inspect')[1]['data']['accepted_event_count'], '1')

    def test_lost_metadata_ack_retries_once_and_changed_intent_payload_rejects(self):
        self.assertEqual(self.call()[0].returncode, 0)
        intent = 'command:r128:' + 'b' * 32
        process, _ = self.paused('register-drop-ack', intent)
        process.kill()
        process.wait()
        first = self.probe_call('register', intent)
        self.assertEqual(first.returncode, 0, first.stderr)
        again = self.probe_call('register', intent)
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertEqual(json.loads(first.stdout), json.loads(again.stdout))
        collision = self.probe_call('register', intent, 'different-definition')
        self.assertEqual(collision.returncode, 7)
        self.assertIn('INTENT_COLLISION', collision.stderr)
        duplicate = self.probe_call('register', 'command:r128:' + 'd' * 32)
        self.assertEqual(duplicate.returncode, 0, duplicate.stderr)
        self.assertEqual(self.call('inspect')[1]['data']['record_count'], '5')
        actual = self.probe_call('records')
        self.assertEqual(actual.returncode, 0, actual.stderr)
        self.assertEqual(len(json.loads(actual.stdout)), 5)
        self.assertIn(json.loads(first.stdout)['record_id'], [row['record_id'] for row in json.loads(actual.stdout)])

    def test_stale_generation_cannot_append(self):
        self.assertEqual(self.call()[0].returncode, 0)
        result = self.probe_call('register-stale', 'command:r128:' + 'b' * 32)
        self.assertEqual(result.returncode, 7)
        self.assertIn('STALE_OWNER', result.stderr)
        self.assertEqual(self.call('inspect')[1]['data']['record_count'], '4')

    def test_old_native_read_cut_survives_another_process_update(self):
        self.assertEqual(self.call()[0].returncode, 0)
        reader, before = self.paused('snapshot')
        write = self.probe_call('register', 'command:r128:' + 'b' * 32)
        self.assertEqual(write.returncode, 0, write.stderr)
        output, error = reader.communicate(input='continue\n')
        self.assertEqual(reader.returncode, 0, error)
        self.assertEqual(before, json.loads(output))
        self.assertNotEqual(before['read_cut'], self.call('inspect')[1]['data']['read_cut'])

    def test_actual_genesis_records_follow_approved_null_context_rule(self):
        from jsonschema import Draft202012Validator
        self.assertEqual(self.call()[0].returncode, 0)
        result = self.probe_call('records')
        self.assertEqual(result.returncode, 0, result.stderr)
        records = json.loads(result.stdout)
        schema = json.loads((ROOT / 'schemas/records.schema.json').read_text())
        validator = Draft202012Validator(schema)
        candidate = next(record for record in records if record['record_type'] == 'candidate')
        acceptance = next(record for record in records if record['record_type'] == 'acceptance')
        validator.validate(candidate)
        validator.validate(acceptance)
        self.assertIsNone(candidate['payload']['definition_id'])
        self.assertIsNone(candidate['payload']['environment_id'])
        candidate['payload']['base_acceptance_event'] = acceptance['record_id']
        self.assertTrue(list(validator.iter_errors(candidate)))

    def test_independent_writers_and_checkpointers_keep_exact_rows(self):
        path = Path(self.temp.name) / 'wal-regression.sqlite'
        result = subprocess.run([str(self.probe), 'wal-setup', str(path)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        writer, _ = self.paused('wal-writer', path=path)
        checkpoint, _ = self.paused('wal-checkpointer', path=path)
        for process in (writer, checkpoint):
            process.stdin.write('start\n')
            process.stdin.flush()
        for process in (writer, checkpoint):
            output, error = process.communicate()
            self.assertEqual(process.returncode, 0, error)
            self.assertEqual(json.loads(output)['iterations'], 200)
        result = subprocess.run([str(self.probe), 'wal-verify', str(path)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['rows'], 200)
        self.observe('independent_wal_oracle', result=json.loads(result.stdout), process_exits=[writer.returncode, checkpoint.returncode])

    def test_actual_unreviewed_linked_sqlite_rejects_before_workspace_creation(self):
        target = ROOT / 'target/unverified-sqlite'
        env = {'PATH': os.environ['PATH'], 'HOME': os.environ['HOME'], 'CARGO_HOME': os.environ.get('CARGO_HOME', str(Path(os.environ['HOME']) / '.cargo')),
               'CARGO_TARGET_DIR': str(target), 'TMPDIR': str(ROOT / 'target'), 'LIBSQLITE3_SYS_USE_PKG_CONFIG': '1'}
        # A separate system-SQLite build; it is not bounded by time.
        build = subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'flow-cli', '--bin', 'rflow',
                                '-p', 'flow-store', '--example', 'qualification'], cwd=ROOT,
                               env=env, capture_output=True, text=True)
        self.assertEqual(build.returncode, 0, build.stderr)
        observer = subprocess.run([str(target / 'debug/examples/qualification'), 'engine'], capture_output=True, text=True)
        self.assertEqual(observer.returncode, 0, observer.stderr)
        actual_engine = json.loads(observer.stdout)
        self.assertNotEqual(actual_engine['source_id'], json.loads((ROOT / 'contracts/sqlite-build.json').read_text())['sqlite_source_id'])
        argv = self.argv()
        argv[0] = str(target / 'debug/rflow')
        result = subprocess.run(argv, capture_output=True, text=True)
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)['error']['code'], 'UNVERIFIED_SQLITE_BUILD')
        self.assertFalse(self.workspace.exists(), 'unverified engine must not create files or enable WAL')
        self.observe('actual_unverified_engine_rejected', engine=actual_engine, exit_code=result.returncode,
                     result=json.loads(result.stdout), workspace_created=self.workspace.exists())

    def test_long_external_reader_cannot_force_unbounded_wal_growth(self):
        self.assertEqual(self.call()[0].returncode, 0)
        reader, _ = self.paused('pin-wal')
        result = self.probe_call('register-many')
        self.assertEqual(result.returncode, 0, result.stderr)
        observed = json.loads(result.stdout)
        self.assertEqual(observed['blocked'], 'RESOURCE_LIMIT')
        self.assertGreater(observed['registered'], 0)
        self.assertLessEqual(observed['wal_bytes'], observed['wal_limit'])
        reader.communicate(input='release\n')
        self.assertEqual(reader.returncode, 0)
        self.assertEqual(self.call('inspect')[0].returncode, 0)

    def test_view_substitution_and_corrupt_projection_reject(self):
        for mutation, expected in [('substitute-view', 'UNSUPPORTED_STORE_SCHEMA'), ('corrupt-projection', 'CORRUPT_STORE'),
                                   ('invalid-projection-shape', 'CORRUPT_STORE')]:
            with self.subTest(mutation=mutation):
                self.workspace = Path(self.temp.name) / mutation
                self.assertEqual(self.call()[0].returncode, 0)
                tamper = self.probe_call(mutation)
                self.assertEqual(tamper.returncode, 0, tamper.stderr)
                before = (self.workspace / 'metadata.sqlite').read_bytes()
                result, output = self.call('inspect')
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(output['error']['code'], expected)
                self.assertEqual((self.workspace / 'metadata.sqlite').read_bytes(), before)

    def test_pre_named_candidate_schema_is_refused_without_mutating_stored_data(self):
        schema = (ROOT / 'tests/fixtures/store/pre-sdk-bundle-schema.sql').read_text()
        self.assertEqual(hashlib.sha256(schema.encode()).hexdigest(), '8e51c318e08cb65a3a8c2de435789e0beaf53999b179d6021fe79305d05dcb21')
        old = schema.replace("CHECK(length(CAST(output_name AS BLOB)) BETWEEN 1 AND 1024)",
                             "CHECK(output_name='result')")
        # Exact retained optional-output candidate, not a fictional released format.
        old_digest = '7b5257e47939b229c2178e8c9bb6d7ed72110008feb28b344ebaf3e651135000'
        self.assertEqual(hashlib.sha256(old.encode()).hexdigest(), old_digest)
        self.assertEqual(self.call()[0].returncode, 0)
        table = old[old.index('CREATE TABLE task_scalar_outputs ('):].split(';', 1)[0] + ';'
        with database(self.workspace / 'metadata.sqlite') as connection:
            connection.execute('DROP TABLE task_output_slots')
            connection.execute(table)
            connection.execute('CREATE INDEX task_scalar_outputs_result_birth ON task_scalar_outputs(result_id,committed_sequence)')
            connection.execute('UPDATE schema_info SET schema_digest=?', ('sha256:' + old_digest,))
            connection.commit()
        before = {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        result, output = self.call('inspect')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(output['error']['code'], 'UNSUPPORTED_STORE_SCHEMA')
        after = {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        self.assertEqual({name: after[name] for name in before}, before)
        # A read-only SQLite WAL open can materialize coordination sidecars.
        self.assertLessEqual(set(after) - set(before), {'metadata.sqlite-wal', 'metadata.sqlite-shm'})
        self.assertEqual(after.get('metadata.sqlite-wal', b''), b'')
        self.observe('pre_named_schema_refused', schema_digest='sha256:' + old_digest,
                     stored_files_unchanged=True)

    def test_pre_sdk_bundle_digest_refuses_even_with_unchanged_sql_structure(self):
        self.assertEqual(self.call()[0].returncode, 0)
        old_digest = 'sha256:8e51c318e08cb65a3a8c2de435789e0beaf53999b179d6021fe79305d05dcb21'
        with database(self.workspace / 'metadata.sqlite') as connection:
            connection.execute('UPDATE schema_info SET schema_digest=?', (old_digest,))
            connection.commit()
        before = {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        result, output = self.call('inspect')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(output['error']['code'], 'UNSUPPORTED_STORE_SCHEMA')
        after = {p.name: p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        self.assertEqual({name: after[name] for name in before}, before)
        self.assertLessEqual(set(after) - set(before), {'metadata.sqlite-wal', 'metadata.sqlite-shm'})
        self.assertEqual(after.get('metadata.sqlite-wal', b''), b'')
        self.observe('pre_sdk_bundle_digest_refused', schema_digest=old_digest, stored_files_unchanged=True)

    def test_retained_sdk_schema_projections_refuse_before_any_store_mutation(self):
        old=(ROOT/'tests/fixtures/store/pre-output-set-schema.sql').read_text()
        digest='94bddec413b87d5b1901b08a30cf915ef18bf440f73ac726c0ad43d6ec11b31d'
        self.assertEqual(hashlib.sha256(old.encode()).hexdigest(),digest)
        self.assertEqual(self.call()[0].returncode,0)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('DROP TABLE task_output_slots')
            for table in ('task_file_outputs','task_scalar_outputs'):
                statement=old[old.index('CREATE TABLE '+table+' ('):].split(';',1)[0]+';'
                connection.execute(statement)
            connection.execute('CREATE INDEX task_file_result ON task_file_outputs(result_id,committed_sequence)')
            connection.execute('CREATE INDEX task_scalar_outputs_result_birth ON task_scalar_outputs(result_id,committed_sequence)')
            connection.execute('UPDATE schema_info SET schema_digest=?',('sha256:'+digest,));connection.commit()
        before={p.name:p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        result,output=self.call('inspect')
        self.assertNotEqual(result.returncode,0);self.assertEqual(output['error']['code'],'UNSUPPORTED_STORE_SCHEMA')
        after={p.name:p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        self.assertEqual({name:after[name] for name in before},before)
        self.assertLessEqual(set(after)-set(before),{'metadata.sqlite-wal','metadata.sqlite-shm'})
        self.assertEqual(after.get('metadata.sqlite-wal',b''),b'')
        self.observe('retained_sdk_schema_refused',schema_digest='sha256:'+digest,stored_files_unchanged=True)

    def test_pre_multi_file_digest_refuses_without_mutating_prior_candidate(self):
        old=(ROOT/'tests/fixtures/store/pre-multi-file-schema.sql').read_bytes()
        digest='d55d9eeb3b5aa7dc6a0ff20bc52cd6c2cb3ed7d60731b9ce112e588761a0f9bf'
        self.assertEqual(hashlib.sha256(old).hexdigest(),digest)
        self.assertEqual(self.call()[0].returncode,0)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE schema_info SET schema_digest=?',('sha256:'+digest,))
            connection.commit()
        before={p.name:p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        result,output=self.call('inspect')
        self.assertNotEqual(result.returncode,0)
        self.assertEqual(output['error']['code'],'UNSUPPORTED_STORE_SCHEMA')
        after={p.name:p.read_bytes() for p in self.workspace.iterdir() if p.is_file()}
        self.assertEqual({name:after[name] for name in before},before)
        self.assertLessEqual(set(after)-set(before),{'metadata.sqlite-wal','metadata.sqlite-shm'})
        self.assertEqual(after.get('metadata.sqlite-wal',b''),b'')
        self.observe('pre_multi_file_digest_refused',schema_digest='sha256:'+digest,stored_files_unchanged=True)

    def test_missing_live_owner_lock_is_not_recreated(self):
        self.assertEqual(self.call()[0].returncode, 0)
        process, _ = self.paused('hold-owner')
        (self.workspace / 'owner.lock').unlink()
        result, body = self.call()
        self.assertNotEqual(result.returncode, 0, body)
        self.assertEqual(body['error']['code'], 'INCOMPLETE_WORKSPACE')
        self.assertFalse((self.workspace / 'owner.lock').exists())
        process.kill()
        process.wait()

    def test_changed_init_payload_is_an_intent_collision(self):
        self.assertEqual(self.call()[0].returncode, 0)
        before = (self.workspace / 'metadata.sqlite').read_bytes()
        result = subprocess.run(self.changed_profile('query_rows',127), capture_output=True, text=True)
        self.assertEqual(result.returncode, 7, result.stdout)
        self.assertEqual(json.loads(result.stdout)['error']['code'], 'INTENT_COLLISION')
        self.assertEqual((self.workspace / 'metadata.sqlite').read_bytes(), before)
        self.observe('changed_init_payload_rejected', result=json.loads(result.stdout), exit_code=result.returncode)

    def test_space_reservation_rejects_before_database_creation(self):
        space = os.statvfs(self.temp.name)
        requested = 2 * space.f_blocks * space.f_frsize
        result = subprocess.run(self.changed_profile('staging_bytes',requested), capture_output=True, text=True)
        self.assertEqual(result.returncode, 8, result.stdout)
        self.assertEqual(json.loads(result.stdout)['error']['code'], 'RESOURCE_LIMIT')
        self.assertFalse((self.workspace / 'metadata.sqlite').exists())
        self.assertEqual(list(self.workspace.iterdir()), [])
        self.observe('space_preflight', requested_bytes=requested, available_bytes=space.f_bavail*space.f_frsize,
                     result=json.loads(result.stdout), exit_code=result.returncode)

    def test_unexpected_journal_mode_never_silently_switches_back(self):
        self.assertEqual(self.call()[0].returncode, 0)
        tamper = self.probe_call('wrong-journal-mode')
        self.assertEqual(tamper.returncode, 0, tamper.stderr)
        before = (self.workspace / 'metadata.sqlite').read_bytes()
        for command in ('inspect', 'init'):
            result, output = self.call(command)
            self.assertEqual(result.returncode, 3, output)
            self.assertEqual(output['error']['code'], 'UNSUPPORTED_STORE_SETTINGS')
        self.assertEqual((self.workspace / 'metadata.sqlite').read_bytes(), before)

    def test_digest_valid_but_malformed_receipt_is_not_a_success(self):
        self.assertEqual(self.call()[0].returncode, 0)
        changed = self.probe_call('invalid-receipt-shape')
        self.assertEqual(changed.returncode, 0, changed.stderr)
        result, body = self.call()
        self.assertEqual(result.returncode, 10, body)
        self.assertEqual(body['error']['code'], 'CORRUPT_STORE')
