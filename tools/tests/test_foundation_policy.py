"""Independent foundation controls; no generation grammar/authority is supported."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import stat
import sys
import tempfile
import unittest

from store_fixtures import database
from test_source_finalization_repeat import SourceFinalizationRepeat
from wall_clock_profile import is_wall_clock_incidental, wall_clock_incidental, write_wall_clock_profile

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / os.environ.get('FOUNDATION_BUILD', os.environ.get('CARGO_TARGET_DIR', 'target'))
PROFILE = ROOT / 'profiles/candidates/builder-linux.json'
POLICY = dict(version=2, clock_kind='LINUX_BOOTTIME_TIME_NAMESPACE_CS:2',
              recovery='QUIESCENT_NEVER_ADMITTED:1', maximum_segments='3',
              overall_deadline_ms='30000', segment_deadline_ms='9000')
WALL_CLOCK_POLICY = dict(overall_deadline_ms='2700000', segment_deadline_ms='900000')
INTENT = 'command:r128:' + 'b' * 32


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()


class FoundationPolicy(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix=self._testMethodName + '-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.workspace = self.root / 'workspace'
        self.source = self.root / 'project.py'
        self.import_marker = self.root / 'imported'
        self.marker = self.root / 'tasks'
        self.flow = BUILD / 'debug/flow'
        self.calls = []
        self.addCleanup(lambda: (self.root / 'calls.json').write_text(json.dumps(self.calls, indent=2) + '\n'))
        # Policy validation cases compare against the candidate's owner
        # deadline, so only the executing cases below are marked.
        self.profile, self.policy = PROFILE, POLICY
        if is_wall_clock_incidental(self):
            self.profile = write_wall_clock_profile(PROFILE, self.root / 'wall-clock-profile.json')
            # The policy's own segment and overall deadlines are wall-clock
            # lifetimes too; raise them within the raised owner deadline.
            self.policy = dict(POLICY, **WALL_CLOCK_POLICY)
        self.invoke([str(self.flow), 'init', '--workspace', str(self.workspace),
                     '--profile', str(self.profile), '--candidate-profile',
                     '--intent', 'command:r128:' + 'a' * 32, '--json'], expected=0)
        self.source.write_text('''from pathlib import Path
from flow_sdk import DAG, task
Path(IMPORT_MARKER).open('a').write('builder\\n')
@task
def first():
    Path(TASK_MARKER).open('a').write('first\\n')
    return 41
@task
def second(value):
    Path(TASK_MARKER).open('a').write('second\\n')
    return value + 1
with DAG('foundation_policy') as workflow:
    second(first())
'''.replace('IMPORT_MARKER', repr(str(self.import_marker))).replace('TASK_MARKER', repr(str(self.marker))))
        (self.root / 'submitted-source.py').write_bytes(self.source.read_bytes())
        # Existing test-owned matched native semantics, no shipped profile/default
        # change; use the existing helper rather than fabricate authority records.
        SourceFinalizationRepeat.enable_source_recovery(self, invocation=True)
        self.policy_path = self.root / 'policy-private-name.json'
        self.policy_path.write_bytes(encode(self.policy))

    def argv(self, operation='run', trust=True, policy=True):
        args = [str(self.flow), operation]
        if operation != 'inspect':
            args += [str(self.source), '--interpreter', sys.executable]
        args += ['--workspace', str(self.workspace), '--profile', str(self.profile),
                 '--candidate-profile', '--intent', INTENT, '--json']
        if operation != 'inspect' and trust:
            args += ['--trust-project']
        if policy:
            args += ['--invocation-policy-file', str(self.policy_path)]
        return args

    def invoke(self, args, expected=None):
        def inputs():
            paths = [self.profile, self.source]
            if '--invocation-policy-file' in args:
                # Bind exactly the bounded consumed prefix for an oversize
                # policy. Never open a FIFO or follow a symlink in the witness.
                paths += [Path(args[args.index('--invocation-policy-file') + 1])]
            result = {}
            cap = int(json.loads(PROFILE.read_text())['limits']['metadata_document_bytes']) + 1
            for path in paths:
                try:
                    metadata = path.lstat()
                except FileNotFoundError:
                    result[str(path)] = {'absent': True}
                    continue
                item = {'size': metadata.st_size, 'mode': metadata.st_mode}
                if stat.S_ISREG(metadata.st_mode):
                    with path.open('rb') as stream:
                        data = stream.read(cap)
                    item.update(consumed_prefix_sha256=hashlib.sha256(data).hexdigest(),
                                bound_bytes=len(data), full_content=metadata.st_size <= cap)
                result[str(path)] = item
            return result
        before = inputs()
        result = subprocess.run(args, capture_output=True, text=True, timeout=25)
        record = dict(argv=args, exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr,
                      inputs_pre=before, inputs_post=inputs())
        self.assertEqual(record['inputs_pre'], record['inputs_post'])
        self.calls.append(record)
        if expected is not None:
            self.assertEqual(result.returncode, expected, record)
        return result

    def state(self):
        with database(self.workspace / 'metadata.sqlite') as connection:
            sql = list(connection.iterdump())
        files = {str(p.relative_to(self.workspace)): hashlib.sha256(p.read_bytes()).hexdigest()
                 for p in self.workspace.rglob('*') if p.is_file() and p.suffix not in ('.sqlite',)
                 and not p.name.endswith(('-shm', '-wal')) and p.name not in ('owner.lock', 'retention.lock')}
        return dict(sql=sql, files=files,
                    imported=self.import_marker.read_text() if self.import_marker.exists() else None,
                    tasks=self.marker.read_text() if self.marker.exists() else None)

    def refusal(self, code, args=None):
        before = self.state()
        result = self.invoke(args or self.argv())
        self.assertNotEqual(result.returncode, 0, self.calls[-1])
        self.assertEqual(json.loads(result.stdout)['error']['code'], code, self.calls[-1])
        after = self.state()
        self.assertEqual(after, before)
        self.calls[-1]['refusal_state'] = dict(gate=code, scope='FULL_SQL_HEADER_ARTIFACTS_IMPORT_TASK_MARKERS',
            before_sha256=hashlib.sha256(encode(before)).hexdigest(),
            after_sha256=hashlib.sha256(encode(after)).hexdigest())
        self.assertFalse(self.import_marker.exists())
        self.assertFalse(self.marker.exists())
        return result

    @wall_clock_incidental
    def test_cli_policy_runs_workers_and_replays_content_not_filename_without_source(self):
        first = self.invoke(self.argv(), expected=0)
        data = json.loads(first.stdout)['data']
        self.assertEqual(data['command']['arguments']['invocation_policy'], self.policy)
        self.assertNotIn(str(self.policy_path), json.dumps(data))
        self.assertEqual(data['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(data['workflow']['tasks']['second']['outputs']['result']['result']['payload']['value'],
                         {'tag': 'int', 'decimal': '42'})
        self.assertEqual(self.marker.read_text(), 'first\nsecond\n')
        with database(self.workspace / 'metadata.sqlite') as c:
            parent = json.loads(c.execute("SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_INTENDED'").fetchone()[0])
            child = json.loads(c.execute("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'").fetchone()[0])
            self.assertEqual(child['command']['arguments']['invocation_policy'], self.policy)
            self.assertEqual(child['invocation_budget'], parent['invocation_budget'])
            self.assertEqual(parent['invocation_budget']['policy'], self.policy)
            self.assertEqual(child['invocation_origin']['source_command_id'], INTENT)
            self.assertEqual(child['invocation_origin']['budget_digest'], 'sha256:' + hashlib.sha256(encode(parent['invocation_budget'])).hexdigest())
            self.assertEqual(child['invocation_origin']['source_sequence'], parent['committed_sequence'])
            self.assertEqual(parent['invocation_budget']['segments_used'], '1')
            self.assertEqual(c.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'").fetchone()[0], 0)
            self.assertEqual(c.execute('SELECT count(*) FROM task_completions').fetchone()[0], 2)
        self.source.unlink()
        before = self.state()
        self.policy_path = self.root / 'same-content-different-private-filename.json'
        self.policy_path.write_text(json.dumps(self.policy, indent=4) + '\n')
        replay = self.invoke(self.argv(), expected=0)
        self.assertEqual(json.loads(replay.stdout)['data'], data)
        self.assertEqual(self.state(), before)
        cap = int(json.loads(PROFILE.read_text())['limits']['metadata_document_bytes'])
        policy_bytes = encode(self.policy)
        self.policy_path.write_bytes(policy_bytes + b' ' * (cap - len(policy_bytes)))
        exact = self.invoke(self.argv(), expected=0)
        self.assertEqual(json.loads(exact.stdout)['data'], data)
        self.assertEqual(self.state(), before)
        with self.policy_path.open('ab') as stream:
            stream.write(b' ')
        one_over = self.invoke(self.argv())
        self.assertEqual(json.loads(one_over.stdout)['error']['code'], 'RESOURCE_LIMIT')
        self.assertEqual(self.state(), before)
        changed = dict(self.policy, overall_deadline_ms=str(int(self.policy['overall_deadline_ms']) + 1))
        self.policy_path.write_bytes(encode(changed))
        conflict = self.invoke(self.argv())
        self.assertEqual(json.loads(conflict.stdout)['error']['code'], 'INTENT_COLLISION')
        self.assertEqual(self.state(), before)
        self.policy_path.unlink()
        inspected = self.invoke(self.argv(operation='inspect', policy=False), expected=0)
        self.assertEqual(json.loads(inspected.stdout)['data'], data)
        self.assertEqual(self.state(), before)

    @wall_clock_incidental
    def test_format1_no_policy_preserves_omission_and_default_execution(self):
        result = self.invoke(self.argv(policy=False), expected=0)
        data = json.loads(result.stdout)['data']
        self.assertNotIn('invocation_policy', data['command']['arguments'])
        self.assertEqual(data['workflow']['execution'], 'SUCCEEDED')
        self.assertEqual(self.marker.read_text(), 'first\nsecond\n')

    def test_duplicate_flag_refuses_without_opening_either_file(self):
        self.policy_path.unlink()
        args = self.argv() + ['--invocation-policy-file', '/no/such/policy']
        self.refusal('INVALID_ARGUMENTS', args)

    def test_missing_trust_is_still_required_even_for_valid_policy(self):
        self.refusal('TRUST_REQUIRED', self.argv(trust=False))

    def test_policy_flag_is_not_a_compile_mode(self):
        self.refusal('INVALID_ARGUMENTS', self.argv(operation='compile'))

    def test_policy_flag_is_not_an_inspect_mode(self):
        self.refusal('INVALID_ARGUMENTS', self.argv(operation='inspect'))

    def test_fifo_policy_refuses_without_blocking(self):
        self.policy_path.unlink()
        os.mkfifo(self.policy_path, 0o600)
        self.refusal('UNSUPPORTED_INPUT')

    def test_directory_policy_refuses_before_workspace_open(self):
        self.policy_path.unlink()
        self.policy_path.mkdir()
        self.refusal('UNSUPPORTED_INPUT')

    def test_symlink_policy_is_not_followed(self):
        target = self.root / 'regular.json'
        self.policy_path.rename(target)
        self.policy_path.symlink_to(target)
        self.refusal('READ_FAILED')

    def test_sparse_gigabyte_policy_hits_bounded_read_cap(self):
        with self.policy_path.open('wb') as stream:
            stream.truncate(1 << 30)
        self.refusal('RESOURCE_LIMIT')

    def test_invalid_private_policy_content_is_not_persisted_or_echoed(self):
        private = 'FOUNDATION_PRIVATE_POLICY_MUST_NOT_PERSIST_c1738d'
        self.policy_path.write_bytes(encode(dict(POLICY, recovery=private)))
        result = self.refusal('UNSUPPORTED_INVOCATION_BUDGET')
        self.assertNotIn(private, result.stdout + result.stderr)
        self.assertNotIn(private, repr(self.state()))
        for path in self.workspace.rglob('*'):
            if path.is_file():
                self.assertNotIn(private.encode(), path.read_bytes(), str(path))


def invalid_case(name, raw, code):
    def test(self):
        self.policy_path.write_bytes(raw)
        self.refusal(code)
    test.__name__ = 'test_invalid_' + name
    setattr(FoundationPolicy, test.__name__, test)


for name, raw, code in [
    ('null', b'null', 'INVALID_INVOCATION_BUDGET'),
    ('bool', b'true', 'INVALID_INVOCATION_BUDGET'),
    ('number', b'17', 'INVALID_INVOCATION_BUDGET'),
    ('string', b'"policy"', 'INVALID_INVOCATION_BUDGET'),
    ('array', b'[]', 'INVALID_INVOCATION_BUDGET'),
    ('malformed', b'{', 'INVALID_JSON'),
    ('duplicate_json', b'{"version":2,"version":2}', 'DUPLICATE_KEY'),
    ('empty', b'', 'INVALID_JSON'),
]:
    invalid_case(name, raw, code)

for name, updates, remove, code in [
    ('unsupported_version', {'version': 3}, ['recovery'], 'UNSUPPORTED_INVOCATION_BUDGET'),
    ('bool_version', {'version': True}, ['recovery'], 'UNSUPPORTED_INVOCATION_BUDGET'),
    ('legacy', {'version': 1, 'clock_kind': 'LINUX_BOOTTIME_TIME_NAMESPACE_CS:1'}, ['recovery'], 'UNSUPPORTED_INVOCATION_BUDGET'),
    ('wrong_clock', {'clock_kind': 'LINUX_BOOTTIME_TIME_NAMESPACE_CS:1'}, [], 'UNSUPPORTED_INVOCATION_BUDGET'),
    ('zero_segments', {'maximum_segments': '0'}, [], 'INVALID_INVOCATION_BUDGET'),
    ('numeric_segments', {'maximum_segments': 3}, [], 'INVALID_INVOCATION_BUDGET'),
    ('null_deadline', {'overall_deadline_ms': None}, [], 'INVALID_INVOCATION_BUDGET'),
    ('segment_exceeds_overall', {'overall_deadline_ms': '1'}, [], 'INVALID_INVOCATION_BUDGET'),
    ('segment_exceeds_profile', {'segment_deadline_ms': '10001'}, [], 'INVALID_INVOCATION_BUDGET'),
    ('noncanonical_number', {'maximum_segments': '03'}, [], 'INVALID_INVOCATION_BUDGET'),
]:
    value = dict(POLICY, **updates)
    for key in remove:
        del value[key]
    invalid_case(name, encode(value), code)


def unsupported_combination(name, flags):
    def test(self):
        self.refusal('UNSUPPORTED_INVOCATION_BUDGET', self.argv() + flags)
    setattr(FoundationPolicy, 'test_combination_' + name, test)


for name, flags in [
    ('reuse', ['--reuse-eligible']),
    ('partition_space', ['--partition-space', 'not-reached']),
    ('partition_index', ['--partition-index', '0']),
    ('partition_axis', ['--partition-time-axis', 'not-reached']),
    ('task_partitions', ['--task-partitions', '/not/read/by/this/gate']),
]:
    unsupported_combination(name, flags)


class ExistingSourceFoundation(SourceFinalizationRepeat):
    @classmethod
    def setUpClass(cls):
        cls.flow = BUILD / 'debug/flow'
        cls.driver = BUILD / 'debug/examples/source_finalization'


def suite():
    # Exact selection: inherited methods outside this foundation scope do not run.
    tests = unittest.defaultTestLoader.loadTestsFromTestCase(FoundationPolicy)
    for name in [
        'test_source_budget_anchor_is_inherited_after_slow_construction_without_a_new_segment',
        'test_source_budget_origin_substitutions_refuse_coherently_rehashed_workflow_intents',
        'test_source_budget_expiry_during_builder_io_stops_without_task_admission',
    ]:
        tests.addTest(ExistingSourceFoundation(name))
    return tests


if __name__ == '__main__':
    (ROOT / 'target').mkdir(exist_ok=True)
    selected = suite() if len(sys.argv) == 1 else unittest.TestSuite(
        FoundationPolicy(name) for name in sys.argv[1:])
    result = unittest.TextTestRunner(verbosity=2).run(selected)
    raise SystemExit(not result.wasSuccessful())
