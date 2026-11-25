"""Fresh real-worker public inspection versus private Store-open authentication."""
import hashlib
import json
import unittest

from store_fixtures import database
import test_trusted_builder as builder
from trusted_builder_fixture import TrustedBuilderFixture


class CompletionBoundaries(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        TrustedBuilderFixture.setUpClass()

    @classmethod
    def tearDownClass(cls):
        builder.TrustedBuilder.tearDownClass()

    def setUp(self):
        # Compose the existing fresh-owned worker harness, without inheriting its
        # whole suite or opening any retained inactive history.
        self.worker = builder.TrustedBuilder("test_terminal_task_lost_ack_replays_without_interpreter_or_reexecution")
        self.worker.id = self.id
        if self._testMethodName == 'test_retained_stage_error_precedes_late_encoded_output_mismatch':
            self.worker.profile_path = builder.ROOT / 'profiles/candidates/builder-linux-dx008.json'
        self.addCleanup(self.worker.doCleanups)
        self.worker.setUp()

    def test_retained_stage_error_precedes_late_encoded_output_mismatch(self):
        worker = self.worker
        worker.authoring_source('''from pathlib import Path
from flow_sdk import DAG,task,Output,TaskContext,ABSENT
@task(outputs={'scalar':Output(),'file':Output(codec='file',optional=True)},max_bytes=1)
def produce(*,context:TaskContext):
    Path(TASK_MARKER).open('a').write('r')
    return {'scalar':7,'file':ABSENT}
with DAG('mixed') as workflow:
    produce()
''')
        built = worker.call()
        self.assertEqual(built.returncode, 0, built.stdout + built.stderr)
        command = worker.task_command(json.loads(built.stdout)['receipt'], 'produce')
        completed = worker.task_context(command, 'run-task')
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        receipt = json.loads(completed.stdout)['receipt']
        self.assertEqual(receipt['outputs']['scalar']['result']['payload']['value'],
                         {'tag': 'int', 'decimal': '7'})
        self.assertEqual(receipt['outputs']['file']['presence'], 'ABSENT')
        self.assertEqual(receipt['file_stages']['file']['retained_byte_count'], '0')
        self.assertEqual(worker.task_marker.read_text(), 'r')
        worker.source.unlink()
        worker.import_marker.unlink(missing_ok=True)
        worker.task_marker.unlink()

        def image():
            with database(f'file:{worker.workspace}/metadata.sqlite?mode=ro', uri=True) as connection:
                return {
                    table: connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall()
                    for table in ('facts', 'records', 'task_completions', 'runtime_admissions',
                                  'task_output_slots', 'launches')
                }

        def replace(value):
            raw = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
            digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
            self.assertLessEqual(len(raw), int(json.loads(worker.profile.read_text())['limits']['query_bytes']))
            with database(worker.workspace / 'metadata.sqlite') as connection:
                connection.execute('UPDATE task_completions SET body=?,body_digest=? WHERE command_id=?',
                                   (raw, digest, command['command_id']))
                connection.execute('UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?',
                                   (raw, digest, int(receipt['committed_sequence'])))

        pristine = image()
        inspected = worker.task_context(command, 'inspect-task-completion', interpreter='/nonexistent/python')
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)
        self.assertEqual(image(), pristine)
        try:
            for missing_count, wrong_output, expected in (
                (False, True, 'CORRUPT_STORE'),
                (True, True, 'RETAINED_STAGE_REQUIRED'),
                (True, False, 'RETAINED_STAGE_REQUIRED'),
            ):
                with self.subTest(missing_count=missing_count, wrong_output=wrong_output):
                    candidate = json.loads(json.dumps(receipt))
                    if missing_count:
                        del candidate['file_stages']['file']['retained_byte_count']
                    if wrong_output:
                        # The proposal, native Result and slot fact/projection
                        # remain valid. Only the later stored output view lies.
                        candidate['outputs']['scalar']['result']['record_id'] = 'different'
                    replace(candidate)
                    before = image()
                    inspected = worker.task_context(command, 'inspect-task-completion',
                                                    interpreter='/nonexistent/python')
                    self.assertNotEqual(inspected.returncode, 0)
                    self.assertEqual(inspected.stderr.strip(), expected)
                    self.assertEqual(image(), before)
                    self.assertFalse(worker.import_marker.exists())
                    self.assertFalse(worker.task_marker.exists())
        finally:
            replace(receipt)
        self.assertEqual(image(), pristine)
        for mode in ('inspect-task-completion', 'run-task'):
            restored = worker.task_context(command, mode, interpreter='/nonexistent/python')
            self.assertEqual(restored.returncode, 0, restored.stdout + restored.stderr)
            decoded = json.loads(restored.stdout)
            self.assertEqual(decoded if mode == 'inspect-task-completion' else decoded['receipt'], receipt)
            after = image()
            if mode == 'inspect-task-completion':
                self.assertEqual(after, pristine)
            else:
                # Native terminal replay opens a writer and legitimately records
                # its new owner. It must not change any old fact or task data.
                self.assertTrue(set(pristine['facts']).issubset(set(after['facts'])))
                added = set(after['facts']) - set(pristine['facts'])
                self.assertEqual(len(added), 1)
                self.assertEqual({row[4] for row in added}, {'OWNER_ACQUIRED'})
                self.assertEqual({table: rows for table, rows in after.items() if table != 'facts'},
                                 {table: rows for table, rows in pristine.items() if table != 'facts'})
            self.assertFalse(worker.import_marker.exists())
            self.assertFalse(worker.task_marker.exists())

    def test_public_snapshot_size_and_private_owner_open_keep_distinct_errors(self):
        worker = self.worker
        command = worker.runtime_task_setup()
        completed = worker.task_context(command, "run-task")
        self.assertEqual(completed.returncode, 0, completed.stderr)
        receipt = json.loads(completed.stdout)["receipt"]
        worker.import_marker.unlink()
        worker.task_marker.unlink()

        def image():
            with database(f"file:{worker.workspace}/metadata.sqlite?mode=ro", uri=True) as connection:
                return {
                    table: connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall()
                    for table in ("workspace_header", "facts", "task_completions", "runtime_admissions")
                }

        def replace(value):
            raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
            digest = "sha256:" + hashlib.sha256(raw).hexdigest()
            with database(worker.workspace / "metadata.sqlite") as connection:
                connection.execute(
                    "UPDATE task_completions SET body=?,body_digest=? WHERE command_id=?",
                    (raw, digest, command["command_id"]),
                )
                connection.execute(
                    "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                    (raw, digest, int(receipt["committed_sequence"])),
                )
            return len(raw)

        # Positive passive read of the actual authenticated receipt, then an
        # oversized unknown field whose digest and corresponding fact agree.
        inspected = worker.task_context(command, "inspect-task-completion")
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), receipt)
        oversized = dict(receipt, padding="x" * 70000)
        size = replace(oversized)
        profile = json.loads(worker.profile.read_text())
        self.assertGreater(size, int(profile["limits"]["query_bytes"]))
        self.assertLessEqual(size, int(profile["limits"]["metadata_document_bytes"]))
        before = image()
        try:
            inspected = worker.task_context(command, "inspect-task-completion")
            self.assertNotEqual(inspected.returncode, 0)
            self.assertEqual(inspected.stderr.strip(), "RESOURCE_LIMIT")
            self.assertEqual(image(), before)
            reopened = worker.task_context(command, "run-task")
            self.assertNotEqual(reopened.returncode, 0)
            self.assertEqual(reopened.stderr.strip(), "CORRUPT_STORE")
            self.assertEqual(image(), before)
            self.assertFalse(worker.import_marker.exists())
            self.assertFalse(worker.task_marker.exists())
        finally:
            replace(receipt)

        # Repair reauthenticates and replays; it never grants another execution.
        replayed = worker.task_context(command, "run-task")
        self.assertEqual(replayed.returncode, 0, replayed.stderr)
        self.assertEqual(json.loads(replayed.stdout)["receipt"], receipt)
        self.assertFalse(worker.import_marker.exists())
        self.assertFalse(worker.task_marker.exists())
