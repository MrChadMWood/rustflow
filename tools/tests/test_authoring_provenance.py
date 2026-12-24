"""Exact captured-byte call provenance through the real supervised builder."""
import json
import os
from pathlib import Path
import unittest
import hashlib
import select
from store_fixtures import database
from trusted_builder_fixture import TrustedBuilderFixture
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Its oracle is not elapsed time: the shared TrustedBuilderFixture setUp binds
# the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class AuthoringProvenance(unittest.TestCase):
    builder_source=TrustedBuilderFixture.builder_source
    argv=TrustedBuilderFixture.argv
    call=TrustedBuilderFixture.call
    paused=TrustedBuilderFixture.paused

    @classmethod
    def setUpClass(cls):TrustedBuilderFixture.setUpClass.__func__(cls)

    def setUp(self):TrustedBuilderFixture.setUp(self)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_PROVENANCE_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_AUTHORING_CALL_PROVENANCE_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def construct(self,text):
        self.source.write_bytes(text.encode('utf-8'));result=self.call()
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertFalse(self.task_marker.exists());return json.loads(result.stdout)

    def assert_call(self,data,path,text,lexeme):
        tasks=data['definition']['payload']['tasks'];index=next(i for i,task in enumerate(tasks) if task['path']==path)
        entries=[entry for entry in data['source_map']['payload']['entries'] if entry['semantic_pointer']==f'/tasks/{index}']
        self.assertEqual(len(entries),1,(path,data['source_map']))
        span=entries[0]['span'];raw=text.encode('utf-8');start=raw.rindex(lexeme.encode('utf-8'));end=start+len(lexeme.encode('utf-8'))
        self.assertEqual((span['byte_start'],span['byte_end']),(str(start),str(end)))
        prefix=raw[:start].decode('utf-8').replace('\r\n','\n').replace('\r','\n')
        self.assertEqual((span['line'],span['column']),(str(prefix.count('\n')+1),str(len(prefix.rsplit('\n',1)[-1])+1)))
        self.assertIn(span['source_id'],data['source_map']['payload']['source_snapshot_ids'])
        self.assertEqual(raw[start:end].decode('utf-8'),lexeme)

    def test_nested_calls_remain_distinct_after_native_task_sorting(self):
        text='''from flow_sdk import DAG,task
@task
def z():raise RuntimeError('body')
@task
def a(value):raise RuntimeError('body')
with DAG('calls') as workflow:
    a(z())
'''
        data=self.construct(text);self.assert_call(data,'a',text,'a(z())');self.assert_call(data,'z',text,'z()')

    def test_unicode_and_crlf_keep_original_byte_offsets_and_scalar_columns(self):
        text="from flow_sdk import DAG,task\r\n@task\r\ndef echo(value):raise RuntimeError('body')\r\nwith DAG('unicode') as workflow:\r\n    label='é'; echo(1); echo(2)\r\n"
        data=self.construct(text);self.assert_call(data,'echo',text,'echo(1)');self.assert_call(data,'echo_2',text,'echo(2)')

    def test_multiline_group_call_maps_to_the_call_not_the_entire_file(self):
        text='''from flow_sdk import DAG,task,TaskGroup
@task
def value(number):raise RuntimeError('body')
with DAG('multiline') as workflow:
    with TaskGroup('group'):
        value(
            7
        )
'''
        data=self.construct(text);self.assert_call(data,'group/value',text,'value(\n            7\n        )')

    def test_decorated_dag_preserves_inner_executed_call_site(self):
        text='''from flow_sdk import dag,task
@task
def value():raise RuntimeError('body')
@dag
def pipeline():
    value()
workflow=pipeline()
'''
        data=self.construct(text);self.assert_call(data,'value',text,'    value()'.lstrip())

    def test_manual_candidate_has_only_honest_whole_file_fallback(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stderr)
        entries=json.loads(result.stdout)['source_map']['payload']['entries']
        self.assertEqual(len(entries),1);self.assertEqual(entries[0]['semantic_pointer'],'')

    def test_map_replay_survives_original_source_removal(self):
        text="from flow_sdk import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('replay') as workflow:value()\n"
        data=self.construct(text);self.assert_call(data,'value',text,'value()');self.source.unlink()
        replay=self.call();self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertTrue(json.loads(replay.stdout)['replayed']);self.assertEqual(json.loads(replay.stdout)['source_map'],data['source_map'])

    def test_comments_change_source_map_without_changing_semantic_definition(self):
        text="from flow_sdk import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('identity') as workflow:value()\n"
        first=self.construct(text)
        self.setUp();second=self.construct('# shifted source only\n'+text)
        self.assertEqual(first['definition']['record_id'],second['definition']['record_id'])
        self.assertNotEqual(first['source_map']['record_id'],second['source_map']['record_id'])
        self.assert_call(second,'value','# shifted source only\n'+text,'value()')

    def test_cr_only_source_does_not_use_utf8_byte_columns_as_scalar_columns(self):
        text="from flow_sdk import DAG,task\r@task\rdef value():raise RuntimeError('body')\rwith DAG('cr') as workflow:\r\tlabel='é'; value()\r"
        data=self.construct(text);self.assert_call(data,'value',text,'value()')

    def test_dynamic_snippet_does_not_invent_a_captured_call_span(self):
        text="from flow_sdk import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('dynamic') as workflow:exec('value()')\n"
        data=self.construct(text)
        self.assertEqual([task['path'] for task in data['definition']['payload']['tasks']],['value'])
        self.assertEqual([entry['semantic_pointer'] for entry in data['source_map']['payload']['entries']],[''])

    def test_late_native_store_map_controls_refuse_without_mutation(self):
        self.source.write_text("# é\nfrom flow_sdk import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('late') as workflow:value()\n")
        process, ready = self.paused('invalid-source-map-controls')
        self.assertEqual(ready['state'], 'SOURCE_MAP_VALIDATED')
        def files():
            return {str(p.relative_to(self.workspace)): hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in self.workspace.rglob('*') if p.is_file() and not p.name.endswith('-shm')}
        before = files()
        process.stdin.write('release\n')
        process.stdin.flush()
        self.assertTrue(select.select([process.stdout], [], [])[0])
        self.assertEqual(json.loads(process.stdout.readline())['state'], 'SOURCE_MAP_CONTROLS_REFUSED')
        # Compare while the writer is still held; ordinary Store drop may perform
        # a SQLite WAL checkpoint, which is not a rejected candidate mutation.
        self.assertEqual(files(), before)
        output, error = process.communicate(input='release\n')
        self.assertEqual(process.returncode, 0, output + error)
        controls = json.loads(output)
        self.assertEqual(controls['stage'], 'LATE_NATIVE_STORE_SOURCE_MAP')
        self.assertEqual(controls['errors']['late_pointer'], 'SOURCE_POINTER_NOT_FOUND')
        self.assertEqual(controls['errors']['late_span'], 'INVALID_SOURCE_SPAN')
        self.assertEqual(controls['errors']['utf8_middle'], 'INVALID_SOURCE_SPAN')
        self.assertEqual(controls['errors']['false_line'], 'SOURCE_LOCATION_MISMATCH')
        self.assertEqual(controls['errors']['false_column'], 'SOURCE_LOCATION_MISMATCH')
        self.assertEqual(controls['errors']['duplicate_source'], 'INVALID_SOURCE_REFERENCE')
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain IN ('definition','source_map','fingerprint')").fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT state FROM constructions').fetchone()[0], 'INTENDED')
        self.assertFalse(self.task_marker.exists())
        self.observations.append(dict(case=self.id(), native_controls=controls, durable_files_unchanged=True))
