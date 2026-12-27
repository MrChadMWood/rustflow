"""Real native graph rejection witnesses and captured construction origins."""
import json
import os
from pathlib import Path
import unittest
import test_authoring_diagnostics as existing
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]


# Oracles are native cycle witnesses, not elapsed time. A class that borrows
# AuthoringDiagnostics.setUp needs its own mark (compile approvals expire on
# the owner invocation deadline; wall_clock_profile.py).
@wall_clock_incidental
class GraphDiagnostics(unittest.TestCase):
    builder_source=existing.AuthoringDiagnostics.builder_source
    compile_error=existing.AuthoringDiagnostics.compile_error

    @classmethod
    def setUpClass(cls):existing.AuthoringDiagnostics.setUpClass.__func__(cls)

    def setUp(self):existing.AuthoringDiagnostics.setUp(self)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_GRAPH_DIAGNOSTIC_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='PUBLIC_NATIVE_GRAPH_DIAGNOSTIC_CANDIDATE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def source_text(self):
        return "from rflow import DAG,task\n@task\ndef a():raise RuntimeError('body')\n@task\ndef b():raise RuntimeError('body')\nwith DAG('cycle') as workflow:\n    second=b()\n    first=a()\nfirst >> second\nsecond >> first\n"

    def assert_call(self,span,text,lexeme,role):
        raw=text.encode();start=raw.rindex(lexeme.encode());prefix=raw[:start].decode().replace('\r\n','\n').replace('\r','\n')
        self.assertEqual(span,dict(role=role,start_byte=start,end_byte=start+len(lexeme.encode()),line=prefix.count('\n')+1,column=len(prefix.rsplit('\n',1)[-1])+1,coverage='CANDIDATE_RANGE'))

    def test_native_cycle_reports_closed_path_and_both_sorted_task_origins(self):
        text=self.source_text();data=self.compile_error(text,code='GRAPH_CYCLE')
        self.assertEqual(len(data['error']['source_spans']),2,data)
        details=data['error']['details'];self.assertEqual(details['cycle_paths'],['a','b','a'])
        self.assertEqual(details['task_path'],'a');self.assertEqual(details['related_task_path'],'b')
        self.assert_call(data['error']['source_spans'][0],text,'a()','ERROR')
        self.assert_call(data['error']['source_spans'][1],text,'b()','RELATED_TASK')

    def test_blocked_downstream_task_is_not_a_cycle_member_even_when_lexically_first(self):
        text="from rflow import DAG,task\n@task\ndef z1():raise RuntimeError('body')\n@task\ndef z2():raise RuntimeError('body')\n@task\ndef a_tail():raise RuntimeError('body')\nwith DAG('tail') as workflow:\n    tail=a_tail()\n    second=z2()\n    first=z1()\nfirst >> second\nsecond >> first\nsecond >> tail\n"
        data=self.compile_error(text,code='GRAPH_CYCLE')
        self.assertEqual(data['error']['details']['cycle_paths'],['z1','z2','z1'])
        self.assert_call(data['error']['source_spans'][0],text,'z1()','ERROR')

    def test_three_node_witness_follows_edge_direction_instead_of_sorting_members(self):
        text="from rflow import DAG,task\n@task\ndef a():raise RuntimeError('body')\n@task\ndef b():raise RuntimeError('body')\n@task\ndef c():raise RuntimeError('body')\nwith DAG('directed') as workflow:\n    second=b()\n    third=c()\n    first=a()\nfirst >> third\nthird >> second\nsecond >> first\n"
        data=self.compile_error(text,code='GRAPH_CYCLE');self.assertEqual(data['error']['details']['cycle_paths'],['a','c','b','a'])
        self.assert_call(data['error']['source_spans'][1],text,'c()','RELATED_TASK')

    def test_self_cycle_has_one_origin_and_no_invented_related_task(self):
        text=self.source_text().replace('first >> second\nsecond >> first','first >> first')
        data=self.compile_error(text,code='GRAPH_CYCLE');self.assertEqual(data['error']['details']['cycle_paths'],['a','a'])
        self.assertEqual(len(data['error']['source_spans']),1);self.assertNotIn('related_task_path',data['error']['details'])

    def test_task_construction_order_does_not_change_native_cycle_witness(self):
        text=self.source_text();first=self.compile_error(text,code='GRAPH_CYCLE')
        self.setUp();text=text.replace('second=b()\n    first=a()','first=a()\n    second=b()')
        second=self.compile_error(text,code='GRAPH_CYCLE')
        self.assertEqual(first['error']['details']['cycle_paths'],second['error']['details']['cycle_paths'])
        self.assert_call(second['error']['source_spans'][0],text,'a()','ERROR')

    def test_manual_cycle_reports_native_paths_without_fabricating_call_origins(self):
        text=self.builder_source().replace('edges=[]','edges=[dict(from_task="task",to_task="task",kind="CONTROL",output_name=None,input_name=None)]')
        data=self.compile_error(text,code='GRAPH_CYCLE')
        self.assertEqual(data['error']['details']['cycle_paths'],['task','task'])
        self.assertEqual(data['error']['source_spans'],[]);self.assertEqual(data['error']['details']['source_location_status'],'UNAVAILABLE')

    def test_missing_primary_call_keeps_related_origin_explicitly_partial(self):
        text=self.source_text().replace('first=a()',"exec('first=a()')")
        data=self.compile_error(text,code='GRAPH_CYCLE');self.assertEqual(len(data['error']['source_spans']),1)
        self.assertEqual(data['error']['details']['source_location_status'],'PARTIAL')
        self.assert_call(data['error']['source_spans'][0],text,'b()','RELATED_TASK')

    def test_forged_cycle_call_coordinate_is_rejected_by_native_bridge(self):
        text='import sys\n'+self.source_text().replace('first >> second',"sys._getframe().f_back.f_locals['locations'].calls[workflow]['a']['line']='999'\nfirst >> second")
        data=self.compile_error(text,code='SOURCE_LOCATION_MISMATCH')
        self.assertEqual(data['error']['source_spans'],[]);self.assertNotIn('details',data['error'])

    def test_grouped_cycle_paths_retain_visible_scopes_and_individual_call_sites(self):
        text=self.source_text().replace('from rflow import DAG,task','from rflow import DAG,task,TaskGroup').replace('    second=b()\n    first=a()',"    with TaskGroup('right'):\n        second=b()\n    with TaskGroup('left'):\n        first=a()")
        data=self.compile_error(text,code='GRAPH_CYCLE');self.assertEqual(data['error']['details']['cycle_paths'],['left/a','right/b','left/a'])
        self.assert_call(data['error']['source_spans'][0],text,'a()','ERROR');self.assert_call(data['error']['source_spans'][1],text,'b()','RELATED_TASK')
