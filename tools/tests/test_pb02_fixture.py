"""Exact PB-02 reference graph/closure controls; no native plan timing claim."""
import json
import hashlib
import importlib.util
import os
from pathlib import Path
import subprocess
import struct
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class PB02Fixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        result=subprocess.run(['cargo','build','--locked','--offline','-p','xtask'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/xtask'
        result=subprocess.run([str(cls.binary),'performance-fixture','planning-identity'],capture_output=True,text=True,timeout=15)
        if result.returncode:raise AssertionError(result.stderr)
        cls.manifest=json.loads(result.stdout)
        spec=importlib.util.spec_from_file_location('pb02_reference_preparation',ROOT/'tools/prepare_pb02_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);cls.preparation=module

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_PB02_FIXTURE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep planning packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'PB02_REFERENCE_CLOSURE_REAL_BYTES_NOT_NATIVE_PLAN_PERFORMANCE','commands':cls.observations},stream,indent=2);stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='pb02-reference-',dir=ROOT/'target');self.addCleanup(self.temporary.cleanup)
        self.parent=Path(self.temporary.name);self.counter=0
        self.make()

    def make(self,variant='TAIL_ONE_PERCENT',history=1000,seeds=None):
        self.counter+=1;self.root=self.parent/f'case-{self.counter}'
        self.case=self.preparation.create_case(self.root,self.manifest,variant,history,seeds)

    def changed_file(self,name,data):
        path=self.root/self.case[name]['path'];path.write_bytes(data)
        self.case[name].update(sha256=hashlib.sha256(data).hexdigest(),size_bytes=len(data))

    def index(self):return json.loads((self.root/self.case['delta_index']['path']).read_text())
    def change_index(self,index):self.changed_file('delta_index',self.preparation.canonical(index))

    def call(self,document=True):
        path=self.root/'case.json';path.write_text(json.dumps(self.case))
        args=[str(self.binary),'performance-fixture','planning-check','--input',str(path),'--evidence-root',str(self.root)]
        if document:args.append('--document-fixture')
        result=subprocess.run(args,capture_output=True,text=True,timeout=15,env={'PATH':'/nonexistent'})
        self.observations.append({'test':self.id(),'argv':args,'exit_code':result.returncode,'stdout':result.stdout,
            'stderr':result.stderr,'input_sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
        return result

    def data(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr);return json.loads(result.stdout)

    def rejects(self,code):
        result=self.call();self.assertEqual(result.returncode,1,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['error'],code)

    def test_definition_has_exact_graph_and_one_percent_affected_control(self):
        result=subprocess.run([str(self.binary),'performance-fixture','planning-identity'],capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)
        self.assertEqual(data['definition']['node_count'],10000)
        self.assertEqual(data['definition']['edge_count'],20000)
        self.assertEqual(data['definition']['tail_control_seed'],9900)
        self.assertEqual(data['definition']['tail_affected_nodes'],100)

    def test_sparse_and_dense_controls_match_independent_full_recomputation(self):
        data=self.data()
        self.assertEqual(data['affected_ordinals'],self.preparation.full_closure([9900]))
        self.assertEqual(data['affected_nodes'],100)
        self.assertEqual(data['incremental_reference']['child_edges_visited'],197)
        self.make('DENSE_ROOT_CHANGE');data=self.data()
        self.assertEqual(data['affected_ordinals'],self.preparation.full_closure([0]))
        self.assertEqual(data['affected_nodes'],10000)
        self.assertEqual(data['incremental_reference']['child_edges_visited'],20000)
        for key in ('native_planning_qualified','performance_qualified','execution_authorized','b01_closed','b02_closed'):self.assertFalse(data[key])

    def test_actual_million_history_rows_do_not_become_a_hidden_zero_work_claim(self):
        results=[]
        for history in (1000,1000000):
            self.make('UNCHANGED',history);data=self.data();results.append(data)
            self.assertEqual((self.root/'history.bin').stat().st_size,history*8)
            self.assertEqual(data['affected_nodes'],0)
            self.assertEqual(data['incremental_reference'],{'node_visits':0,'child_edges_visited':0,'history_rows_traversed':0})
            self.assertEqual(data['fixture_admission']['history_bytes_read'],history*8)
            self.assertEqual(data['fixture_admission']['history_rows_checked'],history)
            self.assertEqual(data['full_reference']['node_visits'],10000)
            self.assertEqual(data['full_reference']['parent_edges_visited'],20000)
        self.assertEqual(results[0]['affected_sha256'],results[1]['affected_sha256'])

    def test_explicit_controls_agree_for_tail_and_multiple_source_changes(self):
        for seeds in ([9999],[5000,9000],[3,4,5],[],[0,9999]):
            with self.subTest(seeds=seeds):
                self.make('EXPLICIT_CONTROL',seeds=seeds)
                self.assertEqual(self.data()['affected_ordinals'],self.preparation.full_closure(seeds))

    def test_omitted_delta_cannot_misreport_changed_versions_as_unchanged(self):
        index=self.index();index['dirty_seeds']=[];self.change_index(index)
        self.rejects('STALE_REFERENCE_INDEX')

    def test_stale_cut_and_projector_binding_reject(self):
        original=self.case['selected_cut'];self.case['selected_cut']='0'*64;self.rejects('STALE_REFERENCE_INDEX')
        self.case['selected_cut']=original
        index=self.index();index['projector']='old-projector';self.change_index(index);self.rejects('STALE_REFERENCE_INDEX')

    def test_rehashed_duplicate_cycle_or_missing_edges_are_not_the_fixed_graph(self):
        original=(self.root/'graph.bin').read_bytes()
        for graph in (original[:-4]+original[:4],original[:-4]+struct.pack('<HH',9999,0),original[:-4]):
            self.changed_file('graph',graph);self.rejects('PB02_GRAPH_MISMATCH')

    def test_history_scope_and_ordinal_corruption_are_not_ignored_as_unrelated(self):
        original=(self.root/'history.bin').read_bytes()
        self.changed_file('unrelated_history',original[:-8]+struct.pack('<II',999,0));self.rejects('PB02_HISTORY_MISMATCH')
        self.changed_file('unrelated_history',original[:-8]+struct.pack('<II',998,0x554e524c));self.rejects('PB02_HISTORY_MISMATCH')

    def test_prespecified_scenario_cannot_change_affected_fraction_by_relabeling(self):
        self.case['variant']='UNCHANGED';self.rejects('PB02_SCENARIO_MISMATCH')

    def test_oversized_and_unsafe_inputs_reject_and_reference_data_are_not_native_plans(self):
        self.case['history_records']=1000001;self.rejects('PB02_HISTORY_STRATUM_MISMATCH')
        self.case['history_records']=1000
        self.case['graph']['path']='../outside';self.rejects('UNSAFE_EVIDENCE_PATH')
        result=self.call(document=False)
        self.assertEqual(json.loads(result.stdout)['error'],'REFERENCE_FIXTURE_NOT_NATIVE_PLANNING')
