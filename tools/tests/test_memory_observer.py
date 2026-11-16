"""RSS observations cannot promote noncoincident peaks to simultaneous memory."""
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class MemoryObserver(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec=importlib.util.spec_from_file_location('memory_observer',ROOT/'benchmarks/memory/linux_memory.py')
        cls.observer=importlib.util.module_from_spec(spec);spec.loader.exec_module(cls.observer)
        cls.observations=[]
        spec=importlib.util.spec_from_file_location('coordinator_fixture',ROOT/'tools/prepare_coordinator_fixture.py')
        cls.fixture=importlib.util.module_from_spec(spec);spec.loader.exec_module(cls.fixture)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_MEMORY_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep memory packets inside target')
            with path.open('x') as stream:json.dump({'scope':'REAL_EXPLICIT_INVENTORY_AND_E0_ARITHMETIC_NOT_NATIVE_WORKFLOW',
                'observations':cls.observations},stream,indent=2);stream.write('\n')

    def witness(self):
        process=subprocess.Popen([sys.executable,'-B','-u',str(ROOT/'tests/fixtures/process_tree/memory_target.py')],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None:process.kill()
            process.wait(timeout=5)
            for stream in (process.stdin,process.stdout,process.stderr):stream.close()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[],5)[0],'Witness readiness timeout')
        self.assertEqual(process.stdout.readline().strip(),'READY')
        return process

    def command(self,process,command):
        process.stdin.write(command+'\n');process.stdin.flush()
        self.assertTrue(select.select([process.stdout],[],[],5)[0],'Witness command timeout')
        self.assertEqual(process.stdout.readline().strip(),command)

    def sample(self,ordinal,coordinator=100,worker=10):
        return {'schema_version':1,'ordinal':ordinal,'started_ns':ordinal*100,
            'finished_ns':ordinal*100+10,'status':'OBSERVED','members':[
                {'identity':{'pid':10,'start_ticks':1,'role':'coordinator'},'status':'OBSERVED','rss_bytes':coordinator},
                {'identity':{'pid':11,'start_ticks':2,'role':'worker'},'status':'OBSERVED','rss_bytes':worker}]}

    def test_noncoincident_peaks_are_not_a_simultaneous_peak(self):
        result=self.observer.summarize([self.sample(0,100,10),self.sample(1,10,100)])
        self.assertEqual(result['role_sampled_max_rss_bytes']['coordinator'],100)
        self.assertEqual(result['role_sampled_max_rss_bytes']['worker'],100)
        self.assertEqual(result['max_census_rss_sum_bytes'],110)
        self.assertIsNone(result['simultaneous_process_tree_peak_bytes'])
        self.assertFalse(result['process_tree_complete'])
        self.assertFalse(result['performance_qualified'])
        self.assertIsNone(result['role_sampled_max_rss_bytes']['browser'])
        self.assertEqual(result['integrated_census_rss_byte_ns_twice'],'22000')
        self.observations.append({'test':self.id(),'input_class':'E0_ARITHMETIC','result':result})

    def test_missing_worker_is_not_zero_memory_or_a_bridged_integral(self):
        rows=[self.sample(index) for index in range(3)]
        rows[1]['status']='PARTIAL';rows[1]['members'][1].update(status='UNOBSERVED',rss_bytes=None)
        result=self.observer.summarize(rows)
        self.assertEqual(result['incomplete_ordinals'],[1])
        self.assertIsNone(result['censuses'][1]['rss_sum_bytes'])
        self.assertEqual(result['integrated_census_rss_byte_ns_twice'],'0')
        self.assertEqual(result['integrated_observed_interval_ns'],0)
        self.observations.append({'test':self.id(),'input_class':'E0_ARITHMETIC','result':result})

    def test_real_coordinator_worker_helper_and_browser_are_accounted_separately(self):
        processes=[self.witness() for _ in range(4)]
        selected=[self.observer.identity(process.pid,role) for process,role in zip(processes,self.observer.ROLES)]
        before=set(os.listdir('/proc/self/fd'))
        rows=[self.observer.scan(selected,0)]
        self.command(processes[1],'ALLOCATE');rows.append(self.observer.scan(selected,1))
        self.command(processes[1],'RELEASE');self.command(processes[3],'ALLOCATE');rows.append(self.observer.scan(selected,2))
        self.command(processes[3],'RELEASE')
        result=self.observer.summarize(rows)
        self.assertEqual(result['incomplete_ordinals'],[])
        self.assertGreater(rows[1]['members'][1]['rss_bytes']-rows[0]['members'][1]['rss_bytes'],8*1024*1024)
        self.assertGreater(rows[2]['members'][3]['rss_bytes']-rows[1]['members'][3]['rss_bytes'],8*1024*1024)
        self.assertGreater(rows[1]['members'][1]['rss_bytes']-rows[2]['members'][1]['rss_bytes'],8*1024*1024)
        for row in rows:
            self.assertEqual(row['observer']['status'],'OBSERVED')
            self.assertGreater(row['observer_cpu_ns'],0)
            for member in row['members']:
                self.assertEqual(self.observer.rss_value(member['smaps_rollup']),member['rss_bytes'])
                self.assertEqual(self.observer.stat_identity(member['stat_before']),self.observer.stat_identity(member['stat_after']))
        self.assertEqual(before,set(os.listdir('/proc/self/fd')))
        cleanup=[]
        for process in processes:
            process.stdin.write('EXIT\n');process.stdin.flush();self.assertEqual(process.wait(timeout=5),0)
            self.assertEqual(process.stdout.read(),'');self.assertEqual(process.stderr.read(),'')
            cleanup.append({'pid':process.pid,'reaped':True,'stdout_eof':True,'stderr_eof':True})
        self.observations.append({'test':self.id(),'input_class':'REAL_PYTHON_MEMORY_WITNESSES_NOT_NATIVE_COORDINATOR',
            'scans':rows,'summary':result,'cleanup':cleanup,'observer_fd_set_unchanged':True})

    def test_stale_identity_and_dead_process_remain_unobserved(self):
        process=self.witness();selected=self.observer.identity(process.pid,'coordinator')
        wrong=dict(selected,start_ticks=selected['start_ticks']+1)
        stale=self.observer.scan([wrong],0)
        self.assertEqual(stale['status'],'PARTIAL');self.assertEqual(stale['members'][0]['error'],'MEMORY_IDENTITY_MISMATCH')
        self.assertIsNone(stale['members'][0]['rss_bytes'])
        process.kill();process.wait(timeout=5)
        dead=self.observer.scan([selected],0)
        self.assertEqual(dead['status'],'PARTIAL');self.assertIsNone(dead['members'][0]['rss_bytes'])
        self.assertIsNone(self.observer.summarize([dead])['max_census_rss_sum_bytes'])
        self.observations.append({'test':self.id(),'stale':stale,'dead':dead,'reaped':True})

    def test_inventory_and_time_substitutions_reject(self):
        for mutation in ('pid','start_ticks','role','ordinal','time','negative','boolean','missing'):
            rows=[self.sample(0),self.sample(1)]
            if mutation in ('pid','start_ticks'):rows[1]['members'][1]['identity'][mutation]+=1
            elif mutation=='role':rows[1]['members'][1]['identity']['role']='helper'
            elif mutation=='ordinal':rows[1]['ordinal']=3
            elif mutation=='time':rows[1]['started_ns']=0
            elif mutation=='negative':rows[1]['members'][1]['rss_bytes']=-1
            elif mutation=='boolean':rows[1]['members'][1]['rss_bytes']=True
            else:rows[1]['members'][1]['status']='MISSING'
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):self.observer.summarize(rows)

    def test_bounded_inventory_refuses_duplicates_missing_coordinator_and_observer(self):
        selected=self.observer.identity(os.getpid(),'coordinator')
        for inventory in ([],[selected]*17,[selected,selected],[dict(selected,role='worker')],[selected]):
            with self.assertRaises(ValueError):self.observer.scan(inventory,0)
        with self.assertRaises(ValueError):self.observer.summarize([self.sample(0)]*129)

    def test_rollup_units_duplicates_missing_and_proc_stat_comm(self):
        for raw in ('Rss: 1 MB','Rss: 1 kB\nRss: 2 kB','Pss: 3 kB','Rss: -1 kB','Rss: １ kB'):
            with self.assertRaises(ValueError):self.observer.rss_value(raw)
        self.assertEqual(self.observer.rss_value('Pss: 5 kB\nRss: 12 kB\n'),12288)
        raw='123 (name ) with ( spaces) '+' '.join(['S']+['0']*18+['789']+['0']*2)
        self.assertEqual(self.observer.stat_identity(raw),(123,789))

    def test_proc_reader_bounds_bytes_rejects_links_and_does_not_block_on_fifo(self):
        with tempfile.TemporaryDirectory(prefix='memory-reader-',dir=ROOT/'target') as temporary:
            root=Path(temporary);(root/'large').write_bytes(b'x'*(self.observer.MAX_FILE_BYTES+1))
            (root/'alias').symlink_to('large');os.mkfifo(root/'fifo',0o600)
            directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC)
            try:
                before=set(os.listdir('/proc/self/fd'))
                with self.assertRaisesRegex(ValueError,'MEMORY_PROC_FILE_BOUND'):self.observer.read_file(directory,'large')
                with self.assertRaises(OSError):self.observer.read_file(directory,'alias')
                self.assertEqual(self.observer.read_file(directory,'fifo'),'')
                self.assertEqual(before,set(os.listdir('/proc/self/fd')))
            finally:os.close(directory)

    def test_reference_workload_has_all_100_required_units_and_900_edges(self):
        value=self.fixture.manifest();definition=value['definition']
        self.assertEqual(definition['node_count'],100);self.assertEqual(definition['edge_count'],900)
        layers=[list(range(start,start+10)) for start in range(0,100,10)]
        expected=sorted([parent,child] for parents,children in zip(layers,layers[1:]) for child in children for parent in parents)
        self.assertEqual(definition['edges'],expected)
        for ordinal,unit in enumerate(definition['units']):
            key=f'n{ordinal:03d}';self.assertEqual(unit['key'],key)
            self.assertEqual(unit['payload_sha256'],hashlib.sha256((key*1024).encode()).hexdigest())
        self.assertEqual(definition['required_outputs'],100);self.assertEqual(definition['required_checks'],100)
        self.assertEqual(definition['native_lifecycle'],'NOT_RUN')
        self.assertFalse(value['native_execution_qualified']);self.assertFalse(value['performance_qualified'])
        self.assertEqual(json.loads((ROOT/'benchmarks/fixtures/coordinator-v1.json').read_text()),value)


if __name__=='__main__':unittest.main()
