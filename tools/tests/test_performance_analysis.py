"""Exact native math controls; E0 declarations never qualify measured performance."""
import hashlib
import json
from math import comb
from fractions import Fraction
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class PerformanceAnalysis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        result=subprocess.run(['cargo','build','--locked','--offline','-p','xtask'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/xtask'

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_PERFORMANCE_ANALYSIS_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep analysis packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'NATIVE_EXACT_ANALYSIS_E0_CONTROLS','commands':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='performance-analysis-',dir=ROOT/'target')
        self.addCleanup(self.temporary.cleanup); self.root=Path(self.temporary.name)
        raw=b'E0 DECLARATIONS, NOT MEASURED PERFORMANCE'
        (self.root/'source.raw').write_bytes(raw)
        self.input={'schema_version':1,'purpose':'DOCUMENT_FIXTURE','synthetic':True,'metric':'startup',
            'warmup_trials':0,'measured_trials':200,'quantity_scope':'PARENT_LAUNCH_TO_REAP_WALL_NS',
            'assumptions':{'iid_stationary':True,'paired_randomized':True,'contracts_matched':True,'process_tree_accounted':True},
            'raw_sources':[{'path':'source.raw','sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)}],
            'samples':[{'phase':'MEASUREMENT','ordinal':i,'outcome':'SUCCEEDED','invalidity_reason':None,
                'measurement':{'value':str(i+1)}} for i in range(200)]}

    def call(self, document=True):
        path=self.root/'input.json'; path.write_text(json.dumps(self.input))
        args=[str(self.binary),'performance','analyze','--input',str(path),'--evidence-root',str(self.root),
            '--document-fixture' if document else '--exploratory']
        result=subprocess.run(args,capture_output=True,text=True,timeout=15,env={'PATH':'/nonexistent'})
        self.observations.append({'test':self.id(),'argv':args,'exit_code':result.returncode,'stdout':result.stdout,
            'stderr':result.stderr,'input_sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
        return result

    def test_p95_uses_the_familywise_bound_and_never_qualifies_a_product(self):
        result=self.call(); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)
        self.assertEqual(data['analysis_verdict'],'WITHIN_DECLARED_BOUND')
        self.assertEqual(data['empirical_rank'],190)
        self.assertEqual(data['bound']['rank'],198)
        self.assertFalse(data['performance_qualified']); self.assertFalse(data['b01_closed'])

    def values(self, values):
        self.input['measured_trials']=len(values)
        self.input['samples']=[{'phase':'MEASUREMENT','ordinal':i,'outcome':'SUCCEEDED','invalidity_reason':None,
            'measurement':{'value':str(value)}} for i,value in enumerate(values)]

    def pairs(self, pairs):
        self.input.update(metric='reuse_100_80',quantity_scope='MATCHED_END_TO_END_PAIRED_NS',measured_trials=len(pairs))
        self.input['samples']=[{'phase':'MEASUREMENT','ordinal':i,'outcome':'SUCCEEDED','invalidity_reason':None,
            'measurement':{'baseline_ns':str(base),'candidate_ns':str(candidate)}} for i,(base,candidate) in enumerate(pairs)]

    def data(self):
        result=self.call(); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        return json.loads(result.stdout)

    def rejects(self, code, **options):
        result=self.call(**options); self.assertEqual(result.returncode,1,result.stdout+result.stderr)
        data=json.loads(result.stdout); self.assertEqual(data['error'],code)
        self.assertFalse(data['performance_qualified'])

    def test_exact_rank_proofs_match_independent_python_combinatorics(self):
        for n in (1,2,98,99,100,200,1000):
            with self.subTest(n=n):
                self.values(range(1,n+1)); data=self.data()
                denominator=20**n; cumulative=0; expected=None
                for k in range(n):
                    cumulative+=comb(n,k)*19**k
                    if cumulative*160>=denominator*159:expected=k+1; break
                if expected is None:
                    self.assertNotIn('bound',data)
                    self.assertEqual(data['analysis_verdict'],'INCONCLUSIVE')
                else:
                    bound=data['bound']; self.assertEqual(bound['rank'],expected)
                    self.assertEqual(int(bound['coverage_numerator_hex'],16),cumulative)
                    self.assertEqual(int(bound['coverage_denominator_hex'],16),denominator)
                    self.assertGreaterEqual(Fraction(cumulative,denominator),Fraction(159,160))

    def test_point_within_budget_does_not_hide_uncertain_or_failing_tails(self):
        self.values([1]*197+[50_000_001]*3)
        data=self.data(); self.assertEqual(data['empirical_value'],'1')
        self.assertEqual(data['analysis_verdict'],'INCONCLUSIVE')
        self.assertEqual(data['reason'],'UPPER_BOUND_CROSSES_BUDGET')
        self.values([50_000_000]*200); self.assertEqual(self.data()['analysis_verdict'],'WITHIN_DECLARED_BOUND')
        self.values([50_000_001]*200); self.assertEqual(self.data()['analysis_verdict'],'FAIL')

    def test_paired_log_median_bound_is_exact_and_not_a_geometric_mean(self):
        self.pairs([(3*(i+1),i+1) for i in range(200)])
        data=self.data(); bound=data['bound']; self.assertEqual(bound['rank'],82)
        cdf=sum(comb(200,k) for k in range(82))
        self.assertEqual(int(bound['coverage_numerator_hex'],16),2**200-cdf)
        self.assertEqual(int(bound['coverage_denominator_hex'],16),2**200)
        value=data['bound_value']; self.assertEqual(Fraction(int(value['numerator']),int(value['denominator'])),3)
        self.assertEqual(data['analysis_verdict'],'WITHIN_DECLARED_BOUND')

    def test_paired_uncertainty_and_assumptions_cannot_be_removed(self):
        self.pairs([(4,1)]*7); data=self.data()
        self.assertEqual(data['reason'],'INSUFFICIENT_FINITE_MEDIAN_BOUND')
        self.pairs([(1,1)]*90+[(3,1)]*110); data=self.data()
        self.assertEqual(data['reason'],'LOWER_BOUND_CROSSES_MARGIN')
        self.pairs([(3,1)]*200); self.input['assumptions']['paired_randomized']=False
        self.assertEqual(self.data()['analysis_verdict'],'INCONCLUSIVE')

    def test_ratio_near_u64_limit_uses_exact_cross_products(self):
        maximum=2**64-1
        self.pairs([(maximum-1,maximum//3)]*200)
        self.assertEqual(self.data()['analysis_verdict'],'FAIL')
        self.pairs([(maximum,maximum//3)]*200)
        self.assertEqual(self.data()['analysis_verdict'],'WITHIN_DECLARED_BOUND')

    def test_signed_handoff_and_actual_memory_scope_remain_explicit(self):
        self.input.update(metric='handoff',quantity_scope='PAIRED_COORDINATOR_PEAK_RSS_BYTES',measured_trials=1)
        self.input['samples']=self.input['samples'][:1]
        self.input['samples'][0]['measurement']={'small_bytes':str(2**64-1),'large_bytes':'0'}
        data=self.data(); self.assertEqual(data['observed_maximum'],str(-(2**64-1)))
        self.assertEqual(data['claim_scope'],'OBSERVED_PEAK_ONLY_NOT_POPULATION_BOUND')
        self.input['quantity_scope']='LOGICAL_RESERVATION_BYTES'; self.rejects('INVALID_QUANTITY_SCOPE')

    def test_package_bytes_are_one_exact_declared_artifact_not_a_population_claim(self):
        self.input.update(metric='distribution_native',quantity_scope='COMPRESSED_DISTRIBUTION_BYTES')
        self.values([40*1048576]); data=self.data()
        self.assertEqual(data['analysis_verdict'],'WITHIN_DECLARED_BOUND')
        self.assertEqual(data['claim_scope'],'EXACT_DECLARED_ARTIFACT_ONLY')
        self.values([40*1048576+1]); self.assertEqual(self.data()['analysis_verdict'],'FAIL')
        self.values([1,1]); self.assertEqual(self.data()['analysis_verdict'],'INCONCLUSIVE')

    def test_product_and_warmup_failures_and_harness_invalidity_are_never_filtered(self):
        self.input['warmup_trials']=1
        self.input['samples'].insert(0,{'phase':'WARMUP','ordinal':0,'outcome':'TIMED_OUT','invalidity_reason':None,'measurement':None})
        data=self.data(); self.assertEqual(data['analysis_verdict'],'FAIL')
        self.assertEqual(data['retained_slots'],201)
        self.assertEqual(data['declared_outcomes']['TIMED_OUT'],1)
        self.input['samples'][0].update(outcome='HARNESS_INVALID',invalidity_reason='OBSERVER_FAULT')
        data=self.data(); self.assertEqual(data['analysis_verdict'],'INCONCLUSIVE')
        self.assertEqual(data['declared_outcomes']['HARNESS_INVALID'],1)
        self.input['samples'][0]['invalidity_reason']='PRODUCT_CRASH'; self.rejects('INVALID_HARNESS_EXCLUSION')

    def test_slot_loss_duplicates_unbounded_counts_and_noncanonical_quantities_reject(self):
        removed=self.input['samples'].pop(); self.rejects('INCOMPLETE_ANALYSIS_LEDGER')
        self.input['samples'].append(removed)
        self.input['samples'][1]['ordinal']=0; self.rejects('DUPLICATE_ANALYSIS_SLOT')
        self.input['samples'][1]['ordinal']=1
        for value in ('01','-1','18446744073709551616','NaN'):
            self.input['samples'][0]['measurement']['value']=value
            self.rejects('INVALID_ANALYSIS_QUANTITY')
        self.input['measured_trials']=1001; self.rejects('UNSUPPORTED_ANALYSIS_COUNT')

    def test_confirmation_labels_missing_assumptions_and_wrong_provenance_cannot_qualify(self):
        self.input['purpose']='CONFIRMATION'; self.rejects('ANALYSIS_COHORT_NOT_EXPLORATORY')
        self.input['purpose']='DOCUMENT_FIXTURE'; self.rejects('ANALYSIS_COHORT_NOT_EXPLORATORY',document=False)
        self.input['assumptions']['iid_stationary']=False
        self.assertEqual(self.data()['analysis_verdict'],'INCONCLUSIVE')
        self.input['raw_sources'][0]['sha256']='0'*64; self.rejects('INVALID_PERFORMANCE_BINDING')

    def test_operator_budget_rows_match_the_native_unit_conversion(self):
        decision=json.loads((ROOT/'docs/decisions/B01.json').read_text())
        for row in decision['budgets']:
            with self.subTest(metric=row['metric']):
                metric=row['metric']; self.input['metric']=metric; self.values([1])
                self.input['assumptions']['iid_stationary']=True
                self.input['quantity_scope']=('PARENT_LAUNCH_TO_REAP_WALL_NS' if metric=='startup' else
                    'END_TO_END_PLAN_WALL_NS' if metric=='planning' else
                    'PAIRED_COORDINATOR_PEAK_RSS_BYTES' if metric=='handoff' else
                    'COMPRESSED_DISTRIBUTION_BYTES' if metric.startswith('distribution_') else 'COORDINATOR_PEAK_RSS_BYTES')
                if metric=='handoff':self.input['samples'][0]['measurement']={'small_bytes':'1','large_bytes':'2'}
                data=self.data()
                self.assertEqual(int(data['budget_value']),row['release']*(1_000_000 if row['unit']=='ms' else 1048576))

    def test_input_cannot_choose_an_unadjusted_error_rate_after_seeing_samples(self):
        self.input['local_risk_divisor']=20
        self.rejects('INVALID_ANALYSIS_INPUT')
