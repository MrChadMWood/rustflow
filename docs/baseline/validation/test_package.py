"""Tests of the document validator, not LocalFlow runtime tests."""
import copy,unittest
from pathlib import Path
import validate_package as vp
ROOT=Path(__file__).resolve().parents[1]
class PackageNegativeControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.model=vp.load_model(ROOT)
    def test_clean_baseline(self):self.assertEqual(vp.audit_model(self.model),[])
    def test_missing_requirement_rejected(self):
        d=copy.deepcopy(self.model);d['trace'].pop()
        self.assertIn('TRACE_SET',{x['code'] for x in vp.audit_model(d)})

class AdditionalNegativeControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.model=vp.load_model(ROOT)
    def check_mutation(self,code,mutate):
        data=copy.deepcopy(self.model);mutate(data)
        self.assertIn(code,{x['code'] for x in vp.audit_model(data)})
    def test_duplicate_requirement_rejected(self):self.check_mutation('TRACE_DUPLICATE',lambda d:d['trace'].append(d['trace'][0]))
    def test_changed_requirement_text_rejected(self):self.check_mutation('SOURCE_PROJECTION',lambda d:d['trace'][0].update(source_normative_text='weakened'))
    def test_changed_requirement_criterion_rejected(self):self.check_mutation('SOURCE_PROJECTION',lambda d:d['trace'][0].update(source_pass_criterion='accept anything'))
    def test_changed_source_blocker_rejected(self):self.check_mutation('SOURCE_PROJECTION',lambda d:d['trace'][0].update(source_blocker_ids='fabricated'))
    def test_missing_requirement_evidence_rejected(self):self.check_mutation('TRACE_EVIDENCE',lambda d:d['trace'][0].update(evidence_path=''))
    def test_orphan_design_rejected(self):self.check_mutation('DESIGN_REF',lambda d:d['trace'][0].update(design_ids='D99'))
    def test_orphan_task_rejected(self):self.check_mutation('TASK_REF',lambda d:d['trace'][0].update(task_ids='LF-T999'))
    def test_orphan_test_rejected(self):self.check_mutation('TEST_REF',lambda d:d['trace'][0].update(acceptance_ids='VT-NONE-999'))
    def test_missing_acceptance_rejected(self):self.check_mutation('CASE_SET',lambda d:d['acceptance'].pop(0))
    def test_changed_acceptance_oracle_rejected(self):self.check_mutation('CASE_ORACLE',lambda d:d['acceptance'][0].update(expected_result='mock passed'))
    def test_missing_environment_rejected(self):self.check_mutation('CASE_ENVIRONMENT',lambda d:d['acceptance'][0].update(required_environment=''))
    def test_fabricated_product_pass_rejected(self):self.check_mutation('PRODUCT_STATUS',lambda d:d['acceptance'][0].update(planned_status='PASS'))
    def test_changed_spike_oracle_rejected(self):
        self.check_mutation('SPIKE_ORACLE',lambda d:next(x for x in d['acceptance'] if x['acceptance_id']=='Q03').update(expected_result='any engine is fine'))
    def test_activated_proposal_rejected(self):
        self.check_mutation('INACTIVE_GATE',lambda d:next(x for x in d['trace'] if x['requirement_id']=='LF-PER-002').update(implementation_state='NOT_STARTED'))
    def test_removed_profile_clause_rejected(self):self.check_mutation('PROFILE_SET',lambda d:d['profiles'].pop())
    def test_weakened_profile_clause_rejected(self):self.check_mutation('PROFILE_SOURCE',lambda d:d['profiles'][0].update(rule_text='ignore uncertainty'))
    def test_dependency_cycle_rejected(self):self.check_mutation('TASK_CYCLE',lambda d:d['tasks'][0].update(depends_on=['LF-T002']))
    def test_unknown_dependency_rejected(self):self.check_mutation('TASK_DEPENDENCY',lambda d:d['tasks'][0].update(depends_on=['LF-T999']))
    def test_false_completion_rejected(self):self.check_mutation('LEDGER_COMPLETION',lambda d:d.update(todo=d['todo'].replace('### [ ] LF-T001','### [x] LF-T001')))
    def test_missing_ledger_task_rejected(self):self.check_mutation('LEDGER_SET',lambda d:d.update(todo=d['todo'].replace('### [ ] LF-T001','### removed LF-T001')))
    def test_extra_component_rejected(self):self.check_mutation('COMPONENT_SET',lambda d:d['components'].append(dict(d['components'][0],component_id='C99')))
    def test_component_without_qualification_rejected(self):self.check_mutation('COMPONENT_CONTRACT',lambda d:d['components'][0].update(cheapest_meaningful_qualification=''))
    def test_invented_numeric_default_rejected(self):self.check_mutation('DEFAULT_APPROVAL',lambda d:d['limits'][0].update(default_value=4096))
    def test_unbounded_limit_rejected(self):self.check_mutation('LIMIT_CONTRACT',lambda d:d['limits'][0].update(finite_required=False))
    def test_forged_lock_claim_rejected(self):
        self.check_mutation('TASK_LIVE_STATUS',lambda d:d['tasks'][0].update(status='COMPLETE'))

if __name__=='__main__':unittest.main()
