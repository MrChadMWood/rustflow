"""Adversarial tests for final package checks, not product qualification."""
import copy,csv,unittest,sqlite3
from pathlib import Path
import validate_package as vp
ROOT=Path(__file__).resolve().parents[1]
class FinalAuditNegativeControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model=vp.load_model(ROOT)
        if 'risks' not in cls.model:
            with (ROOT/'risk_register_FINAL.csv').open() as handle:
                cls.model['risks']=list(csv.DictReader(handle))
    def rejected(self,code,edit):
        m=copy.deepcopy(self.model);edit(m)
        self.assertIn(code,{e['code'] for e in vp.audit_model(m)})
    def test_wrong_existing_case_join(self):self.rejected('TRACE_CASE_JOIN',lambda m:m['trace'][0].update(acceptance_ids='VT-GOV-002'))
    def test_task_without_test(self):self.rejected('TASK_TEST_PATH',lambda m:m['tasks'][0].update(acceptance_ids=[]))
    def test_component_primary_task(self):self.rejected('COMPONENT_PRIMARY_TASK',lambda m:m['components'][0].update(primary_task_id='LF-T999'))
    def test_component_requirement(self):self.rejected('COMPONENT_REQUIREMENT',lambda m:m['components'][0].update(requirement_ids=['LF-NONE-999']))
    def test_profile_empty_path(self):self.rejected('PROFILE_PATH',lambda m:m['profiles'][0].update(task_ids='',design_ids='',acceptance_ids=''))
    def test_requirement_hash(self):self.rejected('REQUIREMENT_SOURCE_HASH',lambda m:m['trace'][0].update(requirement_source_sha256='0'*64))
    def test_test_without_task(self):self.rejected('CASE_TASK_PATH',lambda m:m['acceptance'][0].update(task_ids=''))
    def test_risk_unknown_task(self):self.rejected('RISK_TASK_REF',lambda m:m['risks'][0].update(affected_task_ids='LF-T999'))
    def test_risk_unknown_decision(self):self.rejected('RISK_DECISION_REF',lambda m:m['risks'][0].update(affected_decision_ids='AD-999'))
    def test_reciprocal_task_test(self):
        self.rejected('TASK_TEST_JOIN',lambda m:m['tasks'][0]['acceptance_ids'].append('VT-GOV-002'))
    def test_manifest_required(self):
        # The file helper is pure; requiring a manifest is tested on a temporary copy
        # containing copies of immutable fixture bytes, never on a user workspace.
        import tempfile,shutil
        with tempfile.TemporaryDirectory(prefix='lf-manifest-negative-') as temp:
            root=Path(temp)
            for p in ROOT.iterdir():
                if p.name!='MANIFEST.sha256':
                    if p.is_dir():shutil.copytree(p,root/p.name,ignore=shutil.ignore_patterns('__pycache__'))
                    else:shutil.copy2(p,root/p.name)
            self.assertIn('MANIFEST_MISSING',{e['code'] for e in vp.audit_files(root)})
class PhysicalSchemaBoundary(unittest.TestCase):
    def test_fractional_metadata_counter_rejected(self):
        conn=sqlite3.connect(':memory:')
        try:
            conn.executescript((ROOT/'schemas/sqlite_candidate.sql').read_text())
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute('INSERT INTO schema_info VALUES (1,1,0.5,?,?)',('SQLITE_ROLLBACK','sha256:'+'0'*64))
        finally:conn.close()
if __name__=='__main__':unittest.main()
