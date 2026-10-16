"""Synthetic document-corruption tests; these are E0, not product qualification."""
from __future__ import annotations
import csv,json,shutil,tempfile,unittest
from pathlib import Path
from validate_package import inspect_package

SOURCE=Path(__file__).resolve().parent.parent

class PackageRegressionTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.root=Path(self.tmp.name)/'package'
        shutil.copytree(SOURCE,self.root,ignore=shutil.ignore_patterns('__pycache__'))
    def tearDown(self): self.tmp.cleanup()
    def result(self): return inspect_package(self.root)
    def check(self,name): return next(c for c in self.result()['checks'] if c['check']==name)
    def mutate_json(self,name,fn):
        f=self.root/'validation'/name; data=json.loads(f.read_text());fn(data);f.write_text(json.dumps(data))
    def mutate_rows(self,fn):
        f=self.root/'requirements_FINAL.csv'
        with f.open(newline='') as stream: reader=csv.DictReader(stream); fields=reader.fieldnames;data=list(reader)
        fn(data)
        with f.open('w',newline='') as stream: w=csv.DictWriter(stream,fieldnames=fields);w.writeheader();w.writerows(data)
    def test_baseline_structural_package(self): self.assertEqual(self.result()['error_count'],0)
    def test_active_only_cases_are_correct(self): self.assertEqual(self.check('verification_case_reconciliation')['status'],'PASS')
    def test_no_implicit_product_qualification(self): self.assertFalse(self.result()['product_qualification'])
    def test_missing_deliverable(self):
        (self.root/'TRS_HANDOFF_FINAL.md').unlink(); self.assertGreater(self.result()['error_count'],0)
    def test_duplicate_requirement(self):
        self.mutate_rows(lambda r:r.append(dict(r[0]))); self.assertEqual(self.check('registry_identity_fields_status_and_counts')['status'],'FAIL')
    def test_wrong_status(self):
        self.mutate_rows(lambda r:r[0].update(verification_status='PASS'));self.assertEqual(self.check('registry_identity_fields_status_and_counts')['status'],'FAIL')
    def test_missing_owner(self):
        self.mutate_rows(lambda r:r[0].update(owner_role=''));self.assertEqual(self.check('registry_identity_fields_status_and_counts')['status'],'FAIL')
    def test_prose_only_change(self):
        f=self.root/'TRS_FINAL.md'; f.write_text(f.read_text().replace('**Obligation:** The system SHALL publish','**Obligation:** The system SHALL omit',1));self.assertEqual(self.check('exact_prose_registry_reconciliation')['status'],'FAIL')
    def test_case_criterion_changed(self):
        f=self.root/'verification-cases_FINAL.csv';f.write_text(f.read_text().replace('Inspect the release profile:','Accept without review:',1));self.assertEqual(self.check('verification_case_reconciliation')['status'],'FAIL')
    def test_blocker_reverse_join_missing(self):
        self.mutate_json('blockers.json',lambda b:b[1]['requirements'].remove('LF-VER-010'));self.assertEqual(self.check('goal_need_source_profile_blocker_and_audit_joins')['status'],'FAIL')
    def test_orphan_source(self):
        self.mutate_rows(lambda r:r[0].update(source_references='S99'));self.assertEqual(self.check('goal_need_source_profile_blocker_and_audit_joins')['status'],'FAIL')
    def test_profile_text_digest(self):
        self.mutate_json('profile-traceability.json',lambda p:p[0]['rules'][0].update(text_sha256='0'*64));self.assertEqual(self.check('profile_clause_text_and_traceability')['status'],'FAIL')
    def test_profile_retired_mapping(self):
        self.mutate_json('profile-traceability.json',lambda p:p[0]['rules'][0].update(active_requirement_ids=['LF-PUB-005']));self.assertEqual(self.check('profile_clause_text_and_traceability')['status'],'FAIL')
    def test_source_date_mismatch(self):
        self.mutate_json('source-register_FINAL.json',lambda s:s[0].update(check_date='2020-01-01'));self.assertEqual(self.check('source_freshness_records_and_local_digests')['status'],'FAIL')
    def test_input_digest_changed(self):
        f=self.root/'inputs/01_TRS_Author_System_Prompt.md';f.write_text(f.read_text()+'\nchanged\n');self.assertEqual(self.check('source_freshness_records_and_local_digests')['status'],'FAIL')
    def test_diff_change_detected(self):
        self.mutate_json('requirement-diff.json',lambda d:d[0].update(fields={}));self.assertEqual(self.check('candidate_history_crc_manifest_and_exact_diff')['status'],'FAIL')
    def test_broken_relative_link(self):
        f=self.root/'README.md';f.write_text(f.read_text()+'\n[missing](no-such-file.md)\n');self.assertEqual(self.check('relative_markdown_links_and_anchors')['status'],'FAIL')
    def test_broken_anchor(self):
        f=self.root/'README.md';f.write_text(f.read_text()+'\n[missing](TRS_FINAL.md#no-such-anchor)\n');self.assertEqual(self.check('relative_markdown_links_and_anchors')['status'],'FAIL')
    def test_unexpected_product_evidence(self):
        f=self.root/'qualification/VT-GOV-001.json';f.parent.mkdir();f.write_text('{}');self.assertEqual(self.check('registry_identity_fields_status_and_counts')['status'],'FAIL')
    def test_svg_active_content(self):
        f=self.root/'diagrams/01-complete-system.svg';f.write_text(f.read_text().replace('</svg>','<script>invalid</script></svg>'));self.assertEqual(self.check('diagram_artifacts')['status'],'FAIL')

if __name__=='__main__': unittest.main()
