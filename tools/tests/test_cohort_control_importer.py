"""Exact three-recipe preservation and portable schema-only witnesses."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import unittest
from jsonschema import Draft202012Validator
from test_model_control_importer import RECIPE, RECORD_DIGESTS, SEED, UNCHANGED_DIGESTS

ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('cohort_import',ROOT/'tools/import_contracts.py')
tool=importlib.util.module_from_spec(spec);spec.loader.exec_module(tool)
V2 = {'workflow_expansion_generations': True}
COHORT = {**V2, 'cohort_contracts': True}


class CohortImport(unittest.TestCase):
    def setUp(self):self.raw=SEED.read_bytes()

    def test_old_intermediate_current_exact_recipes_recognize_only_exact_targets(self):
        for opts,digest in zip(({}, V2, COHORT), RECORD_DIGESTS, strict=True):
            raw=tool.adapted_records(self.raw,**RECIPE,**opts)
            self.assertEqual(hashlib.sha256(raw).hexdigest(), digest)
            self.assertTrue(tool.approved_record_target(self.raw,raw))
            bad=json.loads(raw);bad['unapproved_native_authority']=True
            self.assertFalse(tool.approved_record_target(self.raw,json.dumps(bad).encode()))
        with self.assertRaisesRegex(ValueError,'require explicit generation'):
            tool.adapted_records(self.raw,**RECIPE,cohort_contracts=True)

    def test_whole_schema_delta_is_exact_two_workspace_defs_and_two_alternatives(self):
        current=json.loads(tool.adapted_records(self.raw, **RECIPE, **COHORT))
        parent=json.loads(tool.adapted_records(self.raw, **RECIPE, **V2))
        for name in ['WorkflowExpansionPayloadV1','WorkflowExpansionPayloadV2']:
            added=current['$defs'].pop(name);self.assertFalse(added['additionalProperties'])
            self.assertEqual(set(added['required']),set(added['properties']))
        expansion=next(x for x in current['oneOf'] if x['properties']['record_type']['const']=='expansion')
        alternatives=expansion['properties']['payload']['oneOf']
        self.assertEqual(alternatives[1:],[{'$ref':'#/$defs/WorkflowExpansionPayloadV1'},{'$ref':'#/$defs/WorkflowExpansionPayloadV2'}])
        expansion['properties']['payload']=alternatives[0]
        self.assertEqual(current,parent)

    def test_seven_outputs_provenance_and_both_required_documents_are_matched(self):
        self.assertEqual(len(tool.COPIES),7)
        provenance=json.loads((ROOT/'contracts/provenance.json').read_bytes())
        for name in tool.COPIES:
            self.assertEqual(hashlib.sha256((ROOT/name).read_bytes()).hexdigest(),provenance[name]['sha256'])
            if name!='schemas/records.schema.json':self.assertEqual(provenance[name]['sha256'], UNCHANGED_DIGESTS[name])
        for name in ['docs/formats/declared-expansion-generations-model-v2.md','docs/formats/expansion-cohort-contract-model-v3.md']:
            self.assertEqual(provenance['schemas/records.schema.json']['adaptation_inputs'][name],hashlib.sha256((ROOT/name).read_bytes()).hexdigest())
        domains=json.loads((ROOT/'schemas/record-domains.json').read_bytes())
        self.assertEqual(len(domains['content_domains']),45);self.assertIn('discovery',domains['content_domains'])
        # The recipe plus the additive key-only declaration adaptation.
        old=json.loads(tool.adapted_records(self.raw, **RECIPE, **V2, key_only_declarations=True))
        new=json.loads((ROOT/'schemas/records.schema.json').read_bytes())
        for key in ['Binding','KeyedExpansions','TaskDef']:
            self.assertEqual(new['$defs'][key],old['$defs'][key])
        self.assertTrue({'all_success','all_failed','all_done','one_success','one_done','one_failed','all_done_min_one_success'}.issubset(new['$defs']['TaskDef']['properties']['control_rule']['enum']))

    def test_model_produced_workspace_records_and_standalone_lf1_are_separate_shapes(self):
        current=json.loads((ROOT/'schemas/records.schema.json').read_bytes())
        before={name:hashlib.sha256((ROOT/'portable-fixtures'/name).read_bytes()).hexdigest() for name in ['workspace-v1.json','workspace-v2.json']}
        validator=Draft202012Validator(current)
        for name in before:
            value=json.loads((ROOT/'portable-fixtures'/name).read_bytes());validator.validate(value)
            bad=copy.deepcopy(value);bad['payload']['extra_native_permission']=True
            self.assertTrue(list(validator.iter_errors(bad)))
            self.assertEqual(hashlib.sha256((ROOT/'portable-fixtures'/name).read_bytes()).hexdigest(),before[name])
        standalone=dict(schema_version=1,record_type='expansion',record_id='expansion:sha256:'+'1'*64,
            payload=dict(task_path='task',kind='KEYED',construction_id='command:r128:'+'2'*32,observation_ids=[],cardinality='0',
                         rows_blob='sha256:'+'3'*64,order_digest='sha256:'+'4'*64,key_set_digest='sha256:'+'5'*64,validated=True))
        validator.validate(standalone)
        parent=json.loads(tool.adapted_records(self.raw, **RECIPE, **V2))
        original=next(x for x in parent['oneOf'] if x['properties']['record_type']['const']=='expansion')['properties']['payload']
        new=next(x for x in current['oneOf'] if x['properties']['record_type']['const']=='expansion')['properties']['payload']['oneOf'][0]
        self.assertEqual(new,original)
        Draft202012Validator(parent).validate(standalone)


if __name__=='__main__':unittest.main(verbosity=2)
