"""Historical Model V2 recipe preservation; current cohorts have separate controls."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import unittest

ROOT=Path(__file__).resolve().parents[2]
V1=Path('/tmp/opencode/dx009-dependent-generations-implementation-v1')
V2=Path('/tmp/opencode/dx009-dependent-generations-model-v2')
spec=importlib.util.spec_from_file_location('model_import_tool',ROOT/'tools/import_contracts.py')
tool=importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)
RECIPE=dict(partition_predecessors=True,asset_records_version=2,workflow_expansions=True,
            all_done_min_one_success=True,one_failed=True,one_done=True)


class IndependentImporter(unittest.TestCase):
    def setUp(self):
        self.raw=(ROOT/'docs/baseline/schemas/records.schema.json').read_bytes()

    def test_exact_only_version_property_changes_from_frozen_v1_default_recipe(self):
        old=tool.adapted_records(self.raw,**RECIPE)
        self.assertEqual(old,(V1/'schemas/records.schema.json').read_bytes())
        current=tool.adapted_records(self.raw,**RECIPE,workflow_expansion_generations=True)
        self.assertEqual(current,(V2/'schemas/records.schema.json').read_bytes())
        restored=json.loads(current)
        self.assertEqual(restored['$defs']['KeyedExpansions']['properties']['format_version'],{'type':'integer','enum':[1,2]})
        restored['$defs']['KeyedExpansions']['properties']['format_version']={'const':1}
        self.assertEqual(restored,json.loads(old))

    def test_complete_seven_output_provenance_and_six_unchanged_outputs(self):
        self.assertEqual(len(tool.COPIES),7)
        provenance=json.loads((ROOT/'contracts/provenance.json').read_bytes())
        for name in tool.COPIES:
            with self.subTest(output=name):
                data=(ROOT/name).read_bytes()
                self.assertEqual(hashlib.sha256(data).hexdigest(),provenance[name]['sha256'])
                if name!='schemas/records.schema.json':
                    self.assertEqual(data,(V1/name).read_bytes())
        key='docs/formats/declared-expansion-generations-model-v2.md'
        records=provenance['schemas/records.schema.json']
        self.assertEqual(records['workflow_expansion_generations_adaptation_version'],1)
        self.assertIn(key,records['successor_adaptations'])
        self.assertEqual(records['adaptation_inputs'][key],hashlib.sha256((ROOT/key).read_bytes()).hexdigest())

    def test_domains_join_rules_discovery_collection_and_native_portable_version_shape(self):
        domains=json.loads((ROOT/'schemas/record-domains.json').read_bytes())
        self.assertEqual(len(domains['content_domains']),45)
        self.assertEqual(len(domains['event_domains']),10)
        self.assertEqual(domains,json.loads((V1/'schemas/record-domains.json').read_bytes()))
        old=json.loads((V1/'schemas/records.schema.json').read_bytes())
        new=json.loads((ROOT/'schemas/records.schema.json').read_bytes())
        rules=new['$defs']['TaskDef']['properties']['control_rule']['enum']
        self.assertEqual(rules,old['$defs']['TaskDef']['properties']['control_rule']['enum'])
        self.assertTrue({'all_success','all_done','all_failed','one_success',
            'all_done_min_one_success','one_failed','one_done'}.issubset(rules))
        self.assertEqual(len(rules),9)  # Also preserve the two portable inactive names.
        for name in ['Binding','KeyedExpansions']:
            a=copy.deepcopy(new['$defs'][name]);b=old['$defs'][name]
            if name=='KeyedExpansions':a['properties']['format_version']={'const':1}
            self.assertEqual(a,b)
        # The explicit intermediate recipe still differs from V1 only here.
        # CohortImport separately checks the current full-schema additions.
        new=json.loads((V2/'schemas/records.schema.json').read_bytes())
        new['$defs']['KeyedExpansions']['properties']['format_version']={'const':1}
        self.assertEqual(new,old)
        self.assertIn('discovery',domains['content_domains'])

    def test_old_and_new_recipes_are_recognized_but_unrelated_changes_are_not(self):
        for generations in [False,True]:
            raw=tool.adapted_records(self.raw,**RECIPE,workflow_expansion_generations=generations)
            self.assertTrue(tool.approved_record_target(self.raw,raw))
            broken=json.loads(raw)
            broken['$defs']['KeyedExpansions']['additionalProperties']=True
            self.assertFalse(tool.approved_record_target(self.raw,json.dumps(broken).encode()))
        with self.assertRaisesRegex(ValueError,'require keyed expansion'):
            tool.adapted_records(self.raw,workflow_expansion_generations=True)


if __name__=='__main__':
    unittest.main(verbosity=2)
