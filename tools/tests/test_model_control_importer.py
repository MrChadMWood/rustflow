"""Historical Model V2 recipe preservation; current cohorts have separate controls."""
import hashlib
import importlib.util
import json
from pathlib import Path
import unittest

ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('model_import_tool',ROOT/'tools/import_contracts.py')
tool=importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)
RECIPE=dict(partition_predecessors=True,asset_records_version=2,workflow_expansions=True,
            all_done_min_one_success=True,one_failed=True,one_done=True)
SEED = ROOT / 'schemas/import-inputs/records.schema.json'
# Independent preimages: take dc1b494d:schemas/records.schema.json, remove the
# two cohort definitions and unwrap the standalone expansion payload for V2;
# restore format_version to {"const": 1} for V1. Keep the original JSON order.
RECORD_DIGESTS = (
    'fa6b511b6fd5ea1060a927cd0d7f8e07aa44a3afd4e6fa19c1a281e79c8c7f2c',
    '2c956d6458fd325dc898a886b05adc905b89ea0ffd8ada1434c85c77fe19bab2',
    '17e937e10493d39f3b61f768fccaf22e5337e5ee8c52a384a0808d23a0237aa3',
)
# The six unchanged outputs bound by dc1b494d:contracts/provenance.json.
UNCHANGED_DIGESTS = {
    'schemas/message-payload-contracts.json': '1ef35672d438f7132f05cd5953a74b40912b32e17c5653d3ea971581768a4222',
    'schemas/worker-envelope.schema.json': '9adb91675fadf32041eda8d3d7c433d416d08f7548d72355d1b90f2f1c61b8ad',
    'schemas/value.schema.json': 'fd503759ccc649c2fb513cd5f63ef41926e18d09fc4329184239e1e92dc2302b',
    'schemas/record-domains.json': '3bd11932d206696f73cb7ec17183a3daa225151b2877f955c0fc439be0c088ba',
    'schemas/operational-profile.schema.json': '1ad5e42b875c33302064acee7eefaf632a324b2950f547c24d62eed1cb0ebf95',
    'contracts/identity-vectors.json': '2b6412f8e83f50b77eee59dc59ff182364c8036cf485e583fe74b8b5247df570',
}


class IndependentImporter(unittest.TestCase):
    def setUp(self):
        self.raw=SEED.read_bytes()

    def test_exact_only_version_property_changes_from_frozen_v1_default_recipe(self):
        old=tool.adapted_records(self.raw,**RECIPE)
        self.assertEqual(hashlib.sha256(old).hexdigest(), RECORD_DIGESTS[0])
        current=tool.adapted_records(self.raw,**RECIPE,workflow_expansion_generations=True)
        self.assertEqual(hashlib.sha256(current).hexdigest(), RECORD_DIGESTS[1])
        restored=json.loads(current)
        self.assertEqual(restored['$defs']['KeyedExpansions']['properties']['format_version'],{'type':'integer','enum':[1,2]})
        restored['$defs']['KeyedExpansions']['properties']['format_version']={'const':1}
        self.assertEqual(restored,json.loads(old))

    def test_complete_seven_output_provenance_and_six_unchanged_outputs(self):
        self.assertEqual(len(tool.COPIES),7)
        provenance=json.loads((ROOT/'contracts/provenance.json').read_bytes())
        self.assertEqual(set(provenance), set(tool.COPIES))
        for name in tool.COPIES:
            with self.subTest(output=name):
                data=(ROOT/name).read_bytes()
                self.assertEqual(hashlib.sha256(data).hexdigest(),provenance[name]['sha256'])
                if name!='schemas/records.schema.json':
                    self.assertEqual(hashlib.sha256(data).hexdigest(), UNCHANGED_DIGESTS[name])
        key='docs/formats/declared-expansion-generations-model-v2.md'
        records=provenance['schemas/records.schema.json']
        self.assertEqual(records['workflow_expansion_generations_adaptation_version'],1)
        self.assertIn(key,records['successor_adaptations'])
        self.assertEqual(records['adaptation_inputs'][key],hashlib.sha256((ROOT/key).read_bytes()).hexdigest())

    def test_domains_join_rules_discovery_collection_and_native_portable_version_shape(self):
        domains=json.loads((ROOT/'schemas/record-domains.json').read_bytes())
        self.assertEqual(len(domains['content_domains']),45)
        self.assertEqual(len(domains['event_domains']),10)
        # The recipe plus the additive key-only declaration adaptation.
        old=json.loads(tool.adapted_records(self.raw, **RECIPE, key_only_declarations=True))
        new=json.loads((ROOT/'schemas/records.schema.json').read_bytes())
        rules=new['$defs']['TaskDef']['properties']['control_rule']['enum']
        self.assertEqual(rules,old['$defs']['TaskDef']['properties']['control_rule']['enum'])
        self.assertTrue({'all_success','all_done','all_failed','one_success',
            'all_done_min_one_success','one_failed','one_done'}.issubset(rules))
        self.assertEqual(len(rules),9)  # Also preserve the two portable inactive names.
        for name in ['Binding','KeyedExpansions']:
            a=new['$defs'][name];b=old['$defs'][name]
            if name=='KeyedExpansions':a['properties']['format_version']={'const':1}
            self.assertEqual(a,b)
        # The explicit intermediate recipe still differs from V1 only here.
        # CohortImport separately checks the current full-schema additions.
        new=json.loads(tool.adapted_records(self.raw, **RECIPE, workflow_expansion_generations=True))
        new['$defs']['KeyedExpansions']['properties']['format_version']={'const':1}
        self.assertEqual(new,json.loads(tool.adapted_records(self.raw, **RECIPE)))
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
