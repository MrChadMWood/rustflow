"""Only adopted product-schema deltas may be regenerated from maintained inputs."""
import hashlib
import importlib.util
import json
import re
import shutil
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch
from jsonschema import Draft202012Validator

ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('contract_import_tool',ROOT/'tools/import_contracts.py')
tool=importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)

SEEDS = ROOT / 'schemas/import-inputs'


class ContractImport(unittest.TestCase):
    def setUp(self):self.raw=(SEEDS/'records.schema.json').read_bytes()

    def test_partition_permission_adds_only_its_explicit_optional_value_map(self):
        source=(SEEDS/'message-payload-contracts.json').read_bytes()
        successor=json.loads(tool.adapted_messages(source, task_failure=False))
        self.assertEqual(successor['messages']['EXECUTE_PERMISSION'].pop('optional_field_types'),{'partition_key':'map'})
        self.assertEqual(successor,json.loads(source))

    def test_failure_diagnostic_adds_only_optional_completion_metadata(self):
        source=(SEEDS/'message-payload-contracts.json').read_bytes()
        current=json.loads(tool.adapted_messages(source))
        self.assertEqual(current['messages']['COMPLETION_PROPOSED'].pop('optional_field_types'), {'failure':'map'})
        self.assertEqual(current,json.loads(tool.adapted_messages(source,task_failure=False)))
        self.assertEqual(json.loads((ROOT/'contracts/storage-contracts-v1.json').read_bytes())['required_contracts']['task-completion'],3)

    def test_successor_changes_only_output_unit_nullability_from_the_qualified_genesis_copy(self):
        prior=tool.adapted_records(self.raw,False,False,False,False,False,mapped_inputs=False)
        self.assertEqual(hashlib.sha256(prior).hexdigest(),'6469c33acb36ef1f30ff089bce1382559e4c56076d34ec68626b83e608192118')
        successor=tool.adapted_records(self.raw,True,False,False,False,False,mapped_inputs=False)
        data=json.loads(successor)
        self.assertEqual(data['$defs']['OutputUnit']['properties']['output_name'],{'anyOf':[{'type':'string'},{'type':'null'}]})
        data['$defs']['OutputUnit']['properties']['output_name']={'type':'string'}
        self.assertEqual(json.loads(prior),data)
        self.assertTrue(tool.approved_record_target(self.raw,prior))
        self.assertTrue(tool.approved_record_target(self.raw,successor))

    def test_provider_successor_adds_only_the_explicit_implementation_variant(self):
        prior=json.loads(tool.adapted_records(self.raw,True,False,False,False,False,workflow_reuse=False))
        successor=json.loads(tool.adapted_records(self.raw,assets=False,native_checks=False,publications=False,workflow_reuse=False))
        provider=successor['$defs']['Implementation']['oneOf'].pop(0)
        self.assertEqual(provider['properties']['kind'],{'const':'provider_operation'})
        self.assertIn('resource_ref',provider['required'])
        self.assertFalse(provider['additionalProperties'])
        self.assertEqual(successor,prior)

    def test_asset_successor_adds_only_the_explicit_structural_contract(self):
        prior=json.loads(tool.adapted_records(self.raw,assets=False,native_checks=False,publications=False))
        successor=json.loads(tool.adapted_records(self.raw,native_checks=False,publications=False,asset_authoring=False,partition_relations=False))
        asset_schema=successor['oneOf'].pop()
        self.assertEqual(asset_schema['$id'],'urn:rustflow:asset-records:1')
        self.assertEqual(asset_schema['$defs']['Materialization']['properties']['metadata'],{'$ref':'#/$defs/Value'})
        self.assertEqual(successor,prior)
        self.assertTrue(tool.approved_record_target(self.raw,tool.adapted_records(self.raw,assets=False,native_checks=False,publications=False)))

    def test_pure_reuse_effect_is_an_explicit_additive_contract(self):
        prior=json.loads(tool.adapted_records(self.raw,workflow_reuse=False))
        current=json.loads(tool.adapted_records(self.raw))
        self.assertEqual(current['$defs']['EffectContract']['properties']['kind']['enum'].pop(),'PURE')
        self.assertEqual(current,prior)

    def test_asset_authoring_adds_only_optional_declarations_without_reinterpreting_tasks(self):
        prior=json.loads(tool.adapted_records(self.raw,asset_authoring=False))
        successor=json.loads(tool.adapted_records(self.raw,asset_graph=False))
        definition=next(case for case in successor['oneOf'] if case.get('properties',{}).get('record_type',{}).get('const')=='definition')
        self.assertNotIn('assets',definition['properties']['payload']['required'])
        declaration=definition['properties']['payload']['properties'].pop('assets')
        self.assertEqual(declaration,{'type':'array','items':json.loads((ROOT/'schemas/asset-declaration.schema.json').read_bytes())})
        self.assertEqual(successor,prior)
        self.assertTrue(tool.approved_record_target(self.raw,tool.adapted_records(self.raw,asset_authoring=False)))

    def test_asset_graph_adds_only_optional_shared_declarations_and_keeps_prior_preimages(self):
        prior = json.loads(tool.adapted_records(self.raw, asset_graph=False))
        successor = json.loads(tool.adapted_records(self.raw))
        definition = next(case for case in successor['oneOf'] if case.get('properties', {}).get('record_type', {}).get('const') == 'definition')
        self.assertNotIn('asset_graph', definition['properties']['payload']['required'])
        self.assertEqual(definition['properties']['payload']['properties'].pop('asset_graph'), json.loads((ROOT/'schemas/asset-graph.schema.json').read_bytes()))
        self.assertEqual(successor['$defs'].pop('AssetGraphKey'), json.loads((ROOT/'schemas/asset-declaration.schema.json').read_bytes())['properties']['key'])
        self.assertEqual(successor['$defs'].pop('AssetGraphScope'), json.loads((ROOT/'schemas/asset-declaration.schema.json').read_bytes())['properties']['scope'])
        self.assertEqual(successor, prior)
        self.assertEqual(json.loads((ROOT/'contracts/storage-contracts-v1.json').read_bytes())['required_contracts']['asset-graph'], 3)

    def test_workflow_selection_extends_only_the_explicit_producer_capability_enum(self):
        # Undo only the two later additive shapes, preserving historical formatting.
        current=(ROOT/'schemas/asset-records.schema.json').read_bytes()
        current=re.sub(rb',\n        "axis_definitions": [^\n]+', b'', current)
        current=re.sub(rb'    "AxisDefinition": .*?\n    \]},\n', b'', current, flags=re.S)
        current=re.sub(rb'        "consumed_collections": [^\n]+\n', b'', current)
        current=re.sub(rb'    "CollectionConsumption": .*?(?=    "ExternalDataRef":)', b'', current, flags=re.S)
        # 80c3b67e:qualification/progress/LF-DX008/membership-v1/pre-membership-asset-records.schema.json
        self.assertEqual(hashlib.sha256(current).hexdigest(), '78eb179c349c7261fa449899dec717d986bfe11644b6951f87a917fb19d235f8')
        prior=current.replace(b'{"enum": ["WHOLE_DEFINITION", "TASK_ANCESTOR_CLOSED"]}', b'{"const": "WHOLE_DEFINITION"}')
        self.assertNotEqual(prior,current)
        # 80c3b67e:qualification/progress/LF-T011/observed-impact-development-v2/source-manifest.json
        self.assertEqual(hashlib.sha256(prior).hexdigest(), '847c6dcdc425ac7340ff74cfd73258f07502514254870c47a20cfee088f6ccaf')
        required=json.loads((ROOT/'contracts/storage-contracts-v1.json').read_bytes())['required_contracts']
        self.assertEqual(required['workflow-selection'],1)

    def test_native_check_successor_is_additive_and_keeps_legacy_checks(self):
        prior=json.loads(tool.adapted_records(self.raw,native_checks=False,publications=False))
        successor=json.loads(tool.adapted_records(self.raw,publications=False,native_check_v2=False))
        self.assertEqual(successor['oneOf'].pop()['$id'],'urn:rustflow:native-checks:1')
        self.assertEqual(successor,prior)

    def test_publication_records_are_an_additive_explicit_successor(self):
        prior=json.loads(tool.adapted_records(self.raw,publications=False,native_check_v2=False))
        successor=json.loads(tool.adapted_records(self.raw,publication_policy=False,native_check_v2=False,publication_journal=False))
        self.assertEqual(successor['oneOf'].pop()['$id'],'urn:rustflow:publication-map:1')
        self.assertEqual(successor,prior)
        domains=(SEEDS/'record-domains.json').read_bytes()
        older=json.loads(tool.adapted_domains(domains,False,partition_relations=False))
        current=json.loads(tool.adapted_domains(domains,publication_journal=False,partition_relations=False))
        self.assertEqual(current['content_domains'],older['content_domains']+tool.PUBLICATION_DOMAINS)
        self.assertEqual(current['event_domains'],older['event_domains'])

    def test_publication_policy_declaration_is_a_separate_additive_resource(self):
        prior=json.loads(tool.adapted_records(self.raw,publication_policy=False,native_check_v2=False,publication_journal=False))
        successor=json.loads(tool.adapted_records(self.raw,native_check_v2=False,publication_journal=False))
        self.assertEqual(successor['oneOf'].pop()['$id'],'urn:rustflow:publication-policy:2')
        self.assertEqual(successor,prior)

    def test_publication_journal_does_not_reinterpret_old_candidates_or_acceptance_ids(self):
        prior=json.loads(tool.adapted_records(self.raw,publication_journal=False))
        successor=json.loads(tool.adapted_records(self.raw))
        self.assertEqual(successor['oneOf'].pop()['$id'],'urn:rustflow:publication-journal:1')
        acceptance=next(case for case in successor['oneOf'] if case.get('properties',{}).get('record_type',{}).get('const')=='acceptance')
        self.assertEqual(acceptance['properties']['payload']['properties']['reason']['enum'].pop(),'POLICY_ACTIVATION')
        self.assertEqual(successor,prior)

    def test_integer_sum_check_v2_adds_a_distinct_contract_without_reinterpreting_v1(self):
        prior=json.loads(tool.adapted_records(self.raw,native_check_v2=False))
        successor=json.loads(tool.adapted_records(self.raw))
        added=next(case for case in successor['oneOf'] if case.get('$id')=='urn:rustflow:native-check-contract:2')
        successor['oneOf'].remove(added)
        self.assertEqual(added['properties']['payload']['properties']['kind'],{'const':'NATIVE_CHECK_CONTRACT_V2'})
        self.assertEqual(successor,prior)

    def test_unrelated_schema_change_and_duplicate_keys_cannot_be_overwritten(self):
        successor=tool.adapted_records(self.raw)
        changed=json.loads(successor)
        changed['unapproved_authority']=True
        self.assertFalse(tool.approved_record_target(self.raw,json.dumps(changed).encode()))
        data=json.loads(successor)
        key=next(iter(data))
        duplicate=b'{'+json.dumps({key:data[key]})[1:-1].encode()+b','+successor[1:]
        self.assertFalse(tool.approved_record_target(self.raw,duplicate))

    def test_current_record_schema_is_exactly_reproducible_from_preserved_authority(self):
        current=(ROOT/'schemas/records.schema.json').read_bytes()
        self.assertEqual(current, tool.active_record_schema(self.raw))

    def test_output_schema_contract_is_a_separate_additive_resource(self):
        prior = tool.active_record_schema(self.raw, native_check_v3=False)
        successor = json.loads(tool.active_record_schema(self.raw))
        Draft202012Validator.check_schema(successor)
        added = successor['oneOf'].pop()
        self.assertEqual(added.pop('$defs'), {'Value': json.loads(
            (ROOT / 'schemas/value.schema.json').read_bytes())})
        self.assertEqual(added, json.loads((ROOT / 'schemas/native-check-contract-v3.schema.json').read_bytes()))
        self.assertEqual(successor, json.loads(prior))
        self.assertTrue(tool.approved_record_target(self.raw, prior))

    def test_monthly_window_adaptation_changes_only_window_grain_not_predecessors(self):
        prior = json.loads(tool.adapted_records(self.raw, partition_predecessors=True))
        current = json.loads(tool.adapted_records(self.raw, partition_predecessors=True, monthly_windows=True))
        grain = current['$defs']['RequiredInputWindow']['properties']['window']['properties']['grain']
        self.assertEqual(grain, {'enum': ['HOUR', 'DAY', 'MONTH']})
        grain['enum'].remove('MONTH')
        self.assertEqual(current, prior)
        self.assertEqual(current['$defs']['PartitionPredecessorGroup']['properties']['grain'], {'enum': ['HOUR', 'DAY']})

    def test_blueprint_adaptation_is_only_the_reviewed_optional_shape(self):
        options = dict(partition_predecessors=True, asset_records_version=2,
                       workflow_expansions=True, all_done_min_one_success=True,
                       one_failed=True, one_done=True,
                       workflow_expansion_generations=True, cohort_contracts=True)
        prior = tool.adapted_records(self.raw, **options)
        self.assertEqual(hashlib.sha256(prior).hexdigest(),
                         '17e937e10493d39f3b61f768fccaf22e5337e5ee8c52a384a0808d23a0237aa3')
        current = json.loads(tool.adapted_records(self.raw, blueprint_provenance=True, **options))
        Draft202012Validator.check_schema(current)
        definition = next(case for case in current['oneOf']
                          if case.get('properties', {}).get('record_type', {}).get('const') == 'definition')
        payload = definition['properties']['payload']
        self.assertNotIn('blueprint_provenance', payload['required'])
        self.assertEqual(payload['properties'].pop('blueprint_provenance'),
                         {'$ref': '#/$defs/BlueprintProvenance'})
        definitions = json.loads((ROOT / 'schemas/blueprint-provenance-defs.json').read_bytes())
        self.assertEqual(len(definitions), 10)
        for name, shape in definitions.items():
            self.assertEqual(current['$defs'].pop(name), shape)
        self.assertEqual(current, json.loads(prior))
        self.assertTrue(tool.approved_record_target(self.raw, prior))
        self.assertTrue(tool.approved_record_target(self.raw,
                        tool.adapted_records(self.raw, blueprint_provenance=True, **options)))

    def test_mapped_binding_adds_only_optional_relation_and_preserves_accepted_schema(self):
        prior = tool.adapted_records(self.raw, mapped_inputs=False)
        # 80c3b67e:qualification/progress/LF-T011/time-windows-development-v3/source-manifest.json
        self.assertEqual(hashlib.sha256(prior).hexdigest(),
                         '467f252bc06c0c52c74404a94bb9cbfb97e1080d060417f4fd7ba88086649354')
        current = json.loads(tool.adapted_records(self.raw, required_windows=False))
        output = next(binding for binding in current['$defs']['Binding']['oneOf']
                      if binding.get('properties', {}).get('kind', {}).get('const') == 'output')
        self.assertNotIn('mapping_relation_id', output['required'])
        self.assertEqual(output['properties'].pop('mapping_relation_id'), {'type': 'string'})
        self.assertEqual(current, json.loads(prior))
        self.assertTrue(tool.approved_record_target(self.raw, prior))
        changed = json.loads(prior)
        changed['$defs']['Binding']['unapproved_authority'] = True
        self.assertFalse(tool.approved_record_target(self.raw, json.dumps(changed).encode()))

    def test_required_window_groups_are_optional_and_preserve_accepted_mapped_schema(self):
        prior = tool.adapted_records(self.raw, required_windows=False)
        # 80c3b67e:qualification/progress/LF-T011/mapped-inputs-development-v2/source-manifest.json
        self.assertEqual(hashlib.sha256(prior).hexdigest(), 'db7bc011a60767878cd1127beb6f0fba328daca327e4d7af72f4640031739bab')
        current = json.loads(tool.adapted_records(self.raw))
        task = current['$defs']['TaskDef']
        self.assertNotIn('input_windows', task['required'])
        self.assertEqual(task['properties'].pop('input_windows'), {
            'type':'object','additionalProperties':{'$ref':'#/$defs/RequiredInputWindow'}})
        group = current['$defs'].pop('RequiredInputWindow')
        self.assertFalse(group['additionalProperties'])
        self.assertEqual(group['properties']['input_names']['minItems'], 1)
        self.assertEqual(current, json.loads(prior))
        self.assertTrue(tool.approved_record_target(self.raw, prior))

    def test_predecessor_preview_is_explicit_optional_and_exactly_additive(self):
        prior = tool.adapted_records(self.raw)
        preview = tool.adapted_records(self.raw, partition_predecessors=True)
        current = json.loads(preview)
        definition = next(case for case in current['oneOf']
                          if case.get('properties', {}).get('record_type', {}).get('const') == 'definition')
        payload = definition['properties']['payload']
        self.assertNotIn('partition_predecessors', payload['required'])
        self.assertEqual(payload['properties'].pop('partition_predecessors'), {
            'type':'object','additionalProperties':{'$ref':'#/$defs/PartitionPredecessorGroup'}})
        group = current['$defs'].pop('PartitionPredecessorGroup')
        self.assertFalse(group['additionalProperties'])
        self.assertEqual(set(group['required']), set(group['properties']))
        self.assertEqual(len(group['required']), 9)
        self.assertEqual(group['properties']['state_tasks'], {
            'type':'array','minItems':1,'items':{'type':'string'}})
        self.assertEqual(group['properties']['grain'], {'enum':['HOUR','DAY']})
        self.assertEqual(current, json.loads(prior))
        # 80c3b67e:qualification/progress/LF-T011/future-calendars-development-v2/source-manifest.json
        self.assertEqual(hashlib.sha256(prior).hexdigest(), '92be7f9c8a39ec7e7ac9c123e6c8fa597477a8419538880149bb93ff25f32aef')
        self.assertEqual(preview, tool.adapted_records(self.raw, partition_predecessors=True))
        self.assertEqual(json.loads((ROOT/'contracts/storage-contracts-v1.json').read_bytes())['required_contracts']['partition-predecessors'], 1)

    def test_predecessor_preview_shape_is_closed_but_not_native_semantic_proof(self):
        preview = json.loads(tool.adapted_records(self.raw, partition_predecessors=True))
        definition = next(case for case in preview['oneOf']
                          if case.get('properties', {}).get('record_type', {}).get('const') == 'definition')
        shape = dict(definition['properties']['payload']['properties']['partition_predecessors'],
                     **{'$defs':preview['$defs']})
        validator = Draft202012Validator(shape)
        group = dict(axis_binding_id='partition_time_axis:sha256:'+'1'*64,
                     mapping_relation_id='partition_mapping:sha256:'+'2'*64,
                     grain='DAY', start_local_seconds='0', end_local_seconds='86400',
                     lag_grains='1', state_tasks=['seed'], state_output_name='result',
                     predecessor_input_name='previous')
        validator.validate({'balance':group})
        for field in group:
            missing = dict(group)
            del missing[field]
            self.assertTrue(list(validator.iter_errors({'balance':group, 'zz_late':missing})))
        for invalid in (None, [], 7, {'balance':None}, {'balance':dict(group, extra=None)},
                        {'balance':dict(group, state_tasks=[])},
                        {'balance':dict(group, state_tasks=['seed', None])},
                        {'balance':dict(group, grain='WEEK')},
                        {'balance':dict(group, lag_grains=1)}):
            self.assertTrue(list(validator.iter_errors(invalid)), invalid)
        # These are shared portable/native semantic checks, not schema shape.
        # Do not claim this preview establishes nonempty groups, canonical decimal
        # strings, path ordering/association, registered roots or seed coverage.
        validator.validate({})
        validator.validate({'balance':dict(group, lag_grains='00', state_tasks=['missing','missing'])})

    def test_predecessor_preview_recognition_keeps_exact_historical_and_refusal_boundaries(self):
        for raw in (tool.adapted_records(self.raw),
                    tool.adapted_records(self.raw, required_windows=False),
                    tool.adapted_records(self.raw, mapped_inputs=False),
                    tool.adapted_records(self.raw, partition_predecessors=True)):
            self.assertTrue(tool.approved_record_target(self.raw, raw))
        preview = tool.adapted_records(self.raw, partition_predecessors=True)
        changed = json.loads(preview)
        changed['$defs']['PartitionPredecessorGroup']['additionalProperties'] = True
        self.assertFalse(tool.approved_record_target(self.raw, json.dumps(changed).encode()))
        changed = json.loads(preview)
        changed['unapproved_authority'] = True
        self.assertFalse(tool.approved_record_target(self.raw, json.dumps(changed).encode()))
        duplicate = b'{"$defs":{},' + preview[1:]
        self.assertFalse(tool.approved_record_target(self.raw, duplicate))

    def test_partition_relation_is_additive_without_changing_prior_record_preimages(self):
        prior=json.loads(tool.adapted_records(self.raw,partition_relations=False))
        current=json.loads(tool.adapted_records(self.raw,partition_time=False))
        addition=next(case for case in current['oneOf'] if case.get('$id')=='urn:rustflow:partition-relations-v1')
        current['oneOf'].remove(addition)
        self.assertEqual(current,prior)
        self.assertEqual(addition['properties']['record_type'],{'const':'partition_mapping'})
        self.assertFalse(addition['properties']['payload']['additionalProperties'])
        domains=(SEEDS/'record-domains.json').read_bytes()
        old_domains=json.loads(tool.adapted_domains(domains,partition_relations=False))
        new_domains=json.loads(tool.adapted_domains(domains,partition_time=False))
        self.assertEqual(new_domains['content_domains'],old_domains['content_domains']+['partition_mapping'])
        self.assertEqual(new_domains['event_domains'],old_domains['event_domains'])
        self.assertEqual((old_domains['version'],new_domains['version']),(4,5))
        self.assertTrue(tool.approved_record_target(self.raw,tool.adapted_records(self.raw,partition_relations=False)))

    def test_partition_time_binding_adds_one_domain_without_reinterpreting_spaces(self):
        prior=json.loads(tool.adapted_records(self.raw,partition_time=False))
        current=json.loads(tool.adapted_records(self.raw,partition_membership=False))
        addition=next(case for case in current['oneOf'] if case.get('$id')=='urn:rustflow:partition-time:1')
        current['oneOf'].remove(addition)
        self.assertEqual(current,prior)
        self.assertEqual(addition['properties']['record_type'],{'const':'partition_time_axis'})
        self.assertFalse(addition['properties']['payload']['additionalProperties'])
        raw=(SEEDS/'record-domains.json').read_bytes()
        old=json.loads(tool.adapted_domains(raw,partition_time=False))
        new=json.loads(tool.adapted_domains(raw,partition_membership=False))
        self.assertEqual(new['content_domains'],old['content_domains']+['partition_time_axis'])
        self.assertEqual(new['event_domains'],old['event_domains'])
        self.assertEqual((old['version'],new['version']),(5,6))

    def test_typed_membership_is_additive_and_legacy_label_spaces_remain_exact(self):
        prior=json.loads(tool.adapted_records(self.raw,partition_membership=False))
        current=json.loads(tool.adapted_records(self.raw))
        addition=next(case for case in current['oneOf'] if case.get('$id')=='urn:rustflow:partition-membership:1')
        current['oneOf'].remove(addition)
        assets=next(case for case in current['oneOf'] if case.get('$id')=='urn:rustflow:asset-records:1')
        definitions=assets['$defs']
        field=definitions['PartitionSpace']['properties'].pop('axis_definitions')
        axis_definition=definitions.pop('AxisDefinition')
        self.assertEqual(field['minProperties'],1)
        self.assertEqual(definitions['PartitionSpace']['required'],['axes','members'])
        self.assertEqual(len(axis_definition['oneOf']),2)
        self.assertEqual(current,prior)
        raw=(SEEDS/'record-domains.json').read_bytes()
        old=json.loads(tool.adapted_domains(raw,partition_membership=False))
        new=json.loads(tool.adapted_domains(raw))
        self.assertEqual(new['content_domains'],old['content_domains']+['partition_membership'])
        self.assertEqual(new['event_domains'],old['event_domains'])
        self.assertEqual((old['version'],new['version']),(6,7))


class ImportInstallation(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        for directory in ('schemas', 'contracts', 'profiles/candidates'):
            shutil.copytree(ROOT / directory, self.root / directory)
        for decision in ('docs/decisions/RF-SDK-FIRST-002/TASK_FAILURE_DIAGNOSTICS.md',
                         'docs/decisions/RF-SDK-FIRST-002/NATIVE_CHECKS.md',
                         'docs/decisions/RF-SDK-FIRST-002/ASSET_GRAPH.md',
                         'docs/decisions/RF-SDK-FIRST-002/ASSET_VIEWS.md',
                          'docs/decisions/RF-SDK-FIRST-002/ASSET_REGISTERED_TARGETS.md',
                          'docs/decisions/RF-SDK-FIRST-002/MAPPED_DATA_INPUTS.md',
                          'docs/decisions/RF-SDK-FIRST-002/REQUIRED_WINDOW_INPUTS.md',
                           'docs/decisions/RF-SDK-FIRST-002/PREDECESSOR_INPUTS.md',
                           'docs/formats/declared-expansion-generations-model-v2.md',
                            'docs/formats/expansion-cohort-contract-model-v3.md',
                            'docs/formats/blueprints.md',
                            'docs/formats/monthly-calendar-windows.md',
                            'docs/decisions/RF-SDK-FIRST-002/BLUEPRINT_SCHEMA_LINEAGE.md'):
            (self.root / decision).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / decision, self.root / decision)
        patched = patch.object(tool, 'ROOT', self.root)
        patched.start()
        self.addCleanup(patched.stop)

    def snapshot(self):
        paths = [*tool.COPIES, 'contracts/provenance.json', 'profiles/candidates/native-read.json']
        return {path: (self.root / path).read_bytes() for path in paths}

    def change_component(self):
        path = self.root / 'schemas/publication-journal.schema.json'
        data = json.loads(path.read_bytes())
        data['description'] = 'Approved component successor in disposable fixture'
        path.write_text(json.dumps(data) + '\n')

    def test_exact_installation_and_cold_bootstrap_without_archive(self):
        self.assertFalse((self.root / 'docs/baseline').exists())
        before = self.snapshot()
        with patch.object(tool.os, 'replace', side_effect=AssertionError('unexpected write')):
            tool.main()
        self.assertEqual(before, self.snapshot())
        for destination, source in tool.COPIES.items():
            if destination != source:
                (self.root / destination).unlink()
        (self.root / 'contracts/provenance.json').unlink()
        (self.root / 'profiles/candidates/native-read.json').unlink()
        tool.main()
        self.assertEqual(before, self.snapshot())
        self.assertFalse((self.root / 'contracts/import-pending.json').exists())

    def test_prior_generated_output_survives_component_change_and_repeat_is_noop(self):
        before = self.snapshot()
        self.change_component()
        tool.main()
        after = self.snapshot()
        self.assertNotEqual(before['schemas/records.schema.json'], after['schemas/records.schema.json'])
        self.assertNotEqual(before['contracts/provenance.json'], after['contracts/provenance.json'])
        tool.main()
        self.assertEqual(after, self.snapshot())

    def test_changed_blueprint_input_authenticates_prior_outputs_not_current_inputs(self):
        before = self.snapshot()
        path = self.root / 'schemas/blueprint-provenance-defs.json'
        component = json.loads(path.read_bytes())
        component['BlueprintProvenance']['description'] = 'Disposable successor input'
        path.write_text(json.dumps(component) + '\n')
        tool.main()
        after = self.snapshot()
        self.assertNotEqual(before['schemas/records.schema.json'], after['schemas/records.schema.json'])
        provenance = json.loads(after['contracts/provenance.json'])
        self.assertEqual(provenance['schemas/records.schema.json']['adaptation_inputs']
                         ['schemas/blueprint-provenance-defs.json'],
                         hashlib.sha256(path.read_bytes()).hexdigest())
        tool.main()
        self.assertEqual(after, self.snapshot())

    def test_single_unknown_output_edit_refuses_complete_set_without_marker(self):
        path = self.root / 'schemas/record-domains.json'
        path.write_bytes(path.read_bytes() + b'\n')
        self.change_component()
        before = self.snapshot()
        with self.assertRaisesRegex(SystemExit, 'Import provenance mismatch: schemas/record-domains.json'):
            tool.main()
        self.assertEqual(before, self.snapshot())
        self.assertFalse((self.root / 'contracts/import-pending.json').exists())

    def test_changed_amendment_input_preserves_prior_output_authentication(self):
        before = self.snapshot()
        path = self.root / 'docs/decisions/RF-SDK-FIRST-002/BLUEPRINT_SCHEMA_LINEAGE.md'
        path.write_bytes(path.read_bytes() + b'\n')
        tool.main()
        after = self.snapshot()
        self.assertEqual(before['schemas/records.schema.json'], after['schemas/records.schema.json'])
        self.assertNotEqual(before['contracts/provenance.json'], after['contracts/provenance.json'])
        tool.main()
        self.assertEqual(after, self.snapshot())

    def test_late_unknown_target_refuses_without_installing_any_output(self):
        # The earlier records target is a recognized predecessor that would change.
        destination = 'schemas/records.schema.json'
        shutil.copy2(self.root / tool.COPIES[destination], self.root / destination)
        (self.root / 'contracts/provenance.json').unlink()
        (self.root / 'schemas/record-domains.json').write_text('{"unknown": true}\n')
        before = {path: (self.root / path).read_bytes() for path in tool.COPIES}
        with self.assertRaisesRegex(SystemExit, 'Refusing to overwrite an adapted contract: schemas/record-domains.json'):
            tool.main()
        self.assertEqual(before, {path: (self.root / path).read_bytes() for path in tool.COPIES})
        self.assertFalse((self.root / 'contracts/provenance.json').exists())

    def test_interrupted_install_does_not_accept_a_recognized_but_unrecorded_target(self):
        self.change_component()
        raw = (self.root / tool.COPIES['schemas/records.schema.json']).read_bytes()
        (self.root / 'schemas/records.schema.json').write_bytes(tool.adapted_records(raw))
        before = self.snapshot()
        with self.assertRaisesRegex(SystemExit, 'provenance'):
            tool.main()
        self.assertEqual(before, self.snapshot())

    def test_sealed_input_change_refuses_without_mutation(self):
        for relative in ('schemas/value.schema.json', tool.COPIES['schemas/records.schema.json'],
                         tool.PROFILE_SEED):
            with self.subTest(input=relative):
                path = self.root / relative
                original = path.read_bytes()
                path.write_bytes(original + b'\n')
                before = self.snapshot()
                with self.assertRaisesRegex(SystemExit, 'Sealed import input mismatch: ' + relative):
                    tool.main()
                self.assertEqual(before, self.snapshot())
                self.assertFalse((self.root / 'contracts/import-pending.json').exists())
                path.write_bytes(original)

    def test_missing_sealed_seed_refuses_without_mutation(self):
        relative = tool.COPIES['schemas/records.schema.json']
        (self.root / relative).unlink()
        before = self.snapshot()
        with self.assertRaisesRegex(SystemExit, 'Cannot read maintained import input: ' + relative):
            tool.main()
        self.assertEqual(before, self.snapshot())
        self.assertFalse((self.root / 'contracts/import-pending.json').exists())

    def test_actual_install_interruption_is_detected_with_and_without_prior_provenance(self):
        for bootstrap in (False, True):
            with self.subTest(bootstrap=bootstrap):
                saved = self.snapshot()
                if bootstrap:
                    (self.root / 'contracts/provenance.json').unlink()
                    shutil.copy2(self.root / tool.COPIES['schemas/records.schema.json'],
                                 self.root / 'schemas/records.schema.json')
                self.change_component()
                replace = tool.os.replace

                def interrupt(source, destination):
                    replace(source, destination)
                    raise OSError('simulated installation interruption')

                with patch.object(tool.os, 'replace', side_effect=interrupt):
                    with self.assertRaises(OSError):
                        tool.main()
                interrupted = {path: (self.root / path).read_bytes()
                               for path in tool.COPIES}
                with self.assertRaisesRegex(SystemExit, 'Interrupted import'):
                    tool.main()
                self.assertEqual(interrupted, {path: (self.root / path).read_bytes()
                                               for path in tool.COPIES})
                # Explicit fixture recovery: restore the matched set, clear marker.
                for path, data in saved.items():
                    (self.root / path).write_bytes(data)
                (self.root / 'contracts/import-pending.json').unlink()
                tool.main()
                installed = self.snapshot()
                tool.main()
                self.assertEqual(installed, self.snapshot())
                self.assertFalse((self.root / 'contracts/import-pending.json').exists())

    def test_duplicate_component_or_recorded_output_refuses_before_install(self):
        for path in ('schemas/publication-journal.schema.json', 'schemas/records.schema.json'):
            with self.subTest(path=path):
                original = (self.root / path).read_bytes()
                (self.root / path).write_bytes(b'{"duplicate":1,"duplicate":2,' + original[1:])
                provenance_path = self.root / 'contracts/provenance.json'
                provenance = provenance_path.read_bytes()
                if path == 'schemas/records.schema.json':
                    data = json.loads(provenance)
                    data[path]['sha256'] = hashlib.sha256((self.root / path).read_bytes()).hexdigest()
                    provenance_path.write_text(json.dumps(data))
                before = self.snapshot()
                with self.assertRaisesRegex(ValueError, 'Duplicate schema key'):
                    tool.main()
                self.assertEqual(before, self.snapshot())
                self.assertFalse((self.root / 'contracts/import-pending.json').exists())
                (self.root / path).write_bytes(original)
                provenance_path.write_bytes(provenance)
