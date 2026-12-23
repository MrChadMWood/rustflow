#!/usr/bin/env python3
"""Maintain legacy implementation schema provenance, not current scope or release acceptance.

This tool regenerates the existing candidate's schema artifacts and provenance.
It does not generate or write the current work-items/acceptance catalogs. Its
sealed seeds and historical adaptation documents do not define the r3.2 target.
"""
import hashlib
import json
import os
import struct
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
IMPORT_INPUTS = 'schemas/import-inputs/'
PROFILE_SEED = IMPORT_INPUTS + 'operational-profile.fixture.json'
VALUE_SCHEMA = 'schemas/value.schema.json'
COPIES = {
    'schemas/message-payload-contracts.json': IMPORT_INPUTS + 'message-payload-contracts.json',
    'schemas/worker-envelope.schema.json': 'schemas/worker-envelope.schema.json',
    'schemas/records.schema.json': IMPORT_INPUTS + 'records.schema.json',
    VALUE_SCHEMA: VALUE_SCHEMA,
    'schemas/record-domains.json': IMPORT_INPUTS + 'record-domains.json',
    'schemas/operational-profile.schema.json': 'schemas/operational-profile.schema.json',
    'contracts/identity-vectors.json': 'contracts/identity-vectors.json',
}
# Exact input members of the original LF-1 seal (85f2cb3b…).
# History labels are provenance, never paths to open in the current importer.
SOURCE_SEAL = {
    'schemas/message-payload-contracts.json': ('schemas/message-payload-contracts.json', '333460260d0afc97ff0e771d7f3a2cb846e9e4e669d2621efa23567443de09aa'),
    'schemas/worker-envelope.schema.json': ('schemas/worker-envelope.schema.json', '9adb91675fadf32041eda8d3d7c433d416d08f7548d72355d1b90f2f1c61b8ad'),
    'schemas/records.schema.json': ('schemas/records.schema.json', 'cad1e266657738a2b79cbc61032420bf304205275fc81c84c1c190d3aca88022'),
    VALUE_SCHEMA: (VALUE_SCHEMA, 'fd503759ccc649c2fb513cd5f63ef41926e18d09fc4329184239e1e92dc2302b'),
    'schemas/record-domains.json': ('schemas/record-domains.json', '3e4d43d825e5896333666d5946e03782800b9c07ed3015b4745e4c65f6b1ff02'),
    'schemas/operational-profile.schema.json': ('schemas/operational-profile.schema.json', '1ad5e42b875c33302064acee7eefaf632a324b2950f547c24d62eed1cb0ebf95'),
    'contracts/identity-vectors.json': ('examples/identity-vectors.json', '2b6412f8e83f50b77eee59dc59ff182364c8036cf485e583fe74b8b5247df570'),
    PROFILE_SEED: ('examples/operational-profile.fixture.json', 'af5f87ee034b32a8f189c58d82492a8daa260503b0451a644e1af22cc765f0b6'),
}


def historical_source(key):
    return 'docs/baseline/' + SOURCE_SEAL[key][0]


def read_sealed_input(key):
    path = COPIES.get(key, key)
    try:
        raw = (ROOT / path).read_bytes()
    except OSError as exc:
        raise SystemExit('Cannot read maintained import input: ' + path) from exc
    if hashlib.sha256(raw).hexdigest() != SOURCE_SEAL[key][1]:
        raise SystemExit('Sealed import input mismatch: ' + path)
    return raw

ASSET_DOMAINS = ['asset_key', 'asset_definition', 'producer_binding', 'asset_binding',
                 'materialization', 'external_data_ref', 'virtual_definition', 'partition_space']
PUBLICATION_DOMAINS = ['asset_coordinate', 'publication_node', 'publication_root']
PUBLICATION_JOURNAL_DOMAINS = ['publication_validation']
PARTITION_RELATION_DOMAINS = ['partition_mapping']
PARTITION_TIME_DOMAINS = ['partition_time_axis']
PARTITION_MEMBERSHIP_DOMAINS = ['partition_membership']


def adapted_domains(raw, publications=True, publication_journal=True, partition_relations=True, partition_time=True, partition_membership=True, workflow_expansions=False):
    catalog = json.loads(raw, object_pairs_hook=unique_pairs)
    if workflow_expansions:
        catalog['content_domains'].insert(catalog['content_domains'].index('expansion') + 1, 'discovery')
    catalog['version'] = (4 if publication_journal else 3) if publications else 2
    catalog['content_domains'].extend(ASSET_DOMAINS)
    if publications:
        catalog['content_domains'].extend(PUBLICATION_DOMAINS)
        if publication_journal:
            catalog['content_domains'].extend(PUBLICATION_JOURNAL_DOMAINS)
    if partition_relations:
        catalog['version'] = 5
        catalog['content_domains'].extend(PARTITION_RELATION_DOMAINS)
        if partition_time:
            catalog['version'] = 6
            catalog['content_domains'].extend(PARTITION_TIME_DOMAINS)
            if partition_membership:
                catalog['version'] = 7
                catalog['content_domains'].extend(PARTITION_MEMBERSHIP_DOMAINS)
    return (json.dumps(catalog, indent=2) + '\n').encode()


def workflow_seal_payloads():
    """Owned portable workspace shapes; native evidence equality is not JSON Schema."""
    identifier = {'type': 'string', 'pattern': '^[a-z][a-z0-9_]*:(sha256:[0-9a-f]{64}|r128:[0-9a-f]{32})$'}
    digest = {'type': 'string', 'pattern': '^sha256:[0-9a-f]{64}$'}
    unsigned = {'type': 'string', 'pattern': '^(0|[1-9][0-9]{0,19})$'}

    def closed(properties):
        return {'type': 'object', 'properties': properties,
                'required': list(properties), 'additionalProperties': False}

    template = closed({
        'task_path': {'type': 'string', 'minLength': 1}, 'command_id': identifier,
        'template_contract_id': identifier, 'binding_contract_id': identifier,
        'discovery_intent': identifier, 'discovery_id': identifier,
        'discovery_sequence': unsigned, 'candidate_count': unsigned,
        **{name: digest for name in ('candidates_digest', 'known_inputs_digest',
           'fixed_bindings_digest', 'input_provenance_digest', 'deferred_bindings_digest')}})
    common = {
        'workflow': closed({**{name: identifier for name in (
            'workflow_id', 'run_id', 'plan_id', 'workspace_id', 'incarnation', 'profile_id')},
            'committed_sequence': unsigned, 'owner_generation': unsigned}),
        'construction': closed({'intent_id': identifier, 'request_digest': digest,
            'committed_sequence': unsigned, 'definition_id': identifier, 'source_map_id': identifier}),
        'environment_id': identifier, 'templates': {'type': 'array', 'items': template},
        'graph_envelope': closed({'nodes': unsigned, 'edges': unsigned}),
        'candidate_policy': {'const': 'COMPLETE_TASKDEF_NFC_PATH:1'},
        'dispatch_policy': {'const': 'DECLARED_PURE_OR_WORKFLOW_EXCLUSIVE:1'},
        'resource_policy': {'const': 'NATIVE_ACTIVE_RESERVATIONS:1'},
        'binding_policy': {'const': 'DEFER_CONTEXT_AND_SECRET:1'}}
    v1 = closed({**common, 'format_version': {'type': 'integer', 'const': 1},
        'kind': {'const': 'WORKFLOW_KEYED_EXPANSION'},
        'graph_policy': {'const': 'CONSERVATIVE_ORIGINAL_CANDIDATE_FAMILIES:1'}})
    v2 = closed({**common, 'format_version': {'type': 'integer', 'const': 2},
        'kind': {'const': 'WORKFLOW_KEYED_EXPANSION_COHORT:2'},
        'graph_policy': {'const': 'CONSERVATIVE_CUMULATIVE_ORIGINAL_CANDIDATE_FAMILIES:2'},
        'templates': {'type': 'array', 'minItems': 1, 'items': template},
        'generation': closed({'plan_digest': digest, 'index': unsigned,
            'prior_seals': {'type': 'array', 'items': closed({'index': unsigned,
                'seal_id': identifier, 'seal_intent': identifier, 'binding_sequence': unsigned})}}),
        'aggregate': closed({'candidate_count': unsigned, 'row_bytes': unsigned})})
    return v1, v2


def adapted_records(raw, task_only_units=True, provider_operations=True, assets=True, native_checks=True, publications=True, publication_policy=True, native_check_v2=True, publication_journal=True, asset_authoring=True, partition_relations=True, workflow_reuse=True, asset_graph=True, partition_time=True, partition_membership=True, mapped_inputs=True, required_windows=True, partition_predecessors=False, asset_records_version=1, workflow_expansions=False, all_done_min_one_success=False, one_failed=False, one_done=False, workflow_expansion_generations=False, cohort_contracts=False, blueprint_provenance=False, monthly_windows=False, native_check_v3=False, key_only_declarations=False):
    if type(asset_records_version) is not int or asset_records_version not in (1, 2):
        raise ValueError('Unknown asset records adaptation version')
    if workflow_expansion_generations and not workflow_expansions:
        raise ValueError('Generation declarations require keyed expansion adaptation')
    if cohort_contracts and not workflow_expansion_generations:
        raise ValueError('Cohort contracts require explicit generation grammar adaptation')
    schema = json.loads(raw, object_pairs_hook=unique_pairs)
    if blueprint_provenance:
        definitions = json.loads((ROOT / 'schemas/blueprint-provenance-defs.json').read_bytes(),
                                 object_pairs_hook=unique_pairs)
        schema['$defs'] = {**definitions, **schema['$defs']}
        definition = next(case for case in schema['oneOf']
                          if case['properties']['record_type']['const'] == 'definition')
        properties = definition['properties']['payload']['properties']
        # Keep the reviewed field order; only indentation is canonicalized.
        fields = list(properties.items())
        fields.insert(next(i for i, (name, _) in enumerate(fields)
                           if name == 'component_lock_ids'),
                      ('blueprint_provenance', {'$ref': '#/$defs/BlueprintProvenance'}))
        definition['properties']['payload']['properties'] = dict(fields)
    if cohort_contracts:
        v1, v2 = workflow_seal_payloads()
        schema['$defs']['WorkflowExpansionPayloadV1'] = v1
        schema['$defs']['WorkflowExpansionPayloadV2'] = v2
        expansion = next(case for case in schema['oneOf']
                         if case['properties']['record_type']['const'] == 'expansion')
        standalone = expansion['properties']['payload']
        expansion['properties']['payload'] = {'oneOf': [standalone,
            {'$ref': '#/$defs/WorkflowExpansionPayloadV1'},
            {'$ref': '#/$defs/WorkflowExpansionPayloadV2'}]}
    if all_done_min_one_success:
        schema['$defs']['TaskDef']['properties']['control_rule']['enum'].append('all_done_min_one_success')
    if one_failed:
        schema['$defs']['TaskDef']['properties']['control_rule']['enum'].append('one_failed')
    if one_done:
        schema['$defs']['TaskDef']['properties']['control_rule']['enum'].append('one_done')
    if workflow_expansions:
        # Existing native Definition/keyed_expansions and Binding::Collection
        # syntax. This is explicit generator code, not the mutable target schema
        # read back as authority, and does not enable any workspace capability.
        schema['$defs']['KeyedExpansions'] = {
            'type': 'object', 'properties': {
                'format_version': ({'type': 'integer', 'enum': [1, 2]}
                                   if workflow_expansion_generations else {'const': 1}),
                'templates': {'type': 'array', 'minItems': 1, 'items': {
                    'type': 'object', 'properties': {
                        'task_path': {'type': 'string', 'minLength': 1},
                        'producer': {'type': 'object', 'properties': {
                            'task_path': {'type': 'string', 'minLength': 1},
                            'output_name': {'type': 'string', 'minLength': 1}},
                            'required': ['task_path', 'output_name'],
                            'additionalProperties': False},
                        'input_names': {'type': 'array', 'minItems': 1,
                                        'items': {'type': 'string', 'minLength': 1}}},
                    'required': ['task_path', 'producer', 'input_names'],
                    'additionalProperties': False}}},
            'required': ['format_version', 'templates'], 'additionalProperties': False}
        definition = next(case for case in schema['oneOf']
                          if case['properties']['record_type']['const'] == 'definition')
        definition['properties']['payload']['properties']['keyed_expansions'] = {
            '$ref': '#/$defs/KeyedExpansions'}
        if key_only_declarations:
            # A key-only declaration names no inputs (e5c9bdfac).
            del schema['$defs']['KeyedExpansions']['properties']['templates']['items'][
                'properties']['input_names']['minItems']
        schema['$defs']['Binding']['oneOf'].insert(0, {
            'type': 'object', 'properties': {
                'kind': {'const': 'collection'}, 'task_path': {'type': 'string'},
                'output_name': {'type': 'string'}},
            'required': ['kind', 'task_path', 'output_name'], 'additionalProperties': False})
    if mapped_inputs:
        output = next(binding for binding in schema['$defs']['Binding']['oneOf']
                      if binding.get('properties', {}).get('kind', {}).get('const') == 'output')
        output['properties']['mapping_relation_id'] = {'type': 'string'}
        if required_windows:
            schema['$defs']['RequiredInputWindow'] = {
                'type':'object', 'properties':{
                    'input_names':{'type':'array','minItems':1,'items':{'type':'string'}},
                    'window':{'type':'object','properties':{
                        'axis_binding_id':{'type':'string'},
                        'grain':{'enum':['HOUR','DAY','MONTH'] if monthly_windows else ['HOUR','DAY']},
                        'anchor_local_seconds':{'type':'string'},
                        'preceding_grains':{'type':'string'}},
                        'required':['axis_binding_id','grain','anchor_local_seconds','preceding_grains'],
                        'additionalProperties':False}},
                'required':['input_names','window'],'additionalProperties':False}
            schema['$defs']['TaskDef']['properties']['input_windows'] = {
                'type':'object','additionalProperties':{'$ref':'#/$defs/RequiredInputWindow'}}
    # Native Definition association and the dedicated required reader fence
    # accompany this additive field. Historical recognition pins it off below.
    if partition_predecessors:
        schema['$defs']['PartitionPredecessorGroup'] = {
            'type':'object', 'properties':{
                'axis_binding_id':{'type':'string'},
                'mapping_relation_id':{'type':'string'},
                'grain':{'enum':['HOUR','DAY']},
                'start_local_seconds':{'type':'string'},
                'end_local_seconds':{'type':'string'},
                'lag_grains':{'type':'string'},
                'state_tasks':{'type':'array','minItems':1,'items':{'type':'string'}},
                'state_output_name':{'type':'string'},
                'predecessor_input_name':{'type':'string'}},
            'required':['axis_binding_id','mapping_relation_id','grain',
                        'start_local_seconds','end_local_seconds','lag_grains',
                        'state_tasks','state_output_name','predecessor_input_name'],
            'additionalProperties':False}
        definition = next(case for case in schema['oneOf']
                          if case['properties']['record_type']['const'] == 'definition')
        definition['properties']['payload']['properties']['partition_predecessors'] = {
            'type':'object','additionalProperties':{'$ref':'#/$defs/PartitionPredecessorGroup'}}
    if workflow_reuse and provider_operations:
        schema['$defs']['EffectContract']['properties']['kind']['enum'].append('PURE')
    candidate = next(case for case in schema['oneOf']
                     if case['properties']['record_type']['const'] == 'candidate')['properties']['payload']
    for name in ('definition_id', 'environment_id'):
        candidate['properties'][name] = {'anyOf': [candidate['properties'][name], {'type': 'null'}]}
    candidate['allOf'] = [{
        'if': {'properties': {'base_acceptance_event': {'type': 'null'}}},
        'then': {'properties': {'definition_id': {'type': 'null'}, 'environment_id': {'type': 'null'},
                                'result_set': {'maxItems': 0}, 'check_ids': {'maxItems': 0}}},
        'else': {'properties': {'definition_id': {'type': 'string'}, 'environment_id': {'type': 'string'}}},
    }]
    if task_only_units:
        schema['$defs']['OutputUnit']['properties']['output_name'] = {'anyOf':[{'type':'string'},{'type':'null'}]}
    if provider_operations:
        schema['$defs']['Implementation']['oneOf'].insert(0,{
            'type':'object','properties':{
                'kind':{'const':'provider_operation'},
                'provider_id':{'type':'string','minLength':1,'maxLength':256},
                'operation':{'type':'string','minLength':1,'maxLength':256},
                'resource_ref':{'type':'string','maxLength':256},
                'contract_id':{'type':'string','pattern':'^contract:sha256:[0-9a-f]{64}$'},
                'implementation_id':{'type':'string','pattern':'^fingerprint:sha256:[0-9a-f]{64}$'},
                'environment_id':{'type':'string','pattern':'^environment:sha256:[0-9a-f]{64}$'}},
            'required':['kind','provider_id','operation','contract_id','implementation_id','environment_id','resource_ref'],
            'additionalProperties':False})
    if assets and asset_authoring:
        definition = next(case for case in schema['oneOf']
                          if case['properties']['record_type']['const'] == 'definition')
        declaration = json.loads((ROOT / 'schemas/asset-declaration.schema.json').read_bytes(), object_pairs_hook=unique_pairs)
        definition['properties']['payload']['properties']['assets'] = {'type':'array', 'items':declaration}
        if asset_graph:
            schema['$defs']['AssetGraphKey'] = declaration['properties']['key']
            schema['$defs']['AssetGraphScope'] = declaration['properties']['scope']
            definition['properties']['payload']['properties']['asset_graph'] = json.loads(
                (ROOT / 'schemas/asset-graph.schema.json').read_bytes(), object_pairs_hook=unique_pairs)
    if publications and publication_journal:
        acceptance = next(case for case in schema['oneOf']
                          if case['properties']['record_type']['const'] == 'acceptance')
        acceptance['properties']['payload']['properties']['reason']['enum'].append('POLICY_ACTIVATION')
    for enabled, path in [(assets, 'schemas/asset-records.schema.json'),
                           (assets and partition_relations, 'schemas/partition-relations.schema.json'),
                           (assets and partition_relations and partition_time, 'schemas/partition-time.schema.json'),
                           (assets and partition_relations and partition_time and partition_membership, 'schemas/partition-membership.schema.json'),
                          (native_checks, 'schemas/native-checks.schema.json'),
                          (native_checks and native_check_v2, 'schemas/native-check-contract-v2.schema.json'),
                          (publications, 'schemas/publication-records.schema.json'),
                          (publications and publication_policy, 'schemas/publication-policy-v2.schema.json'),
                          (publications and publication_journal, 'schemas/publication-journal.schema.json'),
                          (native_checks and native_check_v3, 'schemas/native-check-contract-v3.schema.json')]:
        if not enabled:
            continue
        asset_schema = json.loads((ROOT / path).read_bytes(), object_pairs_hook=unique_pairs)
        if path == 'schemas/asset-records.schema.json' and asset_records_version == 1:
            # Historical generation policy predates the optional collection map.
            # Installed history is still authenticated by its own provenance,
            # never by comparing its old component digest with today's input.
            asset_schema['$defs']['Materialization']['properties'].pop('consumed_collections', None)
            asset_schema['$defs'].pop('CollectionConsumption', None)
            asset_schema['$defs'].pop('CollectionReference', None)
        if path == 'schemas/asset-records.schema.json' and not (partition_relations and partition_time and partition_membership):
            asset_schema['$defs']['PartitionSpace']['properties'].pop('axis_definitions', None)
            asset_schema['$defs'].pop('AxisDefinition', None)
        # Keep the central schema self-contained for existing offline validators.
        # The embedded $id gives its local definitions their own scope.
        def local_value_refs(item):
            if isinstance(item, dict):
                return {key: ('#/$defs/Value' if key == '$ref' and value == 'value.schema.json'
                              else local_value_refs(value)) for key, value in item.items()}
            if isinstance(item, list):
                return [local_value_refs(value) for value in item]
            return item
        asset_schema = local_value_refs(asset_schema)
        asset_schema.setdefault('$defs', {})['Value'] = json.loads(read_sealed_input(VALUE_SCHEMA), object_pairs_hook=unique_pairs)
        schema['oneOf'].append(asset_schema)
    return (json.dumps(schema, indent=2) + '\n').encode()


def adapted_messages(raw, task_failure=True):
    catalog = json.loads(raw, object_pairs_hook=unique_pairs)
    catalog['messages']['EXECUTE_PERMISSION']['optional_field_types'] = {'partition_key':'map'}
    if task_failure:
        catalog['messages']['COMPLETION_PROPOSED']['optional_field_types'] = {'failure':'map'}
    return (json.dumps(catalog,indent=2)+'\n').encode()


def unique_pairs(items):
    value={}
    for key,item in items:
        if key in value:
            raise ValueError('Duplicate schema key')
        value[key]=item
    return value


def approved_record_target(raw,current):
    def versions(relations, mapped_inputs, required_windows):
        def adapted(*args, **kwargs):
            return adapted_records(raw, *args, mapped_inputs=mapped_inputs, required_windows=required_windows, partition_predecessors=False, **kwargs)

        return (raw, adapted(False, False, False, False, False, partition_relations=relations),
                   adapted(True, False, False, False, False, partition_relations=relations),
                   adapted(assets=False, native_checks=False, publications=False, partition_relations=relations),
                   adapted(native_checks=False, publications=False, asset_authoring=False, partition_relations=relations),
                   adapted(publications=False, native_check_v2=False, asset_authoring=False, partition_relations=relations),
                   adapted(publication_policy=False, native_check_v2=False, publication_journal=False, asset_authoring=False, partition_relations=relations),
                   adapted(native_check_v2=False, publication_journal=False, asset_authoring=False, partition_relations=relations),
                   adapted(publication_journal=False, asset_authoring=False, partition_relations=relations),
                   adapted(asset_authoring=False, partition_relations=relations),
                    adapted(partition_relations=relations),
                    adapted(partition_relations=relations, asset_graph=False))
    approved = (active_record_schema(raw),
                active_record_schema(raw, key_only_declarations=False),
                active_record_schema(raw, native_check_v3=False),
                active_record_schema(raw, native_check_v3=False, key_only_declarations=False),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2, workflow_expansions=True, all_done_min_one_success=True, one_failed=True, one_done=True, workflow_expansion_generations=True, cohort_contracts=True, blueprint_provenance=True),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2, workflow_expansions=True, all_done_min_one_success=True, one_failed=True, one_done=True, workflow_expansion_generations=True, cohort_contracts=True),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2, workflow_expansions=True, all_done_min_one_success=True, one_failed=True, one_done=True, workflow_expansion_generations=True),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2, workflow_expansions=True, all_done_min_one_success=True, one_failed=True, one_done=True),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2, workflow_expansions=True, all_done_min_one_success=True, one_failed=True),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2, workflow_expansions=True, all_done_min_one_success=True),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2, workflow_expansions=True),
                adapted_records(raw, partition_predecessors=True, workflow_expansions=True),
                adapted_records(raw, partition_predecessors=True, asset_records_version=2),
                adapted_records(raw, partition_predecessors=True)) + tuple(version for relations in (False, True)
                     for mapped_inputs in (False, True)
                     for required_windows in (False, True)
                     for version in versions(relations, mapped_inputs, required_windows))
    if current in approved:
        return True
    try:
        # Only formatting of explicitly adopted successor shapes may be canonicalized;
        # unknown changes and duplicate-key files remain ordinary user work.
        parsed = json.loads(current,object_pairs_hook=unique_pairs)
        return any(parsed == json.loads(version) for version in approved)
    except (ValueError,UnicodeError):
        return False


def active_record_schema(raw, *, native_check_v3=True, key_only_declarations=True):
    return adapted_records(raw, partition_predecessors=True, asset_records_version=2,
                           workflow_expansions=True, all_done_min_one_success=True,
                           one_failed=True, one_done=True, workflow_expansion_generations=True,
                           cohort_contracts=True, blueprint_provenance=True, monthly_windows=True,
                           native_check_v3=native_check_v3,
                           key_only_declarations=key_only_declarations)


def main():
    pending_path = ROOT / 'contracts/import-pending.json'
    if pending_path.exists():
        raise SystemExit('Interrupted import: restore a matched output/provenance set, '
                         'then remove contracts/import-pending.json before retrying')
    inputs = {key: read_sealed_input(key) for key in SOURCE_SEAL}

    # Provenance records the last installed outputs, independently of mutable
    # component inputs. Never reconstruct that history from today's components.
    provenance_path = ROOT / 'contracts/provenance.json'
    prior = None
    if provenance_path.exists():
        prior = json.loads(provenance_path.read_bytes(), object_pairs_hook=unique_pairs)
        if not isinstance(prior, dict) or set(prior) != set(COPIES):
            raise SystemExit('Incomplete import provenance; restore a matched output set')
        for destination in COPIES:
            entry = prior[destination]
            target = ROOT / destination
            if (not isinstance(entry, dict)
                    or entry.get('source') != historical_source(destination)
                    or not target.is_file()
                    or hashlib.sha256(target.read_bytes()).hexdigest() != entry.get('sha256')
                    or ('source_sha256' in entry and entry['source_sha256'] != SOURCE_SEAL[destination][1])):
                raise SystemExit('Import provenance mismatch: ' + destination
                                 + '; restore a matched output set before regeneration')
            # Even a recorded digest cannot authorize duplicate-key JSON.
            json.loads(target.read_bytes(), object_pairs_hook=unique_pairs)

    provenance = {}
    prepared = {}
    for destination in COPIES:
        target = ROOT / destination
        raw = inputs[destination]
        output = (active_record_schema(raw) if destination == 'schemas/records.schema.json'
                  else adapted_messages(raw) if destination == 'schemas/message-payload-contracts.json'
                  else adapted_domains(raw, workflow_expansions=True) if destination == 'schemas/record-domains.json' else raw)
        if prior is not None or not target.exists():
            allowed = True
        elif destination == 'schemas/records.schema.json':
            allowed = approved_record_target(raw, target.read_bytes())
        elif destination == 'schemas/record-domains.json':
            allowed = target.read_bytes() in (raw, adapted_domains(raw, False, partition_relations=False), adapted_domains(raw,True,False,False), adapted_domains(raw,partition_relations=False), adapted_domains(raw), output)
        else:
            allowed = target.read_bytes() in (raw, output)
        if not allowed:
            raise SystemExit('Refusing to overwrite an adapted contract: ' + destination)
        prepared[destination] = output
        provenance[destination] = {'source': historical_source(destination),
                                   'sha256': hashlib.sha256(output).hexdigest()}
        if destination == 'schemas/record-domains.json':
            provenance[destination]['workflow_expansions_adaptation_version'] = 1
            provenance[destination].update(source_sha256=hashlib.sha256(raw).hexdigest(),
                adaptation='docs/decisions/RF-SDK-FIRST-002/ASSET_IDENTITIES.md')
            provenance[destination]['successor_adaptations']=['docs/decisions/RF-SDK-FIRST-002/PERSISTENT_PUBLICATION.md']
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/PARTITION_RELATIONS.md')
        elif destination == 'schemas/message-payload-contracts.json':
            provenance[destination].update(source_sha256=hashlib.sha256(raw).hexdigest(),
                adaptation='docs/decisions/RF-SDK-FIRST-002/PARTITION_INVOCATION.md')
            provenance[destination]['successor_adaptations'] = ['docs/decisions/RF-SDK-FIRST-002/TASK_FAILURE_DIAGNOSTICS.md']
            provenance[destination]['adaptation_inputs'] = {
                name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
                for name in ('docs/decisions/RF-SDK-FIRST-002/TASK_FAILURE_DIAGNOSTICS.md', 'contracts/storage-contracts-v1.json')
            }
        elif output != raw:
            # Generation policy only, not a storage capability or baseline seal.
            provenance[destination]['asset_records_adaptation_version'] = 2
            provenance[destination]['all_done_min_one_success_adaptation_version'] = 1
            provenance[destination]['one_failed_adaptation_version'] = 1
            provenance[destination]['one_done_adaptation_version'] = 1
            provenance[destination]['workflow_expansions_adaptation_version'] = 1
            provenance[destination]['workflow_expansion_generations_adaptation_version'] = 1
            provenance[destination]['cohort_contracts_adaptation_version'] = 1
            provenance[destination]['blueprint_provenance_adaptation_version'] = 1
            provenance[destination]['monthly_windows_adaptation_version'] = 1
            provenance[destination]['output_schema_check_adaptation_version'] = 1
            provenance[destination].update(source_sha256=hashlib.sha256(raw).hexdigest(),
                adaptation='docs/decisions/genesis-candidate-null-context.md')
            provenance[destination]['successor_adaptations']=['docs/decisions/RF-DATAOPS-001/output-set-schema-adaptation.md','docs/decisions/RF-DATAOPS-001/PROVIDER_OPERATION_CORRECTION.md']
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/ASSET_IDENTITIES.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/NATIVE_CHECKS.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/PERSISTENT_PUBLICATION.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/ASSET_AUTHORING.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/PARTITION_RELATIONS.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/ASSET_GRAPH.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/ASSET_VIEWS.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/ASSET_REGISTERED_TARGETS.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/MAPPED_DATA_INPUTS.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/REQUIRED_WINDOW_INPUTS.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/PREDECESSOR_INPUTS.md')
            provenance[destination]['successor_adaptations'].append('docs/formats/declared-expansion-generations-model-v2.md')
            provenance[destination]['successor_adaptations'].append('docs/formats/expansion-cohort-contract-model-v3.md')
            provenance[destination]['successor_adaptations'].append('docs/decisions/RF-SDK-FIRST-002/BLUEPRINT_SCHEMA_LINEAGE.md')
            provenance[destination]['successor_adaptations'].append('docs/formats/monthly-calendar-windows.md')
            provenance[destination]['adaptation_inputs'] = {
                name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
                for name in ('docs/formats/monthly-calendar-windows.md', 'docs/decisions/RF-SDK-FIRST-002/BLUEPRINT_SCHEMA_LINEAGE.md',
                             'docs/formats/blueprints.md', 'schemas/blueprint-provenance-defs.json')
            }
            provenance[destination]['adaptation_inputs'].update({
                'docs/formats/expansion-cohort-contract-model-v3.md': hashlib.sha256((ROOT / 'docs/formats/expansion-cohort-contract-model-v3.md').read_bytes()).hexdigest(),
                'docs/formats/declared-expansion-generations-model-v2.md': hashlib.sha256((ROOT / 'docs/formats/declared-expansion-generations-model-v2.md').read_bytes()).hexdigest(),
                'schemas/asset-records.schema.json': hashlib.sha256((ROOT / 'schemas/asset-records.schema.json').read_bytes()).hexdigest(),
                'docs/decisions/RF-SDK-FIRST-002/MAPPED_DATA_INPUTS.md': hashlib.sha256((ROOT / 'docs/decisions/RF-SDK-FIRST-002/MAPPED_DATA_INPUTS.md').read_bytes()).hexdigest(),
                'docs/decisions/RF-SDK-FIRST-002/REQUIRED_WINDOW_INPUTS.md': hashlib.sha256((ROOT / 'docs/decisions/RF-SDK-FIRST-002/REQUIRED_WINDOW_INPUTS.md').read_bytes()).hexdigest(),
                'docs/decisions/RF-SDK-FIRST-002/PREDECESSOR_INPUTS.md': hashlib.sha256((ROOT / 'docs/decisions/RF-SDK-FIRST-002/PREDECESSOR_INPUTS.md').read_bytes()).hexdigest(),
                'schemas/partition-relations.schema.json': hashlib.sha256((ROOT / 'schemas/partition-relations.schema.json').read_bytes()).hexdigest(),
                'schemas/partition-time.schema.json': hashlib.sha256((ROOT / 'schemas/partition-time.schema.json').read_bytes()).hexdigest(),
                'schemas/partition-membership.schema.json': hashlib.sha256((ROOT / 'schemas/partition-membership.schema.json').read_bytes()).hexdigest(),
                'schemas/asset-declaration.schema.json': hashlib.sha256((ROOT / 'schemas/asset-declaration.schema.json').read_bytes()).hexdigest(),
                'schemas/asset-graph.schema.json': hashlib.sha256((ROOT / 'schemas/asset-graph.schema.json').read_bytes()).hexdigest(),
                'docs/decisions/RF-SDK-FIRST-002/ASSET_GRAPH.md': hashlib.sha256((ROOT / 'docs/decisions/RF-SDK-FIRST-002/ASSET_GRAPH.md').read_bytes()).hexdigest(),
                'docs/decisions/RF-SDK-FIRST-002/ASSET_VIEWS.md': hashlib.sha256((ROOT / 'docs/decisions/RF-SDK-FIRST-002/ASSET_VIEWS.md').read_bytes()).hexdigest(),
                'docs/decisions/RF-SDK-FIRST-002/ASSET_REGISTERED_TARGETS.md': hashlib.sha256((ROOT / 'docs/decisions/RF-SDK-FIRST-002/ASSET_REGISTERED_TARGETS.md').read_bytes()).hexdigest(),
                'schemas/native-checks.schema.json': hashlib.sha256((ROOT / 'schemas/native-checks.schema.json').read_bytes()).hexdigest(),
                'schemas/native-check-contract-v2.schema.json': hashlib.sha256((ROOT / 'schemas/native-check-contract-v2.schema.json').read_bytes()).hexdigest(),
                'schemas/native-check-contract-v3.schema.json': hashlib.sha256((ROOT / 'schemas/native-check-contract-v3.schema.json').read_bytes()).hexdigest(),
                'docs/decisions/RF-SDK-FIRST-002/NATIVE_CHECKS.md': hashlib.sha256((ROOT / 'docs/decisions/RF-SDK-FIRST-002/NATIVE_CHECKS.md').read_bytes()).hexdigest(),
                'schemas/publication-records.schema.json': hashlib.sha256((ROOT / 'schemas/publication-records.schema.json').read_bytes()).hexdigest(),
                'schemas/publication-policy-v2.schema.json': hashlib.sha256((ROOT / 'schemas/publication-policy-v2.schema.json').read_bytes()).hexdigest(),
                'schemas/publication-journal.schema.json': hashlib.sha256((ROOT / 'schemas/publication-journal.schema.json').read_bytes()).hexdigest(),
                historical_source(VALUE_SCHEMA): SOURCE_SEAL[VALUE_SCHEMA][1],
            })
    profile_path = ROOT / 'profiles/candidates/native-read.json'
    if not profile_path.exists():
        profile = json.loads(inputs[PROFILE_SEED], object_pairs_hook=unique_pairs)
        del profile['profile_id']
        profile['target_identity'] = 'EXPLORATORY_LINUX_X86_64_NATIVE_READ'
        profile['limits'].update(metadata_document_bytes='1048576', inline_value_bytes='1048576', source_depth='64', value_depth='64',
                                 parser_work='10000', integer_digits='4096')
        body = json.dumps(profile, sort_keys=True, separators=(',', ':')).encode()
        preimage = b'localflow\0' + struct.pack('>HH', 1, 7) + b'profile' + struct.pack('>Q', len(body)) + body
        profile['profile_id'] = 'profile:sha256:' + hashlib.sha256(preimage).hexdigest()
        prepared[profile_path.relative_to(ROOT).as_posix()] = (json.dumps(profile, indent=2) + '\n').encode()
    # All logical refusal gates precede installation. Individual replacements are
    # atomic; the set is NOT crash-atomic. Install provenance last so an interrupted
    # update is detected next time, requiring restoration of a matched set.
    prepared['contracts/provenance.json'] = (json.dumps(provenance, indent=2) + '\n').encode()
    # The unchanged contracts are sealed source inputs, never install targets.
    changed = {path: output for path, output in prepared.items()
               if COPIES.get(path) != path
               and (not (ROOT / path).exists() or (ROOT / path).read_bytes() != output)}
    # A small pending marker also detects interruption during first installation,
    # when there is no older provenance to expose a mixed output set.
    if changed:
        pending_path.parent.mkdir(parents=True, exist_ok=True)
        with pending_path.open('x') as stream:
            json.dump({path: hashlib.sha256(output).hexdigest()
                       for path, output in prepared.items()}, stream, indent=2)
    for destination, output in changed.items():
        target = ROOT / destination
        if target.exists() and target.read_bytes() == output:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(output)
            temporary.chmod(target.stat().st_mode & 0o777 if target.exists() else 0o644)
            os.replace(temporary, target)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
    if changed:
        pending_path.unlink()
    print('Maintained ' + str(len(provenance)) + ' legacy implementation schema provenance records; '
          'these do not define current r3.2 scope or release acceptance.')


if __name__ == '__main__':
    main()
