"""Independent typed-document structural boundary assertions."""
import argparse
import json
import struct
from pathlib import Path
import subprocess
import unittest


class DocumentOracle(unittest.TestCase):
    def test_unsupported_version_cannot_pass_as_a_definition(self):
        source=b'schema_version: 2\ndag_id: example\nsteps: {}\n'
        result=subprocess.run(command(BINARY,dict(mode='yaml',limits={})),input=source,capture_output=True,timeout=3)
        self.assertEqual(result.returncode,2,'Typed scalar success is not Definition structural validation: '+result.stdout.decode())
        self.assertIn(b'UNSUPPORTED_YAML_SCHEMA_VERSION',result.stdout)

    def test_independent_document_corpus(self):
        for fixture in cases():
            with self.subTest(case=fixture['name']):
                result=subprocess.run(command(BINARY,fixture),input=fixture['source'].encode(),capture_output=True,timeout=3)
                assert_case(self,fixture,result.returncode,result.stdout.decode())


def tagged(value):
    if value is None:return dict(tag='null')
    if type(value) is bool:return dict(tag='bool',value=value)
    if type(value) is int:return dict(tag='int',decimal=str(value))
    if type(value) is float:return dict(tag='f64',bits=struct.pack('>d',value).hex())
    if type(value) is str:return dict(tag='text',value=value)
    if type(value) is list:return dict(tag='list',items=[tagged(item) for item in value])
    return dict(tag='map',entries={key:tagged(item) for key,item in value.items()})


def cases():
    minimal='schema_version: 1\ndag_id: generate_report\nsteps:\n  report:\n    python: reports.monthly:generate\n    inputs:\n      month: "2026-09"\n'
    value={'schema_version':1,'dag_id':'generate_report','steps':{'report':{'python':'reports.monthly:generate','inputs':{'month':'2026-09'}}}}
    result=[]
    def add(name,source,error=None,pointer=None,mode='yaml',value=None,**limits):result.append(dict(name=name,source=source,error=error,pointer=pointer,mode=mode,value=value,limits=limits))
    add('small_reference_example',minimal,value=value)
    add('empty_steps','schema_version: 1\ndag_id: empty\nsteps: {}\n',value={'schema_version':1,'dag_id':'empty','steps':{}})
    add('unknown_version',minimal.replace('schema_version: 1','schema_version: 2'),'UNSUPPORTED_YAML_SCHEMA_VERSION','/schema_version')
    add('quoted_version',minimal.replace('schema_version: 1','schema_version: "1"'),'UNSUPPORTED_YAML_SCHEMA_VERSION','/schema_version')
    add('float_version',minimal.replace('schema_version: 1','schema_version: 1.0'),'UNSUPPORTED_YAML_SCHEMA_VERSION','/schema_version')
    add('unknown_root_field',minimal+'surprise: 7\n','YAML_UNKNOWN_FIELD','/surprise')
    add('unknown_step_field',minimal.replace('    python:','    surprise: 7\n    python:'),'YAML_UNKNOWN_FIELD','/steps/report/surprise')
    add('missing_dag_id',minimal.replace('dag_id: generate_report\n',''),'YAML_REQUIRED_FIELD','/dag_id')
    add('invalid_dag_type',minimal.replace('dag_id: generate_report','dag_id: 7'),'YAML_EXPECTED_TEXT','/dag_id')
    add('nul_identifier',minimal.replace('dag_id: generate_report','dag_id: "one\\0two"'),'UNSUPPORTED_IDENTIFIER_PROFILE','/dag_id')
    add('unicode_identifier',minimal.replace('  report:','  café:'),'UNSUPPORTED_IDENTIFIER_PROFILE','/steps/café')
    add('steps_must_be_mapping','schema_version: 1\ndag_id: example\nsteps: []\n','YAML_EXPECTED_MAPPING','/steps')
    add('callable_is_data_not_code',minimal.replace('reports.monthly:generate',"__import__('os').system"),'YAML_INVALID_CALLABLE','/steps/report/python')
    add('blueprint_is_explicitly_unsupported','schema_version: 1\ndag_id: example\nsteps:\n  read:\n    blueprint: files.read_csv\n','UNSUPPORTED_YAML_IMPLEMENTATION','/steps/read/blueprint')
    add('schedule_not_invented',minimal+'schedule: daily\n','UNSUPPORTED_YAML_SCHEDULE','/schedule')
    add('operational_defaults_not_invented',minimal+'defaults: {retries: 2}\n','UNSUPPORTED_YAML_DEFAULTS','/defaults')
    add('inputs_require_map',minimal.replace('    inputs:\n      month: "2026-09"','    inputs: [one, two]'),'YAML_EXPECTED_MAPPING','/steps/report/inputs')
    add('nested_typed_tree','root: [null, true, 42, "001", {data: "é"}]\n',mode='tree',value={'root':[None,True,42,'001',{'data':'é'}]})
    add('pointer_escaping','"a/b~c": [null, "text"]\n',mode='tree',value={'a/b~c':[None,'text']})
    add('empty_collections','a: []\nb: {}\nc: ""\nd:\n',mode='tree',value={'a':[],'b':{},'c':'','d':None})
    add('text_escape_serialization','a: "first\\nsecond\\t\\0"\n',mode='tree',value={'a':'first\nsecond\t\0'})
    add('bom_and_data','\ufeffa: "e\u0301"\n',mode='tree',value={'a':'e\u0301'})
    add('typed_numeric_key_refuses','0x10: safe\n','YAML_STRING_KEY_REQUIRED',mode='tree')
    add('duplicate_policy_still_enforced','a: one\na: two\n','YAML_DUPLICATE_KEY',mode='tree')
    add('alias_policy_still_enforced','a: &one [safe]\nb: *one\n','YAML_REFERENCE_FORBIDDEN',mode='tree')
    add('typing_refusal_is_atomic','a: safe\nb: 01\n','YAML_AMBIGUOUS_NUMERIC',mode='tree')
    graph='schema_version: 1\ndag_id: graph\nsteps:\n  first: {python: sample:first}\n  second: {python: sample:second, depends_on: [first]}\n'
    add('control_dependencies',graph)
    add('unknown_dependency',graph.replace('[first]','[missing]'),'YAML_UNKNOWN_DEPENDENCY','/steps/second/depends_on/0')
    add('duplicate_dependency',graph.replace('[first]','[first, first]'),'YAML_DUPLICATE_DEPENDENCY','/steps/second/depends_on/1')
    add('control_cycle',graph.replace('first: {python: sample:first}','first: {python: sample:first, depends_on: [second]}'),'YAML_CONTROL_CYCLE','/steps')
    add('required_validator_not_run',minimal+'    required_validator_ids: ["check:sha256:'+'a'*64+'"]\n')
    add('invalid_validator_label',minimal+'    required_validator_ids: ["module:callback"]\n','YAML_INVALID_VALIDATOR_REFERENCE','/steps/report/required_validator_ids/0')
    add('response_cap_refuses_atomically',minimal,'RESOURCE_LIMIT',response=64)
    add('retained_tree_budget_refuses',minimal,'RESOURCE_LIMIT',retained_bytes=16)
    add('shared_work_refuses',minimal,'RESOURCE_LIMIT',work=3)
    return result


def command(binary,fixture):
    limits=dict(bytes=4096,depth=64,events=1024,key_bytes=1024,scalar_bytes=1048576,work=100000,integer_digits=4096,retained_bytes=1048576,response=65536);limits.update(fixture.get('limits',{}))
    return [str(binary),fixture.get('mode','yaml')]+[str(limits[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work','integer_digits','retained_bytes','response')]


def assert_case(test,fixture,exit_code,stdout):
    if fixture['error']:
        test.assertEqual(exit_code,2)
        if stdout.strip()=='REJECT\tRESOURCE_LIMIT':test.assertEqual(fixture['error'],'RESOURCE_LIMIT');return
        data=json.loads(stdout);test.assertEqual(data['error']['code'],fixture['error']);test.assertFalse(data['execution_authorized']);test.assertFalse(data['apply_authorized']);test.assertNotIn('value',data)
        if fixture.get('pointer') is not None:test.assertEqual(data['error']['pointer'],fixture['pointer'])
        if fixture['name']=='unknown_root_field':
            origin=data['error']['source'];test.assertEqual(fixture['source'].encode()[origin['start_byte']:origin['end_byte']],b'surprise')
        if fixture['name']=='unknown_version':
            origin=data['error']['source'];test.assertEqual(fixture['source'].encode()[origin['start_byte']:origin['end_byte']],b'2')
        if fixture['name']=='steps_must_be_mapping':
            origin=data['error']['source'];test.assertEqual(fixture['source'].encode()[origin['start_byte']:origin['end_byte']],b'steps')
        return
    test.assertEqual(exit_code,0,stdout);data=json.loads(stdout)
    test.assertFalse(data['execution_authorized']);test.assertFalse(data['apply_authorized']);test.assertEqual(data['normalized_definition'],'NOT_CREATED')
    if fixture.get('value') is not None:test.assertEqual(data['value'],tagged(fixture['value']))
    if fixture['mode']=='tree':test.assertEqual(data['structure']['status'],'NOT_RUN')
    else:test.assertEqual(data['structure']['status'],'PASS_CANDIDATE_PROFILE')
    if fixture['name']=='required_validator_not_run':
        test.assertEqual(data['structure']['required_validators'][0]['status'],'NOT_RUN');test.assertIn('REQUIRED_VALIDATORS_NOT_RUN',data['apply_blockers'])
    if fixture['name']=='pointer_escaping':
        test.assertIn('/a~1b~0c/1',{row['pointer'] for row in data['scalar_sources']})


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--binary',type=Path,required=True);args,rest=parser.parse_known_args();BINARY=args.binary.resolve()
    unittest.main(argv=['document_oracle',*rest])
