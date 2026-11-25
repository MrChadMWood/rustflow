"""Independent portable-schema assertions; raw typed trees are not validators."""
import argparse
import json
import struct
from pathlib import Path
import subprocess
import unittest


class SchemaOracle(unittest.TestCase):
    def test_enum_constraint_cannot_be_silently_ignored(self):
        source=b'schema: {type: integer, enum: [1]}\ninstance: 2\n'
        result=subprocess.run(command(BINARY,{}),input=source,capture_output=True,timeout=3)
        self.assertEqual(result.returncode,2,'Typed document success is not portable schema validation: '+result.stdout.decode())
        self.assertIn(b'SCHEMA_ENUM_MISMATCH',result.stdout)

    def test_independent_and_prepared_validator_corpus(self):
        for fixture in cases():
            with self.subTest(case=fixture['name']):
                result=subprocess.run(command(BINARY,fixture),input=json.dumps(fixture['request'],ensure_ascii=False).encode(),capture_output=True,timeout=3)
                assert_case(self,fixture,result.returncode,result.stdout.decode())


def cases():
    result=[]
    def add(name,schema,instance,error=None,compare=True,validators=None,**limits):
        request=dict(schema=schema,instance=instance)
        if validators is not None:request['required_validator_ids']=validators
        result.append(dict(name=name,request=request,error=error,compare=compare,limits=limits))
    add('true_schema',True,{'anything':[1,None]})
    add('false_schema',False,7,'SCHEMA_FALSE')
    for name,schema,valid,invalid in [('integer',{'type':'integer'},1,'1'),('boolean',{'type':'boolean'},True,1),('string',{'type':'string'},'data',False),('array',{'type':'array'},[],{}),('object',{'type':'object'},{},[]),('null',{'type':'null'},None,'null')]:
        add('type_'+name+'_valid',schema,valid);add('type_'+name+'_invalid',schema,invalid,'SCHEMA_TYPE_MISMATCH')
    add('nullable',{'type':['integer','null']},None)
    add('float_integer',{'type':'integer'},1.0)
    add('fraction_is_not_integer',{'type':'integer'},1.5,'SCHEMA_TYPE_MISMATCH')
    add('bool_is_not_number',{'type':'number'},True,'SCHEMA_TYPE_MISMATCH')
    add('enum_valid',{'enum':[1,'one',None]},'one')
    add('enum_invalid',{'enum':[1]},2,'SCHEMA_ENUM_MISMATCH')
    add('enum_numeric_equality',{'enum':[1]},1.0)
    add('const_bool_not_integer',{'const':True},1,'SCHEMA_CONST_MISMATCH')
    add('const_nested_numeric',{'const':{'a':[1,0]}},{'a':[1.0,-0.0]})
    add('const_nested_difference',{'const':{'a':[1,0]}},{'a':[1,2]},'SCHEMA_CONST_MISMATCH')
    add('properties_and_required',{'type':'object','properties':{'a':{'type':'integer'}},'required':['a'],'additionalProperties':False},{'a':3})
    add('missing_required',{'required':['a']},{},'SCHEMA_REQUIRED_FIELD')
    add('additional_false',{'properties':{'a':{}},'additionalProperties':False},{'a':1,'b':2},'SCHEMA_FALSE')
    add('additional_schema',{'additionalProperties':{'type':'integer'}},{'a':1,'b':2})
    add('additional_schema_invalid',{'additionalProperties':{'type':'integer'}},{'a':'data'},'SCHEMA_TYPE_MISMATCH')
    add('additional_default_true',{'properties':{'a':{'type':'integer'}}},{'a':1,'b':None})
    add('array_items',{'items':{'type':'integer'},'minItems':2,'maxItems':3},[1,2])
    add('array_item_invalid',{'items':{'type':'integer'}},[1,'two'],'SCHEMA_TYPE_MISMATCH')
    add('min_items',{'minItems':2},[1],'SCHEMA_SIZE_MISMATCH')
    add('max_items',{'maxItems':1},[1,2],'SCHEMA_SIZE_MISMATCH')
    add('unicode_length',{'minLength':2,'maxLength':2},'é☃')
    add('unicode_not_bytes',{'maxLength':1},'é☃','SCHEMA_SIZE_MISMATCH')
    add('unicode_data_not_normalized',{'maxLength':1},'e\u0301','SCHEMA_SIZE_MISMATCH')
    add('huge_length_bound',{'maxLength':10**100},'data')
    add('integral_float_length_bound',{'maxLength':2.0},'ab')
    for key,good,bad in [('minimum',1,0),('maximum',1,2),('exclusiveMinimum',2,1),('exclusiveMaximum',0,1)]:
        add(key+'_valid',{key:1},good);add(key+'_invalid',{key:1},bad,'SCHEMA_NUMBER_MISMATCH')
    add('exact_int_above_float_max',{'maximum':9007199254740992.0},9007199254740993,'SCHEMA_NUMBER_MISMATCH')
    add('exact_int_above_float_min',{'minimum':9007199254740992.0},9007199254740993)
    add('float_below_exact_int_min',{'minimum':9007199254740993},9007199254740992.0,'SCHEMA_NUMBER_MISMATCH')
    add('huge_int_above_finite_float',{'maximum':1e308},10**400,'SCHEMA_NUMBER_MISMATCH')
    add('negative_fraction',{'minimum':-.5},-1,'SCHEMA_NUMBER_MISMATCH')
    add('subnormal_above_zero',{'minimum':0},5e-324)
    add('zero_below_subnormal',{'minimum':5e-324},0,'SCHEMA_NUMBER_MISMATCH')
    add('signed_zero_schema_equality',{'const':0},-0.0)
    add('zero_exclusive_bound',{'exclusiveMinimum':-0.0},0,'SCHEMA_NUMBER_MISMATCH')
    add('inapplicable_keywords',{'type':'string','minimum':100,'properties':{'a':False}},'data')
    add('local_ref',{'$defs':{'integer':{'type':'integer'}},'$ref':'#/$defs/integer'},7)
    add('local_ref_invalid',{'$defs':{'integer':{'type':'integer'}},'$ref':'#/$defs/integer'},'7','SCHEMA_TYPE_MISMATCH')
    add('ref_sibling_assertion',{'$defs':{'number':{'type':'number'}},'$ref':'#/$defs/number','maximum':3},4,'SCHEMA_NUMBER_MISMATCH')
    add('ref_pointer_escaping',{'$defs':{'a/b~c':{'const':'safe'}},'$ref':'#/$defs/a~1b~0c'},'safe')
    add('acyclic_ref_chain',{'$defs':{'first':{'$ref':'#/$defs/last'},'last':{'type':'boolean'}},'$ref':'#/$defs/first'},True)
    add('default_is_not_mutation',{'type':'object','properties':{'a':{'type':'integer','default':7}},'required':['a']},{},'SCHEMA_REQUIRED_FIELD')
    add('annotations_are_data',{'title':'Title','description':'Data','type':'integer','default':'not an assertion'},3)
    add('editor_schema_annotations',{'$schema':'https://json-schema.org/draft/2020-12/schema','title':'Local','properties':{'field':{'type':'string','description':'Doc'}}},{'field':'value'})
    add('custom_validator_not_run',{'type':'integer'},7,validators=['check:sha256:'+'a'*64])
    add('unused_remote_ref',{'$defs':{'unused':{'$ref':'https://invalid.example/schema'}},'type':'integer'},1,'SCHEMA_REMOTE_REFERENCE_FORBIDDEN',False)
    add('file_ref',{'$ref':'file:///private/canary'},1,'SCHEMA_REMOTE_REFERENCE_FORBIDDEN',False)
    add('self_cycle',{'$ref':'#'},1,'SCHEMA_REFERENCE_CYCLE',False)
    add('unused_defs_cycle',{'$defs':{'a':{'$ref':'#/$defs/b'},'b':{'$ref':'#/$defs/a'}},'type':'integer'},1,'SCHEMA_REFERENCE_CYCLE',False)
    add('missing_ref',{'$defs':{},'$ref':'#/$defs/missing'},1,'INVALID_SCHEMA_REFERENCE',False)
    add('malformed_pointer',{'$defs':{'a':{}},'$ref':'#/$defs/a~2'},1,'INVALID_SCHEMA_REFERENCE',False)
    add('unsupported_percent_fragment',{'$defs':{'a b':{}},'$ref':'#/$defs/a%20b'},1,'UNSUPPORTED_SCHEMA_REFERENCE',False)
    for key,value in [('oneOf',[{}]),('allOf',[{}]),('pattern','.*'),('format','uri'),('minProperties',1),('$id','https://invalid.example/root'),('unknownAssertion',True)]:
        add('unsupported_'+key,{'type':'integer',key:value},1,'UNSUPPORTED_SCHEMA_KEYWORD',False)
    add('unused_unsupported_keyword',{'$defs':{'unused':{'format':'uri'}},'type':'integer'},1,'UNSUPPORTED_SCHEMA_KEYWORD',False)
    add('invalid_enum_duplicates',{'enum':[1,1.0]},1,'INVALID_PORTABLE_SCHEMA',False)
    add('invalid_type_duplicates',{'type':['string','string']},'data','INVALID_PORTABLE_SCHEMA',False)
    add('invalid_required_duplicates',{'required':['a','a']},{'a':1},'INVALID_PORTABLE_SCHEMA',False)
    add('invalid_size_boolean',{'minLength':True},'data','INVALID_PORTABLE_SCHEMA',False)
    add('invalid_numeric_bound',{'minimum':'one'},1,'INVALID_PORTABLE_SCHEMA',False)
    add('work_refusal',{'type':'integer'},1,'RESOURCE_LIMIT',False,work=3)
    add('response_refusal',{'type':'integer'},1,'RESOURCE_LIMIT',False,response=32)
    return result


def command(binary,fixture):
    limits=dict(bytes=4096,depth=64,events=1024,key_bytes=1024,scalar_bytes=1048576,work=100000,integer_digits=4096,retained_bytes=1048576,response=65536);limits.update(fixture.get('limits',{}))
    return [str(binary),'schema']+[str(limits[key]) for key in ('bytes','depth','events','key_bytes','scalar_bytes','work','integer_digits','retained_bytes','response')]


def assert_case(test,fixture,exit_code,stdout):
    from jsonschema import Draft202012Validator
    request=fixture['request'];expected=fixture['error']
    if fixture['compare']:
        Draft202012Validator.check_schema(request['schema'])
        independent=Draft202012Validator(request['schema']).is_valid(request['instance'])
        test.assertEqual(independent,expected is None,'Independent schema result differs from authored oracle')
    if expected:
        test.assertEqual(exit_code,2)
        if stdout.strip()=='REJECT\tRESOURCE_LIMIT':test.assertEqual(expected,'RESOURCE_LIMIT');return
        result=json.loads(stdout);error=result.get('schema_error') or result.get('error');test.assertEqual(error['code'],expected);test.assertFalse(result['execution_authorized']);test.assertFalse(result['apply_authorized'])
        return
    test.assertEqual(exit_code,0,stdout);result=json.loads(stdout)
    test.assertEqual(result['portable_assertions'],'PASS');test.assertFalse(result['execution_authorized']);test.assertFalse(result['apply_authorized'])
    test.assertEqual(result['default_application'],'NOT_APPLIED_CFG1_ONLY');test.assertEqual(result['editor_schema'],request['schema'])
    def tagged(value):
        if value is None:return dict(tag='null')
        if type(value) is bool:return dict(tag='bool',value=value)
        if type(value) is int:return dict(tag='int',decimal=str(value))
        if type(value) is float:return dict(tag='f64',bits=struct.pack('>d',value).hex())
        if type(value) is str:return dict(tag='text',value=value)
        if type(value) is list:return dict(tag='list',items=[tagged(item) for item in value])
        return dict(tag='map',entries={key:tagged(item) for key,item in value.items()})
    test.assertEqual(result['instance'],tagged(request['instance']),'Schema assertions must not mutate typed instance identity')
    if fixture['compare']:
        exported=Draft202012Validator(result['editor_schema']);test.assertTrue(exported.is_valid(request['instance']))
    if fixture['name']=='custom_validator_not_run':test.assertEqual(result['required_validators'][0]['status'],'NOT_RUN');test.assertIn('REQUIRED_VALIDATORS_NOT_RUN',result['apply_blockers'])


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--binary',type=Path,required=True);args,rest=parser.parse_known_args();BINARY=args.binary.resolve()
    unittest.main(argv=['schema_oracle',*rest])
