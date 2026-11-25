"""Independent YAML scalar expected tags/integers/IEEE bits; not Rust-derived."""
import argparse
from pathlib import Path
import struct
import subprocess
import unittest


def cases():
    result=[]
    def add(name,style,raw,tag=None,payload='',error=None,**limits):result.append(dict(name=name,style=style,raw=raw,tag=tag,payload=payload,error=error,limits=limits))
    for raw in ('','~','null','Null','NULL'):add('null_'+repr(raw),'Plain',raw,'null')
    for raw in ('true','True','TRUE'):add('bool_'+raw,'Plain',raw,'bool','true')
    for raw in ('false','False','FALSE'):add('bool_'+raw,'Plain',raw,'bool','false')
    for raw in ('0','-0','+0','1','42','+42','-42','9007199254740993','18446744073709551616','9'*400,'9'*4000):
        add('decimal_'+str(len(raw))+'_'+raw[:12],'Plain',raw,'int',str(int(raw)))
    for raw,base in (('0xff',16),('0x2a',16),('0x000A',16),('0x'+'f'*64,16),('0o77',8),('0o000',8),('0o77777777777',8)):
        add('radix_'+raw[:16],'Plain',raw,'int',str(int(raw[2:],base)))
    for raw in ('0.0','-0.0','+0.0','1.0','1.','.5','-.5','+.5','1e3','1E-3','1e+3','2.2250738585072014e-308','5e-324','1e-9999','-1e-9999','01.2'):
        add('float_'+raw,'Plain',raw,'f64',struct.pack('>d',float(raw)).hex())
    for style in ('SingleQuoted','DoubleQuoted','Literal','Folded'):
        for raw in ('null','true','1','001','1e9999','2026-10-18','${secret.credential}',''):
            add('text_'+style+'_'+repr(raw),style,raw,'text',raw.encode().hex())
    for raw in ('ordinary','123abc','foo_bar','e\u0301','NaN','inf','-word','two words'):
        add('plain_text_'+raw,'Plain',raw,'text',raw.encode().hex())
    for raw in ('yes','NO','on','off','y','N','TrUe','NulL','2026-10-18','2026-10-18T12:00:00Z'):
        add('ambiguous_'+raw,'Plain',raw,error='YAML_AMBIGUOUS_SCALAR')
    for raw in ('.nan','.NaN','.inf','-.Inf','+.INF','1e9999','-1e9999'):
        add('nonfinite_'+raw,'Plain',raw,error='YAML_NONFINITE_SCALAR')
    for raw in ('01','-01','00'):add('leading_zero_'+raw,'Plain',raw,error='YAML_AMBIGUOUS_NUMERIC')
    for raw in ('0b101','-0x1','+0o7','0Xff','0o8','0xg','0x1.fp2','1_000','1:20','1e','1e--2','1..2'):
        add('unsupported_'+raw,'Plain',raw,error='YAML_UNSUPPORTED_NUMERIC')
    add('digit_exact','Plain','999','int','999',integer_digits=3)
    add('digit_over','Plain','1000',error='RESOURCE_LIMIT',integer_digits=3)
    add('radix_growth_over','Plain','0xffff',error='RESOURCE_LIMIT',integer_digits=3)
    add('radix_output_over','Plain','0xffff',error='RESOURCE_LIMIT',bytes=4)
    add('text_byte_exact','DoubleQuoted','é','text','c3a9',bytes=2)
    add('text_byte_over','DoubleQuoted','é',error='RESOURCE_LIMIT',bytes=1)
    add('work_over','Plain','123',error='RESOURCE_LIMIT',work=1)
    add('radix_work_over','Plain','0x'+'f'*64,error='RESOURCE_LIMIT',work=600)
    return result


def command(binary,fixture):
    limits=dict(input_bytes=4096,integer_digits=4096,bytes=1048576,work=100000);limits.update(fixture.get('limits',{}))
    return [str(binary),'scalar',fixture['style']]+[str(limits[key]) for key in ('input_bytes','integer_digits','bytes','work')]


def assert_case(test,fixture,exit_code,stdout):
    if fixture['error']:
        test.assertEqual(exit_code,2);test.assertEqual(stdout.strip(),'REJECT\t'+fixture['error'])
    else:
        test.assertEqual(exit_code,0,stdout);test.assertEqual(stdout.rstrip('\n').split('\t'),['VALUE',fixture['tag'],fixture['payload']])


def value_record(tag,payload):
    if tag=='null':return dict(tag='null')
    if tag=='bool':return dict(tag='bool',value=payload=='true')
    if tag=='int':return dict(tag='int',decimal=payload)
    if tag=='f64':return dict(tag='f64',bits=payload)
    return dict(tag='text',value=bytes.fromhex(payload).decode())


def documents():
    text=lambda value:('text',value.encode().hex())
    fixtures=[]
    def add(name,source,values=None,error=None,**limits):fixtures.append(dict(name=name,source=source,values=values,error=error,limits=limits))
    for name,raw,value in [('plain_null','null',('null','')),('implicit_null','',('null','')),('quoted_null','"null"',text('null')),
        ('boolean','true',('bool','true')),('negative_zero','-0.0',('f64','8000000000000000')),('hex_integer','0x2a',('int','42')),
        ('big_integer','9'*400,('int','9'*400)),('very_big_integer','9'*4000,('int','9'*4000)),('quoted_numeric','"001"',text('001')),
        ('literal_text','|-\n  null',text('null')),('folded_text','>-\n  first\n  second',text('first second')),
        ('literal_reference','"${parameter.x}"',text('${parameter.x}'))]:
        add(name,'value: '+raw+'\n',[('KEY',*text('value')),('VALUE',*value)])
    add('two_fields','first: true\nsecond: 0o77\n',[('KEY',*text('first')),('VALUE','bool','true'),('KEY',*text('second')),('VALUE','int','63')])
    add('numeric_key_is_not_text','0x10: safe\n',error='YAML_STRING_KEY_REQUIRED')
    add('quoted_numeric_key_is_text','"0x10": safe\n',[('KEY',*text('0x10')),('VALUE',*text('safe'))])
    add('unsupported_atomic','value: 1_000\n',error='YAML_UNSUPPORTED_NUMERIC')
    add('leading_zero_atomic','value: 01\n',error='YAML_AMBIGUOUS_NUMERIC')
    add('shared_output_bytes','a: ab\nb: cd\n',error='RESOURCE_LIMIT',typing_bytes=5)
    add('exact_digit_bound','value: 999\n',[('KEY',*text('value')),('VALUE','int','999')],integer_digits=3)
    add('digit_over','value: 1000\n',error='RESOURCE_LIMIT',integer_digits=3)
    return fixtures


def document_command(binary,fixture):
    limits=dict(input_bytes=4096,depth=64,events=1024,key_bytes=1024,scalar_bytes=1048576,work=100000,integer_digits=4096,typing_bytes=1048576);limits.update(fixture.get('limits',{}))
    return [str(binary),'yaml']+[str(limits[key]) for key in ('input_bytes','depth','events','key_bytes','scalar_bytes','work','integer_digits','typing_bytes')]


def assert_document(test,fixture,exit_code,stdout):
    if fixture['error']:
        test.assertEqual(exit_code,2);test.assertEqual(stdout.strip(),'REJECT\t'+fixture['error']);return
    test.assertEqual(exit_code,0,stdout)
    rows=[row.split('\t') for row in stdout.splitlines()]
    test.assertEqual([tuple(row[1:4]) for row in rows],fixture['values'])
    test.assertTrue(all(row[0]=='TYPED' for row in rows))


class TypedScalarOracle(unittest.TestCase):
    def test_independent_scalar_corpus(self):
        for fixture in cases():
            with self.subTest(case=fixture['name']):
                result=subprocess.run(command(BINARY,fixture),input=fixture['raw'].encode(),capture_output=True,timeout=3)
                assert_case(self,fixture,result.returncode,result.stdout.decode())

    def test_actual_yaml_scalar_role_and_atomic_output(self):
        for fixture in documents():
            with self.subTest(case=fixture['name']):
                result=subprocess.run(document_command(BINARY,fixture),input=fixture['source'].encode(),capture_output=True,timeout=3)
                assert_document(self,fixture,result.returncode,result.stdout.decode())


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--binary',type=Path,required=True);args,rest=parser.parse_known_args();BINARY=args.binary.resolve()
    unittest.main(argv=['typed_scalar_oracle',*rest])
