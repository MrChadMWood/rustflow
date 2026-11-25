"""Independent fixed-source byte expectations, not parser-derived offsets."""
import argparse
from pathlib import Path
import subprocess
import unittest

class SpanOracle(unittest.TestCase):
    def test_raw_unicode_indexes_require_source_conversion(self):
        source='é: café\nafter: tail\n'.encode()
        expected=len('é: café\nafter: '.encode())
        for backend in ('yaml-rust2','saphyr'):
            with self.subTest(backend=backend):
                result=subprocess.run([str(BINARY),'raw',backend,'4096','64','1024','1024','1048576','100000'],input=source,capture_output=True,timeout=3)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                rows=[line.split('\t') for line in result.stdout.decode().splitlines()]
                tail=next(row for row in rows if bytes.fromhex(row[1])==b'tail')
                self.assertNotEqual(int(tail[3]),expected,'Negative control no longer exposes raw-index misuse')
                result=subprocess.run([str(BINARY),'source',backend,'4096','64','1024','1024','1048576','100000'],input=source,capture_output=True,timeout=3)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                tail=next(row for row in parse(result.stdout) if row[1]==b'tail'.hex())
                self.assertEqual(int(tail[3]),expected)

    def test_fixed_scalar_byte_ranges_and_values(self):
        for case in cases():
            for backend in ('yaml-rust2','saphyr'):
                with self.subTest(case=case['name'],backend=backend):
                    result=subprocess.run([str(BINARY),'source',backend,'4096','64','1024','1024','1048576','100000'],input=case['source'].encode(),capture_output=True,timeout=3)
                    self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                    assert_case(self,case,backend,parse(result.stdout))


def parse(output):return [line.split('\t') for line in output.decode().splitlines()]


def case(name,pieces):
    source='';expected=[]
    for piece in pieces:
        if isinstance(piece,tuple):
            raw,value,style=piece
            prefix=source.removeprefix('\ufeff').replace('\r\n','\n').replace('\r','\n')
            expected.append(dict(value_hex=value.encode().hex(),style=style,start=len(source.encode()),end=len((source+raw).encode()),
                line=prefix.count('\n')+1,column=len(prefix.rsplit('\n',1)[-1])+1,raw=raw,implicit=raw=='' and style=='Plain'))
            source+=raw
        else:source+=piece
    return dict(name=name,source=source,expected=expected)


def scalar(raw,value=None,style='Plain'):return (raw,raw if value is None else value,style)


def cases():
    return [case('unicode_before_scalar',[scalar('é'),': ',scalar('café'),'\n',scalar('after'),': ',scalar('tail'),'\n']),
        case('double_quoted_escapes',[scalar('key'),': ',scalar('"a\\n\\u2603"','a\n☃','DoubleQuoted'),'\n']),
        case('single_quoted_escape',[scalar('key'),': ',scalar("'a''b'","a'b",'SingleQuoted'),'\n']),
        case('quoted_numeric_text',[scalar('key'),': ',scalar('"001"','001','DoubleQuoted'),'\n']),
        case('literal_strip',[scalar('key'),': ',scalar('|-\n  é\n  beta\n','é\nbeta','Literal'),scalar('after'),': ',scalar('tail'),'\n']),
        case('folded_strip',[scalar('key'),': ',scalar('>-\n  first\n  second\n','first second','Folded'),scalar('after'),': ',scalar('tail'),'\n']),
        case('literal_keep',[scalar('key'),': ',scalar('|+\n  one\n\n','one\n\n','Literal'),scalar('after'),': ',scalar('tail'),'\n']),
        case('quoted_multiline',[scalar('key'),': ',scalar('"first\n  second"','first second','DoubleQuoted'),'\n']),
        case('plain_multiline',[scalar('key'),': ',scalar('first\n  second','first second'),'\n',scalar('after'),': ',scalar('tail'),'\n']),
        case('unicode_comment',['# café ☃\n',scalar('key'),': ',scalar('tail'),' # comment\n']),
        case('trailing_unicode_comment',[scalar('key'),': ',scalar('one'),' # café ☃\n',scalar('after'),': ',scalar('tail'),'\n']),
        case('crlf',[scalar('key'),': ',scalar('"é"','é','DoubleQuoted'),'\r\n',scalar('after'),': ',scalar('tail'),'\r\n']),
        case('cr_only',[scalar('key'),': ',scalar('one'),'\r',scalar('after'),': ',scalar('tail'),'\r']),
        case('bom',['\ufeff',scalar('key'),': ',scalar('tail'),'\n']),
        case('flow_collection',[scalar('key'),': [',scalar('one'),', ',scalar('"two"','two','DoubleQuoted'),', {',scalar('three'),': ',scalar('four'),'}]\n']),
        case('astral_escape',[scalar('key'),': ',scalar('"\\U0001F680"','🚀','DoubleQuoted'),'\n']),
        case('explicit_null',[scalar('key'),': ',scalar('~'),'\n']),
        case('implicit_null',[scalar('key'),':',scalar('','','Plain'),'\n']),
        case('empty_quoted',[scalar('key'),': ',scalar('""','','DoubleQuoted'),'\n']),
        case('embedded_bom',[scalar('key'),': ',scalar('"\\uFEFFtext"','\ufefftext','DoubleQuoted'),'\n']),
        case('empty_block',[scalar('key'),': ',scalar('|-\n','','Literal')]),
        case('combining_unicode',[scalar('key'),': ',scalar('"e\u0301"','e\u0301','DoubleQuoted'),'\n']),
        case('quoted_tab',[scalar('key'),': ',scalar('"a\tb"','a\tb','DoubleQuoted'),'\n']),
        case('plain_eof',[scalar('key'),': ',scalar('tail')]),
        case('bom_directive',['\ufeff%YAML 1.2\n---\n',scalar('key'),': ',scalar('tail'),'\n']),
        case('literal_crlf',[scalar('key'),': ',scalar('|-\r\n  é\r\n  beta\r\n','é\nbeta','Literal'),scalar('after'),': ',scalar('tail'),'\r\n'])]


def assert_case(test,fixture,backend,rows):
    test.assertEqual(len(rows),len(fixture['expected']),rows)
    source=fixture['source'].encode()
    for row,expected in zip(rows,fixture['expected']):
        test.assertEqual(row[0],'SOURCE');test.assertEqual(row[1],expected['value_hex']);test.assertEqual(row[2],expected['style'])
        if expected['implicit']:
            test.assertEqual(row[3:5],['-','-']);test.assertEqual(row[7],'IMPLICIT_NO_TOKEN');continue
        if expected['style'] in ('Literal','Folded'):
            if expected['value_hex']=='':
                test.assertEqual(row[3:5],['-','-']);test.assertEqual(row[7],'BLOCK_EMPTY_UNQUALIFIED');continue
            # The upstream range covers content, not the lexical header. Do not
            # turn a missing capability into an invented full-token SourceMap.
            raw=expected['raw'];first_break=raw.index('\n')+1
            content=raw[first_break:];indent=len(content)-len(content.lstrip(' '))
            start=expected['start']+len(raw[:first_break+indent].encode())
            test.assertEqual(int(row[3]),start,row);test.assertNotEqual(int(row[3]),expected['start'])
            test.assertEqual([int(row[5]),int(row[6])],[expected['line']+1,indent+1],row)
            if backend=='saphyr':
                test.assertEqual(row[7],'BLOCK_PARTIAL_RANGE');test.assertEqual(int(row[4]),expected['end'],row)
                test.assertEqual(source[int(row[3]):int(row[4])],raw[first_break+indent:].encode())
            else:test.assertEqual(row[4],'-');test.assertEqual(row[7],'BLOCK_PARTIAL_START_ONLY')
            continue
        test.assertEqual(int(row[3]),expected['start'],row)
        test.assertEqual([int(row[5]),int(row[6])],[expected['line'],expected['column']],row)
        if backend=='saphyr':
            test.assertEqual(row[7],'CANDIDATE_RANGE');test.assertEqual(int(row[4]),expected['end'],row)
            test.assertEqual(source[int(row[3]):int(row[4])],expected['raw'].encode())
        else:test.assertEqual(row[4],'-');test.assertEqual(row[7],'START_ONLY')

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--binary',type=Path,required=True);args,rest=parser.parse_known_args();BINARY=args.binary.resolve()
    unittest.main(argv=['span_oracle',*rest])
