"""Independent full-lexeme assertions; run against baseline first, then corrected candidate."""
import argparse
from pathlib import Path
import subprocess
import unittest
import span_oracle


def cases():
    scalar=span_oracle.scalar;case=span_oracle.case
    return span_oracle.cases()+[
        case('block_header_comment',[scalar('key'),': ',scalar('|- # header\n  first\n','first','Literal')]),
        case('block_explicit_indent',[scalar('key'),': ',scalar('|2-\n  first\n','first','Literal')]),
        case('block_reversed_indicators',[scalar('key'),': ',scalar('|-2\n  first\n','first','Literal')]),
        case('block_eof_no_break',[scalar('key'),': ',scalar('|-\n  end','end','Literal')]),
        case('block_clip',[scalar('key'),': ',scalar('|\n  line\n','line\n','Literal')]),
        case('folded_keep',[scalar('key'),': ',scalar('>+\n  first\n  second\n\n','first second\n\n','Folded')]),
        case('leading_blank_block',[scalar('key'),': ',scalar('|-\n\n  line\n','\nline','Literal')]),
        case('empty_clip_block',[scalar('key'),': ',scalar('|\n','\n','Literal')]),
        case('empty_folded_block',[scalar('key'),': ',scalar('>-\n','','Folded')]),
        case('empty_block_followed_by_field',[scalar('key'),': ',scalar('|-\n','','Literal'),scalar('after'),': ',scalar('tail'),'\n']),
        # This range contract includes scanner-consumed boundary indentation;
        # it ends before the next field's first character, not at decoded text.
        case('nested_boundary_indent',[scalar('parent'),':\n  ',scalar('key'),': ',scalar('|-\n    one\n  ','one','Literal'),scalar('after'),': ',scalar('tail'),'\n']),
        case('sequence_block_values',[scalar('key'),':\n  - ',scalar('|-\n    one\n  ','one','Literal'),'- ',scalar('>-\n    two\n','two','Folded')]),
        case('block_body_unicode_comment',[scalar('key'),': ',scalar('|- # café\n  ☃\n','☃','Literal')]),
        case('block_followed_by_comment',[scalar('key'),': ',scalar('|-\n  one\n','one','Literal'),'# after\n',scalar('after'),': ',scalar('tail'),'\n'])]


def assert_full(test,fixture,rows):
    test.assertEqual(len(rows),len(fixture['expected']),rows)
    original=fixture['source'].encode()
    for row,expected in zip(rows,fixture['expected']):
        test.assertEqual(row[0],'SOURCE');test.assertEqual(row[1],expected['value_hex']);test.assertEqual(row[2],expected['style'])
        if expected['implicit']:
            test.assertEqual(row[3:5],['-','-']);test.assertEqual(row[7],'IMPLICIT_NO_TOKEN');continue
        test.assertEqual(row[7],'CANDIDATE_RANGE',row)
        test.assertEqual([int(row[3]),int(row[4])],[expected['start'],expected['end']],row)
        test.assertEqual([int(row[5]),int(row[6])],[expected['line'],expected['column']],row)
        test.assertEqual(original[int(row[3]):int(row[4])],expected['raw'].encode())


class LexicalOracle(unittest.TestCase):
    def test_nonempty_block_range_includes_header(self):
        fixture=next(case for case in span_oracle.cases() if case['name']=='literal_strip')
        result=subprocess.run([str(BINARY),'source','saphyr','4096','64','1024','1024','1048576','100000'],input=fixture['source'].encode(),capture_output=True,timeout=3)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        assert_full(self,fixture,span_oracle.parse(result.stdout))

    def test_full_lexical_source_corpus(self):
        for fixture in cases():
            with self.subTest(case=fixture['name']):
                result=subprocess.run([str(BINARY),'source','saphyr','4096','64','1024','1024','1048576','100000'],input=fixture['source'].encode(),capture_output=True,timeout=3)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                assert_full(self,fixture,span_oracle.parse(result.stdout))


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--binary',type=Path,required=True);args,rest=parser.parse_known_args();BINARY=args.binary.resolve()
    unittest.main(argv=['lexical_oracle',*rest])
