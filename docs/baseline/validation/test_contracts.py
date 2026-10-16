"""E0 checks for design schemas, candidate DDL and restricted reference codec.
These do not establish runtime/SQLite durability/native interoperability.
"""
import copy,json,sqlite3,unittest
from pathlib import Path
import reference_codec as rc
ROOT=Path(__file__).resolve().parents[1]
try:import jsonschema
except ImportError:jsonschema=None
class CodecContracts(unittest.TestCase):
    def test_exact_null_canonical(self):self.assertEqual(rc.canonical({'tag':'null'}),b'{"tag":"null"}')
    def test_utf16_order_not_codepoint(self):
        self.assertEqual(rc.canonical({'\ue000':1,'\U00010000':2}),'{"\U00010000":2,"\ue000":1}'.encode())
    def test_domain_separation(self):self.assertNotEqual(rc.content_id('result',{'tag':'null'}),rc.content_id('definition',{'tag':'null'}))
    def test_semantic_null_valid(self):self.assertTrue(rc.validate_value({'tag':'null'}))
    def test_present_null_not_missing(self):self.assertNotEqual(rc.canonical({'presence':'PRESENT','value':{'tag':'null'}}),rc.canonical({'presence':'ABSENT'}))
    def test_invalid_values_reject(self):
        for value in [{'tag':'int','decimal':'-0'},{'tag':'int','decimal':'01'},{'tag':'bool','value':1},
                      {'tag':'f64','bits':'7ff0000000000000'},{'tag':'f64','bits':'7ff8000000000001'},
                      {'tag':'null','value':None},{'tag':'bytes','base64url':'Zh'},
                      {'tag':'text','value':'\ud800'}]:
            with self.subTest(value=repr(value)):self.assertFalse(rc.validate_value(value))
    def test_negative_zero_and_typed_number_distinct(self):
        a={'tag':'f64','bits':'8000000000000000'};b={'tag':'f64','bits':'0000000000000000'};c={'tag':'int','decimal':'0'}
        self.assertTrue(rc.validate_value(a));self.assertEqual(len({rc.content_id('result',x) for x in [a,b,c]}),3)
    def test_duplicate_json_reject(self):
        with self.assertRaises(ValueError):rc.strict_loads(b'{"x":1,"x":2}')
    def test_structural_float_reject(self):
        with self.assertRaises(ValueError):rc.strict_loads(b'{"x":1.1}')
    def test_nonfinite_json_reject(self):
        with self.assertRaises(ValueError):rc.strict_loads(b'{"x":NaN}')
    def test_nfc_collision_reject(self):
        with self.assertRaises(ValueError):rc.normalized_identifiers(['\u00e9','e\u0301'])
    def test_valid_data_text_not_normalized(self):self.assertNotEqual(rc.canonical({'tag':'text','value':'\u00e9'}),rc.canonical({'tag':'text','value':'e\u0301'}))
    def test_lfar_roundtrip_and_seal(self):
        raw=rc.pack_fixture({'format':'LFAR/1','members':[{'size_bytes':'3','digest':'sha256:'+rc.sha256(b'abc')}]},[b'abc'])
        manifest,members=rc.unpack_fixture(raw);self.assertEqual(members,[b'abc']);self.assertEqual(manifest['format'],'LFAR/1')
    def test_lfar_trailing_and_truncation_reject(self):
        raw=rc.pack_fixture({'format':'LFAR/1','members':[]},[])
        for bad in [raw+b'x',raw[:-1],b'PK\x03\x04'+raw[4:]]:
            with self.subTest(size=len(bad)):
                with self.assertRaises(ValueError):rc.unpack_fixture(bad)
    def test_lfar_changed_payload_reject(self):
        raw=rc.pack_fixture({'format':'LFAR/1','members':[{'size_bytes':'3','digest':'sha256:'+rc.sha256(b'abc')}]},[b'abc'])
        i=raw.index(b'abc');bad=raw[:i]+b'X'+raw[i+1:]
        with self.assertRaises(ValueError):rc.unpack_fixture(bad)
    def test_lfar_declared_limit_reject(self):
        with self.assertRaises(ValueError):rc.unpack_fixture(b'LFAR1\r\n\x1a'+(2**64-1).to_bytes(8,'big'))
    def test_retained_identity_vectors(self):
        for vector in json.loads((ROOT/'examples/identity-vectors.json').read_text())['vectors']:
            with self.subTest(vector=vector['name']):
                self.assertEqual(rc.canonical(vector['input']).hex(),vector['canonical_utf8_hex'])
                self.assertEqual(rc.content_id(vector['domain'],vector['input']),vector['content_id'])
                self.assertEqual('sha256:'+rc.sha256(bytes.fromhex(vector['preimage_hex'])),vector['content_id'].split(':',1)[1])
    def test_retained_lfar_framing_fixture(self):
        manifest,members=rc.unpack_fixture((ROOT/'examples/empty-framing.fixture.lfar').read_bytes())
        self.assertEqual(manifest,json.loads((ROOT/'examples/archive-manifest.fixture.json').read_text()))
        self.assertEqual(members,[])
class SchemaContracts(unittest.TestCase):
    @unittest.skipUnless(jsonschema,'Optional jsonschema package unavailable; no schema-validation pass claim.')
    def test_meta_and_shape_fixtures(self):
        for p in (ROOT/'schemas').glob('*.schema.json'):
            with self.subTest(schema=p.name):jsonschema.Draft202012Validator.check_schema(json.loads(p.read_text()))
        for f in json.loads((ROOT/'examples/schema-fixtures.json').read_text())['fixtures']:
            with self.subTest(fixture=f['path']):jsonschema.Draft202012Validator(json.loads((ROOT/f['schema']).read_text())).validate(json.loads((ROOT/f['path']).read_text()))
    @unittest.skipUnless(jsonschema,'Optional jsonschema unavailable.')
    def test_unknown_record_field_reject(self):
        data=json.loads((ROOT/'examples/result-record.fixture.json').read_text());data['unexpected']=True
        self.assertFalse(jsonschema.Draft202012Validator(json.loads((ROOT/'schemas/records.schema.json').read_text())).is_valid(data))
    @unittest.skipUnless(jsonschema,'Optional jsonschema unavailable.')
    def test_missing_worker_binding_reject(self):
        data=json.loads((ROOT/'examples/worker-envelope.fixture.json').read_text());del data['incarnation']
        self.assertFalse(jsonschema.Draft202012Validator(json.loads((ROOT/'schemas/worker-envelope.schema.json').read_text())).is_valid(data))
    def test_worker_message_payload_names(self):
        contracts=json.loads((ROOT/'schemas/message-payload-contracts.json').read_text())['messages']
        fixture=json.loads((ROOT/'examples/worker-envelope.fixture.json').read_text())
        self.assertEqual(set(fixture['payload']['entries']),set(contracts[fixture['type']]['required']))
    def test_candidate_ddl_syntax_without_wal(self):
        with sqlite3.connect(':memory:') as c:
            c.executescript((ROOT/'schemas/sqlite_candidate.sql').read_text())
            self.assertEqual(c.execute('pragma foreign_keys').fetchone()[0],1)
            self.assertNotEqual(c.execute('pragma journal_mode').fetchone()[0],'wal')
            self.assertEqual(c.execute("select count(*) from sqlite_master where type='table'").fetchone()[0],22)
    def test_candidate_ddl_reject_negative_generation(self):
        with sqlite3.connect(':memory:') as c:
            c.executescript((ROOT/'schemas/sqlite_candidate.sql').read_text())
            with self.assertRaises(sqlite3.IntegrityError):
                c.execute("insert into workspace_header values ('w','i',-1,'ACTIVE',NULL,0,'p')")
if __name__=='__main__':unittest.main()
