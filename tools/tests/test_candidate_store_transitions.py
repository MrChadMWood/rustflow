"""Matched retained native readers create real predecessor stores; no migration."""
import hashlib
import json
import os
import shutil
from pathlib import Path
import subprocess
import unittest

import test_store_cli as stores
from current_cli import build_current_cli
from historical_inputs import packet_member, pinned_packet_json, provisioned_path
from store_fixtures import database

ROOT=Path(__file__).resolve().parents[2]
MATRIX=ROOT/'docs/formats/candidate-store-transitions-v1.json'
# Receipt bytes from the reviewed 6de1434f cut. A receipt authenticates
# its recorded executable; the supplied packet cannot choose both hashes.
RECEIPT_PINS = {
    'named-multi-file-slots': '7deb36b7fbb3956cefd1927a7987f4ae26f1d4f7ab49ebb0b06152daf13bb2b4',
    'optional-scalar': '112be2d97476cbdc31d5452a8cc6c9f3ba52dde37a1ed53c174ea385207de3e4',
    'named-scalar': 'bc98c9182a7c62d094abd647d427974e5ed1e82e756938476dc9a54f0e117efe',
    'sdk-bundle-single-port': '3362db2646c48e0d4737e36d7db9eeea4ad44fb759ac23ac09424af3cc0024e9',
    'shared-slots-single-file': '5093de64359f7cfa5c3bf056e9b70478ec910497212766db1d0ea889a6ba30ea',
}


class CandidateStoreTransitions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []
        cls.binary = build_current_cli(ROOT)

    setUp=stores.NativeStore.setUp
    argv=stores.NativeStore.argv
    observe=stores.NativeStore.observe

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_STORE_TRANSITION_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:
                json.dump(dict(scope='MATCHED_CANDIDATE_READER_TRANSITIONS',observations=cls.observations),stream,indent=2)
                stream.write('\n')

    def invoke(self,binary,operation):
        argv=self.argv(operation);argv[0]=str(binary)
        result=subprocess.run(argv,cwd=self.temp.name,capture_output=True,text=True,timeout=15)
        output=json.loads(result.stdout)
        self.observe('candidate_reader_command',reader=str(binary),operation=operation,exit_code=result.returncode,output=output)
        return result,output

    def test_current_candidate_reopens_and_replays_same_initialization(self):
        created,first=self.invoke(self.binary,'init')
        self.assertEqual(created.returncode,0,created.stdout+created.stderr)
        replayed,replay=self.invoke(self.binary,'init')
        self.assertEqual(replayed.returncode,0,replayed.stdout+replayed.stderr)
        self.assertEqual(first,replay)
        inspected,current=self.invoke(self.binary,'inspect')
        self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)
        self.assertEqual(first['data']['workspace_id'],current['data']['workspace_id'])
        header=json.loads((self.workspace/'format.json').read_bytes()[5:])
        self.assertEqual(header['ddl_source_digest'],'sha256:'+json.loads(MATRIX.read_text())['current_ddl_source_sha256'])
        with database(self.workspace/'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT schema_digest FROM schema_info').fetchone()[0],header['schema_digest'])

    def test_unknown_digest_refuses_read_and_write_without_mutation(self):
        created,_=self.invoke(self.binary,'init');self.assertEqual(created.returncode,0,created.stderr)
        with database(self.workspace/'metadata.sqlite') as connection:
            connection.execute('UPDATE schema_info SET schema_digest=?',('sha256:'+'f'*64,))
        before={path.name:path.read_bytes() for path in self.workspace.iterdir() if path.is_file()}
        for operation in ('inspect','init'):
            rejected,output=self.invoke(self.binary,operation)
            self.assertNotEqual(rejected.returncode,0)
            self.assertEqual(output['error']['code'],'UNSUPPORTED_STORE_SCHEMA')
            after={path.name:path.read_bytes() for path in self.workspace.iterdir() if path.is_file()}
            self.assertEqual({name:after[name] for name in before},before)
            self.assertLessEqual(set(after)-set(before),{'metadata.sqlite-wal','metadata.sqlite-shm'})
            self.assertEqual(after.get('metadata.sqlite-wal',b''),b'')

    def test_retained_native_readers_create_stores_current_reader_refuses_without_mutation(self):
        packet_root = provisioned_path('RUSTFLOW_CANDIDATE_TRANSITION_PACKETS', directory=True)
        matrix=json.loads(MATRIX.read_text())
        self.assertEqual(hashlib.sha256((ROOT/'crates/flow-store/src/schema.sql').read_bytes()).hexdigest(),matrix['current_ddl_source_sha256'])
        candidates = matrix['retained_candidates']
        self.assertCountEqual([candidate['name'] for candidate in candidates], RECEIPT_PINS.keys())
        receipts = {candidate['name']: pinned_packet_json(
            packet_root, candidate['reader_receipt'], RECEIPT_PINS[candidate['name']],
        ) for candidate in candidates}
        for candidate in candidates:
            with self.subTest(candidate=candidate['name']):
                self.workspace=Path(self.temp.name)/candidate['name']
                sql=(ROOT/candidate['sql_source']).read_text()
                if candidate['sql_reconstruction']=='SINGLE_RESULT_CHECK':
                    sql=sql.replace('CHECK(length(CAST(output_name AS BLOB)) BETWEEN 1 AND 1024)',"CHECK(output_name='result')")
                else:self.assertEqual(candidate['sql_reconstruction'],'EXACT')
                self.assertEqual(hashlib.sha256(sql.encode()).hexdigest(),candidate['schema_sha256'])
                receipt=receipts[candidate['name']]
                self.assertTrue(receipt['checks_passed'])
                artifact=next(item for item in receipt['binaries'] if item['name']=='flow')
                archived=packet_member(packet_root, artifact['path'])
                # Archives intentionally remain non-executable and immutable;
                # run a verified private copy in this disposable fixture.
                reader=Path(self.temp.name)/('reader-'+candidate['name'])
                shutil.copyfile(archived,reader)
                self.assertEqual(reader.stat().st_size,artifact['size_bytes'])
                with reader.open('rb') as stream:
                    self.assertEqual(hashlib.file_digest(stream,'sha256').hexdigest(),artifact['sha256'])
                reader.chmod(0o700)
                initialized,initial=self.invoke(reader,'init')
                self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
                with database(self.workspace/'metadata.sqlite') as connection:
                    digest=connection.execute('SELECT schema_digest FROM schema_info').fetchone()[0]
                self.assertEqual(digest,'sha256:'+candidate['schema_sha256'])
                inspected,original=self.invoke(reader,'inspect')
                self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)
                before={path.name:path.read_bytes() for path in self.workspace.iterdir() if path.is_file()}
                for operation in ('inspect','init'):
                    rejected,output=self.invoke(self.binary,operation)
                    self.assertNotEqual(rejected.returncode,0)
                    self.assertEqual(output['error']['code'],'UNSUPPORTED_FORMAT')
                    after={path.name:path.read_bytes() for path in self.workspace.iterdir() if path.is_file()}
                    self.assertEqual({name:after[name] for name in before},before)
                    self.assertLessEqual(set(after)-set(before),{'metadata.sqlite-wal','metadata.sqlite-shm'})
                    self.assertEqual(after.get('metadata.sqlite-wal',b''),b'')
                reopened,result=self.invoke(reader,'inspect')
                self.assertEqual(reopened.returncode,0,reopened.stdout+reopened.stderr)
                for field in ('workspace_id','head_acceptance','last_sequence','record_count'):
                    self.assertEqual(result['data'][field],original['data'][field])
                self.observe('matched_candidate_transition',candidate=candidate['name'],schema_digest=digest,
                    reader_sha256=artifact['sha256'],old_reader_reopens=True,stored_files_unchanged=True)
