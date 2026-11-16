"""Real copied-source mutations must fail the local-third-party correction gate."""
import importlib
import json
from pathlib import Path
import shutil
import os
import subprocess
import sys
import tempfile
import unittest


def verifier():
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    try:return importlib.import_module('verify_yaml_range_correction')
    finally:sys.path.pop(0)


class YamlRangeAttestation(unittest.TestCase):
    def setUp(self):
        self.gate=verifier();temp=tempfile.TemporaryDirectory(prefix='yaml-attestation-',dir=self.gate.ROOT/'target');self.addCleanup(temp.cleanup)
        self.copy=Path(temp.name)/'candidate';shutil.copytree(self.gate.CANDIDATE,self.copy)
        self.proof=json.loads((self.copy/'provenance.json').read_text())

    def test_exact_original_archive_and_reviewed_delta_admit_internal_build_only(self):
        self.assertEqual(self.gate.tree_errors(self.copy,self.proof),[])
        self.assertFalse(self.proof['product_incorporated'])

    def test_extra_source_file_cannot_masquerade_as_owned_or_hash_attested(self):
        path=self.copy/'vendor/saphyr-parser/src/unreviewed.rs';path.write_text('pub fn unreviewed() {}\n')
        self.proof['files']['src/unreviewed.rs']={'original_sha256':self.gate.sha(path),'corrected_sha256':self.gate.sha(path)}
        self.assertIn('CORRECTED_SOURCE_FILE_SET_CHANGED',self.gate.tree_errors(self.copy,self.proof))

    def test_modified_parser_cannot_self_reseal_with_new_provenance_hash(self):
        path=self.copy/'vendor/saphyr-parser/src/parser.rs';path.write_bytes(path.read_bytes()+b'\n// unreviewed delta\n')
        self.proof['files']['src/parser.rs']['corrected_sha256']=self.gate.sha(path)
        self.assertIn('CORRECTED_SOURCE_CHANGED:src/parser.rs',self.gate.tree_errors(self.copy,self.proof))

    def test_missing_upstream_license_blocks_correction(self):
        (self.copy/'vendor/saphyr-parser/LICENSE').unlink()
        self.assertIn('CORRECTED_SOURCE_CHANGED:LICENSE',self.gate.tree_errors(self.copy,self.proof))

    def test_parser_source_symlink_is_not_an_exact_source_copy(self):
        path=self.copy/'vendor/saphyr-parser/src/parser.rs';path.unlink();path.symlink_to(self.gate.CANDIDATE/'vendor/saphyr-parser/src/parser.rs')
        self.assertIn('CORRECTED_SOURCE_SYMLINK:src/parser.rs',self.gate.tree_errors(self.copy,self.proof))

    def test_owned_adapter_change_and_patch_change_cannot_bypass_review(self):
        path=self.copy/'scalar_locations.rs';path.write_bytes(path.read_bytes()+b'\n// changed adapter\n')
        self.assertIn('OWNED_ADAPTATION_CHANGED:scalar_locations.rs',self.gate.tree_errors(self.copy,self.proof))
        (self.copy/'scanner-range.patch').write_text('unreviewed patch')
        self.assertIn('EXACT_PATCH_CHANGED',self.gate.tree_errors(self.copy,self.proof))

    def test_untracked_path_dependency_cannot_disappear_from_external_graph(self):
        foreign=self.copy/'foreign';foreign.mkdir();(foreign/'Cargo.toml').write_text('[package]\nname="foreign-hidden"\nversion="0.0.0"\nedition="2024"\n[lib]\npath="lib.rs"\n')
        (foreign/'lib.rs').write_text('pub fn hidden() {}\n')
        manifest=self.copy/'Cargo.toml';manifest.write_text(manifest.read_text().replace('[dependencies]','[dependencies]\nforeign-hidden = { path = "foreign" }',1))
        result=subprocess.run(['cargo','generate-lockfile','--offline','--manifest-path',str(manifest)],env=dict(os.environ,CARGO_HOME=str(self.gate.ROOT/'.cargo-home')),capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('CORRECTED_DEPENDENCY_GRAPH_CHANGED',self.gate.graph_errors(self.copy))
