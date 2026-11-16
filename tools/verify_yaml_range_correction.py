#!/usr/bin/env python3
"""Fail-closed attestation for one explicitly modified external parser package."""
import argparse
import difflib
import hashlib
import json
from pathlib import Path
import os
import subprocess
import tarfile
import tomllib
from dependencies import ROOT,sha,verify_local_sources
from prepare_yaml_range_correction import OLD,NEW
from project import local_path

BASE=ROOT/'qualification/candidates/yaml-parsers'
CANDIDATE=ROOT/'qualification/candidates/yaml-range-correction'


def tree_errors(candidate,proof):
    errors=[];report=json.loads((BASE/'inventory-reviewed.json').read_text())
    package=next(row for row in report['packages'] if row['name']=='saphyr-parser' and row['version']=='0.2.2')
    if proof.get('variant')!='saphyr-parser-0.2.2+rustflow-scalar-range-1' or proof.get('vendor_path')!='vendor/saphyr-parser':return ['CORRECTION_IDENTITY_CHANGED']
    for field,path in [('baseline_inventory',BASE/'inventory-reviewed.json'),('policy',BASE/'policy-reviewed.json')]:
        if proof.get(field)!=str(path.relative_to(ROOT)) or proof.get(field+'_sha256')!=sha(path):errors.append('CORRECTION_REVIEW_INPUT_CHANGED:'+field)
    review=ROOT/'qualification/reviews/LF-T010/range-correction-input-review.md'
    if proof.get('review')!=str(review.relative_to(ROOT)) or proof.get('review_sha256')!=sha(review):errors.append('CORRECTION_REVIEW_CHANGED')
    archive=local_path(ROOT,proof['upstream_archive'])
    if sha(archive)!=package['sha256'] or proof.get('upstream_archive_sha256')!=package['sha256']:return errors+['ORIGINAL_ARCHIVE_CHANGED']
    original={}
    with tarfile.open(archive,'r:gz') as bundle:
        for member in bundle:
            if member.isdir():continue
            path=Path(member.name)
            if not member.isfile() or path.is_absolute() or '..' in path.parts or path.parts[0]!='saphyr-parser-0.2.2':return errors+['ORIGINAL_ARCHIVE_MEMBER_UNSAFE']
            name=str(Path(*path.parts[1:]))
            if name in original:return errors+['ORIGINAL_ARCHIVE_DUPLICATE']
            original[name]=bundle.extractfile(member).read()
    vendor=candidate/'vendor/saphyr-parser'
    if vendor.is_symlink() or (candidate/'vendor').is_symlink():return errors+['CORRECTED_SOURCE_SYMLINK']
    actual={str(path.relative_to(vendor)) for path in vendor.rglob('*') if path.is_file() or path.is_symlink()}
    if actual!=set(original) or set(proof['files'])!=set(original):errors.append('CORRECTED_SOURCE_FILE_SET_CHANGED')
    scanner=original['src/scanner.rs'].decode()
    if scanner.count(OLD)!=1:return errors+['ORIGINAL_PATCH_CONTEXT_CHANGED']
    corrected=scanner.replace(OLD,NEW,1).encode()
    patch=''.join(difflib.unified_diff(scanner.splitlines(True),corrected.decode().splitlines(True),fromfile='a/src/scanner.rs',tofile='b/src/scanner.rs')).encode()
    patch_path=candidate/'scanner-range.patch'
    if proof.get('patch')!='scanner-range.patch' or not patch_path.is_file() or patch_path.is_symlink() or patch_path.read_bytes()!=patch or proof.get('patch_sha256')!=hashlib.sha256(patch).hexdigest():errors.append('EXACT_PATCH_CHANGED')
    for name,data in original.items():
        path=vendor/name;cursor=vendor
        for part in Path(name).parts:
            cursor/=part
            if cursor.is_symlink():errors.append('CORRECTED_SOURCE_SYMLINK:'+name);break
        else:
            expected=corrected if name=='src/scanner.rs' else data
            item=proof['files'].get(name,{})
            if not path.is_file() or path.read_bytes()!=expected or item.get('original_sha256')!=hashlib.sha256(data).hexdigest() or item.get('corrected_sha256')!=hashlib.sha256(expected).hexdigest():errors.append('CORRECTED_SOURCE_CHANGED:'+name)
    if proof.get('modified_files')!=['src/scanner.rs']:errors.append('PATCH_FILE_SCOPE_CHANGED')
    for name,item in proof['owned_adaptations'].items():
        if name not in ('policy.rs','probe.rs','scalar_locations.rs','span_probe.rs'):errors.append('UNREVIEWED_OWNED_ADAPTATION:'+name);continue
        original_path=local_path(ROOT,item['baseline_path']);path=candidate/name
        if original_path!=BASE/name or sha(original_path)!=item['baseline_sha256'] or not path.is_file() or path.is_symlink() or sha(path)!=item['corrected_sha256']:errors.append('OWNED_ADAPTATION_CHANGED:'+name)
    if set(proof['owned_adaptations'])!={'policy.rs','probe.rs','scalar_locations.rs','span_probe.rs'}:errors.append('OWNED_ADAPTATION_SET_CHANGED')
    return errors


def metadata(manifest):
    env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home'))
    return json.loads(subprocess.check_output(['cargo','metadata','--locked','--offline','--format-version','1','--manifest-path',str(manifest)],cwd=ROOT,env=env))


def graph_errors(candidate):
    errors=[];baseline=metadata(BASE/'Cargo.toml');corrected=metadata(candidate/'Cargo.toml')
    def view(meta):
        packages={row['id']:row for row in meta['packages']};nodes={row['id']:row for row in meta['resolve']['nodes']}
        return {(row['name'],row['version']):(row,nodes[identity],sorted((packages[dep]['name'],packages[dep]['version']) for dep in nodes[identity]['dependencies'])) for identity,row in packages.items()}
    before=view(baseline);after=view(corrected)
    if set(before)!=set(after):return ['CORRECTED_DEPENDENCY_GRAPH_CHANGED']
    for key,(package,node,deps) in after.items():
        old,old_node,old_deps=before[key]
        if sorted(node['features'])!=sorted(old_node['features']) or deps!=old_deps:errors.append('CORRECTED_DEPENDENCY_FEATURES_OR_EDGES_CHANGED:'+key[0])
        path=Path(package['manifest_path'])
        if key==('saphyr-parser','0.2.2'):
            if package['source'] is not None or path!=candidate/'vendor/saphyr-parser/Cargo.toml':errors.append('CORRECTED_PACKAGE_SUBSTITUTION_CHANGED')
        elif package['source'] is None:
            if key!=('rustflow-yaml-policy-probe','0.0.0') or path!=candidate/'Cargo.toml':errors.append('UNTRACKED_LOCAL_THIRD_PARTY:'+key[0])
        elif package['source']!=old['source'] or path!=Path(old['manifest_path']):errors.append('OTHER_REGISTRY_PACKAGE_CHANGED:'+key[0])
    lock=tomllib.loads((candidate/'Cargo.lock').read_text());old_lock=tomllib.loads((BASE/'Cargo.lock').read_text())
    old_external={row['name']:row for row in old_lock['package'] if row.get('source') and row['name']!='saphyr-parser'}
    actual_external={row['name']:row for row in lock['package'] if row.get('source')}
    if old_external!=actual_external:errors.append('OTHER_EXTERNAL_LOCK_ENTRIES_CHANGED')
    manifest=tomllib.loads((candidate/'Cargo.toml').read_text())
    if manifest.get('patch')!={'crates-io':{'saphyr-parser':{'path':'vendor/saphyr-parser'}}}:errors.append('UNREVIEWED_PATCH_CONFIGURATION')
    if len(corrected['workspace_members'])!=1:errors.append('THIRD_PARTY_MASQUERADES_AS_WORKSPACE_MEMBER')
    return errors


def check(candidate=CANDIDATE):
    report=json.loads((BASE/'inventory-reviewed.json').read_text());policy=json.loads((BASE/'policy-reviewed.json').read_text())
    errors=verify_local_sources(report,policy,BASE/'Cargo.toml')
    proof=json.loads((candidate/'provenance.json').read_text());errors+=tree_errors(candidate,proof)
    if not errors:errors+=graph_errors(candidate)
    return errors


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    errors=check()
    print(json.dumps(dict(status='BLOCKED' if errors else 'ELIGIBLE_FOR_REVIEWED_CORRECTION_INTERNAL_BUILD',errors=errors,
        variant='saphyr-parser-0.2.2+rustflow-scalar-range-1',upstream_packages_attested=16,product_incorporated=False,advisory_clearance_renewed=False),indent=2))
    return 1 if errors else 0


if __name__=='__main__':raise SystemExit(main())
