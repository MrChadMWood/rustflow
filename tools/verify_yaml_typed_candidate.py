#!/usr/bin/env python3
"""Attest the owned scalar successor without weakening original third-party checks."""
import argparse
import json
from pathlib import Path
import tomllib
from dependencies import ROOT,sha
from verify_yaml_range_correction import CANDIDATE as ANCESTOR,check as ancestor_check,metadata

CANDIDATE=ROOT/'qualification/candidates/yaml-typed-scalars'


def check():
    errors=ancestor_check();proof=json.loads((CANDIDATE/'ancestry.json').read_text())
    if proof.get('range_ancestor')!=str(ANCESTOR.relative_to(ROOT)) or proof.get('range_provenance_sha256')!=sha(ANCESTOR/'provenance.json'):errors.append('TYPED_ANCESTRY_CHANGED')
    if set(proof.get('inherited_files',{}))!={'policy.rs','scalar_locations.rs','probe.rs','span_probe.rs'}:errors.append('TYPED_INHERITED_FILE_SET_CHANGED')
    for name,item in proof.get('inherited_files',{}).items():
        if name not in ('policy.rs','scalar_locations.rs','probe.rs','span_probe.rs'):continue
        path=CANDIDATE/name
        if sha(ANCESTOR/name)!=item['ancestor_sha256'] or path.is_symlink() or sha(path)!=item['typed_sha256']:errors.append('TYPED_INHERITED_SOURCE_CHANGED:'+name)
    if errors:return errors
    before=metadata(ANCESTOR/'Cargo.toml');after=metadata(CANDIDATE/'Cargo.toml')
    def view(meta):
        packages={row['id']:row for row in meta['packages']};nodes={row['id']:row for row in meta['resolve']['nodes']}
        return {(row['name'],row['version']):(row,nodes[identity],sorted((packages[dep]['name'],packages[dep]['version']) for dep in nodes[identity]['dependencies'])) for identity,row in packages.items()}
    previous=view(before);current=view(after)
    if set(previous)!=set(current):return ['TYPED_DEPENDENCY_GRAPH_CHANGED']
    for key,(package,node,deps) in current.items():
        old,old_node,old_deps=previous[key]
        if node['features']!=old_node['features'] or deps!=old_deps:errors.append('TYPED_DEPENDENCY_FEATURES_OR_EDGES_CHANGED:'+key[0])
        if key==('rustflow-yaml-policy-probe','0.0.0'):
            if Path(package['manifest_path'])!=CANDIDATE/'Cargo.toml' or package['source'] is not None:errors.append('TYPED_OWNED_PACKAGE_CHANGED')
        elif Path(package['manifest_path'])!=Path(old['manifest_path']) or package['source']!=old['source']:errors.append('TYPED_FOREIGN_SOURCE_CHANGED:'+key[0])
    old_lock=tomllib.loads((ANCESTOR/'Cargo.lock').read_text());lock=tomllib.loads((CANDIDATE/'Cargo.lock').read_text())
    if old_lock['package']!=lock['package']:errors.append('TYPED_LOCK_PACKAGES_CHANGED')
    if len(after['workspace_members'])!=1:errors.append('TYPED_UNREVIEWED_WORKSPACE_MEMBER')
    return errors


def main():
    argparse.ArgumentParser(description=__doc__).parse_args();errors=check()
    print(json.dumps(dict(status='BLOCKED' if errors else 'ELIGIBLE_FOR_OWNED_TYPED_SCALAR_INTERNAL_BUILD',errors=errors,upstream_packages_attested=16,product_incorporated=False,advisory_clearance_renewed=False),indent=2))
    return 1 if errors else 0


if __name__=='__main__':raise SystemExit(main())
