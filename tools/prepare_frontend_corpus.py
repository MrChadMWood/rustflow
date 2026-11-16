#!/usr/bin/env python3
"""Create-only, source-bound export of existing independent frontend oracles."""
import importlib.util
import json
import sys
import argparse
from dependencies import ROOT,sha


def load(name):
    path=ROOT/'qualification/candidates/yaml-parsers'/(name+'.py')
    spec=importlib.util.spec_from_file_location(name,path);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--scalars-only',action='store_true');args=parser.parse_args()
    if args.scalars_only:
        original=ROOT/'tests/fixtures/yaml/public-conformance-v1.json';out=original.with_name('public-scalars-v1.json')
        if out.exists():raise SystemExit('Select a new immutable scalar fixture revision')
        record=dict(schema_version=1,scope='EXACT_PRODUCT_SCALAR_COMPONENT_ORACLE_NOT_PUBLIC_COMMAND',source_manifest=str(original.relative_to(ROOT)),source_manifest_sha256=sha(original),scalars=json.loads(original.read_text())['scalars'])
        with out.open('x') as stream:json.dump(record,stream,ensure_ascii=False,indent=2);stream.write('\n')
        print(json.dumps(dict(path=str(out.relative_to(ROOT)),sha256=sha(out),scalars=len(record['scalars']),product_qualified=False)));return
    out=ROOT/'tests/fixtures/yaml/public-conformance-v1.json'
    if out.exists():raise SystemExit('Select a new immutable corpus revision; never overwrite')
    sys.path.insert(0,str(ROOT/'qualification/candidates/yaml-parsers'))
    typed=load('typed_scalar_oracle');schema=load('schema_oracle');document=load('document_oracle');lexical=load('lexical_oracle')
    names=['typed_scalar_oracle','schema_oracle','document_oracle','lexical_oracle','span_oracle']
    sources={str((ROOT/'qualification/candidates/yaml-parsers'/(name+'.py')).relative_to(ROOT)):sha(ROOT/'qualification/candidates/yaml-parsers'/(name+'.py')) for name in names}
    record=dict(schema_version=1,scope='INDEPENDENT_PUBLISHED_EXPECTATIONS_NOT_RUNTIME_QUALIFICATION',source_files=sources,scalars=typed.cases(),typed_documents=typed.documents(),schemas=schema.cases(),documents=document.cases(),lexical=lexical.cases(),amendments={'unsupported_percent_fragment':dict(original_error='UNSUPPORTED_SCHEMA_REFERENCE',product_error=None,compare=True,authority='docs/formats/portable-schema-local-refs-candidate-2.md')})
    out.parent.mkdir(exist_ok=True)
    with out.open('x') as stream:json.dump(record,stream,ensure_ascii=False,indent=2);stream.write('\n')
    print(json.dumps(dict(path=str(out.relative_to(ROOT)),sha256=sha(out),counts={key:len(record[key]) for key in ('scalars','typed_documents','schemas','documents','lexical')},product_qualified=False)))


if __name__=='__main__':main()
