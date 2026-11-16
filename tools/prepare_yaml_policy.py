#!/usr/bin/env python3
"""Create a narrowly reviewed candidate policy; never amend the product policy."""
import json
from pathlib import Path
from dependencies import sha

ROOT=Path(__file__).resolve().parents[1]


def main():
    initial=json.loads((ROOT/'qualification/candidates/yaml-parsers/inventory-initial.json').read_text())
    policy=json.loads((ROOT/'docs/dependencies/native-policy.json').read_text())
    policy.update(scope='LF-T010 isolated YAML comparison candidate internal builds only; no product incorporation/distribution',
        reviewer='OpenCode implementation agent; source/license/build-script self-review',
        review='qualification/reviews/LF-T010/yaml-input-review.md')
    policy['licenses']=policy['licenses']+['Zlib']
    for name,version in (('num-traits','0.2.19'),('thiserror','2.0.21')):
        package=next(row for row in initial['packages'] if row['name']==name and row['version']==version)
        if set(package['build_scripts'])!={'build.rs'}:raise SystemExit('Unexpected reviewed script set')
        policy['build_scripts'][name+'@'+version]=package['build_scripts']
    out=ROOT/'qualification/candidates/yaml-parsers/policy-reviewed.json'
    with out.open('x') as stream:json.dump(policy,stream,indent=2);stream.write('\n')
    print(json.dumps({'policy':str(out.relative_to(ROOT)),'sha256':sha(out),'product_policy_changed':False,'incorporation_qualified':False}))


if __name__=='__main__':main()
