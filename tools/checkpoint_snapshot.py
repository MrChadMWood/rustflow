#!/usr/bin/env python3
"""Copy an inspected product snapshot to a separate registered Git worktree.

Never stages, commits, changes the source index, or copies ignored runtime caches.
The caller separately reviews and commits the destination using configured Git.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

from project import local_path
from dependencies import sha

ROOT=Path(__file__).resolve().parents[1]
EXCLUDED='.opencode/opencode-loop/'


def git(root,*args):return subprocess.check_output(['git',*args],cwd=root)
def index_digest(root):return hashlib.sha256(git(root,'ls-files','--stage','-z')).hexdigest()


def copy_snapshot(destination, base_revision=None):
    destination=Path(destination).resolve(strict=True)
    if destination==ROOT or not destination.is_relative_to(ROOT/'target'):
        raise ValueError('CHECKPOINT_SEPARATE_TARGET_WORKTREE_REQUIRED')
    if not (destination/'.git').is_file():raise ValueError('CHECKPOINT_REGISTERED_WORKTREE_REQUIRED')
    if Path(git(destination,'rev-parse','--show-toplevel').decode().strip()).resolve()!=destination:
        raise ValueError('CHECKPOINT_REGISTERED_WORKTREE_REQUIRED')
    if git(destination,'status','--porcelain','--untracked-files=all').strip():raise ValueError('CHECKPOINT_DESTINATION_NOT_CLEAN')
    source_head=git(ROOT,'rev-parse','HEAD').decode().strip()
    base=source_head if base_revision is None else git(ROOT,'rev-parse','--verify',base_revision+'^{commit}').decode().strip()
    if git(destination,'rev-parse','HEAD').decode().strip()!=base:raise ValueError('CHECKPOINT_BASE_MISMATCH')
    if base!=source_head:
        try:git(ROOT,'merge-base','--is-ancestor',source_head,base)
        except subprocess.CalledProcessError:raise ValueError('CHECKPOINT_BASE_NOT_DESCENDANT') from None
    before=index_digest(ROOT)
    names=sorted(set(git(ROOT,'ls-files','--cached','--others','--exclude-standard','-z').decode().split('\0'))-{''})
    source_names=set(names)
    extra=[name for name in git(destination,'ls-files','-z').decode().split('\0')
           if name and not name.startswith(EXCLUDED) and name not in source_names]
    if extra:raise ValueError('CHECKPOINT_BASE_EXTRA_SOURCE:'+extra[0])
    sources={};modes={};excluded=[]
    for name in names:
        if name.startswith(EXCLUDED):excluded.append(name);continue
        source=local_path(ROOT,name)
        if not source.is_file():raise ValueError('CHECKPOINT_SOURCE_DELETION_REQUIRES_REVIEW:'+name)
        sources[name]=sha(source)
        modes[name]='100755' if source.stat().st_mode&0o111 else '100644'
    for name,digest in sources.items():
        source=local_path(ROOT,name);target=local_path(destination,name)
        if target.is_file() and sha(target)==digest and ('100755' if target.stat().st_mode&0o111 else '100644')==modes[name]:continue
        if name.startswith('docs/baseline/'):raise ValueError('CHECKPOINT_FROZEN_BASELINE_DIFFERS:'+name)
        target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(source,target)
        if sha(target)!=digest:raise ValueError('CHECKPOINT_COPY_DIGEST_MISMATCH:'+name)
    for name,digest in sources.items():
        if (sha(local_path(ROOT,name))!=digest or sha(local_path(destination,name))!=digest
            or ('100755' if local_path(ROOT,name).stat().st_mode&0o111 else '100644')!=modes[name]
            or ('100755' if local_path(destination,name).stat().st_mode&0o111 else '100644')!=modes[name]):
            raise ValueError('CHECKPOINT_SOURCE_CHANGED:'+name)
    if index_digest(ROOT)!=before or git(ROOT,'rev-parse','HEAD').decode().strip()!=source_head:
        raise ValueError('CHECKPOINT_SOURCE_INDEX_OR_HEAD_CHANGED')
    return {'source_root':str(ROOT),'destination':str(destination),'source_revision':source_head,'base_revision':base,
        'source_files':sources,'source_git_modes':modes,'source_sha256':hashlib.sha256(json.dumps(sources,sort_keys=True).encode()).hexdigest(),
        'source_index_entries_sha256':before,'source_index_preserved':True,'excluded_harness_paths':excluded,
        'copied_files':len(sources),'committed':False,'qualified':False}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--destination',required=True);parser.add_argument('--out',required=True)
    parser.add_argument('--base-checkpoint',help='Explicit descendant checkpoint for a fresh clean worktree; no history rewrite or source deletion')
    args=parser.parse_args();out=local_path(ROOT,args.out)
    if not out.is_relative_to(ROOT/'target') or out.exists():raise SystemExit('Use a new report under target')
    result=copy_snapshot(ROOT/args.destination,args.base_checkpoint)
    with out.open('x') as stream:json.dump(result,stream,indent=2);stream.write('\n')
    print(json.dumps({'report':str(out.relative_to(ROOT)),'copied_files':result['copied_files'],
        'source_index_preserved':True,'committed':False,'qualified':False}))


if __name__=='__main__':main()
