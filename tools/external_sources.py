"""Explicit modified-external path attestation; Cargo source:null is not ownership."""
import difflib
import hashlib
import json
from pathlib import Path
import tarfile


def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def external_entry(package,policy,root):
    entry=policy.get('external_paths',{}).get(package['name']+'@'+package['version'])
    if entry is None:return None
    expected=root/entry['path']/'Cargo.toml'
    if Path(package['manifest_path'])!=expected:raise ValueError('EXTERNAL_PATH_IDENTITY_CHANGED:'+package['name'])
    return entry


def owned(package,metadata,manifest,root):
    path=Path(package['manifest_path'])
    if path==manifest:return True
    if package['id'] not in metadata['workspace_members']:return False
    return path==root/'xtask/Cargo.toml' or (package['name'].startswith('flow-') and path==root/'crates'/package['name']/'Cargo.toml')


def inspect(entry,root):
    proof_path=root/entry['provenance'];patch_path=root/entry['patch']
    for path in (proof_path,patch_path):
        if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):raise ValueError('EXTERNAL_PROVENANCE_UNSAFE')
    if digest(proof_path)!=entry['provenance_sha256'] or digest(patch_path)!=entry['patch_sha256']:raise ValueError('EXTERNAL_REVIEW_BINDING_CHANGED')
    proof=json.loads(proof_path.read_text());archive=root/proof['upstream_archive']
    if proof.get('classification')!='MODIFIED_EXTERNAL_SOURCE_NOT_OWNED' or proof.get('product_path')!=entry['path']:raise ValueError('EXTERNAL_CLASSIFICATION_CHANGED')
    if archive.is_symlink() or not archive.resolve().is_relative_to(root.resolve()) or digest(archive)!=proof['upstream_archive_sha256']:raise ValueError('EXTERNAL_UPSTREAM_CHANGED')
    return proof,archive


def verify(package,entry,root):
    proof,archive=inspect(entry,root);base=root/entry['path'];errors=[];original={}
    cursor=root
    for part in Path(entry['path']).parts:
        cursor/=part
        if cursor.is_symlink():raise ValueError('EXTERNAL_SOURCE_SYMLINK')
    with tarfile.open(archive,'r:gz') as bundle:
        for member in bundle:
            if member.isdir():continue
            path=Path(member.name)
            if not member.isfile() or path.is_absolute() or '..' in path.parts or path.parts[0]!=package['name']+'-'+package['version']:raise ValueError('EXTERNAL_ARCHIVE_UNSAFE')
            name=str(Path(*path.parts[1:]))
            if name in original:raise ValueError('EXTERNAL_ARCHIVE_DUPLICATE')
            original[name]=bundle.extractfile(member).read()
    actual={str(path.relative_to(base)) for path in base.rglob('*') if path.is_file() or path.is_symlink()}
    if actual!=set(original) or set(proof['files'])!=set(original):errors.append('EXTERNAL_FILE_SET_CHANGED:'+package['name'])
    patches=[];modified=[]
    for name,data in original.items():
        path=base/name;cursor=base
        for part in Path(name).parts:
            cursor/=part
            if cursor.is_symlink():raise ValueError('EXTERNAL_SOURCE_SYMLINK:'+name)
        if not path.is_file():errors.append('EXTERNAL_FILE_MISSING:'+name);continue
        current=path.read_bytes();binding=proof['files'][name]
        if hashlib.sha256(data).hexdigest()!=binding['original_sha256'] or hashlib.sha256(current).hexdigest()!=binding['corrected_sha256']:errors.append('EXTERNAL_SOURCE_CHANGED:'+name)
        if current!=data:
            modified.append(name);patches.append(''.join(difflib.unified_diff(data.decode().splitlines(True),current.decode().splitlines(True),fromfile='a/'+name,tofile='b/'+name)))
    if modified!=proof['modified_files'] or modified!=entry['modified_files']:errors.append('EXTERNAL_PATCH_SCOPE_CHANGED')
    if ''.join(patches).encode()!=(root/entry['patch']).read_bytes():errors.append('EXTERNAL_EXACT_PATCH_CHANGED')
    return errors
