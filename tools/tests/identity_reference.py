#!/usr/bin/env python3
"""Restricted E0 codec and LFAR framing reference for tiny document fixtures.

NOT a production parser, full JCS implementation, streaming archive extractor,
security boundary, or qualified native/cross-language implementation. Integers
are structural safe-range JSON integers; all domain values use tagged records.
Fixture bounds below are arbitrary safety limits, not approved product defaults.
"""
from __future__ import annotations
import base64
import hashlib
import json
import math
import re
import struct
import unicodedata

FIXTURE_MAX=1024*1024
MAGIC=b'LFAR1\r\n\x1a'
END=b'LFEND1\r\n'

def sha256(data:bytes)->str:return hashlib.sha256(data).hexdigest()

def scalar_text(s:str)->str:
    if not isinstance(s,str) or any(0xD800<=ord(c)<=0xDFFF for c in s):
        raise ValueError('Unicode scalar string required')
    return s

def strict_loads(raw:bytes):
    if len(raw)>FIXTURE_MAX:raise ValueError('fixture byte bound')
    def pairs(items):
        out={}
        for k,v in items:
            scalar_text(k)
            if k in out:raise ValueError('duplicate JSON key')
            out[k]=v
        return out
    def bad_float(_):raise ValueError('JSON float/nonfinite forbidden: use f64 tag')
    try:
        value=json.loads(raw.decode('utf-8'),object_pairs_hook=pairs,parse_float=bad_float,parse_constant=bad_float)
        canonical(value) # also checks scalar validity and safe structural numbers
        return value
    except (UnicodeError,RecursionError,OverflowError) as e:raise ValueError(str(e)) from e

def canonical(value)->bytes:
    def encode(v,depth):
        if depth>64:raise ValueError('fixture depth bound')
        if v is None:return 'null'
        if type(v) is bool:return 'true' if v else 'false'
        if type(v) is int:
            if abs(v)>2**53-1:raise ValueError('large integer must use typed decimal string')
            return str(v)
        if isinstance(v,str):return json.dumps(scalar_text(v),ensure_ascii=False,separators=(',',':'))
        if isinstance(v,list):return '['+','.join(encode(x,depth+1) for x in v)+']'
        if isinstance(v,dict):
            for k in v:scalar_text(k)
            keys=sorted(v,key=lambda k:k.encode('utf-16-be'))
            return '{'+','.join(encode(k,depth+1)+':'+encode(v[k],depth+1) for k in keys)+'}'
        raise ValueError('unsupported JSON type; floats use f64 bits')
    out=encode(value,0).encode('utf-8')
    if len(out)>FIXTURE_MAX:raise ValueError('fixture canonical byte bound')
    return out

def content_id(domain:str,value)->str:
    if not re.fullmatch(r'[a-z][a-z0-9_]*',domain):raise ValueError('invalid domain')
    d=domain.encode('ascii');body=canonical(value)
    if len(d)>65535:raise ValueError('domain overflow')
    pre=b'localflow\0'+struct.pack('>HH',1,len(d))+d+struct.pack('>Q',len(body))+body
    return f'{domain}:sha256:{sha256(pre)}'

def validate_value(value)->bool:
    def visit(v,depth):
        if depth>64 or not isinstance(v,dict) or 'tag' not in v:return False
        tag=v['tag']
        if tag=='null':return set(v)=={'tag'}
        if tag=='bool':return set(v)=={'tag','value'} and type(v['value']) is bool
        if tag=='int':return set(v)=={'tag','decimal'} and isinstance(v['decimal'],str) and len(v['decimal'])<=4096 and re.fullmatch(r'0|-?[1-9][0-9]*',v['decimal']) is not None
        if tag=='f64':
            return set(v)=={'tag','bits'} and isinstance(v['bits'],str) and re.fullmatch(r'[0-9a-f]{16}',v['bits']) is not None and math.isfinite(struct.unpack('>d',bytes.fromhex(v['bits']))[0])
        if tag=='text':return set(v)=={'tag','value'} and scalar_text(v['value']) is not None
        if tag=='bytes':
            if set(v)!={'tag','base64url'} or not isinstance(v['base64url'],str):return False
            s=v['base64url']
            if re.fullmatch(r'[A-Za-z0-9_-]*',s) is None:return False
            decoded=base64.urlsafe_b64decode(s+'='*((-len(s))%4))
            return base64.urlsafe_b64encode(decoded).decode().rstrip('=')==s
        if tag=='list':return set(v)=={'tag','items'} and isinstance(v['items'],list) and len(v['items'])<=4096 and all(visit(x,depth+1) for x in v['items'])
        if tag=='map':
            if set(v)!={'tag','entries'} or not isinstance(v['entries'],dict) or len(v['entries'])>4096:return False
            return all(scalar_text(k) is not None and visit(x,depth+1) for k,x in v['entries'].items())
        return False
    try:return len(canonical(value))<=FIXTURE_MAX and visit(value,0)
    except (ValueError,TypeError,OverflowError,RecursionError):return False

def normalized_identifiers(values:list[str])->list[str]:
    out=[]
    for v in values:
        n=unicodedata.normalize('NFC',scalar_text(v))
        if not n or n in {'.','..'} or any(c in '/\\\0' or unicodedata.category(c)=='Cc' for c in n):
            raise ValueError('invalid identifier segment')
        if n in out:raise ValueError('NFC identifier collision')
        out.append(n)
    return out

def pack_fixture(manifest:dict,members:list[bytes])->bytes:
    """In-memory framing fixture only; no filesystem extraction/semantic closure."""
    if manifest.get('format')!='LFAR/1' or len(manifest.get('members',[]))!=len(members):raise ValueError('manifest mismatch')
    body=canonical(manifest);out=MAGIC+struct.pack('>Q',len(body))+body
    for desc,payload in zip(manifest['members'],members):
        if desc.get('size_bytes')!=str(len(payload)) or desc.get('digest')!='sha256:'+sha256(payload):raise ValueError('member length/digest mismatch')
        out+=struct.pack('>Q',len(payload))+payload
        if len(out)>FIXTURE_MAX:raise ValueError('fixture container bound')
    out+=END
    return out+hashlib.sha256(out).digest()

def unpack_fixture(raw:bytes)->tuple[dict,list[bytes]]:
    """Check physical framing/digests only. Does not authorize or extract an archive."""
    if len(raw)>FIXTURE_MAX or not raw.startswith(MAGIC):raise ValueError('size/magic')
    offset=8
    def take(n):
        nonlocal offset
        if n<0 or n>FIXTURE_MAX or offset+n>len(raw):raise ValueError('truncated/oversized field')
        b=raw[offset:offset+n];offset+=n;return b
    def u64():return struct.unpack('>Q',take(8))[0]
    manifest_bytes=take(u64());manifest=strict_loads(manifest_bytes)
    if canonical(manifest)!=manifest_bytes or manifest.get('format')!='LFAR/1' or not isinstance(manifest.get('members'),list):raise ValueError('noncanonical manifest')
    members=[]
    for desc in manifest['members']:
        payload=take(u64())
        if desc.get('size_bytes')!=str(len(payload)) or desc.get('digest')!='sha256:'+sha256(payload):raise ValueError('member length/digest')
        members.append(payload)
    if take(8)!=END:raise ValueError('end marker')
    seal_offset=offset;seal=take(32)
    if offset!=len(raw) or hashlib.sha256(raw[:seal_offset]).digest()!=seal:raise ValueError('seal/trailing bytes')
    return manifest,members
