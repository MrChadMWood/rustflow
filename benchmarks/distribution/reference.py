"""Passive bounded synthetic ZIP inventory, not a product installer/LFAR reader."""
import hashlib
import json
import os
from pathlib import Path
import stat
import struct
import sys
import time
import zipfile
import zlib

ROOT=Path(__file__).resolve().parents[2]
ARCHIVE_CAP=8*1048576
DECODED_CAP=8*1048576
MEMBER_CAP=2*1048576
MEMBER_COUNT=32
CENTRAL_CAP=16384
BUFFER_BYTES=65536
BASE_ROLES={'NATIVE_BINARY','SDK','WORKER_BOOTSTRAP','BUILD_MANIFEST','CAPABILITIES','NOTICES','SCHEMAS'}
WEB_ROLES={'WEB_HTML','WEB_SCRIPT','WEB_STYLE'}
VARIANTS=('NATIVE_SDK','NATIVE_SDK_WEB')


class CountedReader:
    def __init__(self,stream):self.stream=stream;self.bytes_read=0
    def read(self,size=-1):
        if size<0:size=os.fstat(self.stream.fileno()).st_size-self.stream.tell()
        if not 0<=size<=BUFFER_BYTES+22:raise ValueError('DISTRIBUTION_READ_REQUEST_BOUND')
        raw=self.stream.read(size);self.bytes_read+=len(raw);return raw
    def __getattr__(self,name):return getattr(self.stream,name)


def member_chunks(stream,entry):
    stream.seek(entry.header_offset+30+len(entry.filename));remaining=entry.compress_size
    if entry.compress_type==zipfile.ZIP_STORED:
        if remaining!=entry.file_size:raise ValueError('DISTRIBUTION_STORED_SIZE')
        while remaining:
            raw=stream.read(min(BUFFER_BYTES,remaining))
            if not raw:raise ValueError('DISTRIBUTION_MEMBER_TRUNCATED')
            remaining-=len(raw);yield raw
        return
    decoder=zlib.decompressobj(-15);pending=b'';started=time.monotonic_ns()
    while not decoder.eof:
        if time.monotonic_ns()-started>30_000_000_000:raise ValueError('DISTRIBUTION_COOPERATIVE_TIME_BUDGET')
        if not pending and remaining:
            pending=stream.read(min(BUFFER_BYTES,remaining))
            if not pending:raise ValueError('DISTRIBUTION_MEMBER_TRUNCATED')
            remaining-=len(pending)
        supplied=len(pending);decoded=decoder.decompress(pending,BUFFER_BYTES);pending=decoder.unconsumed_tail
        if not decoded and len(pending)==supplied and pending:raise ValueError('DISTRIBUTION_DEFLATE_NO_PROGRESS')
        if decoder.unused_data:raise ValueError('DISTRIBUTION_DEFLATE_TRAILING_DATA')
        if decoded:yield decoded
        elif not pending and not remaining and not decoder.eof:raise ValueError('DISTRIBUTION_DEFLATE_TRUNCATED')
    if remaining or pending:raise ValueError('DISTRIBUTION_DEFLATE_TRAILING_DATA')


def canonical(value):return (json.dumps(value,sort_keys=True,separators=(',',':'))+'\n').encode()
def sha(raw):return hashlib.sha256(raw).hexdigest()
def stamp(info):return (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)


def safe_file(info):
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=os.geteuid():raise ValueError('DISTRIBUTION_UNSAFE_FILE')


def private_root(root):
    root=Path(root)
    if root.is_symlink():raise ValueError('DISTRIBUTION_UNSAFE_ROOT')
    root=root.resolve(strict=True);info=root.stat()
    if (not root.is_relative_to(ROOT/'target') or not stat.S_ISDIR(info.st_mode)
        or info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)&0o077):raise ValueError('DISTRIBUTION_PRIVATE_SCRATCH')
    return root


def open_file(directory,name):
    descriptor=os.open(name,os.O_RDONLY|os.O_CLOEXEC|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
    try:safe_file(os.fstat(descriptor))
    except BaseException:os.close(descriptor);raise
    return descriptor


def unique_fields(pairs):
    value={}
    for name,item in pairs:
        if name in value:raise ValueError('DISTRIBUTION_DUPLICATE_JSON_FIELD')
        value[name]=item
    return value


def parse(raw):
    try:return json.loads(raw.decode('utf-8'),object_pairs_hook=unique_fields)
    except UnicodeDecodeError as error:raise ValueError('DISTRIBUTION_JSON_UTF8') from error


def fields(value,names):
    if not isinstance(value,dict) or set(value)!=set(names):raise ValueError('DISTRIBUTION_SCHEMA')


def number(value,maximum):
    if (not isinstance(value,str) or not 1<=len(value)<=20 or not value.isascii() or not value.isdigit()
        or len(value)>1 and value[0]=='0'):raise ValueError('DISTRIBUTION_COUNTER')
    value=int(value)
    if value>maximum:raise ValueError('DISTRIBUTION_BYTE_LIMIT')
    return value


def digest(value):
    if not isinstance(value,str) or len(value)!=64 or any(char not in '0123456789abcdef' for char in value):raise ValueError('DISTRIBUTION_DIGEST')
    return value


def name(value):
    if (not isinstance(value,str) or not 1<=len(value)<=128 or not value.isascii()
        or any(ord(char)<32 or ord(char)==127 or char in '\\:' for char in value)
        or any(part in ('','.','..') for part in value.split('/'))):raise ValueError('DISTRIBUTION_MEMBER_NAME')
    return value


def delivery(variant):return 'EMBEDDED_IN_NATIVE' if variant=='NATIVE_SDK' else 'BUNDLED_WEB_ASSETS'


def components(variant):
    if variant not in VARIANTS:raise ValueError('DISTRIBUTION_VARIANT')
    values=[('native/engine.payload','NATIVE_BINARY',b'REFERENCE_ONLY_NOT_A_NATIVE_BINARY\n'*128),
        ('sdk/api.payload','SDK',b'REFERENCE_ONLY_NOT_AN_INSTALLABLE_SDK\n'*64),
        ('worker/bootstrap.payload','WORKER_BOOTSTRAP',b'REFERENCE_ONLY_NO_WORKER_CODE\n'*32),
        ('metadata/build.json','BUILD_MANIFEST',canonical({'purpose':'DOCUMENT_REFERENCE','synthetic':True,'native_product_build':'NOT_AVAILABLE'})),
        ('metadata/capabilities.json','CAPABILITIES',canonical({'purpose':'DOCUMENT_REFERENCE','synthetic':True,
            'browser_capability_required':True,'browser_delivery':delivery(variant),'runtime_node_required':False,'offline_assets_required':True})),
        ('notices/reference-notices.txt','NOTICES',b'REFERENCE ONLY: no product license, ownership or redistribution approval.\n'),
        ('schemas/contract.payload','SCHEMAS',b'REFERENCE_ONLY_NOT_A_PRODUCT_SCHEMA\n')]
    if variant=='NATIVE_SDK_WEB':values.extend([
        ('web/index.html','WEB_HTML',b'<!doctype html><title>Reference only</title>'),
        ('web/app.js','WEB_SCRIPT',b'/* REFERENCE ONLY: not product browser functionality */'),
        ('web/app.css','WEB_STYLE',b'/* REFERENCE ONLY */')])
    return [{'path':path,'role':role,'data':raw} for path,role,raw in values]


def create_case(root,variant,selected=None):
    if variant not in VARIANTS:raise ValueError('DISTRIBUTION_VARIANT')
    selected=components(variant) if selected is None else selected
    if not 1<=len(selected)<=MEMBER_COUNT or sum(len(value['data']) for value in selected)>DECODED_CAP:
        raise ValueError('DISTRIBUTION_GENERATION_BOUND')
    if any(len(value['data'])>MEMBER_CAP for value in selected):raise ValueError('DISTRIBUTION_GENERATION_BOUND')
    root=Path(root);parent=root.parent.resolve(strict=True);info=parent.stat()
    if not parent.is_relative_to(ROOT/'target') or info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)&0o022:
        raise ValueError('DISTRIBUTION_SCRATCH_SCOPE')
    root.mkdir(mode=0o700);started=time.monotonic_ns();cpu=time.process_time_ns()
    with (root/'package.zip').open('xb') as stream:
        with zipfile.ZipFile(stream,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=9,allowZip64=False) as archive:
            for value in selected:
                entry=zipfile.ZipInfo(value['path'],date_time=(1980,1,1,0,0,0));entry.create_system=3
                entry.external_attr=(stat.S_IFREG|0o644)<<16;entry.compress_type=zipfile.ZIP_DEFLATED
                archive.writestr(entry,value['data'],compresslevel=9)
        stream.flush();os.fsync(stream.fileno());archive_identity=stamp(os.fstat(stream.fileno()))
    with (root/'package.zip').open('rb',buffering=0) as stream:
        size=os.fstat(stream.fileno()).st_size
        if size>ARCHIVE_CAP:raise ValueError('DISTRIBUTION_ARCHIVE_LIMIT')
        buffer=bytearray(BUFFER_BYTES);hashed=hashlib.sha256();read_bytes=0
        while read_bytes<size:
            count=stream.readinto(memoryview(buffer)[:min(BUFFER_BYTES,size-read_bytes)])
            if not count:raise ValueError('DISTRIBUTION_GENERATED_ARCHIVE_TRUNCATED')
            hashed.update(memoryview(buffer)[:count]);read_bytes+=count
        if stamp(os.fstat(stream.fileno()))!=archive_identity:raise ValueError('DISTRIBUTION_GENERATED_ARCHIVE_CHANGED')
        del buffer
    case={'schema_version':1,'purpose':'DOCUMENT_REFERENCE','synthetic':True,'variant':variant,
        'browser_delivery':delivery(variant),'files':[{'path':value['path'],'role':value['role'],'sha256':sha(value['data']),
            'size_bytes':str(len(value['data']))} for value in selected],
        'archive':{'path':'package.zip','sha256':hashed.hexdigest(),'size_bytes':str(size)}}
    case_bytes=canonical(case)
    with (root/'case.json').open('xb') as stream:
        stream.write(case_bytes);stream.flush();os.fsync(stream.fileno());case_identity=stamp(os.fstat(stream.fileno()))
    directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
    try:os.fsync(directory)
    finally:os.close(directory)
    return {'case':case,'owned_identities':{'package.zip':archive_identity,'case.json':case_identity},
        'generation':{'archive_bytes_written':size,'archive_bytes_read_and_hashed':read_bytes,'case_bytes_written':len(case_bytes),
            'decoded_component_bytes':sum(len(value['data']) for value in selected),'file_fsyncs':2,'directory_fsyncs':1,
            'elapsed_ns':time.monotonic_ns()-started,'cpu_ns':time.process_time_ns()-cpu,
            'python_version':sys.version,'zlib_build_version':zlib.ZLIB_VERSION,'zlib_runtime_version':zlib.ZLIB_RUNTIME_VERSION}}


def inventory(case):
    fields(case,('schema_version','purpose','synthetic','variant','browser_delivery','files','archive'))
    if (type(case['schema_version']) is not int or case['schema_version']!=1 or case['purpose']!='DOCUMENT_REFERENCE'
        or case['synthetic'] is not True or case['variant'] not in VARIANTS or case['browser_delivery']!=delivery(case['variant'])):
        raise ValueError('DISTRIBUTION_REFERENCE_SCOPE')
    if not isinstance(case['files'],list) or not 1<=len(case['files'])<=MEMBER_COUNT:raise ValueError('DISTRIBUTION_MEMBER_COUNT')
    selected={};folded=set();roles=[];total=0
    for value in case['files']:
        fields(value,('path','role','sha256','size_bytes'));path=name(value['path'])
        if path.lower() in folded:raise ValueError('DISTRIBUTION_DUPLICATE_MEMBER')
        folded.add(path.lower());selected[path]=value;roles.append(value['role'])
        if not isinstance(value['role'],str) or value['role'] not in BASE_ROLES|WEB_ROLES:raise ValueError('DISTRIBUTION_COMPONENT_ROLE')
        size=number(value['size_bytes'],MEMBER_CAP);digest(value['sha256']);total+=size
        if not size:raise ValueError('DISTRIBUTION_EMPTY_REQUIRED_COMPONENT')
        if total>DECODED_CAP:raise ValueError('DISTRIBUTION_DECODED_LIMIT')
    required=BASE_ROLES|(WEB_ROLES if case['variant']=='NATIVE_SDK_WEB' else set())
    if not required.issubset(roles):raise ValueError('DISTRIBUTION_MISSING_REQUIRED_COMPONENT')
    if case['variant']=='NATIVE_SDK' and any(role in WEB_ROLES for role in roles):raise ValueError('DISTRIBUTION_VARIANT_COMPONENT_MISMATCH')
    if roles.count('CAPABILITIES')!=1 or roles.count('BUILD_MANIFEST')!=1:raise ValueError('DISTRIBUTION_METADATA_COUNT')
    for value in selected.values():
        if value['role'] in ('CAPABILITIES','BUILD_MANIFEST') and number(value['size_bytes'],MEMBER_CAP)>4096:
            raise ValueError('DISTRIBUTION_METADATA_LIMIT')
    fields(case['archive'],('path','sha256','size_bytes'))
    if case['archive']['path']!='package.zip':raise ValueError('DISTRIBUTION_ARCHIVE_PATH')
    return selected,number(case['archive']['size_bytes'],ARCHIVE_CAP),digest(case['archive']['sha256'])


def preflight(stream,size):
    if size<22:raise ValueError('DISTRIBUTION_ZIP_ENVELOPE')
    stream.seek(size-22);raw=stream.read(22)
    if len(raw)!=22:raise ValueError('DISTRIBUTION_ZIP_ENVELOPE')
    signature,disk,start_disk,on_disk,count,central_bytes,central_offset,comment=struct.unpack('<4s4H2IH',raw)
    if signature!=b'PK\x05\x06' or disk or start_disk or on_disk!=count or comment or central_offset+central_bytes!=size-22:
        raise ValueError('DISTRIBUTION_ZIP_ENVELOPE')
    if not 1<=count<=MEMBER_COUNT or central_bytes>CENTRAL_CAP:raise ValueError('DISTRIBUTION_CENTRAL_DIRECTORY_LIMIT')
    stream.seek(0)
    return count,central_offset,central_bytes


def verify(root,document_fixture=False):
    if document_fixture is not True:raise ValueError('DISTRIBUTION_REFERENCE_MODE_REQUIRED')
    root=private_root(root);started=time.monotonic_ns();cpu=time.process_time_ns();directory=None;descriptor=None;reader=None
    result={'schema_version':1,'status':'REJECTED','case_bytes_read':0,'archive_bytes_hashed':0,'member_bytes_decoded':0,
        'members':[],'maximum_read_request_bytes':BUFFER_BYTES+22,'archive_io_bytes_read':0,'product_distribution_qualified':False,
        'sdk_install_qualified':False,'browser_functionality_qualified':False,'license_approved':False,
        'performance_qualified':False,'b01_closed':False,'b02_closed':False,'scope':'SYNTHETIC_REFERENCE_ARCHIVE_ACCOUNTING_ONLY'}
    try:
        directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
        descriptor=open_file(directory,'case.json');info=os.fstat(descriptor)
        if info.st_size>65536:raise ValueError('DISTRIBUTION_CASE_LIMIT')
        raw=os.read(descriptor,65537);result['case_bytes_read']=len(raw)
        if len(raw)!=info.st_size or stamp(os.fstat(descriptor))!=stamp(info):raise ValueError('DISTRIBUTION_CASE_CHANGED')
        os.close(descriptor);descriptor=None;case=parse(raw)
        result['input_sha256']=sha(raw);selected,size,expected_sha=inventory(case)
        descriptor=open_file(directory,'package.zip');before=os.fstat(descriptor)
        if before.st_size!=size:raise ValueError('DISTRIBUTION_ARCHIVE_SIZE_MISMATCH')
        with os.fdopen(descriptor,'rb',buffering=0) as actual:
            descriptor=None;reader=CountedReader(actual);stream=reader;hashed=hashlib.sha256()
            while result['archive_bytes_hashed']<size:
                raw=stream.read(min(BUFFER_BYTES,size-result['archive_bytes_hashed']))
                if not raw:raise ValueError('DISTRIBUTION_ARCHIVE_TRUNCATED')
                hashed.update(raw);result['archive_bytes_hashed']+=len(raw)
                del raw
            if hashed.hexdigest()!=expected_sha:raise ValueError('DISTRIBUTION_ARCHIVE_DIGEST_MISMATCH')
            count,central_offset,central_bytes=preflight(stream,size)
            result.update(archive_sha256=hashed.hexdigest(),encoded_archive_bytes=size,central_directory_bytes=central_bytes)
            with zipfile.ZipFile(stream,'r',allowZip64=False) as archive:
                infos=archive.infolist()
                if len(infos)!=count:raise ValueError('DISTRIBUTION_CENTRAL_DIRECTORY_MISMATCH')
                paths=[name(value.filename) for value in infos]
                if len(set(value.lower() for value in paths))!=len(paths):raise ValueError('DISTRIBUTION_DUPLICATE_MEMBER')
                if set(paths)!=set(selected):raise ValueError('DISTRIBUTION_MEMBER_SET_MISMATCH')
                position=0;compressed=0;declared=0
                for entry in sorted(infos,key=lambda value:value.header_offset):
                    if (entry.extra or entry.comment or entry.flag_bits or entry.compress_type not in (zipfile.ZIP_STORED,zipfile.ZIP_DEFLATED)
                        or entry.create_system!=3 or not stat.S_ISREG(entry.external_attr>>16)):
                        raise ValueError('DISTRIBUTION_UNSUPPORTED_MEMBER')
                    if entry.file_size>MEMBER_CAP:raise ValueError('DISTRIBUTION_MEMBER_LIMIT')
                    declared+=entry.file_size
                    if declared>DECODED_CAP:raise ValueError('DISTRIBUTION_DECODED_LIMIT')
                    expected=selected[entry.filename]
                    if entry.file_size!=int(expected['size_bytes']):raise ValueError('DISTRIBUTION_MEMBER_SIZE_MISMATCH')
                    if entry.header_offset!=position:raise ValueError('DISTRIBUTION_NONCONTIGUOUS_LAYOUT')
                    stream.seek(position);header=stream.read(30)
                    if len(header)!=30:raise ValueError('DISTRIBUTION_LOCAL_HEADER')
                    sig,_,flags,method,_,_,crc,encoded,decoded,length,extra=struct.unpack('<4s5H3I2H',header)
                    if length!=len(entry.filename) or extra:raise ValueError('DISTRIBUTION_LOCAL_HEADER')
                    filename=stream.read(length)
                    if (sig!=b'PK\x03\x04' or flags or method!=entry.compress_type or crc!=entry.CRC
                        or encoded!=entry.compress_size or decoded!=entry.file_size or extra or filename!=entry.filename.encode('ascii')):
                        raise ValueError('DISTRIBUTION_LOCAL_HEADER')
                    position+=30+length+entry.compress_size;compressed+=entry.compress_size
                    if position>central_offset:raise ValueError('DISTRIBUTION_LOCAL_HEADER')
                if position!=central_offset:raise ValueError('DISTRIBUTION_NONCONTIGUOUS_LAYOUT')
                for entry in infos:
                    if time.monotonic_ns()-started>30_000_000_000:raise ValueError('DISTRIBUTION_COOPERATIVE_TIME_BUDGET')
                    hashed=hashlib.sha256();decoded=0;metadata=bytearray();crc=0;expected=selected[entry.filename]
                    for chunk in member_chunks(stream,entry):
                        if time.monotonic_ns()-started>30_000_000_000:raise ValueError('DISTRIBUTION_COOPERATIVE_TIME_BUDGET')
                        decoded+=len(chunk);result['member_bytes_decoded']+=len(chunk)
                        if decoded>MEMBER_CAP or decoded>entry.file_size or result['member_bytes_decoded']>DECODED_CAP:
                            raise ValueError('DISTRIBUTION_DECODED_LIMIT')
                        hashed.update(chunk);crc=zlib.crc32(chunk,crc)
                        if expected['role'] in ('CAPABILITIES','BUILD_MANIFEST'):metadata.extend(chunk)
                        del chunk
                    if crc!=entry.CRC:raise ValueError('DISTRIBUTION_MEMBER_CRC_MISMATCH')
                    if decoded!=entry.file_size or hashed.hexdigest()!=expected['sha256']:raise ValueError('DISTRIBUTION_MEMBER_DIGEST_MISMATCH')
                    if expected['role']=='CAPABILITIES':
                        required={'purpose':'DOCUMENT_REFERENCE','synthetic':True,'browser_capability_required':True,
                            'browser_delivery':delivery(case['variant']),'runtime_node_required':False,'offline_assets_required':True}
                        if canonical(parse(metadata))!=canonical(required):raise ValueError('DISTRIBUTION_BROWSER_CONTRACT')
                    if expected['role']=='BUILD_MANIFEST' and canonical(parse(metadata))!=canonical({'purpose':'DOCUMENT_REFERENCE','synthetic':True,'native_product_build':'NOT_AVAILABLE'}):
                        raise ValueError('DISTRIBUTION_BUILD_REFERENCE_SCOPE')
                    result['members'].append({'path':entry.filename,'role':expected['role'],'encoded_bytes':entry.compress_size,
                        'decoded_bytes':decoded,'sha256':hashed.hexdigest()})
                result.update(compressed_member_bytes=compressed,zip_overhead_bytes=size-compressed,declared_decoded_bytes=declared)
            if stamp(os.fstat(stream.fileno()))!=stamp(before):raise ValueError('DISTRIBUTION_ARCHIVE_CHANGED')
        result.update(status='VERIFIED_REFERENCE_INVENTORY',variant=case['variant'],browser_delivery=case['browser_delivery'])
    except (OSError,ValueError,RecursionError,zipfile.BadZipFile,NotImplementedError,RuntimeError,zlib.error) as error:
        result.update(error=str(error),errno=getattr(error,'errno',None))
    finally:
        if descriptor is not None:os.close(descriptor)
        if directory is not None:os.close(directory)
        if reader is not None:result['archive_io_bytes_read']=reader.bytes_read
    result.update(elapsed_ns=time.monotonic_ns()-started,cpu_ns=time.process_time_ns()-cpu,descriptors_closed=True)
    return result


def cleanup_case(root,generated):
    root=private_root(root);directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
    try:
        for path,expected in generated['owned_identities'].items():
            info=os.stat(path,dir_fd=directory,follow_symlinks=False);safe_file(info)
            if stamp(info)!=tuple(expected):raise ValueError('DISTRIBUTION_CLEANUP_IDENTITY_CHANGED')
        for path in generated['owned_identities']:os.unlink(path,dir_fd=directory)
        os.fsync(directory)
        for path in generated['owned_identities']:
            try:os.stat(path,dir_fd=directory,follow_symlinks=False)
            except FileNotFoundError:continue
            raise ValueError('DISTRIBUTION_CLEANUP_ABSENCE_UNOBSERVED')
    finally:os.close(directory)
    root.rmdir()
    return {'files_removed':True,'absence_observed':True,'directory_removed':not root.exists(),'directory_fsyncs':1}


def run_reference_cases(root):
    root=Path(root)
    if not root.parent.resolve(strict=True).is_relative_to(ROOT/'target'):raise ValueError('DISTRIBUTION_SCRATCH_SCOPE')
    root.mkdir(mode=0o700);rows=[];errors=[]
    for variant in VARIANTS:
        case_root=root/variant.lower();row={'variant':variant};rows.append(row)
        try:
            generated=create_case(case_root,variant);raw=(case_root/'case.json').read_bytes()
            checked=verify(case_root,document_fixture=True)
            row.update(generation=generated['generation'],input_bytes_utf8=raw.decode(),input_sha256=sha(raw),verification=checked)
            if (checked['status']!='VERIFIED_REFERENCE_INVENTORY' or checked.get('input_sha256')!=sha(raw)
                or checked.get('encoded_archive_bytes')!=generated['generation']['archive_bytes_written']
                or checked.get('member_bytes_decoded')!=generated['generation']['decoded_component_bytes']
                or checked['product_distribution_qualified'] is not False or checked['performance_qualified'] is not False):
                errors.append(f'{variant}:REFERENCE_ACCOUNTING_MISMATCH')
            started=time.monotonic_ns();row['cleanup']=cleanup_case(case_root,generated)
            row['cleanup']['elapsed_ns']=time.monotonic_ns()-started
        except (OSError,ValueError) as error:
            row['failure']=str(error);errors.append(f'{variant}:REFERENCE_OR_CLEANUP_FAILED')
    if not errors:
        try:root.rmdir()
        except OSError as error:errors.append(f'REFERENCE_DIRECTORY_CLEANUP_FAILED:{error}')
    return {'schema_version':1,'scope':'SYNTHETIC_REAL_ZIP_INVENTORY_NOT_PRODUCT_DISTRIBUTIONS',
        'cases':rows,'errors':errors,'checks_passed':not errors,'scratch_directory_removed':not root.exists(),
        'product_distribution_qualified':False,'performance_qualified':False,'license_approved':False,'b01_closed':False,'b02_closed':False}
