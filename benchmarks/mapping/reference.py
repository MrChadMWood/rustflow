"""Finite ASCII-key PB-05 spool reference, not native mapping/lifecycle/RSS proof."""
import hashlib
import json
import os
from pathlib import Path
import stat
import time

ROOT=Path(__file__).resolve().parents[2]
MAX_ROWS=1000000
ROW_BYTES=8
BUFFER_BYTES=65536
INDEX_BYTES=(MAX_ROWS+7)//8
VARIANTS=('ORDERED','REVERSED','LATE_DUPLICATE','CROSS_PRODUCT','EXPLICIT_CONTROL')


def bounded_integer(value,maximum=MAX_ROWS):
    if type(value) is not int or not 0<=value<=maximum:raise ValueError('MAPPING_CARDINALITY_BOUND')
    return value


def counter(value):
    if (not isinstance(value,str) or not 1<=len(value)<=20 or not value.isascii() or not value.isdigit()
        or len(value)>1 and value[0]=='0'):raise ValueError('MAPPING_COUNTER_FORMAT')
    return bounded_integer(int(value),(1<<64)-1)


def cardinality(dimensions):
    if not isinstance(dimensions,list) or len(dimensions)!=2:raise ValueError('MAPPING_CROSS_DIMENSIONS')
    for dimension in dimensions:bounded_integer(dimension,(1<<64)-1)
    if 0 in dimensions:return 0
    result=1
    for dimension in dimensions:
        if dimension and result>MAX_ROWS//dimension:raise ValueError('MAPPING_CROSS_PRODUCT_BOUND')
        result*=dimension
    return result


def private_root(root):
    root=Path(root)
    if root.is_symlink():raise ValueError('MAPPING_UNSAFE_ROOT')
    resolved=root.resolve(strict=True)
    if not resolved.is_relative_to(ROOT/'target'):raise ValueError('MAPPING_SCRATCH_SCOPE')
    info=resolved.stat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)&0o077:
        raise ValueError('MAPPING_PRIVATE_ROOT')
    return resolved


def stamp(info):return (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)


def safe_file(info):
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=os.geteuid():raise ValueError('MAPPING_UNSAFE_FILE')


def open_file(directory,name):
    descriptor=os.open(name,os.O_RDONLY|os.O_CLOEXEC|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
    try:safe_file(os.fstat(descriptor))
    except BaseException:os.close(descriptor);raise
    return descriptor


def key(rank):return f'k{rank:07d}'.encode('ascii')


def create_case(root,count=None,variant='ORDERED',dimensions=None):
    if variant not in VARIANTS:raise ValueError('MAPPING_VARIANT')
    if variant=='CROSS_PRODUCT':
        product=cardinality(dimensions)
        if count is not None and bounded_integer(count)!=product:raise ValueError('MAPPING_DECLARED_CARDINALITY')
        count=product
    else:
        bounded_integer(count)
        if dimensions is not None:raise ValueError('MAPPING_UNEXPECTED_DIMENSIONS')
    if variant=='LATE_DUPLICATE' and count<2:raise ValueError('MAPPING_DUPLICATE_FIXTURE_SIZE')
    root=Path(root);parent=root.parent.resolve(strict=True);parent_info=parent.stat()
    if (not parent.is_relative_to(ROOT/'target') or not stat.S_ISDIR(parent_info.st_mode)
        or parent_info.st_uid!=os.geteuid() or stat.S_IMODE(parent_info.st_mode)&0o022):raise ValueError('MAPPING_SCRATCH_SCOPE')
    if root.is_symlink():raise ValueError('MAPPING_UNSAFE_ROOT')
    root.mkdir(mode=0o700)
    started=time.monotonic_ns();cpu=time.process_time_ns();digest=hashlib.sha256();written=0
    buffer=bytearray(BUFFER_BYTES);view=memoryview(buffer)
    with (root/'rows.bin').open('xb',buffering=0) as stream:
        for start in range(0,count,BUFFER_BYTES//ROW_BYTES):
            if time.monotonic_ns()-started>60_000_000_000:raise ValueError('MAPPING_COOPERATIVE_TIME_BUDGET')
            rows=min(BUFFER_BYTES//ROW_BYTES,count-start)
            for offset in range(rows):
                ordinal=start+offset
                rank=count-ordinal-1 if variant=='REVERSED' else ordinal
                if variant=='LATE_DUPLICATE' and ordinal==count-1:rank=0
                view[offset*ROW_BYTES:(offset+1)*ROW_BYTES]=key(rank)
            payload=view[:rows*ROW_BYTES];position=0
            while position<len(payload):
                size=stream.write(payload[position:])
                if not size:raise ValueError('MAPPING_SHORT_WRITE')
                digest.update(payload[position:position+size]);position+=size;written+=size
        os.fsync(stream.fileno());rows_identity=stamp(os.fstat(stream.fileno()))
    case={'schema_version':1,'purpose':'DOCUMENT_REFERENCE','variant':variant,'row_count':str(count),
        'dimensions':[str(value) for value in dimensions] if dimensions is not None else None,
        'key_encoding':'ASCII_K_PLUS_7_DECIMAL_DOMAIN_0_999999','source_order':'FILE_ROW_ORDINAL',
        'rows_file':{'path':'rows.bin','sha256':digest.hexdigest(),'size_bytes':str(written)}}
    raw=(json.dumps(case,sort_keys=True,separators=(',',':'))+'\n').encode()
    with (root/'case.json').open('xb',buffering=0) as stream:
        if stream.write(raw)!=len(raw):raise ValueError('MAPPING_SHORT_CASE_WRITE')
        os.fsync(stream.fileno());case_identity=stamp(os.fstat(stream.fileno()))
    directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
    try:os.fsync(directory)
    finally:os.close(directory)
    return {'case':case,'generation':{'bytes_written':written,'rows_written':count,'sha256':digest.hexdigest(),
        'case_bytes_written':len(raw),'payload_bytes_hashed':written,'keys_encoded':count,
        'payload_buffer_bound_bytes':BUFFER_BYTES,'file_fsyncs':2,'directory_fsyncs':1,
        'elapsed_ns':time.monotonic_ns()-started,'cpu_ns':time.process_time_ns()-cpu},
        'owned_identities':{'rows.bin':rows_identity,'case.json':case_identity}}


def unique_fields(pairs):
    value={}
    for name,item in pairs:
        if name in value:raise ValueError('MAPPING_DUPLICATE_JSON_FIELD')
        value[name]=item
    return value


def parse_case(raw):
    try:text=raw.decode('utf-8')
    except UnicodeDecodeError as error:raise ValueError('MAPPING_CASE_UTF8') from error
    case=json.loads(text,object_pairs_hook=unique_fields)
    if not isinstance(case,dict) or set(case)!={'schema_version','purpose','variant','row_count','dimensions','key_encoding','source_order','rows_file'}:
        raise ValueError('MAPPING_CASE_SCHEMA')
    if (type(case['schema_version']) is not int or case['schema_version']!=1 or case['purpose']!='DOCUMENT_REFERENCE'
        or case['variant'] not in VARIANTS or case['key_encoding']!='ASCII_K_PLUS_7_DECIMAL_DOMAIN_0_999999'
        or case['source_order']!='FILE_ROW_ORDINAL'):raise ValueError('MAPPING_CASE_SCHEMA')
    count=bounded_integer(counter(case['row_count']))
    if case['variant']=='CROSS_PRODUCT':
        if not isinstance(case['dimensions'],list) or len(case['dimensions'])!=2:raise ValueError('MAPPING_CROSS_DIMENSIONS')
        if cardinality([counter(value) for value in case['dimensions']])!=count:raise ValueError('MAPPING_DECLARED_CARDINALITY')
    elif case['dimensions'] is not None:raise ValueError('MAPPING_UNEXPECTED_DIMENSIONS')
    if case['variant']=='LATE_DUPLICATE' and count<2:raise ValueError('MAPPING_DUPLICATE_FIXTURE_SIZE')
    reference=case['rows_file']
    if not isinstance(reference,dict) or set(reference)!={'path','sha256','size_bytes'} or reference['path']!='rows.bin':
        raise ValueError('MAPPING_ROW_REFERENCE')
    if counter(reference['size_bytes'])!=count*ROW_BYTES:raise ValueError('MAPPING_SIZE_BINDING')
    digest=reference['sha256']
    if not isinstance(digest,str) or len(digest)!=64 or any(value not in '0123456789abcdef' for value in digest):raise ValueError('MAPPING_DIGEST_FORMAT')
    return case,count


def validate(root):
    root=private_root(root);started=time.monotonic_ns();cpu=time.process_time_ns();directory=None;descriptor=None
    result={'schema_version':1,'status':'REJECTED','key_rows_checked':0,'unique_keys':0,'bytes_read':0,'spool_bytes_read':0,
        'duplicate_lookup_bytes_read':0,'duplicate_lookup_rows_examined':0,'case_bytes_read':0,'case_bytes_hashed':0,'payload_bytes_hashed':0,
        'index_bytes':INDEX_BYTES,'payload_buffer_bound_bytes':BUFFER_BYTES,'full_file_digest_verified':False,
        'dispatch_authorized':False,'native_lifecycle':'NOT_RUN','native_mapping_qualified':False,'performance_qualified':False,
        'rss_bound_proven':False,'b01_closed':False,'b02_closed':False}
    try:
        directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
        descriptor=open_file(directory,'case.json');before=os.fstat(descriptor)
        if before.st_size>4096:raise ValueError('MAPPING_CASE_SIZE_BOUND')
        raw=os.read(descriptor,4097);result['case_bytes_read']=len(raw)
        if len(raw)!=before.st_size or stamp(os.fstat(descriptor))!=stamp(before):raise ValueError('MAPPING_CASE_CHANGED')
        os.close(descriptor);descriptor=None
        case,count=parse_case(raw);result['case_sha256']=hashlib.sha256(raw).hexdigest();result['case_bytes_hashed']=len(raw);result['declared_row_count']=count
        descriptor=open_file(directory,'rows.bin');before=os.fstat(descriptor)
        if before.st_size!=count*ROW_BYTES:raise ValueError('MAPPING_ROW_FILE_SIZE')
        seen=bytearray(INDEX_BYTES);buffer=bytearray(BUFFER_BYTES);view=memoryview(buffer);digest=hashlib.sha256();duplicate=None
        for start in range(0,count,BUFFER_BYTES//ROW_BYTES):
            if time.monotonic_ns()-started>60_000_000_000:raise ValueError('MAPPING_COOPERATIVE_TIME_BUDGET')
            wanted=min(BUFFER_BYTES,(count-start)*ROW_BYTES);position=0
            while position<wanted:
                size=os.readv(descriptor,[view[position:wanted]])
                if not size:raise ValueError('MAPPING_TRUNCATED_DURING_READ')
                position+=size;result['bytes_read']+=size;result['spool_bytes_read']+=size
            digest.update(view[:wanted]);result['payload_bytes_hashed']+=wanted
            for offset in range(0,wanted,ROW_BYTES):
                ordinal=start+offset//ROW_BYTES;raw_key=bytes(view[offset:offset+ROW_BYTES]);result['key_rows_checked']+=1
                if raw_key[:1]!=b'k' or not raw_key[1:].isdigit():raise ValueError('MAPPING_KEY_ENCODING')
                rank=int(raw_key[1:])
                if rank>=MAX_ROWS:raise ValueError('MAPPING_KEY_DOMAIN')
                index,bit=divmod(rank,8)
                if seen[index]&(1<<bit):
                    if duplicate is None:duplicate=(ordinal,raw_key)
                else:seen[index]|=1<<bit;result['unique_keys']+=1
                expected=count-ordinal-1 if case['variant']=='REVERSED' else ordinal
                if case['variant']=='LATE_DUPLICATE' and ordinal==count-1:expected=0
                if case['variant']!='EXPLICIT_CONTROL' and rank!=expected:raise ValueError('MAPPING_SCENARIO_KEY_MISMATCH')
        if digest.hexdigest()!=case['rows_file']['sha256']:raise ValueError('MAPPING_ROW_DIGEST_MISMATCH')
        result['full_file_digest_verified']=True;result['sha256']=digest.hexdigest()
        if duplicate is not None:
            result.update(duplicate_row_ordinal=duplicate[0],duplicate_key=duplicate[1].decode('ascii'))
            os.lseek(descriptor,0,os.SEEK_SET);first=None;ordinal=0
            while ordinal<=duplicate[0]:
                if time.monotonic_ns()-started>60_000_000_000:raise ValueError('MAPPING_COOPERATIVE_TIME_BUDGET')
                size=os.readv(descriptor,[view[:min(BUFFER_BYTES,(count-ordinal)*ROW_BYTES)]])
                if not size or size%ROW_BYTES:raise ValueError('MAPPING_DUPLICATE_LOOKUP_TRUNCATED')
                result['bytes_read']+=size;result['duplicate_lookup_bytes_read']+=size
                for offset in range(0,size,ROW_BYTES):
                    result['duplicate_lookup_rows_examined']+=1
                    if view[offset:offset+ROW_BYTES]==duplicate[1]:first=ordinal+offset//ROW_BYTES;break
                if first is not None:break
                ordinal+=size//ROW_BYTES
            if first is None or first>=duplicate[0]:raise ValueError('MAPPING_DUPLICATE_LOOKUP_CHANGED')
            result['first_row_ordinal']=first
        if stamp(os.fstat(descriptor))!=stamp(before):raise ValueError('MAPPING_ROWS_CHANGED_DURING_READ')
        result['file_identity_stable']=True
        if duplicate is not None:raise ValueError('MAPPING_DUPLICATE_KEY')
        result.update(status='VALIDATED_REFERENCE_KEYS',reference_key_count=count,source_order_retained=True)
    except (OSError,ValueError,RecursionError) as error:result.update(error=str(error),errno=getattr(error,'errno',None))
    finally:
        if descriptor is not None:os.close(descriptor)
        if directory is not None:os.close(directory)
    result.update(elapsed_ns=time.monotonic_ns()-started,cpu_ns=time.process_time_ns()-cpu,descriptors_closed=True)
    return result


def cleanup_case(root,generated):
    root=private_root(root);directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
    try:
        for name,expected in generated['owned_identities'].items():
            info=os.stat(name,dir_fd=directory,follow_symlinks=False);safe_file(info)
            if stamp(info)!=tuple(expected):raise ValueError('MAPPING_CLEANUP_IDENTITY_CHANGED')
        for name in generated['owned_identities']:os.unlink(name,dir_fd=directory)
        os.fsync(directory)
        for name in generated['owned_identities']:
            try:os.stat(name,dir_fd=directory,follow_symlinks=False)
            except FileNotFoundError:continue
            raise ValueError('MAPPING_CLEANUP_ABSENCE_UNOBSERVED')
    finally:os.close(directory)
    root.rmdir()
    return {'files_removed':True,'absence_observed':True,'directory_removed':not root.exists(),'directory_fsyncs':1}


def run_reference_cases(root):
    root=Path(root)
    parent=root.parent.resolve(strict=True)
    if not parent.is_relative_to(ROOT/'target'):raise ValueError('MAPPING_SCRATCH_SCOPE')
    root.mkdir(mode=0o700);rows=[];errors=[]
    scenarios=[('million',1000000,'ORDERED',None),('late-duplicate',1000000,'LATE_DUPLICATE',None),
        ('cross-product',1000000,'CROSS_PRODUCT',[1000,1000]),('reverse',10000,'REVERSED',None),('empty',0,'ORDERED',None)]
    for label,count,variant,dimensions in scenarios:
        case_root=root/label;row={'label':label};rows.append(row)
        try:
            generated=create_case(case_root,count,variant,dimensions)
            raw=(case_root/'case.json').read_bytes()
            row.update(generation=generated['generation'],input_bytes_utf8=raw.decode(),
                input_sha256=hashlib.sha256(raw).hexdigest(),verification=validate(case_root))
            checked=row['verification']
            expected='REJECTED' if variant=='LATE_DUPLICATE' else 'VALIDATED_REFERENCE_KEYS'
            if checked['status']!=expected or checked['key_rows_checked']!=count or checked['spool_bytes_read']!=count*ROW_BYTES:
                errors.append(f'{label}:REFERENCE_OUTCOME_MISMATCH')
            if variant=='LATE_DUPLICATE' and (checked.get('error')!='MAPPING_DUPLICATE_KEY'
                or checked.get('first_row_ordinal')!=0 or checked.get('duplicate_row_ordinal')!=count-1):
                errors.append(f'{label}:DUPLICATE_ORACLE_MISMATCH')
            cleanup_started=time.monotonic_ns();row['cleanup']=cleanup_case(case_root,generated)
            row['cleanup']['elapsed_ns']=time.monotonic_ns()-cleanup_started
        except (OSError,ValueError) as error:
            row['failure']=str(error);errors.append(f'{label}:REFERENCE_OR_CLEANUP_FAILED')
    if not errors:
        try:root.rmdir()
        except OSError as error:errors.append(f'REFERENCE_DIRECTORY_CLEANUP_FAILED:{error}')
    return {'schema_version':1,'scope':'PHYSICAL_FINITE_ASCII_KEY_SPOOL_NOT_NATIVE_MAPPING_LIFECYCLE',
        'cases':rows,'errors':errors,'checks_passed':not errors,'scratch_directory_removed':not root.exists(),
        'native_mapping_qualified':False,'performance_qualified':False,'b01_closed':False,'b02_closed':False}
