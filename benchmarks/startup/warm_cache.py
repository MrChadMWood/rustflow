"""Read-only selected-file cache preparation and instantaneous Linux residency.

No global cache eviction, page locking, warm-performance approval or cold claim.
Linux may mask non-owned file residency; those bitmaps never certify this lane.
"""
import ctypes
import hashlib
import mmap
import os
from pathlib import Path
import platform
import re
import stat
import struct
import time


def _api():
    if platform.system()!='Linux' or platform.machine()!='x86_64' or ctypes.sizeof(ctypes.c_void_p)!=8:
        raise ValueError('UNSUPPORTED_CACHE_OBSERVER_ABI')
    with Path('/usr/include/sys/mman.h').open('rb') as stream:header=stream.read(65537)
    if len(header)>65536 or b'extern int mincore' not in header:raise ValueError('UNSUPPORTED_MINCORE_HEADER')
    libc=ctypes.CDLL(None,use_errno=True)
    libc.mincore.argtypes=[ctypes.c_void_p,ctypes.c_size_t,ctypes.POINTER(ctypes.c_ubyte)]
    libc.mincore.restype=ctypes.c_int
    page=os.sysconf('SC_PAGE_SIZE')
    if not 0<page<=65536 or page&(page-1):raise ValueError('UNSUPPORTED_PAGE_SIZE')
    return libc,page,{'sys_mman_header_sha256':hashlib.sha256(header).hexdigest(),'libc':platform.libc_ver(),
        'kernel':platform.release(),'page_size':page,'mapping':'PRIVATE_COPY_NOT_WRITTEN','residency_scope':'INSTANTANEOUS_NOT_LOCKED'}


def validate_entries(entries, *, timeout=10.0, max_file_bytes=64*1024*1024, total_bytes=128*1024*1024):
    """Validate the complete declaration before any cache or filesystem operation."""
    if not isinstance(entries,list) or not 1<=len(entries)<=32 or type(timeout) not in (int,float) or not 0<timeout<=10:
        raise ValueError('INVALID_CACHE_PROFILE')
    if any(type(value) is not int or not 0<value<=maximum for value,maximum in ((max_file_bytes,64*1024*1024),(total_bytes,128*1024*1024))):
        raise ValueError('INVALID_CACHE_PROFILE')
    declared=0; paths=set()
    for entry in entries:
        if not isinstance(entry,dict) or set(entry)!={'path','sha256','size_bytes'}:raise ValueError('INVALID_CACHE_ENTRY')
        path=entry['path'];size=entry['size_bytes']
        if not isinstance(path,str) or not Path(path).is_absolute() or len(os.fsencode(path))>4096 or path in paths:
            raise ValueError('INVALID_CACHE_PATH')
        if type(size) is not int or not 0<size<=max_file_bytes:raise ValueError('CACHE_SIZE_LIMIT')
        if not isinstance(entry['sha256'],str) or not re.fullmatch('[0-9a-f]{64}',entry['sha256']):raise ValueError('INVALID_CACHE_DIGEST')
        paths.add(path);declared+=size
        if declared>total_bytes:raise ValueError('CACHE_TOTAL_LIMIT')


def prepare(entries, *, timeout=10.0, max_file_bytes=64*1024*1024, total_bytes=128*1024*1024):
    validate_entries(entries, timeout=timeout, max_file_bytes=max_file_bytes, total_bytes=total_bytes)
    started=time.perf_counter_ns();deadline=started+round(timeout*1_000_000_000)
    libc,page,api=_api(); rows=[]; read_bytes=0; maps_open=maps_closed=fds_open=fds_closed=0; identities=set()
    def snapshot(fd,size,visible):
        nonlocal maps_open,maps_closed
        mapping=mmap.mmap(fd,size,access=mmap.ACCESS_COPY);maps_open+=1;view=None
        try:
            view=ctypes.c_ubyte.from_buffer(mapping);address=ctypes.addressof(view)
            if address%page:raise ValueError('UNALIGNED_CACHE_MAPPING')
            pages=(size+page-1)//page;vector=(ctypes.c_ubyte*pages)()
            ctypes.set_errno(0)
            if libc.mincore(address,size,vector)==-1:raise OSError(ctypes.get_errno(),'mincore')
            resident=sum(bool(value&1) for value in vector)
            return {'total_pages':pages,'raw_kernel_resident_pages':resident,
                'observable_resident_pages':resident if visible else None,
                'visibility':'OWNER_MATCH_LOCAL_CANDIDATE' if visible else 'UNVERIFIED_PERMISSION_MASKING_POSSIBLE'}
        finally:
            del view;mapping.close();maps_closed+=1
    def identity(info):return (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)
    for entry in entries:
        row={'path':entry['path'],'expected_sha256':entry['sha256'],'status':'FAILED','bytes_read':0};descriptor=None
        try:
            if time.perf_counter_ns()>=deadline:raise TimeoutError('CACHE_PREPARATION_DEADLINE')
            if os.path.realpath(entry['path'])!=entry['path']:raise ValueError('CACHE_PATH_NOT_CANONICAL')
            descriptor=os.open(entry['path'],os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW|os.O_CLOEXEC);fds_open+=1
            before=os.fstat(descriptor)
            if not stat.S_ISREG(before.st_mode) or before.st_size!=entry['size_bytes']:raise ValueError('CACHE_FILE_TYPE_OR_SIZE_MISMATCH')
            if (before.st_dev,before.st_ino) in identities:raise ValueError('DUPLICATE_CACHE_INODE')
            identities.add((before.st_dev,before.st_ino));visible=before.st_uid==os.geteuid()
            row.update(device=before.st_dev,inode=before.st_ino,owner_uid=before.st_uid,observer_uid=os.geteuid(),size_bytes=before.st_size,
                       mtime_ns=before.st_mtime_ns,ctime_ns=before.st_ctime_ns)
            row['before']=snapshot(descriptor,before.st_size,visible)
            digest=hashlib.sha256();offset=0
            while offset<before.st_size:
                if time.perf_counter_ns()>=deadline:raise TimeoutError('CACHE_PREPARATION_DEADLINE')
                data=os.pread(descriptor,min(65536,before.st_size-offset),offset)
                if not data:raise ValueError('CACHE_FILE_CHANGED')
                digest.update(data);offset+=len(data);row['bytes_read']+=len(data);read_bytes+=len(data)
            row['observed_sha256']=digest.hexdigest();after=os.fstat(descriptor)
            row['metadata_unchanged']=identity(before)==identity(after)
            if not row['metadata_unchanged'] or digest.hexdigest()!=entry['sha256']:raise ValueError('CACHE_FILE_IDENTITY_MISMATCH')
            row['after']=snapshot(descriptor,after.st_size,visible)
            row['status']='OBSERVED' if visible else 'UNVERIFIABLE_PERMISSION_MASKING'
        except (OSError,ValueError,TimeoutError) as error:
            row['error']='CACHE_PREPARATION_DEADLINE' if isinstance(error,TimeoutError) else str(error) if isinstance(error,ValueError) else 'CACHE_OS_ERROR'
            if isinstance(error,OSError):row['errno']=error.errno
        finally:
            if descriptor is not None:os.close(descriptor);fds_closed+=1
        rows.append(row)
    verified=all(row['status']=='OBSERVED' and row['after']['observable_resident_pages']==row['after']['total_pages'] for row in rows)
    return {'scope':'SELECTED_FILE_PAGE_SNAPSHOT_ONLY','status':'OBSERVED_SELECTED_FILE_PAGES' if verified else
        ('FAILED' if any(row['status']=='FAILED' for row in rows) else 'UNVERIFIABLE_OR_INCOMPLETE_RESIDENCY'),
        'selected_file_page_residency_verified':verified,'warm_regime_qualified':False,'cold_regime_qualified':False,
        'preparation_bytes_read':read_bytes,'preparation_wall_ns':time.perf_counter_ns()-started,'api':api,'files':rows,
        'cleanup':{'all_mappings_closed':maps_open==maps_closed,'all_descriptors_closed':fds_open==fds_closed},
        'caveat':'Snapshots can be stale immediately; ownership visibility and metadata checks do not prove immutable content or uninterrupted residency'}


def observe(prepared, *, deadline_ns):
    """Observe prepared identities without reading/hashing file contents or warming pages.

    The caller owns a single absolute deadline across all observations. Metadata
    equality is a change detector, not an immutable-content or continuous-cache proof.
    """
    files=prepared.get('files') if isinstance(prepared,dict) else None
    if (type(deadline_ns) is not int or deadline_ns<=0 or not isinstance(files,list)
            or not 1<=len(files)<=32):
        raise ValueError('INVALID_CACHE_OBSERVATION')
    entries=[]
    for row in files:
        if (row.get('status') not in ('OBSERVED','UNVERIFIABLE_PERMISSION_MASKING')
                or row.get('metadata_unchanged') is not True
                or row.get('observed_sha256')!=row.get('expected_sha256')):
            raise ValueError('CACHE_PREPARATION_REQUIRED')
        for key in ('device','inode','size_bytes','owner_uid','mtime_ns','ctime_ns'):
            if type(row.get(key)) is not int:raise ValueError('INVALID_CACHE_OBSERVATION')
        entries.append({'path':row['path'],'sha256':row['expected_sha256'],'size_bytes':row['size_bytes']})
    validate_entries(entries)
    started=time.perf_counter_ns()
    libc,page,api=_api()
    rows=[]
    for original in files:
        row={'path':original['path'],'status':'FAILED'}
        fd=None
        mapping=None
        view=None
        try:
            if time.perf_counter_ns()>=deadline_ns:raise ValueError('CACHE_OBSERVATION_DEADLINE')
            if os.path.realpath(original['path'])!=original['path']:raise ValueError('CACHE_PATH_NOT_CANONICAL')
            fd=os.open(original['path'],os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW|os.O_CLOEXEC)
            before=os.fstat(fd)
            keys=('device','inode','size_bytes','owner_uid','mtime_ns','ctime_ns')
            def identity(info):
                return (info.st_dev,info.st_ino,info.st_size,info.st_uid,info.st_mtime_ns,info.st_ctime_ns)
            if not stat.S_ISREG(before.st_mode) or identity(before)!=tuple(original[key] for key in keys):
                raise ValueError('CACHE_FILE_IDENTITY_MISMATCH')
            mapping=mmap.mmap(fd,before.st_size,access=mmap.ACCESS_COPY)
            view=ctypes.c_ubyte.from_buffer(mapping)
            pages=(before.st_size+page-1)//page
            vector=(ctypes.c_ubyte*pages)()
            ctypes.set_errno(0)
            if libc.mincore(ctypes.addressof(view),before.st_size,vector)==-1:
                raise OSError(ctypes.get_errno(),'mincore')
            if identity(os.fstat(fd))!=identity(before):raise ValueError('CACHE_FILE_IDENTITY_MISMATCH')
            if time.perf_counter_ns()>=deadline_ns:raise ValueError('CACHE_OBSERVATION_DEADLINE')
            visible=before.st_uid==os.geteuid()
            resident=sum(bool(value&1) for value in vector)
            row.update(status='OBSERVED' if visible else 'UNVERIFIABLE_PERMISSION_MASKING',
                       total_pages=pages,raw_kernel_resident_pages=resident,
                       observable_resident_pages=resident if visible else None,
                       metadata_unchanged=True)
        except (OSError,ValueError) as error:
            row['error']=str(error) if isinstance(error,ValueError) else 'CACHE_OS_ERROR'
            if isinstance(error,OSError):row['errno']=error.errno
        finally:
            del view
            if mapping is not None:mapping.close()
            if fd is not None:os.close(fd)
        rows.append(row)
    verified=all(row['status']=='OBSERVED' and row['observable_resident_pages']==row['total_pages'] for row in rows)
    return {'status':'FAILED' if any(row['status']=='FAILED' for row in rows) else
            ('OBSERVED_SELECTED_FILE_PAGES' if verified else 'UNVERIFIABLE_OR_INCOMPLETE_RESIDENCY'),
            'files':rows,'selected_file_page_residency_verified':verified,
            'file_content_bytes_read':0,'observation_wall_ns':time.perf_counter_ns()-started,
            'api':api,'warm_regime_qualified':False,'cold_regime_qualified':False}


def elf_interpreter(binary):
    path=Path(binary).resolve(strict=True)
    descriptor=os.open(path,os.O_RDONLY|os.O_CLOEXEC|os.O_NONBLOCK|os.O_NOFOLLOW)
    try:
        size=os.fstat(descriptor).st_size;header=os.pread(descriptor,64,0)
        if len(header)!=64 or header[:6]!=b'\x7fELF\x02\x01' or struct.unpack_from('<H',header,18)[0]!=62:
            raise ValueError('UNSUPPORTED_STARTUP_ELF')
        offset=struct.unpack_from('<Q',header,32)[0];entry_size,count=struct.unpack_from('<HH',header,54)
        if entry_size!=56 or not 0<count<=128 or offset+count*entry_size>size:raise ValueError('INVALID_ELF_PROGRAM_HEADERS')
        interpreter=None
        for index in range(count):
            item=os.pread(descriptor,56,offset+index*56)
            if len(item)!=56:raise ValueError('TRUNCATED_ELF_HEADER')
            if struct.unpack_from('<I',item)[0]!=3:continue
            location=struct.unpack_from('<Q',item,8)[0];length=struct.unpack_from('<Q',item,32)[0]
            if interpreter is not None or not 1<length<=4096 or location+length>size:raise ValueError('INVALID_ELF_INTERPRETER')
            raw=os.pread(descriptor,length,location)
            if len(raw)!=length or raw[-1:]!=b'\0' or b'\0' in raw[:-1]:raise ValueError('INVALID_ELF_INTERPRETER')
            interpreter=Path(raw[:-1].decode('utf-8'))
            if not interpreter.is_absolute():raise ValueError('INVALID_ELF_INTERPRETER')
        return str(interpreter.resolve(strict=True)) if interpreter is not None else None
    finally:os.close(descriptor)


def closure(binary,trace):
    binary=str(Path(binary).resolve(strict=True))
    if trace.get('status')!='OBSERVED' or trace.get('exit_code')!=0 or trace.get('exec_image')!=binary:
        raise ValueError('UNQUALIFIED_TRACE_FOR_CACHE_DISCOVERY')
    if any(trace.get(key)!=0 for key in ('network_attempts','task_creation_attempts','secondary_exec_attempts','protected_path_attempts')):
        raise ValueError('UNQUALIFIED_TRACE_FOR_CACHE_DISCOVERY')
    interpreter=elf_interpreter(binary);paths={binary};excluded=[]
    if interpreter is not None:paths.add(interpreter)
    for observed in trace.get('files',[]):
        name=observed.get('resolved_local','')
        if not name.startswith('/'):excluded.append({'path':name,'reason':'NON_FILESYSTEM_DESCRIPTOR'});continue
        path=Path(name)
        try:info=path.stat()
        except FileNotFoundError:excluded.append({'path':name,'reason':'OBSERVED_NONEXISTENT_PROBE'});continue
        if stat.S_ISREG(info.st_mode):paths.add(str(path.resolve(strict=True)))
        else:excluded.append({'path':name,'reason':'NONREGULAR_NOT_FILE_PAGE_INPUT'})
    if len(paths)>32:raise ValueError('CACHE_CLOSURE_LIMIT')
    entries=[];total=0
    for name in sorted(paths):
        size=Path(name).stat().st_size;total+=size
        if not 0<size<=64*1024*1024 or total>128*1024*1024:raise ValueError('CACHE_CLOSURE_BYTES_LIMIT')
        digest=hashlib.sha256();read=0
        descriptor=os.open(name,os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW|os.O_CLOEXEC)
        try:
            info=os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or info.st_size!=size:raise ValueError('CACHE_CLOSURE_FILE_CHANGED')
            while read<size:
                data=os.pread(descriptor,min(65536,size-read),read)
                if not data:raise ValueError('CACHE_CLOSURE_FILE_CHANGED')
                digest.update(data);read+=len(data)
            if os.fstat(descriptor).st_size!=size:raise ValueError('CACHE_CLOSURE_FILE_CHANGED')
        finally:os.close(descriptor)
        entries.append({'path':name,'sha256':digest.hexdigest(),'size_bytes':size})
    return {'scope':'ELF_AND_SUCCESSFUL_TRACE_SELECTED_REGULAR_FILES','entries':entries,'interpreter':interpreter,
        'excluded':excluded,'discovery_hashing_touched_files':True,'warm_regime_qualified':False}
