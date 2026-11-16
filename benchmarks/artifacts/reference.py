"""Bounded real-file PB-14 reference IO, never native durable handoff proof."""
import hashlib
import os
from pathlib import Path
import stat
import struct
import time

ROOT=Path(__file__).resolve().parents[2]
CHUNK=65536
SIZES=(1048576,5368709120)
DOMAIN=b'rustflow-pb14-reference-v1\0'


def parameters(path,size,purpose):
    if type(size) is not int or not 1<=size<=SIZES[-1]:raise ValueError('PAYLOAD_SIZE_BOUND')
    if purpose=='REFERENCE_FIXTURE':
        if size not in SIZES:raise ValueError('PAYLOAD_REFERENCE_SIZE')
    elif purpose=='CONTROL':
        if size>4*CHUNK:raise ValueError('PAYLOAD_CONTROL_SIZE')
    else:raise ValueError('PAYLOAD_PURPOSE')
    path=Path(path)
    parent=path.parent.resolve(strict=True)
    if not parent.is_relative_to(ROOT/'target') or path.name in ('','.','..'):raise ValueError('PAYLOAD_SCRATCH_SCOPE')
    info=parent.stat()
    if info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)&0o077:raise ValueError('PAYLOAD_PRIVATE_PARENT')
    return parent,path.name


def block(ordinal):
    return hashlib.sha256(DOMAIN+struct.pack('<Q',ordinal)).digest()*(CHUNK//32)


def stamp(info):
    return {'device':info.st_dev,'inode':info.st_ino,'size_bytes':info.st_size,
        'mtime_ns':info.st_mtime_ns,'ctime_ns':info.st_ctime_ns}


def regular_owned(info):
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=os.geteuid():
        raise ValueError('PAYLOAD_UNSAFE_FILE')


def report(operation,size,purpose):
    return {'schema_version':1,'operation':operation,'purpose':purpose,'size_bytes':size,'status':'FAILED',
        'bytes_written':0,'bytes_read':0,'payload_bytes_hashed':0,'pattern_seed_bytes_hashed':0,
        'pattern_bytes_generated':0,'file_fsyncs':0,'directory_fsyncs':0,
        'payload_buffer_bound_bytes':CHUNK if operation=='GENERATE' else 2*CHUNK,
        'native_handoff_qualified':False,'native_metadata_committed':False,'execution_authorized':False,
        'performance_qualified':False,'rss_bound_proven':False,'b01_closed':False,'b02_closed':False}


def generate(path,size,purpose='REFERENCE_FIXTURE'):
    parent,name=parameters(path,size,purpose)
    started=time.monotonic_ns();cpu=time.process_time_ns();result=report('GENERATE',size,purpose)
    directory=None;descriptor=None;digest=hashlib.sha256()
    try:
        directory=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
        available=os.fstatvfs(directory);result['available_bytes_before']=available.f_bavail*available.f_frsize
        if result['available_bytes_before']<size+32*1048576:raise ValueError('PAYLOAD_INSUFFICIENT_SCRATCH')
        descriptor=os.open(name,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_CLOEXEC|os.O_NOFOLLOW,0o600,dir_fd=directory)
        result['created_identity']=stamp(os.fstat(descriptor))
        for ordinal in range((size+CHUNK-1)//CHUNK):
            if time.monotonic_ns()-started>180_000_000_000:raise ValueError('PAYLOAD_COOPERATIVE_TIME_BUDGET')
            payload=block(ordinal);view=memoryview(payload)[:min(CHUNK,size-ordinal*CHUNK)]
            result['pattern_seed_bytes_hashed']+=len(DOMAIN)+8;result['pattern_bytes_generated']+=len(payload)
            position=0
            while position<len(view):
                count=os.write(descriptor,view[position:])
                if count<=0:raise ValueError('PAYLOAD_SHORT_WRITE')
                digest.update(view[position:position+count]);position+=count
                result['bytes_written']+=count;result['payload_bytes_hashed']+=count
            view.release();del view,payload
        os.fsync(descriptor);result['file_fsyncs']=1
        os.fsync(directory);result['directory_fsyncs']=1
        final=os.fstat(descriptor);regular_owned(final)
        if final.st_size!=size:raise ValueError('PAYLOAD_SIZE_MISMATCH')
        result.update(status='GENERATED',sha256=digest.hexdigest(),final_identity=stamp(final),
            allocated_bytes_observed=final.st_blocks*512,
            storage_note='FULL_LOGICAL_WRITES_NO_SEEK_OR_TRUNCATE; COMPRESSION_OR_DEDUP_MAY_REDUCE_PHYSICAL_ALLOCATION')
    except (OSError,ValueError) as error:
        result.update(error='PAYLOAD_DESTINATION_EXISTS' if isinstance(error,FileExistsError) else str(error),
            errno=getattr(error,'errno',None),observed_prefix_sha256=digest.hexdigest())
    finally:
        if descriptor is not None:os.close(descriptor)
        if directory is not None:os.close(directory)
    result.update(elapsed_ns=time.monotonic_ns()-started,cpu_ns=time.process_time_ns()-cpu,descriptors_closed=True)
    return result


def verify(path,size,expected_sha256,purpose='REFERENCE_FIXTURE'):
    parent,name=parameters(path,size,purpose)
    if (not isinstance(expected_sha256,str) or len(expected_sha256)!=64
        or any(value not in '0123456789abcdef' for value in expected_sha256)):raise ValueError('PAYLOAD_EXPECTED_DIGEST')
    started=time.monotonic_ns();cpu=time.process_time_ns();result=report('VERIFY',size,purpose)
    directory=None;descriptor=None;digest=hashlib.sha256()
    try:
        directory=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
        descriptor=os.open(name,os.O_RDONLY|os.O_CLOEXEC|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
        before=os.fstat(descriptor);regular_owned(before);result['identity_before']=stamp(before)
        if before.st_size!=size:raise ValueError('PAYLOAD_SIZE_MISMATCH')
        buffer=bytearray(CHUNK);view=memoryview(buffer)
        for ordinal in range((size+CHUNK-1)//CHUNK):
            if time.monotonic_ns()-started>180_000_000_000:raise ValueError('PAYLOAD_COOPERATIVE_TIME_BUDGET')
            wanted=min(CHUNK,size-ordinal*CHUNK);position=0
            while position<wanted:
                count=os.readv(descriptor,[view[position:wanted]])
                if count==0:raise ValueError('PAYLOAD_TRUNCATED_DURING_READ')
                position+=count;result['bytes_read']+=count
            digest.update(view[:wanted]);result['payload_bytes_hashed']+=wanted
            expected=block(ordinal)
            result['pattern_seed_bytes_hashed']+=len(DOMAIN)+8;result['pattern_bytes_generated']+=len(expected)
            agrees=buffer==expected if wanted==CHUNK else view[:wanted]==memoryview(expected)[:wanted]
            if not agrees:raise ValueError('PAYLOAD_PATTERN_MISMATCH')
            del expected
        after=os.fstat(descriptor);regular_owned(after);result['identity_after']=stamp(after)
        if stamp(before)!=stamp(after):raise ValueError('PAYLOAD_CHANGED_DURING_READ')
        if digest.hexdigest()!=expected_sha256:raise ValueError('PAYLOAD_DIGEST_MISMATCH')
        result.update(status='VERIFIED_REFERENCE_BYTES',sha256=digest.hexdigest(),
            writer_quiescence='NOT_ESTABLISHED_BY_THIS_READER',durable_reference='NOT_NATIVE_METADATA')
    except (OSError,ValueError) as error:
        result.update(status='REJECTED',error=str(error),errno=getattr(error,'errno',None),observed_prefix_sha256=digest.hexdigest())
    finally:
        if descriptor is not None:os.close(descriptor)
        if directory is not None:os.close(directory)
    result.update(elapsed_ns=time.monotonic_ns()-started,cpu_ns=time.process_time_ns()-cpu,descriptors_closed=True)
    return result


def remove_created(path,generated):
    """Unlink only this reference generator's unchanged owned inode in scratch."""
    path=Path(path);parent,name=parameters(path,generated['size_bytes'],generated['purpose'])
    directory=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
    try:
        before=os.stat(name,dir_fd=directory,follow_symlinks=False);regular_owned(before)
        if stamp(before)!=generated.get('final_identity'):raise ValueError('PAYLOAD_CLEANUP_IDENTITY_CHANGED')
        os.unlink(name,dir_fd=directory);os.fsync(directory)
        try:os.stat(name,dir_fd=directory,follow_symlinks=False)
        except FileNotFoundError:return {'removed':True,'absence_observed':True,'directory_fsyncs':1}
        raise ValueError('PAYLOAD_CLEANUP_ABSENCE_UNOBSERVED')
    finally:os.close(directory)


def reread(path,generated):
    """Separate read-path oracle with bounded work and retained failure costs."""
    size=generated['size_bytes'];parent,name=parameters(path,size,generated['purpose'])
    started=time.monotonic_ns();cpu=time.process_time_ns();descriptor=None;directory=None
    secondary=hashlib.sha256()
    result={'reader':'FILEIO_READINTO_SEPARATE_FULL_REREAD_SAME_HASHLIB_BACKEND','bytes_read':0,'payload_bytes_hashed':0,
        'matches':False,'payload_buffer_bound_bytes':32768,'implementation_independence':'READ_PATH_ONLY_NOT_CRYPTOGRAPHIC_BACKEND'}
    try:
        directory=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
        descriptor=os.open(name,os.O_RDONLY|os.O_CLOEXEC|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
        with os.fdopen(descriptor,'rb',buffering=0) as stream:
            descriptor=None
            before=os.fstat(stream.fileno());regular_owned(before)
            if stamp(before)!=generated['final_identity']:raise ValueError('PAYLOAD_SECONDARY_IDENTITY_CHANGED')
            buffer=bytearray(32768)
            while result['bytes_read']<size:
                if time.monotonic_ns()-started>180_000_000_000:raise ValueError('PAYLOAD_SECONDARY_COOPERATIVE_TIME_BUDGET')
                count=stream.readinto(memoryview(buffer)[:min(len(buffer),size-result['bytes_read'])])
                if not count:raise ValueError('PAYLOAD_SECONDARY_SHORT_READ')
                secondary.update(memoryview(buffer)[:count]);result['bytes_read']+=count;result['payload_bytes_hashed']+=count
            del buffer
            if stamp(os.fstat(stream.fileno()))!=stamp(before):raise ValueError('PAYLOAD_SECONDARY_CHANGED_DURING_READ')
        if secondary.hexdigest()!=generated['sha256']:raise ValueError('PAYLOAD_SECONDARY_DIGEST_MISMATCH')
        result['matches']=True
    except (OSError,ValueError) as error:result.update(error=str(error),errno=getattr(error,'errno',None))
    finally:
        if descriptor is not None:os.close(descriptor)
        if directory is not None:os.close(directory)
    result.update(sha256=secondary.hexdigest(),elapsed_ns=time.monotonic_ns()-started,cpu_ns=time.process_time_ns()-cpu,
        descriptors_closed=True)
    return result


def run_reference_pair(root):
    """Actual primary volumes, separate reread oracle and observed owned cleanup."""
    root=Path(root)
    if root.exists() or not root.parent.resolve().is_relative_to(ROOT/'target'):raise ValueError('PAYLOAD_NEW_SCRATCH_REQUIRED')
    root.mkdir(mode=0o700);rows=[]
    for size in SIZES:
        path=root/f'payload-{size}.bin';generated=generate(path,size)
        row={'size_bytes':size,'generation':generated,'verification':None,'independent_digest':None,'cleanup':None}
        rows.append(row)
        if generated['status']!='GENERATED':break
        checked=verify(path,size,generated['sha256']);row['verification']=checked
        if checked['status']!='VERIFIED_REFERENCE_BYTES':break
        row['independent_digest']=reread(path,generated)
        if not row['independent_digest']['matches']:break
        started=time.monotonic_ns()
        try:row['cleanup']=remove_created(path,generated)
        except (OSError,ValueError) as error:
            row['cleanup']={'removed':False,'absence_observed':False,'error':str(error)}
        row['cleanup']['elapsed_ns']=time.monotonic_ns()-started
        if not row['cleanup']['absence_observed']:break
    passed=len(rows)==2 and all(row['cleanup'] and row['cleanup']['absence_observed'] for row in rows)
    if passed:root.rmdir()
    return {'schema_version':1,'scope':'ACTUAL_LOGICAL_1MIB_5GIB_REFERENCE_IO_NOT_NATIVE_HANDOFF',
        'cases':rows,'checks_passed':passed,'scratch_directory_removed':passed and not root.exists(),
        'native_handoff_qualified':False,'performance_qualified':False,'b01_closed':False,'b02_closed':False}
