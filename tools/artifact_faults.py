"""Bounded Linux/x86-64 own-child durability syscall controls, development only.

Attach only to the caller's native example at its stdin pause, after producer
quiescence or after SQL genesis with no producer ever started.
Cancel one selected syscall BEFORE execution, observe ENOSYS, then deliver EIO
or ENOSPC to the real coordinator; alternatively kill at a successful syscall
exit stop without resuming userspace. Neither fault model qualifies device-full
or power loss. No production failpoint or successful-sync bypass.
"""
import ctypes
import errno
import hashlib
import importlib.util
import os
from pathlib import Path
import re
import select
import signal
import stat
import time

ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('artifact_trace_api',ROOT/'benchmarks/startup/linux_trace.py')
trace=importlib.util.module_from_spec(spec);spec.loader.exec_module(trace)

REGISTERS=('r15 r14 r13 r12 rbp rbx r11 r10 r9 r8 rax rcx rdx rsi rdi orig_rax '
           'rip cs eflags rsp ss fs_base gs_base ds es fs gs').split()


class Registers(ctypes.Structure):
    _fields_=[(name,ctypes.c_uint64) for name in REGISTERS]


class Iovec(ctypes.Structure):
    _fields_=[('base',ctypes.c_void_p),('length',ctypes.c_size_t)]


def api():
    constants,arch,calls,ptrace,manifest,_=trace.host_api()
    headers={}
    for name in ('sys/user.h','linux/elf.h','linux/ptrace.h','linux/fs.h'):
        with (Path('/usr/include')/name).open('rb') as stream:raw=stream.read(65537)
        if len(raw)>65536:raise trace.TraceFailure('HEADER_LIMIT')
        headers[name]=raw.decode('utf-8');manifest['headers_sha256'][name]=hashlib.sha256(raw).hexdigest()
    def number(text,name):
        match=re.search(r'^#define\s+'+name+r'\s+(0x[0-9a-fA-F]+|[0-9]+)\b',text,re.M)
        if not match:raise trace.TraceFailure('UNSUPPORTED_FAULT_HEADERS')
        return int(match[1],0)
    for name in ('PTRACE_SEIZE','PTRACE_INTERRUPT','PTRACE_GETREGSET','PTRACE_SETREGSET','PTRACE_EVENT_STOP'):
        constants[name]=number(headers['linux/ptrace.h'],name)
    constants['NT_PRSTATUS']=number(headers['linux/elf.h'],'NT_PRSTATUS')
    if not re.search(r'^#define\s+RENAME_NOREPLACE\s+\(1\s*<<\s*0\)',headers['linux/fs.h'],re.M):
        raise trace.TraceFailure('UNSUPPORTED_RENAME_FLAG')
    constants['RENAME_NOREPLACE']=1
    match=re.search(r'struct user_regs_struct\s*\{([^}]+)\}',headers['sys/user.h'])
    if not match or re.findall(r'unsigned long long int\s+(\w+)\s*;',match[1])!=REGISTERS:
        raise trace.TraceFailure('UNSUPPORTED_REGISTER_LAYOUT')
    if ctypes.sizeof(Registers)!=216 or ctypes.sizeof(Iovec)!=16:
        raise trace.TraceFailure('UNSUPPORTED_REGISTER_ABI')
    manifest.update(register_bytes=ctypes.sizeof(Registers),register_order=REGISTERS,
        observer='OWN_QUIESCENT_CHILD_PTRACE_SEIZE_REGSET',scope='COORDINATOR_ONLY_AFTER_PRODUCER_REAP')
    return constants,arch,calls,ptrace,manifest


def release_with_fault(process,workspace,boundary,*,intervention='error',observe_reads=False,observe_lock_close=False,observe_stage_create=False,quarantine_destination=None,initialization_descriptor=False,timeout=10,max_stops=12000):
    """Release an existing Popen child pause; retain bounded observation and cleanup."""
    if boundary not in {'control','stage-create','verify-read','file-sync','install','existing-file-sync','stage-unlink','directory-sync'} or not 0<timeout<=15 or not 0<max_stops<=20000:
        raise ValueError('INVALID_FAULT_PROFILE')
    if type(observe_reads) is not bool:raise ValueError('INVALID_READ_OBSERVATION')
    if type(observe_lock_close) is not bool:raise ValueError('INVALID_LOCK_OBSERVATION')
    if type(initialization_descriptor) is not bool:raise ValueError('INVALID_INITIALIZATION_OBSERVATION')
    if initialization_descriptor and (boundary not in {'control','file-sync','install','directory-sync'} or observe_reads or observe_stage_create or quarantine_destination is not None):
        raise ValueError('INVALID_INITIALIZATION_TRACE_PROFILE')
    if type(observe_stage_create) is not bool or (observe_stage_create!=(boundary=='stage-create')):
        raise ValueError('INVALID_STAGE_CREATE_OBSERVATION')
    if quarantine_destination is not None:
        if not isinstance(quarantine_destination,str) or not re.fullmatch(r'stage-quarantine-[0-9a-f]{32}',quarantine_destination):
            raise ValueError('INVALID_QUARANTINE_DESTINATION')
        if boundary not in {'control','file-sync','install','directory-sync'} or observe_reads:
            raise ValueError('INVALID_QUARANTINE_TRACE_PROFILE')
    observe_reads=observe_reads or boundary=='verify-read'
    if intervention not in {'error','kill-after'} or (intervention=='kill-after' and boundary=='control'):
        raise ValueError('INVALID_FAULT_INTERVENTION')
    workspace=Path(workspace).resolve();pid=process.pid
    report={'boundary':boundary,'pid':pid,'workspace':str(workspace),'status':'FAILED','error':None,
        'events':[],'injected':[],'cut':None,'intervention':intervention,'observe_reads':observe_reads,
        'observe_lock_close':observe_lock_close,'lock_release_observations':[],
        'observe_stage_create':observe_stage_create,
        'quarantine_destination':quarantine_destination,'operation_scope':'INITIALIZATION_FORMAT_DESCRIPTOR' if initialization_descriptor else 'STAGE_QUARANTINE' if quarantine_destination else 'ARTIFACT_BOUNDARIES_DEFAULT',
        'limits':{'seconds':timeout,'trace_stops':max_stops,'output_bytes_per_stream':16384},
        'qualification':'EXPLORATORY_PROCESS_DEATH_NOT_POWER_LOSS' if intervention=='kill-after' else 'EXPLORATORY_SYSCALL_ERROR_NOT_DEVICE_OR_POWER_LOSS'}
    if observe_lock_close:report['limits'].update(lock_descriptor_scan=128,lock_fdinfo_bytes=4096,lock_release_events=4)
    streams={'stdout':bytearray(),'stderr':bytearray()};pipes={process.stdout.fileno():'stdout',process.stderr.fileno():'stderr'}
    eof=set();pidfd=None;reaped=False;attached=False;stops=0;installed=False;directory_seen=False;pending=None
    existing=None;existing_synced=False;read_seen=False
    held_locks={}
    deadline=time.monotonic()+timeout
    stage_name='format.json.pending' if initialization_descriptor else 'artifact.stage.pending'
    def pump():
        for fd,name in pipes.items():
            if fd in eof:continue
            for _ in range(16):
                try:data=os.read(fd,4096)
                except BlockingIOError:break
                if not data:eof.add(fd);break
                if len(streams[name])+len(data)>16384:raise trace.TraceFailure('OUTPUT_LIMIT')
                streams[name].extend(data)
    def wait():
        while time.monotonic()<deadline:
            pump();found,status=os.waitpid(pid,os.WNOHANG|os.WUNTRACED)
            if found:return status
            time.sleep(0.0001)
        raise trace.TraceFailure('FAULT_TRACE_DEADLINE')
    def registers(value=None):
        registers=Registers() if value is None else value
        vector=Iovec(ctypes.addressof(registers),ctypes.sizeof(registers))
        request=c['PTRACE_GETREGSET'] if value is None else c['PTRACE_SETREGSET']
        ptrace(request,pid,c['NT_PRSTATUS'],ctypes.byref(vector))
        if vector.length!=ctypes.sizeof(registers):raise trace.TraceFailure('TRUNCATED_REGISTERS')
        return registers
    def path(pointer):
        raw=bytearray()
        for offset in range(0,256,8):
            word=ptrace(c['PTRACE_PEEKDATA'],pid,pointer+offset)
            chunk=(word&((1<<64)-1)).to_bytes(8,'little')
            raw.extend(chunk.split(b'\0',1)[0])
            if b'\0' in chunk:return os.fsdecode(bytes(raw))
        raise trace.TraceFailure('FAULT_PATH_LIMIT')
    def descriptor(fd):
        target=Path(f'/proc/{pid}/fd/{fd}')
        return os.readlink(target),target.stat()
    try:
        c,arch,calls,ptrace,manifest=api();report['host_api']=manifest
        if observe_stage_create:manifest['scope']='COORDINATOR_BEFORE_ANY_PRODUCER_SPAWN'
        if initialization_descriptor:manifest['scope']='COORDINATOR_AFTER_SQL_GENESIS_BEFORE_FORMAT_SEAL'
        if process.poll() is not None:raise trace.TraceFailure('CHILD_ALREADY_EXITED')
        status_text=Path(f'/proc/{pid}/status').read_text()
        if not re.search(r'^PPid:\s+'+str(os.getpid())+r'\s*$',status_text,re.M) or not re.search(r'^Threads:\s+1\s*$',status_text,re.M):
            raise trace.TraceFailure('NOT_OWN_SINGLE_THREADED_CHILD')
        if len(list(Path('/proc/self/task').iterdir()))!=1:raise trace.TraceFailure('OBSERVER_NOT_SINGLE_THREADED')
        pidfd=os.pidfd_open(pid)
        if observe_lock_close:
            with os.scandir(f'/proc/{pid}/fd') as directory:
                for index,entry in enumerate(directory):
                    if index>=128:raise trace.TraceFailure('LOCK_CLOSE_DESCRIPTOR_LIMIT')
                    target=os.readlink(entry.path)
                    if target not in {str(workspace/'owner.lock'),str(workspace/'retention.lock')}:continue
                    with Path(f'/proc/{pid}/fdinfo/{entry.name}').open('rb') as stream:raw=stream.read(4097)
                    if len(raw)>4096:raise trace.TraceFailure('LOCK_FDINFO_LIMIT')
                    locks=[line.decode('ascii') for line in raw.splitlines() if line.startswith(b'lock:')]
                    if locks:held_locks[int(entry.name)]={'lock':Path(target).name,'kernel_locks':locks}
            if len(held_locks)!=2 or {item['lock'] for item in held_locks.values()}!={'owner.lock','retention.lock'}:
                raise trace.TraceFailure('HELD_LOCK_DESCRIPTORS_NOT_IDENTIFIED')
            report['held_lock_descriptors']=held_locks
        for fd in pipes:os.set_blocking(fd,False)
        # Deliberately omit FORK/CLONE/VFORK tracing: producer already died/reaped.
        options=c['PTRACE_O_TRACESYSGOOD']|(1<<20)  # EXITKILL verified by host_api.
        ptrace(c['PTRACE_SEIZE'],pid,0,options);attached=True
        ptrace(c['PTRACE_INTERRUPT'],pid)
        status=wait()
        if not os.WIFSTOPPED(status) or status>>16!=c['PTRACE_EVENT_STOP']:
            raise trace.TraceFailure('MISSING_INTERRUPT_STOP')
        process.stdin.write('release\n');process.stdin.flush();process.stdin.close();process.stdin=None
        ptrace(c['PTRACE_SYSCALL'],pid)
        while True:
            status=wait()
            if os.WIFEXITED(status) or os.WIFSIGNALED(status):
                process.returncode=os.waitstatus_to_exitcode(status);reaped=True;break
            if report['cut'] is not None:raise trace.TraceFailure('CUT_DID_NOT_TERMINATE')
            stops+=1
            if stops>max_stops:raise trace.TraceFailure('FAULT_TRACE_STOP_LIMIT')
            if not os.WIFSTOPPED(status) or os.WSTOPSIG(status)!=(signal.SIGTRAP|0x80) or status>>16:
                raise trace.TraceFailure('UNEXPECTED_FAULT_STOP')
            info=trace.SyscallInfo()
            size=ptrace(c['PTRACE_GET_SYSCALL_INFO'],pid,ctypes.sizeof(info),ctypes.byref(info))
            if info.arch!=arch:raise trace.TraceFailure('UNSUPPORTED_FAULT_SYSCALL_ABI')
            if info.op==c['PTRACE_SYSCALL_INFO_ENTRY']:
                if size<80 or pending is not None:raise trace.TraceFailure('BAD_SYSCALL_ENTRY')
                name=calls.get(info.detail.entry.nr);args=info.detail.entry.args;event=None
                if name in trace.CREATION|{'execve','execveat'}:raise trace.TraceFailure('UNEXPECTED_POST_QUIESCENCE_CREATION')
                if name=='close' and observe_lock_close and int(args[0]) in held_locks:
                    target,_=descriptor(args[0])
                    if target in {str(workspace/'owner.lock'),str(workspace/'retention.lock')}:
                        databases=[]
                        with os.scandir(f'/proc/{pid}/fd') as directory:
                            for index,entry in enumerate(directory):
                                if index>=128:raise trace.TraceFailure('LOCK_CLOSE_DESCRIPTOR_LIMIT')
                                opened=os.readlink(entry.path).removesuffix(' (deleted)')
                                if opened in {str(workspace/name) for name in ('metadata.sqlite','metadata.sqlite-wal','metadata.sqlite-shm')}:
                                    databases.append({'fd':int(entry.name),'path':opened})
                        if len(report['lock_release_observations'])>=4:raise trace.TraceFailure('LOCK_CLOSE_EVENT_LIMIT')
                        report['lock_release_observations'].append({'lock':Path(target).name,'fd':int(args[0]),'open_database_descriptors':databases})
                        if databases:raise trace.TraceFailure('DATABASE_OPEN_AT_LOCK_RELEASE')
                if name=='openat' and observe_stage_create:
                    source=path(args[1])
                    if source=='artifact.stage.pending' and args[2]&os.O_CREAT:
                        target,metadata=descriptor(args[0]);required=os.O_RDWR|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW|os.O_CLOEXEC|os.O_NONBLOCK
                        if target!=str(workspace) or not stat.S_ISDIR(metadata.st_mode) or args[2]&required!=required or args[3]!=0o600:
                            raise trace.TraceFailure('UNEXPECTED_STAGE_CREATE_ARGUMENTS')
                        event={'boundary':'stage-create','syscall':name,'source':source,'flags':int(args[2]),'required_flags':required,
                            'mode':int(args[3]),'root_device':metadata.st_dev,'root_inode':metadata.st_ino}
                elif name=='read' and observe_reads and not read_seen:
                    target,metadata=descriptor(args[0])
                    if target==str(workspace/'artifact.stage.pending') and stat.S_ISREG(metadata.st_mode):
                        with Path(f'/proc/{pid}/fdinfo/{args[0]}').open('rb') as stream:raw=stream.read(4097)
                        position=re.search(rb'^pos:\s+([0-9]{1,20})\s*$',raw,re.M)
                        if len(raw)>4096 or not position or int(position[1])!=0 or not 0<args[2]<=65536:
                            raise trace.TraceFailure('UNEXPECTED_VERIFICATION_READ')
                        read_seen=True
                        event={'boundary':'verify-read','syscall':name,'fd':int(args[0]),'path':target,
                            'device':metadata.st_dev,'inode':metadata.st_ino,'stage_bytes':metadata.st_size,
                            'requested_bytes':int(args[2]),'offset_before':int(position[1])}
                elif name=='fsync':
                    target,metadata=descriptor(args[0])
                    kind='file-sync' if target==str(workspace/stage_name) and stat.S_ISREG(metadata.st_mode) else None
                    if quarantine_destination and target==str(workspace/quarantine_destination) and stat.S_ISREG(metadata.st_mode):
                        kind='file-sync'
                    if existing is not None and target==existing['path'] and stat.S_ISREG(metadata.st_mode):
                        kind='existing-file-sync'
                    if target==str(workspace) and stat.S_ISDIR(metadata.st_mode) and installed and not directory_seen:
                        kind='directory-sync';directory_seen=True
                    if kind:event={'boundary':kind,'syscall':name,'fd':int(args[0]),'path':target,'device':metadata.st_dev,'inode':metadata.st_ino}
                elif name=='renameat2':
                    source=path(args[1]);destination=path(args[3])
                    old,old_meta=descriptor(args[0]);new,new_meta=descriptor(args[2])
                    if source==stage_name and old==new==str(workspace):
                        valid_destination=destination=='format.json' if initialization_descriptor else destination==quarantine_destination if quarantine_destination else bool(re.fullmatch(r'blob-[0-9a-f]{64}',destination))
                        if args[4]!=c['RENAME_NOREPLACE'] or not valid_destination:
                            raise trace.TraceFailure('UNEXPECTED_INSTALL_ARGUMENTS')
                        if not stat.S_ISDIR(old_meta.st_mode) or (old_meta.st_dev,old_meta.st_ino)!=(new_meta.st_dev,new_meta.st_ino):
                            raise trace.TraceFailure('INSTALL_ROOT_MISMATCH')
                        event={'boundary':'install','syscall':name,'source':source,'destination':destination,'flags':int(args[4]),
                            'root_device':old_meta.st_dev,'root_inode':old_meta.st_ino}
                elif name=='unlinkat' and existing is not None:
                    source=path(args[1]);target,metadata=descriptor(args[0])
                    if source=='artifact.stage.pending' and target==str(workspace):
                        if not existing_synced:raise trace.TraceFailure('STAGE_UNLINK_BEFORE_EXISTING_SYNC')
                        if args[2]!=0 or not stat.S_ISDIR(metadata.st_mode) or (metadata.st_dev,metadata.st_ino)!=(existing['root_device'],existing['root_inode']):
                            raise trace.TraceFailure('UNEXPECTED_STAGE_UNLINK_ARGUMENTS')
                        event={'boundary':'stage-unlink','syscall':name,'source':source,'flags':int(args[2]),
                            'root_device':metadata.st_dev,'root_inode':metadata.st_ino}
                if event:
                    if len(report['events'])>=8:raise trace.TraceFailure('FAULT_EVENT_LIMIT')
                    report['events'].append(event);pending=event
                    if intervention=='error' and event['boundary']==boundary and not report['injected']:
                        regs=registers()
                        if regs.orig_rax!=info.detail.entry.nr:raise trace.TraceFailure('REGISTER_SYSCALL_MISMATCH')
                        regs.orig_rax=(1<<64)-1;registers(regs)
                        event['cancelled_before_execution']=True
            elif info.op==c['PTRACE_SYSCALL_INFO_EXIT']:
                if size<33:raise trace.TraceFailure('TRUNCATED_SYSCALL_EXIT')
                if pending:
                    pending['kernel_return']=info.detail.exit.rval
                    if pending.get('cancelled_before_execution'):
                        if info.detail.exit.rval!=-errno.ENOSYS or not info.detail.exit.is_error:
                            raise trace.TraceFailure('CANCEL_NOT_OBSERVED')
                        error=errno.ENOSPC if boundary in {'install','stage-create'} else errno.EIO
                        regs=registers();regs.rax=(-error)&((1<<64)-1);registers(regs)
                        if registers().rax!=regs.rax:raise trace.TraceFailure('ERRNO_NOT_DELIVERED')
                        pending['delivered_return']=-error;report['injected'].append(dict(pending))
                    elif pending['boundary']=='install':
                        if info.detail.exit.rval==0:installed=True
                        elif info.detail.exit.rval==-errno.EEXIST and quarantine_destination is None and not initialization_descriptor:
                            existing={'path':str(workspace/pending['destination']),
                                'root_device':pending['root_device'],'root_inode':pending['root_inode']}
                    elif pending['boundary']=='existing-file-sync' and info.detail.exit.rval==0:existing_synced=True
                    elif pending['boundary']=='stage-unlink' and info.detail.exit.rval==0:installed=True
                    elif quarantine_destination and pending['boundary']=='file-sync' and pending['path']==str(workspace/quarantine_destination) and info.detail.exit.rval==0:
                        installed=True  # Resuming an already-renamed retention intent.
                    if intervention=='kill-after' and pending['boundary']==boundary:
                        if pending['boundary']=='verify-read':success=0<info.detail.exit.rval<=pending['requested_bytes']
                        elif pending['boundary']=='stage-create':success=info.detail.exit.rval>=0
                        else:success=info.detail.exit.rval==0
                        if not success or info.detail.exit.is_error:
                            raise trace.TraceFailure('CUT_BOUNDARY_NOT_SUCCESSFUL')
                        # Remain at the exit stop: no return to coordinator code
                        # and no following metadata operation before SIGKILL.
                        signal.pidfd_send_signal(pidfd,signal.SIGKILL)
                        report['cut']=dict(pending,kill_sent_at_exit_stop=True)
                        pending=None
                        continue
                    pending=None
            else:raise trace.TraceFailure('UNEXPECTED_SYSCALL_INFO')
            ptrace(c['PTRACE_SYSCALL'],pid)
        if intervention=='kill-after':
            if report['cut'] is None:raise trace.TraceFailure('CUT_NOT_REACHED')
            if process.returncode!=-signal.SIGKILL:raise trace.TraceFailure('CUT_DEATH_NOT_OBSERVED')
        elif boundary!='control' and len(report['injected'])!=1:raise trace.TraceFailure('FAULT_NOT_REACHED')
        report['status']='OBSERVED'
    except (trace.TraceFailure,OSError,UnicodeError) as error:
        report['error']=str(error);report['status']='FAILED'
    finally:
        if not reaped and process.returncode is None:
            try:
                if pidfd is not None:signal.pidfd_send_signal(pidfd,signal.SIGKILL)
                else:process.kill()
            except ProcessLookupError:pass
            end=time.monotonic()+3
            while time.monotonic()<end:
                try:found,status=os.waitpid(pid,os.WNOHANG|os.WUNTRACED)
                except ChildProcessError:break
                if found and (os.WIFEXITED(status) or os.WIFSIGNALED(status)):
                    process.returncode=os.waitstatus_to_exitcode(status);reaped=True;break
                time.sleep(0.0001)
        end=time.monotonic()+1
        while len(eof)<len(pipes) and time.monotonic()<end:
            try:pump()
            except (OSError,trace.TraceFailure):break
            time.sleep(0.0001)
        report['cleanup']={'child_reaped':reaped,'pidfd_dead':pidfd is not None and bool(select.select([pidfd],[],[],0)[0]),'output_eof':len(eof)==len(pipes)}
        if not all(report['cleanup'].values()):report['status']='SHUTDOWN_UNRESOLVED'
        if pidfd is not None:os.close(pidfd)
        for fd in pipes:os.set_blocking(fd,True)
    report.update(exit_code=process.returncode,trace_stops=stops,attached=attached,
        **{name:data.decode('utf-8',errors='replace') for name,data in streams.items()})
    return report
