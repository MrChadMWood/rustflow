"""Own-child Linux/x86-64 syscall observer; development tooling, not a sandbox.

Only the explicitly launched, single-threaded child is traced. Forbidden startup
syscall entries are recorded then killed BEFORE execution, not silently skipped.
Header identities, bounds, intervention and actual cleanup remain in each report.
"""
import ctypes
import errno
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import select
import signal
import time


class TraceFailure(Exception):
    pass


class Entry(ctypes.Structure):
    _fields_=[('nr',ctypes.c_uint64),('args',ctypes.c_uint64*6)]


class Exit(ctypes.Structure):
    _fields_=[('rval',ctypes.c_int64),('is_error',ctypes.c_uint8)]


class Detail(ctypes.Union):
    _fields_=[('entry',Entry),('exit',Exit),('storage',ctypes.c_uint64*8)]


class SyscallInfo(ctypes.Structure):
    _fields_=[('op',ctypes.c_uint8),('reserved',ctypes.c_uint8),('flags',ctypes.c_uint16),
        ('arch',ctypes.c_uint32),('ip',ctypes.c_uint64),('sp',ctypes.c_uint64),('detail',Detail)]


def host_api():
    if platform.system()!='Linux' or platform.machine()!='x86_64' or ctypes.sizeof(ctypes.c_void_p)!=8 or ctypes.sizeof(ctypes.c_long)!=8:
        raise TraceFailure('UNSUPPORTED_TRACE_ABI')
    headers={}
    for name in ('linux/ptrace.h','asm/unistd_64.h','linux/audit.h','linux/elf-em.h','linux/prctl.h'):
        path=Path('/usr/include')/name
        with path.open('rb') as stream:raw=stream.read(65537)
        if len(raw)>65536:raise TraceFailure('HEADER_LIMIT')
        headers[name]=(raw.decode('ascii'),hashlib.sha256(raw).hexdigest())
    ptrace=headers['linux/ptrace.h'][0]
    def number(text,name):
        match=re.search(r'^#define\s+'+re.escape(name)+r'\s+(0x[0-9a-fA-F]+|[0-9]+)\b',text,re.M)
        if not match:raise TraceFailure('UNSUPPORTED_TRACE_HEADERS')
        return int(match[1],0)
    names=('PTRACE_TRACEME','PTRACE_PEEKDATA','PTRACE_SYSCALL','PTRACE_SETOPTIONS',
        'PTRACE_GETEVENTMSG','PTRACE_GET_SYSCALL_INFO','PTRACE_SYSCALL_INFO_ENTRY','PTRACE_SYSCALL_INFO_EXIT',
        'PTRACE_EVENT_EXEC','PTRACE_EVENT_FORK','PTRACE_EVENT_VFORK','PTRACE_EVENT_CLONE','PTRACE_O_TRACESYSGOOD')
    constants={name:number(ptrace,name) for name in names}
    for name in ('PR_SET_PDEATHSIG','PR_SET_CHILD_SUBREAPER'):
        constants[name]=number(headers['linux/prctl.h'][0],name)
    if not re.search(r'#define\s+PTRACE_O_EXITKILL\s+\(1\s*<<\s*20\)',ptrace):
        raise TraceFailure('UNSUPPORTED_TRACE_HEADERS')
    constants['options']=constants['PTRACE_O_TRACESYSGOOD']|(1<<20)
    for name in ('PTRACE_EVENT_EXEC','PTRACE_EVENT_FORK','PTRACE_EVENT_VFORK','PTRACE_EVENT_CLONE'):
        constants['options']|=1<<constants[name]
    arch=number(headers['linux/elf-em.h'][0],'EM_X86_64')|number(headers['linux/audit.h'][0],'__AUDIT_ARCH_64BIT')|number(headers['linux/audit.h'][0],'__AUDIT_ARCH_LE')
    calls={int(value):name for name,value in re.findall(r'^#define\s+__NR_([a-zA-Z0-9_]{1,64})\s+([0-9]+)\s*$',headers['asm/unistd_64.h'][0],re.M)}
    if not calls or len(calls)>512 or ctypes.sizeof(SyscallInfo)!=88 or SyscallInfo.detail.offset!=24:
        raise TraceFailure('UNSUPPORTED_TRACE_ABI')
    libc=ctypes.CDLL(None,use_errno=True)
    libc.ptrace.argtypes=[ctypes.c_uint,ctypes.c_uint,ctypes.c_void_p,ctypes.c_void_p]
    libc.ptrace.restype=ctypes.c_long
    libc.prctl.argtypes=[ctypes.c_int,ctypes.c_ulong,ctypes.c_ulong,ctypes.c_ulong,ctypes.c_ulong]
    libc.prctl.restype=ctypes.c_int
    def prctl(option,value):
        if libc.prctl(option,value,0,0,0)==-1:raise OSError(ctypes.get_errno(),'prctl')
    def call(request,pid,address=0,data=0):
        ctypes.set_errno(0)
        result=libc.ptrace(request,pid,address,data)
        error=ctypes.get_errno()
        if result==-1 and error:raise OSError(error,'ptrace')
        return result
    return constants,arch,calls,call,{
        'abi':'LINUX_X86_64_GET_SYSCALL_INFO','expected_audit_arch':arch,
        'headers_sha256':{name:value[1] for name,value in headers.items()},
        'syscall_info_bytes':ctypes.sizeof(SyscallInfo),'syscall_detail_offset':SyscallInfo.detail.offset,
        'libc':platform.libc_ver(),'python':platform.python_version()},prctl


NETWORK={'socket','socketpair','connect','accept','accept4','bind','listen','sendto','recvfrom','sendmsg',
    'recvmsg','sendmmsg','recvmmsg','shutdown','getsockname','getpeername','getsockopt','setsockopt'}
CREATION={'clone','clone3','fork','vfork'}
INDIRECT={'io_uring_setup','io_uring_enter','io_uring_register','open_by_handle_at','name_to_handle_at',
    'ptrace','bpf','unshare','setns','mount','pivot_root','chroot'}
PATH0={'open','creat','stat','lstat','access','readlink','statfs','chdir','unlink','mkdir','rmdir','truncate'}
PATH1={'openat','openat2','newfstatat','faccessat','faccessat2','readlinkat','statx','unlinkat','mkdirat'}


def observe(argv, *, cwd, env, protected_root, timeout=10.0, max_stops=8192, output_cap=16384):
    """Return an explicit bounded observation, retaining failure and cleanup state.

    Inputs are trusted sanitized fixture arguments, not arbitrary hostile code.
    No attach, privilege change, target register rewrite or subprocess tracer.
    """
    argv=[os.fspath(value) for value in argv]; cwd=Path(cwd).absolute(); protected=Path(protected_root).absolute()
    if not (0<timeout<=15 and 0<max_stops<=20000 and 0<output_cap<=16384) or not argv or len(argv)>64:
        raise ValueError('INVALID_TRACE_PROFILE')
    if sum(len(os.fsencode(value)) for value in argv)>8192 or not Path(argv[0]).is_absolute():
        raise ValueError('INVALID_TRACE_ARGUMENTS')
    if sum(len(os.fsencode(k))+len(os.fsencode(v)) for k,v in env.items())>32768:
        raise ValueError('TRACE_ENVIRONMENT_LIMIT')
    report={'argv':argv,'cwd':str(cwd),'protected_root':str(protected),'status':'FAILED','error':None,
        'observer':'OWN_CHILD_PTRACE_SYSCALL_ENTRY','intervention':'NONE','target_exec_events':0,
        'syscall_entries':0,'syscall_counts':{},'network_attempts':0,'task_creation_attempts':0,
        'secondary_exec_attempts':0,'protected_path_attempts':0,'files':[],
        'limits':{'timeout_seconds':str(timeout),'max_stops':max_stops,'output_bytes_per_stream':output_cap,
            'path_evidence_bytes':65536,'path_events':512},
        'timing_use':'OBSERVER_ON_DIAGNOSTIC_NOT_A_LATENCY_SAMPLE'}
    pid=None; pidfd=None; pidfds={}; owned=set(); reaped={}; pipes={}; streams={'stdout':bytearray(),'stderr':bytearray()}
    discarded={'stdout':0,'stderr':0}; eof=set(); setup=False; root_status=None; allocated=set()
    started=time.monotonic(); deadline=started+timeout; phase='SETUP'; stops=0; path_budget=65536
    def pump():
        over=False
        for fd,name in pipes.items():
            if fd in eof:continue
            while True:
                try:data=os.read(fd,4096)
                except BlockingIOError:break
                if not data:eof.add(fd); break
                room=max(0,output_cap-len(streams[name])); streams[name].extend(data[:room])
                discarded[name]+=max(0,len(data)-room); over|=len(data)>room
        return over
    try:
        constants,arch,calls,ptrace,manifest,prctl=host_api(); report['host_api']=manifest
        if str(protected)!=os.path.realpath(protected) or not protected.is_dir():
            raise TraceFailure('PROTECTED_ROOT_NOT_CANONICAL_DIRECTORY')
        if len(list(Path('/proc/self/task').iterdir()))!=1:raise TraceFailure('TRACER_NOT_SINGLE_THREADED')
        if signal.getsignal(signal.SIGCHLD)!=signal.SIG_DFL:raise TraceFailure('TRACER_SIGCHLD_NOT_DEFAULT')
        expected_exe=os.path.realpath(argv[0]); max_fd=os.sysconf('SC_OPEN_MAX')
        with os.scandir('/proc/self/fd') as directory:
            for count,entry in enumerate(directory):
                if count>=1024:raise TraceFailure('TRACER_DESCRIPTOR_LIMIT')
                max_fd=max(max_fd,int(entry.name)+16)
        if not 3<max_fd<=1048576:raise TraceFailure('UNSUPPORTED_DESCRIPTOR_RANGE')
        output_r,output_w=os.pipe2(os.O_CLOEXEC); allocated.update((output_r,output_w))
        error_r,error_w=os.pipe2(os.O_CLOEXEC); allocated.update((error_r,error_w))
        null=os.open('/dev/null',os.O_RDONLY|os.O_CLOEXEC); allocated.add(null)
        parent_pid=os.getpid(); pid=os.fork()
        if pid==0:
            try:
                prctl(constants['PR_SET_PDEATHSIG'],signal.SIGKILL)
                if os.getppid()!=parent_pid:os._exit(125)
                os.setsid(); os.chdir(cwd)
                os.dup2(null,0); os.dup2(output_w,1); os.dup2(error_w,2); os.closerange(3,max_fd)
                ptrace(constants['PTRACE_TRACEME'],0); os.kill(os.getpid(),signal.SIGSTOP)
                os.execve(argv[0],argv,env)
            except OSError as error:
                os.write(2,f'TRACE_SETUP_ERROR:{error.errno}\n'.encode()); os._exit(125)
            except BaseException:os._exit(125)
        owned.add(pid); report['pid']=pid
        for fd in (output_w,error_w,null):os.close(fd); allocated.remove(fd)
        pipes={output_r:'stdout',error_r:'stderr'}
        for fd in pipes:os.set_blocking(fd,False)
        pidfd=os.pidfd_open(pid); pidfds[pid]=pidfd
        while True:
            if pump():raise TraceFailure('OUTPUT_LIMIT')
            if time.monotonic()>=deadline:raise TraceFailure('TRACE_DEADLINE')
            observed,status,usage=os.wait4(pid,os.WNOHANG|os.WUNTRACED)
            if not observed:time.sleep(0.0001); continue
            if os.WIFEXITED(status) or os.WIFSIGNALED(status):
                reaped[pid]=status; root_status=status
                report['root_wait4']={'user_seconds':str(usage.ru_utime),'system_seconds':str(usage.ru_stime),
                    'maxrss_kib_including_pre_exec_setup':usage.ru_maxrss}
                break
            stops+=1
            if stops>max_stops:raise TraceFailure('TRACE_STOP_LIMIT')
            if not os.WIFSTOPPED(status):raise TraceFailure('UNEXPECTED_WAIT_STATUS')
            stop=os.WSTOPSIG(status); event=status>>16
            if not setup:
                if stop!=signal.SIGSTOP:raise TraceFailure('MISSING_SETUP_STOP')
                setup=True; phase='PRE_EXEC'
                ptrace(constants['PTRACE_SETOPTIONS'],pid,0,constants['options'])
            elif event==constants['PTRACE_EVENT_EXEC']:
                if phase!='PRE_EXEC':raise TraceFailure('UNEXPECTED_EXEC_EVENT')
                image=os.readlink(f'/proc/{pid}/exe')
                if image!=expected_exe:raise TraceFailure('WRONG_EXEC_IMAGE')
                report['exec_image']=image; report['target_exec_events']+=1; phase='TARGET'
            elif event in {constants[name] for name in ('PTRACE_EVENT_FORK','PTRACE_EVENT_VFORK','PTRACE_EVENT_CLONE')}:
                child=ctypes.c_ulong(); ptrace(constants['PTRACE_GETEVENTMSG'],pid,0,ctypes.byref(child))
                owned.add(child.value)
                try:pidfds[child.value]=os.pidfd_open(child.value)
                except OSError:pass  # Killing the root also stops same-thread-group tasks.
                raise TraceFailure('UNEXPECTED_DESCENDANT')
            elif stop==signal.SIGTRAP|0x80:
                info=SyscallInfo()
                size=ptrace(constants['PTRACE_GET_SYSCALL_INFO'],pid,ctypes.sizeof(info),ctypes.byref(info))
                report['observed_audit_arch']=info.arch
                if info.arch!=arch:raise TraceFailure('UNSUPPORTED_SYSCALL_ABI')
                if info.op==constants['PTRACE_SYSCALL_INFO_ENTRY']:
                    if size<80:raise TraceFailure('TRUNCATED_SYSCALL_INFO')
                    number=info.detail.entry.nr; args=info.detail.entry.args; name=calls.get(number)
                    if name is None:raise TraceFailure('UNKNOWN_SYSCALL')
                    if phase=='TARGET':
                        report['syscall_entries']+=1
                        report['syscall_counts'][name]=report['syscall_counts'].get(name,0)+1
                    violation=None
                    if name in CREATION:
                        report['task_creation_attempts']+=1; violation='TASK_CREATION_ENTRY'
                    elif name in NETWORK:
                        report['network_attempts']+=1; violation='NETWORK_ENTRY'
                    elif name in INDIRECT:violation='INDIRECT_CAPABILITY_ENTRY'
                    elif name in {'execve','execveat'}:
                        if phase!='PRE_EXEC' or name!='execve':
                            report['secondary_exec_attempts']+=1; violation='SECONDARY_EXEC_ENTRY'
                    if violation:
                        report['offending_syscall']=name; report['intervention']='KILLED_BEFORE_SYSCALL_EXECUTION'
                        raise TraceFailure(violation)
                    if phase=='TARGET' and name in PATH0|PATH1:
                        pointer=args[0] if name in PATH0 else args[1]; raw=bytearray()
                        while len(raw)<4096:
                            address=pointer+len(raw)
                            word=ptrace(constants['PTRACE_PEEKDATA'],pid,address&~7)
                            chunk=(word&((1<<64)-1)).to_bytes(8,'little')[address&7:]
                            raw.extend(chunk.split(b'\0',1)[0])
                            if len(raw)>=4096:raise TraceFailure('PATH_STRING_LIMIT')
                            if b'\0' in chunk:break
                        else:raise TraceFailure('PATH_STRING_LIMIT')
                        path_budget-=len(raw)+1
                        if path_budget<0 or len(report['files'])>=512:raise TraceFailure('PATH_WORK_LIMIT')
                        try:path=bytes(raw).decode('utf-8')
                        except UnicodeDecodeError:raise TraceFailure('UNSUPPORTED_PATH_ENCODING')
                        original_path=path
                        base=os.readlink(f'/proc/{pid}/cwd')
                        if name in PATH1 and not os.path.isabs(path):
                            directory=ctypes.c_int(args[0]&0xffffffff).value
                            if directory!=-100:base=os.readlink(f'/proc/{pid}/fd/{directory}')
                        for prefix in ('/proc/self/','/proc/thread-self/'):
                            if path.startswith(prefix):path=f'/proc/{pid}/'+path[len(prefix):]
                        resolved=os.path.normpath(os.path.join(base,path))
                        canonical=resolved
                        if not (resolved==str(protected) or resolved.startswith(str(protected)+'/')):
                            # O_PATH follows local aliases without reading FIFO/device data.
                            # Resolve the nearest existing parent for non-existent leaves.
                            tail=[]; candidate=resolved
                            while os.path.isabs(candidate):
                                if time.monotonic()>=deadline:raise TraceFailure('TRACE_DEADLINE')
                                try:handle=os.open(candidate,os.O_PATH|os.O_CLOEXEC)
                                except OSError as error:
                                    if error.errno not in (errno.ENOENT,errno.ENOTDIR):raise
                                    parent,leaf=os.path.split(candidate)
                                    if parent==candidate:raise TraceFailure('UNRESOLVED_PATH')
                                    tail.insert(0,leaf); candidate=parent; continue
                                try:canonical=os.path.join(os.readlink(f'/proc/self/fd/{handle}'),*tail)
                                finally:os.close(handle)
                                break
                        path_budget-=len(os.fsencode(resolved))+len(os.fsencode(canonical))+len(name)+80
                        if path_budget<0:raise TraceFailure('PATH_WORK_LIMIT')
                        report['files'].append({'syscall':name,'path':original_path,
                            'resolved_lexical':resolved,'resolved_local':canonical})
                        resolved=canonical
                        if resolved==str(protected) or resolved.startswith(str(protected)+'/'):
                            report['protected_path_attempts']+=1; report['offending_syscall']=name
                            report['intervention']='KILLED_BEFORE_SYSCALL_EXECUTION'
                            raise TraceFailure('PROTECTED_PATH_ENTRY')
                elif info.op!=constants['PTRACE_SYSCALL_INFO_EXIT']:raise TraceFailure('UNEXPECTED_SYSCALL_STOP')
            else:raise TraceFailure('UNEXPECTED_SIGNAL_STOP')
            ptrace(constants['PTRACE_SYSCALL'],pid)
        report['status']='OBSERVED' if report['target_exec_events']==1 else 'BLOCKED'
        if report['status']=='BLOCKED':report['error']='TARGET_EXEC_NOT_OBSERVED'
    except (TraceFailure,OSError) as error:
        report['error']=str(error) if isinstance(error,TraceFailure) else 'TRACE_OS_ERROR'
        if isinstance(error,OSError):report['errno']=error.errno
        report['status']='BLOCKED' if pid is None or not setup else 'REJECTED'
    finally:
        if pid is not None and pid not in reaped:
            if report['intervention']=='NONE':report['intervention']='KILLED_FOR_OBSERVER_FAILURE'
            for child in owned-reaped.keys():
                try:
                    if child in pidfds:signal.pidfd_send_signal(pidfds[child],signal.SIGKILL)
                    elif child==pid and not setup:os.kill(child,signal.SIGKILL)
                except ProcessLookupError:pass
            cleanup_deadline=time.monotonic()+3
            while owned-reaped.keys() and time.monotonic()<cleanup_deadline:
                pump()
                for child in list(owned-reaped.keys()):
                    try:found,status,_=os.wait4(child,os.WNOHANG|os.WUNTRACED)
                    except ChildProcessError:continue
                    if found and (os.WIFEXITED(status) or os.WIFSIGNALED(status)):
                        reaped[child]=status
                        if child==pid:root_status=status
                time.sleep(0.0001)
        drain_deadline=time.monotonic()+1
        while len(eof)<len(pipes) and time.monotonic()<drain_deadline:
            pump()
            if len(eof)<len(pipes):time.sleep(0.0001)
        dead=bool(pidfd is not None and select.select([pidfd],[],[],0)[0])
        report['cleanup']={'known_pids':sorted(owned),'reaped_pids':sorted(reaped),
            'all_known_pids_reaped':bool(owned) and owned==reaped.keys(),
            'root_pidfd_dead':dead,'output_eof':len(eof)==len(pipes)}
        if owned and not (owned==reaped.keys() and dead and len(eof)==len(pipes)):
            report['status']='SHUTDOWN_UNRESOLVED'; report['error']='SHUTDOWN_UNRESOLVED'
        for descriptor in pidfds.values():os.close(descriptor)
        for fd in allocated:os.close(fd)
    for name,data in streams.items():
        report[name]=data.decode('utf-8',errors='replace'); report[name+'_hex']=data.hex()
        report[name+'_discarded_bytes']=discarded[name]
    if any(discarded.values()) and report['status']=='OBSERVED':
        report['status']='REJECTED'; report['error']='OUTPUT_LIMIT'
    report['exit_code']=os.waitstatus_to_exitcode(root_status) if root_status is not None else None
    report['trace_stops']=stops; report['observer_wall_ns']=round((time.monotonic()-started)*1_000_000_000)
    return report
