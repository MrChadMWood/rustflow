"""Bounded own-tree Linux/x86-64 native frontend lifecycle observer.

Observe actual private protocol syscalls, then release, hold or pidfd-kill an
identified native process. No attach, register rewrite or product testing bypass.
Observer interventions and cleanup signals are distinct from native parent death.
"""
import ctypes
import importlib.util
import json
import os
from pathlib import Path
import re
import select
import signal
import time
from frontend_access import AccessPolicy,PolicyFailure

ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('frontend_trace_api',ROOT/'benchmarks/startup/linux_trace.py')
trace=importlib.util.module_from_spec(spec);spec.loader.exec_module(trace)


def observe(argv,*,cwd,env,mode='control',boundary='input',timeout=10,max_stops=20000,protected_root=None,subject_kind='NATIVE_FRONTEND'):
    if subject_kind not in {'NATIVE_FRONTEND','REFERENCE_PROBE'}:raise ValueError('INVALID_SUBJECT_KIND')
    if subject_kind=='REFERENCE_PROBE' and (protected_root is None or mode!='control' or boundary!='input'):raise ValueError('INVALID_REFERENCE_PROFILE')
    if mode not in {'control','kill-helper','kill-parent','hold-helper'} or boundary not in {'exec','input','exit'} or not 0<timeout<=15 or not 0<max_stops<=20000:raise ValueError('INVALID_LIFECYCLE_PROFILE')
    if boundary=='exec' and mode!='kill-parent':raise ValueError('EARLY_EXEC_CONTROL_REQUIRES_PARENT_DEATH')
    argv=[os.fspath(value) for value in argv]
    if not argv or len(argv)>64 or not Path(argv[0]).is_absolute() or sum(len(os.fsencode(s)) for s in argv)>8192:raise ValueError('INVALID_LIFECYCLE_ARGUMENTS')
    if sum(len(os.fsencode(k))+len(os.fsencode(v)) for k,v in env.items())>32768:raise ValueError('ENVIRONMENT_LIMIT')
    report=dict(scope='NATIVE_PASSIVE_FRONTEND_LIFECYCLE_OBSERVER_ON_NOT_PERFORMANCE',mode=mode,boundary=boundary,argv=argv,status='REJECTED',error=None,cut=None,signals=[],signal_deliveries=[],adopted_reaps=[],helper_parent_observations=[],parent_death_get_value=None,native_parent_reaps=[],native_parent_control_eof=False,native_parent_kills=[],execs=[],limits=dict(seconds=timeout,stops=max_stops,processes=8,output_bytes_per_stream=65536,peek_bytes_per_read=16,cleanup_seconds=3))
    if subject_kind=='REFERENCE_PROBE':report['scope']='REFERENCE_ACCESS_DETECTOR_POSITIVE_CONTROL_ONLY_NOT_NATIVE_QUALIFICATION'
    report.update(subject_kind=subject_kind,helper_input_bytes_declared=None,helper_input_body_bytes=0,reference_parser_marker_observed=False)
    root=None;helper=None;owned=set();terminal={};handles={};pipes={};eof=set();buffers={'stdout':bytearray(),'stderr':bytearray()};pending={};held=set();initialized=set();stops=0;phase={};ready=False;armed=False;expected_body=None;body_written=0;control_fd=None;old_subreaper=None;allocated=set();parent_loss_deadline=None;access=None;root_launches=0;input_header=bytearray()
    started=time.monotonic();deadline=started+timeout
    response_header=bytearray()
    def pump():
        for fd,name in pipes.items():
            if fd in eof:continue
            for _ in range(16):
                try:data=os.read(fd,4096)
                except BlockingIOError:break
                if not data:eof.add(fd);break
                if len(buffers[name])+len(data)>65536:raise trace.TraceFailure('OUTPUT_LIMIT')
                buffers[name].extend(data)
    def signal_process(pid,reason):
        report['signals'].append(dict(pid=pid,signal=signal.SIGKILL,reason=reason))
        try:signal.pidfd_send_signal(handles[pid],signal.SIGKILL)
        except ProcessLookupError:pass
    def peek(pid,address,length):
        if not 0<length<=16:raise trace.TraceFailure('PEEK_LIMIT')
        output=bytearray()
        while len(output)<length:
            cursor=address+len(output);aligned=cursor&~7
            word=ptrace(c['PTRACE_PEEKDATA'],pid,aligned)&((1<<64)-1)
            output.extend(word.to_bytes(8,'little')[cursor&7:][:length-len(output)])
        return bytes(output)
    def bounded_proc(pid,name,cap):
        with Path(f'/proc/{pid}/{name}').open('rb') as stream:data=stream.read(cap+1)
        if len(data)>cap:raise trace.TraceFailure('PROC_LIMIT')
        return data.decode('utf-8')
    def cut(pid):
        nonlocal parent_loss_deadline
        if report['cut'] is not None:return
        status=bounded_proc(pid,'status',4096)
        if not re.search(r'^PPid:\s+'+str(root)+r'\s*$',status,re.M):raise trace.TraceFailure('HELPER_PARENT_BINDING_CHANGED')
        channel=os.readlink(f'/proc/{pid}/fd/1')
        if not channel.startswith('socket:['):raise trace.TraceFailure('HELPER_CHANNEL_NOT_SOCKET')
        if boundary!='exec' and (not armed or not ready or report['parent_death_get_value']!=signal.SIGKILL or root not in report['helper_parent_observations']):raise trace.TraceFailure('HELPER_SETUP_NOT_OBSERVED')
        report['cut']=dict(boundary={'exec':'HELPER_EXEC_BEFORE_NATIVE_ENTRY','input':'HELPER_INPUT_HEADER_ENTRY','exit':'HELPER_EXIT_ENTRY_AFTER_COMPLETE_RESPONSE'}[boundary],pid=pid,parent_pid=root,channel=channel,parent_death_set_success=armed,ready_write_success=ready,response_body_bytes_written=body_written,response_body_bytes_declared=expected_body,observed_limits=bounded_proc(pid,'limits',4096))
        if mode=='kill-helper':held.add(pid);signal_process(pid,'SUBJECT_HELPER_DEATH')
        elif mode=='kill-parent':
            held.add(pid)
            signal_process(root,'SUBJECT_PARENT_DEATH');parent_loss_deadline=time.monotonic()+1
        elif mode=='hold-helper':held.add(pid)
    try:
        c,arch,calls,ptrace,manifest,prctl=trace.host_api();report['host_api']=manifest
        if len(list(Path('/proc/self/task').iterdir()))!=1 or signal.getsignal(signal.SIGCHLD)!=signal.SIG_DFL:raise trace.TraceFailure('OBSERVER_NOT_SINGLE_DEFAULT_SIGCHLD')
        with Path('/usr/include/linux/prctl.h').open() as stream:header=stream.read(65537)
        match=re.search(r'^#define\s+PR_GET_CHILD_SUBREAPER\s+(\d+)\b',header,re.M)
        if not match or len(header)>65536:raise trace.TraceFailure('UNSUPPORTED_SUBREAPER_HEADERS')
        get_death=re.search(r'^#define\s+PR_GET_PDEATHSIG\s+(\d+)\b',header,re.M)
        if not get_death:raise trace.TraceFailure('UNSUPPORTED_PARENT_DEATH_HEADERS')
        c['PR_GET_PDEATHSIG']=int(get_death[1])
        previous=ctypes.c_int();prctl(int(match[1]),ctypes.addressof(previous));old_subreaper=previous.value
        prctl(c['PR_SET_CHILD_SUBREAPER'],1)
        image=Path(argv[0]).stat();image_identity=(image.st_dev,image.st_ino)
        if protected_root is not None:
            namespace=json.loads((ROOT/'contracts/namespace-helper.json').read_text())['path'];status=Path(namespace).stat()
            access=AccessPolicy(protected_root,subject_kind=subject_kind,image_identity=image_identity,namespace_identity=(status.st_dev,status.st_ino))
            report['access']=access.report
        max_fd=os.sysconf('SC_OPEN_MAX')
        if not 3<max_fd<=1048576:raise trace.TraceFailure('DESCRIPTOR_RANGE')
        out_r,out_w=os.pipe2(os.O_CLOEXEC);err_r,err_w=os.pipe2(os.O_CLOEXEC);null=os.open('/dev/null',os.O_RDONLY|os.O_CLOEXEC);allocated.update((out_r,out_w,err_r,err_w,null))
        observer=os.getpid();report['observer_pid']=observer;root=os.fork()
        if root==0:
            try:
                prctl(c['PR_SET_PDEATHSIG'],signal.SIGKILL)
                if os.getppid()!=observer:os._exit(125)
                os.setsid();os.chdir(cwd);os.dup2(null,0);os.dup2(out_w,1);os.dup2(err_w,2);os.closerange(3,max_fd)
                ptrace(c['PTRACE_TRACEME'],0);os.kill(os.getpid(),signal.SIGSTOP);os.execve(argv[0],argv,env)
            except BaseException:os._exit(125)
        owned.add(root);handles[root]=os.pidfd_open(root);phase[root]='BOOTSTRAP';report['root_pid']=root
        for fd in (out_w,err_w,null):os.close(fd);allocated.remove(fd)
        pipes={out_r:'stdout',err_r:'stderr'}
        for fd in pipes:os.set_blocking(fd,False)
        while owned-terminal.keys():
            pump()
            if time.monotonic()>=deadline:raise trace.TraceFailure('OBSERVER_DEADLINE')
            if parent_loss_deadline and time.monotonic()>=parent_loss_deadline and helper not in terminal:raise trace.TraceFailure('HELPER_SURVIVED_PARENT_DEATH')
            activity=False
            for pid in sorted(owned-terminal.keys()):
                try:found,status,usage=os.wait4(pid,os.WNOHANG|os.WUNTRACED)
                except ChildProcessError:continue
                if not found:continue
                activity=True
                if os.WIFEXITED(status) or os.WIFSIGNALED(status):
                    terminal[pid]=status;held.discard(pid)
                    if pid==root and boundary=='exec' and helper in held:
                        # No parent-death signal exists yet. After actual parent
                        # death, release the native entry so its parent check,
                        # not an observer helper signal, must refuse admission.
                        held.remove(helper);ptrace(c['PTRACE_SYSCALL'],helper)
                        parent_loss_deadline=time.monotonic()+1
                    continue
                stops+=1
                if stops>max_stops:raise trace.TraceFailure('OBSERVER_STOP_LIMIT')
                if not os.WIFSTOPPED(status):raise trace.TraceFailure('UNEXPECTED_WAIT_STATUS')
                stop=os.WSTOPSIG(status);event=status>>16;deliver=0
                if pid not in initialized:
                    if stop!=signal.SIGSTOP:raise trace.TraceFailure('MISSING_INITIAL_STOP')
                    initialized.add(pid);ptrace(c['PTRACE_SETOPTIONS'],pid,0,c['options'])
                elif event==c['PTRACE_EVENT_EXEC']:
                    pending.pop(pid,None)
                    target=Path(f'/proc/{pid}/exe').stat();native=(target.st_dev,target.st_ino)==image_identity
                    label=('REFERENCE' if subject_kind=='REFERENCE_PROBE' else 'ROOT') if pid==root and native else ('HELPER' if native else 'NAMESPACE_LAUNCHER')
                    if pid!=root and native:
                        if helper not in (None,pid):raise trace.TraceFailure('MULTIPLE_NATIVE_HELPERS')
                        helper=pid
                    phase[pid]=label;report['execs'].append(dict(pid=pid,role=label,device=target.st_dev,inode=target.st_ino))
                    if len(report['execs'])>16:raise trace.TraceFailure('EXEC_LIMIT')
                    if pid==helper and boundary=='exec':cut(pid)
                elif event in {c[name] for name in ('PTRACE_EVENT_FORK','PTRACE_EVENT_VFORK','PTRACE_EVENT_CLONE')}:
                    if pid==helper:raise trace.TraceFailure('UNEXPECTED_HELPER_DESCENDANT')
                    child=ctypes.c_ulong();ptrace(c['PTRACE_GETEVENTMSG'],pid,0,ctypes.byref(child))
                    if len(owned)>=8 or child.value in owned:raise trace.TraceFailure('PROCESS_LIMIT')
                    owned.add(child.value);handles[child.value]=os.pidfd_open(child.value);phase[child.value]='LAUNCHER_SETUP'
                    if pid==root:root_launches+=1
                elif stop==signal.SIGTRAP|0x80:
                    info=trace.SyscallInfo();size=ptrace(c['PTRACE_GET_SYSCALL_INFO'],pid,ctypes.sizeof(info),ctypes.byref(info))
                    if info.arch!=arch:raise trace.TraceFailure('UNSUPPORTED_SYSCALL_ABI')
                    if info.op==c['PTRACE_SYSCALL_INFO_ENTRY']:
                        if size<80:raise trace.TraceFailure('TRUNCATED_ENTRY')
                        args=list(info.detail.entry.args);name=calls.get(info.detail.entry.nr)
                        if name is None:raise trace.TraceFailure('UNKNOWN_SYSCALL')
                        item=dict(name=name,args=args);pending[pid]=item
                        if access:
                            reason=access.entry(pid,phase.get(pid,'BOOTSTRAP'),name,args,peek=peek,ready=ready or report['reference_parser_marker_observed'],control_fd=control_fd,root_launches=root_launches)
                            if reason:
                                report['intervention']='KILLED_BEFORE_SYSCALL_EXECUTION'
                                raise trace.TraceFailure('FORBIDDEN_ACCESS_ENTRY:'+reason)
                        if subject_kind=='REFERENCE_PROBE' and pid==root and name=='write' and args[0]==1 and args[2]==23:
                            marker=peek(pid,args[1],16)+peek(pid,args[1]+16,7)
                            if marker==b'REFERENCE_PARSER_READY\n':item['kind']='REFERENCE_READY'
                        if pid==helper:
                            if name=='prctl' and args[0]==c['PR_SET_PDEATHSIG'] and args[1]==signal.SIGKILL:item['kind']='PDEATH'
                            elif name=='prctl' and args[0]==c['PR_GET_PDEATHSIG']:item['kind']='PDEATH_GET'
                            elif name=='write' and args[0]==1:
                                if args[2]==5:
                                    data=peek(pid,args[1],5)
                                    if data==b'YAML1':item['kind']='READY'
                                if 'kind' not in item and ready and len(response_header)<5:
                                    count=min(args[2],5-len(response_header))
                                    item.update(kind='RESPONSE_PREFIX',prefix=peek(pid,args[1],count))
                                elif 'kind' not in item and expected_body is not None:item['kind']='BODY'
                            elif name=='read' and args[0]==1 and ready:
                                item['kind']='INPUT_HEADER' if report['helper_input_bytes_declared'] is None else 'INPUT_BODY'
                            if boundary=='input' and name=='read' and args[0]==1 and args[2]==4 and ready:cut(pid)
                            elif boundary=='exit' and name=='exit_group' and expected_body and body_written==expected_body:cut(pid)
                        if pid==root and helper:
                            if name=='kill' and args[:2]==[helper,signal.SIGKILL]:item['kind']='NATIVE_KILL'
                    elif info.op==c['PTRACE_SYSCALL_INFO_EXIT']:
                        if size<33:raise trace.TraceFailure('TRUNCATED_EXIT')
                        item=pending.pop(pid,None);value=info.detail.exit.rval
                        if item:
                            kind=item.get('kind');args=item['args'];name=item['name']
                            if pid==helper:
                                if kind=='PDEATH' and value==0:armed=True
                                elif kind=='PDEATH_GET' and value==0:report['parent_death_get_value']=int.from_bytes(peek(pid,args[1],4),'little')
                                elif kind=='READY' and value==5:ready=True
                                elif kind=='RESPONSE_PREFIX' and value>0:
                                    count=min(value,len(item['prefix']))
                                    response_header.extend(item['prefix'][:count])
                                    if len(response_header)==5:
                                        if response_header[0]==0:
                                            expected_body=int.from_bytes(response_header[1:],'big')
                                            if not 0<expected_body<=65536:raise trace.TraceFailure('RESPONSE_OBSERVATION_LIMIT')
                                            body_written+=value-count
                                    elif value!=count:raise trace.TraceFailure('RESPONSE_OBSERVATION_LIMIT')
                                elif kind=='BODY' and value>0:body_written+=value
                                elif kind=='INPUT_HEADER' and value>0:
                                    if len(input_header)+value>4:raise trace.TraceFailure('INPUT_HEADER_OBSERVATION_LIMIT')
                                    input_header.extend(peek(pid,args[1],value))
                                    if len(input_header)==4:report['helper_input_bytes_declared']=int.from_bytes(input_header,'big')
                                elif kind=='INPUT_BODY' and value>0:report['helper_input_body_bytes']+=value
                                if name=='getppid' and value>0:
                                    if len(report['helper_parent_observations'])>=8:raise trace.TraceFailure('PARENT_OBSERVATION_LIMIT')
                                    report['helper_parent_observations'].append(value)
                            if pid==root:
                                if kind=='REFERENCE_READY' and value==23:
                                    report['reference_parser_marker_observed']=True;phase[pid]='REFERENCE_PARSER'
                                if name=='socketpair' and value==0:
                                    control_fd=int.from_bytes(peek(pid,args[3],8)[:4],'little',signed=True)
                                elif name in {'read','recvfrom'} and args[0]==control_fd and value==0:report['native_parent_control_eof']=True
                                elif name=='wait4' and value==helper:
                                    report['native_parent_reaps'].append(dict(pid=helper,wait_status=int.from_bytes(peek(pid,args[1],4),'little'),source='ACTUAL_NATIVE_PARENT_WAIT4_RETURN'))
                                elif kind=='NATIVE_KILL':report['native_parent_kills'].append(dict(pid=helper,return_value=value))
                    else:raise trace.TraceFailure('UNEXPECTED_SYSCALL_INFO')
                else:
                    if stop in {signal.SIGSTOP,signal.SIGTRAP} or len(report['signal_deliveries'])>=128:raise trace.TraceFailure('UNEXPECTED_SIGNAL_STOP:'+str(stop))
                    report['signal_deliveries'].append(dict(pid=pid,signal=stop));deliver=stop
                if pid not in terminal and pid not in held:ptrace(c['PTRACE_SYSCALL'],pid,0,deliver)
            if not activity:time.sleep(0.0001)
        if subject_kind=='NATIVE_FRONTEND' and report['cut'] is None:raise trace.TraceFailure('BOUNDARY_NOT_REACHED')
        if mode=='kill-parent' and any(row['pid']==helper for row in report['signals']):raise trace.TraceFailure('HELPER_DEATH_WAS_OBSERVER_INDUCED')
        report['status']='OBSERVED'
        if access:access.report['complete']=True
    except (trace.TraceFailure,PolicyFailure,OSError) as error:
        report['error']=str(error) if isinstance(error,(trace.TraceFailure,PolicyFailure)) else 'OBSERVER_OS_ERROR'
        report['primary_error']=report['error']
        if isinstance(error,OSError):report['errno']=error.errno
    finally:
        for pid in owned-terminal.keys():
            try:signal_process(pid,'ACCESS_POLICY_INTERVENTION' if access and access.report['violations'] else 'OBSERVER_FAILURE_CLEANUP')
            except (OSError,KeyError):pass
        cleanup=time.monotonic()+3
        while owned-terminal.keys() and time.monotonic()<cleanup:
            try:pump()
            except (OSError,trace.TraceFailure):pass
            for pid in sorted(owned-terminal.keys()):
                try:found,status,_=os.wait4(pid,os.WNOHANG|os.WUNTRACED)
                except ChildProcessError:continue
                if found and (os.WIFEXITED(status) or os.WIFSIGNALED(status)):terminal[pid]=status
            time.sleep(0.0001)
        drain=time.monotonic()+1
        # Tracer exit notification and a later subreaper adoption can require a
        # second wait. Observe actual removal, never equate ptrace notification
        # alone with the real parent's final reap.
        while any(Path(f'/proc/{pid}').exists() for pid in owned) and time.monotonic()<drain:
            for pid in owned:
                if not Path(f'/proc/{pid}').exists():continue
                try:found,status,_=os.wait4(pid,os.WNOHANG|os.WUNTRACED)
                except ChildProcessError:continue
                if found and (os.WIFEXITED(status) or os.WIFSIGNALED(status)):
                    terminal[pid]=status;report['adopted_reaps'].append(dict(pid=pid,exit_code=os.waitstatus_to_exitcode(status)))
            time.sleep(0.0001)
        drain=time.monotonic()+1
        while len(eof)<len(pipes) and time.monotonic()<drain:
            try:pump()
            except (OSError,trace.TraceFailure):break
            if len(eof)<len(pipes):time.sleep(0.0001)
        dead={str(pid):bool(select.select([handle],[],[],0)[0]) for pid,handle in handles.items()}
        absent={str(pid):not Path(f'/proc/{pid}').exists() for pid in owned}
        report['cleanup']=dict(known_pids=sorted(owned),terminal_waits={str(pid):os.waitstatus_to_exitcode(status) for pid,status in terminal.items()},pidfd_dead=dead,processes_absent=absent,output_eof=len(eof)==len(pipes),all_known_terminal=bool(owned) and owned==terminal.keys())
        if owned and not (owned==terminal.keys() and all(dead.values()) and all(absent.values()) and len(eof)==len(pipes)):
            report['status']='SHUTDOWN_UNRESOLVED';report['error']='SHUTDOWN_UNRESOLVED'
        for handle in handles.values():os.close(handle)
        for fd in allocated:os.close(fd)
        if old_subreaper is not None:prctl(c['PR_SET_CHILD_SUBREAPER'],old_subreaper)
    for name,data in buffers.items():report[name]=data.decode('utf-8',errors='replace')
    report['root_exit_code']=os.waitstatus_to_exitcode(terminal[root]) if root in terminal else None
    report['helper_pid']=helper;report['trace_stops']=stops;report['observer_wall_seconds']=time.monotonic()-started
    return report
