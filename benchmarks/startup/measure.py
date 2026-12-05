"""Bounded untraced help/version pilots. No statistical or release acceptance."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import select
import shutil
import signal
import stat
import tempfile
import time

ROOT=Path(__file__).resolve().parents[2]
MODES={'plain':(), 'json':('--json',),
    'observation_off':('--json','--startup-observation','--no-startup-timing'),
    'observation_on':('--json','--startup-observation')}


def _text(path, cap=4096):
    try:
        with Path(path).open('rb') as stream:data=stream.read(cap+1)
    except OSError as error:return {'status':'UNAVAILABLE','errno':error.errno}
    if len(data)>cap:return {'status':'LIMIT_EXCEEDED'}
    return {'status':'OBSERVED','value':data.decode('utf-8',errors='replace').strip()}


def _hardware():
    affinity=sorted(os.sched_getaffinity(0))
    if len(affinity)>1024:raise ValueError('HARDWARE_AFFINITY_LIMIT')
    governors={str(cpu):_text(f'/sys/devices/system/cpu/cpu{cpu}/cpufreq/scaling_governor') for cpu in affinity[:8]}
    thermal={}; truncated=False
    for path in Path('/sys/class/thermal').glob('thermal_zone*/temp'):
        if len(thermal)==16:truncated=True; break
        thermal[str(path)]=_text(path)
    membership=_text('/proc/self/cgroup'); mounts=_text('/proc/self/mountinfo',65536)
    cgroup={'status':'UNRESOLVED','membership':membership}
    if membership['status']=='OBSERVED' and mounts['status']=='OBSERVED':
        member=next((line[3:] for line in membership['value'].splitlines() if line.startswith('0::')),None)
        for line in mounts['value'].splitlines():
            left,separator,right=line.partition(' - ')
            if not separator or not right.startswith('cgroup2 '):continue
            fields=left.split()
            if len(fields)<5 or member is None:continue
            def unescape(value):
                return re.sub(r'\\(040|011|012|134)',lambda match:chr(int(match[1],8)),value)
            base,mount=unescape(fields[3]),unescape(fields[4])
            if base!='/' and member!=base and not member.startswith(base+'/'):continue
            relative=member[len(base):].lstrip('/') if base!='/' else member.lstrip('/')
            if '..' in Path(relative).parts:continue
            selected=Path(mount)/relative
            cgroup={'status':'RESOLVED_CANDIDATE','path':str(selected),
                'cpu.max':_text(selected/'cpu.max'),'memory.max':_text(selected/'memory.max'),
                'cpuset.cpus.effective':_text(selected/'cpuset.cpus.effective')}
            break
    memory=_text('/proc/meminfo',65536)
    if memory['status']=='OBSERVED':
        memory={'status':'OBSERVED','selected_fields':{line.split(':',1)[0]:line.split(':',1)[1].strip()
            for line in memory['value'].splitlines() if line.split(':',1)[0] in {'MemTotal','MemAvailable','SwapFree'}}}
    return {'platform':platform.platform(),'machine':platform.machine(),'logical_cpu_count':os.cpu_count(),
        'affinity_cpu_ids':affinity,'governor_samples':governors,'governors_complete':len(affinity)<=8,
        'thermal_samples':thermal,'thermal_status':'OBSERVED' if thermal else 'UNAVAILABLE',
        'thermal_samples_truncated':truncated,
        'cgroup_v2':cgroup,'memory':memory,'cpu_pressure':_text('/proc/pressure/cpu'),
        'background_interference':'UNCONTROLLED','hardware_profile_approved':False}


def _hash(path):
    digest=hashlib.sha256(); total=0
    with path.open('rb') as stream:
        while chunk:=stream.read(65536):
            total+=len(chunk)
            if total>128*1024*1024:raise ValueError('EXECUTABLE_HASH_LIMIT')
            digest.update(chunk)
    return {'sha256':digest.hexdigest(),'size_bytes':total}


def _clock(name):
    info=time.get_clock_info(name)
    return {'implementation':info.implementation,'monotonic':info.monotonic,'adjustable':info.adjustable,
        'reported_resolution_seconds':str(info.resolution),'resolution_is_not_accuracy':True}


def _u64(value):
    if not isinstance(value,str) or not re.fullmatch(r'0|[1-9][0-9]{0,19}',value) or int(value)>2**64-1:
        raise ValueError('INVALID_COUNTER')
    return int(value)


def _valid_version(text):
    historical = 'Rustflow development 0.0.0 (identity lf/1; unqualified)'
    alpha = r'RustFlow [0-9]+\.[0-9]+\.[0-9]+-alpha\.[0-9]+ \(identity lf/1\)'
    return text == historical or re.fullmatch(alpha, text) is not None


def _valid_text(operation, text):
    if operation in ('version', '--version'):
        return _valid_version(text)
    return text.startswith('Rustflow development')


def _validate(sample):
    raw=bytes.fromhex(sample['stdout_hex']); mode=sample['mode']
    if mode=='plain':
        if not _valid_text(sample['operation'], raw.decode('utf-8').removesuffix('\n')):
            raise ValueError('INVALID_TEXT_RESPONSE')
        return
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:raise ValueError('DUPLICATE_JSON_KEY')
            result[key]=value
        return result
    def constant(_):raise ValueError('INVALID_JSON_NUMBER')
    response=json.loads(raw.decode('utf-8'),object_pairs_hook=pairs,parse_constant=constant)
    if not isinstance(response,dict) or type(response.get('schema_version')) is not int or response['schema_version']!=1:
        raise ValueError('INVALID_COMMAND_RESULT')
    if response.get('operation')!=sample['operation'] or response.get('operation_status')!='OK' or response.get('error') is not None:
        raise ValueError('INVALID_OPERATION_RESULT')
    if not re.fullmatch(r'command:r128:[0-9a-f]{32}',response.get('command_id','')):raise ValueError('INVALID_COMMAND_ID')
    if response.get('outcomes')!={key:'NOT_APPLICABLE' for key in ('execution','required_outputs','checks','publication','shutdown')}:
        raise ValueError('INVALID_OUTCOMES')
    data=response.get('data')
    if (not isinstance(data,dict) or not isinstance(data.get('text'),str)
            or not _valid_text(sample['operation'], data['text'])):
        raise ValueError('INVALID_RESPONSE_DATA')
    if mode=='json':
        if 'startup_observation' in data:raise ValueError('UNEXPECTED_OPTIONAL_OBSERVATION')
        return
    observation=data.pop('startup_observation',None)
    if not isinstance(observation,dict) or type(observation.get('schema_version')) is not int or observation['schema_version']!=1 or observation.get('scope')!='HELP_VERSION_DISPATCH_ONLY':
        raise ValueError('INVALID_STARTUP_OBSERVATION')
    if observation.get('timing_scope')!='POST_ARGUMENT_PARSE_THROUGH_PRIMARY_RESPONSE_CONSTRUCTION' or observation.get('counter_source')!='INSTRUMENTED_DISPATCH_NOT_OS_SYSCALL_OBSERVATION':
        raise ValueError('INVALID_OBSERVATION_SCOPE')
    timing=mode=='observation_on'
    if observation.get('timing_enabled') is not timing:raise ValueError('INVALID_TIMING_MODE')
    if timing:
        elapsed=_u64(observation.get('elapsed_ns'))
        if elapsed>sample['launch_through_reap_ns']:raise ValueError('NATIVE_TIMER_EXCEEDS_PARENT_WALL')
        sample['native_dispatch_elapsed_ns']=elapsed
        sample['native_timer_contained_in_parent_wall']=True
    elif observation.get('elapsed_ns') is not None:raise ValueError('UNEXPECTED_OPTIONAL_TIMING')
    counters=observation.get('operation_counters',{})
    for name in ('workspace_opens','python_starts','network_calls','cloud_clients','async_pools','blocking_pools'):
        if _u64(counters.get(name))!=0:raise ValueError('HEAVY_OPERATION_REPORTED')
    if _u64(counters.get('dispatches'))!=1 or _u64(counters.get('essential_records'))!=1 or counters.get('failed') is not False:
        raise ValueError('INVALID_ESSENTIAL_ACCOUNTING')
    primary=json.dumps(response,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()+b'\n'
    if _u64(counters.get('essential_bytes'))!=len(primary) or not 0<_u64(counters.get('storage_bytes'))<=128:
        raise ValueError('INVALID_ESSENTIAL_BYTES')
    if _u64(counters.get('essential_limit_bytes'))!=16384:raise ValueError('UNEXPECTED_CANDIDATE_BOUND')


def _sample(binary, operation, mode, env, deadline_ns, output_cap, capture_budget):
    row={'operation':operation,'mode':mode,'argv':[str(binary),operation,*MODES[mode]],'status':'LAUNCH_FAILED',
        'pid':None,'exit_code':None,'wait4':None,'cleanup':{'reaped':False,'pidfd_dead':False,'output_eof':False}}
    prepared=time.perf_counter_ns(); parent_cpu=time.process_time_ns(); allocated=set(); pipes={}; eof=set()
    buffers={'stdout':bytearray(),'stderr':bytearray()}; discarded={'stdout':0,'stderr':0}
    pid=None; descriptor=None; reaped=False; problem=None; usage=None; launched=None; reaped_at=None; eof_at=None
    def pump():
        nonlocal problem
        for fd,name in pipes.items():
            if fd in eof:continue
            try:data=os.read(fd,4096)
            except BlockingIOError:continue
            if not data:eof.add(fd); continue
            available=min(output_cap-len(buffers[name]),capture_budget-sum(map(len,buffers.values())))
            retained=max(0,min(len(data),available)); buffers[name].extend(data[:retained])
            discarded[name]+=len(data)-retained
            if retained<len(data):problem='OUTPUT_LIMIT'
    try:
        output_r,output_w=os.pipe2(os.O_CLOEXEC); allocated.update((output_r,output_w))
        error_r,error_w=os.pipe2(os.O_CLOEXEC); allocated.update((error_r,error_w))
        pipes={output_r:'stdout',error_r:'stderr'}
        for fd in pipes:os.set_blocking(fd,False)
        descriptors=[]
        with os.scandir('/proc/self/fd') as directory:
            for index,entry in enumerate(directory):
                if index>=1024:raise ValueError('DESCRIPTOR_COUNT_LIMIT')
                descriptors.append(int(entry.name))
        actions=[(os.POSIX_SPAWN_OPEN,0,'/dev/null',os.O_RDONLY,0),
            (os.POSIX_SPAWN_DUP2,output_w,1),(os.POSIX_SPAWN_DUP2,error_w,2)]
        for fd in descriptors:
            if fd<=2:continue
            try:os.fstat(fd)
            except OSError:continue
            actions.append((os.POSIX_SPAWN_CLOSE,fd))
        launched=time.perf_counter_ns(); row['sample_preparation_ns']=launched-prepared
        if launched>=deadline_ns:row['status']='NOT_RUN'; row['reason']='ADMISSION_DEADLINE'; return row
        pid=os.posix_spawn(str(binary),row['argv'],env,file_actions=actions,
            setsigmask=(),setsigdef=(signal.SIGPIPE,))
        row['pid']=pid; row['spawn_call_ns']=time.perf_counter_ns()-launched
        for fd in (output_w,error_w):os.close(fd); allocated.remove(fd)
        descriptor=os.pidfd_open(pid); cleanup_deadline=None
        while True:
            pump(); now=time.perf_counter_ns()
            if not reaped:
                found,status,observed_usage=os.wait4(pid,os.WNOHANG)
                if found:
                    reaped=True; usage=observed_usage; reaped_at=time.perf_counter_ns()
                    row['exit_code']=os.waitstatus_to_exitcode(status)
            if len(eof)==len(pipes) and eof_at is None:eof_at=time.perf_counter_ns()
            if reaped and eof_at is not None:break
            if now>=deadline_ns and problem is None:problem='SAMPLE_DEADLINE'
            if problem and cleanup_deadline is None:
                try:signal.pidfd_send_signal(descriptor,signal.SIGKILL)
                except ProcessLookupError:pass
                cleanup_deadline=now+1_000_000_000
            if cleanup_deadline is not None and now>=cleanup_deadline:break
            waiting=[fd for fd in pipes if fd not in eof]
            if not reaped:waiting.append(descriptor)
            select.select(waiting,[],[],0.001)
        row['status']=problem or ('OBSERVED' if row['exit_code']==0 else 'OPERATION_FAILED')
    except (OSError,NotImplementedError) as error:
        row['status']='LAUNCH_FAILED' if pid is None else 'OBSERVER_IO_FAILED'
        row['errno']=getattr(error,'errno',None); row['launch_error_kind']=type(error).__name__
    finally:
        if pid is not None and not reaped:
            try:
                if descriptor is not None:signal.pidfd_send_signal(descriptor,signal.SIGKILL)
                else:os.kill(pid,signal.SIGKILL)  # No wait/reap has occurred before a failed pidfd open.
            except ProcessLookupError:pass
            until=time.perf_counter_ns()+1_000_000_000
            while not reaped and time.perf_counter_ns()<until:
                pump()
                try:found,status,observed_usage=os.wait4(pid,os.WNOHANG)
                except ChildProcessError:break
                if found:
                    reaped=True; usage=observed_usage; reaped_at=time.perf_counter_ns(); row['exit_code']=os.waitstatus_to_exitcode(status)
                else:time.sleep(0.001)
        if pid is None:
            for fd in list(allocated-set(pipes)):os.close(fd); allocated.remove(fd)
        until=time.perf_counter_ns()+1_000_000_000
        while len(eof)<len(pipes) and time.perf_counter_ns()<until:
            pump()
            if len(eof)<len(pipes):select.select([fd for fd in pipes if fd not in eof],[],[],0.001)
        if eof_at is None and len(eof)==len(pipes):eof_at=time.perf_counter_ns()
        dead=bool(descriptor is not None and select.select([descriptor],[],[],0)[0])
        row['cleanup']={'reaped':reaped,'pidfd_dead':dead,'output_eof':len(eof)==len(pipes)}
        if pid is not None and not (reaped and dead and len(eof)==len(pipes)):row['status']='SHUTDOWN_UNRESOLVED'
        if descriptor is not None:os.close(descriptor)
        for fd in allocated:os.close(fd)
        row['sample_lifecycle_ns']=time.perf_counter_ns()-prepared
        row['parent_observer_cpu_ns']=time.process_time_ns()-parent_cpu
    if reaped_at is not None:row['launch_through_reap_ns']=reaped_at-launched
    if eof_at is not None and launched is not None:row['launch_through_output_eof_ns']=eof_at-launched
    if usage is not None:
        row['wait4']={'user_seconds':str(usage.ru_utime),'system_seconds':str(usage.ru_stime),
            'minor_faults':usage.ru_minflt,'major_faults':usage.ru_majflt,
            'block_inputs':usage.ru_inblock,'block_outputs':usage.ru_oublock,
            'user_ns':int(Decimal(str(usage.ru_utime))*1_000_000_000),
            'system_ns':int(Decimal(str(usage.ru_stime))*1_000_000_000),
            'maxrss_kib_including_libc_spawn_setup':usage.ru_maxrss}
    for name,data in buffers.items():
        row[name]=data.decode('utf-8',errors='replace'); row[name+'_hex']=data.hex(); row[name+'_discarded_bytes']=discarded[name]
    if row['status']=='OBSERVED':
        try:
            if buffers['stderr']:raise ValueError('UNEXPECTED_STDERR')
            _validate(row)
        except (ValueError,TypeError,UnicodeError,AttributeError) as error:
            row['status']='RESPONSE_INVALID'; row['response_error']=str(error)[:128]
    return row


def run(binary, scratch_parent, *, iterations=2, sample_timeout_ms=2000, run_timeout_ms=30000,
        output_cap=16384, total_output_cap=65536):
    return _run(binary, scratch_parent, iterations=iterations,
                sample_timeout_ms=sample_timeout_ms, run_timeout_ms=run_timeout_ms,
                output_cap=output_cap, total_output_cap=total_output_cap)


def _run(binary, scratch_parent, *, iterations=2, sample_timeout_ms=2000, run_timeout_ms=30000,
         output_cap=16384, total_output_cap=65536, primary_plan=None, observer=None,
         record_sample=None):
    """Shared finite lifecycle; blocks.py supplies an already fixed primary plan."""
    values=((iterations,32),(sample_timeout_ms,5000),(run_timeout_ms,120000),(output_cap,16384),(total_output_cap,262144))
    if any(type(value) is not int or not 0<value<=maximum for value,maximum in values):raise ValueError('INVALID_PILOT_PROFILE')
    if primary_plan is not None:
        if (not isinstance(primary_plan,list) or len(primary_plan)!=2*iterations
                or any(primary_plan[2*i:2*i+2] not in (
                    [(i,'--help','plain'),(i,'--version','plain')],
                    [(i,'--version','plain'),(i,'--help','plain')]) for i in range(iterations))):
            raise ValueError('INVALID_PRIMARY_PLAN')
    elif observer is not None:
        raise ValueError('PRIMARY_OBSERVER_REQUIRES_PLAN')
    if any(len(os.fsencode(os.fspath(path)))>1024 for path in (binary,scratch_parent)):raise ValueError('PILOT_PATH_LIMIT')
    if platform.system()!='Linux' or signal.getsignal(signal.SIGCHLD)!=signal.SIG_DFL or len(list(Path('/proc/self/task').iterdir()))!=1:
        raise ValueError('UNSUPPORTED_MEASUREMENT_CONTEXT')
    binary=Path(binary).resolve(strict=True); scratch_parent=Path(scratch_parent).resolve(strict=True)
    if any(len(os.fsencode(path))>1024 for path in (binary,scratch_parent)):raise ValueError('PILOT_PATH_LIMIT')
    if not binary.is_file() or not os.access(binary,os.X_OK) or not scratch_parent.is_dir():raise ValueError('INVALID_PILOT_PATH')
    initial=time.perf_counter_ns(); observer_cpu=time.process_time_ns(); deadline=initial+run_timeout_ms*1_000_000
    base=[(operation,mode) for operation in ('help','version') for mode in MODES]
    plan=[]
    for iteration in range(iterations):
        rotated=base[iteration%len(base):]+base[:iteration%len(base)]
        plan.extend((iteration,operation,mode) for operation,mode in rotated)
    if primary_plan is not None:
        plan=list(primary_plan)
    report={'schema_version':1,'purpose':'EXPLORATORY_STARTUP_ONLY','started_at':datetime.now(timezone.utc).isoformat(),
        'profile':{'iterations':iterations,'sample_timeout_ms':sample_timeout_ms,'run_timeout_ms':run_timeout_ms,
            'output_cap_per_stream':output_cap,'total_output_cap':total_output_cap,'warmups':0,
            'order_policy':'ROTATING_DETERMINISTIC_EXPLORATORY','path_limit_bytes':1024},'binary':{'path':str(binary),**_hash(binary)},
        'runner_source':{'path':str(Path(__file__).resolve()),**_hash(Path(__file__))},
        'measurement':{'launch_api':'OS_POSIX_SPAWN_WITHOUT_PYTHON_PRE_EXEC_CHILD','tracing_enabled':False,
            'spawn_session':'INHERIT_PARENT_SESSION','signal_mask':'EMPTY','spawn_sigpipe':'DEFAULT',
            'wall_scope':'PARENT_LAUNCH_THROUGH_WAIT4_REAP_AND_SEPARATE_OUTPUT_EOF',
            'cpu_scope':'WAIT4_CHILD_INCLUDING_LIBC_SPAWN_EXEC_SETUP','rss_scope':'NOT_CALIBRATED_NATIVE_PEAK',
            'cache_regime':'EXECUTABLE_HASHED_BEFORE_FRESH_PROCESSES_OS_CACHE_UNCONTROLLED',
            'build_and_install_cost':'EXTERNAL_NOT_INCLUDED','perf_counter':_clock('perf_counter'),'monotonic':_clock('monotonic')},
        'hardware_before':_hardware(),'samples':[],'performance_qualified':False,'acceptance_verdict':'INCONCLUSIVE'}
    if primary_plan is not None:
        report['profile']['order_policy']='FIXED_SEEDED_PRIMARY_BLOCKS'
    reads=[]
    for _ in range(32):
        start=time.perf_counter_ns(); reads.append(time.perf_counter_ns()-start)
    report['measurement']['clock_read_pair_deltas_ns']=reads
    root=Path(tempfile.mkdtemp(prefix='startup-pilot-',dir=scratch_parent)); token=os.urandom(16).hex().encode()
    marker=root/'fixture-owner'; marker.write_bytes(token); marker.chmod(0o600)
    (root/'.localflow').symlink_to('.localflow'); os.mkfifo(root/'cloud.fifo',0o600)
    cwd_fd=os.open('.',os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC); blocked=None; remaining=total_output_cap
    report['preparation_ns']=time.perf_counter_ns()-initial
    try:
        os.chdir(root)
        env={'PATH':'/nonexistent','HOME':str(root),'XDG_CONFIG_HOME':str(root),'FLOW_WORKSPACE':str(root/'.localflow'),
            'RUSTFLOW_WORKSPACE':str(root/'.localflow'),'AWS_CONFIG_FILE':str(root/'cloud.fifo'),
            'AWS_SHARED_CREDENTIALS_FILE':str(root/'cloud.fifo'),'GOOGLE_APPLICATION_CREDENTIALS':str(root/'cloud.fifo')}
        for sequence,(iteration,operation,mode) in enumerate(plan):
            if blocked or time.perf_counter_ns()>=deadline or remaining<=0:
                sample={'status':'NOT_RUN','reason':blocked or ('RUN_DEADLINE' if remaining>0 else 'TOTAL_OUTPUT_CAP'),
                    'operation':operation,'mode':mode}
            else:
                before=observer.before(deadline) if observer is not None else None
                if before is not None and before['status']=='FAILED':
                    sample={'status':'NOT_RUN','reason':'CACHE_OBSERVER_FAILED','operation':operation,'mode':mode}
                    blocked='CACHE_OBSERVER_FAILED'
                else:
                    sample=_sample(binary,operation,mode,env,min(deadline,time.perf_counter_ns()+sample_timeout_ms*1_000_000),output_cap,remaining)
                if observer is not None:
                    sample['cache_before']=before
                    sample['cache_after']=observer.after(deadline)
                    if sample['cache_after']['status']=='FAILED':blocked='CACHE_OBSERVER_FAILED'
                remaining-=sum(len(bytes.fromhex(sample.get(name+'_hex',''))) for name in ('stdout','stderr'))
                if sample['status']=='SHUTDOWN_UNRESOLVED':blocked='SHUTDOWN_UNRESOLVED'
            report['samples'].append({'sequence':sequence,'iteration':iteration,**sample})
            if record_sample is not None:
                record_sample(report['samples'][-1])
    except BaseException:
        blocked='OBSERVER_ABORTED'
        raise
    finally:
        os.fchdir(cwd_fd); os.close(cwd_fd)
        cleanup_start=time.perf_counter_ns(); removed=False; reason=None
        if blocked in ('SHUTDOWN_UNRESOLVED','OBSERVER_ABORTED'):reason=blocked
        else:
            descriptor=None
            try:
                identity=os.stat(marker,follow_symlinks=False)
                if not stat.S_ISREG(identity.st_mode) or identity.st_nlink!=1 or identity.st_uid!=os.geteuid() or identity.st_size!=len(token):
                    reason='INVALID_FIXTURE_OWNER_MARKER'
                else:
                    descriptor=os.open(marker,os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW|os.O_CLOEXEC)
                    opened=os.fstat(descriptor)
                    if (opened.st_dev,opened.st_ino)!=(identity.st_dev,identity.st_ino) or not stat.S_ISREG(opened.st_mode) or opened.st_nlink!=1 or opened.st_uid!=os.geteuid() or opened.st_size!=len(token):
                        reason='INVALID_FIXTURE_OWNER_MARKER'
                    elif os.read(descriptor,129)!=token:reason='FIXTURE_OWNERSHIP_MISMATCH'
                    else:shutil.rmtree(root); removed=True
            except OSError as error:reason=f'FIXTURE_CLEANUP_OS_ERROR_{error.errno}'
            finally:
                if descriptor is not None:os.close(descriptor)
        report['fixture_cleanup']={'path':str(root),'removed':removed,'reason':reason,'elapsed_ns':time.perf_counter_ns()-cleanup_start,
            'owner_marker_sha256':hashlib.sha256(token).hexdigest()}
    report['hardware_after']=_hardware()
    try:report['binary_after']=_hash(binary)
    except (OSError,ValueError) as error:report['binary_after']={'status':'UNAVAILABLE','error_type':type(error).__name__}
    report['binary_binding_unchanged']=report['binary_after']=={key:report['binary'][key] for key in ('sha256','size_bytes')}
    report['run_completed']=not blocked and all(row['status']!='NOT_RUN' for row in report['samples'])
    report['retained_output_bytes']=sum(len(bytes.fromhex(row.get(name+'_hex',''))) for row in report['samples'] for name in ('stdout','stderr'))
    report['discarded_output_bytes']=sum(row.get(name+'_discarded_bytes',0) for row in report['samples'] for name in ('stdout','stderr'))
    report['behavior_checks_passed']=report['run_completed'] and report['binary_binding_unchanged'] and report['fixture_cleanup']['removed'] and all(row['status']=='OBSERVED' for row in report['samples'])
    report['inclusive_runner_wall_ns']=time.perf_counter_ns()-initial
    report['inclusive_parent_cpu_ns']=time.process_time_ns()-observer_cpu
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',required=True); parser.add_argument('--scratch-parent',default=str(ROOT/'target'))
    parser.add_argument('--iterations',type=int,default=2); parser.add_argument('--out',required=True)
    args=parser.parse_args(); destination=Path(args.out)
    with destination.open('x') as stream:
        report=run(args.binary,args.scratch_parent,iterations=args.iterations)
        write_started=time.perf_counter_ns()
        json.dump(report,stream,indent=2,allow_nan=False); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
        write_elapsed=time.perf_counter_ns()-write_started
    print(json.dumps({'report':str(destination),'behavior_checks_passed':report['behavior_checks_passed'],
        'acceptance_verdict':'INCONCLUSIVE','performance_qualified':False,
        'report_encode_write_fsync_ns':write_elapsed}))
    return 0 if report['behavior_checks_passed'] else 1


if __name__=='__main__':raise SystemExit(main())
