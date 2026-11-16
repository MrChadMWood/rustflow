"""Bounded Linux smaps-rollup observations of an explicit process inventory.

Sequential reads have skew, RSS counts shared pages repeatedly, and short-lived
processes can be missed. These observations never establish a simultaneous tree
peak, complete lineage, a physical memory limit or a performance budget PASS.
"""
import os
import sys
import time

ROLES=('coordinator','worker','helper','browser')
MAX_MEMBERS=16
MAX_SCANS=128
MAX_FILE_BYTES=16384
MAX_INTEGER=(1<<63)-1


def integer(value,minimum=0):
    if type(value) is not int or not minimum<=value<=MAX_INTEGER:raise ValueError('MEMORY_INTEGER_BOUND')
    return value


def validate_identity(value):
    if not isinstance(value,dict) or set(value)!={'pid','start_ticks','role'}:raise ValueError('MEMORY_IDENTITY')
    integer(value['pid'],1);integer(value['start_ticks'],1)
    if value['role'] not in ROLES:raise ValueError('MEMORY_ROLE')
    return dict(value)


def read_file(directory,name):
    descriptor=os.open(name,os.O_RDONLY|os.O_CLOEXEC|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
    try:
        raw=bytearray()
        while len(raw)<=MAX_FILE_BYTES:
            chunk=os.read(descriptor,min(4096,MAX_FILE_BYTES+1-len(raw)))
            if not chunk:break
            raw.extend(chunk)
        if len(raw)>MAX_FILE_BYTES:raise ValueError('MEMORY_PROC_FILE_BOUND')
        return bytes(raw).decode('ascii')
    finally:os.close(descriptor)


def stat_identity(raw):
    # comm is parenthesized and may itself contain spaces and parentheses.
    pid,separator,tail=raw.partition(' (');end=tail.rfind(') ')
    if not separator or end<0:raise ValueError('MEMORY_PROC_STAT')
    fields=tail[end+2:].split()
    if len(fields)<22:raise ValueError('MEMORY_PROC_STAT')
    return integer(int(pid),1),integer(int(fields[19]),1)


def rss_value(raw):
    values=[]
    for line in raw.splitlines():
        fields=line.split()
        if fields and fields[0]=='Rss:':
            if len(fields)!=3 or fields[2]!='kB' or not fields[1].isascii() or not fields[1].isdigit():raise ValueError('MEMORY_RSS_FORMAT')
            values.append(integer(int(fields[1])*1024))
    if len(values)!=1:raise ValueError('MEMORY_RSS_FORMAT')
    return values[0]


def identity(pid,role):
    """Capture a candidate identity; later scans must still recheck incarnation."""
    integer(pid,1)
    if sys.platform!='linux':raise ValueError('MEMORY_LINUX_REQUIRED')
    directory=os.open(f'/proc/{pid}',os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
    try:actual,start=stat_identity(read_file(directory,'stat'))
    finally:os.close(directory)
    if actual!=pid:raise ValueError('MEMORY_IDENTITY_MISMATCH')
    return validate_identity({'pid':pid,'start_ticks':start,'role':role})


def observe_member(selected):
    selected=validate_identity(selected);started=time.monotonic_ns();directory=None
    result={'identity':selected,'started_ns':started,'rss_bytes':None,'status':'UNOBSERVED'}
    try:
        directory=os.open(f'/proc/{selected["pid"]}',os.O_RDONLY|os.O_DIRECTORY|os.O_CLOEXEC|os.O_NOFOLLOW)
        before=read_file(directory,'stat');result['stat_before']=before
        expected=(selected['pid'],selected['start_ticks'])
        if stat_identity(before)!=expected:raise ValueError('MEMORY_IDENTITY_MISMATCH')
        raw=read_file(directory,'smaps_rollup');result['smaps_rollup']=raw
        rss=rss_value(raw)
        after=read_file(directory,'stat');result['stat_after']=after
        if stat_identity(after)!=expected:raise ValueError('MEMORY_IDENTITY_MISMATCH')
        result.update(status='OBSERVED',rss_bytes=rss)
    except (OSError,ValueError,UnicodeError) as error:
        result.update(status='UNOBSERVED',error=str(error),errno=getattr(error,'errno',None))
    finally:
        if directory is not None:os.close(directory)
    result['finished_ns']=time.monotonic_ns()
    return result


def scan(inventory,ordinal):
    if sys.platform!='linux':raise ValueError('MEMORY_LINUX_REQUIRED')
    integer(ordinal)
    if not isinstance(inventory,list) or not 1<=len(inventory)<=MAX_MEMBERS:raise ValueError('MEMORY_INVENTORY_BOUND')
    selected=[validate_identity(value) for value in inventory]
    if len({value['pid'] for value in selected})!=len(selected):raise ValueError('MEMORY_DUPLICATE_PID')
    if sum(value['role']=='coordinator' for value in selected)!=1:raise ValueError('MEMORY_COORDINATOR_COUNT')
    if any(value['pid']==os.getpid() for value in selected):raise ValueError('MEMORY_OBSERVER_MUST_BE_SEPARATE')
    started=time.monotonic_ns();cpu=time.process_time_ns()
    members=[observe_member(value) for value in selected]
    observer=observe_member(identity(os.getpid(),'helper'))
    finished=time.monotonic_ns()
    return {'schema_version':1,'ordinal':ordinal,'started_ns':started,'finished_ns':finished,
        'status':'OBSERVED' if all(value['status']=='OBSERVED' for value in members) else 'PARTIAL',
        'members':members,'observer':observer,'observer_cpu_ns':time.process_time_ns()-cpu,
        'measurement':'LINUX_SMAPS_ROLLUP_RSS_BYTES','shared_pages':'COUNTED_PER_PROCESS_NOT_DEDUPLICATED',
        'process_tree_complete':False,'simultaneous_snapshot':False,'performance_qualified':False}


def summarize(scans):
    if not isinstance(scans,list) or not 1<=len(scans)<=MAX_SCANS:raise ValueError('MEMORY_SCAN_BOUND')
    maxima={role:None for role in ROLES};max_sum=None;previous_finish=None;expected=None
    incomplete=[];censuses=[];observed_intervals=0;integral_twice=0
    for ordinal,row in enumerate(scans):
        if row.get('schema_version')!=1 or type(row.get('schema_version')) is not int or row.get('ordinal')!=ordinal or type(row.get('ordinal')) is not int:
            raise ValueError('MEMORY_SCAN_ORDINAL')
        start=integer(row['started_ns']);finish=integer(row['finished_ns'])
        if finish<start or previous_finish is not None and start<previous_finish:raise ValueError('MEMORY_SCAN_TIME')
        previous_finish=finish
        members=row['members']
        if not isinstance(members,list) or not 1<=len(members)<=MAX_MEMBERS:raise ValueError('MEMORY_INVENTORY_BOUND')
        identities=[validate_identity(member['identity']) for member in members]
        if len({value['pid'] for value in identities})!=len(identities):raise ValueError('MEMORY_DUPLICATE_PID')
        if sum(value['role']=='coordinator' for value in identities)!=1:raise ValueError('MEMORY_COORDINATOR_COUNT')
        current=sorted((value['pid'],value['start_ticks'],value['role']) for value in identities)
        if expected is None:expected=current
        if current!=expected:raise ValueError('MEMORY_INVENTORY_CHANGED')
        totals={role:0 for role in ROLES};missing=set()
        for member in members:
            role=member['identity']['role']
            if member['status']=='OBSERVED':totals[role]+=integer(member['rss_bytes'])
            elif member['status']=='UNOBSERVED' and member['rss_bytes'] is None:missing.add(role)
            else:raise ValueError('MEMORY_MEMBER_STATUS')
        complete=not missing
        if row['status']!=('OBSERVED' if complete else 'PARTIAL'):raise ValueError('MEMORY_SCAN_STATUS')
        present={value['role'] for value in identities}
        for role,total in totals.items():
            integer(total)
            if role in present and role not in missing:maxima[role]=max(total,maxima[role] or 0)
        subtotal=sum(totals.values()) if complete else None
        if subtotal is not None:integer(subtotal)
        if subtotal is None:incomplete.append(ordinal)
        else:max_sum=max(subtotal,max_sum or 0)
        midpoint=(start+finish)//2
        if censuses and subtotal is not None and censuses[-1]['rss_sum_bytes'] is not None:
            interval=midpoint-censuses[-1]['midpoint_ns']
            # Trapezoid estimate on adjacent complete censuses, never across gaps.
            integral_twice+=(subtotal+censuses[-1]['rss_sum_bytes'])*interval
            observed_intervals+=interval
        censuses.append({'ordinal':ordinal,'midpoint_ns':midpoint,'scan_window_ns':finish-start,'rss_sum_bytes':subtotal})
    return {'schema_version':1,'scope':'EXPLICIT_INVENTORY_SEQUENTIAL_SAMPLED_RSS_ONLY',
        'role_sampled_max_rss_bytes':maxima,'max_census_rss_sum_bytes':max_sum,'censuses':censuses,
        'incomplete_ordinals':incomplete,'integrated_census_rss_byte_ns_twice':str(integral_twice),
        'integrated_observed_interval_ns':observed_intervals,'integration':'TRAPEZOID_MIDPOINT_ESTIMATE_NO_GAP_BRIDGING',
        'simultaneous_process_tree_peak_bytes':None,'process_tree_complete':False,
        'true_peak_established':False,'budget_eligible':False,'performance_qualified':False,
        'b01_closed':False,'b02_closed':False}
