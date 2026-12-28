"""Isolated subreaper witness for measurement cleanup uncertainty."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import select
import shutil
import signal
import sys
import time

ROOT=Path(__file__).resolve().parents[3]


def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


def main():
    trace=load('measure_witness_linux_api',ROOT/'benchmarks/startup/linux_trace.py')
    constants,_,_,_,_,prctl=trace.host_api(); prctl(constants['PR_SET_CHILD_SUBREAPER'],1)
    measure=load('measure_witness_runner',ROOT/'benchmarks/startup/measure.py')
    parent=Path(sys.argv[1]); program=parent/'held-fd-fixture'
    program.write_text(f'#!{sys.executable} -B\nimport os,time\nchild=os.fork()\n'
        'if child==0:\n import signal; signal.pause()\n os._exit(0)\n'
        'with open("held-fd-pid","w") as stream:stream.write(str(child))\nos._exit(0)\n')
    program.chmod(0o700)
    # The default sample deadline: a 40 ms one could fire before a loaded
    # machine's interpreter reached the fork, ending the sample with no holder.
    result=measure.run(program,parent,iterations=1)
    fixture=Path(result['fixture_cleanup']['path']); child=None; descriptor=None; reaped=False; removed=False
    try:
        child=int((fixture/'held-fd-pid').read_text()); descriptor=os.pidfd_open(child)
        signal.pidfd_send_signal(descriptor,signal.SIGKILL)
        deadline=time.monotonic()+3
        while time.monotonic()<deadline:
            found,status=os.waitpid(child,os.WNOHANG)
            if found:reaped=True; break
            time.sleep(0.001)
        dead=bool(select.select([descriptor],[],[],0)[0])
        marker=fixture/'fixture-owner'
        if reaped and dead and hashlib.sha256(marker.read_bytes()).hexdigest()==result['fixture_cleanup']['owner_marker_sha256']:
            shutil.rmtree(fixture); removed=True
        witness={'holder_pid':child,'holder_reaped':reaped,'holder_pidfd_dead':dead,
            'holder_exit_code':os.waitstatus_to_exitcode(status) if reaped else None,'retained_fixture_removed_after_reap':removed}
    finally:
        if descriptor is not None:
            if not reaped:
                try:signal.pidfd_send_signal(descriptor,signal.SIGKILL)
                except ProcessLookupError:pass
                deadline=time.monotonic()+3
                while time.monotonic()<deadline:
                    try:found,_=os.waitpid(child,os.WNOHANG)
                    except ChildProcessError:break
                    if found:break
                    time.sleep(0.001)
            os.close(descriptor)
    print(json.dumps({'role':'MEASUREMENT_HELD_FD_NEGATIVE_CONTROL','measurement':result,'witness':witness}))
    statuses=[row['status'] for row in result['samples']]
    held=statuses.index('SHUTDOWN_UNRESOLVED') if 'SHUTDOWN_UNRESOLVED' in statuses else None
    # Samples before the held one can only have met their deadline before the
    # fork; every sample after it must not start while the holder lives.
    ordered=held is not None and all(s=='SAMPLE_DEADLINE' for s in statuses[:held]) \
        and all(s=='NOT_RUN' for s in statuses[held+1:])
    return 0 if removed and ordered else 1


if __name__=='__main__':raise SystemExit(main())
