"""Own-process subreaper witness for abrupt observer death; never product startup."""
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from benchmarks.startup.linux_trace import host_api


def main():
    constants,_,_,_,_,prctl=host_api()
    prctl(constants['PR_SET_CHILD_SUBREAPER'],1)
    code='''import sys,signal,os
sys.path.insert(0,sys.argv[1])
from benchmarks.startup.linux_trace import host_api,observe
c,_,_,_,_,prctl=host_api()
prctl(c['PR_SET_PDEATHSIG'],signal.SIGKILL)
if os.getppid()!=int(sys.argv[3]):sys.exit(125)
observe([sys.executable,'-B','-I','-S','-c','import time; time.sleep(10)'],cwd=sys.argv[2],env={'PATH':'/nonexistent'},protected_root=sys.argv[2])
'''
    observer=subprocess.Popen([sys.executable,'-B','-I','-S','-c',code,str(ROOT),sys.argv[1],str(os.getpid())],
        stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    child=None; descriptor=None; reaped=False; root_status=None; report={}
    try:
        deadline=time.monotonic()+3
        while time.monotonic()<deadline:
            children=Path(f'/proc/{observer.pid}/task/{observer.pid}/children')
            if not children.exists():break
            ids=children.read_text().split()
            if len(ids)==1:
                candidate=int(ids[0]); status=Path(f'/proc/{candidate}/status')
                if status.exists() and f'TracerPid:\t{observer.pid}\n' in status.read_text():
                    child=candidate; descriptor=os.pidfd_open(child); break
            time.sleep(0.001)
        if child is None:raise RuntimeError('TRACED_CHILD_NOT_OBSERVED')
        observer.kill(); stdout,stderr=observer.communicate(timeout=3)
        deadline=time.monotonic()+3
        while time.monotonic()<deadline:
            found,status=os.waitpid(child,os.WNOHANG)
            if found:reaped=True; root_status=status; break
            time.sleep(0.001)
        report={'role':'HARNESS_OBSERVER_PARENT_LOSS_CONTROL','observer_pid':observer.pid,'target_pid':child,
            'observer_exit_code':observer.returncode,'observer_stdout':stdout.decode(),'observer_stderr':stderr.decode(),
            'target_exit_code':os.waitstatus_to_exitcode(root_status) if root_status is not None else None,
            'target_pidfd_dead':bool(select.select([descriptor],[],[],0)[0]),'target_reaped_by_subreaper':reaped}
    finally:
        if observer.poll() is None:observer.kill(); observer.communicate(timeout=3)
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
    print(json.dumps(report))
    return 0 if reaped and report.get('target_pidfd_dead') and report.get('target_exit_code')==-9 else 1


if __name__=='__main__':raise SystemExit(main())
