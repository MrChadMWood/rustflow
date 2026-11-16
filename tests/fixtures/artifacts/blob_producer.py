"""Actual gated writer; its early digest is log data, never parent authority."""
import hashlib
import os
from pathlib import Path
import sys

path=Path(sys.argv[1]);size=int(sys.argv[2]);mode=sys.argv[3]
if mode in ('limit-probe','limit-child-probe'):
    import json,resource
    original=resource.getrlimit(resource.RLIMIT_FSIZE);denied=False
    try:resource.setrlimit(resource.RLIMIT_FSIZE,(resource.RLIM_INFINITY,resource.RLIM_INFINITY))
    except (ValueError,OSError):denied=True
    print('FILE_LIMIT_PROBE '+json.dumps({'soft':original[0],'hard':original[1],'raise_denied':denied,
        'after':list(resource.getrlimit(resource.RLIMIT_FSIZE))}),flush=True)
digest=hashlib.sha256();block=b'a'*65536
with path.open('r+b',buffering=0) as stream:
    for start in range(0,size,len(block)):
        piece=block[:min(len(block),size-start)];stream.write(piece);digest.update(piece)
        if start==0 and mode in ('partial-fail','partial-signal'):
            if mode=='partial-fail':raise SystemExit(7)
            import signal
            signal.signal(signal.SIGTERM,signal.SIG_DFL);os.kill(os.getpid(),signal.SIGTERM)
            raise RuntimeError('Expected signal did not terminate producer')
        if start==0 and mode in ('stream-pause','stream-tree-pause'):
            import json,signal,time
            marker=Path(__file__).with_suffix('.stream-ready');release=Path(__file__).with_suffix('.stream-release')
            def report(role):
                text=Path('/proc/self/stat').read_text()
                record={'role':role,'pid':int(text.split(' ',1)[0]),'start_ticks':text[text.rfind(')')+2:].split()[19],
                    'stage_fd':stream.fileno()}
                descriptor=os.open(marker,os.O_WRONLY|os.O_CREAT|os.O_APPEND,0o600)
                try:
                    raw=(json.dumps(record)+'\n').encode()
                    if os.write(descriptor,raw)!=len(raw):raise RuntimeError('Short fixture report')
                finally:os.close(descriptor)
            def wait_release():
                deadline=time.monotonic()+5
                while not release.exists():
                    if time.monotonic()>=deadline:raise RuntimeError('Stream fixture release deadline')
                    time.sleep(.002)
            report('producer')
            if mode=='stream-tree-pause' and os.fork()==0:
                os.setsid();signal.signal(signal.SIGTERM,signal.SIG_IGN)
                report('detached-writer');wait_release();stream.close();os._exit(0)
            wait_release()
    stream.flush();os.fsync(stream.fileno())
    print('EARLY_DIGEST sha256:'+digest.hexdigest(),flush=True)
    if mode=='proposal-child-hold':
        import json,signal,time
        marker=Path(__file__).with_suffix('.proposal-ready');release=Path(__file__).with_suffix('.proposal-release')
        def report_proposal(role):
            text=Path('/proc/self/stat').read_text()
            record={'role':role,'pid':int(text.split(' ',1)[0]),'start_ticks':text[text.rfind(')')+2:].split()[19],'stage_fd':stream.fileno()}
            fd=os.open(marker,os.O_WRONLY|os.O_CREAT|os.O_APPEND,0o600)
            try:
                raw=(json.dumps(record)+'\n').encode()
                if os.write(fd,raw)!=len(raw):raise RuntimeError('Short proposal report')
            finally:os.close(fd)
        if os.fork()==0:
            os.setsid();signal.signal(signal.SIGTERM,signal.SIG_IGN);report_proposal('detached-writer')
            time.sleep(5);os._exit(8)
        report_proposal('producer');deadline=time.monotonic()+5
        while not release.exists():
            if time.monotonic()>=deadline:raise RuntimeError('Proposal release deadline')
            time.sleep(.002)
    if mode=='mutate':
        stream.seek(-1,2);stream.write(b'z');stream.flush();os.fsync(stream.fileno())
    elif mode=='overrun':
        stream.seek(0,2);stream.write(b'z');stream.flush();os.fsync(stream.fileno())
    elif mode=='truncate-overrun':
        os.ftruncate(stream.fileno(),size+1)
    elif mode=='replace':
        path.rename(path.with_suffix('.retained'))
        descriptor=os.open(path,os.O_RDWR|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(descriptor,'wb') as replacement:replacement.write(b'replaced')
    elif mode=='limit-child-probe':
        import subprocess
        code='''import errno,json,os,resource,sys
limits=resource.getrlimit(resource.RLIMIT_FSIZE);raise_denied=False;overrun_denied=False
try:resource.setrlimit(resource.RLIMIT_FSIZE,(resource.RLIM_INFINITY,resource.RLIM_INFINITY))
except (ValueError,OSError):raise_denied=True
try:
    with open(sys.argv[1],'ab',buffering=0) as stream:stream.write(b'z')
except OSError as error:overrun_denied=error.errno==errno.EFBIG
print('CHILD_FILE_LIMIT_PROBE '+json.dumps({'soft':limits[0],'hard':limits[1],'raise_denied':raise_denied,'overrun_denied':overrun_denied}),flush=True)
'''
        child=subprocess.run([sys.executable,'-I','-S','-B','-c',code,str(path)],capture_output=True,text=True,timeout=2)
        if child.returncode:raise RuntimeError('Child limit probe failed')
        print(child.stdout,end='',flush=True)
    elif mode not in ('stable','limit-probe','stream-pause','stream-tree-pause','proposal-child-hold'):raise RuntimeError('Unknown fixture mode')
