"""Explicit parent-owned memory witness; no child processes or persistent state."""
import mmap
import sys

region=None
print('READY',flush=True)
for line in sys.stdin:
    command=line.strip()
    if command=='ALLOCATE':
        if region is not None:raise RuntimeError('Already allocated')
        region=mmap.mmap(-1,16*1024*1024)
        for offset in range(0,len(region),4096):region[offset]=1
    elif command=='RELEASE':
        if region is not None:region.close();region=None
    elif command=='EXIT':break
    else:raise RuntimeError('Unknown command')
    print(command,flush=True)
if region is not None:region.close()
