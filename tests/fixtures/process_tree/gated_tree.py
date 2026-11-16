"""Real ordinary/detached/grandchild fixture, with independent host identities."""
import json
import os
from pathlib import Path
import signal
import sys
import time

marker = Path(sys.argv[1])
release = Path(sys.argv[2])


def report(role):
    stat = Path('/proc/self/stat').read_text()
    record = {'role': role, 'pid': int(stat.split(' ', 1)[0]),
              'start_ticks': stat[stat.rfind(')') + 2:].split()[19]}
    fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps(record) + '\n').encode())
    finally:
        os.close(fd)


report('target')
if os.fork() == 0:
    os.setsid()
    report('detached')
    if os.fork() == 0:
        report('grandchild')
    while True:
        signal.pause()
if os.fork() == 0:
    report('ordinary')
    while True:
        signal.pause()
while not release.exists():
    time.sleep(0.005)
