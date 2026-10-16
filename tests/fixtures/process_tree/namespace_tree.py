"""Trusted containment fixture, not a product worker or execution gate."""
import json
import os
import signal


def report(role):
    with open('/proc/self/status', encoding='ascii') as stream:
        status = stream.read()
    host_pid = int(next(line for line in status.splitlines() if line.startswith('NSpid:')).split()[1])
    packet = {'role': role, 'host_pid': host_pid, 'namespace_pid': os.getpid(),
              'namespace': os.readlink('/proc/self/ns/pid'), 'uid': os.geteuid()}
    os.write(1, (json.dumps(packet) + '\n').encode())


report('init')
child = os.fork()
if child == 0:
    os.setsid()
    report('detached-child')
    if os.fork() == 0:
        report('grandchild')
    while True:
        signal.pause()
child = os.fork()
if child == 0:
    report('ordinary-child')
while True:
    signal.pause()
