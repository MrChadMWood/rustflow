"""Physical timeout/parent-loss controls for task_log_enospc_physical.py.

Run with the prepared interpreter, --flow PATH and a fresh --out DIRECTORY.
Signals target exact owned pidfds only. This observer is a process-local Linux
subreaper so killed launchers' orphaned namespace init processes are also reaped.
No shared filesystem is filled; each fixture mounts only a private 1 MiB tmpfs.
"""

import argparse
import ctypes
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time

from task_log_enospc_physical import require


def identity(pid):
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(')', 1)[1].split()
    return {"pid": pid, "start_ticks": stat[19], "state": stat[0]}


def members(namespace):
    found = []
    for entry in Path('/proc').iterdir():
        if not entry.name.isdigit():
            continue
        try:
            if os.readlink(entry / 'ns/mnt') == namespace:
                found.append(identity(int(entry.name)))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
    return found


def open_exact(item):
    fd = os.pidfd_open(item['pid'])
    try:
        require(identity(item['pid'])['start_ticks'] == item['start_ticks'], "PID identity changed")
    except BaseException:
        os.close(fd)
        raise
    return fd


def reap_adopted():
    reaped = []
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return reaped
        if not pid:
            return reaped
        reaped.append({"pid": pid, "wait_status": status})


def control(out, flow, name):
    case = out / name
    case.mkdir(mode=0o700)
    fixture_out = case / 'runner'
    command = [sys.executable, '-B', str(Path(__file__).with_name('task_log_enospc_physical.py')),
               '--flow', flow, '--out', str(fixture_out), '--containment-control', name]
    held = []
    runner_fd = None
    child = None
    observed = {}
    with (case / 'stdout').open('x') as stdout, (case / 'stderr').open('x') as stderr:
        try:
            child = subprocess.Popen(command, stdout=stdout, stderr=stderr)
            runner = identity(child.pid)
            runner_fd = open_exact(runner)
            deadline = time.monotonic() + 20
            fixture = fixture_out / 'fixture'
            while not (fixture / 'worker-ready').exists():
                require(child.poll() is None, 'runner exited before native worker barrier')
                require(time.monotonic() < deadline, 'native worker barrier timeout')
                time.sleep(.01)
            ns = json.loads((fixture / 'namespace.json').read_text())
            require(ns['init_pid'] == 1, 'no PID namespace init containment')
            namespace = ns['mount_namespace']
            owned = members(namespace)
            require(len(owned) >= 5, 'no complete native descendant tree at barrier')
            for item in owned:
                held.append((item, open_exact(item)))
            launcher = json.loads((fixture_out / 'namespace-process.json').read_text())
            launcher_pair = next((pair for pair in held if
                                  pair[0]['pid'] == launcher['pid'] and
                                  pair[0]['start_ticks'] == launcher['start_ticks']), None)
            require(launcher_pair is not None, 'namespace launcher identity not observed')
            native = [item for item in owned if os.readlink(f"/proc/{item['pid']}/exe") == flow]
            require(native, 'real flow process absent')
            mountinfo = Path(f"/proc/{native[0]['pid']}/mountinfo").read_text()
            require(str(fixture / 'bounded-tmpfs') in mountinfo and
                    str(fixture / 'workspace/task-logs-v2') in mountinfo and ' - tmpfs ' in mountinfo,
                    'native process does not hold test mounts')
            (case / 'native-mountinfo.txt').write_text(mountinfo)
            lock_path = fixture / 'workspace/owner.lock'
            with lock_path.open('rb') as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    raise AssertionError('native owner lock was not held at stimulus')
            observed = {'command': command, 'runner': runner, 'namespace': ns,
                        'owned_at_barrier': owned, 'native_flow_pids': native,
                        'native_owner_lock_held': True, 'stimulus': name}
            (case / 'barrier.json').write_text(json.dumps(observed, indent=2) + '\n')
            if name == 'launcher-loss':
                signal.pidfd_send_signal(launcher_pair[1], signal.SIGKILL)
            elif name == 'parent-loss':
                signal.pidfd_send_signal(runner_fd, signal.SIGKILL)
            elif name == 'interrupt':
                signal.pidfd_send_signal(runner_fd, signal.SIGINT)
            # Timeout cases exercise the real communicate timeout in the runner;
            # no artificial kill is sent by this observer on the passing path.
            exit_code = child.wait(timeout=15)
            require(exit_code != 0, 'interrupted fixture falsely passed')
            if name in ('command-timeout', 'outer-timeout'):
                marker = (fixture / 'held-flow-interrupted.json' if name == 'command-timeout'
                          else fixture_out / 'namespace-interrupted.json')
                require(json.loads(marker.read_text())['exception'] == 'TimeoutExpired',
                        'named timeout gate not reached')
            if name == 'interrupt':
                require(json.loads((fixture_out / 'namespace-interrupted.json').read_text())
                        ['exception'] == 'KeyboardInterrupt', 'interrupt gate not reached')
            poll = select.poll()
            for _, fd in held:
                poll.register(fd, select.POLLIN)
            pending = {fd for _, fd in held}
            deadline = time.monotonic() + 10
            while pending:
                remaining = deadline - time.monotonic()
                require(remaining > 0, 'owned descendant did not exit')
                for fd, _ in poll.poll(max(1, int(remaining * 1000))):
                    pending.discard(fd)
                    poll.unregister(fd)
            reaped = reap_adopted()
            while True:
                alive = []
                for item, _ in held:
                    try:
                        current = identity(item['pid'])
                        if current['start_ticks'] == item['start_ticks']:
                            alive.append(current)
                    except (FileNotFoundError, ProcessLookupError):
                        pass
                if not alive:
                    break
                require(time.monotonic() < deadline, 'owned PID not reaped: ' + repr(alive))
                time.sleep(.01)
                reaped.extend(reap_adopted())
            require(not members(namespace), 'mount namespace still has members')
            with lock_path.open('rb') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(lock, fcntl.LOCK_UN)
            require(not any(str(fixture) in line for line in
                            Path('/proc/self/mountinfo').read_text().splitlines()), 'host mount escaped')
            observed.update(status='PASS', runner_exit=exit_code, adopted_reaped=reaped,
                            all_owned_pidfds_exited=True, all_owned_pid_start_ticks_gone=True,
                            namespace_members_remaining=[], owner_lock_reacquired=True)
            (case / 'result.json').write_text(json.dumps(observed, indent=2) + '\n')
        finally:
            # Failure rescue is explicit, exact-owned, and never counted as PASS.
            # No process-name/pgrp-wide signal can affect other workers.
            try:
                if observed.get('status') != 'PASS':
                    for _, fd in held:
                        try:
                            signal.pidfd_send_signal(fd, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    if child is not None and child.poll() is None:
                        child.kill()
                        child.wait(timeout=10)
                    rescued = []
                    deadline = time.monotonic() + 10
                    children_path = Path(f'/proc/self/task/{os.getpid()}/children')
                    while True:
                        reap_adopted()
                        children = children_path.read_text().split()
                        if not children:
                            break
                        require(time.monotonic() < deadline, 'failure rescue unresolved')
                        # The standalone subreaper spawns only this fixture. These
                        # are its actual adopted children, never name-matched PIDs.
                        for pid in children:
                            try:
                                item = identity(int(pid))
                                fd = open_exact(item)
                            except (FileNotFoundError, ProcessLookupError):
                                continue
                            try:
                                signal.pidfd_send_signal(fd, signal.SIGKILL)
                                rescued.append(item)
                            except ProcessLookupError:
                                pass
                            finally:
                                os.close(fd)
                        time.sleep(.01)
                    (case / 'failure-rescue.json').write_text(json.dumps({
                        'status': 'FAILURE_RESCUED_NOT_PASS', 'owned_adopted_signals': rescued,
                    }, indent=2) + '\n')
            finally:
                for _, fd in held:
                    os.close(fd)
                if runner_fd is not None:
                    os.close(runner_fd)
                reap_adopted()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--flow', required=True, type=Path)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    flow = str(args.flow.resolve(strict=True))
    out = args.out.absolute()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    # Linux PR_SET_CHILD_SUBREAPER, process-local and unprivileged. This observer
    # is not inside the tested namespaces and cannot mask a leak by exiting one.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'PR_SET_CHILD_SUBREAPER refused')
    for name in ['command-timeout', 'outer-timeout', 'launcher-loss', 'parent-loss', 'interrupt']:
        control(out, flow, name)
        print(name + ': PASS', flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
