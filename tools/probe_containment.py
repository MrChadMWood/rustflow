#!/usr/bin/env python3
"""Bounded actual Linux namespace probe. No production supervisor qualification."""
from datetime import datetime, timezone
import argparse
import hashlib
import json
import os
import platform
from pathlib import Path
import select
import shutil
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def start_ticks(pid):
    text = Path(f'/proc/{pid}/stat').read_text()
    return text[text.rfind(')') + 2:].split()[19]


def belongs_to_launcher(pid, launcher):
    for _ in range(8):
        if pid == launcher:
            return True
        if pid <= 1:
            return False
        text = Path(f'/proc/{pid}/stat').read_text()
        pid = int(text[text.rfind(')') + 2:].split()[1])
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    if args.out.exists() or not args.out.resolve().is_relative_to(ROOT) or args.out.resolve().is_relative_to(ROOT/'docs/baseline'):
        raise SystemExit('Use a new evidence path within the repository')
    unshare = shutil.which('unshare')
    if not unshare:
        raise SystemExit('unshare unavailable; containment remains unqualified')
    fixture = ROOT / 'tests/fixtures/process_tree/namespace_tree.py'
    own_status = Path('/proc/self/status').read_text()
    visible_pid = int(next(line for line in own_status.splitlines() if line.startswith('NSpid:')).split()[1])
    if visible_pid != os.getpid():
        raise SystemExit('Unsupported proc visibility for this candidate probe')
    host_namespace = os.readlink('/proc/self/ns/pid')
    command = [unshare, '--user', '--map-root-user', '--pid', '--fork', '--kill-child=KILL',
               sys.executable, '-I', '-S', str(fixture)]
    current_cgroup = Path('/proc/self/cgroup').read_text().strip()
    relative = current_cgroup.split('::', 1)[1].lstrip('/')
    cgroup = Path('/sys/fs/cgroup') / relative
    report = {'scope': 'LF-T006_CONTAINMENT_CANDIDATE_ONLY', 'executed_at': datetime.now(timezone.utc).isoformat(),
        'source_revision': subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),
        'dirty_tree': subprocess.check_output(['git','status','--porcelain','--untracked-files=all'],cwd=ROOT,text=True),
        'probe_script_sha256': digest(Path(__file__)),
        'fixture_sha256': digest(fixture), 'command': command,
        'unshare_sha256': digest(unshare), 'unshare_version': subprocess.check_output([unshare,'--version'],text=True).strip(),
        'interpreter_sha256': digest(sys.executable), 'boot_identity': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
        'kernel': platform.platform(), 'clock_ticks_per_second': os.sysconf('SC_CLK_TCK'),
        'host_uid': os.geteuid(), 'host_pid_namespace':host_namespace, 'cgroup': {'membership':current_cgroup,'owner_uid':cgroup.stat().st_uid,
            'directory_writable':os.access(cgroup,os.W_OK),'procs_writable':os.access(cgroup/'cgroup.procs',os.W_OK)},
        'budgets': {'readiness_seconds':10,'stop_seconds':5,'maximum_observation_bytes':16384,'expected_processes':4},
        'processes': [], 'product_qualification': 'NOT_RUN', 'status':'FAIL'}
    process = subprocess.Popen(command,cwd=ROOT,env={'PATH':'/usr/bin:/bin'},stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    report['launcher_pid'] = process.pid
    handles = []
    errors = []
    try:
        deadline = time.monotonic() + 10
        pending = b''
        while len(handles) < 4:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([process.stdout],[],[],max(0,remaining))[0]:
                raise RuntimeError('fixture readiness deadline exceeded')
            chunk = os.read(process.stdout.fileno(),4096)
            if not chunk:
                raise RuntimeError('fixture exited before all descendants were observed')
            pending += chunk
            if len(pending) > 16384:
                raise RuntimeError('fixture observation budget exceeded')
            while b'\n' in pending:
                if len(handles) >= 4:
                    raise RuntimeError('unexpected additional fixture process')
                line,pending = pending.split(b'\n',1)
                item = json.loads(line)
                pid = item['host_pid']
                if process.poll() is not None or not belongs_to_launcher(pid,process.pid):
                    raise RuntimeError('reported process is not an observed launcher descendant')
                actual_namespace = os.readlink(f'/proc/{pid}/ns/pid')
                if actual_namespace != item['namespace'] or actual_namespace == host_namespace:
                    raise RuntimeError('reported process lacks the isolated PID namespace')
                before = start_ticks(pid)
                descriptor = os.pidfd_open(pid)
                if start_ticks(pid) != before:
                    os.close(descriptor)
                    raise RuntimeError('process identity changed during pidfd acquisition')
                item['start_ticks'] = before
                item['pidfd_acquired'] = True
                handles.append(descriptor)
                report['processes'].append(item)
        if len({item['namespace'] for item in report['processes']}) != 1:
            raise RuntimeError('descendants do not share the expected namespace')
        if {item['role'] for item in report['processes']} != {'init','detached-child','grandchild','ordinary-child'}:
            raise RuntimeError('unexpected process tree')
        if next(item for item in report['processes'] if item['role']=='init')['namespace_pid'] != 1:
            raise RuntimeError('fixture is not namespace init')
        report['all_alive_before_kill'] = process.poll() is None and not any(select.select([fd],[],[],0)[0] for fd in handles)
        if not report['all_alive_before_kill']:
            raise RuntimeError('fixture did not remain alive until the kill boundary')
        process.kill()
        process.wait(timeout=5)
        report['launcher_wait_status'] = process.returncode
        if process.returncode != -signal.SIGKILL:
            raise RuntimeError('unexpected launcher termination status')
        deadline = time.monotonic()+5
        for descriptor,item in zip(handles,report['processes']):
            item['death_observed'] = bool(select.select([descriptor],[],[],max(0,deadline-time.monotonic()))[0])
            if not item['death_observed']:
                raise RuntimeError('descendant stop unresolved')
        for item in report['processes']:
            while time.monotonic()<deadline:
                try:
                    if start_ticks(item['host_pid']) != item['start_ticks']:
                        break
                except FileNotFoundError:
                    break
                time.sleep(0.01)
            try:
                item['old_identity_absent'] = start_ticks(item['host_pid']) != item['start_ticks']
            except FileNotFoundError:
                item['old_identity_absent'] = True
        if not all(item['old_identity_absent'] for item in report['processes']):
            raise RuntimeError('dead process identity not yet reaped')
        report['status'] = 'PASS_CANDIDATE_PROBE_ONLY'
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.TimeoutExpired) as error:
        errors.append(str(error))
    finally:
        if process.poll() is None:
            process.kill()
        for descriptor in handles:
            if not select.select([descriptor],[],[],0)[0]:
                try:
                    signal.pidfd_send_signal(descriptor,signal.SIGKILL)
                except ProcessLookupError:
                    pass
                except OSError as error:
                    errors.append('cleanup signal failed: ' + str(error))
        try:
            _, stderr = process.communicate(timeout=5)
            report['stderr'] = stderr.decode(errors='replace')
        except subprocess.TimeoutExpired:
            errors.append('launcher cleanup unresolved')
        for descriptor,item in zip(handles,report['processes']):
            item['cleanup_death_observed'] = bool(select.select([descriptor],[],[],1)[0])
            if not item['cleanup_death_observed']:
                errors.append('descendant cleanup unresolved')
            os.close(descriptor)
    if errors:
        report['status'] = 'FAIL_OR_BLOCKED'
    report['errors'] = errors
    args.out.parent.mkdir(parents=True,exist_ok=True)
    args.out.write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':report['status'],'errors':errors,'out':str(args.out)},indent=2))
    return 0 if not errors and report['status']=='PASS_CANDIDATE_PROBE_ONLY' else 1


if __name__ == '__main__':
    raise SystemExit(main())
