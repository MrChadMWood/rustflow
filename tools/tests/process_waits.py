"""Owner-bound waits for developer-test child processes.

A developer test waits for its own child to exit or to produce output; it
never ends that wait on a fixed number of seconds, because a loaded host can
spend any such number before the child reaches its oracle. Where the failure a
test guards against is a hang, the wait ends on an observed state of the
child instead: here, a thread of the child's process tree blocked opening a
FIFO.
"""
import os
from pathlib import Path
import select
import signal
import threading
import time

# The kernel wait channel of a FIFO open that has no peer yet.
FIFO_OPEN_WAIT = 'wait_for_partner'


def process_tree(pid):
    """``pid`` and every live descendant of it."""
    pending, seen = [pid], []
    while pending:
        current = pending.pop()
        seen.append(current)
        for task in Path(f'/proc/{current}/task').glob('*'):
            try:
                pending.extend(int(child) for child in (task / 'children').read_text().split())
            except OSError:
                pass
    return seen


def blocked_on_fifo_open(pid):
    """Whether a thread of ``pid``'s process tree is blocked opening a FIFO."""
    for member in process_tree(pid):
        for task in Path(f'/proc/{member}/task').glob('*'):
            try:
                if (task / 'wchan').read_text().strip() == FIFO_OPEN_WAIT:
                    return True
            except OSError:
                pass
    return False


def communicate_unless_blocked_on_fifo(process, input=None):
    """Collect ``process``'s output until it exits or its tree blocks opening a FIFO.

    A blocked process tree is killed. Returns ``(stdout, stderr, blocked)``. The
    check repeats while the process runs; no elapsed time ends the wait.
    """
    result = {}

    def collect():
        result['output'] = process.communicate(input)

    collector = threading.Thread(target=collect, daemon=True)
    collector.start()
    blocked = False
    while collector.is_alive():
        if process.poll() is None and blocked_on_fifo_open(process.pid):
            blocked = True
            for member in reversed(process_tree(process.pid)):
                try:
                    os.kill(member, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            break
        collector.join(0.01)
    collector.join()
    stdout, stderr = result['output']
    return stdout, stderr, blocked


def observe_while_alive(observe, alive, interval=0.005):
    """Repeat ``observe()`` until it returns a true value or ``alive()`` is false.

    A fixture whose producer has exited is observed once more, so a result it
    left before exiting is still seen. Returns the last observation. The
    producer's liveness, not elapsed time, ends the wait.
    """
    while True:
        running = alive()
        observed = observe()
        if observed or not running:
            return observed
        time.sleep(interval)


def wait_for_pidfds(handles):
    """Block until every pidfd in ``handles`` reports its process's exit."""
    pending = set(handles)
    while pending:
        pending.difference_update(select.select(list(pending), [], [])[0])


def accept_while_alive(listener, process, interval=0.05):
    """Accept one connection on ``listener`` while ``process`` runs.

    Returns ``(connection, address)``, or ``None`` once ``process`` has exited
    without a pending connection. The child's exit, not elapsed time, ends
    the wait.
    """
    while True:
        running = process.poll() is None
        if select.select([listener], [], [], interval if running else 0)[0]:
            return listener.accept()
        if not running:
            return None
