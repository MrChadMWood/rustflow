"""`flow deploy`, `flow worker`, `flow workers`, `flow tasks`, `flow policy`,
`flow domains` and `flow maintenance`: shared deployments.

A backend profile names one deployment (a SQLite file, or one schema of a
PostgreSQL database over a Unix socket or verified TLS). The native engine
reads and validates the profile; this module only compiles plans for
``deploy submit`` and supervises ``flow worker`` so that SIGTERM/SIGINT drain
it (a second signal stops it).
"""

import argparse
import os
import signal
import subprocess
import sys

from . import local

_USAGE = """usage:
  flow deploy init (--backend NAME | --profile FILE)
  flow deploy status (--backend NAME | --profile FILE)
  flow deploy submit SOURCE [--yaml DAG.yaml] --run-id RUN
                     (--backend NAME | --profile FILE)
  flow deploy submit --flow NAME --run-id RUN (--backend NAME | --profile FILE)
  flow deploy inspect --run-id RUN (--backend NAME | --profile FILE)
  flow deploy cancel --run-id RUN [--task TASK] (--backend NAME | --profile FILE)
  flow worker (--backend NAME | --profile FILE) [--slots N] [--queue Q]...
              [--logical-id ID] [--lease-ms MS] [--idle-exit SECONDS]
              [--replace INCARNATION] [--pool P]... [--capability FACT]...
              [--allow-task T]... [--allow-group G]...
              [--exclude-task T]... [--exclude-group G]...
              [--no-maintenance]
  flow workers list (--backend NAME | --profile FILE) [--after INCARNATION]
                    [--limit N]
  flow workers drain INCARNATION (--backend NAME | --profile FILE)
  flow workers inspect INCARNATION (--backend NAME | --profile FILE)
                       [--run-id RUN] [--after TASK] [--limit N]
  flow tasks explain --run-id RUN --task TASK (--backend NAME | --profile FILE)
                     [--after INCARNATION] [--limit N]
  flow policy publish POLICY.json (--backend NAME | --profile FILE)
                      [--expect-generation N]
  flow policy show (--backend NAME | --profile FILE)
  flow domains list (--backend NAME | --profile FILE)
  flow domains assign NAME --owner INCARNATION (--backend NAME | --profile FILE)
  flow domains release NAME (--backend NAME | --profile FILE)
  flow maintenance status (--backend NAME | --profile FILE) [--json]

commands:
  deploy init           create the deployment; an existing one is refused
  deploy status         show the deployment, its workers and its run count
  deploy submit         compile SOURCE and submit it as run RUN, unexecuted;
                        with --flow, submit the flow NAME an applied project
                        registered (`flow project apply`), reading no source
  deploy inspect        show the state of run RUN and its tasks
  deploy cancel         cancel run RUN, or only its task TASK (exit 1: no such run)
  worker                register a worker and run tasks until it is drained
                        (SIGTERM or SIGINT drains; a second signal stops it)
  workers list          list worker incarnations and their drain state
  workers drain         stop one worker from claiming new tasks
  workers inspect       show one worker's capability, policy and domains;
                        with --run-id, which of the run's tasks it can claim
  tasks explain         show which workers may run one task, and why not
  policy publish        publish a new worker policy generation
  policy show           show the current worker policy
  domains assign        give a placement domain to one worker incarnation
  domains release       leave a placement domain without an owner
  domains list          list placement domains and their owners
  maintenance status    show each maintenance job: its lease, last success,
                        items removed and when it is next due

worker options:
  --slots N             concurrent task bodies (1-64, default 1)
  --queue Q             serve only these queues (default: every queue)
  --logical-id ID       stable name of this logical worker (default: host)
  --lease-ms MS         attempt lease (1000-600000 ms)
  --idle-exit SECONDS   exit after this long with nothing to do
  --replace INCARNATION register, then drain the named incarnation
  --pool P              join a worker pool that policy routes name
  --capability FACT     declare a capability fact, such as gpu
  --allow-task T, --allow-group G
                        run only these tasks and groups (default: every task)
  --exclude-task T, --exclude-group G
                        never run these tasks or groups
  --no-maintenance      claim no maintenance job (by default an idle worker
                        takes one due job, such as removing worker
                        registrations unseen for a day, before it exits)
  Options followed by ... repeat.

Tasks declare requirements and groups with @task(requires=[...],
groups=[...]); `flow deploy submit` sends them with the plan. A worker runs a
task only if it has every required capability, its allow/exclude lists and
the policy's routes admit the task, and, for a task of an owned domain, it is
the domain's owner. A route may also `prefer` some of its eligible workers:
  {"group_routes": {"etl": {"pools": ["etl"],
    "prefer": {"pools": ["warm"], "fallback_after_ms": 30000}}}}
A ready task then waits up to fallback_after_ms (database clock) for a
preferred worker before any other eligible worker may claim it.

Holds of a shared deployment are resolved with `flow recovery list|inspect|
resolve (--backend NAME | --profile FILE)`.

--backend NAME reads $RUSTFLOW_PROFILE_DIR/NAME.json (default
$XDG_CONFIG_HOME/rustflow/backends, else ~/.config/rustflow/backends).
--profile FILE reads that file. A profile is owner-private (0600) JSON,
version 1, for example:
  {"version": 1, "backend": "sqlite", "path": "/abs/deployment.db"}
  {"version": 1, "backend": "postgres",
   "url": "postgresql://USER@HOST:5432/DB?sslrootcert=/ca.pem",
   "password_file": "/abs/password", "schema": "SCHEMA", "namespace": "NAME"}
"""


class _Parser(argparse.ArgumentParser):
    def error(self, _message):
        print(_USAGE, file=sys.stderr, end="")
        sys.exit(2)


def _profile_args(argv):
    """Absolute --profile paths; everything else passes through unchanged."""
    out = []
    at = 0
    while at < len(argv):
        arg = argv[at]
        if arg == "--profile" and at + 1 < len(argv):
            out.extend((arg, os.path.abspath(argv[at + 1])))
            at += 2
            continue
        if arg == "--run-id":
            arg = "--run"
        out.append(arg)
        at += 1
    return out


def _status(code):
    return code if code >= 0 else 128 - code


def _submit(argv):
    parser = _Parser(prog="flow deploy submit", add_help=False, allow_abbrev=False)
    parser.add_argument("source", nargs="?")
    parser.add_argument("--yaml")
    parser.add_argument("--flow")
    parser.add_argument("--run-id", required=True)
    backend = parser.add_mutually_exclusive_group(required=True)
    backend.add_argument("--backend")
    backend.add_argument("--profile")
    options = parser.parse_args(argv)
    if (options.flow is None) == (options.source is None) or (
        options.flow is not None and options.yaml is not None
    ):
        print(_USAGE, file=sys.stderr, end="")
        return 2
    args = ["deploy", "submit", "--run", options.run_id]
    args += (["--backend", options.backend] if options.backend is not None
             else ["--profile", os.path.abspath(options.profile)])
    if options.flow is not None:
        try:
            return _status(local._native((args + ["--flow", options.flow], None),
                                         capture=False).returncode)
        except local.LocalCommandError as exc:
            print(f"flow: {exc}", file=sys.stderr)
            return 2
    try:
        plan = local._execution_plan(
            options.source, yaml=options.yaml, eligibility=options.yaml is None, code=True,
        )
    except (OSError, ValueError, local.LocalCommandError) as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2
    try:
        return _status(local._native((args, local._encode(plan)), capture=False).returncode)
    except local.LocalCommandError as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2


def _worker(argv):
    args = [str(local._NATIVE), "worker", *_profile_args(argv), "--python", sys.executable,
            "--control-stdin"]
    try:
        # Its own session: a terminal's SIGINT reaches only this supervisor,
        # which turns it into a drain.
        child = subprocess.Popen(args, stdin=subprocess.PIPE, start_new_session=True)
    except OSError:
        print("flow: cannot launch the bundled local engine", file=sys.stderr)
        return 2
    signals = []

    def forward(_signum, _frame):
        signals.append(_signum)
        try:
            child.stdin.write(b"drain\n" if len(signals) == 1 else b"stop\n")
            child.stdin.flush()
        except (BrokenPipeError, ValueError):
            pass

    previous = {
        sig: signal.signal(sig, forward) for sig in (signal.SIGTERM, signal.SIGINT)
    }
    try:
        while True:
            try:
                code = child.wait()
                break
            except InterruptedError:
                continue
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        try:
            child.stdin.close()
        except (BrokenPipeError, OSError):
            pass
    return _status(code)


def _publish_policy(argv):
    if not argv or argv[0].startswith("-"):
        print(_USAGE, file=sys.stderr, end="")
        return 2
    try:
        with open(argv[0], "rb") as file:
            document = file.read(256 * 1024 + 1)
    except OSError as exc:
        print(f"flow: cannot read the policy: {exc.strerror}", file=sys.stderr)
        return 2
    args = ["policy", "publish", *_profile_args(argv[1:])]
    try:
        return _status(local._native((args, document), capture=False).returncode)
    except local.LocalCommandError as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2


def main(argv):
    if len(argv) < 2 and argv[:1] != ["worker"] or "--help" in argv or "-h" in argv:
        print(_USAGE, end="")
        return 0 if ("--help" in argv or "-h" in argv) else 2
    if argv[0] == "worker":
        return _worker(argv[1:])
    if argv[:2] == ["deploy", "submit"]:
        return _submit(argv[2:])
    if argv[:2] == ["policy", "publish"]:
        return _publish_policy(argv[2:])
    try:
        return _status(local._native((_profile_args(argv), None), capture=False).returncode)
    except local.LocalCommandError as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2
