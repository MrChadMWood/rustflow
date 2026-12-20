"""`flow deploy`, `flow worker` and `flow workers`: shared deployments.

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
  flow deploy submit SOURCE [--yaml DAG.yaml] --run-id RUN (--backend NAME | --profile FILE)
  flow deploy inspect --run-id RUN (--backend NAME | --profile FILE)
  flow worker (--backend NAME | --profile FILE) [--slots N] [--queue Q]... [--logical-id ID]
              [--lease-ms MS] [--idle-exit SECONDS] [--replace INCARNATION]
  flow workers list (--backend NAME | --profile FILE) [--after INCARNATION] [--limit N]
  flow workers drain INCARNATION (--backend NAME | --profile FILE)

--backend NAME reads $RUSTFLOW_PROFILE_DIR/NAME.json (default
$XDG_CONFIG_HOME/rustflow/backends, else ~/.config/rustflow/backends).
A profile is owner-private (0600) JSON, version 1:
  {"version": 1, "backend": "postgres", "url": "postgresql://USER@HOST:5432/DB?sslrootcert=/ca.pem",
   "password_file": "/abs/password", "schema": "SCHEMA", "namespace": "NAME"}
  {"version": 1, "backend": "sqlite", "path": "/abs/deployment.db"}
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
    parser.add_argument("source")
    parser.add_argument("--yaml")
    parser.add_argument("--run-id", required=True)
    backend = parser.add_mutually_exclusive_group(required=True)
    backend.add_argument("--backend")
    backend.add_argument("--profile")
    options = parser.parse_args(argv)
    try:
        plan = local._execution_plan(options.source, yaml=options.yaml)
    except (OSError, ValueError, local.LocalCommandError) as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2
    args = ["deploy", "submit", "--run", options.run_id]
    args += (["--backend", options.backend] if options.backend is not None
             else ["--profile", os.path.abspath(options.profile)])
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


def main(argv):
    if len(argv) < 2 and argv[:1] != ["worker"] or "--help" in argv or "-h" in argv:
        print(_USAGE, end="")
        return 0 if ("--help" in argv or "-h" in argv) else 2
    if argv[0] == "worker":
        return _worker(argv[1:])
    if argv[:2] == ["deploy", "submit"]:
        return _submit(argv[2:])
    try:
        return _status(local._native((_profile_args(argv), None), capture=False).returncode)
    except local.LocalCommandError as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2
