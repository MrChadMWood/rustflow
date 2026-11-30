"""Console entry point for the Linux local preview."""

import argparse
import sys

from .local import LocalCommandError, _inspect_request, _native, _run_request


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="flow",
        description="Run and inspect a trusted local Python DAG.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run a local Python DAG", allow_abbrev=False)
    run.add_argument("source", metavar="SOURCE", help="trusted UTF-8 Python file")
    run.add_argument("--db", required=True, metavar="PATH", help="new SQLite database")
    run.add_argument("--workers", type=int, choices=(1, 2), default=1)
    inspect = commands.add_parser(
        "inspect", help="read the stored report", allow_abbrev=False
    )
    inspect.add_argument(
        "--db", required=True, metavar="PATH", help="existing SQLite database"
    )
    options = parser.parse_args(argv)
    try:
        if options.command == "run":
            request = _run_request(options.source, options.db, options.workers)
        else:
            request = _inspect_request(options.db)
        status = _native(request, capture=False).returncode
        return status if status >= 0 else 128 - status
    except (ValueError, LocalCommandError) as exc:
        print(f"flow: {exc}", file=sys.stderr)
    except OSError:
        print(
            "flow: cannot read local source or resolve database path", file=sys.stderr
        )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
