"""Private installed Linux/SQLite semantic-yield candidate entry point."""

import argparse
import sys
import sysconfig
from pathlib import Path

from flow_sdk import local


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("source", help="trusted Python source declaring one bytes_v1 producer")
    parser.add_argument("--db", required=True, help="fresh SQLite database")
    parser.add_argument("--artifact-root", required=True, help="absolute private local CAS directory")
    args = parser.parse_args()

    package = Path(__file__).parent
    if (not sys.flags.isolated or sys.prefix == sys.base_prefix
            or package != Path(sysconfig.get_path("platlib")) / "flow_sdk"):
        parser.error("requires this preview installed in a trusted virtual environment and Python -I")
    try:
        plan = local._semantic_yield_plan(local._read_source(args.source))
        artifact_root = local._absolute_path(
            args.artifact_root, "--artifact-root requires an absolute path", require_absolute=True
        )
        command = [
            "materialize", "--semantic-yield-candidate", "--db", local._db_path(args.db),
            "--artifact-root", artifact_root, "--python", sys.executable, "--workers", "1",
        ]
        # Keep the lexical venv executable, not its resolved base interpreter.
        # Native supervision imports the fixed flow_sdk worker with -I and a cleared environment.
        engine = package / "_bin/flow-local-semantic-yield"
        status = local._native((command, local._encode(plan)), capture=False, _engine=engine).returncode
        return status if status >= 0 else 128 - status
    except (OSError, ValueError, local.LocalCommandError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    raise SystemExit(main())
