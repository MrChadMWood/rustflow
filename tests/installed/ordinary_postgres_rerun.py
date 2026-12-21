"""Verify linked engine reruns with an installed PostgreSQL wheel."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, require
from ordinary_rerun import (
    check_engine_code_fix,
    check_engine_held,
    check_engine_selection,
    check_engine_successful_downstream,
    check_engine_yaml,
    install,
)
from postgres_preview import Journey


def facts(journey, db):
    # Use native rows only as a read oracle. Public parent inspect does not
    # expose the immutable identities against which rerun lineage is checked.
    identity = json.loads(
        journey.sql(
            db,
            "SELECT json_build_object('namespace', namespace, 'incarnation', incarnation) "
            "FROM flow_native_v1.deployment",
        )
    )
    [(run, revision)] = [
        json.loads(line)
        for line in journey.sql(
            db,
            "SELECT json_build_array(run, revision) FROM "
            "(SELECT DISTINCT run, revision FROM flow_native_v1.invocation) AS runs",
        ).splitlines()
    ]
    receipts = dict(
        json.loads(line)
        for line in journey.sql(
            db,
            "SELECT json_build_array(task, json_build_object('commit', commit_id, "
            "'outcome', outcome)) FROM flow_native_v1.acceptance WHERE succeeded",
        ).splitlines()
    )
    return identity, run, revision, receipts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PostgreSQL 16 Docker image"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-rerun-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            journey = Journey(root, Path(docker).resolve())
            install(root, wheel, journey.env)  # Includes the passive import probe.
            with journey.server(args.image) as version:
                python = journey.flow.with_name("python")
                env = journey.env
                check_engine_selection(
                    root, journey.flow, python, env, "cli", False, postgres=journey
                )
                check_engine_selection(
                    root, journey.flow, python, env, "sdk", None, sdk=True,
                    postgres=journey,
                )
                check_engine_successful_downstream(root, journey.flow, env, postgres=journey)
                check_engine_code_fix(root, journey.flow, python, env, postgres=journey)
                check_engine_held(root, journey.flow, python, env, postgres=journey)
                check_engine_yaml(root, journey.flow, python, env, postgres=journey)
    except (
        AssertionError,
        KeyError,
        OSError,
        ValueError,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"FAIL installed ordinary rerun (PostgreSQL): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary rerun (PostgreSQL {version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
