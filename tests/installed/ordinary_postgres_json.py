"""Exercise installed PostgreSQL/local-CAS JSON, including configured replacement."""

import argparse
import os
import re
import shutil
import subprocess
import sys
import sysconfig
import tempfile
from pathlib import Path

from postgres_preview import ROOT, Journey, require
from ordinary_objects import (
    Case, JSON_CONSUME, JSON_PRODUCE, PAYLOAD, YamlCase, check_offline_placed_object, check_placed_json,
)
from preview_matrix import POSTGRES_IMAGE, POSTGRES_MAJOR, expected_postgres_major

sys.path.insert(0, str(ROOT / "tools"))
try:
    from ordinary_postgres_json_fixture import public_journey, public_resume
finally:
    sys.path.pop(0)


def check_json(journey, wheel, image, major):
    journey.install(wheel)
    python = journey.flow.with_name("python")
    site = Path(journey.command(
        "installed site-packages",
        [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
    ).strip())
    native = (site / "flow_sdk/_bin/flow-local").resolve()
    require(
        native.is_relative_to(journey.flow.parents[1])
        and native.is_file() and os.access(native, os.X_OK),
        "wheel did not install an executable package-local flow-local",
    )
    image_id = journey.command(
        "require cached PostgreSQL image",
        [*journey.docker, "image", "inspect", "--format", "{{.Id}}", "--", image],
        timeout=30,
    ).strip()
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", image_id), "expected one cached image ID")
    with journey.server(image_id, expected_major=major) as version:
        for db in ("json_public", "json_sdk", "json_resume_cli", "json_resume_sdk", "json_placed"):
            journey.sql("postgres", f"CREATE DATABASE {db}")
        public_journey(journey, native, python)
        public_resume(journey, python, sdk=False)
        public_resume(journey, python, sdk=True)
        check_placed_json(Case(
            journey.root / "json_placed", journey.flow, python, journey.flow_env("json_placed"),
            "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD,
        ), postgres=journey)
        for db, authoring in (("json_offline", Case), ("json_offline_yaml", YamlCase)):
            journey.sql("postgres", f"CREATE DATABASE {db}")
            check_offline_placed_object(authoring(
                journey.root / db, journey.flow, python, journey.flow_env(db),
                "json", JSON_PRODUCE, JSON_CONSUME,
            ), postgres=journey)
    return version


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="preview wheel outside this checkout")
    parser.add_argument("--image", default=POSTGRES_IMAGE, help="cached PostgreSQL Docker image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if (
        sys.platform != "linux" or sys.implementation.name != "cpython"
        or sysconfig.get_config_var("Py_GIL_DISABLED")
    ):
        parser.error("use a GIL-enabled Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("local Docker with a cached PostgreSQL 16+ image is required")

    try:
        major = expected_postgres_major()
        require(major >= POSTGRES_MAJOR, f"expected PostgreSQL {POSTGRES_MAJOR} or newer")
        with tempfile.TemporaryDirectory(prefix="rf-pgj-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / "probe/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            version = check_json(Journey(root, Path(docker).resolve()), wheel, args.image, major)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed PostgreSQL JSON: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed PostgreSQL JSON fresh, runner-loss resume, and configured replacement (server_version_num={version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
