"""Rehearse the sensor race and restart using an exact installed wheel."""

import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from local_preview import ROOT, require
from ordinary_retry import install_sqlite_venv


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--cursor-reset", action="store_true")
    mode.add_argument("--multiple-targets", action="store_true")
    mode.add_argument("--dispatch", action="store_true")
    mode.add_argument("--rounds", action="store_true",
                      help="three competing rounds on a new and established cursor head")
    mode.add_argument("--exact-cut", action="store_true",
                      help="dispatch only from the exact accepted catalog cut")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    require(wheel.is_file() and wheel.suffix == ".whl", "expected a stock wheel")
    with tempfile.TemporaryDirectory(prefix="rf-sensor-") as directory:
        root = Path(directory).resolve()
        flow, env = install_sqlite_venv(root, wheel)
        python = flow.with_name("python")
        native = subprocess.check_output(
            [python, "-I", "-c", "from flow_sdk.local import _NATIVE; print(_NATIVE)"],
            cwd=root, env=env, text=True, timeout=10,
        ).strip()
        require(Path(native).is_relative_to(root / "venv"), "native binary is not wheel installed")
        selector = "atomic_sensor_stock_installed_race_restart"
        if args.cursor_reset:
            selector = "atomic_sensor_stock_installed_cursor_reset_retains_request_identity"
        elif args.multiple_targets:
            selector = "atomic_sensor_stock_installed_multiple_targets"
        elif args.dispatch:
            selector = "atomic_sensor_stock_installed_dispatch"
        elif args.rounds:
            selector = "atomic_sensor_stock_installed_rounds_race"
        elif args.exact_cut:
            selector = "atomic_sensor_stock_installed_exact_catalog_cut"
        result = subprocess.run(
            [
                "cargo", "test", "--offline", "--locked", "-j", "1", "-p", "flow-store",
                "--lib", selector, "--", "--ignored", "--nocapture", "--test-threads=1",
            ],
            cwd=ROOT,
            env={
                **os.environ,
                "TMPDIR": str(root),
                "RF_SENSOR_INSTALLED_FLOW_LOCAL": native,
                "RF_SENSOR_INSTALLED_PYTHON": str(python),
            },
            stdout=subprocess.PIPE,
            text=True,
            check=False,
        )
        print(result.stdout, end="", flush=True)
        result.check_returncode()
        require(f"::{selector} ... ok" in result.stdout, "installed sensor test did not pass")


if __name__ == "__main__":
    main()
