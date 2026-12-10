"""Run the authored scalar checkpoint lifecycle from an exact stock wheel."""

import argparse
from pathlib import Path
import subprocess
import tempfile

from local_preview import ROOT, require
from ordinary_retry import install_sqlite_venv


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    require(wheel.is_file() and wheel.suffix == ".whl", "expected a stock wheel file")
    with tempfile.TemporaryDirectory(prefix="rf-ordinary-deferral-") as directory:
        root = Path(directory)
        flow, env = install_sqlite_venv(root, wheel)
        subprocess.run(
            [flow.with_name("python"), "-IB", ROOT / "tools/tests/ordinary_deferral_lifecycle.py", "-v"],
            cwd=root,
            env={**env, "RF_DEFERRAL_WHEEL": str(wheel)},
            timeout=180,
            check=True,
        )


if __name__ == "__main__":
    main()
