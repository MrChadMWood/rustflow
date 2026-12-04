"""Run the ordinary PostgreSQL/local-CAS JSON consumer on a private PG 16.4."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests" / "installed"))
from postgres_preview import Journey  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("test_binary", type=Path, help="exact-source flow-local Rust test binary")
    parser.add_argument("--temp-parent", type=Path, required=True)
    args = parser.parse_args()
    test_binary = args.test_binary.resolve(strict=True)
    docker = shutil.which("docker")
    if docker is None:
        parser.error("local Docker CLI is required")
    with tempfile.TemporaryDirectory(
        prefix="rf-pgj-", dir=args.temp_parent.resolve(strict=True)
    ) as temp:
        root = Path(temp)
        journey = Journey(root, docker)
        image = journey.command(
            "require cached postgres:16.4",
            [*journey.docker, "image", "inspect", "--format", "{{.Id}}", "postgres:16.4"],
        ).strip()
        journey.command(
            "create offline venv",
            [sys.executable, "-I", "-m", "venv", "--without-pip", root / "venv"],
        )
        python = root / "venv" / "bin" / "python"
        site = Path(
            journey.command(
                "venv site-packages",
                [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
            ).strip()
        )
        # Exercise the source SDK with -I and a scrubbed worker environment.
        (site / "rustflow-fixture.pth").write_text(f"{ROOT / 'python'}\n", encoding="utf-8")
        with journey.server(image, persistent=True, expected_major=16):
            for name in ("json_run", "json_exact", "json_corrupt", "json_stale"):
                journey.sql("postgres", f"CREATE DATABASE {name}")
            subprocess.run(
                [test_binary, "--ignored", "--test-threads=1", "postgres_local_json_exact_consumer"],
                cwd=root,
                env={
                    **journey.flow_env("postgres"),
                    "RF_PG_JSON_PYTHON": os.fspath(python),
                    "RF_PG_JSON_FIXTURE_ROOT": os.fspath(root),
                },
                check=True,
                timeout=90,
            )


if __name__ == "__main__":
    main()
