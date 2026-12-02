"""Launch the supervised role fixture with a disposable PostgreSQL socket."""

import os
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from tools.tests.native_provider_read_subprocess import ATTEMPT_FENCED_CASES, FENCED_CASES


def main(binary, workspace, mode="fenced"):
    # Share the existing local-Docker, socket-only fixture without invoking any
    # installed-preview tests or passing a caller-supplied DB address.
    root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(root / "tests/installed"))
    from postgres_preview import Journey
    from preview_matrix import POSTGRES_IMAGE

    docker = shutil.which("docker")
    if docker is None:
        raise RuntimeError("local Docker with cached postgres:16.4 is required")
    databases = {"fenced": len(FENCED_CASES), "attempt-fenced": len(ATTEMPT_FENCED_CASES),
                 "claim-commit-lost": 1, "claim-commit-deadline": 1, "replacement": 1,
                 "replacement-publication-lost": 1}[mode]
    with TemporaryDirectory(prefix="rf-fenced-") as directory:
        journey = Journey(Path(directory).resolve(), Path(docker).resolve())
        with journey.server(POSTGRES_IMAGE, expected_major=16) as version:
            if version != "160004":
                raise RuntimeError(f"expected PostgreSQL 16.4, got {version}")
            for index in range(databases):
                journey.sql("postgres", f"CREATE DATABASE fenced_{index}")
            # Keep the host's 0700 parent intact. Pass just the directory FD
            # across unshare, then only to the native caller (not the provider).
            fd = os.open(journey.socket, os.O_PATH | os.O_DIRECTORY | os.O_CLOEXEC)
            try:
                subprocess.run(
                    [
                        "unshare", "--user", "--map-root-user", "--map-auto", "--net",
                        sys.executable, "-B", "-m", "tools.tests.native_provider_read_subprocess",
                        binary, mode, workspace, str(fd),
                    ],
                    cwd=root, pass_fds=(fd,), check=True,
                )
            finally:
                os.close(fd)


if __name__ == "__main__":
    main(*sys.argv[1:])
