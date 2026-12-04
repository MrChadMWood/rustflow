#!/usr/bin/env python3
"""Stage a private, offline install-like deferral fixture; never write a wheel."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile

import build_local_preview as preview


FEATURE = "sqlite-deferral-package-candidate"
SIDECAR = "flow_sdk/_bin/flow-local-deferral"
EXTRA = ("_local_deferral.py", "_local_deferral_worker.py", "_local_deferral_package.py")


def stage(repo, out):
    tag, _, libc = preview.platform_policy()
    if out.is_relative_to(repo):
        raise ValueError("stage must be outside the checkout")
    if preview.git(repo, "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none"):
        raise ValueError("staging requires a clean committed checkout")
    commit = preview.git(repo, "rev-parse", "HEAD^{commit}")
    tree = preview.git(repo, "rev-parse", f"{commit}^{{tree}}")
    interpreter = Path(sys.executable).resolve(strict=True)
    python_digest = preview.digest(preview.checked_binary(interpreter))
    minor = str(sys.version_info.minor)
    out.mkdir(mode=0o700)
    try:
        with tempfile.TemporaryDirectory(prefix="deferral-build-", dir=out.parent) as temporary:
            work = Path(temporary)
            source = work / "source"
            source.mkdir()
            archive = out / f"rustflow-source-{commit}.tar.gz"
            preview.git(repo, "archive", "--format=tar.gz", f"--output={archive}", commit)
            with tarfile.open(archive) as tar:
                if any(not (entry.isfile() or entry.isdir()) for entry in tar):
                    raise ValueError("archive must contain only regular files and directories")
                tar.extractall(source, filter="data")

            env = preview.cargo_environment(work)
            env.update(CARGO_PROFILE_DEV_DEBUG="0", RF_DEFERRAL_BUILD_PYTHON_MINOR=minor,
                       RF_DEFERRAL_BUILD_PYTHON_SHA256=python_digest)
            rustc = subprocess.check_output(["rustc", "-vV"], cwd=source, env=env, text=True).strip()
            if f"host: {preview.TARGET}" not in rustc.splitlines():
                raise ValueError(f"stage requires a native {preview.TARGET} Rust toolchain")
            cargo = subprocess.check_output(["cargo", "--version"], cwd=source, env=env, text=True).strip()
            default, baseline = preview.cargo_build(source, env, True, 1, stage=True)
            binary, candidate = preview.cargo_build(source, env, True, 1, stage=True, stage_feature=FEATURE)
            licenses, inventory = preview.native_notices(source, Path(env["CARGO_HOME"]), baseline | candidate)

            venv = out / "venv"
            subprocess.run([interpreter, "-IB", "-m", "venv", "--without-pip", venv],
                           cwd=out, env={}, check=True)
            site = venv / f"lib/python3.{minor}/site-packages"
            if not site.is_dir():
                raise ValueError("stage requires the standard Linux venv site-packages layout")
            files = preview.preview_payload(source, default)
            files.update({f"flow_sdk/{name}": (source / "python/flow_sdk" / name).read_bytes()
                          for name in EXTRA})
            files[SIDECAR] = binary
            files[SIDECAR + ".sha256"] = (preview.digest(binary) + "\n").encode()
            for name, body in files.items():
                dest = site / name
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(body)
                dest.chmod(0o555 if name in (preview.NATIVE, SIDECAR) else 0o444)
            for name, body in licenses.items():
                dest = out / "licenses" / name
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(body)
            provenance = {
                "kind": "private-deferral-stage-not-a-wheel", "commit": commit, "tree": tree,
                "source_archive": archive.name, "source_archive_sha256": preview.digest(archive.read_bytes()),
                "cargo_lock_sha256": preview.digest((source / "Cargo.lock").read_bytes()),
                "registry_build_inputs": inventory, "target": preview.TARGET, "profile": "dev",
                "cargo": cargo, "rustc": rustc, "libc": libc, "prospective_wheel_tag": tag,
                "cpython": sys.version.split()[0], "interpreter_sha256": python_digest,
                "features": {preview.NATIVE: [], SIDECAR: [FEATURE]},
                "payload_sha256": {name: preview.digest(body) for name, body in files.items()},
            }
            (out / "stage-source.json").write_bytes(preview.json_bytes(provenance))
    except BaseException:
        shutil.rmtree(out)
        raise
    return venv / "bin/python"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(stage(Path(__file__).resolve().parents[1], args.out_dir.resolve()))
    except (OSError, ValueError, KeyError, tarfile.TarError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"private staging failed: {error}\n")


if __name__ == "__main__":
    main()
