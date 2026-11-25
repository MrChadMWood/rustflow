#!/usr/bin/env python3
"""Assemble and test a local native candidate; not a distribution command."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
import tomllib
from pathlib import Path

FIXTURE = "tests/fixtures/history/failed.lfr"
PROFILE = "profiles/candidates/native-read.json"
FILES = (
    "LICENSE", "NOTICE.md", "Cargo.lock", FIXTURE,
    "contracts/sqlite-build.json",
    "schemas/command-result.schema.json", "schemas/operational-profile.schema.json",
    "third_party/SAPHYR_MODIFICATION_NOTICE.md", "third_party/saphyr-parser-range.patch",
    "third_party/saphyr-parser.provenance.json", "third_party/saphyr-parser/LICENSE",
    "third_party/saphyr-parser/.licenses/ChenYuheng-Apache",
    "third_party/saphyr-parser/.licenses/ChenYuheng-MIT",
    "third_party/saphyr-parser/.licenses/Ethiraric-Apache",
    "third_party/saphyr-parser/.licenses/Ethiraric-MIT",
    "web/assets/app.css", "web/assets/app.js", "web/assets/index.html",
    "profiles/candidates/builder-linux-dx008.json", "profiles/candidates/builder-linux.json",
    "profiles/candidates/gate-linux.json", "profiles/candidates/ipc-boundary.json", PROFILE,
    "profiles/candidates/prepared-python-linux-dx008.json",
    "profiles/candidates/prepared-python-linux.json", "profiles/candidates/storage-linux.json",
)
LOADER = "/lib64/ld-linux-x86-64.so.2"
SONAMES = {Path(LOADER).name, "libgcc_s.so.1", "libc.so.6", "libm.so.6"}


def run(*args: str, cwd: Path, env: dict[str, str] | None = None,
        expected: int = 0, trace: bool = True) -> str:
    if trace:
        print(f"+ (cd {shlex.quote(str(cwd))} && {shlex.join(args)})", flush=True)
    result = subprocess.run(
        args, cwd=cwd, env=env, stdin=subprocess.DEVNULL, capture_output=True,
        text=True, encoding="utf-8", errors="replace", timeout=1800, check=False,
    )
    if trace or result.returncode != expected:
        print(result.stdout, end="")
        print(result.stderr, end="", file=sys.stderr)
        print(f"exit: {result.returncode}", flush=True)
    if result.returncode != expected:
        raise ValueError(f"{args[0]} returned {result.returncode}, expected {expected}")
    return result.stdout


def committed_cut(repo: Path, expected: str) -> str:
    head = run("git", "rev-parse", "HEAD", cwd=repo).strip()
    if head != expected:
        raise ValueError(f"expected exact HEAD {expected}, got {head}")
    if run("git", "status", "--porcelain=v1", "--untracked-files=all", cwd=repo):
        raise ValueError("source checkout must be clean (including untracked files)")
    return head


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def manifest(files: dict[str, bytes]) -> dict[str, dict[str, str | int]]:
    return {
        name: {"sha256": digest(data), "size": len(data),
               "mode": 0o755 if name == "bin/flow" else 0o644}
        for name, data in sorted(files.items())
    }


def pack(archive: Path, files: dict[str, bytes]) -> None:
    with tarfile.open(archive, "x", format=tarfile.USTAR_FORMAT) as tar:
        for name, entry in manifest(files).items():
            member = tarfile.TarInfo(name)
            member.mode = int(entry["mode"])
            member.size = int(entry["size"])
            tar.addfile(member, io.BytesIO(files[name]))


def unpack(archive: Path, destination: Path, expected: dict[str, bytes]) -> None:
    inventory = manifest(expected)
    destination.mkdir()
    with tarfile.open(archive, "r:") as tar:
        entries = tar.getmembers()
        if [entry.name for entry in entries] != list(inventory):
            raise ValueError("archive member set/order differs from the expected inventory")
        for member in entries:
            entry = inventory[member.name]
            if not member.isfile() or (member.mode, member.size) != (entry["mode"], entry["size"]):
                raise ValueError(f"unexpected tar metadata for {member.name}")
            stream = tar.extractfile(member)
            if stream is None or (data := stream.read()) != expected[member.name]:
                raise ValueError(f"unexpected tar content for {member.name}")
            path = destination / member.name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            path.chmod(member.mode)


def elf_needs(report: str) -> set[str]:
    if (re.findall(r"Requesting program interpreter: ([^\]]+)", report) != [LOADER]
            or re.search(r"\((?:RPATH|RUNPATH)\)", report)):
        raise ValueError("expected the x86-64 glibc loader and no embedded library search path")
    needed = set(re.findall(r"\(NEEDED\).*\[([^\]]+)\]", report))
    if not needed or needed - SONAMES:
        raise ValueError(f"unexpected native library set: {sorted(needed)}")
    return needed


def runtime_mounts(binary: Path, cwd: Path, env: dict[str, str]) -> list[str]:
    needed = elf_needs(run("readelf", "-W", "-l", "-d", str(binary), cwd=cwd, env=env))
    cache = run("ldconfig", "-p", cwd=cwd, env=env, trace=False)
    mounts = ["--ro-bind", LOADER, LOADER]
    for name in sorted(needed - {Path(LOADER).name}):
        # Select only system x86-64 libraries, never a directory or a cache from the host.
        paths = re.findall(rf"^\s*{re.escape(name)} \([^\n]*x86-64[^\n]*\) => (\S+)$",
                           cache, re.MULTILINE)
        for path in paths:
            candidate = Path(path).resolve()
            if candidate.is_file() and any(candidate.is_relative_to(root)
                                           for root in ("/usr/lib", "/usr/lib64")):
                mounts.extend(["--ro-bind", str(candidate), f"/runtime/{name}"])
                break
        else:
            raise ValueError(f"missing system library {name} in ldconfig cache")
    return mounts


def verify(destination: Path, cwd: Path, mounts: list[str], env: dict[str, str]) -> None:
    # No host /usr, /home, /proc, checkout, cache, or shell. Not a task sandbox.
    prefix = [
        "bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv",
        *mounts, "--setenv", "LD_LIBRARY_PATH", "/runtime",
        "--setenv", "PATH", "/nonexistent", "--dev-bind", "/dev/urandom", "/dev/urandom",
        "--ro-bind", str(destination), "/installed", "--dir", "/unrelated",
        "--chdir", "/unrelated", "--", "/installed/bin/flow",
    ]

    def flow(operation: str, *args: str, status: int = 0) -> dict:
        result = json.loads(run(*prefix, operation, *args, "--json", cwd=cwd, env=env,
                                expected=status))
        if result["schema_version"] != 1 or result["operation"] != operation.lstrip("-"):
            raise ValueError(f"unexpected command envelope for {operation}")
        if status == 0 and (result["operation_status"] != "OK" or result["error"] is not None):
            raise ValueError(f"unexpected operation result for {operation}")
        return result

    if "--candidate-profile" not in flow("--help")["data"]["text"]:
        raise ValueError("help did not describe explicit candidate profiles")
    if "unqualified" not in flow("--version")["data"]["text"]:
        raise ValueError("version did not identify a development candidate")
    args = (f"/installed/{FIXTURE}", "--limit", "2")
    if flow("history", *args, status=2)["error"]["code"] != "PROFILE_REQUIRED":
        raise ValueError("history did not require the explicit profile")
    history = flow("history", *args, "--profile", f"/installed/{PROFILE}", "--candidate-profile")
    events = [event["kind"] for event in history["data"]["events"]]
    if events != ["ATTEMPT_STARTED", "ATTEMPT_FAILED"] or history["outcomes"]["execution"] != "FAILED":
        raise ValueError("history did not retain the synthetic failed execution")


def smoke(repo: Path, commit: str, out: Path, cargo_home: Path) -> None:
    commit = committed_cut(repo, commit)
    if out.is_relative_to(repo) or repo.is_relative_to(out):
        raise ValueError("use a fresh output directory outside the checkout")
    if not (cargo_home / "registry").is_dir():
        raise ValueError("provide an explicitly prepared Cargo home with a registry cache")
    out.mkdir(mode=0o700)
    source = out / "source"
    source.mkdir()
    with (out / "source.tar").open("xb") as exported:
        subprocess.run(["git", "archive", "--format=tar", commit], cwd=repo, stdout=exported,
                       check=True, timeout=120)
    with tarfile.open(out / "source.tar", "r:") as tar:
        tar.extractall(source, filter="data")
    files = {name: (source / name).read_bytes() for name in FILES}
    toolchain = tomllib.loads((source / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    home = out / "build-home"
    tmp = out / "tmp"
    home.mkdir()
    tmp.mkdir()
    env = {
        "PATH": os.environ["PATH"], "HOME": str(home), "LC_ALL": "C", "TZ": "UTC",
        "TMPDIR": str(tmp),
        "RUSTUP_HOME": str(Path(os.getenv("RUSTUP_HOME", Path.home() / ".rustup")).resolve()),
        "CARGO_HOME": str(cargo_home), "CARGO_TARGET_DIR": str(out / "target"),
        "CARGO_INCREMENTAL": "0", "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_ENCODED_RUSTFLAGS": f"--remap-path-prefix={out}=/build",
        "CC_SHELL_ESCAPED_FLAGS": "1",
        "CFLAGS": shlex.join([f"-ffile-prefix-map={out}=/build"]),
    }
    # Cargo's offline mode does not control rustup provisioning. Use installed
    # toolchain binaries directly; do not let rustup resolve or download anything.
    installed = Path(env["RUSTUP_HOME"]) / "toolchains" / f"{toolchain}-x86_64-unknown-linux-gnu/bin"
    if not all((installed / tool).is_file() for tool in ("rustc", "cargo")):
        raise ValueError("the pinned x86-64 Linux GNU rustup toolchain must already be installed")
    env["RUSTC"] = str(installed / "rustc")
    cargo = str(installed / "cargo")
    print(f"build environment overrides: {json.dumps(env, sort_keys=True)}", flush=True)
    rustc = run(env["RUSTC"], "-vV", cwd=source, env=env)
    run(cargo, "build", "--locked", "--offline", "-p", "flow-cli", "--bin", "flow", cwd=source, env=env)
    tree = run(cargo, "tree", "--locked", "--offline", "-p", "flow-cli", "--edges", "normal,build",
               "--charset", "ascii", "--format", "{p} {l}", cwd=source, env=env)
    files["cargo-tree.txt"] = tree.replace(str(source), "/source").encode()
    files["bin/flow"] = (out / "target/debug/flow").read_bytes()
    archive = out / "rustflow-native-local-only.tar"
    files["PACKAGE.json"] = (json.dumps({
        "scope": "local native smoke only; not cleared for distribution",
        "commit": commit, "rustc": rustc, "members": manifest(files),
    }, sort_keys=True, indent=2) + "\n").encode()
    pack(archive, files)
    destination = out / "relocated-install"
    unpack(archive, destination, files)
    mounts = runtime_mounts(destination / "bin/flow", out, env)
    verify(destination, out, mounts, env)
    with archive.open("rb") as stream:
        print(f"PASS {hashlib.file_digest(stream, 'sha256').hexdigest()}  {archive}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True, help="full expected HEAD commit ID")
    parser.add_argument("--out", type=Path, required=True, help="new directory outside the checkout")
    parser.add_argument("--cargo-home", type=Path, required=True, help="prepared offline Cargo home")
    args = parser.parse_args()
    try:
        smoke(Path(__file__).resolve().parents[1], args.commit, args.out.resolve(), args.cargo_home.resolve())
    except (KeyError, ValueError, OSError, subprocess.SubprocessError, tarfile.TarError) as error:
        print(f"package smoke failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
