#!/usr/bin/env python3
"""Build a RustFlow preview or alpha release wheel from an exact committed source cut."""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import io
import json
import os
import platform
import re
import shutil
import stat
import struct
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
import tomllib
import zipfile
from pathlib import Path

DIST = "rustflow_local_preview"
TARGET = "x86_64-unknown-linux-gnu"
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
PYTHON_MODULES = (
    "local.py", "local_config.py", "_local_cli.py", "_local_worker.py",
    "_local_repair.py", "_local_object.py",
)
NATIVE = "flow_sdk/_bin/flow-local"
DEFERRAL_NATIVE = "flow_sdk/_bin/flow-local-deferral"
DEFERRAL_FEATURE = "sqlite-deferral-package-candidate"
DEFERRAL_MODULES = ("_local_deferral.py", "_local_deferral_worker.py", "_local_deferral_package.py")
DEFERRAL_KIND = "private-deferral72-wheel"
SEMANTIC_YIELD_NATIVE = "flow_sdk/_bin/flow-local-semantic-yield"
SEMANTIC_YIELD_FEATURE = "sqlite-semantic-yield-candidate"
SEMANTIC_YIELD_MODULE = "_local_semantic_yield.py"
SEMANTIC_YIELD_KIND = "private-semantic-yield-wheel"
PREVIEW_INIT = b'"""RustFlow local preview; see flow_sdk.local for the public API."""\n'
NOTICE_NAME = re.compile(r"(?:LICEN[CS]E|NOTICE|COPYING|COPYRIGHT)(?:[-_.].*)?", re.I)
REPO_NOTICES = (
    "LICENSE",
    "NOTICE.md",
    "third_party/SAPHYR_MODIFICATION_NOTICE.md",
    "third_party/saphyr-parser/LICENSE",
    "third_party/saphyr-parser/.licenses/ChenYuheng-Apache",
    "third_party/saphyr-parser/.licenses/ChenYuheng-MIT",
    "third_party/saphyr-parser/.licenses/Ethiraric-Apache",
    "third_party/saphyr-parser/.licenses/Ethiraric-MIT",
)


def git(repo: Path, *args: str) -> str:
    env = dict(os.environ, GIT_NO_REPLACE_OBJECTS="1", GIT_OPTIONAL_LOCKS="0")
    return subprocess.check_output(["git", *args], cwd=repo, env=env, text=True).strip()


def release_versions(repo: Path, commit: str) -> tuple[str, str]:
    manifest = tomllib.loads(git(repo, "show", f"{commit}:crates/flow-cli/Cargo.toml"))
    version = manifest["package"]["version"]
    match = re.fullmatch(
        r"((?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2})-alpha\.([1-9][0-9]*)",
        version,
    )
    if match is None:
        raise ValueError("release builds require a Cargo version of the form X.Y.Z-alpha.N")
    return version, f"{match[1]}a{match[2]}"


def platform_policy() -> tuple[str, str, str]:
    if sys.platform != "linux" or platform.machine() != "x86_64" or struct.calcsize("P") != 8:
        raise ValueError("preview builds require native Linux x86_64")
    libc = os.confstr("CS_GNU_LIBC_VERSION")
    if not libc or not libc.startswith("glibc "):
        raise ValueError("preview builds require glibc Linux")
    minor = sys.version_info.minor
    if (platform.python_implementation() != "CPython" or sys.version_info.major != 3
            or minor not in (13, 14) or sysconfig.get_config_var("Py_GIL_DISABLED")):
        raise ValueError("preview builds require standard (GIL-enabled) CPython 3.13 or 3.14")
    # No Python extension/ABI dependency, but constrain the interpreter and platform.
    return f"cp3{minor}-none-linux_x86_64", ">=3.13", libc


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def json_bytes(value: object) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def checked_binary(path: Path) -> bytes:
    binary = path.read_bytes()
    if (not os.access(path, os.X_OK) or len(binary) < 64 or binary[:7] != b"\x7fELF\x02\x01\x01"
            or struct.unpack_from("<HH", binary, 16) not in ((2, 62), (3, 62))):
        raise ValueError("Cargo did not produce an executable Linux x86_64 ELF")
    return binary


def deferral_interpreter() -> tuple[Path, str, str]:
    interpreter = Path(sys.executable).resolve(strict=True)
    binary = checked_binary(interpreter)
    if len(binary) > 64 * 1024 * 1024:
        raise ValueError("the deferral interpreter exceeds the native launcher size limit")
    return interpreter, str(sys.version_info.minor), digest(binary)


def cargo_environment(private: Path) -> dict[str, str]:
    cache = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo")) / "registry"
    home = private / "cargo-home"
    # Seed only dependency archives and index snapshots, not extracted source,
    # config, incremental artifacts, credentials, or mutable Cargo bookkeeping.
    for kind in ("cache", "index"):
        if (cache / kind).is_dir():
            shutil.copytree(cache / kind, home / "registry" / kind)
    env = {key: value for key, value in os.environ.items() if not key.startswith(("CARGO_", "RUST"))}
    if "RUSTUP_HOME" in os.environ:
        env["RUSTUP_HOME"] = os.environ["RUSTUP_HOME"]
    env.update(CARGO_HOME=str(home), CARGO_TARGET_DIR=str(private / "target"),
               CARGO_BUILD_BUILD_DIR=str(private / "build"), CARGO_INCREMENTAL="0")
    return env


def cargo_build(source: Path, env: dict[str, str], offline: bool, jobs: int | None, *,
                stage: bool = False,
                deferral_pin: tuple[str, str] | None = None,
                semantic_yield: bool = False) -> tuple[bytes, set[Path]]:
    args = ["cargo", "build", "--locked", "-p", "flow-cli", "--bin", "flow-local",
            "--target", TARGET, "--message-format=json-render-diagnostics"]
    if not stage:
        args.append("--release")
    if deferral_pin is not None:
        if not offline:
            raise ValueError("the private deferral build requires --offline")
        minor, sha256 = deferral_pin
        args.extend(["--features", DEFERRAL_FEATURE])
        env = dict(env, RF_DEFERRAL_BUILD_PYTHON_MINOR=minor, RF_DEFERRAL_BUILD_PYTHON_SHA256=sha256)
    if semantic_yield:
        if not offline or jobs != 1 or stage or deferral_pin is not None:
            raise ValueError("semantic yield sidecar requires its own offline single-job release build")
        args.extend(["--features", SEMANTIC_YIELD_FEATURE])
    if offline:
        args.append("--offline")
    if jobs is not None:
        args.extend(["--jobs", str(jobs)])
    result = subprocess.run(args, cwd=source, env=env, stdout=subprocess.PIPE, text=True, check=True)
    messages = [json.loads(line) for line in result.stdout.splitlines()]
    artifacts = [msg for msg in messages if msg["reason"] == "compiler-artifact"]
    bins = [Path(msg["executable"]) for msg in artifacts if msg.get("executable")
            and msg["target"]["name"] == "flow-local" and msg["target"]["kind"] == ["bin"]
            and Path(msg["manifest_path"]) == source / "crates/flow-cli/Cargo.toml"]
    expected = Path(env["CARGO_TARGET_DIR"]) / TARGET / ("debug" if stage else "release") / "flow-local"
    if bins != [expected]:
        raise ValueError("Cargo output is not the dedicated flow-local binary")
    return checked_binary(expected), {Path(msg["manifest_path"]) for msg in artifacts}


def native_notices(source: Path, home: Path, manifests: set[Path]) -> tuple[dict[str, bytes], list[dict]]:
    """Collect notices from locked registry archives for the actual build graph."""
    files = {path: (source / path).read_bytes() for path in REPO_NOTICES}
    locks = {(pkg["name"], pkg["version"]): pkg for pkg in
             tomllib.loads((source / "Cargo.lock").read_text())["package"] if "source" in pkg}
    inventory = []
    registry_src = home / "registry/src"
    for manifest in manifests:
        if manifest.is_relative_to(source):
            continue  # Workspace and vendored licenses above.
        if not manifest.is_relative_to(registry_src) or manifest.parent.parent.parent != registry_src:
            raise ValueError(f"unexpected Cargo package source: {manifest}")
        pkg = tomllib.loads(manifest.read_text())["package"]
        locked = locks[(pkg["name"], pkg["version"])]
        key = f"{pkg['name']}-{pkg['version']}"
        if locked["source"] != REGISTRY or manifest.parent.name != key:
            raise ValueError(f"unexpected registry source for {key}")
        archive = home / "registry/cache" / manifest.parent.parent.name / f"{key}.crate"
        raw = archive.read_bytes()
        if digest(raw) != locked["checksum"]:
            raise ValueError(f"Cargo.lock checksum mismatch: {key}")
        with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tar:
            if not (locked_manifest := tar.extractfile(f"{key}/Cargo.toml")) or (
                    locked_manifest.read() != manifest.read_bytes()):
                raise ValueError(f"registry manifest differs from locked archive: {key}")
            names = {p.name for m in tar if m.isfile() and (p := Path(m.name)).parent == Path(key)
                     and NOTICE_NAME.fullmatch(p.name)}
            if "license-file" in pkg:
                names.add(pkg["license-file"])
            if (not names or not (pkg.get("license") or pkg.get("license-file"))
                    or ("Unicode-3.0" in (pkg.get("license") or "") and "LICENSE-UNICODE" not in names)):
                raise ValueError(f"no declared license or notices in registry package {key}")
            for name in sorted(names):
                if Path(name).is_absolute() or ".." in Path(name).parts:
                    raise ValueError(f"invalid notice path in registry package {key}")
                member = tar.getmember(f"{key}/{name}")
                stream = tar.extractfile(member) if member.isfile() else None
                if stream is None or not (contents := stream.read()):
                    raise ValueError(f"missing notice in registry package {key}: {name}")
                files[f"crates/{key}/{name}"] = contents
        inventory.append({"name": pkg["name"], "version": pkg["version"], "source": REGISTRY,
                          "sha256": locked["checksum"], "license": pkg.get("license"),
                          "notices": [f"crates/{key}/{name}" for name in sorted(names)]})
    return files, sorted(inventory, key=lambda item: (item["name"], item["version"]))


def write_wheel(path: Path, files: dict[str, bytes], info: str, executables: tuple[str, ...]) -> None:
    record = io.StringIO(newline="")
    writer = csv.writer(record, lineterminator="\n")
    with zipfile.ZipFile(path, "x") as zip_file:
        def write(name: str, data: bytes) -> None:
            entry = zipfile.ZipInfo(name)  # Fixed ZIP timestamp (1980-01-01).
            entry.create_system = 3  # Unix permissions; pip uses the execute bits.
            mode = 0o755 if name in executables else 0o644
            entry.external_attr = (stat.S_IFREG | mode) << 16
            zip_file.writestr(entry, data, compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)

        for name, data in sorted(files.items()):
            checksum = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
            writer.writerow((name, f"sha256={checksum}", len(data)))
            write(name, data)
        writer.writerow((f"{info}/RECORD", "", ""))
        write(f"{info}/RECORD", record.getvalue().encode())


def preview_payload(source: Path, binary: bytes) -> dict[str, bytes]:
    files = {f"flow_sdk/{name}": (source / "python/flow_sdk" / name).read_bytes()
             for name in PYTHON_MODULES}
    files["flow_sdk/__init__.py"] = PREVIEW_INIT
    files[NATIVE] = binary
    return files


def deferral_payload(source: Path, binary: bytes, sidecar: bytes) -> dict[str, bytes]:
    if binary == sidecar:
        raise ValueError("the deferral sidecar must differ from the default binary")
    files = preview_payload(source, binary)
    files.update({f"flow_sdk/{name}": (source / "python/flow_sdk" / name).read_bytes()
                  for name in DEFERRAL_MODULES})
    files[DEFERRAL_NATIVE] = sidecar
    files[DEFERRAL_NATIVE + ".sha256"] = (digest(sidecar) + "\n").encode()
    return files


def package(path: Path, info: str, version: str, tag: str, requires_python: str,
            payload: dict[str, bytes], licenses: dict[str, bytes], provenance: dict,
            executables: tuple[str, ...]) -> None:
    files = dict(payload)
    files[f"{info}/WHEEL"] = ("Wheel-Version: 1.0\nGenerator: rustflow-local-preview\n"
                              f"Root-Is-Purelib: false\nTag: {tag}\n").encode()
    files[f"{info}/entry_points.txt"] = b"[console_scripts]\nflow = flow_sdk._local_cli:main\n"
    headers = ["Metadata-Version: 2.4", "Name: rustflow-local-preview", f"Version: {version}",
               "Summary: RustFlow local ordinary-task preview (not for publication)",
               f"Requires-Python: {requires_python}", "License-Expression: AGPL-3.0-or-later"]
    for name, contents in sorted(licenses.items()):
        headers.append(f"License-File: {name}")
        files[f"{info}/licenses/{name}"] = contents
    files[f"{info}/METADATA"] = ("\n".join(headers) + "\n\n").encode()
    files[f"{info}/local-preview-source.json"] = json_bytes(provenance)
    write_wheel(path, files, info, executables)


def build(repo: Path, out: Path, *, offline: bool, jobs: int | None, deferral72: bool = False,
          semantic_yield: bool = False, release: bool = False) -> Path:
    if release and (deferral72 or semantic_yield):
        raise ValueError("release builds cannot include private preview features")
    if deferral72 and not offline:
        raise ValueError("--deferral72 requires --offline")
    if semantic_yield:
        if deferral72:
            raise ValueError("--semantic-yield and --deferral72 are mutually exclusive")
        if not offline or jobs != 1:
            raise ValueError("--semantic-yield requires --offline --jobs 1")
    tag, requires_python, libc = platform_policy()
    if out.is_relative_to(repo):
        raise ValueError("--out-dir must be outside the source checkout")
    commit = git(repo, "rev-parse", "HEAD^{commit}")
    if git(repo, "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none"):
        raise ValueError("source checkout must be clean (including untracked files)")
    tree = git(repo, "rev-parse", f"{commit}^{{tree}}")
    if release:
        source_version, version = release_versions(repo, commit)
    else:
        source_version = commit
        version = f"0.1.0.dev0+g{commit}" + (
            ".deferral72" if deferral72 else ".semantic.yield" if semantic_yield else ""
        )
    info = f"{DIST}-{version}.dist-info"
    wheel_name = f"{DIST}-{version}-{tag}.whl"
    archive_name = f"rustflow-source-{source_version}.tar.gz"
    out.mkdir(parents=True, exist_ok=True)
    if any(os.path.lexists(out / name) for name in (wheel_name, archive_name)):
        raise ValueError("output already exists; use a fresh --out-dir")

    pin = None
    if deferral72:
        _, minor, interpreter_sha256 = deferral_interpreter()
        pin = (minor, interpreter_sha256)
    with tempfile.TemporaryDirectory(prefix="rustflow-local-build-") as work, \
            tempfile.TemporaryDirectory(prefix=".rustflow-local-", dir=out) as stage:
        work, stage = Path(work), Path(stage)
        source = work / "source"
        source.mkdir()
        archive = stage / archive_name
        git(repo, "archive", "--format=tar.gz", f"--output={archive}", commit)
        with tarfile.open(archive) as tar:
            if any(not (entry.isfile() or entry.isdir()) for entry in tar):
                raise ValueError("source archive must contain only regular files and directories")
            tar.extractall(source, filter="data")
        modules = PYTHON_MODULES + (DEFERRAL_MODULES if deferral72 else ())
        if missing := [name for name in modules if not (source / "python/flow_sdk" / name).is_file()]:
            raise ValueError(f"commit {commit} lacks preview Python modules: {', '.join(missing)}")
        env = cargo_environment(work)
        if semantic_yield:
            env["CARGO_PROFILE_RELEASE_DEBUG"] = "0"
        rustc = subprocess.check_output(["rustc", "-vV"], cwd=source, env=env, text=True).strip()
        if f"host: {TARGET}" not in rustc.splitlines():
            raise ValueError(f"build requires a native {TARGET} Rust toolchain")
        cargo = subprocess.check_output(["cargo", "--version"], cwd=source, env=env, text=True).strip()
        binary, manifests = cargo_build(source, env, offline, jobs)
        executables = (NATIVE,)
        if pin is None:
            payload = preview_payload(source, binary)
        else:
            sidecar, sidecar_manifests = cargo_build(source, env, offline, jobs, deferral_pin=pin)
            manifests |= sidecar_manifests
            payload = deferral_payload(source, binary, sidecar)
            executables += (DEFERRAL_NATIVE,)
        if semantic_yield:
            sidecar, sidecar_manifests = cargo_build(source, env, offline, jobs, semantic_yield=True)
            if binary == sidecar:
                raise ValueError("the semantic yield sidecar must differ from the default binary")
            manifests |= sidecar_manifests
            payload[SEMANTIC_YIELD_NATIVE] = sidecar
            payload[f"flow_sdk/{SEMANTIC_YIELD_MODULE}"] = (
                source / "packaging/local-preview" / SEMANTIC_YIELD_MODULE
            ).read_bytes()
            executables += (SEMANTIC_YIELD_NATIVE,)
        licenses, inventory = native_notices(source, Path(env["CARGO_HOME"]), manifests)
        with archive.open("rb") as stream:
            archive_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
        provenance = {
            "commit": commit, "tree": tree, "cargo_lock_sha256": digest((source / "Cargo.lock").read_bytes()),
            "native_sha256": digest(binary), "target": TARGET, "profile": "release", "rustc": rustc,
            "cargo": cargo, "libc": libc, "cpython": platform.python_version(), "wheel_tag": tag,
            "source_archive": archive_name, "source_archive_sha256": archive_sha256,
            "registry_build_inputs": inventory,
        }
        if pin is not None:
            provenance.update(
                kind=DEFERRAL_KIND, interpreter_sha256=pin[1],
                features={NATIVE: [], DEFERRAL_NATIVE: [DEFERRAL_FEATURE]},
                payload_sha256={name: digest(body) for name, body in payload.items()},
            )
        if semantic_yield:
            provenance.update(
                kind=SEMANTIC_YIELD_KIND,
                features={NATIVE: [], SEMANTIC_YIELD_NATIVE: [SEMANTIC_YIELD_FEATURE]},
                payload_sha256={name: digest(body) for name, body in payload.items()},
            )
        wheel = stage / wheel_name
        package(wheel, info, version, tag, requires_python, payload, licenses, provenance, executables)
        # Both deliverables are complete before exposing either. Never clobber a prior cut.
        os.link(archive, out / archive_name)
        try:
            os.link(wheel, out / wheel_name)
        except OSError:
            (out / archive_name).unlink()
            raise
    return out / wheel_name


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, required=True, help="output directory outside the checkout")
    parser.add_argument("--offline", action="store_true", help="require locally cached locked Cargo inputs")
    parser.add_argument("--jobs", type=int, help="limit Cargo job count")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--release", action="store_true",
                           help="build versioned public alpha artifacts from the clean source cut")
    selection.add_argument("--deferral72", action="store_true",
                           help="select the private format-72 companion candidate (requires --offline)")
    selection.add_argument("--semantic-yield", action="store_true",
                           help="select the private semantic yield companion (requires --offline --jobs 1)")
    args = parser.parse_args()
    if args.jobs is not None and args.jobs < 1:
        parser.error("--jobs must be positive")
    try:
        wheel = build(Path(__file__).resolve().parents[1], args.out_dir.resolve(),
                      offline=args.offline, jobs=args.jobs, deferral72=args.deferral72,
                      semantic_yield=args.semantic_yield, release=args.release)
    except (OSError, ValueError, KeyError, tarfile.TarError, subprocess.CalledProcessError) as error:
        print(f"local preview build failed: {error}", file=sys.stderr)
        return 1
    print(wheel)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
