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
TARGET = "x86_64-unknown-linux-gnu"
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
NOTICE_NAME = re.compile(r"(?:LICEN[CS]E|NOTICE|COPYING|COPYRIGHT)(?:[-_.].*)?", re.I)


def run(*args: str, cwd: Path, env: dict[str, str] | None = None,
        expected: int = 0, trace: bool = True, record: Path | None = None) -> str:
    if trace:
        print(f"+ (cd {shlex.quote(str(cwd))} && {shlex.join(args)})", flush=True)
    result = subprocess.run(
        args, cwd=cwd, env=env, stdin=subprocess.DEVNULL, capture_output=True,
        text=True, encoding="utf-8", errors="replace", timeout=1800, check=False,
    )
    if record is not None:
        record.write_text(result.stdout, encoding="utf-8")
    if trace or result.returncode != expected:
        if record is None or result.returncode != expected:
            print(result.stdout, end="")
        else:
            print(f"stdout: {record}")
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
               "mode": 0o755 if name == "bin/rflow" else 0o644}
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


def crate_files(package: dict, cargo_home: Path, checksum: str, files: dict[str, bytes]) -> dict:
    """Only copy notices from the checksum-verified source archive used by Cargo."""
    key = f"{package['name']}-{package['version']}"
    root = Path(package["manifest_path"]).resolve().parent
    if (package["source"] != REGISTRY or root.name != key
            or root.parent.parent != cargo_home / "registry/src"):
        raise ValueError(f"unexpected registry source for {key}: {root}")
    archive = cargo_home / "registry/cache" / root.parent.name / f"{key}.crate"
    raw = archive.read_bytes()
    if digest(raw) != checksum:
        raise ValueError(f"Cargo.lock checksum mismatch: {archive.name}")
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tar:
        def read(relative: str) -> bytes:
            if not Path(relative).parts or str(Path(relative)) != relative or any(
                part in {"/", ".."} for part in Path(relative).parts
            ):
                raise ValueError(f"invalid crate path: {key}/{relative}")
            member = tar.getmember(f"{key}/{relative}")
            stream = tar.extractfile(member) if member.isfile() else None
            if stream is None or not (body := stream.read()) or (root / relative).read_bytes() != body:
                raise ValueError(f"missing or different cached crate member: {key}/{relative}")
            return body

        # Check that the reported license metadata is from the same locked archive.
        declaration = tomllib.loads(read("Cargo.toml").decode())["package"]
        if declaration.get("license") != package["license"] or not (
            package["license"] or package["license_file"]
        ):
            raise ValueError(f"missing or changing license declaration for {key}")
        names = {path.name for member in tar.getmembers()
                 if (path := Path(member.name)).parent == Path(key) and NOTICE_NAME.fullmatch(path.name)}
        if package["license_file"]:
            names.add(package["license_file"])
        if not names or ("Unicode-3.0" in (package["license"] or "") and "LICENSE-UNICODE" not in names):
            raise ValueError(f"missing required crate notice: {key}")
        notices = []
        for name in sorted(names):
            path = f"licenses/crates/{key}/{name}"
            files[path] = read(name)
            notices.append(path)
        entry = {"source": REGISTRY, "crate_sha256": checksum, "notices": notices}
        if package["name"] == "libsqlite3-sys":
            entry["sqlite"] = sqlite_provenance(read("sqlite3/sqlite3.c"), read("sqlite3/sqlite3.h"), files)
        return entry


def sqlite_provenance(c: bytes, h: bytes, files: dict[str, bytes]) -> dict:
    contract = json.loads(files["contracts/sqlite-build.json"])
    source_hash = hashlib.sha3_256(c).hexdigest()
    source_id = re.search(rb'^#define SQLITE_SOURCE_ID\s+"([^"]+)"', h, re.M)
    version = re.search(rb'^#define SQLITE_VERSION\s+"([^"]+)"', h, re.M)
    notice = re.search(rb"(?m)^\*\* 2001 September 15\n(?:^\*\*[^\n]*\n){7}", c[:8192])
    if (source_hash != contract["sqlite_c_sha3_256"] or source_id is None or version is None
            or source_id[1].decode() != contract["sqlite_source_id"]
            or version[1].decode() != contract["sqlite_version"] or notice is None
            or b"The author disclaims copyright" not in notice[0] or b"never taking more than you give." not in notice[0]):
        raise ValueError("bundled SQLite amalgamation does not match the tracked source contract")
    path = "licenses/sqlite/amalgamation-notice.txt"
    files[path] = notice[0]
    return {"source_id": source_id[1].decode(), "version": version[1].decode(),
            "sqlite3.c_sha3_256": source_hash, "sqlite3.h_sha256": digest(h),
            "notice_excerpt": path, "contract": "contracts/sqlite-build.json"}


def link_inputs(link_map: Path) -> tuple[set[str], set[str], str | None]:
    """Read nonempty, nonzero-VMA input contributions from the pinned LLD map."""
    rlibs, objects, sqlite = set(), set(), None
    row = re.compile(r"^\s+([0-9a-f]+)\s+[0-9a-f]+\s+([0-9a-f]+)\s+\d+\s+(/.+?):\(\.")
    with link_map.open() as stream:
        if stream.readline().split() != "VMA LMA Size Align Out In Symbol".split():
            raise ValueError("expected an LLD link map for the selected native artifact")
        for line in stream:
            match = row.match(line)
            if not match or not int(match[1], 16) or not int(match[2], 16):
                continue
            path = match[3]
            if ".rlib(" in path:
                archive = path.split(".rlib(", 1)[0] + ".rlib"
                rlibs.add(archive)
                if path.endswith("-sqlite3.o)") and line.endswith(":(.text.sqlite3_sourceid)\n"):
                    sqlite = archive
            else:
                objects.add(path)
    if not rlibs:
        raise ValueError("no linked Rust archive contributions found")
    return rlibs, objects, sqlite


def inventory(metadata: dict, build: str, tree: str, source: Path, cargo_home: Path,
              installed: Path, out: Path, files: dict[str, bytes]) -> dict:
    lock = {(p["name"], p["version"], p.get("source")): p
            for p in tomllib.loads(files["Cargo.lock"].decode())["package"]}
    rlibs, objects, sqlite = link_inputs(out / "flow.map")
    by_id = {p["id"]: p for p in metadata["packages"]}
    selected: dict[str, list[dict]] = {}
    for line in build.splitlines():
        message = json.loads(line)
        if message["reason"] == "compiler-artifact":
            selected.setdefault(message["package_id"], []).append(message)
    keys = [(by_id[i]["name"], by_id[i]["version"]) for i in selected]
    tree_keys = set(re.findall(r"(?:^|[|`]-+ )([\w-]+) v([^\s]+)", tree, re.M))
    if len(keys) != len(set(keys)) or set(keys) != tree_keys:
        raise ValueError("selected Cargo compiler artifacts differ from the locked normal/build tree")
    entries = []
    target = out / "target" / TARGET
    sqlite_seen = False
    for package_id, messages in sorted(selected.items(), key=lambda pair: by_id[pair[0]]["name"]):
        package = by_id[package_id]
        name, version, registry = package["name"], package["version"], package["source"]
        entry = {"name": name, "version": version, "declared_license": package["license"]}
        roles = set()
        units = set()
        for message in messages:
            kind = message["target"]["kind"]
            paths = set(message["filenames"])
            linked = rlibs & paths
            rlibs.difference_update(linked)
            if "bin" in kind and message["executable"] == str(target / "debug/rflow"):
                role = "artifact-entrypoint"
            elif linked:
                role = "linked-input-observed"
                sqlite_seen |= name == "libsqlite3-sys" and sqlite in linked and "bundled" in message["features"]
            elif not set(kind) & {"custom-build", "proc-macro"} and any(
                Path(p).is_relative_to(target) for p in paths
            ):
                role = "target-compiled-no-distinct-map-input"
            else:
                role = "build-host-only"
            roles.add(role)
            units.add(("+".join(kind), role, tuple(sorted(message["features"]))))
        entry.update(roles=sorted(roles), units=[{"kind": k, "role": r, "features": f}
                                                for k, r, f in sorted(units)])
        if registry is not None:
            entry.update(crate_files(package, cargo_home, lock[name, version, registry]["checksum"], files))
        elif name == "saphyr-parser" and Path(package["manifest_path"]).parent == source / "third_party/saphyr-parser":
            entry.update(source="third_party/saphyr-parser", notices=sorted(
                p for p in FILES if "SAPHYR" in p or "saphyr-parser" in p
            ))
        elif Path(package["manifest_path"]).is_relative_to(source / "crates") and name.startswith("flow-"):
            entry.update(source="project", notices=["LICENSE", "NOTICE.md"])
        else:
            raise ValueError(f"unreviewed local dependency: {package_id}")
        entries.append(entry)

    sqlite_entries = [p["sqlite"] for p in entries if "sqlite" in p]
    if (len(sqlite_entries) != 1 or not sqlite_seen
            or sqlite_entries[0]["source_id"].encode() + b"\0" not in files["bin/rflow"]):
        raise ValueError("selected artifact lacks evidence of the locked bundled SQLite input")

    sysroot = installed.parent / "lib/rustlib" / TARGET / "lib"
    for path in rlibs:
        if Path(path).parent != sysroot:
            raise ValueError(f"unclassified linker archive: {path}")
    system_inputs = set()
    for path in map(Path, objects):
        if path.parent == target / "debug/deps" and re.fullmatch(r"flow-[\w.\-]+\.rcgu\.o", path.name):
            continue  # direct object files for the selected rflow binary
        if path.is_relative_to(out):
            raise ValueError(f"unclassified linker object: {path}")
        system_inputs.add(path)
    rust_docs = installed.parent / "share/doc/rust"
    rust_paths = [rust_docs / "COPYRIGHT-library.html", *sorted((rust_docs / "licenses").glob("*.txt"))]
    if not rlibs or not (rust_docs / "licenses/Unicode-3.0.txt").is_file():
        raise ValueError("missing Rust sysroot linkage or installed Rust library notices")
    for path in rust_paths:
        files[f"licenses/rust/{path.relative_to(rust_docs)}"] = path.read_bytes()
    return {
        "target": TARGET,
        "cargo_packages": entries,
        "rust_sysroot_archives_observed": [
            {"archive": p.name, "sha256": digest(p.read_bytes())} for p in sorted(map(Path, rlibs))
        ],
        "rust_sysroot_notices": sorted(p for p in files if p.startswith("licenses/rust/")),
        "other_inputs_observed": [
            {"object": p.name, "sha256": digest(p.read_bytes())} for p in sorted(system_inputs)
        ],
        "tools_not_shipped": ["Cargo", "rustc", "rust-lld", "host C compiler and binutils",
                              "Git", "Python", "readelf", "ldconfig", "bubblewrap"],
        "unresolved": [
            "unicode-normalization: upstream terms and provenance for Unicode 17.0.0 "
            "DerivedNormalizationProps.txt, NormalizationTest.txt, UnicodeData.txt and StandardizedVariants.txt "
            "(listed in scripts/unicode.py) have not been independently reviewed",
            "Rust sysroot archives and non-Cargo linker inputs: corresponding sources, downstream patches and full component/license attribution are not reconciled",
            "Host ELF loader and shared libraries are not bundled; their exact distribution provenance and legal obligations have not been reviewed",
            "No complete linked SBOM, corresponding-source offer, ownership/namespace clearance or current advisory review",
        ],
    }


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
        "--chdir", "/unrelated", "--", "/installed/bin/rflow",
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
    rustup_home = Path(os.getenv("RUSTUP_HOME", Path.home() / ".rustup")).resolve()
    remaps = [(out, "/build"), (cargo_home, "/cargo"), (rustup_home, "/rustup")]
    env = {
        "PATH": os.environ["PATH"], "HOME": str(home), "LC_ALL": "C", "TZ": "UTC",
        "TMPDIR": str(tmp),
        "RUSTUP_HOME": str(rustup_home),
        "CARGO_HOME": str(cargo_home), "CARGO_TARGET_DIR": str(out / "target"),
        "CARGO_INCREMENTAL": "0", "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_ENCODED_RUSTFLAGS": "\x1f".join(
            f"--remap-path-prefix={path}={alias}" for path, alias in remaps
        ),
        "CC_SHELL_ESCAPED_FLAGS": "1",
        "CFLAGS": shlex.join(f"-ffile-prefix-map={path}={alias}" for path, alias in remaps),
    }
    # Cargo's offline mode does not control rustup provisioning. Use installed
    # toolchain binaries directly; do not let rustup resolve or download anything.
    installed = Path(env["RUSTUP_HOME"]) / "toolchains" / f"{toolchain}-{TARGET}/bin"
    if not all((installed / tool).is_file() for tool in ("rustc", "cargo")):
        raise ValueError("the pinned x86-64 Linux GNU rustup toolchain must already be installed")
    env["RUSTC"] = str(installed / "rustc")
    cargo = str(installed / "cargo")
    print(f"build environment overrides: {json.dumps(env, sort_keys=True)}", flush=True)
    rustc = run(env["RUSTC"], "-vV", cwd=source, env=env)
    metadata = run(cargo, "metadata", "--locked", "--offline", "--format-version", "1",
                   "--filter-platform", TARGET, cwd=source, env=env, record=out / "metadata.json")
    build = run(cargo, "rustc", "--locked", "--offline", "--target", TARGET, "-p", "flow-cli", "--bin", "rflow",
                "--message-format=json", "--", f"-Clink-arg=-Wl,-Map,{out / 'flow.map'}",
                cwd=source, env=env, record=out / "build.jsonl")
    tree = run(cargo, "tree", "--locked", "--offline", "--target", TARGET, "-p", "flow-cli", "--edges", "normal,build",
               "--charset", "ascii", "--format", "{p} {l}", cwd=source, env=env)
    files["cargo-tree.txt"] = tree.replace(str(source), "/source").encode()
    binary = out / "target" / TARGET / "debug/rflow"
    files["bin/rflow"] = binary.read_bytes()
    dependencies = inventory(json.loads(metadata), build, tree, source, cargo_home, installed, out, files)
    mounts = runtime_mounts(binary, out, env)
    dependencies["external_elf_files"] = [
        {"name": Path(destination).name, "sha256": digest(Path(path).read_bytes())}
        for path, destination in zip(mounts[1::3], mounts[2::3], strict=True)
    ]
    files["DEPENDENCIES.json"] = (json.dumps(dependencies, sort_keys=True, indent=2) + "\n").encode()
    archive = out / "rustflow-native-local-only.tar"
    files["PACKAGE.json"] = (json.dumps({
        "scope": "local native smoke only; not cleared for distribution",
        "commit": commit, "rustc": rustc, "members": manifest(files),
    }, sort_keys=True, indent=2) + "\n").encode()
    pack(archive, files)
    destination = out / "relocated-install"
    unpack(archive, destination, files)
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
