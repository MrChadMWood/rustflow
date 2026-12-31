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
import zlib
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path, PurePath

DIST = "rflow"
# Supported CPython minors. The wheel has no Python extension, so one
# ``py3-none-<platform>`` wheel per architecture serves every one of them.
PYTHON_MINORS = (11, 12, 13, 14)
REQUIRES_PYTHON = ">=3.11,<3.15"
PYTHON_TAG = "py3"
SUPPORTED_PYTHON = "standard (GIL-enabled) CPython 3.11, 3.12, 3.13 or 3.14"


@dataclass(frozen=True)
class Platform:
    """One Linux glibc wheel platform: the Rust target and its ELF identity."""

    arch: str  # uname machine and wheel platform suffix
    target: str  # Rust target triple
    elf_machine: int
    interpreter: str  # PT_INTERP of the platform's glibc dynamic loader


# Both platforms link against the same glibc floor through cargo-zigbuild, so
# the wheel platform tag does not depend on the build host's glibc. glibc 2.28
# admits Amazon Linux 2023 (2.34), RHEL/Rocky/Alma 8+ (2.28), Debian 10+ and
# Ubuntu 20.04+; the static check below refuses any stronger requirement.
GLIBC_FLOOR = (2, 28)
PLATFORMS = {
    "x86_64": Platform("x86_64", "x86_64-unknown-linux-gnu", 62, "/lib64/ld-linux-x86-64.so.2"),
    "aarch64": Platform("aarch64", "aarch64-unknown-linux-gnu", 183, "/lib/ld-linux-aarch64.so.1"),
}
HOST_ARCH = "x86_64"  # The gate's build host: it builds both wheels and runs this one.
TARGET = PLATFORMS[HOST_ARCH].target
# The wheel platforms each Linux build host builds. An x86_64 host builds its
# own wheel and cross-links the aarch64 one; an aarch64 host builds its own
# natively. Every build links against the same glibc floor with cargo-zigbuild.
BUILD_HOSTS = {"x86_64": ("x86_64", "aarch64"), "aarch64": ("aarch64",)}
_MACHINE_ALIASES = {"amd64": "x86_64", "arm64": "aarch64"}
GLIBC_LIBRARIES = frozenset({"libc.so.6", "libm.so.6", "libpthread.so.0", "libdl.so.2"})
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
PYTHON_MODULES = (
    "local.py", "local_config.py", "_local_cli.py", "_project.py", "_local_worker.py",
    "_local_repair.py", "_local_object.py", "_local_keyed.py", "_local_deferral_worker.py",
    "_local_deployment.py", "_local_engine_rerun.py", "_task_changes.py",
    "_engine_worker.py", "_values.py",
    "observations.py",
    "schedule_timer.py", "capture.py", "_protected_recovery.py", "_inbox_resolution.py",
    "_dependency.py", "_structure.py", "_partitions.py", "_order.py", "_ui.py", "py.typed",
)
NATIVE = "rflow/_bin/flow-local"
# The opt-in web UI: the pure-Python ``rflow-ui`` companion, selected by the
# ``ui`` and ``all`` extras of ``rflow`` and pinned to its exact version both
# ways. The engine embeds no web files; it verifies these against the manifest.
UI_DIST = "rflow-ui"
UI_PACKAGE = "rflow_ui"
UI_TAG = "py3-none-any"
UI_FORMAT = "rflow-ui/1"
UI_MANIFEST = f"{UI_PACKAGE}/manifest.json"
EXTRAS = ("ui", "all")  # ``all``: every first-party extra; today only the UI.
UI_FILES = {
    "catalog/index.html": "web/catalog/index.html",
    "catalog/catalog.js": "web/catalog/catalog.js",
    "catalog/source.js": "web/catalog/source.js",
    "catalog/catalog.css": "web/catalog/catalog.css",
    "app/index.html": "web/app/dist/index.html",
    "app/app.js": "web/app/dist/app.js",
    "app/app.css": "web/app/dist/app.css",
    "app/app-layout.js": "web/app/dist/app-layout.js",
}
# Third-party notices of the bundled browser code (the reader has none).
UI_NOTICES = {"THIRD_PARTY_NOTICES.md": "web/app/THIRD_PARTY_NOTICES.md"}
UI_INIT = b'"""The RustFlow web UI files; the rflow console serves them on catalog export."""\n'
SEMANTIC_YIELD_NATIVE = "rflow/_bin/flow-local-semantic-yield"
# The packaged engine is fully stripped. Its symbol table and DWARF go to this
# separate debug file, written next to each wheel and bound to the shipped
# bytes by a GNU build ID and a .gnu_debuglink (file name and CRC-32).
NATIVE_DEBUG = "flow-local.debug"
SEMANTIC_YIELD_DEBUG = "flow-local-semantic-yield.debug"
# The wheel's Cargo profile (workspace Cargo.toml); ``--release`` is unchanged.
PROFILE = "dist"
SEMANTIC_YIELD_FEATURE = "sqlite-semantic-yield-candidate"
SEMANTIC_YIELD_MODULE = "_local_semantic_yield.py"
SEMANTIC_YIELD_KIND = "private-semantic-yield-wheel"
PREVIEW_INIT = "packaging/local-preview/__init__.py"
SQLITE_CONTRACT = "contracts/sqlite-build.json"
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


def platform_tag(arch: str) -> str:
    """The wheel platform tag; independent of the CPython part of the tag."""
    return f"manylinux_{GLIBC_FLOOR[0]}_{GLIBC_FLOOR[1]}_{PLATFORMS[arch].arch}"


def wheel_tag(arch: str) -> str:
    """Compose ``py3-none-{platform}``; the native engine has no Python ABI."""
    return f"{PYTHON_TAG}-none-{platform_tag(arch)}"


def zig_target(arch: str) -> str:
    """The cargo-zigbuild target: the Rust triple pinned to the glibc floor."""
    return f"{PLATFORMS[arch].target}.{'.'.join(map(str, GLIBC_FLOOR))}"


def build_host(machine: str | None = None) -> str:
    """The build host's wheel platform (``x86_64`` or ``aarch64``), or a refusal."""
    machine = platform.machine() if machine is None else machine
    host = _MACHINE_ALIASES.get(machine.lower(), machine)
    if sys.platform != "linux" or host not in BUILD_HOSTS or struct.calcsize("P") != 8:
        raise ValueError(f"preview builds require a 64-bit Linux build host on one of "
                         f"{', '.join(BUILD_HOSTS)} (this host: {sys.platform} {machine})")
    return host


def default_arch() -> str:
    """The wheel a build makes unless ``--arch`` says otherwise: the host's own."""
    try:
        return build_host()
    except ValueError:
        return HOST_ARCH  # refused with the full reason by ``platform_policy``


def platform_policy(arch: str = HOST_ARCH) -> tuple[str, str, str]:
    host = build_host()
    if arch not in BUILD_HOSTS[host]:
        raise ValueError(f"an {host} build host cannot build the {arch} wheel; "
                         f"build it on an x86_64 Linux host (or in the packaging/container image there)")
    libc = os.confstr("CS_GNU_LIBC_VERSION")
    if not libc or not libc.startswith("glibc "):
        raise ValueError("preview builds require glibc Linux")
    minor = sys.version_info.minor
    if (platform.python_implementation() != "CPython" or sys.version_info.major != 3
            or minor not in PYTHON_MINORS or sysconfig.get_config_var("Py_GIL_DISABLED")):
        raise ValueError(f"preview builds require {SUPPORTED_PYTHON}")
    # No Python extension/ABI dependency; Requires-Python bounds the interpreters.
    return wheel_tag(arch), REQUIRES_PYTHON, libc


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def json_bytes(value: object) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def checked_binary(path: Path, arch: str = HOST_ARCH) -> bytes:
    binary = path.read_bytes()
    machine = PLATFORMS[arch].elf_machine
    if (not os.access(path, os.X_OK) or len(binary) < 64 or binary[:7] != b"\x7fELF\x02\x01\x01"
            or struct.unpack_from("<HH", binary, 16) not in ((2, machine), (3, machine))):
        raise ValueError(f"Cargo did not produce an executable Linux {arch} ELF")
    return binary


def _glibc_version(name: str) -> tuple[int, ...] | None:
    match = re.fullmatch(r"GLIBC_([0-9]+(?:\.[0-9]+)+)", name)
    return tuple(map(int, match[1].split("."))) if match else None


def native_identity(binary: bytes, arch: str) -> dict:
    """Statically check a packaged engine against its wheel platform tag.

    Reads the ELF64 little-endian section headers: the machine, the dynamic
    loader, every DT_NEEDED library and every version the binary needs from
    them. The dynamic loader refuses to start a binary when any needed version
    is missing, even one only weak symbols use, so each one counts toward the
    glibc floor; only a version entry the linker marked weak does not. Every
    strong undefined symbol must be versioned by glibc. Refuses anything the
    ``manylinux_2_28`` tag would misdescribe.
    """
    target = PLATFORMS[arch]

    def fail(reason: str):
        raise ValueError(f"native engine is not a {platform_tag(arch)} binary: {reason}")

    if len(binary) < 64 or binary[:7] != b"\x7fELF\x02\x01\x01":
        fail("not an ELF64 little-endian file")
    e_type, e_machine = struct.unpack_from("<HH", binary, 16)
    if e_type not in (2, 3) or e_machine != target.elf_machine:
        fail(f"ELF machine {e_machine}, expected {target.elf_machine}")
    e_phoff, e_shoff = struct.unpack_from("<QQ", binary, 32)
    e_phentsize, e_phnum, e_shentsize, e_shnum, e_shstrndx = struct.unpack_from("<HHHHH", binary, 54)
    try:
        interpreters = []
        for index in range(e_phnum):
            p_type, _, p_offset, _, _, p_filesz = struct.unpack_from("<IIQQQQ", binary, e_phoff + index * e_phentsize)
            if p_type == 3:  # PT_INTERP
                interpreters.append(binary[p_offset:p_offset + p_filesz].rstrip(b"\0").decode())
        sections = [struct.unpack_from("<IIQQQQIIQQ", binary, e_shoff + index * e_shentsize)
                    for index in range(e_shnum)]
    except (struct.error, UnicodeDecodeError):
        fail("truncated program or section headers")
    if interpreters != [target.interpreter]:
        fail(f"dynamic loader {interpreters}, expected {target.interpreter}")
    if not 0 < e_shstrndx < len(sections):
        fail("no section names")

    def body(section):
        _, _, _, _, offset, size, *_ = section
        if offset + size > len(binary):
            fail("section exceeds the file")
        return binary[offset:offset + size]

    def string(table: bytes, offset: int) -> str:
        end = table.find(b"\0", offset)
        if end < 0:
            fail("unterminated string")
        return table[offset:end].decode()

    by_type: dict[int, list] = {}
    for section in sections:
        by_type.setdefault(section[1], []).append(section)
    single = {}
    for kind, label in ((6, "dynamic"), (11, "dynsym"), (0x6FFFFFFF, "versym"), (0x6FFFFFFE, "verneed")):
        if len(by_type.get(kind, ())) != 1:
            fail(f"expected one {label} section")
        single[label] = by_type[kind][0]
    dynstr = body(sections[single["dynamic"][6]])
    needed = []
    dynamic = body(single["dynamic"])
    for offset in range(0, len(dynamic) - 15, 16):
        tag, value = struct.unpack_from("<qQ", dynamic, offset)
        if tag == 0:
            break
        if tag == 1:  # DT_NEEDED
            needed.append(string(dynstr, value))
    allowed = GLIBC_LIBRARIES | {PurePath(target.interpreter).name}
    if extra := sorted(set(needed) - allowed):
        fail(f"links non-glibc libraries {extra}")
    verneed = body(single["verneed"])
    verstr = body(sections[single["verneed"][6]])
    versions = {}
    floor = None
    offset = 0
    for _ in range(single["verneed"][7]):
        _, count, file_name, aux, following = struct.unpack_from("<HHIII", verneed, offset)
        library = string(verstr, file_name)
        entry = offset + aux
        for _ in range(count):
            _, flags, other, name, next_aux = struct.unpack_from("<IHHII", verneed, entry)
            versions[other] = (library, string(verstr, name))
            number = _glibc_version(versions[other][1])
            if library not in allowed or (number is None and not versions[other][1].startswith("GLIBC_")):
                fail(f"needs version {versions[other][1]} of {library}")
            if number is not None and not flags & 0x2:  # VER_FLG_WEAK
                floor = max(floor or number, number)
            entry += next_aux
        if not following:
            break
        offset += following
    dynsym = body(single["dynsym"])
    symstr = body(sections[single["dynsym"][6]])
    versym = body(single["versym"])
    for index in range(1, len(dynsym) // 24):
        st_name, st_info, _, st_shndx = struct.unpack_from("<IBBH", dynsym, index * 24)
        if st_shndx != 0 or st_info >> 4 == 2:  # defined, or STB_WEAK
            continue
        (version,) = struct.unpack_from("<H", versym, index * 2)
        library, name = versions.get(version & 0x7FFF, (None, None))
        number = _glibc_version(name or "")
        if library not in allowed or number is None:
            fail(f"strong symbol {string(symstr, st_name)} is not versioned by glibc")
    if floor is None or floor > GLIBC_FLOOR:
        fail(f"requires glibc {floor}, above the {GLIBC_FLOOR} floor")
    return {"arch": target.arch, "elf_machine": target.elf_machine, "interpreter": target.interpreter,
            "needed": sorted(needed), "glibc_max": ".".join(map(str, floor)),
            "platform_tag": platform_tag(arch)}


# ELF relocation types that store a load-relative pointer (x86_64, aarch64).
_RELATIVE_RELOCATION = {62: 8, 183: 1027}
_SQLITE_OPTION = re.compile(rb"[A-Z0-9_]+(?:=[\x20-\x7e]*)?")


def native_sqlite_build(binary: bytes, contract: dict) -> dict:
    """Statically read the packaged engine's SQLite compile-option table.

    The engine refuses at runtime (``UNVERIFIED_SQLITE_BUILD``) unless its
    linked SQLite reports the pinned version, source and exact functional
    compile options. This applies the same rule to the packaged bytes of
    either architecture without running them, so a toolchain that changes the
    build identity is refused when the wheel is built rather than first seen by
    an installed journey. SQLite's option table is a sorted array of string
    pointers, each a load-relative relocation; it is found through its one
    ``COMPILER=`` entry and read in both directions while entries stay
    option-shaped and strictly sorted. Over- or under-reading can only produce
    a list that differs from the contract, so the check fails closed. The
    SQLite source itself is bound by the locked crate checksum; the engine
    still verifies its version and source id at runtime. Returns the options
    as the engine reports them, the compiler as provenance.
    """
    def fail(reason: str):
        raise ValueError(f"native engine SQLite build is not the pinned build: {reason}")

    try:
        machine = struct.unpack_from("<H", binary, 18)[0]
        e_shoff = struct.unpack_from("<Q", binary, 40)[0]
        e_shentsize, e_shnum = struct.unpack_from("<HH", binary, 58)
        sections = [struct.unpack_from("<IIQQQQIIQQ", binary, e_shoff + index * e_shentsize)
                    for index in range(e_shnum)]
    except struct.error:
        fail("truncated ELF headers")
    if machine not in _RELATIVE_RELOCATION:
        fail(f"unsupported ELF machine {machine}")
    if any(section[1] == 19 for section in sections):  # SHT_RELR is not read here
        fail("packed relative relocations are not supported")
    slots = {}
    for section in sections:
        if section[1] != 4:  # SHT_RELA
            continue
        _, _, _, _, offset, size, *_ = section
        for entry in range(offset, min(offset + size, len(binary)) - 23, 24):
            r_offset, r_info, addend = struct.unpack_from("<QQq", binary, entry)
            if r_info & 0xFFFFFFFF == _RELATIVE_RELOCATION[machine]:
                slots[r_offset] = addend
    loaded = [(section[3], section[4], section[5]) for section in sections
              if section[1] == 1 and section[3]]  # SHT_PROGBITS with an address

    def string(address: int) -> bytes | None:
        for start, offset, size in loaded:
            if start <= address < start + size:
                begin = offset + address - start
                end = binary.find(b"\0", begin, offset + size)
                return binary[begin:end] if end >= 0 else None
        return None

    def option(slot: int) -> bytes | None:
        value = string(slots[slot]) if slot in slots else None
        return value if value is not None and _SQLITE_OPTION.fullmatch(value) else None

    anchors = [slot for slot in slots if (option(slot) or b"").startswith(b"COMPILER=")]
    if len(anchors) != 1:
        fail(f"expected one compile-option table, found {len(anchors)}")
    low = high = anchors[0]
    while (below := option(low - 8)) is not None and below < option(low):
        low -= 8
    while (above := option(high + 8)) is not None and above > option(high):
        high += 8
    observed = [option(slot).decode() for slot in range(low, high + 8, 8)]
    provenance_names = contract["sqlite_provenance_options"]
    provenance = [item for item in observed if item.split("=", 1)[0] in provenance_names]
    functional = [item for item in observed if item not in provenance]
    for name in provenance_names:
        values = [item for item in provenance if item.split("=", 1)[0] == name]
        if len(values) != 1 or len(values[0]) <= len(name) + 1:
            fail(f"expected one {name} record, found {values}")
    if functional != contract["sqlite_compile_options"]:
        pinned = contract["sqlite_compile_options"]
        fail(f"options added {sorted(set(functional) - set(pinned))}, missing "
             f"{sorted(set(pinned) - set(functional))} or reordered")
    return {"sqlite_compile_options": functional, "sqlite_provenance_options": provenance}


def native_sqlite(binary: bytes, source: Path) -> dict | None:
    """Check a packaged engine against the source cut's SQLite build contract.

    The engine compiles the contract in (``include_str!``), so a cut without
    one cannot link the store; only such a cut (a packaging fixture) skips.
    """
    contract = source / SQLITE_CONTRACT
    if not contract.exists():
        return None
    return native_sqlite_build(binary, json.loads(contract.read_bytes()))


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
               CARGO_BUILD_BUILD_DIR=str(private / "build"), CARGO_INCREMENTAL="0",
               CARGO_ZIGBUILD_CACHE_DIR=str(private / "zigbuild"),
               # Build paths are private temporary directories; map them to
               # fixed names so the same cut gives the same engine bytes. The
               # content-derived build ID ties the stripped engine to its debug
               # file (GDB checks it on lookup) and is itself reproducible.
               CARGO_ENCODED_RUSTFLAGS="\x1f".join((
                   f"--remap-path-prefix={private / 'source'}=/rustflow",
                   f"--remap-path-prefix={home}=/cargo",
                   "-Clink-arg=-Wl,--build-id=sha1",
               )))
    return env


def which(name: str, env: dict[str, str]) -> str | None:
    return shutil.which(name, path=env.get("PATH"))


def zig_path(env: dict[str, str]) -> str | None:
    """``zig``, or the ``python-zig`` launcher the ziglang wheel installs."""
    return which("zig", env) or which("python-zig", env)


def toolchain(source: Path, env: dict[str, str], arch: str, host: str = HOST_ARCH) -> dict[str, str]:
    """Find the pinned cross-linking toolchain and select zig for cargo-zigbuild.

    Both platforms link with cargo-zigbuild against the glibc floor, so a
    build needs the Rust target's standard library, cargo-zigbuild, zig and the
    Rust toolchain's llvm-objcopy. Returns their versions for provenance.
    """
    target = PLATFORMS[arch].target
    hint = ("install the cross toolchain: rustup target add " + target +
            "; rustup component add llvm-tools; uv tool install cargo-zigbuild==0.25.1"
            " --with ziglang==0.17.1 --with-executables-from ziglang")
    zig = zig_path(env)
    zigbuild = which("cargo-zigbuild", env)
    if zig is None or zigbuild is None:
        raise ValueError(f"cargo-zigbuild and zig are not on PATH; {hint}")
    env["CARGO_ZIGBUILD_ZIG_PATH"] = zig
    sysroot = Path(subprocess.check_output(["rustc", "--print", "sysroot"], cwd=source, env=env, text=True).strip())
    # Panic locations in generic standard library code name the local
    # rust-src checkout when it is installed; give it a fixed name as well.
    env["CARGO_ENCODED_RUSTFLAGS"] += f"\x1f--remap-path-prefix={sysroot}=/rust"
    objcopy = sysroot / "lib/rustlib" / PLATFORMS[host].target / "bin/llvm-objcopy"
    if not (sysroot / "lib/rustlib" / target / "lib").is_dir() or not os.access(objcopy, os.X_OK):
        raise ValueError(f"the pinned Rust toolchain lacks {target} or llvm-tools; {hint}")
    version = lambda *args: subprocess.check_output(args, cwd=source, env=env, text=True).strip()  # noqa: E731
    return {"zig": version(zig, "version"), "cargo_zigbuild": version(zigbuild, "--version"),
            "objcopy": str(objcopy)}


@dataclass(frozen=True)
class NativeBuild:
    """One linked engine: the bytes to ship and the symbols split from them."""

    binary: bytes  # fully stripped, with a .gnu_debuglink to ``debug``
    debug: bytes  # ``objcopy --only-keep-debug`` of the DWARF-free engine: its symbol table
    manifests: set[Path]


def cargo_build(source: Path, env: dict[str, str], offline: bool, jobs: int | None, *,
                arch: str = HOST_ARCH, objcopy: str = "llvm-objcopy",
                semantic_yield: bool = False) -> NativeBuild:
    target = PLATFORMS[arch].target
    args = ["cargo", "zigbuild", "--locked", "-p", "flow-cli", "--bin", "flow-local",
            "--target", zig_target(arch), "--message-format=json-render-diagnostics", "--profile", PROFILE]
    if semantic_yield:
        if not offline or jobs != 1:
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
    expected = Path(env["CARGO_TARGET_DIR"]) / target / PROFILE / "flow-local"
    if bins != [expected]:
        raise ValueError("Cargo output is not the dedicated flow-local binary")
    checked_binary(expected, arch)
    debug = expected.with_name(SEMANTIC_YIELD_DEBUG if semantic_yield else NATIVE_DEBUG)
    symbols = expected.with_name("flow-local.symbols")
    stripped = expected.with_name("flow-local.packaged")
    for path in (debug, symbols, stripped):
        path.unlink(missing_ok=True)
    # Split rather than drop the symbols. The link keeps them (the profile's
    # strip = "none"), because zig's linker treats strip-debug as strip-all.
    # DWARF is dropped first: zig's cached C runtime objects and the C and
    # assembly dependencies record absolute build-host directories there, so
    # it is neither reproducible nor private. The debug file keeps the symbol
    # table, which is what the GDB oracles and offline symbolization need.
    subprocess.run([objcopy, "--strip-debug", str(expected), str(symbols)], cwd=source, env=env, check=True)
    stamp_build_id(symbols)
    subprocess.run([objcopy, "--only-keep-debug", str(symbols), str(debug)], cwd=source, env=env, check=True)
    subprocess.run([objcopy, "--strip-all", f"--add-gnu-debuglink={debug}", str(symbols), str(stripped)],
                   cwd=source, env=env, check=True)
    return NativeBuild(checked_binary(stripped, arch), debug.read_bytes(),
                       {Path(msg["manifest_path"]) for msg in artifacts})


def elf_sections(binary: bytes, offsets: bool = False) -> dict[str, tuple[int, bytes]]:
    """An ELF64 LE file's named sections: name -> (sh_type, file bytes).

    ``SHT_NOBITS`` sections, which a debug file uses for every section it
    does not keep, have no file bytes. With ``offsets`` the value is
    (sh_type, file bytes, file offset).
    """
    try:
        e_shoff = struct.unpack_from("<Q", binary, 40)[0]
        e_shentsize, e_shnum, e_shstrndx = struct.unpack_from("<HHH", binary, 58)
        headers = [struct.unpack_from("<IIQQQQIIQQ", binary, e_shoff + index * e_shentsize)
                   for index in range(e_shnum)]
        names = headers[e_shstrndx]
        table = binary[names[4]:names[4] + names[5]]
        sections = {}
        for name, kind, _, _, offset, size, *_ in headers[1:]:
            label = table[name:table.index(b"\0", name)].decode()
            body = b"" if kind == 8 else binary[offset:offset + size]
            if label in sections or len(body) != (0 if kind == 8 else size):
                raise ValueError(f"duplicate or truncated section {label!r}")
            sections[label] = (kind, body, offset) if offsets else (kind, body)
    except (struct.error, IndexError, UnicodeDecodeError) as error:
        raise ValueError(f"unreadable ELF section headers: {error}") from None
    return sections


def elf_build_id(sections: dict[str, tuple[int, bytes]]) -> str | None:
    """The GNU build ID note (``NT_GNU_BUILD_ID``), as lowercase hex."""
    kind, note = sections.get(".note.gnu.build-id", (0, b""))
    if kind != 7 or len(note) < 16:  # SHT_NOTE
        return None
    namesz, descsz, note_type = struct.unpack_from("<III", note)
    start = 12 + (namesz + 3 & ~3)
    if note_type != 3 or note[12:12 + namesz] != b"GNU\0" or descsz < 16 or start + descsz > len(note):
        return None
    return note[start:start + descsz].hex()


def stamp_build_id(path: Path) -> str:
    """Replace the linker's GNU build ID with one derived from the DWARF-free engine.

    The linker hashes the whole output, DWARF included, and the DWARF of zig's
    cached C runtime objects and of the C and assembly dependencies records
    build-host directories. Two clean builds then differ only in the build ID
    (and the debug link's CRC-32 that covers it). After ``--strip-debug`` the
    ID is recomputed as the SHA-1 of the file with the ID zeroed, so it
    depends only on the bytes that are shipped or kept in the debug file.
    """
    binary = bytearray(path.read_bytes())
    kind, note, offset = elf_sections(bytes(binary), offsets=True).get(".note.gnu.build-id", (0, b"", 0))
    if elf_build_id({".note.gnu.build-id": (kind, note)}) is None or len(note) < 12 + 4 + 20:
        raise ValueError("the linked engine has no GNU build ID")
    namesz, descsz, _ = struct.unpack_from("<III", note)
    start = offset + 12 + (namesz + 3 & ~3)
    if descsz != 20:
        raise ValueError(f"unexpected GNU build ID size {descsz}")
    binary[start:start + 20] = bytes(20)
    build_id = hashlib.sha1(binary).digest()
    binary[start:start + 20] = build_id
    path.write_bytes(binary)
    return build_id.hex()


def native_debug(binary: bytes, debug: bytes, name: str = NATIVE_DEBUG) -> dict:
    """Check that ``binary`` is fully stripped and ``debug`` holds its symbols.

    The packaged engine must carry no symbol table or DWARF, a GNU build ID,
    and a ``.gnu_debuglink`` naming ``name`` with the debug file's CRC-32. The
    debug file must be an ELF for the same machine with the same build ID and
    a symbol table, and no DWARF (which would record build-host paths). GDB
    checks the same build ID (or CRC) when it loads the debug file for the
    shipped bytes, so a debugger attached to the installed
    engine sees exactly these symbols. Returns the binding for provenance.
    """
    def fail(reason: str):
        raise ValueError(f"native engine and debug file do not match: {reason}")

    if debug[:7] != b"\x7fELF\x02\x01\x01" or debug[18:20] != binary[18:20]:
        fail("the debug file is not an ELF64 for the engine's machine")
    try:
        shipped, symbols = elf_sections(binary), elf_sections(debug)
    except ValueError as error:
        fail(str(error))
    if kept := sorted(label for label, (kind, _) in shipped.items()
                      if kind == 2 or label.startswith((".debug", ".zdebug"))):
        fail(f"the packaged engine is not fully stripped: {kept}")
    build_id = elf_build_id(shipped)
    if build_id is None or elf_build_id(symbols) != build_id:
        fail(f"build IDs differ or are absent ({build_id}, {elf_build_id(symbols)})")
    kind, link = shipped.get(".gnu_debuglink", (0, b""))
    end = link.find(b"\0")
    crc = zlib.crc32(debug)
    if (kind != 1 or end < 0 or len(link) != (end + 4 & ~3) + 4 or link[:end] != name.encode()
            or struct.unpack_from("<I", link, len(link) - 4)[0] != crc):
        fail(f"the engine's .gnu_debuglink does not name {name} with its CRC-32")
    if dwarf := sorted(label for label, (kind, data) in symbols.items()
                       if label.startswith((".debug", ".zdebug")) and data):
        fail(f"the debug file keeps DWARF with build-host paths: {dwarf}")
    kind, table = symbols.get(".symtab", (0, b""))
    if kind != 2 or len(table) < 2 * 24:  # SHT_SYMTAB with entries
        fail("the debug file has no symbol table")
    return {"file": name, "sha256": digest(debug), "bytes": len(debug), "build_id": build_id,
            "debuglink_crc32": f"{crc:08x}"}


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
    files = {f"rflow/{name}": (source / "python/rflow" / name).read_bytes()
             for name in PYTHON_MODULES}
    files["rflow/__init__.py"] = (source / PREVIEW_INIT).read_bytes()
    files[NATIVE] = binary
    return files


def ui_wheel_name(version: str) -> str:
    return f"{UI_PACKAGE}-{version}-{UI_TAG}.whl"


def ui_payload(source: Path, version: str) -> tuple[dict[str, bytes], dict[str, bytes]]:
    """The ``rflow_ui`` package files and the distribution's license files.

    ``manifest.json`` records the version and the SHA-256 and size of every
    served file and notice; the engine refuses files that differ from it.
    """
    files = {name: (source / path).read_bytes() for name, path in UI_FILES.items()}
    notices = {name: (source / path).read_bytes() for name, path in UI_NOTICES.items()}
    if not all(files.values()) or not all(notices.values()):
        raise ValueError("the web UI files and notices must not be empty")
    pins = lambda members: {name: {"sha256": digest(body), "bytes": len(body)}  # noqa: E731
                            for name, body in sorted(members.items())}
    manifest = {"format": UI_FORMAT, "version": version, "files": pins(files), "notices": pins(notices)}
    payload = {f"{UI_PACKAGE}/{name}": body for name, body in {**files, **notices}.items()}
    payload[f"{UI_PACKAGE}/__init__.py"] = UI_INIT
    payload[UI_MANIFEST] = json_bytes(manifest)
    licenses = {path: (source / path).read_bytes() for path in ("LICENSE", "NOTICE.md")}
    licenses.update(notices)
    return payload, licenses


def package_ui(path: Path, version: str, requires_python: str, payload: dict[str, bytes],
               licenses: dict[str, bytes]) -> None:
    info = f"{UI_PACKAGE}-{version}.dist-info"
    files = dict(payload)
    files[f"{info}/WHEEL"] = ("Wheel-Version: 1.0\nGenerator: rflow-build\n"
                              f"Root-Is-Purelib: true\nTag: {UI_TAG}\n").encode()
    headers = ["Metadata-Version: 2.4", f"Name: {UI_DIST}", f"Version: {version}",
               "Summary: RustFlow web UI files for catalog exports (not for publication)",
               f"Requires-Python: {requires_python}", "License-Expression: AGPL-3.0-or-later",
               f"Requires-Dist: {DIST}=={version}"]
    for name, contents in sorted(licenses.items()):
        headers.append(f"License-File: {name}")
        files[f"{info}/licenses/{name}"] = contents
    files[f"{info}/METADATA"] = ("\n".join(headers) + "\n\n").encode()
    write_wheel(path, files, info, ())


def wheel_metadata(wheel: Path) -> dict[str, list[str]]:
    """The headers of a wheel's one ``METADATA`` file, each name to its values."""
    with zipfile.ZipFile(wheel) as package:
        names = [name for name in package.namelist()
                 if name.count("/") == 1 and name.endswith(".dist-info/METADATA")]
        if len(names) != 1:
            raise ValueError(f"{wheel.name}: expected one METADATA file")
        text = package.read(names[0]).decode()
    headers: dict[str, list[str]] = {}
    for line in text.split("\n\n", 1)[0].splitlines():
        name, _, value = line.partition(": ")
        headers.setdefault(name, []).append(value)
    return headers


def check_pair(core: Path, ui: Path) -> str:
    """Refuse a core and UI wheel pair that are not one exact version; return it.

    Both must carry the same version and Python range, the core must offer
    exactly the ``ui`` and ``all`` extras, each pinning ``rflow-ui`` to that
    version, and the UI must pin ``rflow`` to it.
    """
    core_meta, ui_meta = wheel_metadata(core), wheel_metadata(ui)
    versions = core_meta.get("Version", [])
    version = versions[0] if len(versions) == 1 else None
    if (core_meta.get("Name") != [DIST] or ui_meta.get("Name") != [UI_DIST] or version is None
            or ui_meta.get("Version") != [version]):
        raise ValueError(f"rflow and rflow-ui versions differ: {core.name}, {ui.name}")
    if core_meta.get("Requires-Python") != ui_meta.get("Requires-Python"):
        raise ValueError("rflow and rflow-ui declare different Requires-Python ranges")
    pins = [f'{UI_DIST}=={version}; extra == "{extra}"' for extra in EXTRAS]
    if (core_meta.get("Provides-Extra") != list(EXTRAS) or core_meta.get("Requires-Dist") != pins
            or ui_meta.get("Requires-Dist") != [f"{DIST}=={version}"]):
        raise ValueError("rflow extras or rflow-ui pins are not the exact version")
    if core.name.split("-")[1] != version or ui.name != ui_wheel_name(version):
        raise ValueError("wheel file names do not carry the metadata version")
    return version


def package(path: Path, info: str, version: str, tag: str, requires_python: str,
            payload: dict[str, bytes], licenses: dict[str, bytes], provenance: dict,
            executables: tuple[str, ...]) -> None:
    files = dict(payload)
    files[f"{info}/WHEEL"] = ("Wheel-Version: 1.0\nGenerator: rflow-build\n"
                              f"Root-Is-Purelib: false\nTag: {tag}\n").encode()
    files[f"{info}/entry_points.txt"] = b"[console_scripts]\nrflow = rflow._local_cli:main\n"
    headers = ["Metadata-Version: 2.4", "Name: rflow", f"Version: {version}",
               "Summary: RustFlow local ordinary-task preview (not for publication)",
               f"Requires-Python: {requires_python}", "License-Expression: AGPL-3.0-or-later"]
    headers += [f"Provides-Extra: {extra}" for extra in EXTRAS]
    headers += [f'Requires-Dist: {UI_DIST}=={version}; extra == "{extra}"' for extra in EXTRAS]
    for name, contents in sorted(licenses.items()):
        headers.append(f"License-File: {name}")
        files[f"{info}/licenses/{name}"] = contents
    files[f"{info}/METADATA"] = ("\n".join(headers) + "\n\n").encode()
    files[f"{info}/local-preview-source.json"] = json_bytes(provenance)
    write_wheel(path, files, info, executables)


def build(repo: Path, out: Path, *, offline: bool, jobs: int | None,
          semantic_yield: bool = False, release: bool = False, arch: str | None = None) -> Path:
    """Build one native binary for ``arch`` and package it as the platform's one wheel in ``out``.

    The wheel is ``py3-none-<platform>``: every supported CPython installs the same file.
    Beside it goes the ``rflow_ui-<version>-py3-none-any.whl`` companion of the same cut,
    which ``rflow[ui]`` and ``rflow[all]`` install. Returns the core wheel. ``arch``
    defaults to the build host's own platform.
    """
    if arch is None:
        arch = default_arch()
    if arch not in PLATFORMS:
        raise ValueError(f"unsupported wheel platform {arch}; choose one of {', '.join(PLATFORMS)}")
    if semantic_yield and arch != HOST_ARCH:
        raise ValueError("the private semantic yield companion is built only for x86_64")
    if release and semantic_yield:
        raise ValueError("release builds cannot include private preview features")
    if semantic_yield and (not offline or jobs != 1):
        raise ValueError("--semantic-yield requires --offline --jobs 1")
    tag, requires_python, libc = platform_policy(arch)
    host = build_host()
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
        version = f"0.1.0.dev0+g{commit}" + (".semantic.yield" if semantic_yield else "")
    info = f"{DIST}-{version}.dist-info"
    archive_name = f"rustflow-source-{source_version}.tar.gz"
    out.mkdir(parents=True, exist_ok=True)
    outputs = (f"{DIST}-{version}-{tag}.whl", ui_wheel_name(version), archive_name, NATIVE_DEBUG,
               *((SEMANTIC_YIELD_DEBUG,) if semantic_yield else ()))
    if any(os.path.lexists(out / name) for name in outputs):
        raise ValueError("output already exists; use a fresh --out-dir")

    with tempfile.TemporaryDirectory(prefix="rustflow-local-build-") as work, ExitStack() as stages:
        work = Path(work)
        source = work / "source"
        source.mkdir()
        archive = work / archive_name
        git(repo, "archive", "--format=tar.gz", f"--output={archive}", commit)
        with tarfile.open(archive) as tar:
            if any(not (entry.isfile() or entry.isdir()) for entry in tar):
                raise ValueError("source archive must contain only regular files and directories")
            tar.extractall(source, filter="data")
        package_inputs = [PREVIEW_INIT, *(f"python/rflow/{name}" for name in PYTHON_MODULES),
                          *UI_FILES.values(), *UI_NOTICES.values()]
        if missing := [name for name in package_inputs if not (source / name).is_file()]:
            raise ValueError(f"commit {commit} lacks preview Python modules: {', '.join(missing)}")
        env = cargo_environment(work)
        if semantic_yield:
            env[f"CARGO_PROFILE_{PROFILE.upper()}_DEBUG"] = "0"
        rustc = subprocess.check_output(["rustc", "-vV"], cwd=source, env=env, text=True).strip()
        host_target = PLATFORMS[host].target
        if f"host: {host_target}" not in rustc.splitlines():
            raise ValueError(f"build requires a {host_target} host Rust toolchain")
        cargo = subprocess.check_output(["cargo", "--version"], cwd=source, env=env, text=True).strip()
        tools = toolchain(source, env, arch, host)
        stock = cargo_build(source, env, offline, jobs, arch=arch, objcopy=tools["objcopy"])
        binary, manifests = stock.binary, set(stock.manifests)
        identity = native_identity(binary, arch)
        sqlite_build = native_sqlite(binary, source)
        debug_files = {NATIVE_DEBUG: stock.debug}
        debug_binding = native_debug(binary, stock.debug, NATIVE_DEBUG)
        executables = (NATIVE,)
        payload = preview_payload(source, binary)
        if semantic_yield:
            built = cargo_build(source, env, offline, jobs, arch=arch,
                                objcopy=tools["objcopy"], semantic_yield=True)
            sidecar = built.binary
            native_identity(sidecar, arch)
            native_sqlite(sidecar, source)
            sidecar_debug = native_debug(sidecar, built.debug, SEMANTIC_YIELD_DEBUG)
            debug_files[SEMANTIC_YIELD_DEBUG] = built.debug
            if binary == sidecar:
                raise ValueError("the semantic yield sidecar must differ from the default binary")
            manifests |= built.manifests
            payload[SEMANTIC_YIELD_NATIVE] = sidecar
            payload[f"rflow/{SEMANTIC_YIELD_MODULE}"] = (
                source / "packaging/local-preview" / SEMANTIC_YIELD_MODULE
            ).read_bytes()
            executables += (SEMANTIC_YIELD_NATIVE,)
        licenses, inventory = native_notices(source, Path(env["CARGO_HOME"]), manifests)
        with archive.open("rb") as stream:
            archive_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
        stage = Path(stages.enter_context(tempfile.TemporaryDirectory(prefix=".rustflow-local-", dir=out)))
        provenance = {
            "commit": commit, "tree": tree, "cargo_lock_sha256": digest((source / "Cargo.lock").read_bytes()),
            "native_sha256": digest(binary), "target": PLATFORMS[arch].target, "profile": PROFILE,
            # Whether the engine was linked natively or cross-linked from another host.
            "build_host": {"arch": host, "native": host == arch},
            "native_debug": debug_binding,
            "rustc": rustc, "cargo": cargo, "zig": tools["zig"], "cargo_zigbuild": tools["cargo_zigbuild"],
            "glibc_floor": ".".join(map(str, GLIBC_FLOOR)), "native_platform": identity,
            "native_sqlite": sqlite_build, "libc": libc, "wheel_tag": tag,
            "source_archive": archive_name, "source_archive_sha256": archive_sha256,
            "registry_build_inputs": inventory,
        }
        if semantic_yield:
            provenance.update(
                kind=SEMANTIC_YIELD_KIND,
                features={NATIVE: [], SEMANTIC_YIELD_NATIVE: [SEMANTIC_YIELD_FEATURE]},
                payload_sha256={name: digest(body) for name, body in payload.items()},
                semantic_yield_debug=sidecar_debug,
            )
        wheel = stage / f"{DIST}-{version}-{tag}.whl"
        package(wheel, info, version, tag, requires_python, payload, licenses, provenance, executables)
        ui_wheel = stage / ui_wheel_name(version)
        package_ui(ui_wheel, version, requires_python, *ui_payload(source, version))
        check_pair(wheel, ui_wheel)
        shutil.copyfile(archive, stage / archive_name)
        for name, body in debug_files.items():
            (stage / name).write_bytes(body)
        # Every deliverable is complete before exposing any. Never clobber a prior cut.
        published = []
        try:
            # The companion first and the core last, as for an upload.
            for name in (archive_name, *debug_files, ui_wheel.name, wheel.name):
                os.link(stage / name, out / name)
                published.append(out / name)
        except OSError:
            for path in published:
                path.unlink()
            raise
    return out / wheel.name


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, required=True, help="output directory outside the checkout")
    parser.add_argument("--offline", action="store_true", help="require locally cached locked Cargo inputs")
    parser.add_argument("--jobs", type=int, help="limit Cargo job count")
    parser.add_argument("--arch", choices=sorted(PLATFORMS), default=None,
                        help="wheel platform (default: the build host's own); an x86_64 host also "
                             "cross-builds aarch64, an aarch64 host builds aarch64 only")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--release", action="store_true",
                           help="build versioned public alpha artifacts from the clean source cut")
    selection.add_argument("--semantic-yield", action="store_true",
                           help="select the private semantic yield companion (requires --offline --jobs 1)")
    args = parser.parse_args()
    if args.jobs is not None and args.jobs < 1:
        parser.error("--jobs must be positive")
    options = {"offline": args.offline, "jobs": args.jobs, "arch": args.arch or default_arch(),
               "semantic_yield": args.semantic_yield, "release": args.release}
    try:
        repo = Path(__file__).resolve().parents[1]
        wheel = build(repo, args.out_dir.resolve(), **options)
    except (OSError, ValueError, KeyError, tarfile.TarError, subprocess.CalledProcessError) as error:
        print(f"local preview build failed: {error}", file=sys.stderr)
        return 1
    print(wheel)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
