#!/usr/bin/env python3
"""Collect the builder's per-platform outputs of one source cut into release assets.

Each input is an output directory of ``tools/build_local_preview.py`` for one
platform. This checks every wheel again (payload against its provenance, the
packaged engine's ELF platform, SQLite build and debug file), requires that all
inputs come from the same commit and version, and writes into a fresh
directory: the ``rflow`` wheel of each platform, the one ``rflow-ui`` wheel,
the source archive, each platform's engine debug file, ``release-manifest.json``
naming the source commit, and ``SHA256SUMS`` over all of them. It uses no
network and uploads nothing.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

if __package__:
    from . import build_local_preview as preview
else:
    import build_local_preview as preview

FORMAT = "rflow-release-assets/1"
MANIFEST = "release-manifest.json"
SUMS = "SHA256SUMS"
PROVENANCE = "local-preview-source.json"


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def debug_asset(version: str, arch: str) -> str:
    """The release name of a platform's ``flow-local.debug``; flat assets cannot share one name."""
    return f"flow-local-{version}-{arch}.debug"


def regular(path: Path) -> Path:
    if not path.is_file() or path.is_symlink():
        raise ValueError(f"missing or non-regular build output: {path}")
    return path


def sqlite_contract(archive: Path) -> dict | None:
    """The SQLite build contract of the source cut, read from its own source archive."""
    with tarfile.open(archive) as tar:
        names = [name for name in tar.getnames() if name in (preview.SQLITE_CONTRACT,
                                                             f"./{preview.SQLITE_CONTRACT}")]
        if not names:
            return None
        stream = tar.extractfile(names[0])
        if stream is None:
            raise ValueError(f"{archive.name}: {preview.SQLITE_CONTRACT} is not a regular file")
        return json.loads(stream.read())


def inspect(directory: Path) -> dict:
    """Verify one builder output directory and describe it."""
    wheels = sorted(directory.glob("*.whl"))
    cores = [path for path in wheels if path.name.startswith(f"{preview.DIST}-")]
    if len(wheels) != 2 or len(cores) != 1:
        raise ValueError(f"{directory}: expected exactly one rflow and one rflow-ui wheel")
    core = regular(cores[0])
    version = core.name.split("-")[1]
    ui = regular(directory / preview.ui_wheel_name(version))
    preview.check_pair(core, ui)
    with zipfile.ZipFile(core) as package:
        info = f"{preview.DIST}-{version}.dist-info"
        provenance = json.loads(package.read(f"{info}/{PROVENANCE}"))
        native = package.read(preview.NATIVE)
        if preview.SEMANTIC_YIELD_NATIVE in package.namelist():
            raise ValueError(f"{core.name}: private preview builds are not release assets")
    arch = provenance.get("native_platform", {}).get("arch")
    if arch not in preview.PLATFORMS or core.name != f"{preview.DIST}-{version}-{preview.wheel_tag(arch)}.whl":
        raise ValueError(f"{core.name}: wheel name does not match its recorded platform {arch!r}")
    if provenance.get("wheel_tag") != preview.wheel_tag(arch):
        raise ValueError(f"{core.name}: recorded wheel tag differs from the file name")
    if provenance.get("native_sha256") != preview.digest(native):
        raise ValueError(f"{core.name}: native provenance differs from its payload")
    if provenance.get("native_platform") != preview.native_identity(native, arch):
        raise ValueError(f"{core.name}: recorded native platform differs from the packaged engine")
    debug = regular(directory / preview.NATIVE_DEBUG)
    if provenance.get("native_debug") != preview.native_debug(native, debug.read_bytes()):
        raise ValueError(f"{core.name}: recorded debug file differs from the one next to the wheel")
    archive = regular(directory / provenance["source_archive"])
    if sha256(archive) != provenance.get("source_archive_sha256"):
        raise ValueError(f"{archive.name}: differs from the source archive the wheel records")
    contract = sqlite_contract(archive)
    if contract is not None and provenance.get("native_sqlite") != preview.native_sqlite_build(native, contract):
        raise ValueError(f"{core.name}: recorded SQLite build differs from the packaged engine")
    return {"arch": arch, "version": version, "core": core, "ui": ui, "debug": debug,
            "archive": archive, "provenance": provenance}


def collect(inputs: list[Path], out: Path, *, allow_partial: bool = False) -> Path:
    """Write the release assets of ``inputs`` into the new directory ``out``; return the manifest."""
    if not inputs:
        raise ValueError("name at least one builder output directory")
    builds = [inspect(directory) for directory in inputs]
    by_arch: dict[str, dict] = {}
    for build in builds:
        if build["arch"] in by_arch:
            raise ValueError(f"two inputs build the {build['arch']} wheel")
        by_arch[build["arch"]] = build
    if missing := sorted(set(preview.PLATFORMS) - set(by_arch)):
        if not allow_partial:
            raise ValueError(f"no {', '.join(missing)} wheel; build it or pass --allow-partial")
    first = builds[0]
    identity = lambda build: (build["version"], build["provenance"]["commit"],  # noqa: E731
                              build["provenance"]["tree"], build["provenance"]["source_archive_sha256"])
    for build in builds[1:]:
        if identity(build) != identity(first):
            raise ValueError(f"{build['core'].name} and {first['core'].name} are not one source cut and version")
        if sha256(build["ui"]) != sha256(first["ui"]):
            raise ValueError(f"the {build['arch']} and {first['arch']} builds wrote different rflow-ui wheels")
    if os.path.lexists(out) and (not out.is_dir() or any(out.iterdir())):
        raise ValueError(f"{out} exists and is not an empty directory")
    for build in builds:
        if out.resolve().is_relative_to(build["core"].parent.resolve()):
            raise ValueError("--out-dir must not be inside a builder output directory")

    version, provenance = first["version"], first["provenance"]
    files: list[tuple[str, Path, dict]] = [
        (first["archive"].name, first["archive"], {"kind": "source-archive"}),
        (first["ui"].name, first["ui"], {"kind": "rflow-ui-wheel"}),
    ]
    platforms = {}
    for arch in sorted(by_arch):
        build = by_arch[arch]
        prov = build["provenance"]
        # A builder output older than ``build_host`` provenance was cross-linked on x86_64.
        host = prov.get("build_host", {"arch": preview.HOST_ARCH, "native": arch == preview.HOST_ARCH})
        files.append((build["core"].name, build["core"], {"kind": "rflow-wheel", "arch": arch}))
        files.append((debug_asset(version, arch), build["debug"], {"kind": "native-debug", "arch": arch,
                                                                  "debuglink_name": preview.NATIVE_DEBUG}))
        platforms[arch] = {"wheel": build["core"].name, "wheel_tag": prov["wheel_tag"],
                           "native_sha256": prov["native_sha256"], "build_host": host,
                           "glibc_floor": prov["glibc_floor"], "rustc": prov["rustc"],
                           "zig": prov["zig"], "cargo_zigbuild": prov["cargo_zigbuild"]}
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".rflow-release-", dir=out.parent) as stage:
        stage = Path(stage)
        assets = []
        for name, source, role in files:
            shutil.copyfile(source, stage / name)
            assets.append({"name": name, "sha256": sha256(stage / name), "bytes": (stage / name).stat().st_size,
                           **role})
        manifest = {
            "format": FORMAT, "distribution": preview.DIST, "version": version,
            "release": "+g" not in version, "commit": provenance["commit"], "tree": provenance["tree"],
            "cargo_lock_sha256": provenance["cargo_lock_sha256"], "requires_python": preview.REQUIRES_PYTHON,
            "platforms": platforms, "missing_platforms": missing,
            "assets": sorted(assets, key=lambda asset: asset["name"]),
        }
        (stage / MANIFEST).write_bytes(preview.json_bytes(manifest))
        names = sorted([*(name for name, _, _ in files), MANIFEST])
        (stage / SUMS).write_text("".join(f"{sha256(stage / name)}  {name}\n" for name in names))
        out.mkdir(exist_ok=True)
        for name in (*names, SUMS):
            os.replace(stage / name, out / name)
    return out / MANIFEST


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("builds", nargs="+", type=Path, metavar="BUILD_DIR",
                        help="an output directory of tools/build_local_preview.py, one per platform")
    parser.add_argument("--out-dir", type=Path, required=True, help="new or empty directory for the assets")
    parser.add_argument("--allow-partial", action="store_true",
                        help="collect without every platform's wheel (the manifest lists the missing ones)")
    args = parser.parse_args()
    try:
        manifest = collect([path.resolve() for path in args.builds], args.out_dir.resolve(),
                           allow_partial=args.allow_partial)
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, tarfile.TarError, json.JSONDecodeError) as error:
        print(f"release assets failed: {error}", file=sys.stderr)
        return 1
    print(manifest.parent)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
