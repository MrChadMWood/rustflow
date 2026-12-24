#!/usr/bin/env python3
"""Install the four exact static reader files from an authenticated local build pair."""

import argparse
import hashlib
import json
import re
import stat
import tarfile
import zipfile
from pathlib import Path

FRONTEND = ("index.html", "catalog.js", "source.js", "catalog.css")
NATIVE = "flow_sdk/_bin/flow-local"
MAX_ASSET = 1 << 20
MAX_PROVENANCE = 1 << 20


def matching_frontend(wheel: Path, archive: Path, commit: str, wheel_sha256: str):
    """Read matching assets and provenance, without installing or executing the wheel."""
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("expected a full lowercase source commit")
    if not re.fullmatch(r"[0-9a-f]{64}", wheel_sha256):
        raise ValueError("expected a trusted lowercase wheel SHA-256")
    version = f"rustflow_local_preview-0.1.0.dev0+g{commit}"
    tag = re.fullmatch(re.escape(version) + r"-(cp31[1-4]-none-manylinux_2_28_(x86_64|aarch64))\.whl", wheel.name)
    if tag is None or archive.name != f"rustflow-source-{commit}.tar.gz":
        raise ValueError("expected the exact stock preview wheel and its named source archive")
    record = f"{version}.dist-info/local-preview-source.json"
    with wheel.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != wheel_sha256:
            raise ValueError("wheel SHA-256 mismatch")
        stream.seek(0)
        with zipfile.ZipFile(stream) as package:
            names = package.namelist()
            if (names.count(record) != 1 or package.getinfo(record).file_size > MAX_PROVENANCE
                    or [name for name in names if name.startswith("flow_sdk/_bin/")] != [NATIVE]
                    or any(Path(name).name in FRONTEND for name in names)):
                raise ValueError("expected stock wheel provenance and payload")
            provenance = json.loads(package.read(record))
    if (not isinstance(provenance, dict) or "kind" in provenance
            or provenance.get("commit") != commit or provenance.get("profile") != "release"
            or provenance.get("target") != f"{tag[2]}-unknown-linux-gnu"
            or provenance.get("wheel_tag") != tag[1]
            or provenance.get("source_archive") != archive.name):
        raise ValueError("stock wheel provenance mismatch")
    members = {f"web/catalog/{name}": name for name in FRONTEND}
    frontend = {}
    with archive.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != provenance.get("source_archive_sha256"):
            raise ValueError("source archive SHA-256 mismatch")
        stream.seek(0)
        with tarfile.open(fileobj=stream, mode="r|gz") as source:
            for member in source:
                if source.pax_headers.get("comment") != commit:
                    raise ValueError("source archive commit mismatch")
                if (name := members.get(member.name)) is not None:
                    if name in frontend or not member.isfile() or not 0 < member.size <= MAX_ASSET:
                        raise ValueError(f"invalid frontend member: {name}")
                    with source.extractfile(member) as file:
                        frontend[name] = file.read()
    if frontend.keys() != set(FRONTEND):
        raise ValueError("source archive is missing frontend assets")
    return frontend, provenance


def install_frontend(frontend: dict[str, bytes], exported: Path, destination: Path) -> None:
    """Check the native export's reader and install into a fresh, offline prefix."""
    for name in FRONTEND:
        path = exported / name
        info = path.lstat()
        data = frontend[name]
        if not stat.S_ISREG(info.st_mode) or info.st_size != len(data) or path.read_bytes() != data:
            raise ValueError(f"native export frontend mismatch: {name}")
    # Exclusive mkdir: never merge with or replace an existing deployment,
    # even an empty directory or a dangling symlink.
    try:
        destination.mkdir()
    except FileExistsError as exc:
        raise ValueError("destination already exists; use a fresh --out") from exc
    created = []
    try:
        for name in FRONTEND:
            path = destination / name
            with path.open("xb") as file:
                created.append(path)
                file.write(frontend[name])
    except OSError:
        for path in created:
            path.unlink()
        destination.rmdir()
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--wheel-sha256", required=True, help="from a trusted build record, not the input wheel")
    for name in ("wheel", "source-archive"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--verify-source-only", action="store_true",
                        help="verify the wheel/archive pair before extracting source; write nothing")
    parser.add_argument("--export-dir", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.verify_source_only:
        if args.export_dir is not None or args.out is not None:
            parser.error("--verify-source-only does not take --export-dir or --out")
    elif args.export_dir is None or args.out is None:
        parser.error("installation requires --export-dir and --out")
    try:
        frontend, _ = matching_frontend(args.wheel, args.source_archive, args.commit, args.wheel_sha256)
        if not args.verify_source_only:
            install_frontend(frontend, args.export_dir, args.out)
    except (OSError, ValueError, EOFError, tarfile.TarError, zipfile.BadZipFile) as exc:
        parser.exit(2, f"static frontend installation refused: {exc}\n")


if __name__ == "__main__":
    main()
