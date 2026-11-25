"""Prepare an explicit offline closure, directly or via the uv convenience route."""

import argparse
import base64
import csv
import email.parser
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import sysconfig
import tempfile
import zipfile
from typing import Any

from ._prepared import MAX_BYTES, PREFIX, NATIVE_PREFIX, YAML_SOURCE_PATH, _members


_RETAINED_METADATA = {"METADATA", "WHEEL", "entry_points.txt", "top_level.txt"}
_WHEEL_VERSION = re.compile(
    r"(?:[0-9]+!)?[0-9]+(?:\.[0-9]+)*(?:(?:a|b|rc)[0-9]+)?"
    r"(?:\.post[0-9]+)?(?:\.dev[0-9]+)?(?:\+[a-z0-9]+(?:\.[a-z0-9]+)*)?",
    re.IGNORECASE | re.ASCII,
)


def _distribution_name(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def _wheel_header(raw, *fields):
    message = email.parser.BytesHeaderParser().parsebytes(raw)
    if message.defects or any(
        len(values := message.get_all(field, [])) != 1
        or type(values[0]) is not str
        or not values[0].strip()
        for field in fields
    ):
        raise ValueError("INVALID_PREPARED_WHEEL_METADATA")
    return message


def _direct_wheel_kind(filename, metadata, raw_wheel):
    fields = filename.removesuffix(".whl").split("-")
    if (
        not filename.endswith(".whl")
        or len(fields) not in (5, 6)
        or not all(re.fullmatch(r"[a-zA-Z0-9_.!+]+", field) for field in fields)
        or (len(fields) == 6 and not fields[2][0].isdigit())
        or not re.fullmatch(
            r"[a-zA-Z0-9](?:[a-zA-Z0-9_.-]*[a-zA-Z0-9])?", metadata["Name"]
        )
        or _distribution_name(fields[0]) != _distribution_name(metadata["Name"])
        or not _WHEEL_VERSION.fullmatch(fields[1])
        or fields[1].lower() != metadata["Version"].lower()
        or not re.fullmatch(r"[12]\.[0-9]", metadata["Metadata-Version"])
    ):
        raise ValueError("INVALID_PREPARED_WHEEL_METADATA")

    wheel = _wheel_header(raw_wheel, "Wheel-Version", "Root-Is-Purelib")
    pure = wheel["Root-Is-Purelib"].lower()
    if wheel["Wheel-Version"] != "1.0" or pure not in {"true", "false"}:
        raise ValueError("INVALID_PREPARED_WHEEL_METADATA")
    tag_parts = [set(field.split(".")) for field in fields[-3:]]
    major, minor = sys.version_info[:2]
    python_tag = f"cp{major}{minor}"
    abi = (sysconfig.get_config_var("SOABI") or "").split("-")
    abi_tag = "cp" + abi[1] if abi[:1] == ["cpython"] and len(abi) >= 2 else None
    linux = sys.platform == "linux" and sysconfig.get_platform() == "linux-x86_64"
    glibc = (
        os.confstr("CS_GNU_LIBC_VERSION") or ""
        if linux and "CS_GNU_LIBC_VERSION" in os.confstr_names
        else ""
    )
    libc_match = re.fullmatch(r"glibc (\d+)\.(\d+)", glibc)
    libc = tuple(map(int, libc_match.groups())) if libc_match else (0, 0)
    compatible = False
    tags = wheel.get_all("Tag", [])
    if not tags:
        raise ValueError("INVALID_PREPARED_WHEEL_METADATA")
    for tag in tags:
        parts = tag.split("-") if type(tag) is str else []
        if len(parts) != 3 or not all(
            re.fullmatch(r"[a-z0-9_]+", part) for part in parts
        ):
            raise ValueError("INVALID_PREPARED_WHEEL_METADATA")
        if not all(part in allowed for part, allowed in zip(parts, tag_parts)):
            continue
        py, tag_abi, target = parts
        if pure == "true":
            supported = (
                tag_abi == "none"
                and target == "any"
                and py in {f"py{major}", f"py{major}{minor}"}
            )
        else:
            manylinux = re.fullmatch(
                r"manylinux_([0-9]{1,2})_([0-9]{1,3})_x86_64", target
            )
            supported = (
                linux
                and py == python_tag
                and tag_abi == abi_tag
                and (
                    target == "linux_x86_64"
                    or (target == "manylinux2014_x86_64" and libc >= (2, 17))
                    or (
                        manylinux is not None
                        and libc >= tuple(map(int, manylinux.groups()))
                    )
                )
            )
        compatible |= supported
    if not compatible:
        raise ValueError("UNSUPPORTED_PREPARED_WHEEL_TAG")
    return "-".join(fields[:2]), pure == "true"


def _verify_wheel_record(files, record):
    remaining = set(files)
    records = csv.reader(
        io.StringIO(files[record].decode("utf-8"), newline=""), strict=True
    )
    for row in records:
        if len(row) != 3 or row[0] not in remaining:
            raise ValueError("INVALID_PREPARED_WHEEL_RECORD")
        name, digest, size = row
        remaining.remove(name)
        if name == record and not digest and not size:
            continue
        algorithm, _, expected = digest.partition("=")
        if algorithm not in {"sha256", "sha384", "sha512"} or size != str(
            len(files[name])
        ):
            raise ValueError("INVALID_PREPARED_WHEEL_RECORD")
        actual = base64.urlsafe_b64encode(hashlib.new(algorithm, files[name]).digest())
        if expected != actual.decode("ascii").rstrip("="):
            raise ValueError("INVALID_PREPARED_WHEEL_RECORD")
    if remaining:
        raise ValueError("INVALID_PREPARED_WHEEL_RECORD")


def _resolved_wheels(wheels, retain):
    """Read only bounded, hashed wheel bytes; no installer or dependency solver."""
    distributions: list[dict[str, str]] = []
    names, claimed_paths = set(), set()
    compressed_left, expanded_left, members_left = MAX_BYTES, MAX_BYTES, 1024
    for path, expected in wheels:
        if len(distributions) >= 128:
            raise ValueError("PREPARED_PROJECT_LIMIT")
        path = Path(path).resolve(strict=True)
        descriptor = os.open(
            path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        )
        with os.fdopen(descriptor, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ValueError("INVALID_PREPARED_WHEEL")
            wheel_bytes = stream.read(compressed_left + 1)
        compressed_left -= len(wheel_bytes)
        if compressed_left < 0:
            raise ValueError("PREPARED_PROJECT_LIMIT")
        expected = expected.removeprefix("sha256:")
        if hashlib.sha256(wheel_bytes).hexdigest() != expected:
            raise ValueError("PREPARED_WHEEL_MISMATCH")

        try:
            with zipfile.ZipFile(io.BytesIO(wheel_bytes)) as archive:
                infos = archive.infolist()
                members_left -= len(infos)
                expanded_left -= sum(info.file_size for info in infos)
                if members_left < 0 or expanded_left < 0:
                    raise ValueError("PREPARED_PROJECT_LIMIT")
                files = {}
                entries = set()
                for info in infos:
                    name = info.orig_filename.removesuffix("/")
                    kind = stat.S_IFMT(info.external_attr >> 16)
                    if (
                        not name.isascii()
                        or any(ord(char) < 32 or ord(char) == 127 for char in name)
                        or "\\" in name
                        or any(part in {"", ".", ".."} for part in name.split("/"))
                        or name in entries
                        or kind
                        not in (0, stat.S_IFDIR if info.is_dir() else stat.S_IFREG)
                        or info.compress_type
                        not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
                        or info.flag_bits & 1
                    ):
                        raise ValueError("INVALID_PREPARED_WHEEL")
                    entries.add(name)
                    if not info.is_dir():
                        files[name] = archive.read(info)
        except (zipfile.BadZipFile, NotImplementedError) as error:
            raise ValueError("INVALID_PREPARED_WHEEL") from error

        prefix = "-".join(path.name.split("-")[:2]) + ".dist-info/"
        if not all(
            prefix + field in files for field in ("METADATA", "WHEEL", "RECORD")
        ):
            raise ValueError("INVALID_PREPARED_WHEEL_METADATA")
        metadata = _wheel_header(
            files[prefix + "METADATA"], "Metadata-Version", "Name", "Version"
        )
        stem, pure = _direct_wheel_kind(path.name, metadata, files[prefix + "WHEEL"])
        name = _distribution_name(metadata["Name"])
        if name in names:
            raise ValueError("PREPARED_DISTRIBUTION_COLLISION")
        names.add(name)
        try:
            _verify_wheel_record(files, prefix + "RECORD")
        except (csv.Error, UnicodeError) as error:
            raise ValueError("INVALID_PREPARED_WHEEL_RECORD") from error

        for member, data in files.items():
            parts = member.split("/")
            if parts[0] == stem + ".data":
                if len(parts) < 3 or parts[1] not in {"purelib", "platlib"}:
                    raise ValueError("UNSUPPORTED_PREPARED_WHEEL_LAYOUT")
                parts = parts[2:]
            if any(part.endswith(".dist-info") for part in parts):
                if member != "/".join(parts) or not member.startswith(prefix):
                    raise ValueError("INVALID_PREPARED_WHEEL_METADATA")
                if len(parts) != 2 or parts[1] not in _RETAINED_METADATA:
                    continue
            if any(part.endswith(".data") for part in parts) or (
                pure and parts[-1].endswith(".so")
            ):
                raise ValueError("UNSUPPORTED_PREPARED_WHEEL_LAYOUT")
            relative = "/".join(parts)
            if relative in claimed_paths:
                raise ValueError("PREPARED_WHEEL_PATH_COLLISION")
            if relative.endswith(".py") and not all(
                part.isidentifier() for part in [*parts[:-1], parts[-1][:-3]]
            ):
                raise ValueError("INVALID_PREPARED_MODULE")
            claimed_paths.add(relative)
            retain(Path(relative), data)
        distributions.append(
            dict(
                name=metadata["Name"],
                version=metadata["Version"],
                wheel_digest="sha256:" + expected,
            )
        )
    return distributions


def prepare(
    entry,
    modules,
    wheels,
    output,
    *,
    interpreter=sys.executable,
    uv="uv",
    resolved_wheels=False,
    entry_text=None,
    native_extensions=False,
    _yaml_source=None,
    blueprint_registry=None,
    semantic_code_binding=False,
    callable_layout_binding=False,
):
    """Write a retained source closure from explicit modules and hashed wheels.

    By default uv resolves the declared local wheels into a temporary target.
    With resolved_wheels=True the caller supplies the complete wheel set already
    selected for this interpreter (including version, marker and extra decisions).
    Preparation directly retains its admitted files without running a tool or
    evaluating package requirements. Execution never installs wheels.
    Native dependencies require explicit native_extensions=True and the prepared
    Linux/CPython ELF subset; they never enable ambient installed-package lookup.
    """
    output = Path(output)
    if type(semantic_code_binding) is not bool:
        raise ValueError("INVALID_SEMANTIC_CODE_BINDING_OPTION")
    if type(callable_layout_binding) is not bool:
        raise ValueError("INVALID_CALLABLE_LAYOUT_BINDING_OPTION")
    if type(native_extensions) is not bool:
        raise ValueError("INVALID_PREPARATION_NATIVE_OPTION")
    if type(resolved_wheels) is not bool:
        raise ValueError("INVALID_PREPARATION_WHEEL_OPTION")
    if output.exists():
        raise ValueError("PREPARATION_OUTPUT_EXISTS")
    if Path(interpreter).resolve() != Path(sys.executable).resolve():
        raise ValueError("PREPARATION_INTERPRETER_MISMATCH")
    contents, resources, extensions = {}, {}, []
    if blueprint_registry is not None:
        with Path(blueprint_registry).open("rb") as stream:
            raw = stream.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError("PREPARED_PROJECT_LIMIT")
        from .blueprint import Registry

        Registry(json.loads(raw))
        resources["rustflow-blueprints.json"] = raw

    def add(name, text, package):
        if name in contents:
            raise ValueError("PREPARED_MODULE_COLLISION")
        if not name or not all(
            part.isascii() and part.isidentifier() for part in name.split(".")
        ):
            raise ValueError("INVALID_PREPARED_MODULE")
        compile(text, name, "exec", dont_inherit=True)
        contents[name] = dict(
            name=name,
            source=text,
            package=int(package),
            digest="sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest(),
        )

    for name, path in modules:
        path = Path(path)
        add(name, path.read_bytes().decode("utf-8"), path.name == "__init__.py")

    def retain(relative, data):
        if relative.suffix == ".py":
            parts = list(relative.with_suffix("").parts)
            package = parts[-1] == "__init__"
            if package:
                parts.pop()
            add(".".join(parts), data.decode("utf-8"), package)
            return
        extension_suffix = sysconfig.get_config_var("EXT_SUFFIX")
        if (
            native_extensions
            and extension_suffix
            and relative.name.endswith(extension_suffix)
        ):
            name = ".".join(
                (*relative.parts[:-1], relative.name.removesuffix(extension_suffix))
            )
            extensions.append(
                dict(
                    name=name,
                    path=relative.as_posix(),
                    digest="sha256:" + hashlib.sha256(data).hexdigest(),
                )
            )
        elif relative.suffix in {".pyc", ".so", ".pyd", ".dll", ".dylib", ".pth"}:
            raise ValueError(
                "UNSUPPORTED_PREPARED_DEPENDENCY_FILE:" + relative.as_posix()
            )
        if relative.as_posix() in resources:
            raise ValueError("PREPARED_RESOURCE_COLLISION")
        resources[relative.as_posix()] = data

    distributions = (
        _resolved_wheels(wheels, retain)
        if resolved_wheels
        else _uv_wheels(wheels, output.parent, interpreter, uv, retain)
    )

    if _yaml_source is not None:
        if YAML_SOURCE_PATH in resources:
            raise ValueError("PREPARED_RESOURCE_COLLISION")
        resources[YAML_SOURCE_PATH] = _yaml_source
    elif YAML_SOURCE_PATH in resources:
        raise ValueError("PREPARED_RESOURCE_COLLISION")
    if not 0 < len(contents) + int(_yaml_source is not None) <= 128:
        raise ValueError("PREPARED_PROJECT_LIMIT")
    manifest: dict[str, Any] = dict(
        schema_version=2 if extensions else 1,
        python=dict(
            implementation=sys.implementation.name,
            version=list(sys.version_info[:3]),
            abi=sysconfig.get_config_var("SOABI"),
        ),
        modules=[contents[name] for name in sorted(contents)],
        distributions=sorted(distributions, key=lambda item: item["name"]),
        resources=[
            dict(
                path=path,
                hex=data.hex(),
                digest="sha256:" + hashlib.sha256(data).hexdigest(),
            )
            for path, data in sorted(resources.items())
        ],
        archive_hex="",
        archive_digest="",
    )
    if extensions:
        manifest["python"]["platform"] = "linux-x86_64"
        manifest["extensions"] = sorted(extensions, key=lambda item: item["name"])
    _, members = _members(manifest, "prepared:compile-check")
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w", compression=zipfile.ZIP_STORED) as archive:
        for path, data in sorted(members.items()):
            info = zipfile.ZipInfo(path, date_time=(1980, 1, 1, 0, 0, 0))
            info.external_attr = 0o600 << 16
            archive.writestr(info, data)
    archive_bytes = payload.getvalue()
    manifest["archive_hex"] = archive_bytes.hex()
    manifest["archive_digest"] = "sha256:" + hashlib.sha256(archive_bytes).hexdigest()
    text = (
        (NATIVE_PREFIX if extensions else PREFIX)
        + json.dumps(manifest, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        + "\n"
        + (
            "# rustflow-semantic-module-layout/2\n"
            if callable_layout_binding
            else "# rustflow-semantic-module-identity/1\n"
            if semantic_code_binding
            else ""
        )
        + (
            Path(entry).read_bytes().decode("utf-8")
            if entry_text is None
            else entry_text
        )
    )
    if len(text.encode("utf-8")) > MAX_BYTES:
        raise ValueError("PREPARED_PROJECT_LIMIT")
    compile(text, str(output), "exec", dont_inherit=True)
    with output.open("x", encoding="utf-8") as stream:
        stream.write(text)
    return manifest


def _uv_wheels(wheels, output_dir, interpreter, uv, retain):
    distributions, requirements = [], []
    for path, expected in wheels:
        path = Path(path).resolve(strict=True)
        expected = expected.removeprefix("sha256:")
        wheel_bytes = path.read_bytes()
        if hashlib.sha256(wheel_bytes).hexdigest() != expected:
            raise ValueError("PREPARED_WHEEL_MISMATCH")
        with zipfile.ZipFile(io.BytesIO(wheel_bytes)) as archive:
            names = archive.namelist()
            if any(
                name.startswith("/") or ".." in Path(name).parts or "\\" in name
                for name in names
            ):
                raise ValueError("INVALID_PREPARED_WHEEL")
            metadata = [name for name in names if name.endswith(".dist-info/METADATA")]
            if len(metadata) != 1:
                raise ValueError("INVALID_PREPARED_WHEEL")
            record = email.parser.BytesParser().parsebytes(archive.read(metadata[0]))
            distributions.append(
                dict(
                    name=record["Name"],
                    version=record["Version"],
                    wheel_digest="sha256:" + expected,
                )
            )
        requirements.append(path.as_uri() + " --hash=sha256:" + expected)
    with tempfile.TemporaryDirectory(
        prefix="rustflow-prepare-", dir=output_dir
    ) as temporary_name:
        temporary = Path(temporary_name)
        if requirements:
            lock = temporary / "requirements.txt"
            lock.write_text("\n".join(requirements) + "\n", encoding="utf-8")
            target = temporary / "dependencies"
            subprocess.run(
                [
                    uv,
                    "--offline",
                    "--cache-dir",
                    str(temporary / "cache"),
                    "pip",
                    "install",
                    "--no-index",
                    "--require-hashes",
                    "--only-binary",
                    ":all:",
                    "--python",
                    str(interpreter),
                    "--target",
                    str(target),
                    "-r",
                    str(lock),
                ],
                check=True,
                stdin=subprocess.DEVNULL,
                capture_output=True,
            )
            for path in sorted(target.rglob("*")):
                if not path.is_file():
                    continue
                relative = path.relative_to(target)
                if relative.as_posix() == ".lock":
                    continue
                if any(part.endswith(".dist-info") for part in relative.parts):
                    if path.name not in _RETAINED_METADATA:
                        continue
                retain(relative, path.read_bytes())
    return distributions


def prepare_yaml(
    source,
    modules,
    wheels,
    output,
    *,
    native_executable,
    profile,
    candidate_profile=False,
    semantic_code_binding=False,
    callable_layout_binding=False,
    native_extensions=False,
    interpreter=sys.executable,
    uv="uv",
    resolved_wheels=False,
    source_locations=False,
    blueprint_registry=None,
):
    """Prepare native-parsed YAML plus explicit ordinary task implementations.

    Original YAML is retained as entry data. Explicit source_locations also retains
    a known-source resource and native task-key anchors, spending the same quota.
    Running the result uses the same prepared-project/native task path.
    """
    if type(source_locations) is not bool:
        raise ValueError("INVALID_YAML_SOURCE_LOCATIONS_OPTION")
    descriptor = os.open(
        source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    )
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise ValueError("UNSUPPORTED_INPUT")
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            raw = stream.read(MAX_BYTES + 1)
    finally:
        os.close(descriptor)
    if len(raw) > MAX_BYTES:
        raise ValueError("PREPARED_PROJECT_LIMIT")
    text = raw.decode("utf-8")
    arguments = [
        str(native_executable),
        "validate-yaml",
        str(source),
        "--asset-workflow",
        "--profile",
        str(profile),
        "--json",
    ]
    if candidate_profile:
        arguments.append("--candidate-profile")
    result = subprocess.run(arguments, capture_output=True, text=True, timeout=30)
    envelope = json.loads(result.stdout)
    if result.returncode or envelope["error"] is not None:
        raise ValueError(
            envelope["error"]["code"]
            if envelope.get("error")
            else "YAML_PREPARATION_FAILED"
        )
    report = envelope["data"]
    if (
        report.get("status") != "ASSET_MANIFEST_VALIDATED"
        or report.get("execution_authorized") is not False
        or report.get("apply_authorized") is not False
        or report.get("source_sha256") != "sha256:" + hashlib.sha256(raw).hexdigest()
    ):
        raise ValueError("YAML_PREPARATION_BINDING_MISMATCH")
    manifest = json.dumps(
        report["manifest"], ensure_ascii=True, sort_keys=True, separators=(",", ":")
    )
    origins = report.get("task_origins") if source_locations else None
    if source_locations and (
        type(origins) is not dict
        or set(origins) != {"coverage", "paths"}
        or origins["coverage"] != "TASK_KEY_ANCHOR"
        or type(origins["paths"]) is not dict
    ):
        raise ValueError("YAML_PREPARATION_BINDING_MISMATCH")
    entry = (
        "# Native-parsed asset workflow; retained original YAML is data.\n"
        + "_RUSTFLOW_YAML_SOURCE = "
        + repr(text)
        + "\n"
        + (
            "_RUSTFLOW_YAML_ORIGINS = " + repr(origins) + "\n"
            if source_locations
            else ""
        )
        + "import json as _json\nfrom flow_sdk import definition_from_manifest as _lower\n"
        + "_MANIFEST = _json.loads("
        + repr(manifest)
        + ")\n"
        + "def build_definition(context):\n    return _lower(_MANIFEST, context)\n"
    )
    return prepare(
        None,
        modules,
        wheels,
        output,
        interpreter=interpreter,
        uv=uv,
        resolved_wheels=resolved_wheels,
        entry_text=entry,
        native_extensions=native_extensions,
        _yaml_source=raw if source_locations else None,
        semantic_code_binding=semantic_code_binding,
        callable_layout_binding=callable_layout_binding,
        blueprint_registry=blueprint_registry,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--entry")
    source.add_argument("--yaml")
    parser.add_argument("--native-executable", default="flow")
    parser.add_argument("--profile")
    parser.add_argument("--candidate-profile", action="store_true")
    parser.add_argument(
        "--source-locations",
        action="store_true",
        help="Retain precise YAML task-key anchors (uses the existing source quota)",
    )
    parser.add_argument("--native-extensions", action="store_true")
    parser.add_argument(
        "--module", nargs=2, action="append", default=[], metavar=("NAME", "PATH")
    )
    parser.add_argument(
        "--dependency-wheel",
        nargs=2,
        action="append",
        default=[],
        metavar=("PATH", "SHA256"),
    )
    parser.add_argument("--out", required=True)
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--uv", default="uv")
    parser.add_argument(
        "--resolved-wheels",
        action="store_true",
        help="Retain the complete already-resolved local wheel set without uv",
    )
    args = parser.parse_args()
    if args.yaml:
        if args.profile is None:
            parser.error("--yaml requires --profile")
        prepare_yaml(
            args.yaml,
            args.module,
            args.dependency_wheel,
            args.out,
            native_executable=args.native_executable,
            profile=args.profile,
            candidate_profile=args.candidate_profile,
            interpreter=args.python,
            uv=args.uv,
            resolved_wheels=args.resolved_wheels,
            native_extensions=args.native_extensions,
            source_locations=args.source_locations,
        )
        return
    if args.source_locations:
        parser.error("--source-locations requires --yaml")
    prepare(
        args.entry,
        args.module,
        args.dependency_wheel,
        args.out,
        interpreter=args.python,
        uv=args.uv,
        resolved_wheels=args.resolved_wheels,
        native_extensions=args.native_extensions,
    )


if __name__ == "__main__":
    main()
