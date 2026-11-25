"""Explicit offline preparation; uv handles wheel installation/resolution."""

import argparse
import email.parser
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import sysconfig
import tempfile
import zipfile
from typing import Any

from ._prepared import MAX_BYTES, PREFIX, NATIVE_PREFIX, YAML_SOURCE_PATH, _members


def prepare(
    entry,
    modules,
    wheels,
    output,
    *,
    interpreter=sys.executable,
    uv="uv",
    entry_text=None,
    native_extensions=False,
    _yaml_source=None,
    blueprint_registry=None,
    semantic_code_binding=False,
    callable_layout_binding=False,
):
    """Write a retained source closure from explicit modules and hashed wheels.

    Wheels must already exist locally. uv's offline, hashed install resolves the
    declared closure into an owned temporary target; execution never invokes uv.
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
        prefix="rustflow-prepare-", dir=output.parent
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
                    if path.name not in {
                        "METADATA",
                        "WHEEL",
                        "entry_points.txt",
                        "top_level.txt",
                    }:
                        continue
                    resources[relative.as_posix()] = path.read_bytes()
                    continue
                if path.suffix != ".py":
                    if native_extensions and path.name.endswith(
                        sysconfig.get_config_var("EXT_SUFFIX")
                    ):
                        name = ".".join(
                            (
                                *relative.parts[:-1],
                                path.name.removesuffix(
                                    sysconfig.get_config_var("EXT_SUFFIX")
                                ),
                            )
                        )
                        data = path.read_bytes()
                        resources[relative.as_posix()] = data
                        extensions.append(
                            dict(
                                name=name,
                                path=relative.as_posix(),
                                digest="sha256:" + hashlib.sha256(data).hexdigest(),
                            )
                        )
                        continue
                    if path.suffix in {".pyc", ".so", ".pyd", ".dll", ".dylib", ".pth"}:
                        raise ValueError(
                            "UNSUPPORTED_PREPARED_DEPENDENCY_FILE:"
                            + relative.as_posix()
                        )
                    resources[relative.as_posix()] = path.read_bytes()
                    continue
                parts = list(relative.with_suffix("").parts)
                package = parts[-1] == "__init__"
                if package:
                    parts.pop()
                add(".".join(parts), path.read_bytes().decode("utf-8"), package)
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
        native_extensions=args.native_extensions,
    )


if __name__ == "__main__":
    main()
