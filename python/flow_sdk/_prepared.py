"""Load an explicitly prepared closure with standard zipimport and sealed bytes."""

from contextlib import contextmanager
import hashlib
import importlib
import json
import os
import struct
import platform
import sys
import sysconfig
import zipfile

PREFIX = "# rustflow-prepared-python/1\n# "
NATIVE_PREFIX = "# rustflow-prepared-python/2\n# "
MAX_BYTES = 1024 * 1024
YAML_SOURCE_PATH = "rustflow-source/workflow.yaml"


def _source_id(raw, policy, language="python"):
    """Existing source_snapshot domain; native independently derives this ID."""
    digest = "sha256:" + hashlib.sha256(raw).hexdigest()
    payload = dict(
        language=language,
        encoding="UTF-8",
        original_digest=digest,
        byte_count=str(len(raw)),
        capture_policy_id=policy,
        source_blob=digest,
    )
    body = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    domain = b"source_snapshot"
    preimage = (
        b"localflow\0"
        + struct.pack(">HH", 1, len(domain))
        + domain
        + struct.pack(">Q", len(body))
        + body
    )
    return "source_snapshot:sha256:" + hashlib.sha256(preimage).hexdigest()


def _members(manifest, source_id):
    native = type(manifest) is dict and manifest.get("schema_version") == 2
    fields = {
        "schema_version",
        "python",
        "modules",
        "distributions",
        "resources",
        "archive_hex",
        "archive_digest",
    }
    if native:
        fields.add("extensions")
    if (
        type(manifest) is not dict
        or set(manifest) != fields
        or type(manifest["schema_version"]) is not int
        or manifest["schema_version"] not in (1, 2)
    ):
        raise ValueError("INVALID_PREPARED_PROJECT")
    interpreter = dict(
        implementation=sys.implementation.name,
        version=list(sys.version_info[:3]),
        abi=sysconfig.get_config_var("SOABI"),
    )
    if native:
        interpreter.update(platform="linux-x86_64")
        if sys.platform != "linux" or platform.machine() != "x86_64":
            raise ValueError("UNSUPPORTED_PREPARED_NATIVE_PLATFORM")
    if manifest["python"] != interpreter:
        raise ValueError("PREPARED_INTERPRETER_MISMATCH")
    entries = manifest["modules"]
    if type(entries) is not list or not 0 < len(entries) <= 128:
        raise ValueError("INVALID_PREPARED_PROJECT")
    names, members = set(), {}
    extensions = manifest.get("extensions", [])
    if native and (
        type(extensions) is not list
        or not extensions
        or len(entries) + len(extensions) > 128
    ):
        raise ValueError("PREPARED_PROJECT_LIMIT")
    native_paths = {}
    for item in extensions:
        if type(item) is not dict or set(item) != {"name", "path", "digest"}:
            raise ValueError("INVALID_PREPARED_NATIVE_MODULE")
        name, path = item["name"], item["path"]
        if (
            type(name) is not str
            or not name
            or len(name) > 256
            or not all(
                part.isascii() and part.isidentifier() and part != "__init__"
                for part in name.split(".")
            )
            or name.split(".")[0]
            in sys.stdlib_module_names
            | {"flow_sdk", "rustflow_worker", "rustflow_captured"}
            or name in names
            or name in sys.modules
            or type(path) is not str
            or path != name.replace(".", "/") + sysconfig.get_config_var("EXT_SUFFIX")
            or path in native_paths
        ):
            raise ValueError("INVALID_PREPARED_NATIVE_MODULE")
        names.add(name)
        native_paths[path] = item
    for entry in entries:
        if type(entry) is not dict or set(entry) != {
            "name",
            "source",
            "digest",
            "package",
        }:
            raise ValueError("INVALID_PREPARED_PROJECT")
        name, text = entry["name"], entry["source"]
        if (
            type(name) is not str
            or not name
            or len(name) > 256
            or not all(
                part.isascii() and part.isidentifier() for part in name.split(".")
            )
        ):
            raise ValueError("INVALID_PREPARED_MODULE")
        root = name.split(".")[0]
        if "__init__" in name.split("."):
            raise ValueError("INVALID_PREPARED_MODULE")
        if (
            root in sys.stdlib_module_names
            or root in sys.builtin_module_names
            or root in {"flow_sdk", "rustflow_worker", "rustflow_captured"}
            or name in names
            or name in sys.modules
        ):
            raise ValueError("PREPARED_MODULE_COLLISION")
        names.add(name)
        if (
            type(text) is not str
            or entry["digest"]
            != "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()
            or type(entry["package"]) is not int
            or entry["package"] not in (0, 1)
        ):
            raise ValueError("PREPARED_MODULE_MISMATCH")
        compile(text, source_id + "/" + name, "exec", dont_inherit=True)
        path = name.replace(".", "/") + ("/__init__.py" if entry["package"] else ".py")
        if path in members:
            raise ValueError("PREPARED_MODULE_COLLISION")
        members[path] = text.encode("utf-8")
    for name in names:
        parent = name.rpartition(".")[0]
        if parent and not any(
            item["name"] == parent and item["package"] == 1 for item in entries
        ):
            raise ValueError("INVALID_PREPARED_MODULE")
    if type(manifest["resources"]) is not list or len(manifest["resources"]) > 128:
        raise ValueError("PREPARED_PROJECT_LIMIT")
    for entry in manifest["resources"]:
        if type(entry) is not dict or set(entry) != {"path", "hex", "digest"}:
            raise ValueError("INVALID_PREPARED_RESOURCE")
        path = entry["path"]
        if (
            type(path) is not str
            or path in members
            or path.startswith("/")
            or "\\" in path
            or any(part in ("", ".", "..") for part in path.split("/"))
            or path.endswith((".py", ".pyc", ".pth"))
            or (native and path.endswith((".pyd", ".dll", ".dylib")))
            or (path.endswith(".so") and path not in native_paths)
        ):
            raise ValueError("INVALID_PREPARED_RESOURCE")
        data = bytes.fromhex(entry["hex"])
        if entry["digest"] != "sha256:" + hashlib.sha256(data).hexdigest():
            raise ValueError("PREPARED_RESOURCE_MISMATCH")
        members[path] = data
    for path, item in native_paths.items():
        if (
            path not in members
            or item["digest"] != "sha256:" + hashlib.sha256(members[path]).hexdigest()
        ):
            raise ValueError("PREPARED_NATIVE_IMAGE_MISMATCH")
        from ._native import validate_elf

        validate_elf(members[path], item["name"])
    return names, members


@contextmanager
def install(
    source, source_id, descriptor=None, *, call_sources=None, capture_policy_id=None
):
    """Verify/compile the closure, then import from its native-owned sealed fd.

    There is no runtime package installation, filesystem materialization or host
    temporary directory. Kernel descriptor lifetime cleans up forced exits too.
    """
    prefix = next(
        (item for item in (PREFIX, NATIVE_PREFIX) if source.startswith(item)), None
    )
    if prefix is None:
        if descriptor is not None:
            raise ValueError("UNEXPECTED_PREPARED_HANDLE")
        yield {}
        return
    if type(descriptor) is not int:
        raise ValueError("PREPARED_HANDLE_REQUIRED")
    try:
        if len(source.encode("utf-8")) > MAX_BYTES:
            raise ValueError("PREPARED_PROJECT_LIMIT")
        manifest = json.loads(source[len(prefix) :].split("\n", 1)[0])
        if manifest.get("schema_version") != (2 if prefix == NATIVE_PREFIX else 1):
            raise ValueError("INVALID_PREPARED_PROJECT")
        names, members = _members(manifest, source_id)
        archive = "/proc/self/fd/" + str(descriptor)
        with zipfile.ZipFile(archive) as stream:
            infos = stream.infolist()
            if len(infos) != len(members) or len(
                set(info.filename for info in infos)
            ) != len(infos):
                raise ValueError("PREPARED_ARCHIVE_MISMATCH")
            for info in infos:
                expected = members.get(info.filename)
                if (
                    expected is None
                    or info.compress_type != zipfile.ZIP_STORED
                    or info.file_size != len(expected)
                    or stream.read(info) != expected
                ):
                    raise ValueError("PREPARED_ARCHIVE_MISMATCH")
        extensions = manifest.get("extensions", [])
        finder = None
        if extensions:
            from ._native import NativeFinder

            finder = NativeFinder(manifest["archive_digest"], extensions, members)
            sys.meta_path.insert(0, finder)
        sys.path.insert(0, archive)
        try:
            if call_sources is not None:
                # Only names and bytes already checked against the sealed archive.
                # No ambient filename/source lookup and no project-wide AST forest.
                for entry in manifest["modules"]:
                    path = entry["name"].replace(".", "/") + (
                        "/__init__.py" if entry["package"] else ".py"
                    )
                    raw = members[path]
                    call_sources[archive + "/" + path] = (
                        _source_id(raw, capture_policy_id),
                        raw,
                    )
            yield {entry["name"]: archive for entry in manifest["modules"]}
        finally:
            if archive in sys.path:
                sys.path.remove(archive)
            if finder is not None and finder in sys.meta_path:
                sys.meta_path.remove(finder)
            for name in names:
                if name not in {item["name"] for item in extensions}:
                    sys.modules.pop(name, None)
            for key in tuple(sys.path_importer_cache):
                if key == archive or key.startswith(archive + "/"):
                    sys.path_importer_cache.pop(key, None)
            importlib.invalidate_caches()
    finally:
        os.close(descriptor)
