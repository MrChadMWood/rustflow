"""Versioned SDK package admission and loading from verified immutable bytes.

No filesystem/project imports occur while verifying. Execution is a separate
context entered by the trusted builder or worker after its native permission.
This is not a hostile same-user Python sandbox or a package installer.
"""

import builtins
import hashlib
import importlib.abc
import importlib.util
import json
import os
import struct
import sys
import sysconfig
from types import MappingProxyType


def _require(condition):
    if not condition:
        raise ValueError("SDK_BUNDLE_REFUSED")


def _fields(value, fields):
    _require(
        type(value) is dict and len(value) == len(fields) and set(value) == set(fields)
    )


def _canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def _counter(value):
    _require(
        type(value) is str
        and 0 < len(value) <= 20
        and value.isascii()
        and value.isdigit()
    )
    _require(value == "0" or not value.startswith("0"))
    number = int(value)
    _require(number <= 2**64 - 1)
    return number


def _budget(value):
    _fields(
        value,
        ("modules", "module_bytes", "total_bytes", "manifest_bytes", "path_bytes"),
    )
    _require(
        all(
            type(number) is int and 0 < number <= 2**64 - 1 for number in value.values()
        )
    )
    return value


def _module(path, maximum):
    _require(type(path) is str and path.isascii() and len(path) <= maximum)
    _require(path.startswith("flow_sdk/") and path.endswith(".py"))
    parts = path[len("flow_sdk/") : -3].split("/")
    _require(all(part and part.isidentifier() for part in parts))
    package = parts[-1] == "__init__"
    if package:
        parts.pop()
    _require("__init__" not in parts)
    return "flow_sdk" + ("." + ".".join(parts) if parts else ""), package


def verify(manifest, sources, budget, python_paths=None):
    """Validate and compile every module before exposing an execution context."""
    budget = _budget(budget)
    _fields(
        manifest,
        ("schema_version", "protocol_major", "bundle_id", "modules", "entrypoints"),
    )
    _require(
        type(manifest["schema_version"]) is int and manifest["schema_version"] == 1
    )
    _require(
        type(manifest["protocol_major"]) is int and manifest["protocol_major"] == 1
    )
    entries = manifest["modules"]
    _require(type(entries) is list and 0 < len(entries) <= budget["modules"])
    _require(type(sources) in (tuple, list) and len(sources) == len(entries))
    _fields(manifest["entrypoints"], ("installed", "builder", "worker"))
    _require(type(manifest["bundle_id"]) is str and len(manifest["bundle_id"]) == 83)
    modules, packages, checked = {}, set(), []
    previous, total = "", 0
    for entry, source in zip(entries, sources):
        _fields(entry, ("path", "sha256", "size_bytes"))
        path = entry["path"]
        name, package = _module(path, budget["path_bytes"])
        _require(path > previous and name not in modules)
        previous = path
        digest = entry["sha256"]
        _require(
            type(digest) is str
            and digest.startswith("sha256:")
            and len(digest) == 71
            and all(c in "0123456789abcdef" for c in digest[7:])
        )
        count = _counter(entry["size_bytes"])
        total += count
        _require(count <= budget["module_bytes"] and total <= budget["total_bytes"])
        _require(
            type(source) in (tuple, list)
            and len(source) == 2
            and source[0] == path
            and type(source[1]) is bytes
        )
        raw = source[1]
        _require(
            len(raw) == count and "sha256:" + hashlib.sha256(raw).hexdigest() == digest
        )
        try:
            text = raw.decode("utf-8")
        except UnicodeError:
            raise ValueError("SDK_BUNDLE_REFUSED") from None
        modules[name] = (path, package)
        if package:
            packages.add(name)
        checked.append((name, text))
    _require("flow_sdk" in packages)
    _require(
        all(
            name == "flow_sdk" or name.rsplit(".", 1)[0] in packages for name in modules
        )
    )
    entrypoints = manifest["entrypoints"]
    _require(entrypoints["installed"] == "flow_sdk")
    _require(
        all(type(name) is str and name in modules for name in entrypoints.values())
    )
    payload = {key: value for key, value in manifest.items() if key != "bundle_id"}
    encoded = _canonical(payload)
    _require(len(_canonical(manifest)) <= budget["manifest_bytes"])
    preimage = (
        b"localflow\0"
        + struct.pack(">HH", 1, 11)
        + b"fingerprint"
        + struct.pack(">Q", len(encoded))
        + encoded
    )
    _require(
        manifest["bundle_id"]
        == "fingerprint:sha256:" + hashlib.sha256(preimage).hexdigest()
    )
    # Compilation is not evaluation. A syntax error in a later module must not
    # leave earlier package initializers executed or installed in sys.modules.
    code = {
        name: compile(
            text,
            "bundle:" + manifest["bundle_id"] + "/" + modules[name][0],
            "exec",
            dont_inherit=True,
        )
        for name, text in checked
    }
    return VerifiedBundle(
        manifest["bundle_id"],
        modules,
        code,
        dict(entrypoints),
        python_paths,
        budget["modules"] * budget["path_bytes"],
    )


def _pairs(items):
    result = {}
    for key, value in items:
        _require(key not in result)
        result[key] = value
    return result


def _reject_number(_):
    raise ValueError("SDK_BUNDLE_REFUSED")


def decode(raw, expected_digest, expected_bundle, budget, python_paths=None):
    """Decode the uncompressed canonical container; no archive path extraction."""
    budget = _budget(budget)
    _require(
        type(raw) is bytes
        and 12 <= len(raw) <= 12 + budget["manifest_bytes"] + budget["total_bytes"]
    )
    _require(
        "sha256:" + hashlib.sha256(raw).hexdigest() == expected_digest
        and raw[:8] == b"RFSKD001"
    )
    (size,) = struct.unpack(">I", raw[8:12])
    _require(0 < size <= budget["manifest_bytes"] and 12 + size <= len(raw))
    encoded = raw[12 : 12 + size]
    manifest = json.loads(
        encoded,
        object_pairs_hook=_pairs,
        parse_float=_reject_number,
        parse_constant=_reject_number,
    )
    _require(type(manifest) is dict and manifest.get("bundle_id") == expected_bundle)
    entries = manifest.get("modules")
    _require(type(entries) is list and 0 < len(entries) <= budget["modules"])
    sources, offset = [], 12 + size
    for entry in entries:
        _fields(entry, ("path", "sha256", "size_bytes"))
        count = _counter(entry["size_bytes"])
        _require(count <= budget["module_bytes"] and count <= len(raw) - offset)
        sources.append((entry["path"], raw[offset : offset + count]))
        offset += count
    _require(offset == len(raw) and _canonical(manifest) == encoded)
    return verify(manifest, sources, budget, python_paths)


class VerifiedBundle:
    """Admitted module code; not task permission or a general Python sandbox."""

    def __init__(self, identity, modules, code, entrypoints, python_paths, import_work):
        self.bundle_id = identity
        self._modules = MappingProxyType(dict(modules))
        self._code = MappingProxyType(dict(code))
        self._entrypoints = MappingProxyType(dict(entrypoints))
        self._python_paths = (
            tuple(python_paths) if type(python_paths) in (list, tuple) else None
        )
        self._import_work = import_work

    def install(self, role):
        _require(role in self._entrypoints)
        return _Installed(self, self._entrypoints[role])


class _Installed(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, bundle, entrypoint):
        self.bundle, self.entrypoint, self.loaded = bundle, entrypoint, {}

    def __enter__(self):
        # Native HELLO validation independently selects these interpreter paths.
        # Direct and transitive stdlib imports then share an ambient-free search
        # environment. Root-only __import__ checks cannot establish that property.
        _require(
            sys.flags.isolated
            and sys.flags.no_site
            and self.bundle._python_paths is not None
            and tuple(sys.path) == self.bundle._python_paths
        )
        expected = [
            importlib.machinery.BuiltinImporter,
            importlib.machinery.FrozenImporter,
            importlib.machinery.PathFinder,
        ]
        _require(sys.meta_path == expected)
        _require(len(sys.modules) <= self.bundle._import_work)
        for name, module in tuple(sys.modules.items()):
            root = name.split(".", 1)[0]
            if root in sys.stdlib_module_names or root in sys.builtin_module_names:
                spec = getattr(module, "__spec__", None)
                origin = spec.origin if spec is not None else None
                _require(self._trusted_origin(origin))
                _require(
                    all(
                        self._trusted_origin(path)
                        for path in getattr(module, "__path__", ())
                    )
                )
        _require(
            not any(
                name == "flow_sdk" or name.startswith("flow_sdk.")
                for name in sys.modules
            )
        )
        sys.meta_path.insert(0, self)
        try:
            return importlib.import_module(self.entrypoint)
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, *_):
        if self in sys.meta_path:
            sys.meta_path.remove(self)
        for name, module in self.loaded.items():
            if sys.modules.get(name) is module:
                del sys.modules[name]

    def find_spec(self, fullname, path=None, target=None):
        if fullname == "flow_sdk" or fullname.startswith("flow_sdk."):
            if fullname not in self.bundle._modules:
                raise ModuleNotFoundError("UNDECLARED_SDK_MODULE")
            return importlib.util.spec_from_loader(
                fullname, self, is_package=self.bundle._modules[fullname][1]
            )
        return None

    def create_module(self, spec):
        return None

    def _trusted_origin(self, origin):
        if origin in ("built-in", "frozen"):
            return True
        if type(origin) is not str:
            return False
        actual = os.path.realpath(origin)
        return any(
            actual == os.path.realpath(path)
            or actual.startswith(os.path.realpath(path) + os.sep)
            for path in self.bundle._python_paths
        )

    def exec_module(self, module):
        self.loaded[module.__name__] = module
        module.__file__ = (
            "bundle:"
            + self.bundle.bundle_id
            + "/"
            + self.bundle._modules[module.__name__][0]
        )
        module.__builtins__ = dict(vars(builtins), __import__=self._import)
        exec(self.bundle._code[module.__name__], module.__dict__)

    def _import(self, name, globals=None, locals=None, fromlist=(), level=0):
        absolute = (
            importlib.util.resolve_name("." * level + name, globals["__package__"])
            if level
            else name
        )
        root = absolute.split(".", 1)[0]
        if root != "flow_sdk":
            if (
                root not in sys.stdlib_module_names
                and root not in sys.builtin_module_names
            ):
                raise ModuleNotFoundError("UNDECLARED_SDK_IMPORT")
            spec = importlib.util.find_spec(root)
            origin = spec.origin if spec is not None else None
            if origin not in ("built-in", "frozen"):
                stdlib = os.path.realpath(sysconfig.get_path("stdlib")) + os.sep
                if type(origin) is not str or not os.path.realpath(origin).startswith(
                    stdlib
                ):
                    raise ModuleNotFoundError("AMBIENT_SDK_IMPORT")
        return builtins.__import__(name, globals, locals, fromlist, level)
