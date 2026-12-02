"""Private object descriptors and bounded worker-side codec I/O."""

from importlib import import_module
import json
import math
import os
import pickle
import re
import stat

DEFAULT_MAX_BYTES = 16 * 1024 * 1024
MAX_BYTES = 64 * 1024 * 1024
_CODEC_ERROR = "invalid output_codec descriptor"
_MODULE = re.compile(r"[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)*")
_HANDLE = re.compile(r"/proc/[1-9][0-9]*/fd/(?:0|[1-9][0-9]*)")


def descriptor(value, *, normalized=False):
    """Normalize author declarations or require the exact normalized wire shape."""
    if not normalized and type(value) is str and value in ("json", "pickle"):
        value = {"id": value}
    if type(value) is not dict or not value.keys() <= {"id", "version", "max_bytes", "module"}:
        raise ValueError(_CODEC_ERROR)
    codec_id = value.get("id")
    version = value.get("version", 1)
    max_bytes = value.get("max_bytes", DEFAULT_MAX_BYTES)
    if (
        type(codec_id) is not str or codec_id not in ("json", "pickle", "custom")
        or type(version) is not int or not 1 <= version < 2**32
        or type(max_bytes) is not int or not 1 <= max_bytes <= MAX_BYTES
    ):
        raise ValueError(_CODEC_ERROR)
    result = {"id": codec_id, "version": version, "max_bytes": max_bytes}
    if codec_id == "custom":
        module = value.get("module")
        if type(module) is not str or len(module) > 128 or not _MODULE.fullmatch(module):
            raise ValueError(_CODEC_ERROR)
        result["module"] = module
    elif version != 1 or "module" in value:
        raise ValueError(_CODEC_ERROR)
    if normalized and value.keys() != result.keys():
        raise ValueError(_CODEC_ERROR)
    return result


def handle(value, expected):
    if (
        type(value) is not dict or value.keys() != {"path", "codec"}
        or type(value["path"]) is not str or not _HANDLE.fullmatch(value["path"])
        or descriptor(value["codec"], normalized=True) != expected
    ):
        raise ValueError("object handle does not match local plan")
    return value


def _invalid_json(*_):
    raise ValueError("invalid JSON object value")


def _json_int(text):
    value = int(text)
    if not -(2**63) <= value < 2**63:
        _invalid_json()
    return value


def _json_float(text):
    value = float(text)
    if not math.isfinite(value):
        _invalid_json()
    return value


def _json_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        _invalid_json()
    return result


def _check_json_strings(value):
    # json.loads also permits escaped lone surrogates; reject those on input.
    kind = type(value)
    if kind is str:
        if re.search(r"[\ud800-\udfff]", value):
            _invalid_json()
    elif kind is dict:
        for key, child in value.items():
            _check_json_strings(key)
            _check_json_strings(child)
    elif kind is list:
        for child in value:
            _check_json_strings(child)


def _json_chunks(value, active):
    # Check and encode each value in the same traversal, rather than let the
    # stdlib's container encoder coerce a value changed after validation.
    kind = type(value)
    if kind is str:
        yield json.encoder.encode_basestring(value)
    elif value is None:
        yield "null"
    elif kind is bool:
        yield "true" if value else "false"
    elif kind is int:
        if not -(2**63) <= value < 2**63:
            _invalid_json()
        yield str(value)
    elif kind is float:
        if not math.isfinite(value):
            _invalid_json()
        yield repr(value)
    elif kind in (list, dict):
        identity = id(value)
        if identity in active:
            _invalid_json()
        active.add(identity)
        if kind is dict:
            yield "{"
            for index, (key, child) in enumerate(value.items()):
                if type(key) is not str:
                    _invalid_json()
                if index:
                    yield ","
                yield json.encoder.encode_basestring(key)
                yield ":"
                yield from _json_chunks(child, active)
            yield "}"
        else:
            yield "["
            for index, child in enumerate(value):
                if index:
                    yield ","
                yield from _json_chunks(child, active)
            yield "]"
        active.remove(identity)
    else:
        _invalid_json()


class _SizeLimit(ValueError):
    """An encoder attempted to exceed its descriptor's maximum."""


class _BoundedOutput:
    # Do not expose fileno, detach, or the raw stream to the codec. This is
    # accounting for trusted code, not a Python sandbox.
    def __init__(self, file, limit):
        self._file = file
        self._limit = limit
        self.exceeded = False
        self.write_failed = False

    def _check(self, size):
        if size > self._limit:
            self.exceeded = True
            raise _SizeLimit

    def write(self, data):
        with memoryview(data) as view:
            self._check(self.tell() + view.nbytes)
            try:
                written = self._file.write(view)
                if written != view.nbytes:
                    raise OSError("short object write")
            except OSError:
                self.write_failed = True
                raise
            return written

    def tell(self):
        return self._file.tell()

    def seek(self, offset, whence=os.SEEK_SET):
        if whence == os.SEEK_CUR:
            offset += self.tell()
        elif whence == os.SEEK_END:
            self.flush()
            offset += os.fstat(self._file.fileno()).st_size
        elif whence != os.SEEK_SET:
            raise ValueError("invalid seek origin")
        self._check(offset)
        try:
            return self._file.seek(offset)
        except OSError:
            self.write_failed = True
            raise

    def truncate(self, size=None):
        size = self.tell() if size is None else size
        self._check(size)
        try:
            return self._file.truncate(size)
        except OSError:
            self.write_failed = True
            raise

    def writable(self):
        return True

    def seekable(self):
        return True

    def flush(self):
        try:
            self._file.flush()
        except OSError:
            self.write_failed = True
            raise


class InputReadError(Exception):
    """The validated runner-owned input could not be opened or read."""


def _input_file(staged):
    try:
        return open(staged["path"], "rb")
    except OSError as exc:
        raise InputReadError from exc


def _input_read(file, count):
    try:
        return file.read(count)
    except OSError as exc:
        raise InputReadError from exc


def decode(staged):
    codec = staged["codec"]
    with _input_file(staged) as file:
        try:
            info = os.fstat(file.fileno())
        except OSError as exc:
            raise InputReadError from exc
        if not stat.S_ISREG(info.st_mode) or info.st_size > codec["max_bytes"]:
            raise InputReadError
        if codec["id"] == "json":
            raw = _input_read(file, codec["max_bytes"] + 1)
            if len(raw) > codec["max_bytes"]:
                raise InputReadError
            value = json.loads(
                raw.decode("utf-8"),
                parse_int=_json_int,
                parse_float=_json_float,
                parse_constant=_invalid_json,
                object_pairs_hook=_json_object,
            )
            _check_json_strings(value)
            return value
        if codec["id"] == "pickle":
            if _input_read(file, 2) != b"\x80\x05":
                raise ValueError("invalid object pickle protocol")
            file.seek(0)
            value = pickle.load(file)
            if _input_read(file, 1):
                raise ValueError("trailing object pickle data")
            return value
        return import_module(codec["module"]).decode(file, codec["version"])


def encode(staged, value):
    """Encode into an existing, empty scratch file. Return a fixed failure stage."""
    codec = staged["codec"]
    try:
        with open(staged["path"], "r+b") as file:
            info = os.fstat(file.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size != 0:
                return "output_write"
            limit = codec["max_bytes"]
            bounded = _BoundedOutput(file, limit)
            try:
                if codec["id"] == "json":
                    for text in _json_chunks(value, set()):
                        bounded._check(bounded.tell() + len(text))
                        bounded.write(text.encode("utf-8"))
                elif codec["id"] == "pickle":
                    pickle.dump(value, bounded, protocol=5)
                else:
                    import_module(codec["module"]).encode(value, bounded, codec["version"])
                bounded.flush()
                bounded._check(os.fstat(file.fileno()).st_size)
            except Exception:
                if bounded.exceeded:
                    return "size_limit"
                return "output_write" if bounded.write_failed else "encode"
            if bounded.exceeded:
                return "size_limit"
            if bounded.write_failed:
                return "output_write"
    except OSError:
        return "output_write"
    return None
